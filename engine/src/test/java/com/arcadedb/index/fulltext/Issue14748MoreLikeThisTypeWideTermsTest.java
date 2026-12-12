/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #14748: SEARCH_INDEX_MORE and SEARCH_FIELDS_MORE selected their terms once per bucket, from that bucket's
 * document frequencies and document count, so minDocFreq, maxQueryTerms and the TF-IDF ranking depended on how the records were
 * spread over the buckets: the same data answered differently with 1 or 4 buckets.
 */
class Issue14748MoreLikeThisTypeWideTermsTest extends TestHelper {
  private static final String[] OPTIONS = { "{}", "{minTermFreq: 1}", "{minTermFreq: 1, minDocFreq: 1, maxQueryTerms: 1}",
      "{minTermFreq: 1, minDocFreq: 1, maxQueryTerms: 2}", "{minTermFreq: 1, minDocFreq: 3}" };

  @Override
  protected void beginTest() {
    // The functions are evaluated as the filter of the scan, and a type of 4 buckets is scanned in parallel, where the $score a
    // worker sets does not reach the projection (#15442): that is another defect than the one tested here
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
  }

  @Test
  void theTermsAreSelectedFromTheDocumentFrequenciesOfTheWholeIndex() {
    final List<String> texts = new ArrayList<>();
    texts.add("alpha beta");
    for (int i = 1; i <= 6; i++)
      texts.add("alpha");
    texts.add("beta gamma");
    texts.add("beta gamma");

    for (final int buckets : new int[] { 1, 4 }) {
      final String type = create(buckets, texts);
      final String source = sourceOf(type);

      // alpha is in 7 documents of the index, beta in 3: only alpha reaches the default minDocFreq of 5
      assertThat(similar(type, "SEARCH_INDEX_MORE('" + type + "[t]', [" + source + "], {minTermFreq: 1})").keySet()).as(type)
          .containsExactly(1, 2, 3, 4, 5, 6);
      // the rarer term ranks first, and maxQueryTerms keeps it alone
      assertThat(similar(type,
          "SEARCH_INDEX_MORE('" + type + "[t]', [" + source + "], {minTermFreq: 1, minDocFreq: 1, maxQueryTerms: 1})").keySet())
          .as(type).containsExactly(7, 8);
    }
  }

  @Test
  void oneBucketAndFourBucketsAnswerTheSame() {
    final Random random = new Random(3);
    final String[] vocabulary = { "alpha", "beta", "gamma", "delta", "eps", "zeta", "eta", "theta" };
    final List<String> texts = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      final StringBuilder text = new StringBuilder();
      final int words = 2 + random.nextInt(5);
      for (int w = 0; w < words; w++)
        text.append(w > 0 ? " " : "").append(vocabulary[random.nextInt(vocabulary.length)]);
      texts.add(text.toString());
    }

    final String one = create(1, texts);
    final String four = create(4, texts);
    assertThat(database.getSchema().getType(four).getBuckets(false)).hasSize(4);
    // the records are spread over the buckets, or the comparison would be with one bucket again
    final Set<Integer> used = new HashSet<>();
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM " + four)) {
      while (rs.hasNext())
        used.add(rs.next().<RID>getProperty("rid").getBucketId());
    }
    assertThat(used.size()).isGreaterThan(1);

    for (final String options : OPTIONS) {
      final Map<Integer, Float> byIndexOne = similar(one, "SEARCH_INDEX_MORE('" + one + "[t]', [" + sourceOf(one) + "], " + options + ")");
      final Map<Integer, Float> byIndexFour = similar(four,
          "SEARCH_INDEX_MORE('" + four + "[t]', [" + sourceOf(four) + "], " + options + ")");
      assertThat(byIndexFour).as("SEARCH_INDEX_MORE " + options).isEqualTo(byIndexOne);

      final Map<Integer, Float> byFieldsOne = similar(one, "SEARCH_FIELDS_MORE(['t'], [" + sourceOf(one) + "], " + options + ")");
      final Map<Integer, Float> byFieldsFour = similar(four, "SEARCH_FIELDS_MORE(['t'], [" + sourceOf(four) + "], " + options + ")");
      assertThat(byFieldsFour).as("SEARCH_FIELDS_MORE " + options).isEqualTo(byFieldsOne);
      assertThat(byFieldsOne).as("SEARCH_FIELDS_MORE and SEARCH_INDEX_MORE " + options).isEqualTo(byIndexOne);
    }
    // the comparison is not between two empty answers
    assertThat(similar(one, "SEARCH_INDEX_MORE('" + one + "[t]', [" + sourceOf(one) + "], {minTermFreq: 1})")).isNotEmpty();
  }

  /**
   * The terms are looked up in every bucket by one call, so the statement is checked at each lookup and not only on entry and every
   * 1024 postings: a statement terminated once the sources are read stops at the next lookup instead of answering. One match only,
   * so the check made before the matches are sorted is not what stops it.
   */
  @Test
  void aStatementTerminatedAfterTheSourcesAreReadStopsAtTheNextLookup() {
    final String type = create(4, List.of("alpha beta", "alpha"));
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(type + "[t]");
    final Set<RID> sources = Set.of(new RID(sourceOf(type)));
    final MoreLikeThisConfig config = new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1);

    final AtomicReference<RunningQuery> statement = new AtomicReference<>();
    final AfterRecordReadListener terminateOnRead = record -> {
      final RunningQuery running = statement.getAndSet(null);
      if (running != null)
        running.terminate("root");
      return record;
    };

    database.getSchema().getType(type).getEvents().registerListener(terminateOnRead);
    try (final RunningQuery query = new RunningQueryRegistry().register(database.getName(), "admin", "test", null, null,
        RunningQuery.Client.NONE)) {
      final WorkGuard guard = WorkGuard.forCommandDeadline(null);
      statement.set(query);
      assertThatThrownBy(() -> FullTextSearch.searchMoreLikeThis(index, sources, config, guard)).isInstanceOf(
          QueryTerminatedException.class);
      // the statement was terminated by the read of the source, after the check on entry
      assertThat(statement.get()).isNull();
    } finally {
      database.getSchema().getType(type).getEvents().unregisterListener(terminateOnRead);
    }
  }

  private String create(final int buckets, final List<String> texts) {
    final String type = "D" + buckets;
    database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
    database.command("sql", "CREATE PROPERTY " + type + ".t STRING");
    database.command("sql", "CREATE INDEX ON " + type + " (t) FULL_TEXT");
    database.transaction(() -> {
      for (int i = 0; i < texts.size(); i++)
        database.newDocument(type).set("id", i).set("t", texts.get(i)).save();
    });
    return type;
  }

  private String sourceOf(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM " + type + " WHERE id = 0")) {
      return rs.next().<RID>getProperty("rid").toString();
    }
  }

  /** The ids matched, in id order, each with its $score. */
  private Map<Integer, Float> similar(final String type, final String condition) {
    final Map<Integer, Float> found = new LinkedHashMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT id, $score AS s FROM " + type + " WHERE " + condition + " = true ORDER BY id")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        found.put(row.<Integer>getProperty("id"), row.<Number>getProperty("s").floatValue());
      }
    }
    return found;
  }
}
