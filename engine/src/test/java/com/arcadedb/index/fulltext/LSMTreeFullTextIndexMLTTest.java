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
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONObject;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for More Like This (MLT) functionality in LSMTreeFullTextIndex.
 *
 * @author Frank Reale
 */
class LSMTreeFullTextIndexMLTTest {
  @Nested
  class SearchMoreLikeThis {
    private static final String   DB_PATH = "target/databases/LSMTreeFullTextIndexMLTTest";
    private              Database db;
    private              RID      javaGuideRID;
    private              RID      pythonGuideRID;
    private              RID      javaDatabaseRID;

    @BeforeEach
    void setup() {
      // Clean up any existing database
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists()) {
        factory.open().drop();
      }

      // Create database
      db = factory.create();

      // Create document type with full-text index
      db.transaction(() -> {
        final DocumentType docType = db.getSchema().createDocumentType("Document");
        docType.createProperty("content", String.class);
        docType.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "content");
      });

      // Insert test documents
      db.transaction(() -> {
        // Java Guide - focuses on Java programming
        MutableDocument doc1 = db.newDocument("Document");
        doc1.set("content", """
            Java is a popular programming language. Java is used for enterprise applications. \
            Java has strong typing and object-oriented features. Java runs on the JVM.""");
        doc1.save();
        javaGuideRID = doc1.getIdentity();

        // Python Guide - focuses on Python programming
        MutableDocument doc2 = db.newDocument("Document");
        doc2.set("content", """
            Python is a popular programming language. Python is used for data science. \
            Python has dynamic typing and is easy to learn. Python is great for scripting.""");
        doc2.save();
        pythonGuideRID = doc2.getIdentity();

        // Java Database - focuses on Java and databases
        MutableDocument doc3 = db.newDocument("Document");
        doc3.set("content", """
            Java database programming uses JDBC. Java applications connect to databases. \
            Java provides excellent database support. Java is widely used in database applications.""");
        doc3.save();
        javaDatabaseRID = doc3.getIdentity();
      });
    }

    @AfterEach
    void teardown() {
      if (db != null) {
        db.drop();
        db = null;
      }
    }

    @Test
    void searchMoreLikeThis() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig()
          .setMinTermFreq(1)
          .setMinDocFreq(1)
          .setMaxQueryTerms(10);

      // Search for documents similar to Java Guide
      final Set<RID> sourceRids = Set.of(javaGuideRID);
      final IndexCursor cursor = index.searchMoreLikeThis(sourceRids, config);

      // Collect results
      final List<RID> results = new ArrayList<>();
      while (cursor.hasNext()) {
        results.add(cursor.next().getIdentity());
      }

      // Should find Java Database (similar) but not Python Guide
      // Source should be excluded by default
      assertThat(results).isNotEmpty();
      assertThat(results).contains(javaDatabaseRID);
      assertThat(results).doesNotContain(javaGuideRID);

      // Python guide might or might not be included depending on scoring,
      // but Java Database should rank higher due to more Java-related terms
    }

    @Test
    void searchMoreLikeThisExcludesSource() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig()
          .setMinTermFreq(1)
          .setMinDocFreq(1)
          .setMaxQueryTerms(10)
          .setExcludeSource(true);

      // Search for documents similar to Java Guide
      final Set<RID> sourceRids = Set.of(javaGuideRID);
      final IndexCursor cursor = index.searchMoreLikeThis(sourceRids, config);

      // Collect results
      final Set<RID> results = new HashSet<>();
      while (cursor.hasNext()) {
        results.add(cursor.next().getIdentity());
      }

      // Source document should NOT be in results
      assertThat(results).doesNotContain(javaGuideRID);
    }

    @Test
    void searchMoreLikeThisIncludesSource() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig()
          .setMinTermFreq(1)
          .setMinDocFreq(1)
          .setMaxQueryTerms(10)
          .setExcludeSource(false);

      // Search for documents similar to Java Guide
      final Set<RID> sourceRids = Set.of(javaGuideRID);
      final IndexCursor cursor = index.searchMoreLikeThis(sourceRids, config);

      // Collect results
      final Set<RID> results = new HashSet<>();
      while (cursor.hasNext()) {
        results.add(cursor.next().getIdentity());
      }

      // Source document SHOULD be in results when excludeSource is false
      assertThat(results).contains(javaGuideRID);
    }

    @Test
    void searchMoreLikeThisMultipleSources() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig()
          .setMinTermFreq(1)
          .setMinDocFreq(1)
          .setMaxQueryTerms(10);

      // Search using both Java documents as source
      final Set<RID> sourceRids = Set.of(javaGuideRID, javaDatabaseRID);
      final IndexCursor cursor = index.searchMoreLikeThis(sourceRids, config);

      // Should succeed and exclude both source documents
      final Set<RID> results = new HashSet<>();
      while (cursor.hasNext()) {
        results.add(cursor.next().getIdentity());
      }

      assertThat(results).doesNotContain(javaGuideRID, javaDatabaseRID);
    }

    @Test
    void searchMoreLikeThisNullSourceRIDs() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig();

      assertThatThrownBy(() -> index.searchMoreLikeThis(null, config))
          .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void searchMoreLikeThisEmptySourceRIDs() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig();

      assertThatThrownBy(() -> index.searchMoreLikeThis(Set.of(), config))
          .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void searchMoreLikeThisExceedsMaxSourceDocs() {
      final LSMTreeFullTextIndex index = getFullTextIndex();
      final MoreLikeThisConfig config = new MoreLikeThisConfig()
          .setMaxSourceDocs(1);

      final Set<RID> sourceRids = Set.of(javaGuideRID, pythonGuideRID);

      assertThatThrownBy(() -> index.searchMoreLikeThis(sourceRids, config))
          .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Documents that match the source on exactly the same terms have the same score, and equal scores come back in RID order: not in
     * the iteration order of the map the scores are accumulated in, which is whatever {@code RID.hashCode()} makes it.
     */
    @Test
    void searchMoreLikeThisRanksEqualScoresByRid() {
      final DocumentType tied = db.getSchema().createDocumentType("Tied", 1);
      tied.createProperty("content", String.class);
      tied.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "content");

      final List<RID> rids = new ArrayList<>();
      db.transaction(() -> {
        for (int i = 0; i < 30; i++) {
          final MutableDocument doc = db.newDocument("Tied");
          doc.set("content", "tiebreak alpha beta gamma");
          doc.save();
          rids.add(doc.getIdentity());
        }
      });

      final LSMTreeFullTextIndex index = (LSMTreeFullTextIndex) tied.getAllIndexes(false).iterator().next().getIndexesOnBuckets()[0];
      final MoreLikeThisConfig config = new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1).setMaxQueryTerms(10);

      final IndexCursor cursor = index.searchMoreLikeThis(Set.of(rids.getFirst()), config);
      final List<RID> results = new ArrayList<>();
      final Set<Integer> scores = new HashSet<>();
      while (cursor.hasNext()) {
        results.add(cursor.next().getIdentity());
        scores.add(cursor.getScore());
      }

      assertThat(scores).as("every other document matches on the same terms").hasSize(1);
      final List<RID> expected = new ArrayList<>(rids.subList(1, rids.size()));
      expected.sort(null);
      assertThat(results).containsExactlyElementsOf(expected);
    }

    /**
     * Helper method to get the full-text index from the schema.
     */
    private LSMTreeFullTextIndex getFullTextIndex() {
      final DocumentType docType = db.getSchema().getType("Document");
      final TypeIndex typeIndex = docType.getAllIndexes(false).iterator().next();
      return (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];
    }
  }

  /*
   * SEARCH_INDEX_MORE and SEARCH_FIELDS_MORE: how the terms are selected and which options are accepted.
   */

  // Regression: #14748
  /**
   * SEARCH_INDEX_MORE and SEARCH_FIELDS_MORE selected their terms once per bucket, from that bucket's
   * document frequencies and document count, so minDocFreq, maxQueryTerms and the TF-IDF ranking depended on how the records were
   * spread over the buckets: the same data answered differently with 1 or 4 buckets.
   */
  @Nested
  class MoreLikeThisTypeWideTerms extends TestHelper {
    private static final String[] OPTIONS = { "{}", "{minTermFreq: 1}", "{minTermFreq: 1, minDocFreq: 1, maxQueryTerms: 1}",
        "{minTermFreq: 1, minDocFreq: 1, maxQueryTerms: 2}", "{minTermFreq: 1, minDocFreq: 3}" };

    @Override
    protected void beginTest() {
      // The functions are evaluated as the filter of the scan, and a type of 4 buckets is scanned in parallel, where the $score a
      // worker sets does not reach the projection (#15442): that is another defect than the one tested here
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    }

    // Regression: #14748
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

    // Regression: #14748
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

    // Regression: #14748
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

  // Regression: #14749, #14750
  /**
   * {@code maxDocFreqPercent} is documented as a fraction of the documents (0.5 = 50%) but was
   * compared with a percentage, so 0.5 dropped every term found in more than 0.5% of the documents (#14749). The options were not
   * range-checked: a negative {@code maxQueryTerms} failed with "Illegal Capacity", and 0 or an out-of-range fraction silently
   * answered nothing (#14750).
   */
  @Nested
  class MoreLikeThisOptions extends TestHelper {
    private RID source;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE D BUCKETS 1");
        database.command("sql", "CREATE PROPERTY D.t STRING");
        database.command("sql", "CREATE INDEX ON D (t) FULL_TEXT");
        source = database.newDocument("D").set("id", 0).set("t", "alpha").save().getIdentity();
        // alpha is in 2 of the 100 documents: 0.02 of them
        database.newDocument("D").set("id", 1).set("t", "alpha").save();
        for (int i = 2; i < 100; i++)
          database.newDocument("D").set("id", i).set("t", "filler").save();
      });
    }

    // Regression: #14749, #14750
    @Test
    void maxDocFreqPercentIsAFractionOfTheDocuments() {
      assertThat(similar("{minTermFreq: 1, minDocFreq: 1}")).containsExactly(1);
      for (final String fraction : List.of("0.02", "0.5", "0.9", "1.0"))
        assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: " + fraction + "}")).as(fraction).containsExactly(1);
      assertThat(new MoreLikeThisQueryBuilder(new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1).setMaxDocFreqPercent(0.02f))
          .selectTopTerms(Map.of("alpha", 1), Map.of("alpha", 2), 100)).as("a term at exactly the bound is kept").containsExactly("alpha");
      // 0.02 of the documents is more than 0.01 of them
      assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: 0.01}")).isEmpty();
    }

    // Regression: #14749, #14750
    @Test
    void theQueryBuilderComparesTheFractionOfTheDocuments() {
      final MoreLikeThisQueryBuilder builder = new MoreLikeThisQueryBuilder(
          new MoreLikeThisConfig().setMinTermFreq(1).setMinDocFreq(1).setMaxDocFreqPercent(0.5f));

      assertThat(builder.selectTopTerms(Map.of("rare", 1, "common", 1), Map.of("rare", 50, "common", 51), 100)).containsExactly("rare");
    }

    // Regression: #14749, #14750
    @Test
    void theDefaultSetsNoDocumentFrequencyLimit() {
      assertThat(new MoreLikeThisConfig().getMaxDocFreqPercent()).isNull();
    }

    // Regression: #14749, #14750
    @Test
    void anOptionOutOfRangeIsRefusedNamingIt() {
      refused("maxQueryTerms", -5, "'maxQueryTerms' must be 1 or greater");
      refused("maxQueryTerms", 0, "'maxQueryTerms' must be 1 or greater");
      refused("maxSourceDocs", -1, "'maxSourceDocs' must be 1 or greater");
      refused("maxSourceDocs", 0, "'maxSourceDocs' must be 1 or greater");
      refused("minTermFreq", -3, "'minTermFreq' must be 0 or greater");
      refused("minDocFreq", -3, "'minDocFreq' must be 0 or greater");
      refused("minWordLen", -2, "'minWordLen' must be 0 or greater");
      refused("maxWordLen", -1, "'maxWordLen' must be 0 or greater");
      refused("maxDocFreqPercent", -1, "'maxDocFreqPercent' must be a fraction");
      refused("maxDocFreqPercent", 0, "'maxDocFreqPercent' must be a fraction");
      refused("maxDocFreqPercent", 7, "'maxDocFreqPercent' must be a fraction");
      refused("maxDocFreqPercent", 1.5, "'maxDocFreqPercent' must be a fraction");

      assertThatThrownBy(() -> new MoreLikeThisConfig().setMaxDocFreqPercent(Float.NaN)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("'maxDocFreqPercent' must be a fraction");
    }

    // Regression: #14749, #14750
    @Test
    void theBoundsOfEachRangeAreAccepted() {
      final MoreLikeThisConfig config = MoreLikeThisConfig.fromOptions(new FunctionOptions("test",
          Map.of("minTermFreq", 0, "minDocFreq", 0, "minWordLen", 0, "maxWordLen", 0, "maxQueryTerms", 1, "maxSourceDocs", 1,
              "maxDocFreqPercent", 1.0), MoreLikeThisConfig.OPTION_KEYS));

      assertThat(config.getMaxQueryTerms()).isEqualTo(1);
      assertThat(config.getMaxSourceDocs()).isEqualTo(1);
      assertThat(config.getMaxDocFreqPercent()).isEqualTo(1.0f);
      assertThat(new MoreLikeThisConfig().setMaxDocFreqPercent(null).getMaxDocFreqPercent()).isNull();
      assertThat(similar("{minTermFreq: 0, minDocFreq: 0, maxQueryTerms: 1, maxDocFreqPercent: 1.0}")).containsExactly(1);
    }

    // Regression: #14749, #14750
    @Test
    void aWordLengthRangeNoTermCanFitIsRefused() {
      final String message = "'minWordLen' (6) must not be greater than 'maxWordLen' (3)";
      assertThatThrownBy(() -> MoreLikeThisConfig.fromOptions(
          new FunctionOptions("test", Map.of("minWordLen", 6, "maxWordLen", 3), MoreLikeThisConfig.OPTION_KEYS)))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject().put("minWordLen", 6).put("maxWordLen", 3)))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
      assertThatThrownBy(() -> similar("{minTermFreq: 1, minDocFreq: 1, minWordLen: 6, maxWordLen: 3}")).hasStackTraceContaining(message);

      // maxWordLen 0 means no maximum, and a range of one length is a valid range
      assertThat(MoreLikeThisConfig.fromJSON(new JSONObject().put("minWordLen", 6).put("maxWordLen", 0)).getMinWordLen()).isEqualTo(6);
      assertThat(similar("{minTermFreq: 1, minDocFreq: 1, minWordLen: 5, maxWordLen: 5}")).containsExactly(1);
      // the setters can still be chained in any order: the pair is checked once every option is applied
      assertThat(new MoreLikeThisConfig().setMaxWordLen(3).setMinWordLen(6).setMaxWordLen(8).getMinWordLen()).isEqualTo(6);
    }

    // Regression: #14749, #14750
    @Test
    void aNullMaxDocFreqPercentMeansNoLimit() {
      final Map<String, Object> options = new HashMap<>();
      options.put("maxDocFreqPercent", null);
      assertThat(MoreLikeThisConfig.fromOptions(new FunctionOptions("test", options, MoreLikeThisConfig.OPTION_KEYS))
          .getMaxDocFreqPercent()).isNull();
      assertThat(MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": null}")).getMaxDocFreqPercent()).isNull();
      assertThat(similar("{minTermFreq: 1, minDocFreq: 1, maxDocFreqPercent: null}")).containsExactly(1);
    }

    // Regression: #14749, #14750
    @Test
    void theJsonFormReadsMaxDocFreqPercentLikeTheMapForm() {
      // a string holding a number is read as the number, as the map form and the other JSON options do, never silently ignored
      assertThat(MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"0.5\"}")).getMaxDocFreqPercent()).isEqualTo(0.5f);
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"7\"}")))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'maxDocFreqPercent' must be a fraction");
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": \"half\"}")))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxDocFreqPercent'");
      // an array is no number, even with one element
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxDocFreqPercent\": [0.5]}")))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxDocFreqPercent'");
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject("{\"maxQueryTerms\": [5]}")))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'maxQueryTerms'");
    }

    // Regression: #14749, #14750
    @Test
    void theJsonFormRefusesAnIntegerOptionThatIsNotAWholeInt() {
      // narrowed with intValue(), -0.5 read as 0 and -4294967295 as 1, both passing the range check
      for (final String json : List.of("{\"minTermFreq\": -0.5}", "{\"maxQueryTerms\": -4294967295}", "{\"maxQueryTerms\": 2.5}"))
        assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject(json))).as(json).isInstanceOf(CommandSQLParsingException.class)
            .hasMessageContaining("must be an integer");

      final MoreLikeThisConfig config = MoreLikeThisConfig.fromJSON(new JSONObject("{\"minTermFreq\": 0, \"maxQueryTerms\": 1, \"other\": 7}"));
      assertThat(config.getMinTermFreq()).isEqualTo(0);
      assertThat(config.getMaxQueryTerms()).isEqualTo(1);
    }

    private void refused(final String option, final Number value, final String message) {
      assertThatThrownBy(() -> MoreLikeThisConfig.fromOptions(
          new FunctionOptions("test", Map.of(option, value), MoreLikeThisConfig.OPTION_KEYS))).as(option + " " + value)
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
      assertThatThrownBy(() -> MoreLikeThisConfig.fromJSON(new JSONObject().put(option, value))).as(option + " " + value)
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
      // the SQL function answers the same refusal, not a raw "Illegal Capacity" or an empty result
      final String options = option.startsWith("min") && option.endsWith("Freq") ?
          "{" + option + ": " + value + "}" :
          "{minTermFreq: 1, minDocFreq: 1, " + option + ": " + value + "}";
      assertThatThrownBy(() -> similar(options)).as(option + " " + value)
          .hasStackTraceContaining(message);
    }

    private List<Integer> similar(final String options) {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT id FROM D WHERE SEARCH_INDEX_MORE('D[t]', [" + source + "], " + options + ") = true ORDER BY id")) {
        while (rs.hasNext())
          ids.add(rs.next().<Integer>getProperty("id"));
      }
      return ids;
    }
  }
}
