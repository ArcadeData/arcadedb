/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DefaultDataEncryption;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.function.sql.vector.RecordPredicateRidSet;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.RIDFilter;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Predicate;
import javax.crypto.KeyGenerator;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A keyword search scoped to a tenant, {@code (group:"g1") AND (x y z)}, is answered by {@link FullTextTopKSearch} with the
 * required term probed and the disjunction walked with MaxScore. The answer must stay that of the general path: the same
 * documents, in the same order, with the same scores.
 */
class FullTextTopKRequiredTermTest extends TestHelper {
  private static final int VOCABULARY = 300;

  @Test
  void requiredTermInFrontOfADisjunctionEqualsTheGeneralPath() {
    for (final int buckets : new int[] { 1, 4 }) {
      final String type = "Doc" + buckets;
      create(type, buckets, 3_000, 5 + buckets);
      final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, type + "[body,grp]");
      final Random random = new Random(buckets);
      for (int q = 0; q < 60; q++) {
        final String keywords = words(random, 1 + random.nextInt(12));
        final String group = "g" + random.nextInt(4);
        final String[] shapes = { "(grp:\"" + group + "\") AND (" + keywords + ")", "grp:" + group + " AND (" + keywords + ")",
            "(grp:\"" + group + "\") AND (" + keywords + ") AND (grp:\"g" + random.nextInt(4) + "\")" };
        for (final String query : shapes)
          for (final int limit : new int[] { 1, 10, 100, -1 })
            assertSame(index, query, limit, new HashSet<>(Arrays.asList(keywords.split(" "))).size() >= 2);
      }
    }
  }

  @Test
  void aGroupNoDocumentHoldsAnswersNothing() {
    create("DocNone", 2, 500, 9);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "DocNone[body,grp]");
    final Map<RID, Float> top = FullTextSearch.search(index, "(grp:\"nope\") AND (" + word(1) + " " + word(2) + ")", 10,
        WorkGuard.forCommandDeadline(null), null, null);
    assertThat(top).isEmpty();
  }

  @Test
  void theShapeIsRecognised() {
    create("DocShape", 1, 50, 3);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "DocShape[body,grp]");
    final LSMTreeFullTextIndex bucket = FullTextSearch.getBucketIndexes(index).getFirst();
    final FullTextQueryExecutor.TermShape shape = new FullTextQueryExecutor(bucket, WorkGuard.forCommandDeadline(null), null,
        null).termShape("(grp:\"g1\") AND (" + word(1) + " " + word(2) + ")");
    assertThat(shape).isNotNull();
    assertThat(shape.required()).hasSize(1);
    assertThat(shape.tokens()).hasSize(3);
    // a negation or a phrase in front of the disjunction keeps the general path
    assertThat(new FullTextQueryExecutor(bucket, WorkGuard.forCommandDeadline(null), null, null).termShape(
        "-grp:g1 AND (" + word(1) + " " + word(2) + ")")).isNull();
    // one distinct keyword is a conjunction of terms, repeated or not: `(x x)` keeps the general path as `(x)` does
    assertThat(new FullTextQueryExecutor(bucket, WorkGuard.forCommandDeadline(null), null, null).termShape(
        "(grp:\"g1\") AND (" + word(1) + ")")).isNull();
    assertThat(new FullTextQueryExecutor(bucket, WorkGuard.forCommandDeadline(null), null, null).termShape(
        "(grp:\"g1\") AND (" + word(1) + " " + word(1) + ")")).isNull();
  }

  @Test
  void aRepeatedKeywordAnswersAsTheGeneralPath() {
    create("DocRepeat", 4, 1_000, 11);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "DocRepeat[body,grp]");
    for (final int limit : new int[] { 1, 10, 100, -1 }) {
      assertSame(index, "(grp:\"g1\") AND (" + word(0) + " " + word(0) + ")", limit, false);
      assertSame(index, "(grp:\"g1\") AND (" + word(0) + " " + word(0) + " " + word(1) + ")", limit, true);
    }
  }

  /**
   * Two distinct required tokens that both match: every one of them is probed and adds its largest contribution to the MaxScore
   * bound, and a document lacking either is no match.
   */
  @Test
  void twoDistinctRequiredTermsEqualTheGeneralPath() {
    final String type = "DocTwoRequired";
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 3");
      database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".grp STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (body, grp) FULL_TEXT");
    });
    final Random random = new Random(42);
    final String[] keywords = { "kwone", "kwtwo", "kwthree" };
    database.transaction(() -> {
      for (int i = 0; i < 2_000; i++) {
        final StringBuilder body = new StringBuilder(words(random, 2 + random.nextInt(20)));
        // the required tokens with varying frequencies, so their contributions differ from document to document
        for (int r = i % 2 == 0 ? 1 + random.nextInt(3) : 0; r > 0; --r)
          body.append(" reqone");
        for (int r = i % 3 == 0 ? 1 + random.nextInt(3) : 0; r > 0; --r)
          body.append(" reqtwo");
        for (int k = random.nextInt(4); k > 0; --k)
          body.append(' ').append(keywords[random.nextInt(keywords.length)]);
        database.newDocument(type).set("body", body.toString()).set("grp", "g" + (i % 4)).save();
      }
    });
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, type + "[body,grp]");

    final String bothRequired = "reqone AND reqtwo AND (kwone kwtwo kwthree)";
    final FullTextQueryExecutor.TermShape shape = new FullTextQueryExecutor(FullTextSearch.getBucketIndexes(index).getFirst(),
        WorkGuard.forCommandDeadline(null), null, null).termShape(bothRequired);
    assertThat(shape).isNotNull();
    assertThat(shape.required()).containsExactlyInAnyOrder("reqone", "reqtwo");

    for (final String query : new String[] { bothRequired, "(grp:\"g0\") AND reqone AND (kwone kwtwo)",
        "reqtwo AND reqone AND (kwthree^2 kwone)" }) {
      assertThat(FullTextSearch.searchMatchingFirst(FullTextSearch.getBucketIndexes(index), query, -1,
          WorkGuard.forCommandDeadline(null), null, null)).as("matches of %s", query).isNotEmpty();
      for (final int limit : new int[] { 1, 5, 50, -1 })
        assertSame(index, query, limit, true);
    }
  }

  private void assertSame(final TypeIndex index, final String query, final int limit, final boolean expectTopK) {
    final Map<RID, Float> top = FullTextSearch.search(index, query, limit, WorkGuard.forCommandDeadline(null), null, null);
    final Map<RID, Float> general = FullTextSearch.searchMatchingFirst(FullTextSearch.getBucketIndexes(index), query, limit,
        WorkGuard.forCommandDeadline(null), null, null);
    if (limit < 1) {
      assertThat(top).as(query).isEqualTo(general);
      return;
    }
    final List<Map.Entry<RID, Float>> expected = ranked(general, limit);
    assertThat(ranked(top, limit)).as("best %d of %s", limit, query).isEqualTo(expected);
    // The top-k path keeps one best `limit` across buckets. A query with one distinct keyword is a conjunction of terms, which
    // the general path answers (each bucket's best matches), so there only the ranking is compared.
    final boolean topK = new FullTextQueryExecutor(FullTextSearch.getBucketIndexes(index).getFirst(),
        WorkGuard.forCommandDeadline(null), null, null).termShape(query) != null;
    assertThat(topK).as("top-k path taken for %s", query).isEqualTo(expectTopK);
    if (topK)
      assertThat(top.size()).as("kept for %s", query).isEqualTo(expected.size());
    else
      assertThat(top.size()).as("kept for %s", query).isGreaterThanOrEqualTo(expected.size());
  }

  private static List<Map.Entry<RID, Float>> ranked(final Map<RID, Float> scores, final int limit) {
    final List<Map.Entry<RID, Float>> entries = new ArrayList<>();
    for (final Map.Entry<RID, Float> e : scores.entrySet())
      entries.add(Map.entry(new RID(e.getKey().getBucketId(), e.getKey().getPosition()), e.getValue()));
    entries.sort(Comparator.<Map.Entry<RID, Float>, Float>comparing(Map.Entry::getValue).reversed().thenComparing(Map.Entry::getKey));
    return entries.subList(0, Math.min(limit, entries.size()));
  }

  private void create(final String type, final int buckets, final int documents, final long seed) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
      database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".grp STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (body, grp) FULL_TEXT");
    });
    final Random random = new Random(seed);
    for (int from = 0; from < documents; from += 500) {
      final int start = from;
      database.transaction(() -> {
        for (int i = start; i < Math.min(documents, start + 500); i++)
          database.newDocument(type).set("body", words(random, 4 + random.nextInt(40))).set("grp", "g" + random.nextInt(4)).save();
      });
    }
  }

  private static String word(final int i) {
    return "w" + i + "x";
  }

  private static String words(final Random random, final int count) {
    final StringBuilder b = new StringBuilder();
    for (int i = 0; i < count; i++)
      b.append(word(Math.min(VOCABULARY - 1, (int) Math.floor(Math.pow(VOCABULARY + 1, random.nextDouble())) - 1))).append(' ');
    return b.toString().trim();
  }

  /*
   * Issue #12458: a BM25 search of a disjunction of terms with a limit read and scored every match before it kept the best k. It is
   * now answered from primitive posting arrays read once, with MaxScore pruning against one threshold shared by every bucket
   * ({@link FullTextTopKSearch}). The answer must stay exactly that of the general path: the same documents, in the same order,
   * with the same scores to the last bit.
   */
  private static final int      DISJUNCTION_VOCABULARY = 400;
  private static final String[] WORDS                 = new String[DISJUNCTION_VOCABULARY];

  static {
    final String[] syllables = { "ka", "lo", "mi", "ren", "tor", "vel", "zen", "dal", "fen", "gri", "por", "sul" };
    for (int i = 0; i < DISJUNCTION_VOCABULARY; i++)
      WORDS[i] = syllables[i % 12] + syllables[(i / 12) % 12] + syllables[(i / 144) % 12] + "x";
  }

  private void disableBackgroundCompaction() {
    // this test compacts the indexes itself, so the engine must not hold a compaction reservation of its own
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
  }

  // Regression: #12458
  @Test
  void topKEqualsTheGeneralPathAcrossBuckets() {
    disableBackgroundCompaction();
    createCorpus("Doc", 8, 3_000, 11);
    assertSameAnswers("Doc[body]", null, 21);
  }

  // Regression: #12458
  @Test
  void topKEqualsTheGeneralPathOnOneBucket() {
    disableBackgroundCompaction();
    createCorpus("Doc", 1, 1_500, 12);
    assertSameAnswers("Doc[body]", null, 22);
  }

  // Regression: #12458
  @Test
  void postingsAreReadUnderDataEncryption() throws Exception {
    disableBackgroundCompaction();
    // with data encryption the count of an index entry's values is stored encrypted, the RIDs are not
    final KeyGenerator keyGenerator = KeyGenerator.getInstance("AES");
    keyGenerator.init(256);
    database.setDataEncryption(DefaultDataEncryption.useDefaults(keyGenerator.generateKey()));
    createCorpus("Doc", 4, 800, 28);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    assertThat(FullTextSearch.search(index, WORDS[0] + " " + WORDS[1], -1)).isNotEmpty();
    assertSameAnswers("Doc[body]", null, 29);
  }

  // Regression: #12458
  @Test
  void deletionsAndUpdatesInLaterTransactionsAreApplied() {
    disableBackgroundCompaction();
    createCorpus("Doc", 4, 2_000, 13);
    final Random random = new Random(14);
    // removals and re-additions in separate transactions, so the index holds deletion markers in front of older postings
    for (int round = 0; round < 5; round++) {
      database.transaction(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Doc")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final int pick = random.nextInt(10);
            if (pick == 0)
              row.getRecord().get().delete();
            else if (pick == 1)
              row.getRecord().get().asDocument().modify().set("body", randomBody(random)).save();
          }
        }
      });
    }
    assertSameAnswers("Doc[body]", null, 23);

    // a deleted document is never answered
    final List<RID> deleted = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc LIMIT 50")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          deleted.add(row.getIdentity().get());
          row.getRecord().get().delete();
        }
      }
    });
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    for (int q = 0; q < 20; q++) {
      final Map<RID, Float> all = FullTextSearch.search(index, query(new Random(q), 5), -1);
      assertThat(all.keySet()).doesNotContainAnyElementsOf(deleted);
    }
  }

  // Regression: #12458
  @Test
  void compactedAndMutablePostingsTogether() {
    disableBackgroundCompaction();
    createCorpus("Doc", 4, 2_000, 15);
    compactAll("Doc[body]");
    // newer postings and deletion markers on the mutable pages, older ones in the compacted series
    final Random random = new Random(16);
    database.transaction(() -> {
      for (int i = 0; i < 300; i++)
        insert("Doc", "n" + i, randomBody(random));
    });
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE id LIKE 'd1%'")) {
        while (rs.hasNext())
          rs.next().getRecord().get().delete();
      }
    });
    assertSameAnswers("Doc[body]", null, 24);
  }

  // Regression: #12458
  @Test
  void uncommittedChangesOfTheTransactionAreSeen() {
    disableBackgroundCompaction();
    createCorpus("Doc", 4, 1_000, 17);
    database.transaction(() -> {
      final String rare = WORDS[DISJUNCTION_VOCABULARY - 1];
      insert("Doc", "fresh", rare + " " + rare + " " + rare);
      final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
      final Map<RID, Float> top = FullTextSearch.search(index, rare + " " + WORDS[3], 5);
      final List<RID> general = rankedDisjunction(general(index, rare + " " + WORDS[3], 5, null), 5);
      assertThat(rankedDisjunction(top, 5)).isEqualTo(general);
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE id = 'fresh'")) {
        assertThat(top).containsKey(rs.next().getIdentity().get());
      }
      assertSameAnswers("Doc[body]", null, 25);
    });
  }

  // Regression: #12458
  @Test
  void boostsAndFieldRestrictionsKeepTheirScores() {
    disableBackgroundCompaction();
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article BUCKETS 4");
      database.command("sql", "CREATE PROPERTY Article.id STRING");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
    });
    final Random random = new Random(18);
    for (int batch = 0; batch < 4; batch++)
      database.transaction(() -> {
        for (int i = 0; i < 250; i++) {
          final MutableDocument doc = database.newDocument("Article");
          doc.set("id", "a" + i);
          doc.set("title", randomBody(random).substring(0, 30));
          doc.set("body", randomBody(random));
          doc.save();
        }
      });

    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Article[title,body]");
    final String[] queries = { WORDS[2] + "^3 " + WORDS[5], "title:" + WORDS[1] + " body:" + WORDS[4] + "^2 " + WORDS[9],
        "(" + WORDS[1] + " " + WORDS[7] + ") " + WORDS[30] };
    for (final String q : queries) {
      assertThat(FullTextTopKSearch.search(FullTextSearch.getBucketIndexes(index), q, 10, WorkGuard.forCommandDeadline(null), null,
          null)).as("'%s' is a disjunction of terms", q).isNotNull();
      for (final int limit : new int[] { 1, 10, -1 })
        assertSameAnswer(index, q, limit, null);
      for (final int limit : new int[] { 3, -1 })
        assertSameAnswer(index, q, limit, List.of("title"));
    }
  }

  // Regression: #12458
  @Test
  void otherQueryShapesKeepTheGeneralPath() {
    disableBackgroundCompaction();
    createCorpus("Doc", 2, 200, 19);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    final String a = WORDS[1];
    final String b = WORDS[2];
    for (final String q : new String[] { "+" + a + " " + b, a + " AND " + b, "\"" + a + " " + b + "\"", a.substring(0, 3) + "*",
        "-" + a + " " + b, a + "~1", "/" + a + "/" }) {
      assertThat(FullTextTopKSearch.search(FullTextSearch.getBucketIndexes(index), q, 10, WorkGuard.forCommandDeadline(null), null,
          null)).as("'%s' is not a disjunction of terms", q).isNull();
    }
  }

  // Regression: #12458
  @Test
  void aLimitBeyondTheMatchesAllocatesForTheMatches() {
    disableBackgroundCompaction();
    createCorpus("Doc", 2, 300, 30);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    final String q = WORDS[0] + " " + WORDS[1];
    // the heap grows with what it keeps, not to the limit a caller asks
    assertThat(FullTextSearch.search(index, q, Integer.MAX_VALUE)).isEqualTo(FullTextSearch.search(index, q, -1));
  }

  // Regression: #12458
  @Test
  void theSharedThresholdPrunesTheMatches() {
    disableBackgroundCompaction();
    createCorpus("Doc", 8, 4_000, 20);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    // many common words: most documents match, and only a few can be among the best ten
    final StringBuilder q = new StringBuilder();
    for (int i = 0; i < 30; i++)
      q.append(WORDS[i]).append(' ');
    final int matches = FullTextSearch.search(index, q.toString(), -1).size();

    final long[] exactScores = new long[1];
    final Map<RID, Float> top = FullTextTopKSearch.search(FullTextSearch.getBucketIndexes(index), q.toString(), 10,
        WorkGuard.forCommandDeadline(null), null, null, exactScores);
    final long scored = exactScores[0];

    assertThat(top).hasSize(10);
    assertThat(rankedDisjunction(top, 10)).isEqualTo(rankedDisjunction(general(index, q.toString(), 10, null), 10));
    assertThat(matches).isGreaterThan(3_000);
    assertThat(scored).as("documents scored exactly for the best 10 of %d matches", matches).isLessThan(matches / 2);

    // without a limit no list is probed: every score is the token-order sum of the walk, with no lookup per document and token
    final long[] unboundedLookups = new long[1];
    final Map<RID, Float> all = FullTextTopKSearch.search(FullTextSearch.getBucketIndexes(index), q.toString(), -1,
        WorkGuard.forCommandDeadline(null), null, null, unboundedLookups);
    assertThat(all).hasSize(matches).isEqualTo(general(index, q.toString(), -1, null));
    assertThat(unboundedLookups[0]).as("documents looked up token by token without a limit").isZero();
  }

  // Regression: #15355
  @Test
  void aPredicateOnTheRecordsKeepsTheTopKPath() {
    disableBackgroundCompaction();
    createCorpus("Doc", 4, 4_000, 31);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    final StringBuilder q = new StringBuilder();
    for (int i = 0; i < 30; i++)
      q.append(WORDS[i]).append(' ');
    final Map<RID, Float> unfiltered = general(index, q.toString(), -1, null);

    // predicates no index lists: one that keeps half the matches, one that rejects the best of them, one that rejects all
    final List<RID> bestFirst = rankedDisjunction(unfiltered, unfiltered.size());
    final Set<RID> best = new HashSet<>(bestFirst.subList(0, unfiltered.size() / 2));
    final List<Predicate<Document>> predicates = List.of(record -> record.getIdentity().getPosition() % 2 == 0,
        record -> !best.contains(record.getIdentity()), record -> false);
    for (final Predicate<Document> predicate : predicates) {
      final Map<RID, Float> expected = new HashMap<>();
      for (final Map.Entry<RID, Float> match : unfiltered.entrySet())
        if (predicate.test(database.lookupByRID(match.getKey(), true).asDocument()))
          expected.put(match.getKey(), match.getValue());

      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      final RIDFilter filter = RIDFilter.resolve(List.of(), RecordPredicateRidSet.matching(predicate, context), context);
      final Map<RID, Float> top = FullTextTopKSearch.search(FullTextSearch.getBucketIndexes(index), q.toString(), 10,
          WorkGuard.forCommandDeadline(null), null, filter);

      // the best matches the predicate accepts, with the scores of the unfiltered search
      assertThat(top).as("a predicate on the records is answered by the top-k path").isNotNull();
      assertThat(rankedEntries(top, 10)).isEqualTo(rankedEntries(expected, 10));
    }
  }

  // Regression: #15355
  @Test
  void aPredicateAnIndexListsLoadsNoRecordItDecides() {
    disableBackgroundCompaction();
    create("DocListed", 4, 3_000, 41);
    database.transaction(() -> database.command("sql", "CREATE INDEX ON DocListed (grp) NOTUNIQUE"));
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "DocListed[body,grp]");
    final List<LSMTreeFullTextIndex> bucketIndexes = FullTextSearch.getBucketIndexes(index);
    final String q = word(0) + " " + word(1) + " " + word(2) + " " + word(3);
    final Map<RID, Float> unfiltered = general(index, q, -1, null);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    int inGroup = 0;
    final Map<RID, Float> expectedExact = new HashMap<>();
    final Map<RID, Float> expectedSuperset = new HashMap<>();
    for (final Map.Entry<RID, Float> match : unfiltered.entrySet()) {
      final Document record = database.lookupByRID(match.getKey(), true).asDocument();
      if (!"g1".equals(record.getString("grp")))
        continue;
      ++inGroup;
      expectedExact.put(match.getKey(), match.getValue());
      if (record.getString("body").contains(word(1)))
        expectedSuperset.put(match.getKey(), match.getValue());
    }
    assertThat(expectedSuperset.size()).isBetween(10, expectedExact.size() - 1);

    // the index answers the whole predicate: every bucket is decided by its listing, and the search loads no record
    final RIDFilter exact = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of(Map.of("grp", "g1"), null, "test", context), context);
    long before = readRecords();
    Map<RID, Float> top = FullTextTopKSearch.search(bucketIndexes, q, 10, WorkGuard.forCommandDeadline(null), null, exact);
    assertThat(readRecords() - before).as("records loaded with an exact listing").isZero();
    assertThat(top).isNotNull();
    assertThat(rankedEntries(top, 10)).isEqualTo(rankedEntries(expectedExact, 10));
    for (final LSMTreeFullTextIndex bucketIndex : bucketIndexes)
      assertThat(exact.decidesBucket(bucketIndex.getAssociatedBucketId())).isTrue();

    // the index answers one conjunct only: the listing is a superset, and only records it holds are loaded to be tested
    final RIDFilter superset = RIDFilter.resolve(List.of(),
        RecordPredicateRidSet.of("grp = 'g1' AND body LIKE '%" + word(1) + "%'", null, "test", context), context);
    before = readRecords();
    top = FullTextTopKSearch.search(bucketIndexes, q, 10, WorkGuard.forCommandDeadline(null), null, superset);
    assertThat(readRecords() - before).as("records loaded with a superset listing").isBetween(1L, (long) inGroup);
    assertThat(top).isNotNull();
    assertThat(rankedEntries(top, 10)).isEqualTo(rankedEntries(expectedSuperset, 10));
    for (final LSMTreeFullTextIndex bucketIndex : bucketIndexes)
      assertThat(superset.decidesBucket(bucketIndex.getAssociatedBucketId())).isFalse();
  }

  // Regression: #15355
  @Test
  void acceptsLoadingLoadsARecordOnlyWhereNoListingDecides() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Item BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Item.grp STRING");
      database.command("sql", "CREATE PROPERTY Item.n INTEGER");
      database.command("sql", "CREATE INDEX ON Item (grp) NOTUNIQUE");
      for (int i = 0; i < 20; i++)
        database.newDocument("Item").set("grp", i % 2 == 0 ? "even" : "odd").set("n", i).save();
    });
    final int bucketId = database.getSchema().getType("Item").getBuckets(false).getFirst().getFileId();
    final Map<RID, Integer> numbers = new HashMap<>();
    database.iterateType("Item", false).forEachRemaining(record -> numbers.put(record.getIdentity(), record.asDocument().getInteger("n")));
    assertThat(numbers).hasSize(20);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    // no predicate: the RID decides, as accepts() does
    final RIDFilter none = RIDFilter.resolve(List.of(), context);
    long before = readRecords();
    for (final RID rid : numbers.keySet())
      assertThat(none.acceptsLoading(rid)).isTrue();
    assertThat(readRecords() - before).isZero();

    // a predicate no index lists: every record is loaded to be tested
    final RIDFilter unlisted = RIDFilter.resolve(List.of(),
        RecordPredicateRidSet.matching(record -> record.getInteger("n") % 2 == 0, context), context);
    unlisted.listBucket(bucketId, numbers.size());
    assertThat(unlisted.decidesBucket(bucketId)).isFalse();
    before = readRecords();
    for (final Map.Entry<RID, Integer> entry : numbers.entrySet())
      assertThat(unlisted.acceptsLoading(entry.getKey())).isEqualTo(entry.getValue() % 2 == 0);
    assertThat(readRecords() - before).isEqualTo(numbers.size());

    // an exact listing decides the bucket: no record is loaded
    final RIDFilter exact = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of(Map.of("grp", "even"), null, "test", context), context);
    exact.listBucket(bucketId, numbers.size());
    assertThat(exact.decidesBucket(bucketId)).isTrue();
    before = readRecords();
    for (final Map.Entry<RID, Integer> entry : numbers.entrySet())
      assertThat(exact.acceptsLoading(entry.getKey())).isEqualTo(entry.getValue() % 2 == 0);
    assertThat(readRecords() - before).isZero();

    // a superset listing rejects what it does not hold without a load, and loads what it holds to test it
    final RIDFilter superset = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of("grp = 'even' AND n >= 10", null, "test", context),
        context);
    superset.listBucket(bucketId, numbers.size());
    assertThat(superset.decidesBucket(bucketId)).isFalse();
    before = readRecords();
    for (final Map.Entry<RID, Integer> entry : numbers.entrySet())
      assertThat(superset.acceptsLoading(entry.getKey())).isEqualTo(entry.getValue() % 2 == 0 && entry.getValue() >= 10);
    assertThat(readRecords() - before).isEqualTo(10);
  }

  // Regression: #15355. The top-k walk does not count a bucket's matches, so the listing is read against an upper bound of them: a
  // listing longer than the longest posting list but no longer than the matches is read, as the general path reads it, rather than
  // refused for a load of every candidate. It is read only where a candidate would enter the heap, and never without a limit
  @Test
  void aListingIsReadAgainstAnUpperBoundOfTheMatchesWhereACandidateCompetes() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Split BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Split.body STRING");
      database.command("sql", "CREATE PROPERTY Split.grp STRING");
      database.command("sql", "CREATE INDEX ON Split (body) FULL_TEXT");
      database.command("sql", "CREATE INDEX ON Split (grp) NOTUNIQUE");
      // first bucket: every document holds one of the two words, three times in a short text (the best scores); 30 of its 40 are g1,
      // more than either word's 20 postings
      for (int i = 0; i < 40; i++)
        database.newDocument("Split").set("body", i % 2 == 0 ? "alpha alpha alpha" : "beta beta beta").set("grp", i < 30 ? "g1" : "g2")
            .save("Split_0");
      // second bucket: one occurrence in a long text, so none of its documents can enter the best five of the first bucket
      for (int i = 0; i < 40; i++)
        database.newDocument("Split").set("body", "alpha " + "filler ".repeat(20 + i)).set("grp", "g1").save("Split_1");
    });
    final int best = database.getSchema().getBucketByName("Split_0").getFileId();
    final int worst = database.getSchema().getBucketByName("Split_1").getFileId();
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Split[body]");
    final List<LSMTreeFullTextIndex> bucketIndexes = FullTextSearch.getBucketIndexes(index);
    assertThat(bucketIndexes.getFirst().getAssociatedBucketId()).as("the bucket of the best matches is scored first").isEqualTo(best);
    final String q = "alpha beta";

    final Map<RID, Float> expected = new HashMap<>();
    for (final Map.Entry<RID, Float> match : general(index, q, -1, null).entrySet())
      if ("g1".equals(database.lookupByRID(match.getKey(), true).asDocument().getString("grp")))
        expected.put(match.getKey(), match.getValue());

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final RIDFilter filter = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of(Map.of("grp", "g1"), null, "test", context), context);
    final long before = readRecords();
    final Map<RID, Float> top = FullTextTopKSearch.search(bucketIndexes, q, 5, WorkGuard.forCommandDeadline(null), null, filter);
    assertThat(readRecords() - before).as("records loaded with an exact listing longer than the longest posting list").isZero();
    assertThat(top).isNotNull();
    assertThat(rankedEntries(top, 5)).isEqualTo(rankedEntries(expected, 5));
    assertThat(filter.decidesBucket(best)).as("the bucket whose candidates enter the heap is listed").isTrue();
    assertThat(filter.decidesBucket(worst)).as("a bucket none of whose candidates enters the heap reads no listing").isFalse();

    // without a limit every match would enter the heap and be tested on its loaded record: the general path keeps the search
    final RIDFilter unbounded = RIDFilter.resolve(List.of(), RecordPredicateRidSet.matching(record -> true, context), context);
    assertThat(FullTextTopKSearch.search(bucketIndexes, q, -1, WorkGuard.forCommandDeadline(null), null, unbounded)).isNull();
  }

  // Regression: #15355. Scores that rise with the position make every candidate of the walk beat the heap: tested as they entered
  // it, every match's record was loaded. Tested in the order of their scores, only about the limit are
  @Test
  void scoresRisingWithThePositionLoadOnlyTheCandidatesTestedInScoreOrder() {
    final int documents = 600;
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Rising BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Rising.body STRING");
      database.command("sql", "CREATE PROPERTY Rising.enabled BOOLEAN");
      database.command("sql", "CREATE INDEX ON Rising (body) FULL_TEXT");
      // each document shorter than the one before it: the scores rise in position order
      for (int i = 0; i < documents; i++)
        database.newDocument("Rising").set("body", "common " + "filler ".repeat(documents - i)).set("enabled", i % 4 != 0).save();
    });
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Rising[body]");
    final List<LSMTreeFullTextIndex> bucketIndexes = FullTextSearch.getBucketIndexes(index);
    final Map<RID, Float> expected = new HashMap<>();
    for (final Map.Entry<RID, Float> match : general(index, "common", -1, null).entrySet())
      if (database.lookupByRID(match.getKey(), true).asDocument().getBoolean("enabled"))
        expected.put(match.getKey(), match.getValue());
    final List<RID> ascending = new ArrayList<>(rankedDisjunction(expected, expected.size()));
    ascending.sort(Comparator.naturalOrder());
    assertThat(rankedDisjunction(expected, 3)).as("the scores rise with the position")
        .containsExactly(ascending.get(ascending.size() - 1), ascending.get(ascending.size() - 2), ascending.get(ascending.size() - 3));

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final RIDFilter filter = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of(Map.of("enabled", true), null, "test", context),
        context);
    final long before = readRecords();
    final Map<RID, Float> top = FullTextTopKSearch.search(bucketIndexes, "common", 10, WorkGuard.forCommandDeadline(null), null, filter);
    assertThat(readRecords() - before).as("records loaded for the best 10 of " + documents + " matches").isLessThanOrEqualTo(30L);
    assertThat(rankedEntries(top, 10)).isEqualTo(rankedEntries(expected, 10));
  }

  // Regression: #15355. A predicate that rejects most of the best matches grows the window it tests in score order, then, past its
  // cap, tests the candidates as they enter a heap of the limit: the answer is the same either way, and so is the general path's
  @Test
  void aSelectivePredicateAnswersTheSameThroughEveryWindowAndTheFallback() {
    disableBackgroundCompaction();
    createCorpus("Doc", 4, 4_000, 37);
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, "Doc[body]");
    final List<LSMTreeFullTextIndex> bucketIndexes = FullTextSearch.getBucketIndexes(index);
    final StringBuilder q = new StringBuilder();
    for (int i = 0; i < 20; i++)
      q.append(WORDS[i]).append(' ');
    final Map<RID, Float> unfiltered = general(index, q.toString(), -1, null);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    // one match in 50 passes, so the best 10 that pass rank far below the best 10 matches
    final Predicate<Document> rare = record -> record.getIdentity().getPosition() % 50 == 7;
    final Map<RID, Float> expected = new HashMap<>();
    for (final Map.Entry<RID, Float> match : unfiltered.entrySet())
      if (rare.test(database.lookupByRID(match.getKey(), true).asDocument()))
        expected.put(match.getKey(), match.getValue());
    assertThat(expected.size()).isGreaterThan(10);

    for (final int maxTestedWindow : new int[] { 1 << 16, 64, 10 }) {
      final RIDFilter filter = RIDFilter.resolve(List.of(), RecordPredicateRidSet.matching(rare, context), context);
      final Map<RID, Float> top = FullTextTopKSearch.search(bucketIndexes, q.toString(), 10, WorkGuard.forCommandDeadline(null), null,
          filter, maxTestedWindow);
      assertThat(rankedEntries(top, 10)).as("tested window capped at " + maxTestedWindow).isEqualTo(rankedEntries(expected, 10));
    }
  }

  // Regression: #15355. The predicate remembers its verdict on a RID, but the record a caller returns is tested again: under
  // READ_COMMITTED a commit since the first test may have changed it
  @Test
  void aRecordReturnedIsTestedOnItsOwnImage() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Image BUCKETS 1");
      database.newDocument("Image").set("n", 0).save();
    });
    final RID rid = database.iterateType("Image", false).next().getIdentity();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final RIDFilter filter = RIDFilter.resolve(List.of(), RecordPredicateRidSet.of("n % 2 = 0", null, "test", context), context);
    assertThat(filter.acceptsLoading(rid)).isTrue();

    database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("n", 1).save());

    assertThat(filter.acceptsRecord(database.lookupByRID(rid, true))).as("the image returned fails the predicate").isFalse();
    assertThat(filter.acceptsLoading(rid)).as("and the verdict remembered is the one of that image").isFalse();
  }

  private long readRecords() {
    return ((Number) ((DatabaseInternal) database).getStats().get("readRecord")).longValue();
  }

  // Regression: #12458
  @Test
  void sqlTopKIsThePrefixOfTheUnboundedOrder() {
    disableBackgroundCompaction();
    createCorpus("Doc", 8, 2_000, 26);
    final Random random = new Random(27);
    for (int i = 0; i < 20; i++) {
      final String q = query(random, 1 + random.nextInt(12));
      final List<String> limited = ids("SELECT id, $score FROM Doc WHERE SEARCH_INDEX('Doc[body]', ?) = true ORDER BY $score DESC, @rid "
          + "LIMIT 7", q);
      final List<String> unbounded = ids("SELECT id, $score FROM Doc WHERE SEARCH_INDEX('Doc[body]', ?) = true ORDER BY $score DESC, @rid",
          q);
      assertThat(limited).isEqualTo(unbounded.subList(0, Math.min(7, unbounded.size())));
    }
  }

  private List<String> ids(final String sql, final String q) {
    final List<String> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, q)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.add(row.getProperty("id") + "=" + row.getProperty("$score"));
      }
    }
    return ids;
  }

  private void assertSameAnswers(final String indexName, final List<String> restrictedFields, final long seed) {
    final TypeIndex index = FullTextSearch.resolveFullTextIndex(database, indexName);
    final Random random = new Random(seed);
    for (int q = 0; q < 40; q++) {
      final String query = query(random, 1 + random.nextInt(25));
      for (final int limit : new int[] { 1, 10, 50, -1 })
        assertSameAnswer(index, query, limit, restrictedFields);
    }
  }

  private void assertSameAnswer(final TypeIndex index, final String query, final int limit, final List<String> restrictedFields) {
    final Map<RID, Float> top = FullTextSearch.search(index, query, limit, WorkGuard.forCommandDeadline(null), restrictedFields, null);
    final Map<RID, Float> general = general(index, query, limit, restrictedFields);
    if (limit < 1) {
      assertThat(top).as("every match of '%s'", query).isEqualTo(general);
      return;
    }
    // the general path keeps each bucket's best `limit`; their best `limit` overall is the answer
    final List<Map.Entry<RID, Float>> expected = rankedEntries(general, limit);
    final List<Map.Entry<RID, Float>> actual = rankedEntries(top, limit);
    assertThat(top.size()).as("matches kept for '%s' limit %d", query, limit).isEqualTo(expected.size());
    assertThat(actual).as("best %d of '%s'", limit, query).isEqualTo(expected);
  }

  private static Map<RID, Float> general(final TypeIndex index, final String query, final int limit,
      final List<String> restrictedFields) {
    return FullTextSearch.searchMatchingFirst(FullTextSearch.getBucketIndexes(index), query, limit, WorkGuard.forCommandDeadline(null),
        restrictedFields, null);
  }

  private static List<RID> rankedDisjunction(final Map<RID, Float> scores, final int limit) {
    final List<RID> rids = new ArrayList<>();
    for (final Map.Entry<RID, Float> e : rankedEntries(scores, limit))
      rids.add(e.getKey());
    return rids;
  }

  private static List<Map.Entry<RID, Float>> rankedEntries(final Map<RID, Float> scores, final int limit) {
    final List<Map.Entry<RID, Float>> entries = new ArrayList<>();
    for (final Map.Entry<RID, Float> e : scores.entrySet())
      entries.add(Map.entry(new RID(e.getKey().getBucketId(), e.getKey().getPosition()), e.getValue()));
    entries.sort(Comparator.<Map.Entry<RID, Float>, Float>comparing(Map.Entry::getValue).reversed()
        .thenComparing(Map.Entry::getKey));
    return entries.subList(0, Math.min(limit, entries.size()));
  }

  private void createCorpus(final String type, final int buckets, final int documents, final long seed) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
      database.command("sql", "CREATE PROPERTY " + type + ".id STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (body) FULL_TEXT");
    });
    final Random random = new Random(seed);
    for (int batch = 0; batch < documents; batch += 500) {
      final int from = batch;
      database.transaction(() -> {
        for (int i = from; i < Math.min(documents, from + 500); i++)
          insert(type, "d" + i, randomBody(random));
      });
    }
  }

  private void insert(final String type, final String id, final String body) {
    final MutableDocument doc = database.newDocument(type);
    doc.set("id", id);
    doc.set("body", body);
    doc.save();
  }

  /** A body drawn from a Zipf vocabulary, so that a few words are in most documents and most words in a few. */
  private static String randomBody(final Random random) {
    final int length = 5 + random.nextInt(60);
    final StringBuilder body = new StringBuilder();
    for (int i = 0; i < length; i++)
      body.append(WORDS[zipf(random)]).append(' ');
    return body.toString();
  }

  private static int zipf(final Random random) {
    return Math.min(DISJUNCTION_VOCABULARY - 1, (int) Math.floor(Math.pow(DISJUNCTION_VOCABULARY + 1, random.nextDouble())) - 1);
  }

  private static String query(final Random random, final int words) {
    final String[] picked = new String[words];
    for (int i = 0; i < words; i++)
      picked[i] = WORDS[random.nextInt(DISJUNCTION_VOCABULARY)];
    return String.join(" ", Arrays.asList(picked));
  }

  private void compactAll(final String indexName) {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(indexName);
    for (final Index bucketIndex : typeIndex.getIndexesOnBuckets()) {
      try {
        assertThat(((IndexInternal) bucketIndex).scheduleCompaction()).isTrue();
        ((IndexInternal) bucketIndex).compact();
      } catch (final Exception e) {
        throw new RuntimeException(e);
      }
    }
  }
}
