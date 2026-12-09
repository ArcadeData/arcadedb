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

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.FullTextIndexMetadata;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A fuzzy term of a full-text query chooses the terms it expands to once, over every bucket a search walks, and matches them from the
 * postings the choosing walk read:
 * <ul>
 *   <li>#12477: the matching read the postings of the chosen terms a second time, and with the default prefix length of 0 the choosing
 *   walk is a full scan of each bucket, so a fuzzy query read up to twice the postings of the index;</li>
 *   <li>#12478: a logical index over several types chose the best {@code fuzzyMaxExpansions} terms of each type, so a fuzzy term over
 *   k types expanded to up to k times as many terms as one Lucene (Neo4j) index over those labels does.</li>
 * </ul>
 * The postings read are counted by a JVM-wide test counter of {@link FullTextQueryExecutor}: asserting on it is safe only because
 * this module's tests run sequentially in one fork, as for {@link FullTextSearch}'s own test counter.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class FullTextFuzzyExpansionsOnceTest extends TestHelper {
  /** Far more terms within one edit of "abcd" than a fuzzy term may expand to, each in one document of its own. */
  private static final List<String> TOKENS = tokens();

  // Regression: #12477
  @Test
  void aFuzzyClauseReadsThePostingsOfASeveralBucketTypeOnce() {
    createType("Doc", 4);
    final TypeIndex typeIndex = typeIndex("Doc");
    final long postings = postingsOf(typeIndex);

    FullTextQueryExecutor.resetPostingsReadForTesting();
    final Map<RID, Float> matches = FullTextSearch.search(typeIndex, "abcd~1", -1);
    final long read = FullTextQueryExecutor.getPostingsReadForTesting();

    assertThat(matches).hasSize(FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS);
    // with a prefix length of 0 the choosing walk reads every posting once; matching the chosen terms reads none again
    assertThat(read).as("%d postings read by a fuzzy clause over an index of %d postings", read, postings).isEqualTo(postings);
  }

  // Regression: #12477
  @Test
  void aFuzzyClauseReadsThePostingsOfAOneBucketTypeOnce() {
    createType("Single", 1);
    final TypeIndex typeIndex = typeIndex("Single");
    final long postings = postingsOf(typeIndex);

    FullTextQueryExecutor.resetPostingsReadForTesting();
    final Map<RID, Float> matches = FullTextSearch.search(typeIndex, "abcd~1", -1);
    final long read = FullTextQueryExecutor.getPostingsReadForTesting();

    assertThat(matches).hasSize(FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS);
    assertThat(read).as("%d postings read by a fuzzy clause over an index of %d postings", read, postings).isEqualTo(postings);
  }

  // Regression: #12478
  @Test
  void aLogicalIndexOverSeveralTypesExpandsAFuzzyTermToTheBestTermsOfAllOfThem() throws Exception {
    createLogicalIndex();

    final Set<Integer> expected = lucene("abcd~1");
    assertThat(expected).hasSize(FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS);

    // the engine entry point the HTTP, gRPC and MCP full-text services call
    final Set<Integer> found = new HashSet<>();
    for (final RID rid : FullTextSearch.search(FullTextSearch.resolveFullTextIndexes(database, "docs"), "abcd~1", -1).keySet())
      found.add(rid.asDocument().getInteger("k"));
    assertThat(found).hasSize(FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS).isEqualTo(expected);

    // openCypher, as Neo4j answers it from one index over both labels
    final Set<Integer> cypher = new HashSet<>();
    try (final ResultSet rs = database.query("opencypher",
        "CALL db.index.fulltext.queryNodes('docs', 'abcd~1', {limit: 100000}) YIELD node RETURN node.k AS k")) {
      while (rs.hasNext())
        cypher.add(rs.next().<Integer>getProperty("k"));
    }
    assertThat(cypher).isEqualTo(expected);

    // SQL
    assertThat(keysOf("SELECT k FROM Doc WHERE SEARCH_INDEX('docs', 'abcd~1') = true")).isEqualTo(expected);
  }

  // Regression: #12478
  @Test
  void aLogicalIndexReadsThePostingsOfEveryTypeOnceForAFuzzyTerm() {
    createLogicalIndex();
    final List<TypeIndex> members = FullTextSearch.resolveFullTextIndexes(database, "docs");
    assertThat(members).hasSize(2);
    long postings = 0L;
    for (final TypeIndex member : members)
      postings += postingsOf(member);

    FullTextQueryExecutor.resetPostingsReadForTesting();
    final Map<RID, Float> matches = FullTextSearch.search(members, "abcd~1", -1);
    final long read = FullTextQueryExecutor.getPostingsReadForTesting();

    assertThat(matches).hasSize(FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS);
    assertThat(read).as("%d postings read by a fuzzy clause over indexes of %d postings", read, postings).isEqualTo(postings);
  }

  // Regression: #12478
  @Test
  void aLogicalIndexStillMatchesTheTermsOfAQueryWithoutAFuzzyClause() {
    createLogicalIndex();
    // a term of each type, and a wildcard spanning both
    assertThat(keysOf("SELECT k FROM Doc WHERE SEARCH_INDEX('docs', 'abcd') = true")).containsExactly(0);
    assertThat(keysOf("SELECT k FROM Doc WHERE SEARCH_INDEX('docs', 'abcd OR " + TOKENS.get(1) + "') = true"))
        .containsExactlyInAnyOrder(0, 1);
    assertThat(keysOf("SELECT k FROM Doc WHERE SEARCH_INDEX('docs', 'abc*') = true"))
        .hasSize((int) TOKENS.stream().filter(t -> t.startsWith("abc")).count());
  }

  /** Two types under one logical index, the tokens dealt between them so each holds far more near terms than the cap. */
  private void createLogicalIndex() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE VERTEX TYPE Article EXTENDS Doc BUCKETS 2");
      database.command("sql", "CREATE VERTEX TYPE Post EXTENDS Doc BUCKETS 2");
      database.command("opencypher", "CREATE FULLTEXT INDEX docs FOR (n:Article|Post) ON EACH [n.t]");
      for (int k = 0; k < TOKENS.size(); k++)
        database.command("sql", "INSERT INTO " + (k % 2 == 0 ? "Article" : "Post") + " SET k = ?, t = ?", k, TOKENS.get(k));
    });
    final long withinOneEdit = TOKENS.stream().filter(t -> FullTextQueryExecutor.fuzzyDistance(t, "abcd", true, 1) <= 1).count();
    assertThat(withinOneEdit / 2).isGreaterThan(2L * FullTextIndexMetadata.DEFAULT_FUZZY_MAX_EXPANSIONS);
  }

  private void createType(final String type, final int buckets) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
      database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".t STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (t) FULL_TEXT");
      for (int k = 0; k < TOKENS.size(); k++)
        database.command("sql", "INSERT INTO " + type + " SET k = ?, t = ?", k, TOKENS.get(k) + " common");
    });
  }

  private TypeIndex typeIndex(final String type) {
    return database.getSchema().getType(type).getIndexesByProperties("t").getFirst();
  }

  private static long postingsOf(final TypeIndex typeIndex) {
    long postings = 0L;
    for (final Index bucket : typeIndex.getIndexesOnBuckets())
      postings += bucket.countEntries();
    return postings;
  }

  private Set<Integer> keysOf(final String sql) {
    final Set<Integer> keys = new HashSet<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        keys.add(rs.next().<Integer>getProperty("k"));
    }
    return keys;
  }

  /** What one Lucene index over every document answers, with Lucene's default fuzzy max expansions. */
  private static Set<Integer> lucene(final String queryText) throws Exception {
    final Analyzer analyzer = new StandardAnalyzer();
    try (final ByteBuffersDirectory directory = new ByteBuffersDirectory()) {
      try (final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
        for (int k = 0; k < TOKENS.size(); k++) {
          final Document document = new Document();
          document.add(new StoredField("k", k));
          document.add(new TextField("t", TOKENS.get(k), Field.Store.NO));
          writer.addDocument(document);
        }
      }
      final Set<Integer> keys = new HashSet<>();
      try (final DirectoryReader reader = DirectoryReader.open(directory)) {
        final IndexSearcher searcher = new IndexSearcher(reader);
        final StoredFields stored = searcher.storedFields();
        for (final ScoreDoc hit : searcher.search(new QueryParser("t", analyzer).parse(queryText), 100_000).scoreDocs)
          keys.add(stored.document(hit.doc).getField("k").numericValue().intValue());
      }
      return keys;
    }
  }

  private static List<String> tokens() {
    final Set<String> tokens = new LinkedHashSet<>();
    final String base = "abcd";
    tokens.add(base);
    for (int i = 0; i < base.length(); i++)
      for (char c = 'a'; c <= 'z'; c++) {
        // one substitution, one insertion, one deletion
        tokens.add(base.substring(0, i) + c + base.substring(i + 1));
        tokens.add(base.substring(0, i) + c + base.substring(i));
        tokens.add(base.substring(0, i) + base.substring(i + 1));
      }
    for (char c = 'a'; c <= 'z'; c++)
      tokens.add(base + c);
    // two edits
    for (char c = 'a'; c <= 'z'; c++)
      tokens.add("zz" + c + "d");
    tokens.add("zzzz");
    return new ArrayList<>(tokens);
  }
}
