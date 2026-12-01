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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14147: a range clause ({@code [a TO d]}, {@code title:{a TO c}}) and the match-all query {@code *:*} were parsed and then
 * dropped by the executor, so a range inside an AND made the whole query empty and inside an exclusion excluded nothing. They are
 * evaluated now: a range over the index's tokens between its bounds, and every indexed record.
 * <p>
 * Two oracles. On one indexed property the answers are the ones Lucene gives for the same texts with the same analyzer and parser,
 * through each path the search takes: a BM25 index over several buckets, one over a single bucket, a CLASSIC index, and the per-record
 * evaluation of a RID list. On two indexed properties the answers are the ones Neo4j 5.26.34 gave for the same documents and the same
 * queries (its fulltext indexes are Lucene, searched across every indexed property).
 */
class Issue14147FullTextRangeTest extends TestHelper {
  // digits, a token that reads as a qualified key, mixed case, non-ASCII and the ends of the alphabet are where the bounds of a range
  // and the order of the keys can go wrong
  private static final String[] TEXTS = { "apple", "banana cherry", "cherry date", "date elderberry", "fig grape", "grape apple", "kiwi",
      "lemon mango", "12 apples", "5 pears", "zebra", "Apple Banana", "caf\u00e9 cr\u00e8me", "x:y z", "b", "c", "d", "bz", "nomatch", "c d" };

  private static final List<String> TYPES = List.of("Multi", "Single", "Classic");

  private static final List<String> QUERIES = List.of(//
      "[a TO c]", "{a TO c}", "[apple TO banana]", "{apple TO banana}", "[apple TO apple]", "{apple TO apple}", "[b TO b]", "[banana TO *]",
      "{banana TO *}", "[* TO cherry]", "[* TO *]", "[5 TO 9]", "[0 TO 5]", "{0 TO 5}", "[0 TO 9999]", "[A TO C]", "[w TO z]", "[c TO a]",
      "t:[a TO c]", "t:{a TO c}", "[caf TO cag]", //
      "cherry AND [a TO d]", "+cherry +[a TO d]", "cherry AND [x TO z]", "cherry -[a TO c]", "cherry -{a TO c}", "cherry OR [x TO z]",
      "[a TO c] AND NOT [b TO c]", "[a TO b] [y TO z]", "+[a TO c] +[b TO d]", "[a TO c]^2 grape", "grape -[a TO c]^3", "(apple OR [x TO z]) -[a TO b]",
      "*:*", "*:* -apple", "apple AND *:*", "apple OR *:*", "+*:* -apple", "*:* AND NOT [a TO c]", "apple -*:*", "-apple *:*", "(*:*)");

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      createType("Multi", 4, "");
      createType("Single", 1, "");
      createType("Classic", 4, " METADATA {\"similarity\": \"CLASSIC\"}");
      for (final String type : TYPES)
        for (int k = 0; k < TEXTS.length; k++)
          database.command("sql", "INSERT INTO " + type + " SET k = ?, t = ?", k, TEXTS[k]);

      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.id INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.title STRING");
      database.command("sql", "CREATE PROPERTY Doc.body STRING");
      database.command("sql", "CREATE INDEX ON Doc (title, body) FULL_TEXT");
      final String[][] docs = { { "The quick brown fox", "jumps over the lazy dog" }, { "Quick thinking", "a brown bear is quick" },
          { "Lazy Sunday", "the dog sleeps all day" }, { "Fox hunting", "foxes and hounds" },
          { "Brown-eyed girl", "a quick-witted girl named Brown" }, { "Database internals", "B-tree storage and LSM-tree storage engines" },
          { "Graph databases", "graph database systems store nodes and edges" }, { "Caf\u00e9 culture", "r\u00e9sum\u00e9 of a na\u00efve coffee drinker" },
          { "foo bar", "foo-bar foo_bar foobar FooBar" }, { "The The", "and or not to be" } };
      for (int i = 0; i < docs.length; i++)
        database.command("sql", "INSERT INTO Doc SET id = ?, title = ?, body = ?", i + 1, docs[i][0], docs[i][1]);
    });
  }

  @Test
  void everyPathAnswersAsLucene() throws Exception {
    final Map<String, Set<Integer>> lucene = lucene(QUERIES);
    for (final String query : QUERIES)
      for (final String type : TYPES)
        assertThat(search(type, query)).as(type + ": " + query).isEqualTo(lucene.get(query));
  }

  @Test
  void theRangesAreNotEmptyWhereLuceneFindsRecords() throws Exception {
    // guards the comparison above against passing by both sides answering nothing
    final Map<String, Set<Integer>> lucene = lucene(List.of("[a TO c]", "{a TO c}", "[5 TO 9]", "*:*", "cherry -[a TO c]"));
    assertThat(lucene.get("[a TO c]")).isNotEmpty();
    assertThat(lucene.get("{a TO c}")).isNotEmpty().isNotEqualTo(lucene.get("[a TO c]"));
    assertThat(lucene.get("[5 TO 9]")).containsExactlyInAnyOrder(9);
    assertThat(lucene.get("*:*")).hasSize(TEXTS.length);
    // "banana cherry" holds banana, which is in the range; "cherry date" holds no token of it
    assertThat(lucene.get("cherry -[a TO c]")).containsExactly(2);
  }

  @Test
  void thePerRecordEvaluationAgreesWithTheIndex() {
    for (final String type : List.of("Multi", "Single")) {
      final String rids = database.query("sql", "SELECT @rid AS rid FROM " + type).stream()
          .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ", "[", "]"));
      for (final String query : QUERIES)
        assertThat(searchIndex(rids, type + "[t]", query)).as(type + ": " + query).isEqualTo(search(type, query));
    }
  }

  /** The cases of the issue over its documents, with Neo4j 5.26.34's answers. */
  @Test
  void twoIndexedPropertiesAnswerAsNeo4j() {
    assertThat(searchDocs("title:[a TO d]")).containsExactly(1, 5, 8, 9);
    assertThat(searchDocs("[a TO d]")).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    assertThat(searchDocs("{a TO c}")).containsExactly(1, 2, 3, 4, 5, 6, 7, 9, 10);
    assertThat(searchDocs("quick AND title:[a TO d]")).containsExactly(1, 5);
    assertThat(searchDocs("quick -title:[a TO c]")).containsExactly(2);
    assertThat(searchDocs("quick OR title:[a TO c]")).containsExactly(1, 2, 5, 9);
    assertThat(searchDocs("*:*")).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    assertThat(searchDocs("quick AND *:*")).containsExactly(1, 2, 5);
    assertThat(searchDocs("*:* -quick")).containsExactly(3, 4, 6, 7, 8, 9, 10);
  }

  private void createType(final String type, final int buckets, final String metadata) {
    database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
    database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
    database.command("sql", "CREATE PROPERTY " + type + ".t STRING");
    database.command("sql", "CREATE INDEX ON " + type + " (t) FULL_TEXT" + metadata);
  }

  private Set<Integer> search(final String type, final String query) {
    return searchIndex(type, type + "[t]", query);
  }

  private Set<Integer> searchIndex(final String target, final String index, final String query) {
    final Set<Integer> keys = new TreeSet<>();
    try (final ResultSet rs = database.query("sql", "SELECT k FROM " + target + " WHERE SEARCH_INDEX('" + index + "', :q) = true",
        Map.of("q", query))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        keys.add(row.<Integer>getProperty("k"));
      }
    }
    return keys;
  }

  private Set<Integer> searchDocs(final String query) {
    final Set<Integer> ids = new TreeSet<>();
    try (final ResultSet rs = database.query("sql", "SELECT id FROM Doc WHERE SEARCH_INDEX('Doc[title,body]', :q) = true",
        Map.of("q", query))) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  /** What Lucene answers for each query, on the same texts, with the same analyzer and the same parser. */
  private static Map<String, Set<Integer>> lucene(final List<String> queries) throws Exception {
    final Map<String, Set<Integer>> answers = new HashMap<>();
    try (final ByteBuffersDirectory directory = new ByteBuffersDirectory(); final StandardAnalyzer analyzer = new StandardAnalyzer()) {
      try (final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
        for (int k = 0; k < TEXTS.length; k++) {
          final Document document = new Document();
          document.add(new StoredField("k", k));
          document.add(new TextField("t", TEXTS[k], Field.Store.NO));
          writer.addDocument(document);
        }
      }
      try (final DirectoryReader reader = DirectoryReader.open(directory)) {
        final IndexSearcher searcher = new IndexSearcher(reader);
        final StoredFields storedFields = searcher.storedFields();
        for (final String query : queries) {
          final Set<Integer> keys = new TreeSet<>();
          for (final ScoreDoc hit : searcher.search(new QueryParser("t", analyzer).parse(query), 1000).scoreDocs)
            keys.add(storedFields.document(hit.doc).getField("k").numericValue().intValue());
          answers.put(query, keys);
        }
      }
    }
    return answers;
  }
}
