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
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.LowerCaseFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for Lucene query syntax support in full-text indexes.
 */
class FullTextQuerySyntaxTest extends TestHelper {

  @Test
  void booleanMust() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'java programming language'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'java database'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'programming tutorial'");
    });

    database.transaction(() -> {
      // +java +programming requires BOTH terms
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', '+java +programming') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Only Doc1 has both "java" AND "programming"
      assertThat(titles).containsExactly("Doc1");
    });
  }

  @Test
  void booleanMustNot() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'java programming'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'java python'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'python scripting'");
    });

    database.transaction(() -> {
      // java -python: must have java, must NOT have python
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', 'java -python') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Only Doc1 has java without python
      assertThat(titles).containsExactly("Doc1");
    });
  }

  @Test
  void phraseQuery() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'java programming language'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'programming java is fun'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'python scripting'");
    });

    database.transaction(() -> {
      // Phrase query: "java programming" (exact sequence: the terms in order and adjacent, issue #12165)
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', '\"java programming\"') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Only Doc1 has the terms in that order; Doc2 has both words the other way round
      assertThat(titles).containsExactly("Doc1");
    });
  }

  @Test
  void prefixWildcard() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'database management'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'datastore engine'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'python programming'");
    });

    database.transaction(() -> {
      // Suffix wildcard: data* should match database, datastore
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', 'data*') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      assertThat(titles).containsExactlyInAnyOrder("Doc1", "Doc2");
    });
  }

  @Test
  void fuzzyQuery() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'database management'");
    });

    database.transaction(() -> {
      // Fuzzy query: databse~ should match "database" (typo tolerance)
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', 'databse~') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      assertThat(titles).containsExactly("Doc1");
    });
  }

  @Test
  void fieldSpecificQuery() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      // Multi-property index for field-specific queries
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Java Guide', body = 'Learn programming basics'");
      database.command("sql", "INSERT INTO Article SET title = 'Python Tutorial', body = 'Java programming guide'");
    });

    database.transaction(() -> {
      // Field-specific: title:java should only match title field
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'title:java') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Only first doc has "java" in title
      assertThat(titles).containsExactly("Java Guide");
    });
  }

  @Test
  void combinedBooleanAndPhrase() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'multi model database for enterprise'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'multi model nosql database'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'relational database system'");
    });

    database.transaction(() -> {
      // Combined: must have phrase "multi model", must NOT have "nosql"
      final ResultSet result = database.query("sql",
          """
              SELECT title FROM Article WHERE SEARCH_INDEX('Article[content]', '+"multi model" -nosql') = true""");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Doc1 has "multi model" without "nosql"
      // Doc2 has "multi model" but also has "nosql" (excluded)
      assertThat(titles).containsExactly("Doc1");
    });
  }

  // ===== Issue #7000 =====
  // Regression test for issue #7000: the full-text query path and the indexing path derived the posting key and the
  // term normalization independently, and drifted apart in three places.
  // <ol>
  //   <li>a field-qualified PHRASE query looked every term up by its bare text, so {@code title:"..."} also matched a
  //   document carrying the phrase only in {@code body};</li>
  //   <li>a field qualifier on a multi-property index was used verbatim, while the postings of a {@code BY ITEM}
  //   property are prefixed with the modifier-qualified name the index declares, so {@code keywords:x} never matched;</li>
  //   <li>wildcard, prefix, fuzzy and regexp terms were unconditionally lower-cased, while the postings are produced by
  //   the configured analyzer, so on a case-preserving analyzer {@code Fo*} could never reach the stored {@code Foo}.</li>
  // </ol>

  @Test
  @DisplayName("#7000 field qualified phrase is restricted to its field")
  void fieldQualifiedPhraseIsRestrictedToItsField() {
    final DocumentType article = database.getSchema().createDocumentType("Article");
    article.createProperty("title", Type.STRING);
    article.createProperty("body", Type.STRING);
    database.command("sql", "CREATE INDEX Article_ft ON Article (title, body) FULL_TEXT");

    database.transaction(() -> {
      database.newDocument("Article").set("title", "Java Programming").set("body", "An introduction to the language").save();
      database.newDocument("Article").set("title", "Python Guide")
          .set("body", "Java programming is what the other article is about").save();
    });

    // THE SINGLE-TERM FORM IS RESTRICTED TO THE FIELD...
    assertThat(titles("SELECT title FROM Article WHERE SEARCH_INDEX('Article_ft', 'title:java') = true"))
        .containsExactly("Java Programming");

    // ...AND THE PHRASE FORM OF THE SAME QUERY MUST BE TOO
    assertThat(titles("SELECT title FROM Article WHERE SEARCH_INDEX('Article_ft', 'title:\"java programming\"') = true"))
        .as("a phrase qualified to 'title' must not match a document carrying the phrase only in 'body'")
        .containsExactly("Java Programming");

    // THE UNQUALIFIED PHRASE STILL SEES BOTH FIELDS
    assertThat(titles("SELECT title FROM Article WHERE SEARCH_INDEX('Article_ft', '\"java programming\"') = true"))
        .containsExactlyInAnyOrder("Java Programming", "Python Guide");

    // A PHRASE QUALIFIED TO THE OTHER FIELD REACHES THE OTHER DOCUMENT ONLY
    assertThat(titles("SELECT title FROM Article WHERE SEARCH_INDEX('Article_ft', 'body:\"java programming\"') = true"))
        .containsExactly("Python Guide");
  }

  @Test
  @DisplayName("#7000 field qualified clause reaches aby item property")
  void fieldQualifiedClauseReachesAByItemProperty() {
    final DocumentType metadata = database.getSchema().createDocumentType("Metadata");
    metadata.createProperty("title", Type.STRING);
    metadata.createProperty("keywords", Type.LIST);
    database.command("sql", "CREATE INDEX Metadata_ft ON Metadata (title, keywords BY ITEM) FULL_TEXT");

    database.transaction(() -> {
      database.newDocument("Metadata").set("title", "First").set("keywords", List.of("graph", "database")).save();
      database.newDocument("Metadata").set("title", "Second graph").set("keywords", List.of("vector")).save();
    });

    // THE UNQUALIFIED QUERY MATCHES BOTH (ONE BY KEYWORD, ONE BY TITLE)...
    assertThat(titles("SELECT title FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'graph') = true"))
        .containsExactlyInAnyOrder("First", "Second graph");

    // ...AND THE QUALIFIED ONE MUST REACH THE BY ITEM PROPERTY BY ITS DECLARED NAME
    assertThat(titles("SELECT title FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'keywords:graph') = true"))
        .as("a 'keywords:' qualifier must reach the postings of the 'keywords BY ITEM' property")
        .containsExactly("First");
    assertThat(titles("SELECT title FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'keywords:gra*') = true"))
        .as("the same rule applies to the prefix form")
        .containsExactly("First");
    assertThat(titles("SELECT title FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'title:graph') = true"))
        .containsExactly("Second graph");

    // THE DIRECT LOOKUP PATH (CONTAINSTEXT) ALREADY RESOLVED THE QUALIFIER: THE TWO PATHS MUST AGREE
    assertThat(titles("SELECT title FROM Metadata WHERE keywords CONTAINSTEXT 'graph'")).containsExactly("First");
  }

  /**
   * A per-field boost is declared under the property name the index carries, which for a BY ITEM property is the
   * modifier-qualified one: the executor has to look the boost up under that spelling too, or SEARCH_INDEX drops it
   * while the direct CONTAINSTEXT path applies it.
   */
  @Test
  @DisplayName("#7000 a boost on aby item property reaches the field qualified query")
  void aBoostOnAByItemPropertyReachesTheFieldQualifiedQuery() {
    final DocumentType metadata = database.getSchema().createDocumentType("Metadata");
    metadata.createProperty("name", Type.STRING);
    metadata.createProperty("title", Type.STRING);
    metadata.createProperty("keywords", Type.LIST);
    database.command("sql", "CREATE INDEX Metadata_ft ON Metadata (title, keywords BY ITEM) FULL_TEXT METADATA "
        + "{\"similarity\": \"BM25\", \"keywords by item_boost\": 5.0}");

    // THE TWO DOCUMENTS ARE SYMMETRIC (ONE TOKEN PER FIELD), SO ONLY THE BOOST CAN TELL THEIR SCORES APART
    database.transaction(() -> {
      database.newDocument("Metadata").set("name", "inTitle").set("title", "java").set("keywords", List.of("other")).save();
      database.newDocument("Metadata").set("name", "inKeywords").set("title", "other").set("keywords", List.of("java")).save();
    });

    final float keywordScore = score("SELECT name, $score FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'keywords:java') = true",
        "inKeywords");
    final float titleScore = score("SELECT name, $score FROM Metadata WHERE SEARCH_INDEX('Metadata_ft', 'title:java') = true",
        "inTitle");
    assertThat(keywordScore).as("the boosted BY ITEM field must outscore the unboosted one").isGreaterThan(titleScore);
  }

  @Test
  @DisplayName("#7000 non exact terms are normalized by the analyzer not lower cased")
  void nonExactTermsAreNormalizedByTheAnalyzerNotLowerCased() {
    final DocumentType doc = database.getSchema().createDocumentType("Doc");
    doc.createProperty("content", Type.STRING);
    database.command("sql", "CREATE INDEX Doc_ft ON Doc (content) FULL_TEXT METADATA {\"analyzer\": "
        + "\"org.apache.lucene.analysis.core.WhitespaceAnalyzer\"}");

    database.transaction(() -> {
      database.newDocument("Doc").set("content", "Foo Bar").save();
      database.newDocument("Doc").set("content", "foo baz").save();
    });

    // EXACT TERMS GO THROUGH THE ANALYZER ON BOTH SIDES, SO THEY ARE CASE-SENSITIVE HERE
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Foo') = true")).containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'foo') = true")).containsExactly("foo baz");

    // THE NON-EXACT FORMS MUST FOLD THE SAME WAY THE ANALYZER DOES, I.E. NOT AT ALL FOR A WHITESPACE ANALYZER
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Fo*') = true"))
        .as("prefix: the stored token is 'Foo', a query folded to 'fo*' can never reach it").containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'F?o') = true"))
        .as("wildcard").containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Fooo~1') = true"))
        .as("fuzzy").containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', '/Fo+/') = true"))
        .as("regexp").containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'fo*') = true"))
        .as("a lower-case prefix reaches the lower-case token only").containsExactly("foo baz");
  }

  @Test
  @DisplayName("#7000 non exact terms still fold on the default analyzer")
  void nonExactTermsStillFoldOnTheDefaultAnalyzer() {
    final DocumentType doc = database.getSchema().createDocumentType("Doc");
    doc.createProperty("content", Type.STRING);
    database.command("sql", "CREATE INDEX Doc_ft ON Doc (content) FULL_TEXT");

    database.transaction(() -> database.newDocument("Doc").set("content", "Foo Bar").save());

    // GUARD AGAINST OVER-FIXING: THE STANDARD ANALYZER LOWER-CASES, SO A MIXED-CASE PATTERN MUST STILL MATCH
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Fo*') = true")).containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'F?o') = true")).containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Fooo~1') = true")).containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', '/Fo+/') = true")).containsExactly("Foo Bar");
  }

  private float score(final String query, final String expectedName) {
    try (final ResultSet rs = database.query("sql", query)) {
      assertThat(rs.hasNext()).isTrue();
      final Result result = rs.next();
      assertThat(result.<String>getProperty("name")).isEqualTo(expectedName);
      assertThat(rs.hasNext()).isFalse();
      return ((Number) result.getProperty("$score")).floatValue();
    }
  }

  /**
   * Folds every token it stores (lower case), but only normalizes a query pattern the same way when asked under the field
   * the write path tokenizes under: under any other field name the pattern is left as it is.
   */
  public static final class FieldAwareAnalyzer extends Analyzer {
    @Override
    protected TokenStreamComponents createComponents(final String fieldName) {
      final Tokenizer source = new WhitespaceTokenizer();
      return new TokenStreamComponents(source, new LowerCaseFilter(source));
    }

    @Override
    protected TokenStream normalize(final String fieldName, final TokenStream in) {
      return LSMTreeFullTextIndex.ANALYZED_FIELD.equals(fieldName) ? new LowerCaseFilter(in) : in;
    }
  }

  /**
   * The write path analyzes every property under one Lucene field name. A field-aware analyzer folds by that name, so
   * the query side has to normalize a non-exact term under the same one rather than under the query's own qualifier, or
   * the pattern is folded differently from the tokens it has to match.
   */
  @Test
  @DisplayName("#7000 non exact terms are normalized under the field the write path tokenizes under")
  void nonExactTermsAreNormalizedUnderTheFieldTheWritePathTokenizesUnder() {
    final DocumentType doc = database.getSchema().createDocumentType("Doc");
    doc.createProperty("content", Type.STRING);
    doc.createProperty("extra", Type.STRING);
    database.command("sql", "CREATE INDEX Doc_ft ON Doc (content, extra) FULL_TEXT METADATA {\"analyzer\": \""
        + FieldAwareAnalyzer.class.getName() + "\"}");

    database.transaction(() -> database.newDocument("Doc").set("content", "Foo Bar").set("extra", "none").save());

    // THE STORED TOKENS ARE LOWER CASE, WHATEVER THE PROPERTY
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'content:foo') = true")).containsExactly("Foo Bar");

    // A MIXED-CASE PATTERN REACHES THEM ONLY IF IT IS FOLDED UNDER THE FIELD THE WRITE PATH USED
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'content:Fo*') = true")).as("prefix")
        .containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'content:F?o') = true")).as("wildcard")
        .containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'content:Fooo~1') = true")).as("fuzzy")
        .containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'content:/Fo+/') = true")).as("regexp")
        .containsExactly("Foo Bar");
    assertThat(contents("SELECT content FROM Doc WHERE SEARCH_INDEX('Doc_ft', 'Fo*') = true")).as("unqualified prefix")
        .containsExactly("Foo Bar");
  }

  private List<String> titles(final String query) {
    return column(query, "title");
  }

  private List<String> contents(final String query) {
    return column(query, "content");
  }

  private List<String> column(final String query, final String property) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty(property));
    }
    return values;
  }

  /*
   * Issue #12165: a phrase matches its terms at the positions the query gives them, within the slop, as Lucene's PhraseQuery does,
   * and a fuzzy term counts a transposition of two adjacent characters as one edit, as Lucene's FuzzyQuery does by default. The
   * expected answers are the ones Lucene 10.6 gives on the same documents with the same analyzer.
   */
  private void createPhraseDocs() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 3");
      database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.t STRING");
      database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT");
      insert("Doc", 1, "machine learning");
      insert("Doc", 2, "learning machine");
      insert("Doc", 3, "machine one two three learning");
      insert("Doc", 4, "learning about machine learning");
      insert("Doc", 5, "machine machine learning");
      insert("Doc", 6, "the form");
      insert("Doc", 7, "tigre");

      database.command("sql", "CREATE DOCUMENT TYPE En");
      database.command("sql", "CREATE PROPERTY En.k INTEGER");
      database.command("sql", "CREATE PROPERTY En.t STRING");
      database.command("sql",
          "CREATE INDEX ON En (t) FULL_TEXT METADATA {\"analyzer\": \"org.apache.lucene.analysis.en.EnglishAnalyzer\"}");
      insert("En", 1, "machine of learning");
      insert("En", 2, "machine learning");
      insert("En", 3, "machines of the learning");

      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.k INTEGER");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      database.command("sql", "INSERT INTO Article SET k = 1, title = 'machine', body = 'learning'");
      database.command("sql", "INSERT INTO Article SET k = 2, title = 'notes', body = 'machine learning'");
    });
  }

  // Regression: #12165
  @Test
  void aPhraseMatchesItsTermsInOrderAndAdjacent() {
    createPhraseDocs();
    assertThat(search("Doc", "\"machine learning\"").keySet()).containsExactlyInAnyOrder(1, 4, 5);
    assertThat(search("Doc", "\"learning machine\"").keySet()).containsExactly(2);
    assertThat(search("Doc", "\"machine machine\"").keySet()).containsExactly(5);
  }

  // Regression: #12165
  @Test
  void theSlopBoundsHowFarTheTermsMayMove() {
    createPhraseDocs();
    assertThat(search("Doc", "\"machine learning\"~1").keySet()).containsExactlyInAnyOrder(1, 4, 5);
    assertThat(search("Doc", "\"machine learning\"~2").keySet()).containsExactlyInAnyOrder(1, 2, 4, 5);
    assertThat(search("Doc", "\"machine learning\"~3").keySet()).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
    assertThat(search("Doc", "\"learning machine\"~2").keySet()).containsExactlyInAnyOrder(1, 2, 4, 5);
    // a term repeated in the phrase needs as many occurrences
    assertThat(search("Doc", "\"machine machine\"~1").keySet()).containsExactly(5);
    assertThat(search("Doc", "\"learning learning\"~3").keySet()).containsExactly(4);
  }

  // Regression: #12165
  /**
   * A phrase repeating one term many times, with a large slop, over a record holding the term as often: placing the repeated term
   * must not try every order of its positions (review of #12180). The timeout is a hang detector only.
   */
  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aPhraseRepeatingATermIsPlacedWithoutTryingEveryOrder() {
    createPhraseDocs();
    final String machines = "machine ".repeat(12);
    database.transaction(() -> {
      insert("Doc", 20, machines + "filler ".repeat(200) + "learning");
      insert("Doc", 21, machines + "learning");
    });
    // the twelve terms and learning fit within the slop in record 21 only: in record 20 learning is 200 positions away
    assertThat(search("Doc", "\"" + machines + "learning\"~100").keySet()).containsExactly(21);
    assertThat(search("Doc", "\"" + machines + "learning\"").keySet()).containsExactly(21);
    // repeated terms around another one, as Lucene 10.6 answers them on the same records
    assertThat(search("Doc", "\"machine learning machine\"~2").keySet()).containsExactlyInAnyOrder(5, 21);
    assertThat(search("Doc", "\"machine machine machine\"~3").keySet()).containsExactlyInAnyOrder(20, 21);
    assertThat(search("Doc", "\"machine machine\"~1").keySet()).containsExactlyInAnyOrder(5, 20, 21);
  }

  // Regression: #12165
  @Test
  void aStopWordKeepsItsPlaceInThePhrase() {
    createPhraseDocs();
    assertThat(search("En", "\"machine of learning\"").keySet()).containsExactly(1);
    assertThat(search("En", "\"machine the learning\"").keySet()).containsExactly(1);
    assertThat(search("En", "\"machine learning\"").keySet()).containsExactly(2);
    assertThat(search("En", "\"machine learning\"~1").keySet()).containsExactlyInAnyOrder(1, 2);
    assertThat(search("En", "\"machines learning\"").keySet()).containsExactly(2);
  }

  // Regression: #12165
  @Test
  void aPhraseDoesNotSpanTwoProperties() {
    createPhraseDocs();
    assertThat(searchIndex("Article", "Article[title,body]", "\"machine learning\"").keySet()).containsExactly(2);
    assertThat(searchIndex("Article", "Article[title,body]", "body:\"machine learning\"").keySet()).containsExactly(2);
    assertThat(searchIndex("Article", "Article[title,body]", "title:\"machine learning\"").keySet()).isEmpty();
  }

  // Regression: #12165
  @Test
  void aFuzzyTermCountsATranspositionAsOneEdit() {
    createPhraseDocs();
    assertThat(search("Doc", "from~1").keySet()).containsExactly(6);
    assertThat(search("Doc", "teh~1").keySet()).containsExactly(6);
    assertThat(search("Doc", "tiger~1").keySet()).containsExactly(7);
    // two transpositions are two edits
    assertThat(search("Doc", "mahcien~1").keySet()).isEmpty();
    assertThat(search("Doc", "mahcien~2").keySet()).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
  }

  // Regression: #12165
  @Test
  void thePerRecordEvaluationAgreesWithTheIndex() {
    createPhraseDocs();
    final String rids = database.query("sql", "SELECT @rid AS rid FROM Doc").stream()
        .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ", "[", "]"));
    for (final String query : List.of("\"machine learning\"", "\"learning machine\"~2", "machine \"learning machine\"", "from~1"))
      assertThat(search(rids, query)).as(query).isEqualTo(search("Doc", query));
  }

  // Regression: #12165
  @Test
  void aPhraseSeesTheRecordsOfTheOpenTransaction() {
    createPhraseDocs();
    database.transaction(() -> {
      insert("Doc", 8, "deep machine learning");
      database.command("sql", "UPDATE Doc SET t = 'learning, then machine' WHERE k = 1");
      assertThat(search("Doc", "\"machine learning\"").keySet()).containsExactlyInAnyOrder(4, 5, 8);
    });
  }

  // Regression: #12165
  @Test
  void fuzzyDistanceWithTranspositionsCountsASwapAsOneEdit() {
    createPhraseDocs();
    assertThat(FullTextQueryExecutor.fuzzyDistance("from", "form", true, 2)).isEqualTo(1);
    assertThat(FullTextQueryExecutor.fuzzyDistance("abcd", "abcd", true, 2)).isZero();
    assertThat(FullTextQueryExecutor.fuzzyDistance("kitten", "sitting", true, 3)).isEqualTo(3);
  }

  // Regression: #12165
  @Test
  void fuzzyDistanceWithoutTranspositionsCountsASwapAsTwoEdits() {
    createPhraseDocs();
    assertThat(FullTextQueryExecutor.fuzzyDistance("from", "form", false, 2)).isEqualTo(2);
    assertThat(FullTextQueryExecutor.fuzzyDistance("from", "form", false, 1)).isEqualTo(2);
    assertThat(FullTextQueryExecutor.fuzzyDistance("kitten", "sitting", false, 3)).isEqualTo(3);
  }

  // Regression: #12165
  @Test
  void fuzzyDistanceCountsCodePoints() {
    createPhraseDocs();
    // a surrogate pair is one character, so replacing it is one edit
    assertThat(FullTextQueryExecutor.fuzzyDistance("a😀b", "a😁b", true, 2)).isEqualTo(1);
    assertThat(FullTextQueryExecutor.fuzzyDistance("a😀b", "ab", true, 2)).isEqualTo(1);
  }

  // Regression: #12165
  @Test
  void fuzzyDistanceGivesUpWhenTheLengthsDifferByMoreThanTheMaximum() {
    createPhraseDocs();
    assertThat(FullTextQueryExecutor.fuzzyDistance("a", "abcd", true, 1)).isEqualTo(2);
    assertThat(FullTextQueryExecutor.fuzzyDistance("abcdef", "a", false, 2)).isEqualTo(3);
  }

  // Regression: #12165
  @Test
  void tokenPositionsOfAListAreSeparatedByTheAnalyzerGap() {
    createPhraseDocs();
    final int gap = 100;
    final Analyzer analyzer = new Analyzer() {
      @Override
      protected TokenStreamComponents createComponents(final String fieldName) {
        final Tokenizer tokenizer = new StandardTokenizer();
        return new TokenStreamComponents(tokenizer, new LowerCaseFilter(tokenizer));
      }

      @Override
      public int getPositionIncrementGap(final String fieldName) {
        return gap;
      }
    };
    final Set<String> wanted = Set.of("machine", "learning", "deep");
    // one element: adjacent tokens
    Map<String, int[]> positions = LSMTreeFullTextIndex.tokenPositions(analyzer, "machine learning", wanted);
    assertThat(positionsOf(positions, "machine")).containsExactly(0);
    assertThat(positionsOf(positions, "learning")).containsExactly(1);

    // two elements: the second sequence starts one gap after the first one ended, so a phrase does not cross them
    positions = LSMTreeFullTextIndex.tokenPositions(analyzer, List.of("machine", "learning deep machine"), wanted);
    assertThat(positionsOf(positions, "machine")).containsExactly(0, gap + 3);
    assertThat(positionsOf(positions, "learning")).containsExactly(gap + 1);
    assertThat(positionsOf(positions, "deep")).containsExactly(gap + 2);

    // an array behaves as a list, a null element is skipped without a gap
    positions = LSMTreeFullTextIndex.tokenPositions(analyzer, new Object[] { "machine", null, "learning" }, wanted);
    assertThat(positionsOf(positions, "machine")).containsExactly(0);
    assertThat(positionsOf(positions, "learning")).containsExactly(gap + 1);
  }

  private static int[] positionsOf(final Map<String, int[]> positions, final String token) {
    final int[] list = positions.get(token);
    assertThat(list).as(token).isNotNull();
    return Arrays.copyOfRange(list, 1, 1 + list[0]);
  }

  private void insert(final String type, final int k, final String text) {
    database.command("sql", "INSERT INTO " + type + " SET k = ?, t = ?", k, text);
  }

  private Map<Integer, Float> search(final String target, final String query) {
    return searchIndex(target, target.startsWith("[") ? "Doc[t]" : target + "[t]", query);
  }

  private Map<Integer, Float> searchIndex(final String target, final String index, final String query) {
    final ResultSet rs = database.query("sql",
        "SELECT k, $score AS s FROM " + target + " WHERE SEARCH_INDEX('" + index + "', :q) = true", Map.of("q", query));
    final Map<Integer, Float> scores = new HashMap<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      scores.put(row.<Integer>getProperty("k"), ((Number) row.getProperty("s")).floatValue());
    }
    return scores;
  }

  /*
   * Issue #12474: a prohibited clause beside optional ones ({@code foo -bar}) answers the records matching the optional clauses less
   * the prohibited ones, as Lucene does, in every bucket: a bucket where no optional clause matched answered all its records but the
   * prohibited ones. A prohibited clause excludes from the group it is written in, not from the whole query, so
   * {@code (foo -bar) baz} answers a record holding {@code bar baz}, as Lucene does. The expected answers are the ones Lucene gives
   * on the same documents with the same analyzer and parser.
   * <p>
   * Every query is run through each path the search takes: a BM25 index over several buckets (bucket-local matching, type-wide
   * scoring), a BM25 index over one bucket, a CLASSIC index over several buckets, and the per-record evaluation of a RID list.
   */
  // Inserted in this order into 4 buckets taken in turn: every record holding foo lands in the first bucket, so the 3 others hold
  // none
  private static final String[] TEXTS = { "foo", "bar", "baz", "qux", "foo bar", "bar baz", "baz qux", "other0", "foo baz", "other1",
      "other2", "other3", "foo bar baz", "other4", "other5", "other6", "other7" };

  /** The types, each with a full-text index on {@code t}: BM25 over 4 buckets, BM25 over 1 bucket, CLASSIC over 4 buckets. */
  private static final List<String> TYPES = List.of("Multi", "Single", "Classic");

  /** Queries with a prohibited clause, answered by Lucene as by ArcadeDB. */
  private static final List<String> QUERIES = List.of(//
      "foo -bar",//
      "nomatch -bar",//
      "foo -nomatch",//
      "(foo -bar) baz",//
      "baz (foo -bar)",//
      "foo baz -bar",//
      "+foo -bar",//
      "+foo +baz -bar",//
      "foo AND NOT bar",//
      "foo OR baz NOT bar",//
      "(foo -bar) (baz -qux)",//
      "+(foo -bar) +baz",//
      "foo -(bar -baz)",//
      "foo -(bar baz)",//
      "foo* -bar",//
      "fo~1 -bar",//
      "\"foo bar\" -baz",//
      "other* -other3",//
      "qux -(baz -foo)");

  private void createProhibitedClauseTypes() {
    database.transaction(() -> {
      createType("Multi", 4, "");
      createType("Single", 1, "");
      createType("Classic", 4, " METADATA {\"similarity\": \"CLASSIC\"}");
      for (final String type : TYPES)
        for (int k = 0; k < TEXTS.length; k++)
          database.command("sql", "INSERT INTO " + type + " SET k = ?, t = ?", k, TEXTS[k]);
    });
  }

  // Regression: #12474
  @Test
  void aProhibitedClauseBesideOptionalOnesAnswersOnlyTheirMatches() {
    createProhibitedClauseTypes();
    // the case of the issue: 'foo -bar' answered every record of a bucket holding no foo, less bar. Buckets holding no foo exist
    for (final String type : List.of("Multi", "Classic"))
      assertThat(database.query("sql", "SELECT @rid AS rid FROM " + type + " WHERE t LIKE '%foo%'").stream()
          .map(r -> r.<RID>getProperty("rid").getBucketId()).collect(Collectors.toSet())).as(type).hasSize(1);
    for (final String type : TYPES) {
      assertThat(searchProhibited(type, "foo -bar").keySet()).as(type).containsExactlyInAnyOrder(0, 8);
      assertThat(searchProhibited(type, "nomatch -bar").keySet()).as(type).isEmpty();
    }
  }

  // Regression: #12474
  @Test
  void everyPathAnswersAsLucene() throws Exception {
    createProhibitedClauseTypes();
    final Map<String, Set<Integer>> lucene = lucene(QUERIES);
    for (final String query : QUERIES)
      for (final String type : TYPES)
        assertThat(searchProhibited(type, query).keySet()).as(type + ": " + query).isEqualTo(lucene.get(query));
  }

  // Regression: #12474
  @Test
  void aProhibitedClauseExcludesFromItsOwnGroupOnly() {
    createProhibitedClauseTypes();
    // bar baz (5) and foo bar baz (12) match baz: the -bar of the other group does not exclude them
    for (final String type : TYPES)
      assertThat(searchProhibited(type, "(foo -bar) baz").keySet()).as(type).containsExactlyInAnyOrder(0, 2, 5, 6, 8, 12);
  }

  // Regression: #12474
  @Test
  void thePerRecordEvaluationAgreesWithTheIndexProhibited() {
    createProhibitedClauseTypes();
    for (final String type : List.of("Multi", "Single")) {
      final String rids = database.query("sql", "SELECT @rid AS rid FROM " + type).stream()
          .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ", "[", "]"));
      for (final String query : QUERIES)
        assertThat(searchIndexProhibited(rids, type + "[t]", query)).as(type + ": " + query).isEqualTo(searchProhibited(type, query));
    }
  }

  // Regression: #12474
  /**
   * A query made only of prohibited clauses answers every record but their matches, where Lucene answers nothing: an ArcadeDB
   * extension, kept, and a group made only of prohibited clauses is that complement too.
   */
  @Test
  void aPurelyProhibitedQueryStillAnswersTheComplement() {
    createProhibitedClauseTypes();
    final Set<Integer> all = new HashSet<>();
    for (int k = 0; k < TEXTS.length; k++)
      all.add(k);
    final Set<Integer> withoutBar = new HashSet<>(all);
    withoutBar.removeAll(Set.of(1, 4, 5, 12));
    for (final String type : TYPES) {
      assertThat(searchProhibited(type, "-bar").keySet()).as(type).isEqualTo(withoutBar);
      assertThat(searchProhibited(type, "-nomatch").keySet()).as(type).isEqualTo(all);
      // a group of prohibited clauses, required beside a positive clause: foo less bar
      assertThat(searchProhibited(type, "+foo +(-bar)").keySet()).as(type).containsExactlyInAnyOrder(0, 8);
      // a prohibited group of prohibited clauses is a double negation: foo and bar
      assertThat(searchProhibited(type, "foo -(-bar)").keySet()).as(type).containsExactlyInAnyOrder(4, 12);
    }
  }

  private void createType(final String type, final int buckets, final String metadata) {
    database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
    database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
    database.command("sql", "CREATE PROPERTY " + type + ".t STRING");
    database.command("sql", "CREATE INDEX ON " + type + " (t) FULL_TEXT" + metadata);
  }

  private Map<Integer, Float> searchProhibited(final String type, final String query) {
    return searchIndexProhibited(type, type + "[t]", query);
  }

  private Map<Integer, Float> searchIndexProhibited(final String target, final String index, final String query) {
    final Map<Integer, Float> scores = new HashMap<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT k, $score AS s FROM " + target + " WHERE SEARCH_INDEX('" + index + "', :q) = true", Map.of("q", query))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        scores.put(row.<Integer>getProperty("k"), ((Number) row.getProperty("s")).floatValue());
      }
    }
    return scores;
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
          final Set<Integer> keys = new HashSet<>();
          for (final ScoreDoc hit : searcher.search(new QueryParser("t", analyzer).parse(query), 1000).scoreDocs)
            keys.add(storedFields.document(hit.doc).getField("k").numericValue().intValue());
          answers.put(query, keys);
        }
      }
    }
    return answers;
  }

  /*
   * A {@code /pattern/} clause with a malformed pattern makes the query fail with {@link FullTextQueryParseException}, the same as
   * any other query that does not parse. It does not match nothing, and it does not silently change the boolean query around it.
   */

  // Regression: #14673
  @Test
  void aMalformedRegexpClauseIsRefused() {
    createDocuments();

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];
      for (final String query : new String[] { "/[a/", "/al(pha/", "alpha -/[a/", "+alpha +/[a/", "alpha OR text:/a{2,1}/" })
        assertThatThrownBy(() -> new FullTextQueryExecutor(ftIndex).search(query, -1)).as(query)
            .isInstanceOf(FullTextQueryParseException.class).hasMessageContaining("regular expression");

      // a well-formed pattern still matches
      assertThat(count(ftIndex, "/alp.a/")).isEqualTo(2);
    });
  }

  // Regression: #14673
  @Test
  void aMalformedRegexpClauseIsRefusedBySql() {
    createDocuments();

    for (final String function : new String[] { "SEARCH_INDEX('Doc[text]', :q)", "SEARCH_FIELDS(['text'], :q)" })
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE " + function + " = true", Map.of("q", "alpha -/[a/"))) {
          while (rs.hasNext())
            rs.next();
        }
      }).as(function).satisfies(thrown -> assertThat(causes(thrown)).hasAtLeastOneElementOfType(FullTextQueryParseException.class));
  }

  // Regression: #14673
  /**
   * The analyzer folds the literal text of a pattern, as it folds the stored tokens. It must not fold the syntax: lower-cased,
   * {@code \p{L}} does not compile, so a pattern that parses was refused as malformed, and {@code \D} reads {@code \d}, the
   * opposite class.
   */
  @Test
  void aWellFormedRegexpKeepsTheCaseOfItsSyntax() {
    createDocuments();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET id = 3, text = 'Delta 2024'"));

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];

      // syntax: the case is kept
      assertThat(count(ftIndex, "/\\p{L}+/")).as("\\p{L}").isEqualTo(3);
      assertThat(count(ftIndex, "/\\P{L}+/")).as("\\P{L}").isEqualTo(1);
      assertThat(count(ftIndex, "/\\p{IsAlphabetic}+/")).as("\\p{IsAlphabetic}").isEqualTo(3);
      assertThat(count(ftIndex, "/\\D+/")).as("\\D").isEqualTo(3);
      assertThat(count(ftIndex, "/\\d+/")).as("\\d").isEqualTo(1);
      assertThat(count(ftIndex, "/\\S+/")).as("\\S").isEqualTo(3);
      assertThat(count(ftIndex, "/\\W+/")).as("\\W").isZero();
      assertThat(count(ftIndex, "/(?<Head>al)pha\\k<Head>{0}/")).as("named group").isEqualTo(2);

      // literal text: folded as the stored tokens are
      assertThat(count(ftIndex, "/ALP.A/")).as("literal").isEqualTo(2);
      assertThat(count(ftIndex, "/[A-Z]+/")).as("character class").isEqualTo(3);
      assertThat(count(ftIndex, "/\\QDELTA\\E/")).as("quotation").isEqualTo(1);
      assertThat(count(ftIndex, "/\\p{L}*LTA/")).as("literal after an escape").isEqualTo(1);
    });

    // by SQL, on the default field and over a list of fields
    for (final String function : new String[] { "SEARCH_INDEX('Doc[text]', :q)", "SEARCH_FIELDS(['text'], :q)" }) {
      assertThat(sqlCount(function, "/\\p{L}+/")).as(function).isEqualTo(3);
      assertThat(sqlCount(function, "/\\D+/")).as(function).isEqualTo(3);
      assertThat(sqlCount(function, "/\\d+/")).as(function).isEqualTo(1);
      assertThat(sqlCount(function, "text:/\\P{L}+/ OR /ALP.A/")).as(function).isEqualTo(3);
    }
  }

  private int sqlCount(final String function, final String query) {
    int found = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE " + function + " = true", Map.of("q", query))) {
      while (rs.hasNext()) {
        rs.next();
        found++;
      }
    }
    return found;
  }

  // Regression: #14673
  @Test
  void onlyTheLiteralTextOfARegexpIsFolded() {
    final String[][] cases = {
        // as written, folded
        { "ALP.A", "alp.a" },
        { "[A-Z]+", "[a-z]+" },
        { "\\p{L}+AB", "\\p{L}+ab" },
        { "\\P{Lu}AB", "\\P{Lu}ab" },
        { "\\pLAB", "\\pLab" },
        { "A\\D\\S\\W\\B\\GB", "a\\D\\S\\W\\B\\Gb" },
        { "A\\\\QB", "a\\\\qb" },
        { "\\QAB\\EC\\D", "\\Qab\\Ec\\D" },
        { "\\QAB", "\\Qab" },
        { "\\x{1F600}A\\x4AB\\u004AC\\cAD", "\\x{1F600}a\\x4Ab\\u004Ac\\cAd" },
        { "\\N{LATIN SMALL LETTER A}B", "\\N{LATIN SMALL LETTER A}b" },
        { "(?<Name>A)\\k<Name>B", "(?<Name>a)\\k<Name>b" },
        { "(?U)A(?iU-x:B)(?:C)(?=D)(?<=E)(?<!F)", "(?U)a(?iU-x:b)(?:c)(?=d)(?<=e)(?<!f)" },
        { "AB\\", "ab\\" },
        { "", "" },
        // two escaped backslashes, then a plain Q
        { "\\\\\\\\QAB", "\\\\\\\\qab" },
        // a parenthesis inside a character class opens nothing
        { "[(?I]A", "[(?i]a" },
        { "[](?I]A", "[](?i]a" },
        { "[^](?I]A", "[^](?i]a" },
        { "[A&&[^B]](?I)C", "[a&&[^b]](?I)c" },
        { "[A\\]](?I)B", "[a\\]](?I)b" },
        // a construct the pattern ends in the middle of
        { "A\\x", "a\\x" },
        { "A\\x{1F", "a\\x{1F" },
        { "A\\u00", "a\\u00" },
        { "A\\p", "a\\p" },
        { "A\\p{L", "a\\p{L" },
        { "A\\k<Na", "a\\k<Na" },
        { "A\\N{", "a\\N{" },
        { "A\\c", "a\\c" },
        { "A\\Q", "a\\Q" },
        { "A(?<Na", "a(?<Na" },
        { "A(?", "a(?" },
        { "A(?I", "a(?I" },
        { "A[", "a[" } };
    for (final String[] regexp : cases)
      assertThat(FullTextQueryParsers.foldRegexpLiterals(regexp[0], String::toLowerCase)).as(regexp[0]).isEqualTo(regexp[1]);
  }

  // Regression: #14673
  /** Whatever the pattern, a query is answered or refused as a query that does not parse: the scan of the pattern raises nothing. */
  @Test
  void anUnfinishedConstructIsRefusedAsAnyMalformedPattern() {
    createDocuments();

    database.transaction(() -> {
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
          .getIndexByName("Doc[text]")).getIndexesOnBuckets()[0];

      for (final String pattern : new String[] { "A\\x", "A\\x{1F", "A\\u00", "A\\p", "A\\p{L", "A\\k<Na", "A\\N{", "A\\c", "A(?<Na",
          "A(?", "A(?I", "A[", "A\\" })
        assertThatThrownBy(() -> count(ftIndex, "/" + pattern + "/")).as(pattern).isInstanceOf(FullTextQueryParseException.class);

      // well-formed, and matched with their literal text folded
      assertThat(count(ftIndex, "/A\\Q/")).as("an open quotation").isZero();
      assertThat(count(ftIndex, "/ALPH[(?A]/")).as("a parenthesis in a class").isEqualTo(2);
      assertThat(count(ftIndex, "/ALPH[](?A]/")).as("a bracket first in a class").isEqualTo(2);
      assertThat(count(ftIndex, "/(ALPHA|\\\\\\\\QX)/")).as("escaped backslashes before a Q").isEqualTo(2);
    });
  }

  // Regression: #14673
  /** An unqualified clause over several fields is expanded into one clause per field, each as written. */
  @Test
  void aRegexpOverSeveralFieldsKeepsTheCaseOfItsSyntax() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      database.command("sql", "INSERT INTO Article SET id = 1, title = 'Alpha', body = 'beta 42'");
      database.command("sql", "INSERT INTO Article SET id = 2, title = 'Gamma', body = 'alpha delta'");
      database.command("sql", "INSERT INTO Article SET id = 3, title = '2024', body = '7'");
    });

    assertThat(articles("/ALP.A/")).isEqualTo(2);
    assertThat(articles("/\\p{L}+/")).isEqualTo(2);
    assertThat(articles("/\\D+/")).isEqualTo(2);
    assertThat(articles("/\\d+/")).isEqualTo(2);
    assertThat(articles("title:/\\D+/")).isEqualTo(2);
    assertThat(articles("title:/\\d+/")).isEqualTo(1);
    assertThat(articles("body:/ALP.A/")).isEqualTo(1);

    assertThatThrownBy(() -> articles("alpha -/[a/")).satisfies(
        thrown -> assertThat(causes(thrown)).hasAtLeastOneElementOfType(FullTextQueryParseException.class));
  }

  private int articles(final String query) {
    int found = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Article WHERE SEARCH_FIELDS(['title', 'body'], :q) = true",
        Map.of("q", query))) {
      while (rs.hasNext()) {
        rs.next();
        found++;
      }
    }
    return found;
  }

  private static int count(final LSMTreeFullTextIndex ftIndex, final String query) {
    final IndexCursor cursor = new FullTextQueryExecutor(ftIndex).search(query, -1);
    int found = 0;
    while (cursor.hasNext()) {
      cursor.next();
      found++;
    }
    return found;
  }

  private void createDocuments() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.text STRING");
      database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");
      database.command("sql", "INSERT INTO Doc SET id = 1, text = 'alpha beta'");
      database.command("sql", "INSERT INTO Doc SET id = 2, text = 'alpha gamma'");
    });
  }

  private static List<Throwable> causes(final Throwable thrown) {
    final List<Throwable> causes = new ArrayList<>();
    for (Throwable cause = thrown; cause != null && !causes.contains(cause); cause = cause.getCause())
      causes.add(cause);
    return causes;
  }
}
