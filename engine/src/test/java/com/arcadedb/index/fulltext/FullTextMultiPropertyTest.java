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
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TypeFullTextIndexBuilder;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Integration tests for multi-property full-text indexes.
 */
class FullTextMultiPropertyTest extends TestHelper {

  @Test
  void createMultiPropertyIndex() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article[title,body]");
      assertThat(index).isNotNull();
      assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
      assertThat(index.getPropertyNames()).containsExactly("title", "body");
    });
  }

  @Test
  void searchMatchesAnyField() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Java Guide', body = 'Learn programming basics'");
      database.command("sql", "INSERT INTO Article SET title = 'Python Tutorial', body = 'Java programming guide'");
      database.command("sql", "INSERT INTO Article SET title = 'Database Design', body = 'SQL fundamentals'");
    });

    database.transaction(() -> {
      // Unqualified search for "java" should match both documents where it appears
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'java') = true");

      final Set<String> titles = new HashSet<>();
      while (result.hasNext()) {
        titles.add(result.next().getProperty("title"));
      }

      // Doc1 has "java" in title, Doc2 has "java" in body
      assertThat(titles).containsExactlyInAnyOrder("Java Guide", "Python Tutorial");
    });
  }

  @Test
  void fieldQualifiedSearchRestrictsToField() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Java Guide', body = 'Learn programming basics'");
      database.command("sql", "INSERT INTO Article SET title = 'Python Tutorial', body = 'Java programming guide'");
    });

    database.transaction(() -> {
      // Field-qualified search: title:java should only match title field
      final ResultSet titleResult = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'title:java') = true");

      final Set<String> titleMatches = new HashSet<>();
      while (titleResult.hasNext()) {
        titleMatches.add(titleResult.next().getProperty("title"));
      }

      // Only "Java Guide" has "java" in the title
      assertThat(titleMatches).containsExactly("Java Guide");

      // Field-qualified search: body:java should only match body field
      final ResultSet bodyResult = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'body:java') = true");

      final Set<String> bodyMatches = new HashSet<>();
      while (bodyResult.hasNext()) {
        bodyMatches.add(bodyResult.next().getProperty("title"));
      }

      // Only "Python Tutorial" has "java" in the body
      assertThat(bodyMatches).containsExactly("Python Tutorial");
    });
  }

  @Test
  void scoreReflectsMultiFieldMatches() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      // This test asserts exact term-coordination scores, so pin CLASSIC similarity: new full-text indexes default to BM25
      // (issue #4687).
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT METADATA {\"similarity\": \"CLASSIC\"}");

      // Doc1: matches "java" and "programming" in both title AND body
      database.command("sql", "INSERT INTO Article SET title = 'Java Programming', body = 'Learn Java programming basics'");
      // Doc2: matches "java" in title, "programming" in body
      database.command("sql", "INSERT INTO Article SET title = 'Java Guide', body = 'Programming tutorial'");
      // Doc3: matches only "java" in body (no "programming")
      database.command("sql", "INSERT INTO Article SET title = 'Database Design', body = 'Compared to Java'");
    });

    database.transaction(() -> {
      // Search for multiple terms to see score differences
      final ResultSet result = database.query("sql",
          "SELECT title, $score FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'java programming') = true");

      final Map<String, Float> scores = new HashMap<>();
      while (result.hasNext()) {
        final Result r = result.next();
        scores.put(r.getProperty("title"), r.getProperty("$score"));
      }

      assertThat(scores).hasSize(3);

      // Doc1 matches both terms -> score >= 2
      // Doc2 matches both terms -> score >= 2
      // Doc3 matches only "java" -> score 1
      assertThat(scores.get("Java Programming")).isGreaterThanOrEqualTo(2.0f);
      assertThat(scores.get("Java Guide")).isGreaterThanOrEqualTo(2.0f);
      assertThat(scores.get("Database Design")).isEqualTo(1.0f);

      // Doc3 should have lower score than docs matching both terms
      assertThat(scores.get("Java Programming")).isGreaterThan(scores.get("Database Design"));
      assertThat(scores.get("Java Guide")).isGreaterThan(scores.get("Database Design"));
    });
  }

  /**
   * Issue #4733: creating a multi-property FULL_TEXT index over a type that already holds records must build without error and
   * index the existing rows (matchable by SEARCH_INDEX), exactly as it does when the index is created before the rows are
   * inserted. The build path previously routed puts through the underlying single-key LSM-Tree index, crashing with
   * "Index 1 out of bounds for length 1" and skipping tokenization.
   */
  @Test
  void createMultiPropertyIndexOverExistingDataBM25() {
    createMultiPropertyIndexOverExistingData("BM25");
  }

  @Test
  void createMultiPropertyIndexOverExistingDataClassic() {
    createMultiPropertyIndexOverExistingData("CLASSIC");
  }

  private void createMultiPropertyIndexOverExistingData(final String similarity) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");

      // Populate the type BEFORE the index exists.
      database.command("sql", "INSERT INTO Article SET title = 'java database', body = 'tutorial'");
      database.command("sql", "INSERT INTO Article SET title = 'python', body = 'java programming guide'");
      // A record with one of the two indexed properties absent: the build must still produce a positional key array.
      database.command("sql", "INSERT INTO Article SET title = 'standalone title'");
    });

    // Building the multi-property full-text index over the now-populated type must not throw.
    database.transaction(() -> database.command("sql",
        "CREATE INDEX ON Article (title, body) FULL_TEXT METADATA {\"similarity\": \"" + similarity + "\"}"));

    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article[title,body]");
      assertThat(index).isNotNull();
      assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);

      // The pre-existing rows must be tokenized and matchable, both unqualified and field-qualified.
      final Set<String> javaMatches = new HashSet<>();
      final ResultSet result = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'java') = true");
      while (result.hasNext())
        javaMatches.add(result.next().getProperty("title"));
      assertThat(javaMatches).containsExactlyInAnyOrder("java database", "python");

      final Set<String> bodyMatches = new HashSet<>();
      final ResultSet bodyResult = database.query("sql",
          "SELECT title FROM Article WHERE SEARCH_INDEX('Article[title,body]', 'body:tutorial') = true");
      while (bodyResult.hasNext())
        bodyMatches.add(bodyResult.next().getProperty("title"));
      assertThat(bodyMatches).containsExactly("java database");
    });
  }

  /*
   * Issue #12162: a multi-property full-text index stores every token twice, unprefixed and as {@code field:token}. An unqualified
   * prefix query matched the {@code field:token} keys of every field whose name starts with the prefix, and an unprefixed token
   * that itself reads {@code field:token} (the StandardTokenizer keeps {@code title:java} as one token) was stored under the very
   * key of the field-qualified posting, so {@code title:java} matched a record holding that text in another field.
   */
  private void createArticles() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article BUCKETS 3");
      database.command("sql", "CREATE PROPERTY Article.k INTEGER");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
      database.command("sql", "CREATE INDEX ON Article (title, body) FULL_TEXT");
      database.command("sql", "INSERT INTO Article SET k = 1, title = 'Running fast', body = 'a slow walk'");
      database.command("sql", "INSERT INTO Article SET k = 2, title = 'Graph databases', body = 'nodes and edges'");
      database.command("sql", "INSERT INTO Article SET k = 3, title = 'Tiger', body = 'big cat'");
      database.command("sql", "INSERT INTO Article SET k = 4, title = 'Notes', body = 'see title:java for details'");
      database.command("sql", "INSERT INTO Article SET k = 5, title = 'Java', body = 'intro'");

      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.t STRING");
      database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT");
      database.command("sql", "INSERT INTO Doc SET k = 1, t = 'note:this is it'");
      database.command("sql", "INSERT INTO Doc SET k = 2, t = 'notebook'");
    });
  }

  // Regression: #12162
  @Test
  void unqualifiedPrefixDoesNotMatchTheFieldNames() {
    createArticles();
    assertThat(search("Article", "Article[title,body]", "ti*").keySet()).containsExactlyInAnyOrder(3, 4);
    assertThat(search("Article", "Article[title,body]", "b*").keySet()).containsExactly(3);
    assertThat(search("Article", "Article[title,body]", "bo*").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "t*").keySet()).containsExactlyInAnyOrder(3, 4);
    // the field-qualified forms are unchanged
    assertThat(search("Article", "Article[title,body]", "title:ti*").keySet()).containsExactly(3);
    assertThat(search("Article", "Article[title,body]", "body:b*").keySet()).containsExactly(3);
  }

  // Regression: #12162
  @Test
  void unqualifiedPrefixScoresTheTokensItExpandsTo() {
    createArticles();
    // ti* expands to the tokens tiger and title:java: each record scores what its own token alone scores
    final Map<Integer, Float> prefix = search("Article", "Article[title,body]", "ti*");
    assertThat(prefix.get(3)).isCloseTo(search("Article", "Article[title,body]", "tiger").get(3), within(1e-6f));
    assertThat(prefix.get(4)).isCloseTo(search("Article", "Article[title,body]", "title\\:java").get(4), within(1e-6f));
  }

  // Regression: #12162
  @Test
  void searchFieldsOverEveryPropertyIsTheSameSearch() {
    createArticles();
    assertThat(searchFields("ti*")).isEqualTo(search("Article", "Article[title,body]", "ti*"));
    assertThat(searchFields("b*")).isEqualTo(search("Article", "Article[title,body]", "b*"));
  }

  // Regression: #12162
  @Test
  void aFieldQualifiedTermDoesNotMatchTheLiteralTextOfAnotherField() {
    createArticles();
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);
    assertThat(search("Article", "Article[title,body]", "body:java").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "java").keySet()).containsExactly(5);
    // the literal token stays reachable unqualified, by term, prefix and wildcard, and qualified by its own field
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "title\\:ja*").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "title\\:j?va").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "body:title\\:java").keySet()).containsExactly(4);
    // the phrase in the order the body holds it: phrases match by position since issue #12165
    assertThat(search("Article", "Article[title,body]", "\"title\\:java for\"").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "\"for title\\:java\"").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "title:\"title\\:java\"").keySet()).isEmpty();
  }

  // Regression: #12162
  @Test
  void aFuzzyTermReadsTheEscapedTokenAsTheTokenItStandsFor() {
    createArticles();
    // the unqualified fuzzy walk measures an escaped key by the token it stands for, and never a field-prefixed key
    assertThat(search("Article", "Article[title,body]", "title\\:jav~1").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "jav~1").keySet()).containsExactly(5);
    assertThat(search("Article", "Article[title,body]", "title:jav~1").keySet()).containsExactly(5);
  }

  // Regression: #12162
  @Test
  void thePerRecordEvaluationAgreesWithTheIndex() {
    createArticles();
    final String rids = database.query("sql", "SELECT @rid AS rid FROM Article").stream()
        .map(r -> r.getProperty("rid").toString()).collect(Collectors.joining(", ", "[", "]"));
    for (final String query : List.of("title:java", "java", "title\\:java", "ti*", "b*"))
      assertThat(search(rids, "Article[title,body]", query)).as(query).isEqualTo(search("Article", "Article[title,body]", query));
  }

  // Regression: #12162
  @Test
  void anUpdateAndADeleteLeaveNoStalePosting() {
    createArticles();
    database.transaction(() -> database.command("sql", "UPDATE Article SET body = 'nothing here' WHERE k = 4"));
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);

    database.transaction(() -> database.command("sql", "UPDATE Article SET body = 'back to title:java' WHERE k = 4"));
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactly(4);
    database.transaction(() -> database.command("sql", "DELETE FROM Article WHERE k = 4"));
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "t*").keySet()).containsExactly(3);
  }

  // Regression: #12162
  @Test
  void aRebuildKeepsTheKeysApart() {
    createArticles();
    database.command("sql", "REBUILD INDEX `Article[title,body]`");
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactly(4);
    assertThat(search("Article", "Article[title,body]", "ti*").keySet()).containsExactlyInAnyOrder(3, 4);
  }

  // Regression: #12162
  @Test
  void aSinglePropertyIndexMatchesItsColonTokensByWildcardToo() {
    createArticles();
    // a one-property index stores no field-qualified key, so a token holding a colon is an ordinary token for every query form
    assertThat(search("Doc", "Doc[t]", "note*").keySet()).containsExactlyInAnyOrder(1, 2);
    assertThat(search("Doc", "Doc[t]", "not?*").keySet()).containsExactlyInAnyOrder(1, 2);
    assertThat(search("Doc", "Doc[t]", "note?this").keySet()).containsExactly(1);
  }

  // Regression: #12162
  @Test
  void anUpdateOfOneFieldKeepsTheQualifiedPostingOfTheOtherOne() {
    createArticles();
    // k = 6 holds java in its title and title:java in its body: the unprefixed posting of the body token (stored escaped) and the
    // title posting of java are two keys, and the cleanup of an update must not take one for the other
    database.transaction(() -> database.command("sql", "INSERT INTO Article SET k = 6, title = 'java', body = 'see title:java'"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactlyInAnyOrder(5, 6);
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactlyInAnyOrder(4, 6);

    database.transaction(() -> database.command("sql", "UPDATE Article SET body = 'other text' WHERE k = 6"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactlyInAnyOrder(5, 6);
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactly(4);

    database.transaction(() -> database.command("sql", "UPDATE Article SET title = 'other' WHERE k = 6"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);

    database.transaction(() -> database.command("sql", "DELETE FROM Article WHERE k = 5"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).isEmpty();
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).containsExactly(4);
  }

  // Regression: #12162
  @Test
  void aPostingAnIndexWrittenBeforeTheFixStoredUnescapedGoesWithItsRecord() {
    createArticles();
    // An index written before the escape stored the token of the body of k = 4 under title:java, the key of the title posting of
    // java. Until a REBUILD INDEX it still answers a title:java query with k = 4, but an update or a delete of the record removes it.
    final RID rid = ridOf(4);
    database.transaction(() -> ((LSMTreeFullTextIndex) bucketIndexOf(rid)).putReplay(new Object[] { "title:java" }, new RID[] { rid }));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactlyInAnyOrder(4, 5);

    database.transaction(() -> database.command("sql", "UPDATE Article SET body = 'nothing here' WHERE k = 4"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);
    assertThat(search("Article", "Article[title,body]", "title\\:java").keySet()).isEmpty();

    database.transaction(() -> database.command("sql", "UPDATE Article SET body = 'see title:java again' WHERE k = 4"));
    database.transaction(() -> ((LSMTreeFullTextIndex) bucketIndexOf(rid)).putReplay(new Object[] { "title:java" }, new RID[] { rid }));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactlyInAnyOrder(4, 5);
    database.transaction(() -> database.command("sql", "DELETE FROM Article WHERE k = 4"));
    assertThat(search("Article", "Article[title,body]", "title:java").keySet()).containsExactly(5);
  }

  // Regression: #12162
  @Test
  void theDirectLookupReadsTheKeyTheTokenIsStoredUnder() {
    createArticles();
    // Title is not a qualifier (the property names are case sensitive), so the analyzer folds Title:java into the token title:java
    assertThat(direct("Article[title,body]", "Title:java")).containsExactly(4);
    assertThat(direct("Article[title,body]", "title:java")).containsExactly(5);
    assertThat(direct("Article[title,body]", "body:title:java")).containsExactly(4);
  }

  // Regression: #12162
  @Test
  void aClassicIndexKeepsTheKeysApartToo() {
    createArticles();
    // CLASSIC stores one RID-only posting per token occurrence, through another writer than the BM25 postings with statistics
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE ClassicArticle");
      database.command("sql", "CREATE PROPERTY ClassicArticle.k INTEGER");
      database.command("sql", "CREATE PROPERTY ClassicArticle.title STRING");
      database.command("sql", "CREATE PROPERTY ClassicArticle.body STRING");
      database.command("sql", "CREATE INDEX ON ClassicArticle (title, body) FULL_TEXT METADATA {\"similarity\": \"CLASSIC\"}");
      database.command("sql", "INSERT INTO ClassicArticle SET k = 3, title = 'Tiger', body = 'big cat'");
      database.command("sql", "INSERT INTO ClassicArticle SET k = 4, title = 'Notes', body = 'see title:java for details'");
      database.command("sql", "INSERT INTO ClassicArticle SET k = 5, title = 'Java', body = 'intro'");
    });
    final String index = "ClassicArticle[title,body]";

    assertThat(search("ClassicArticle", index, "ti*").keySet()).containsExactlyInAnyOrder(3, 4);
    assertThat(search("ClassicArticle", index, "b*").keySet()).containsExactly(3);
    assertThat(search("ClassicArticle", index, "title:java").keySet()).containsExactly(5);
    assertThat(search("ClassicArticle", index, "title\\:java").keySet()).containsExactly(4);
    assertThat(search("ClassicArticle", index, "title\\:ja*").keySet()).containsExactly(4);
    assertThat(search("ClassicArticle", index, "title\\:jav~1").keySet()).containsExactly(4);
    assertThat(direct(index, "Title:java")).containsExactly(4);
    assertThat(direct(index, "title:java")).containsExactly(5);

    database.transaction(() -> database.command("sql", "UPDATE ClassicArticle SET body = 'nothing here' WHERE k = 4"));
    assertThat(search("ClassicArticle", index, "title\\:java").keySet()).isEmpty();
    assertThat(search("ClassicArticle", index, "title:java").keySet()).containsExactly(5);

    database.command("sql", "REBUILD INDEX `" + index + "`");
    assertThat(search("ClassicArticle", index, "title:java").keySet()).containsExactly(5);
    assertThat(search("ClassicArticle", index, "ti*").keySet()).containsExactly(3);
  }

  // Regression: #12162
  @Test
  void aFuzzyTermReachesTheEscapedAndTheUnescapedKeysItExpandsTo() {
    createArticles();
    // title\:jav~1 expands to two keys one edit away: ":title:java" (the escaped token of k = 4) and "titlejav" (a plain token). They
    // sort far apart, and the walk of the expansions must reach both
    database.transaction(() -> database.command("sql", "INSERT INTO Article SET k = 7, title = 'x', body = 'titlejav'"));
    assertThat(search("Article", "Article[title,body]", "title\\:jav~1").keySet()).containsExactlyInAnyOrder(4, 7);
    assertThat(search("Article", "Article[title,body]", "titlejav~2").keySet()).containsExactlyInAnyOrder(4, 7);
    assertThat(search("Article", "Article[title,body]", "title:jav~1").keySet()).containsExactly(5);
  }

  // Regression: #12162
  @Test
  void aFieldAnalyzerKeepsTheQualifiedPostingsApartFromTheEscapedUnprefixedOnes() {
    createArticles();
    // The qualified postings of title are analyzed by the analyzer of the property (EnglishAnalyzer), the unprefixed ones by the
    // analyzer of the index: the escape applies to the unprefixed postings only, whatever writer stores them
    for (final String similarity : new String[] { "CLASSIC", "BM25" }) {
      final String type = "Stemmed" + similarity;
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".title STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (title, body) FULL_TEXT METADATA {\"similarity\": \"" + similarity
            + "\", \"title_analyzer\": \"org.apache.lucene.analysis.en.EnglishAnalyzer\"}");
        database.command("sql", "INSERT INTO " + type + " SET k = 1, title = 'Running fast', body = 'see title:java here'");
        database.command("sql", "INSERT INTO " + type + " SET k = 2, title = 'java', body = 'x'");
        database.command("sql", "INSERT INTO " + type + " SET k = 3, title = 'Tiger', body = 'cat'");
      });
      final String index = type + "[title,body]";

      // the stemmed qualified postings are reached by the stem, and title:java is the title posting of java alone
      assertThat(search(type, index, "title:run").keySet()).as(similarity).containsExactly(1);
      assertThat(search(type, index, "title:java").keySet()).as(similarity).containsExactly(2);
      assertThat(search(type, index, "body:java").keySet()).as(similarity).isEmpty();
      // the literal token of the body is an unprefixed posting, found by the analyzer of the index
      assertThat(search(type, index, "title\\:java").keySet()).as(similarity).containsExactly(1);
      assertThat(search(type, index, "title\\:ja*").keySet()).as(similarity).containsExactly(1);
      assertThat(search(type, index, "title\\:jav~1").keySet()).as(similarity).containsExactly(1);
      assertThat(search(type, index, "ti*").keySet()).as(similarity).containsExactlyInAnyOrder(1, 3);
      assertThat(search(type, index, "title:ti*").keySet()).as(similarity).containsExactly(3);

      database.transaction(() -> database.command("sql", "UPDATE " + type + " SET body = 'nothing' WHERE k = 1"));
      assertThat(search(type, index, "title\\:java").keySet()).as(similarity).isEmpty();
      assertThat(search(type, index, "title:java").keySet()).as(similarity).containsExactly(2);
      assertThat(search(type, index, "title:run").keySet()).as(similarity).containsExactly(1);

      database.command("sql", "REBUILD INDEX `" + index + "`");
      assertThat(search(type, index, "title:java").keySet()).as(similarity).containsExactly(2);
      assertThat(search(type, index, "ti*").keySet()).as(similarity).containsExactly(3);

      database.transaction(() -> database.command("sql", "DELETE FROM " + type));
      // not one posting is left behind by a key the removal did not name
      assertThat(((TypeIndex) database.getSchema().getIndexByName(index)).countEntries()).as(similarity).isZero();
    }
  }

  private RID ridOf(final int k) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM Article WHERE k = :k", Map.of("k", k))) {
      return rs.next().getIdentity().orElseThrow();
    }
  }

  private Index bucketIndexOf(final RID rid) {
    for (final Index bucketIndex : ((TypeIndex) database.getSchema().getIndexByName("Article[title,body]")).getIndexesOnBuckets())
      if (bucketIndex.getAssociatedBucketId() == rid.getBucketId())
        return bucketIndex;
    throw new IllegalStateException("no bucket index for " + rid);
  }

  /** The {@code k} of every record the index lookup of {@code text} finds, the path of CONTAINSTEXT rather than of SEARCH_INDEX. */
  private List<Integer> direct(final String indexName, final String text) {
    final List<Integer> ks = new ArrayList<>();
    try (final IndexCursor cursor = ((TypeIndex) database.getSchema().getIndexByName(indexName)).get(new Object[] { text })) {
      while (cursor.hasNext())
        ks.add(database.lookupByRID(cursor.next().getIdentity(), true).asDocument().getInteger("k"));
    }
    return ks;
  }

  private Map<Integer, Float> search(final String target, final String index, final String query) {
    return collect(database.query("sql", "SELECT k, $score AS s FROM " + target + " WHERE SEARCH_INDEX('" + index + "', :q) = true",
        Map.of("q", query)));
  }

  private Map<Integer, Float> searchFields(final String query) {
    return collect(database.query("sql", "SELECT k, $score AS s FROM Article WHERE SEARCH_FIELDS(['title', 'body'], :q) = true",
        Map.of("q", query)));
  }

  private static Map<Integer, Float> collect(final ResultSet rs) {
    final Map<Integer, Float> scores = new HashMap<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      scores.put(row.<Integer>getProperty("k"), ((Number) row.getProperty("s")).floatValue());
    }
    return scores;
  }

  /*
   * Issue #12163: the per-field analyzer of a full-text index ({@code "<field>_analyzer"} in METADATA) was stored and never used.
   * A property with one is analyzed with it for the postings a field-qualified query reads, and the qualified query is analyzed with
   * it too. The unprefixed postings, which an unqualified query reads across every property, stay with the analyzer of the index. An
   * index whose definition names a per-field analyzer but whose postings were written without it (by a version before this fix)
   * keeps answering as it was written until it is rebuilt.
   */
  private static final String ENGLISH = "org.apache.lucene.analysis.en.EnglishAnalyzer";

  private void createArticleType() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article BUCKETS 3");
      database.command("sql", "CREATE PROPERTY Article.k INTEGER");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.body STRING");
    });
  }

  // Regression: #12163
  @Test
  void aQualifiedQueryUsesTheAnalyzerOfItsField() {
    createArticleType();
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    insertArticles();

    // title is stemmed by EnglishAnalyzer: Running is indexed as run, and the query term is stemmed the same way
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:running").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:runs").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:RUN*").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:\"run fast\"").keySet()).containsExactly(1);
    // body keeps the analyzer of the index
    assertThat(searchFieldAnalyzer("body:running").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("body:run").keySet()).isEmpty();
    // an unqualified query reads the unprefixed postings, analyzed by the analyzer of the index
    assertThat(searchFieldAnalyzer("running").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("run").keySet()).isEmpty();
    // SEARCH_FIELDS on the field is the same searchFieldAnalyzer as the qualified one
    assertThat(searchFieldsFieldAnalyzer("['title']", "runs").keySet()).containsExactly(1);
  }

  // Regression: #12163
  @Test
  void theAnalyzerOfTheOnlyPropertyIsTheAnalyzerOfAOnePropertyIndex() {
    createArticleType();
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.k INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.t STRING");
      database.command("sql", "CREATE INDEX ON Doc (t) FULL_TEXT METADATA {\"t_analyzer\": \"" + ENGLISH + "\"}");
      database.command("sql", "INSERT INTO Doc SET k = 1, t = 'Running fast'");
    });
    final ResultSet rs = database.query("sql", "SELECT k FROM Doc WHERE SEARCH_INDEX('Doc[t]', 'runs') = true");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<Integer>getProperty("k")).isEqualTo(1);
    assertThat(database.query("sql", "SELECT k FROM Doc WHERE t CONTAINSTEXT 'runs'").hasNext()).isTrue();
  }

  // Regression: #12163
  @Test
  void theDirectLookupUsesTheAnalyzerOfTheField() {
    createArticleType();
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    insertArticles();
    assertThat(database.query("sql", "SELECT k FROM Article WHERE title CONTAINSTEXT 'runs'").hasNext()).isTrue();
    assertThat(database.query("sql", "SELECT k FROM Article WHERE body CONTAINSTEXT 'runs'").hasNext()).isFalse();
  }

  // Regression: #12163
  @Test
  void anIndexWrittenWithoutItsFieldAnalyzerAnswersAsWrittenUntilRebuilt() throws IOException {
    createArticleType();
    // as a version before the fix wrote it: the definition names the analyzer, the postings were analyzed without it
    createIndex("");
    insertArticles();
    database.close();
    final Path schemaFile = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME).toPath();
    final JSONObject schema = new JSONObject(Files.readString(schemaFile));
    final JSONObject indexes = schema.getJSONObject("types").getJSONObject("Article").getJSONObject("indexes");
    for (final String name : indexes.keySet())
      indexes.getJSONObject(name).put("title_analyzer", ENGLISH);
    Files.writeString(schemaFile, schema.toString());
    reopenDatabase();

    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article[title,body]");
    final LSMTreeFullTextIndex bucketIndex = (LSMTreeFullTextIndex) index.getIndexesOnBuckets()[0];
    assertThat(bucketIndex.getFullTextMetadata().getAnalyzerClass("title")).isEqualTo(ENGLISH);
    assertThat(bucketIndex.getUpgradeWarning()).contains("per-field analyzers").contains("title");

    // the postings hold running, not run: the index answers as they were written, never with a stemmed query against them
    assertThat(searchFieldAnalyzer("title:running").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:run").keySet()).isEmpty();
    database.transaction(() -> database.command("sql", "INSERT INTO Article SET k = 3, title = 'Running late', body = 'x'"));
    assertThat(searchFieldAnalyzer("title:running").keySet()).containsExactlyInAnyOrder(1, 3);

    database.command("sql", "REBUILD INDEX `Article[title,body]`");
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactlyInAnyOrder(1, 3);
    assertThat(searchFieldAnalyzer("title:running").keySet()).containsExactlyInAnyOrder(1, 3);
    final LSMTreeFullTextIndex rebuilt = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
        .getIndexByName("Article[title,body]")).getIndexesOnBuckets()[0];
    assertThat(rebuilt.getUpgradeWarning()).isNull();

    reopenDatabase();
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactlyInAnyOrder(1, 3);
  }

  // Regression: #12163
  @Test
  void theFieldAnalyzerSurvivesAReopen() {
    createArticleType();
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    insertArticles();
    reopenDatabase();
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactly(1);
    database.transaction(() -> database.command("sql", "INSERT INTO Article SET k = 3, title = 'Runs daily', body = 'x'"));
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactlyInAnyOrder(1, 3);
  }

  // Regression: #12163
  @Test
  void aPropertyValueReachesItsAnalyzerWhole() {
    createArticleType();
    for (final String similarity : new String[] { "CLASSIC", "BM25" }) {
      final String type = "Place" + similarity;
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".title STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (title, body) FULL_TEXT METADATA {\"similarity\": \"" + similarity
            + "\", \"title_analyzer\": \"org.apache.lucene.analysis.core.KeywordAnalyzer\"}");
        database.command("sql", "INSERT INTO " + type + " SET title = 'New York', body = 'big apple'");
      });
      // KeywordAnalyzer stored the title as the one token "New York": the value is looked up whole, not word by word
      assertThat(database.query("sql", "SELECT FROM " + type + " WHERE title CONTAINSTEXT 'New York'").hasNext()).as(similarity)
          .isTrue();
      assertThat(database.query("sql", "SELECT FROM " + type + " WHERE title CONTAINSTEXT 'New'").hasNext()).as(similarity)
          .isFalse();
      // body keeps the analyzer of the index, which splits the value into words
      assertThat(database.query("sql", "SELECT FROM " + type + " WHERE body CONTAINSTEXT 'apple'").hasNext()).as(similarity)
          .isTrue();
      assertThat(database.query("sql",
          "SELECT FROM " + type + " WHERE title CONTAINSTEXT 'New York' AND body CONTAINSTEXT 'big apple'").hasNext()).as(
          similarity).isTrue();
    }
  }

  // Regression: #12163
  @Test
  void aWildcardOnAPropertyWithoutAnAnalyzerOfItsOwnKeepsTheQueryAnalyzer() {
    createArticleType();
    // a property named like the field the analyzers normalize under must not lend its analyzer to every other wildcard
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Note");
      database.command("sql", "CREATE PROPERTY Note.k INTEGER");
      database.command("sql", "CREATE PROPERTY Note.contents STRING");
      database.command("sql", "CREATE PROPERTY Note.body STRING");
      database.command("sql", "CREATE INDEX ON Note (contents, body) FULL_TEXT METADATA {"
          + "\"analyzer\": \"org.apache.lucene.analysis.core.WhitespaceAnalyzer\", "
          + "\"contents_analyzer\": \"org.apache.lucene.analysis.standard.StandardAnalyzer\"}");
      database.command("sql", "INSERT INTO Note SET k = 1, contents = 'x', body = 'Foo'");
    });
    for (final String query : new String[] { "body:Fo*", "Fo*" }) {
      final ResultSet rs = database.query("sql", "SELECT k FROM Note WHERE SEARCH_INDEX('Note[contents,body]', :q) = true",
          Map.of("q", query));
      assertThat(rs.hasNext()).as(query).isTrue();
      assertThat(rs.next().<Integer>getProperty("k")).isEqualTo(1);
    }
    // the property with the analyzer of its own still folds its own wildcard
    database.transaction(() -> database.command("sql", "INSERT INTO Note SET k = 2, contents = 'Bar', body = 'y'"));
    assertThat(database.query("sql", "SELECT k FROM Note WHERE SEARCH_INDEX('Note[contents,body]', 'contents:BA*') = true")
        .hasNext()).isTrue();
  }

  // Regression: #12163
  @Test
  void aQualifiedFuzzyOrRegexpClauseUsesTheAnalyzerOfItsField() {
    createArticleType();
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    insertArticles();

    // the title postings hold the stem "run": a fuzzy term one edit away from the stem, and a regexp over the stem, reach it
    assertThat(searchFieldAnalyzer("title:ruh~1").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("title:/ru./").keySet()).containsExactly(1);
    // the body postings hold "running", which neither clause is near
    assertThat(searchFieldAnalyzer("body:ruh~1").keySet()).isEmpty();
    assertThat(searchFieldAnalyzer("body:/ru./").keySet()).isEmpty();
    // while the body postings are reached the way they always were
    assertThat(searchFieldAnalyzer("body:runnin~1").keySet()).containsExactly(1);
    assertThat(searchFieldAnalyzer("body:/run.*/").keySet()).containsExactly(1);
  }

  // Regression: #12163
  @Test
  void anUpdateAndADeleteRemoveThePostingsTheFieldAnalyzerWrote() {
    createArticleType();
    for (final String similarity : new String[] { "CLASSIC", "BM25" }) {
      final String type = "Item" + similarity;
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".title STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (title, body) FULL_TEXT METADATA {\"similarity\": \"" + similarity
            + "\", \"title_analyzer\": \"" + ENGLISH + "\"}");
        database.command("sql", "INSERT INTO " + type + " SET k = 1, title = 'Running fast', body = 'slow'");
      });
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(type + "[title,body]");
      final String query = "SELECT k FROM " + type + " WHERE SEARCH_INDEX('" + type + "[title,body]', :q) = true";
      assertThat(database.query("sql", query, Map.of("q", "title:run")).hasNext()).as(similarity).isTrue();

      // the old value leaves with the tokens it was written with, and the new one comes in with its own
      database.transaction(() -> database.command("sql", "UPDATE " + type + " SET title = 'Swimming pools' WHERE k = 1"));
      assertThat(database.query("sql", query, Map.of("q", "title:run")).hasNext()).as(similarity).isFalse();
      assertThat(database.query("sql", query, Map.of("q", "title:swim")).hasNext()).as(similarity).isTrue();

      database.transaction(() -> database.command("sql", "DELETE FROM " + type + " WHERE k = 1"));
      assertThat(database.query("sql", query, Map.of("q", "title:swim")).hasNext()).as(similarity).isFalse();
      // not one posting is left behind by a token the removal did not name
      assertThat(index.countEntries()).as(similarity).isZero();
    }
  }

  // Regression: #12163
  @Test
  void aClassNamedAsAnAnalyzerIsCheckedBeforeItRuns() {
    createArticleType();
    final String notAnAnalyzer = NotAnAnalyzer.class.getName();
    for (final String key : new String[] { "title_analyzer", "analyzer", "index_analyzer", "query_analyzer" }) {
      INITIALIZED.set(false);
      assertThatThrownBy(() -> database.command("sql",
          "CREATE INDEX ON Article (title, body) FULL_TEXT METADATA {\"" + key + "\": \"" + notAnAnalyzer + "\"}")).as(key)
          .hasStackTraceContaining(notAnAnalyzer);
      // the class was refused as it is not a Lucene analyzer, before its static initializer or its constructor could run
      assertThat(INITIALIZED.get()).as(key).isFalse();
      assertThat(database.getSchema().existsIndex("Article[title,body]")).as(key).isFalse();
    }
    // a class that is not there is refused the same way
    assertThatThrownBy(() -> database.command("sql",
        "CREATE INDEX ON Article (title, body) FULL_TEXT METADATA {\"title_analyzer\": \"com.arcadedb.NoSuchAnalyzer\"}"))
        .hasStackTraceContaining("com.arcadedb.NoSuchAnalyzer");
    assertThat(database.getSchema().existsIndex("Article[title,body]")).isFalse();
    // and the type takes the index with a real one
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    assertThat(database.getSchema().existsIndex("Article[title,body]")).isTrue();
  }

  // Regression: #12163
  @Test
  void anIndexRestoredFromAPersistedDefinitionAppliesItsFieldAnalyzers() {
    createArticleType();
    createIndex(", \"title_analyzer\": \"" + ENGLISH + "\"");
    final JSONObject persisted = ((TypeIndex) database.getSchema().getIndexByName("Article[title,body]")).getIndexesOnBuckets()[0]
        .toJSON();
    assertThat(persisted.getBoolean("ft_fieldAnalyzersApplied", false)).isTrue();
    // as an export taken by a version before the fix wrote it: the definition names the analyzer and says nothing of applying it
    persisted.remove("ft_fieldAnalyzersApplied");
    database.command("sql", "DROP INDEX `Article[title,body]`");

    // as the JSONL importer restores it: created empty, every posting written afterwards by this version
    final TypeFullTextIndexBuilder builder = database.getSchema().buildTypeIndex("Article", new String[] { "title", "body" })
        .withType(Schema.INDEX_TYPE.FULL_TEXT).withFullTextType();
    builder.withPersistedMetadata(persisted);
    builder.withFreshCorpusCounters();
    builder.withIgnoreIfExists(true);
    builder.create();
    insertArticles();

    final LSMTreeFullTextIndex restored = (LSMTreeFullTextIndex) ((TypeIndex) database.getSchema()
        .getIndexByName("Article[title,body]")).getIndexesOnBuckets()[0];
    assertThat(restored.getUpgradeWarning()).isNull();
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactly(1);
    reopenDatabase();
    assertThat(searchFieldAnalyzer("title:run").keySet()).containsExactly(1);
  }

  /** What a METADATA key must never be able to run: a class that is no analyzer, whose initializer and constructor say so. */
  private static final AtomicBoolean INITIALIZED = new AtomicBoolean();

  public static class NotAnAnalyzer {
    static {
      INITIALIZED.set(true);
    }

    public NotAnAnalyzer() {
      INITIALIZED.set(true);
    }
  }

  private void createIndex(final String extraMetadata) {
    database.transaction(() -> database.command("sql",
        "CREATE INDEX ON Article (title, body) FULL_TEXT METADATA {\"analyzer\": "
            + "\"org.apache.lucene.analysis.standard.StandardAnalyzer\"" + extraMetadata + "}"));
  }

  private void insertArticles() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Article SET k = 1, title = 'Running fast', body = 'running slow'");
      database.command("sql", "INSERT INTO Article SET k = 2, title = 'Graph', body = 'nodes'");
    });
  }

  private Map<Integer, Float> searchFieldAnalyzer(final String query) {
    return collect(database.query("sql",
        "SELECT k, $score AS s FROM Article WHERE SEARCH_INDEX('Article[title,body]', :q) = true", Map.of("q", query)));
  }

  private Map<Integer, Float> searchFieldsFieldAnalyzer(final String fields, final String query) {
    return collect(database.query("sql", "SELECT k, $score AS s FROM Article WHERE SEARCH_FIELDS(" + fields + ", :q) = true",
        Map.of("q", query)));
  }
}
