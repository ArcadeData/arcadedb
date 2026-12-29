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
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index.fulltext;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.RWLockContext;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LSMTreeFullTextIndexTest extends TestHelper {
  private static final int    TOT       = 10000;
  private static final int    PAGE_SIZE = LSMTreeIndexAbstract.DEF_PAGE_SIZE;
  private static final String TYPE_NAME = "Doc";
  private static final String text      = """
      Jay Glenn Miner (May 31, 1932 – June 20, 1994) was an American integrated circuit designer, known primarily for developing multimedia chips for the Atari 2600 and Atari 8-bit family and as the "father of the Amiga". He received a BS in EECS from UC Berkeley in 1959.[2]
      Miner started in the electronics industry with a number of designs in the medical world, including a remote-control pacemaker.
      He moved to Atari, Inc. in the late 1970s. One of his first successes was to combine an entire breadboard of components into a single chip, known as the TIA. The TIA was the display hardware for the Atari 2600, which would go on to sell millions. After working on the TIA he headed up the design of the follow-on chip set known as ANTIC and CTIA for which he held a patent.[3] These chips would be used for the Atari 8-bit family of home computers and the Atari 5200 video game system.
      In the early 1980s, Jay, along with other Atari staffers, had become fed up with management and decamped. They set up another chipset project under a new company in Santa Clara, called Hi-Toro (later renamed to Amiga Corporation), where they could have creative freedom. There, they started to create a new Motorola 68000-based games console, codenamed Lorraine that could be upgraded to a computer. To raise money for the Lorraine project, Amiga Corp. designed and sold joysticks and game cartridges for popular game consoles such as the Atari 2600 and ColecoVision, as well as an odd input device called the Joyboard, essentially a joystick the player stood on. Atari continued to be interested in the team's efforts throughout this period, and funded them with $500,000 in capital in return for first use of their resulting chipset.
      Also in the early 1980s, Jay worked on a project with Intermedics, Inc. to create their first microprocessor-based cardiac pacemaker. The microprocessor was called Lazarus and the pacemaker was eventually called Cosmos. Jay was listed co-inventor on two patents. US patent 4390022, Richard V. Calfee & Jay Miner, "Implantable device with microprocessor control", issued 1983-06-28, assigned to Intermedics, Inc. US patent 4404972, Pat L. Gordon; Richard V. Calfee & Jay Miner, "Implantable device with microprocessor control", issued 1983-06-28, assigned to Intermedics, Inc.
      The Amiga crew, having continuing serious financial problems, had sought more monetary support from investors that entire Spring. Amiga entered into discussions with Commodore. The discussions ultimately led to Commodore wanting to purchase Amiga outright, which would (from Commodore's viewpoint) cancel any outstanding contracts - including Atari Inc.'s. So instead of Amiga delivering the chipset, Commodore delivered a check of $500,000 to Atari on Amiga's behalf, in effect returning the funds invested into Amiga for completion of the Lorraine chipset.
      The original Amiga (1985)
      Jay worked at Commodore-Amiga for several years, in Los Gatos, California. They made good progress at the beginning, but as Commodore management changed, they became marginalised and the original Amiga staff was fired or left out on a one-by-one basis, until the entire Los Gatos office was closed. Miner later worked as a consultant for Commodore until it went bankrupt. He was known as the 'Padre' (father) of the Amiga among Amiga users.
      Jay always took his dog "Mitchy" (a cockapoo) with him wherever he went. While he worked at Atari, Mitchy even had her own ID-badge, and an embossing of Mitchy's paw print is visible on the inside of the Amiga 1000 top cover, alongside the signatures of the engineers who worked on it.
      Jay endured kidney problems for most of his life, according to his wife, and relied on dialysis. His sister donated one of her own. Miner died due to complications from kidney failure at the age of 62, just two months after Commodore declared bankruptcy.
      """;

  @Test
  void fulltextIndexConsistency() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.text STRING");

    // Create FULL_TEXT index with BY ITEM
    database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");

    database.transaction(() -> {
      for (int i = 0; i < TOT; ++i) {
        final MutableDocument v = database.newDocument("Doc");
        v.set("id", i);
        v.set("text", text);
        v.save();
      }

      TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Doc[text]");
      final List<String> keywords = ((LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0]).analyzeText(
          ((LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0]).getAnalyzer(), new Object[] { text });
      assertThat(keywords.isEmpty()).isFalse();

      for (final String k : keywords) {
        int totalPerKeyword = 0;

        for (final Index idx : typeIndex.getIndexesOnBuckets()) {

          final IndexCursor result = idx.get(new Object[] { k });
          int totalPerIndex = 0;
          while (result.hasNext()) {
            result.next();
            ++totalPerIndex;
          }

          assertThat(totalPerIndex).isEqualTo(result.estimateSize());

          totalPerKeyword += totalPerIndex;
        }
        assertThat(totalPerKeyword).isEqualTo(TOT);
      }
    });

  }

  @Test
  void indexingCompositeNonStringProperty() {
    // Multi-property full-text indexes are now supported, but only for STRING properties.
    // This test verifies that non-STRING properties are still rejected.
    assertThat(database.getSchema().existsType(TYPE_NAME)).isFalse();

    final DocumentType type = database.getSchema().buildDocumentType()
        .withName(TYPE_NAME)
        .withTotalBuckets(1)
        .create();
    type.createProperty("text", String.class);
    type.createProperty("count", Integer.class);
    assertThatThrownBy(() -> database.getSchema()
        .buildTypeIndex(TYPE_NAME, new String[] { "text", "count" })
        .withType(Schema.INDEX_TYPE.FULL_TEXT)
        .withPageSize(PAGE_SIZE)
        .withUnique(false)
        .create())
        // refused before the build, as the definition mistake it is rather than as a failed build (issue #12809)
        .isExactlyInstanceOf(IllegalArgumentException.class)
        .hasMessage("Full text index can only be defined on STRING properties, found: INTEGER");
  }

  @Test
  void query() {
    database.transaction(() -> {
      assertThat(database.getSchema().existsType("Docs")).isFalse();

      final DocumentType type = database.getSchema().createDocumentType("Docs");
      type.createProperty("text", String.class);
      final Index typeIndex = database.getSchema()
          .buildTypeIndex("Docs", new String[] { "text" })
          .withType(Schema.INDEX_TYPE.FULL_TEXT)
          .withUnique(false)
          .create();

      assertThat(database.getSchema().existsType("Docs")).isTrue();

      final String[] words = text.split(" ");

      for (int i = 0; i < words.length - 1; ++i) {

        final String toIndex = words[i].toLowerCase() + " has been indexed";

        if (skipIndexing(toIndex))
          continue;

        final MutableDocument doc = database.newDocument("Docs");
        doc.set("id", i);
        doc.set("text", toIndex);
        doc.save();
      }

      for (int i = 0; i < words.length - 1; ++i) {
        final String toFind = words[i].toLowerCase();

        if (skipIndexing(toFind))
          continue;

        // CONTAINSTEXT, not =: since issue #8435 an equality on a FULL_TEXT-indexed property is exact, not a token search
        final ResultSet result = database.query("sql", "select from Docs where text CONTAINSTEXT ?", toFind);
        assertThat(result.hasNext())
            .isTrue()
            .withFailMessage("Cannot find key '" + toFind + "'");

        final Result res = result.next();
        assertThat(res).isNotNull();

        final String content = res.getProperty("text").toString().toLowerCase();
        assertThat(content.contains(toFind))
            .isTrue()
            .withFailMessage("Cannot find the word '" + toFind + "' in indexed text '" + content + "'");
      }
    });
  }

  @Test
  void nullValuesViaSQL() {
    assertThatThrownBy(() -> database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE doc");
      database.command("sql", "CREATE PROPERTY doc.str STRING");
      database.command("sql", "CREATE INDEX ON doc (str) FULL_TEXT null_strategy error");
      database.command("sql", "INSERT INTO doc (str) VALUES ('a'), ('b'), (null)");
    })).isInstanceOf(TransactionException.class);

    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE doc2");
      database.command("sql", "CREATE PROPERTY doc2.str STRING");
      database.command("sql", "CREATE INDEX ON doc2 (str) FULL_TEXT null_strategy skip");
      database.command("sql", "INSERT INTO doc2 (str) VALUES ('a'), ('b'), (null)");

      // ISSUE #4475: the FULL_TEXT index must report the actual NULL_STRATEGY (SKIP), not ERROR
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("doc2[str]");
      assertThat(index.getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);

      // schema:indexes introspection must also expose SKIP
      final ResultSet rs = database.query("sql",
          "SELECT name, nullStrategy FROM schema:indexes WHERE name = 'doc2[str]'");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().getProperty("nullStrategy").toString()).isEqualTo("SKIP");

      // a subtype created after the parent FULL_TEXT index must inherit NULL_STRATEGY SKIP on every bucket index
      database.command("sql", "CREATE DOCUMENT TYPE doc3 EXTENDS doc2");
      for (final Index bucketIndex : ((TypeIndex) database.getSchema().getIndexByName("doc2[str]")).getIndexesOnBuckets())
        assertThat(bucketIndex.getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);

      // and the inherited bucket index must accept the null value instead of failing the commit
      database.command("sql", "INSERT INTO doc3 (str) VALUES (null)");
    });
  }

  /**
   * Tests that METADATA in CREATE INDEX SQL is passed to the full-text index builder.
   * The metadata configures the analyzer class for the full-text index.
   */
  @Test
  void createIndexWithMetadata() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql",
          "CREATE INDEX ON Article (title) FULL_TEXT METADATA {\"analyzer\": \"org.apache.lucene.analysis.en.EnglishAnalyzer\", \"allowLeadingWildcard\": true}");

      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article[title]");
      assertThat(index).isNotNull();
      assertThat(index.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);

      // Verify metadata was applied
      final LSMTreeFullTextIndex ftIndex = (LSMTreeFullTextIndex) index.getIndexesOnBuckets()[0];
      assertThat(ftIndex.getAnalyzer()).isInstanceOf(EnglishAnalyzer.class);
    });
  }

  @Test
  void multiPropertyIndex() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article2");
      database.command("sql", "CREATE PROPERTY Article2.title STRING");
      database.command("sql", "CREATE PROPERTY Article2.body STRING");
      database.command("sql", "CREATE INDEX ON Article2 (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article2 SET title = 'Java Programming', body = 'Learn Java basics'");
      database.command("sql", "INSERT INTO Article2 SET title = 'Python Tutorial', body = 'Python programming guide'");
    });

    database.transaction(() -> {
      // Search should find documents matching in either field
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article2[title,body]");
      final IndexCursor cursor = index.get(new Object[] { "java programming" });

      int count = 0;
      while (cursor.hasNext()) {
        cursor.next();
        count++;
      }
      // Both documents should match (Java appears in title of doc1, programming in both)
      assertThat(count).isEqualTo(2);
    });
  }

  @Test
  void multiPropertyIndexFieldSpecificSearch() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article3");
      database.command("sql", "CREATE PROPERTY Article3.title STRING");
      database.command("sql", "CREATE PROPERTY Article3.body STRING");
      database.command("sql", "CREATE INDEX ON Article3 (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article3 SET title = 'Java Programming', body = 'Learn basics'");
      database.command("sql", "INSERT INTO Article3 SET title = 'Python Tutorial', body = 'Java programming guide'");
    });

    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article3[title,body]");

      // First, test unqualified search to verify both documents are indexed
      final IndexCursor allJavaCursor = index.get(new Object[] { "java" });
      int allJavaCount = 0;
      while (allJavaCursor.hasNext()) {
        allJavaCursor.next();
        allJavaCount++;
      }
      // Both documents have "java" somewhere
      assertThat(allJavaCount).isEqualTo(2);

      // Field-specific search: only match "java" in the title field
      final IndexCursor titleCursor = index.get(new Object[] { "title:java" });
      final Set<String> titlesFound = new HashSet<>();
      while (titleCursor.hasNext()) {
        final Identifiable record = titleCursor.next();
        titlesFound.add(record.asDocument().getString("title"));
      }
      // Only first document has "java" in title
      assertThat(titlesFound).containsExactly("Java Programming");

      // Field-specific search: only match "java" in the body field
      final IndexCursor bodyCursor = index.get(new Object[] { "body:java" });
      final Set<String> bodiesFound = new HashSet<>();
      while (bodyCursor.hasNext()) {
        final Identifiable record = bodyCursor.next();
        bodiesFound.add(record.asDocument().getString("title"));
      }
      // Only second document has "java" in body
      assertThat(bodiesFound).containsExactly("Python Tutorial");
    });
  }

  @Test
  void multiPropertyIndexRemove() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article4");
      database.command("sql", "CREATE PROPERTY Article4.title STRING");
      database.command("sql", "CREATE PROPERTY Article4.body STRING");
      database.command("sql", "CREATE INDEX ON Article4 (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article4 SET title = 'Java Programming', body = 'Learn basics'");
    });

    // Delete the document and verify it's removed from the index
    database.transaction(() ->
      database.command("sql", "DELETE FROM Article4 WHERE title = 'Java Programming'"));

    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article4[title,body]");
      final IndexCursor cursor = index.get(new Object[] { "java" });

      int count = 0;
      while (cursor.hasNext()) {
        cursor.next();
        count++;
      }
      // Document should be removed from index
      assertThat(count).isEqualTo(0);
    });
  }

  /**
   * Tests that multi-property full-text indexes work correctly after database restart.
   * This verifies that the propertyCount is correctly derived from getPropertyNames()
   * rather than being hardcoded to 1 when loading from disk.
   */
  @Test
  void multiPropertyIndexPersistence() {
    // Create index and insert documents
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article5");
      database.command("sql", "CREATE PROPERTY Article5.title STRING");
      database.command("sql", "CREATE PROPERTY Article5.body STRING");
      database.command("sql", "CREATE INDEX ON Article5 (title, body) FULL_TEXT");

      database.command("sql", "INSERT INTO Article5 SET title = 'Java Programming', body = 'Learn Java basics'");
      database.command("sql", "INSERT INTO Article5 SET title = 'Python Tutorial', body = 'Python programming guide'");
    });

    // Verify index works before restart
    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article5[title,body]");
      final IndexCursor cursor = index.get(new Object[] { "java programming" });

      int countBeforeRestart = 0;
      while (cursor.hasNext()) {
        cursor.next();
        countBeforeRestart++;
      }
      assertThat(countBeforeRestart).isEqualTo(2);
    });

    // Close and reopen the database to simulate restart
    reopenDatabase();

    // Verify index still works after restart
    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article5[title,body]");
      assertThat(index).isNotNull();
      assertThat(index.getPropertyNames()).containsExactly("title", "body");

      // Search should still find documents
      final IndexCursor cursor = index.get(new Object[] { "java programming" });

      int countAfterRestart = 0;
      while (cursor.hasNext()) {
        cursor.next();
        countAfterRestart++;
      }
      // Both documents should still be found after restart
      assertThat(countAfterRestart).isEqualTo(2);
    });

    // Verify we can insert new documents after restart
    database.transaction(() ->
      database.command("sql", "INSERT INTO Article5 SET title = 'Database Design', body = 'SQL and NoSQL databases'"));

    // Verify the new document is indexed correctly
    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Article5[title,body]");
      final IndexCursor cursor = index.get(new Object[] { "database" });

      int count = 0;
      while (cursor.hasNext()) {
        cursor.next();
        count++;
      }
      // New document should be found
      assertThat(count).isEqualTo(1);
    });
  }

  @Test
  void scoreExposure() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      // This test validates the legacy term-coordination (match-count) scoring, so pin CLASSIC similarity explicitly: new
      // full-text indexes now default to BM25 (issue #4687).
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT METADATA {\"similarity\": \"CLASSIC\"}");

      // Insert documents with varying keyword matches
      // Score = number of search keywords that match in the document
      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'java programming language'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'java database system'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc3', content = 'programming language tutorial'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc4', content = 'python scripting language'");
    });

    database.transaction(() -> {
      // Search for "java programming language" - three keywords
      // Doc1 matches all 3 keywords → score 3
      // Doc2 matches 1 keyword (java) → score 1
      // Doc3 matches 2 keywords (programming, language) → score 2
      // Doc4 matches 1 keyword (language) → score 1
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Article[content]");
      final IndexCursor cursor = typeIndex.get(new Object[] { "java programming language" });

      final Map<String, Integer> docScores = new HashMap<>();

      while (cursor.hasNext()) {
        final Identifiable record = cursor.next();
        final int score = cursor.getScore();
        assertThat(score).isGreaterThan(0);

        // Load the document to get the title
        final String title = record.asDocument().getString("title");
        docScores.put(title, score);
      }

      assertThat(docScores).hasSize(4);
      assertThat(docScores.get("Doc1")).isEqualTo(3); // matches all 3 keywords
      assertThat(docScores.get("Doc2")).isEqualTo(1); // matches 1 keyword (java)
      assertThat(docScores.get("Doc3")).isEqualTo(2); // matches 2 keywords (programming, language)
      assertThat(docScores.get("Doc4")).isEqualTo(1); // matches 1 keyword (language)
    });

    // Temporarily comment out SQL tests until we verify they go through the right path
    /*
    database.transaction(() -> {
      // Test SQL query with score exposure
      final ResultSet result = database.query("sql", "SELECT FROM Article WHERE content = 'java programming language'");

      final Map<String, Integer> docScores = new HashMap<>();

      while (result.hasNext()) {
        final Result res = result.next();
        assertThat(res).isNotNull();

        final String title = res.getProperty("title");
        final Integer score = res.getProperty("$score");

        assertThat(score).isNotNull();
        assertThat(score).isGreaterThan(0);

        docScores.put(title, score);
      }

      // All 4 documents should be found
      assertThat(docScores).hasSize(4);

      // Verify scores match expectations
      assertThat(docScores.get("Doc1")).isEqualTo(3); // matches all 3 keywords
      assertThat(docScores.get("Doc2")).isEqualTo(1); // matches 1 keyword (java)
      assertThat(docScores.get("Doc3")).isEqualTo(2); // matches 2 keywords (programming, language)
      assertThat(docScores.get("Doc4")).isEqualTo(1); // matches 1 keyword (language)
    });
    */

    // TODO: Investigate SQL query path to ensure scores are exposed
    /*
    database.transaction(() -> {
      // Test single keyword search
      final ResultSet result = database.query("sql", "SELECT FROM Article WHERE content = 'java'");

      int count = 0;
      while (result.hasNext()) {
        final Result res = result.next();
        final Integer score = res.getProperty("$score");

        assertThat(score).isNotNull();
        assertThat(score).isEqualTo(1); // Single keyword match always scores 1
        count++;
      }

      // Doc1 and Doc2 contain "java"
      assertThat(count).isEqualTo(2);
    });
    */
  }

  @Test
  void scoreInSQLProjection() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Article");
      database.command("sql", "CREATE PROPERTY Article.title STRING");
      database.command("sql", "CREATE PROPERTY Article.content STRING");
      database.command("sql", "CREATE INDEX ON Article (content) FULL_TEXT");

      database.command("sql", "INSERT INTO Article SET title = 'Doc1', content = 'java programming language'");
      database.command("sql", "INSERT INTO Article SET title = 'Doc2', content = 'java database'");
    });

    database.transaction(() -> {
      // Test $score projection with SEARCH_INDEX function
      final ResultSet result = database.query("sql",
          "SELECT title, $score FROM Article WHERE SEARCH_INDEX('Article[content]', 'java programming') = true");

      final Map<String, Float> scores = new HashMap<>();
      while (result.hasNext()) {
        final Result r = result.next();
        final String title = r.getProperty("title");
        final Float score = r.getProperty("$score");
        assertThat(score).isNotNull();
        assertThat(score).isGreaterThan(0f);
        scores.put(title, score);
      }

      assertThat(scores).hasSize(2);
      // Doc1 matches both 'java' and 'programming', Doc2 only 'java'
      assertThat(scores.get("Doc1")).isGreaterThan(scores.get("Doc2"));
    });
  }

  @Test
  void fullTextIndexWithShardedType() {
    // Test that full-text searches work correctly on sharded types
    // This test verifies that TypeIndex searches ALL buckets for full-text queries
    database.transaction(() -> {
      // Create a sharded type with 3 buckets
      database.getSchema().buildDocumentType().withName("ArticleSharded").withTotalBuckets(3).create();
      database.command("sql", "CREATE PROPERTY ArticleSharded.title STRING");
      database.command("sql", "CREATE PROPERTY ArticleSharded.body STRING");
      database.command("sql", "CREATE INDEX ON ArticleSharded (title, body) FULL_TEXT");

      // Insert documents - they will be distributed across different buckets
      database.command("sql", "INSERT INTO ArticleSharded SET title = 'Java Programming', body = 'Learn basics'");
      database.command("sql", "INSERT INTO ArticleSharded SET title = 'Python Tutorial', body = 'Java programming guide'");
      database.command("sql", "INSERT INTO ArticleSharded SET title = 'Go Language', body = 'Concurrency in Go'");
    });

    database.transaction(() -> {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("ArticleSharded[title,body]");

      // Verify the type has multiple buckets
      assertThat(index.getIndexesOnBuckets().length).isGreaterThan(1);

      // Test unqualified search - should find all documents with "java"
      final IndexCursor allJavaCursor = index.get(new Object[] { "java" });
      int allJavaCount = 0;
      while (allJavaCursor.hasNext()) {
        allJavaCursor.next();
        allJavaCount++;
      }
      // Both documents have "java" somewhere
      assertThat(allJavaCount).isEqualTo(2);

      // Test field-specific search through TypeIndex (not bypassing it)
      // This should search ALL buckets, not just one based on the query string hash
      final IndexCursor titleCursor = index.get(new Object[] { "title:java" });
      final Set<String> titlesFound = new HashSet<>();
      while (titleCursor.hasNext()) {
        final Identifiable record = titleCursor.next();
        titlesFound.add(record.asDocument().getString("title"));
      }
      // Only first document has "java" in title
      assertThat(titlesFound).containsExactly("Java Programming");

      // Test field-specific search for "java" in body field
      final IndexCursor bodyCursor = index.get(new Object[] { "body:java" });
      final Set<String> bodiesFound = new HashSet<>();
      while (bodyCursor.hasNext()) {
        final Identifiable record = bodyCursor.next();
        bodiesFound.add(record.asDocument().getString("title"));
      }
      // Only second document has "java" in body
      assertThat(bodiesFound).containsExactly("Python Tutorial");
    });
  }

  /**
   * Contract test for {@link LSMTreeFullTextIndex#putReplay} (issue #4073). At commit time
   * {@code TransactionIndexContext.applyChanges} hands the wrapper already-analyzed storage
   * tokens (queued by the underlying LSM-Tree at original-call time). {@code putReplay} must
   * forward them verbatim to the underlying index, NOT re-analyze them.
   * <p>
   * The observable: {@code put} of a multi-word value tokenizes into N postings;
   * {@code putReplay} of the same string stores it as a single posting (no tokenization).
   * This pins the contract that fixes the prior shape-sniff heuristic - which would silently
   * re-analyze single-property tokens at replay (a soundness hazard with non-idempotent
   * analyzers like stemmers).
   */
  @Test
  void putReplayForwardsTokenVerbatimWithoutTokenizing() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE ReplayDoc");
      database.command("sql", "CREATE PROPERTY ReplayDoc.text STRING");
      database.command("sql", "CREATE INDEX ON ReplayDoc (text) FULL_TEXT");
    });

    database.transaction(() -> {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("ReplayDoc[text]");
      final LSMTreeFullTextIndex idx = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];

      assertThat(idx.countEntries()).isZero();

      // Three space-separated words; put() would tokenize into three postings.
      final String multiWord = "alpha beta gamma";
      final RID rid = new RID(idx.getAssociatedBucketId(), 0);

      idx.putReplay(new Object[] { multiWord }, new RID[] { rid });
    });

    database.transaction(() -> {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("ReplayDoc[text]");
      final LSMTreeFullTextIndex idx = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];

      // putReplay stores the string as a single posting (no tokenization). If the wrapper had
      // re-analyzed it, countEntries would be 3 (one per word).
      assertThat(idx.countEntries()).isEqualTo(1L);
    });
  }

  /**
   * Mirror test for {@link LSMTreeFullTextIndex#removeReplay}: an already-analyzed storage
   * token carried through commit replay must reach the underlying index verbatim. Verifies
   * via {@code idx.get}, which reports the surviving RIDs of the key under test rather than the
   * whole index.
   */
  @Test
  void removeReplayForwardsTokenVerbatimWithoutTokenizing() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE ReplayRemoveDoc");
      database.command("sql", "CREATE PROPERTY ReplayRemoveDoc.text STRING");
      database.command("sql", "CREATE INDEX ON ReplayRemoveDoc (text) FULL_TEXT");
    });

    database.transaction(() -> {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("ReplayRemoveDoc[text]");
      final LSMTreeFullTextIndex idx = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];

      final RID rid = new RID(idx.getAssociatedBucketId(), 0);
      // Single lowercase token survives StandardAnalyzer unchanged; this lets idx.get find it.
      idx.putReplay(new Object[] { "alphabetagamma" }, new RID[] { rid });
    });

    database.transaction(() -> {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("ReplayRemoveDoc[text]");
      final LSMTreeFullTextIndex idx = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];

      assertThat(idx.get(new Object[] { "alphabetagamma" }).hasNext()).isTrue();

      final RID rid = new RID(idx.getAssociatedBucketId(), 0);
      idx.removeReplay(new Object[] { "alphabetagamma" }, rid);
    });

    database.transaction(() -> {
      final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("ReplayRemoveDoc[text]");
      final LSMTreeFullTextIndex idx = (LSMTreeFullTextIndex) typeIndex.getIndexesOnBuckets()[0];
      assertThat(idx.get(new Object[] { "alphabetagamma" }).hasNext()).isFalse();
    });
  }

  private boolean skipIndexing(final String toIndex) {
    boolean skip = false;
    for (int j = 0; j < toIndex.length(); j++) {
      final char c = toIndex.charAt(j);
      if (!Character.isLetterOrDigit(c) && c != ' ')
        skip = true;
    }

    if (skip)
      return true;
    return false;
  }

  /*
   * Issue #13472: a FULL_TEXT index and a key index (LSM_TREE) sit side by side on the same properties, as a Neo4j TEXT or
   * FULLTEXT index does next to a RANGE one. Before, a type held one index per property list outside COLUMNAR, and the second
   * request was refused ("already exists on the same properties as LSM_TREE").
   */
  private void createDocType() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.body STRING");
  }

  // Regression: #13472
  @Test
  void aFullTextIndexComesNextToAKeyIndex() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");

    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");
    reopenDatabase();
    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");
  }

  // Regression: #13472
  @Test
  void aKeyIndexComesNextToAFullTextIndex() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");

    assertBothIndexes("Doc[body]_lsm_tree", "Doc[body]");
    reopenDatabase();
    assertBothIndexes("Doc[body]_lsm_tree", "Doc[body]");
  }

  // Regression: #13472
  @Test
  void droppingOneLeavesTheOtherFoundAsBefore() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");

    database.command("sql", "DROP INDEX `Doc[body]`");
    final DocumentType type = database.getSchema().getType("Doc");
    // alone again, the FULL_TEXT index is the one the untyped lookups find, as it was before the key index came
    assertThat(type.getPolymorphicIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");
    assertThat(type.getIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");
    assertThat(type.getAllIndexes(false)).hasSize(1);
    reopenDatabase();
    assertThat(database.getSchema().getType("Doc").getPolymorphicIndexByProperties("body").getName()).isEqualTo("Doc[body]_fulltext");

    // and a key index can come back next to it
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    assertBothIndexes("Doc[body]", "Doc[body]_fulltext");

    database.command("sql", "DROP INDEX `Doc[body]_fulltext`");
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[body]");
  }

  // Regression: #13472
  @Test
  void bothIndexesAreMaintainedByEveryWrite() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET body = 'quick brown fox'");
      database.command("sql", "INSERT INTO Doc SET body = 'lazy dog'");
    });

    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'brown') = true")).isEqualTo(1L);

    database.transaction(() -> database.command("sql", "UPDATE Doc SET body = 'lazy cat' WHERE body = 'lazy dog'"));
    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy dog'")).isZero();
    assertThat(count("SELECT count() AS c FROM Doc WHERE body = 'lazy cat'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'cat') = true")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]_fulltext', 'dog') = true")).isZero();
  }

  // Regression: #13472
  @Test
  void aSubTypeFindsBothIndexesOfItsSuperType() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX ON Doc (body) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Memo EXTENDS Doc");

    final LocalDocumentType memo = (LocalDocumentType) database.getSchema().getType("Memo");
    assertThat(memo.getPolymorphicIndexByProperties(List.of("body"), Schema.INDEX_TYPE.LSM_TREE).getName())
        .isEqualTo("Doc[body]_lsm_tree");
    assertThat(memo.getPolymorphicIndexByProperties(List.of("body"), Schema.INDEX_TYPE.FULL_TEXT).getName()).isEqualTo("Doc[body]");

    database.transaction(() -> database.command("sql", "INSERT INTO Memo SET body = 'lazy dog'"));
    assertThat(count("SELECT count() AS c FROM Memo WHERE body = 'lazy dog'")).isEqualTo(1L);
    assertThat(count("SELECT count() AS c FROM Doc WHERE SEARCH_INDEX('Doc[body]', 'dog') = true")).isEqualTo(1L);
  }

  // Regression: #13472
  /**
   * Two unnamed builds of the two families on the same properties, both past the name they derive before the schema lock and
   * waiting for it: the second to get the lock must not publish its index under the name the first one took, or the first index
   * is no longer reachable by name. The name is decided under the lock.
   */
  @Test
  void twoFamiliesBuiltAtOnceTakeDistinctNames() throws Exception {
    createDocType();
    final Schema schema = database.getSchema();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final Thread fullText = new Thread(() -> build(schema, Schema.INDEX_TYPE.FULL_TEXT, failures), "build-full-text");
    final Thread key = new Thread(() -> build(schema, Schema.INDEX_TYPE.LSM_TREE, failures), "build-key");

    ((DatabaseInternal) database).executeInWriteLock(() -> {
      fullText.start();
      key.start();
      // both builds wait for the database write lock this thread holds, so both derived their name with no index there
      awaitWaitingForTheWriteLock(fullText);
      awaitWaitingForTheWriteLock(key);
      return null;
    });
    fullText.join(30_000);
    key.join(30_000);
    assertThat(failures).isEmpty();

    final LocalDocumentType type = (LocalDocumentType) schema.getType("Doc");
    final TypeIndex keyIndex = type.getIndexByProperties(List.of("body"), Schema.INDEX_TYPE.LSM_TREE);
    final TypeIndex fullTextIndex = type.getIndexByProperties(List.of("body"), Schema.INDEX_TYPE.FULL_TEXT);
    assertThat(keyIndex).isNotNull();
    assertThat(fullTextIndex).isNotNull();
    assertThat(keyIndex.getName()).isNotEqualTo(fullTextIndex.getName());
    assertThat(schema.getIndexByName(keyIndex.getName())).isSameAs(keyIndex);
    assertThat(schema.getIndexByName(fullTextIndex.getName())).isSameAs(fullTextIndex);
  }

  // Regression: #13472
  /**
   * A key index replaced by a request that fails is put back by the builder, from its definition: under its own manual name,
   * not under the name an unnamed key index next to the FULL_TEXT one would get.
   */
  @Test
  void aRestoredKeyIndexKeepsItsManualName() {
    createDocType();
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT");
    database.command("sql", "CREATE INDEX HandPicked ON Doc (body) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET body = 'same'");
      database.command("sql", "INSERT INTO Doc SET body = 'same'");
    });

    // a UNIQUE replacement cannot be built over the duplicate keys: the replaced index is restored
    assertThatThrownBy(() -> database.getSchema().buildTypeIndex("Doc", new String[] { "body" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(true).withReplaceIfIncompatible(true).create()).isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().existsIndex("HandPicked")).isTrue();
    assertThat(database.getSchema().getIndexByName("HandPicked").isUnique()).isFalse();
    assertThat(database.getSchema().existsIndex("Doc[body]_lsm_tree")).isFalse();
    assertThat(database.getSchema().getIndexByName("Doc[body]").getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
  }

  private static void build(final Schema schema, final Schema.INDEX_TYPE indexType, final List<Throwable> failures) {
    try {
      schema.buildTypeIndex("Doc", new String[] { "body" }).withType(indexType).withUnique(false).create();
    } catch (final Throwable t) {
      failures.add(t);
    }
  }

  private static void awaitWaitingForTheWriteLock(final Thread thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      if (thread.getState() == Thread.State.WAITING)
        for (final StackTraceElement frame : thread.getStackTrace())
          if (frame.getClassName().equals(RWLockContext.class.getName()) && frame.getMethodName().equals("writeLock"))
            return;
      Thread.sleep(5);
    }
    throw new AssertionError(thread.getName() + " never waited for the database write lock");
  }

  /** Both indexes registered under their names, each found by its family, and the key index by the untyped lookups. */
  private void assertBothIndexes(final String keyIndexName, final String fullTextIndexName) {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    final List<String> body = List.of("body");

    final TypeIndex key = type.getIndexByProperties(body, Schema.INDEX_TYPE.LSM_TREE);
    final TypeIndex fullText = type.getIndexByProperties(body, Schema.INDEX_TYPE.FULL_TEXT);
    assertThat(key.getName()).isEqualTo(keyIndexName);
    assertThat(key.getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
    assertThat(fullText.getName()).isEqualTo(fullTextIndexName);
    assertThat(fullText.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);

    assertThat(type.getIndexByProperties("body")).isSameAs(key);
    assertThat(type.getPolymorphicIndexByProperties("body")).isSameAs(key);
    assertThat(new HashSet<>(type.getAllIndexes(false))).isEqualTo(Set.of(key, fullText));
    assertThat(type.getIndexesByProperties("body")).containsExactlyInAnyOrder(key, fullText);
    assertThat(database.getSchema().getIndexByName(keyIndexName)).isSameAs(key);
    assertThat(database.getSchema().getIndexByName(fullTextIndexName)).isSameAs(fullText);
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
