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
package com.arcadedb.query.search;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15231: a Cypher {@code TEXT} index is a FULL_TEXT index over case-sensitive trigrams, and no full-text search of any
 * surface can answer from it: a BM25 search of its trigrams ranks rows that share any three characters with the query and finds
 * nothing for a query under three characters. #13934 refused it where SQL chooses a full-text index implicitly ({@code CONTAINSTEXT},
 * {@code SEARCH_FIELDS}) and the openCypher procedures refuse it by name, but the search services (HTTP, gRPC and MCP full-text
 * tools, the hybrid search) and {@code SEARCH_INDEX} still took it: by the type name alone, adding a TEXT index changed the answer
 * of a request that never named it, and by its name they answered where the procedure refuses.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FullTextSearchTextIndexTest extends TestHelper {
  private static final String[] BODIES = { "abcX", "Xbcd", "abcd" };
  private static final String[] TITLES = { "graph database", "travel notes", "cooking recipes" };

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      final VertexType doc2 = database.getSchema().createVertexType("Doc2");
      doc2.createProperty("title", Type.STRING);
      doc2.createProperty("body", Type.STRING);
      doc2.createProperty("note", Type.STRING);
      doc2.createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.getSchema().createVertexType("OnlyText").createProperty("body", Type.STRING);
    });
    database.getSchema().buildTypeIndex("Doc2", new String[] { "embedding" }).withLSMVectorType().withDimensions(4)
        .withSimilarity("COSINE").create();
    database.command("sql", "CREATE INDEX ON Doc2 (title) FULL_TEXT");

    database.transaction(() -> {
      for (int i = 0; i < BODIES.length; i++) {
        database.newVertex("Doc2").set("id", i).set("title", TITLES[i]).set("body", BODIES[i]).set("note", BODIES[i])
            .set("embedding", new float[] { 1f, i * 0.1f, 0f, 0f }).save();
        database.newVertex("OnlyText").set("id", i).set("body", BODIES[i]).save();
      }
    });
  }

  private void createTextIndexes() {
    // an unnamed TEXT index takes the name Type[property], the shape a search by the type name picks from
    database.command("opencypher", "CREATE TEXT INDEX doc2_body FOR (n:Doc2) ON (n.body)");
    database.command("opencypher", "CREATE TEXT INDEX FOR (n:Doc2) ON (n.note)");
    database.command("opencypher", "CREATE TEXT INDEX FOR (n:OnlyText) ON (n.body)");
  }

  // Regression: #15231
  @Test
  void aTypeNameSearchKeepsAnsweringFromTheWordIndexWhenATextIndexIsAdded() {
    final JSONObject args = new JSONObject().put("typeName", "Doc2").put("queryText", "graph");
    final JSONObject before = FullTextQuery.search(database, args);
    assertThat(before.getString("indexName")).isEqualTo("Doc2[title]");
    assertThat(before.getInt("count")).isEqualTo(1);

    createTextIndexes();

    final JSONObject after = FullTextQuery.search(database, args);
    assertThat(after.getString("indexName")).isEqualTo("Doc2[title]");
    assertThat(after.getInt("count")).isEqualTo(1);
    assertThat(ids(after.getJSONArray("results"))).containsExactly(0);
  }

  // Regression: #15231
  @Test
  void aTypeNameSearchDoesNotChooseATextIndex() {
    createTextIndexes();

    assertThatThrownBy(() -> FullTextQuery.search(database, new JSONObject().put("typeName", "OnlyText").put("queryText", "abcd")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("No full-text index found on type 'OnlyText'");
  }

  // Regression: #15231
  @Test
  void aTextIndexIsRefusedByNameByTheFullTextQueryAndNotOfferedAsAnAlternative() {
    createTextIndexes();

    for (final String name : new String[] { "doc2_body", "Doc2[note]", "OnlyText[body]" }) {
      assertThatThrownBy(() -> FullTextQuery.search(database, new JSONObject().put("indexName", name).put("queryText", "abcd")))
          .as("index %s", name).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("is not a full-text index")
          .satisfies(e -> {
            final String message = e.getMessage();
            final String available = message.substring(message.indexOf("Available full-text indexes"));
            assertThat(available).contains("Doc2[title]").doesNotContain("doc2_body").doesNotContain("Doc2[note]")
                .doesNotContain("OnlyText[body]");
          });
    }

    // the properties form derives the name of the unnamed TEXT index
    assertThatThrownBy(() -> FullTextQuery.search(database,
        new JSONObject().put("typeName", "OnlyText").put("properties", new JSONArray().put("body")).put("queryText", "abcd")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("is not a full-text index");
  }

  // Regression: #15231
  @Test
  void theWordIndexIsStillSearchedByNameNextToATextIndex() {
    createTextIndexes();

    final JSONObject response = FullTextQuery.search(database, new JSONObject().put("indexName", "Doc2[title]").put("queryText", "graph"));
    assertThat(response.getInt("count")).isEqualTo(1);
    assertThat(sqlIds("SELECT id FROM Doc2 WHERE SEARCH_INDEX('Doc2[title]', 'graph') = true")).containsExactly(0);
  }

  // Regression: #15231
  @Test
  void searchIndexRefusesATextIndex() {
    createTextIndexes();

    assertThatThrownBy(() -> sqlIds("SELECT id FROM Doc2 WHERE SEARCH_INDEX('doc2_body', 'abcd') = true"))
        .hasMessageContaining("TEXT index").hasMessageContaining("not a full-text index");
    assertThatThrownBy(() -> sqlIds("SELECT id FROM OnlyText WHERE SEARCH_INDEX('OnlyText[body]', 'ab') = true"))
        .hasMessageContaining("not a full-text index");
  }

  // Regression: #15231
  @Test
  void searchIndexMoreRefusesATextIndex() {
    createTextIndexes();
    final RID source;
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Doc2 WHERE id = 2")) {
      source = rs.next().getProperty("rid");
    }

    assertThatThrownBy(() -> sqlIds("SELECT id FROM Doc2 WHERE SEARCH_INDEX_MORE('doc2_body', [" + source + "]) = true"))
        .hasMessageContaining("TEXT index").hasMessageContaining("not a full-text index");
  }

  // Regression: #15231
  @Test
  void theHybridSearchRefusesATextIndexInItsFullTextLeg() {
    createTextIndexes();

    assertThatThrownBy(() -> HybridSearch.search(database, hybridArgs("doc2_body")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("is not a full-text index")
        .satisfies(e -> {
          final String message = e.getMessage();
          final String available = message.substring(message.indexOf("Available full-text indexes"));
          assertThat(available).contains("Doc2[title]").doesNotContain("doc2_body");
        });

    // control: the word index runs the leg
    final JSONObject result = HybridSearch.search(database, hybridArgs("Doc2[title]"));
    assertThat(result.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(1);
  }

  // Regression: #15231
  @Test
  void theAuthorityListsAndResolvesNoTextIndex() {
    createTextIndexes();

    assertThat(FullTextSearch.listFullTextIndexes(database)).containsExactly("Doc2[title]");
    assertThat(FullTextSearch.resolveFullTextIndex(database, "Doc2[title]").getName()).isEqualTo("Doc2[title]");
    assertThatThrownBy(() -> FullTextSearch.resolveFullTextIndex(database, "doc2_body")).isInstanceOf(InvalidArgumentException.class)
        .hasMessageContaining("TEXT index");
    assertThatThrownBy(() -> FullTextSearch.resolveFullTextIndexes(database, "OnlyText[body]"))
        .isInstanceOf(InvalidArgumentException.class).hasMessageContaining("TEXT index");
    assertThatThrownBy(() -> FullTextSearch.resolveReadableFullTextIndex(database, "doc2_body"))
        .isInstanceOf(InvalidArgumentException.class);
    assertThatThrownBy(() -> FullTextSearch.search(database, "doc2_body", "abcd")).isInstanceOf(InvalidArgumentException.class);
  }

  // Regression: #15231
  @Test
  void theOpenCypherProcedureStillRefusesATextIndex() {
    createTextIndexes();

    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher", "CALL db.index.fulltext.queryNodes('doc2_body', 'abcd') YIELD node RETURN node.id")) {
        while (rs.hasNext())
          rs.next();
      }
    }).hasMessageContaining("TEXT index");
  }

  private JSONObject hybridArgs(final String fulltextIndexName) {
    return new JSONObject().put("vectorIndexName", "Doc2[embedding]").put("queryVector", new JSONArray(List.of(1.0, 0.0, 0.0, 0.0)))
        .put("k", 3).put("fulltextIndexName", fulltextIndexName).put("fulltextQuery", "graph");
  }

  private List<Integer> ids(final JSONArray results) {
    final List<Integer> ids = new ArrayList<>();
    for (int i = 0; i < results.length(); i++)
      ids.add(results.getJSONObject(i).getJSONObject("properties").getInt("id"));
    return ids;
  }

  private List<Integer> sqlIds(final String sql) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }
}
