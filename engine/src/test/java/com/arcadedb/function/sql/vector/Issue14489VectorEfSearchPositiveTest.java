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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A query-time {@code efSearch} below 1 is refused, as the index METADATA and the vector search service refuse it, instead of
 * being read as the internal "unset" sentinel and silently running with the default beam (issue #14489).
 */
class Issue14489VectorEfSearchPositiveTest extends TestHelper {
  private RID a;
  private RID b;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
      database.command("sql", "CREATE EDGE TYPE Rel");
      database.command("sql", "CREATE PROPERTY Rel.v ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Rel (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'EUCLIDEAN'}");
    });
    database.transaction(() -> {
      final MutableVertex va = database.newVertex("Doc").set("v", new float[] { 1.0f, 0.0f }).save();
      final MutableVertex vb = database.newVertex("Doc").set("v", new float[] { 0.0f, 1.0f }).save();
      // a third record, so that vector.discover and vector.recommend, which exclude their examples, have one to answer
      database.newVertex("Doc").set("v", new float[] { 0.8f, 0.2f }).save();
      va.newEdge("Rel", vb).set("v", new float[] { 1.0f, 0.0f }).save();
      a = va.getIdentity();
      b = vb.getIdentity();
    });
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void neighborsOptionsMapRefusesEfSearchBelowOne(final int efSearch) {
    assertRefused(() -> count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, {efSearch: " + efSearch + "}))"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void neighborsPositionalRefusesEfSearchBelowOne(final int efSearch) {
    assertRefused(() -> count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, " + efSearch + "))"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void discoverRefusesEfSearchBelowOne(final int efSearch) {
    assertRefused(() -> count("sql", "SELECT expand(`vector.discover`('Doc[v]', [[" + a + ", " + b + "]], 1, {efSearch: " + efSearch + "}))"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void recommendRefusesEfSearchBelowOne(final int efSearch) {
    // vector.recommend forwards efSearch to vector.neighbors, which refuses it
    assertRefused(() -> count("sql", "SELECT expand(`vector.recommend`('Doc[v]', [" + a + "], [], 1, {efSearch: " + efSearch + "}))"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void cypherQueryNodesRefusesEfSearchBelowOne(final int efSearch) {
    assertRefused(() -> count("opencypher",
        "CALL db.index.vector.queryNodes('Doc[v]', 1, [1.0, 0.0], {efSearch: " + efSearch + "}) YIELD node RETURN node"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void cypherQueryRelationshipsRefusesEfSearchBelowOne(final int efSearch) {
    assertThatThrownBy(() -> count("opencypher",
        "CALL db.index.vector.queryRelationships('Rel[v]', 1, [1.0, 0.0], {efSearch: " + efSearch
            + "}) YIELD relationship RETURN relationship"))
        // the error names the procedure the caller wrote, not the queryNodes one it shares the search with
        .hasStackTraceContaining("db.index.vector.queryRelationships() efSearch must be >= 1, got " + efSearch);
  }

  @Test
  void cypherQueryRelationshipsOptionErrorsNameTheProcedureCalled() {
    // a value FunctionOptions refuses, and an option it does not know, both name queryRelationships, not queryNodes
    assertThatThrownBy(() -> count("opencypher",
        "CALL db.index.vector.queryRelationships('Rel[v]', 1, [1.0, 0.0], {efSearch: 1.5}) YIELD relationship RETURN relationship"))
        .hasStackTraceContaining("'db.index.vector.queryRelationships'");
    assertThatThrownBy(() -> count("opencypher",
        "CALL db.index.vector.queryRelationships('Rel[v]', 1, [1.0, 0.0], {efSerach: 16}) YIELD relationship RETURN relationship"))
        .hasStackTraceContaining("'db.index.vector.queryRelationships'");
  }

  /**
   * A k of 0 answers no rows without searching, but an invalid {@code efSearch} given with it is still a caller mistake: the
   * options are checked before the zero answer.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, -1 })
  void efSearchBelowOneIsRefusedEvenWithKZero(final int efSearch) {
    assertRefused(() -> count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 0, {efSearch: " + efSearch + "}))"));
    assertRefused(() -> count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 0, " + efSearch + "))"));
    assertRefused(() -> count("sql", "SELECT expand(`vector.discover`('Doc[v]', [[" + a + ", " + b + "]], 0, {efSearch: " + efSearch + "}))"));
    assertRefused(() -> count("opencypher",
        "CALL db.index.vector.queryNodes('Doc[v]', 0, [1.0, 0.0], {efSearch: " + efSearch + "}) YIELD node RETURN node"));
  }

  @Test
  void kZeroStillAnswersNoRows() {
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 0))")).isZero();
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 0, {efSearch: 16}))")).isZero();
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 0, 16))")).isZero();
    assertThat(count("sql", "SELECT expand(`vector.discover`('Doc[v]', [[" + a + ", " + b + "]], 0))")).isZero();
    assertThat(count("sql", "SELECT expand(`vector.discover`('Doc[v]', [[" + a + ", " + b + "]], 0, {efSearch: 16}))")).isZero();
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 16, 100_000 })
  void efSearchOfOneOrMoreStillSearches(final int efSearch) {
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, {efSearch: " + efSearch + "}))")).isEqualTo(1);
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, " + efSearch + "))")).isEqualTo(1);
    assertThat(count("sql", "SELECT expand(`vector.discover`('Doc[v]', [[" + a + ", " + b + "]], 1, {efSearch: " + efSearch + "}))"))
        .isEqualTo(1);
    assertThat(count("sql", "SELECT expand(`vector.recommend`('Doc[v]', [" + a + "], [], 1, {efSearch: " + efSearch + "}))"))
        .isEqualTo(1);
    assertThat(count("opencypher",
        "CALL db.index.vector.queryNodes('Doc[v]', 1, [1.0, 0.0], {efSearch: " + efSearch + "}) YIELD node RETURN node")).isEqualTo(1);
    assertThat(count("opencypher", "CALL db.index.vector.queryRelationships('Rel[v]', 1, [1.0, 0.0], {efSearch: " + efSearch
        + "}) YIELD relationship RETURN relationship")).isEqualTo(1);
  }

  @Test
  void absentEfSearchKeepsTheIndexDefault() {
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 2))")).isEqualTo(2);
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 2, {rerank: 0}))")).isEqualTo(2);
    assertThat(count("opencypher", "CALL db.index.vector.queryNodes('Doc[v]', 2, [1.0, 0.0]) YIELD node RETURN node")).isEqualTo(2);
    // an explicit null is the absent option, not a beam of 0
    assertThat(count("opencypher", "CALL db.index.vector.queryNodes('Doc[v]', 2, [1.0, 0.0], $options) YIELD node RETURN node",
        Map.of("options", nullEfSearch()))).isEqualTo(2);
  }

  private static Map<String, Object> nullEfSearch() {
    final Map<String, Object> options = new HashMap<>();
    options.put("efSearch", null);
    return options;
  }

  private int count(final String language, final String query) {
    return count(language, query, Map.of());
  }

  private int count(final String language, final String query, final Map<String, Object> params) {
    int n = 0;
    try (final ResultSet rs = database.query(language, query, params)) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }

  private static void assertRefused(final ThrowingCallable call) {
    // the Cypher procedure may wrap the parsing exception, so the message is looked for along the cause chain
    assertThatThrownBy(call).hasStackTraceContaining("efSearch must be >= 1");
  }
}
