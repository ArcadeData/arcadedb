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
import com.arcadedb.query.sql.executor.ResultSet;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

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
    });
    database.transaction(() -> {
      a = database.newVertex("Doc").set("v", new float[] { 1.0f, 0.0f }).save().getIdentity();
      b = database.newVertex("Doc").set("v", new float[] { 0.0f, 1.0f }).save().getIdentity();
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
    assertRefused(() -> database.query("sql", "SELECT expand(`vector.discover`('Doc[v]', ?, 1, {efSearch: " + efSearch + "}))",
        List.of(List.of(a, b))).hasNext());
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, -1, -5 })
  void cypherQueryNodesRefusesEfSearchBelowOne(final int efSearch) {
    assertRefused(() -> count("opencypher",
        "CALL db.index.vector.queryNodes('Doc[v]', 1, [1.0, 0.0], {efSearch: " + efSearch + "}) YIELD node RETURN node"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 16, 100_000 })
  void efSearchOfOneOrMoreStillSearches(final int efSearch) {
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, {efSearch: " + efSearch + "}))")).isEqualTo(1);
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 1, " + efSearch + "))")).isEqualTo(1);
    assertThat(count("opencypher",
        "CALL db.index.vector.queryNodes('Doc[v]', 1, [1.0, 0.0], {efSearch: " + efSearch + "}) YIELD node RETURN node")).isEqualTo(1);
  }

  @Test
  void absentEfSearchKeepsTheIndexDefault() {
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 2))")).isEqualTo(2);
    assertThat(count("sql", "SELECT expand(`vector.neighbors`('Doc[v]', [1.0, 0.0], 2, {rerank: 0}))")).isEqualTo(2);
    assertThat(count("opencypher", "CALL db.index.vector.queryNodes('Doc[v]', 2, [1.0, 0.0]) YIELD node RETURN node")).isEqualTo(2);
  }

  private int count(final String language, final String query) {
    int n = 0;
    try (final ResultSet rs = database.query(language, query)) {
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
