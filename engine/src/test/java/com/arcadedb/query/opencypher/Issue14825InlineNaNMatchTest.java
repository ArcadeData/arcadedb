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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14825: an inline property map {@code {k: NaN}} means
 * {@code k = NaN}, which is never true, so it matches no stored NaN in any pattern position (Java's {@code Double.equals} says NaN
 * equals NaN, and the inline matcher used to trust it). A MERGE with a NaN property is refused, as Neo4j refuses it, since it could
 * never find what it would create.
 */
class Issue14825InlineNaNMatchTest extends TestHelper {

  @BeforeEach
  void createGraph() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:A {k: 0.0/0.0, id: 1})-[:R {w: 0.0/0.0}]->(b:B {k: 0.0/0.0, id: 2}), (:L {k: [0.0/0.0], id: 3})").close());
  }

  @Test
  void anInlineNaNMatchesNoStoredNaN() {
    assertThat(count("MATCH (n) WHERE n.k = 0.0/0.0 RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (n:A {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (n {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:A)-[r:R {w: 0.0/0.0}]->(b) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:A)-[r:R]->(b:B {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:A) WHERE EXISTS { (a)-[:R {w: 0.0/0.0}]->() } RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:A) RETURN size([(a)-[:R]->(b {k: 0.0/0.0}) | b]) AS c")).isZero();
    assertThat(count("MATCH (n {k: [0.0/0.0]}) RETURN count(*) AS c")).isZero();
  }

  /** A parameter can carry a Double or a Float NaN, which the HTTP API cannot. */
  @Test
  void aNaNParameterMatchesNoStoredNaN() {
    database.transaction(() -> database.command("opencypher", "CREATE (:F {k: $f})", Map.of("f", Float.NaN)).close());
    for (final Object nan : new Object[] { Double.NaN, Float.NaN }) {
      assertThat(count("MATCH (n {k: $p}) RETURN count(*) AS c", nan)).isZero();
      assertThat(count("MATCH (n:F {k: $p}) RETURN count(*) AS c", nan)).isZero();
      assertThat(count("MATCH (a:A)-[r:R {w: $p}]->(b) RETURN count(*) AS c", nan)).isZero();
    }
  }

  @Test
  void aMergeWithANaNPropertyIsRefused() {
    assertNaNMergeRefused("MERGE (n:A {k: 0.0/0.0}) RETURN n.id AS id", null);
    assertNaNMergeRefused("MATCH (a:A), (b:B) MERGE (a)-[r:R {w: 0.0/0.0}]->(b) RETURN count(*) AS c", null);
    assertNaNMergeRefused("MERGE (n:A {k: $p})", Double.NaN);
    assertNaNMergeRefused("MERGE (n:A {k: $p})", Float.NaN);
    assertNaNMergeRefused("MATCH (a:A), (b:B) MERGE (a)-[r:R {w: $p}]->(b)", Double.NaN);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
  }

  /** merge.node and merge.relationship find nothing with a NaN either, so they refuse it as MERGE does instead of creating on every call. */
  @Test
  void aMergeProcedureWithANaNPropertyIsRefused() {
    assertNaNProcedureRefused("CALL merge.node(['A'], {k: 0.0/0.0}) YIELD node RETURN node", null);
    assertNaNProcedureRefused("CALL merge.node(['A'], {k: $p}) YIELD node RETURN node", Float.NaN);
    assertNaNProcedureRefused("MATCH (a:A), (b:B) CALL merge.relationship(a, 'R', {w: 0.0/0.0}, {}, b) YIELD rel RETURN rel", null);
    assertNaNProcedureRefused("MATCH (a:A), (b:B) CALL merge.relationship(a, 'R', {w: $p}, {}, b) YIELD rel RETURN rel", Double.NaN);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
  }

  /** A list holding NaN is not refused, as by Neo4j: it matches nothing, so the MERGE creates. */
  @Test
  void aMergeWithAListHoldingNaNCreates() {
    database.transaction(() -> database.command("opencypher", "MERGE (n:L {k: [0.0/0.0]})").close());
    assertThat(count("MATCH (n:L) RETURN count(n) AS c")).isEqualTo(2);
  }

  /** What the matcher compares besides NaN stays as it was: numbers by value across types, and the declared text form. */
  @Test
  void otherValuesStillMatch() {
    database.getSchema().getOrCreateVertexType("S").createProperty("s", Type.STRING);
    database.transaction(() -> database.command("opencypher", "CREATE (:I {k: 1, f: 1.5}), (:S {s: 1})").close());
    assertThat(count("MATCH (n {k: 1.0}) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n {f: 1.5}) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n {s: 1}) RETURN count(*) AS c")).isEqualTo(1);
    database.transaction(() -> {
      database.command("opencypher", "MERGE (n:I {k: 1.0})").close();
      database.command("opencypher", "MERGE (n:I {f: 1.5})").close();
      database.command("opencypher", "MERGE (n:S {s: 1})").close();
    });
    assertThat(count("MATCH (n:I) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:S) RETURN count(n) AS c")).isEqualTo(1);
  }

  /** An index on the property does not turn the NaN into a match either. */
  @Test
  void anIndexedNaNMatchesNothing() {
    database.getSchema().getType("A").createProperty("k", Type.DOUBLE);
    database.getSchema().getType("A").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    assertThat(count("MATCH (n:A {k: 0.0/0.0}) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (n:A {k: $p}) RETURN count(*) AS c", Double.NaN)).isZero();
    assertThat(count("MATCH (n:A) WHERE n.k = $p RETURN count(*) AS c", Double.NaN)).isZero();
  }

  private void assertNaNMergeRefused(final String statement, final Object nan) {
    final Map<String, Object> parameters = nan == null ? Map.of() : Map.of("p", nan);
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
        .as(statement + " " + nan).isInstanceOf(CommandSemanticException.class).hasMessageContaining("NaN property value");
  }

  private void assertNaNProcedureRefused(final String statement, final Object nan) {
    final Map<String, Object> parameters = nan == null ? Map.of() : Map.of("p", nan);
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", statement, parameters).close()))
        .as(statement + " " + nan).hasMessageContaining("NaN value for the identifying property");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private long count(final String query, final Object p) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of("p", p))) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
