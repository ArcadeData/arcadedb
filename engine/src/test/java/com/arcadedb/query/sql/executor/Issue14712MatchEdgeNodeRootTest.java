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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14712: when the typed source of an {@code outE().inV()} (or {@code inE().outV()}, {@code bothE().bothV()})
 * hop reads its untyped target through {@code $matched}, the source cannot start the pattern, and the planner took the next
 * dependency-free node in pattern order: the untyped node between the two hops. An untyped root scans the vertex buckets
 * (#12743), and that node only ever binds an edge, so the MATCH answered no rows. The vertex at the other end now starts it.
 */
class Issue14712MatchEdgeNodeRootTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("F");
      database.command("sql", "CREATE VERTEX V SET k = 1");
      database.command("sql", "CREATE VERTEX V SET k = 2");
      database.command("sql", "CREATE EDGE F FROM (SELECT FROM V WHERE k = 1) TO (SELECT FROM V WHERE k = 2) SET i = 7");
    });
  }

  @Test
  void anonymousEdgeNodeIsNotTheRoot() {
    assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F').inV(){as:w} RETURN v.k AS a, w.k AS b"))
        .containsExactly("1-2");
  }

  @Test
  void namedEdgeNodeIsNotTheRoot() {
    assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F'){as:e}.inV(){as:w} RETURN v.k AS a, e.i AS b, w.k AS c"))
        .containsExactly("1-7-2");
  }

  @Test
  void incomingEdgeNodeIsNotTheRoot() {
    assertThat(rows("MATCH {type:V, as:v, where:(k > $matched.w.k)}.inE('F').outV(){as:w} RETURN v.k AS a, w.k AS b"))
        .containsExactly("2-1");
  }

  @Test
  void bothEdgeNodeIsNotTheRoot() {
    assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.bothE('F').bothV(){as:w} RETURN v.k AS a, w.k AS b"))
        .containsExactly("1-2");
  }

  @Test
  void shapesThatAlreadyWorkedAreUnchanged() {
    assertThat(rows("MATCH {type:V, as:v}.outE('F').inV(){as:w, where:(k > $matched.v.k)} RETURN v.k AS a, w.k AS b"))
        .containsExactly("1-2");
    assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.out('F'){as:w} RETURN v.k AS a, w.k AS b"))
        .containsExactly("1-2");
    assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F').inV(){as:w, type:V} RETURN v.k AS a, w.k AS b"))
        .containsExactly("1-2");
    assertThat(rows("MATCH {as:w}.inE('F'){as:e} RETURN e.i AS a, w.k AS b")).containsExactly("7-2");
  }

  /**
   * An untyped node written as the source of {@code inV()} is a vertex by the #12743 rule: it is not the target of an edge hop,
   * so it may still start the pattern, and a vertex has no {@code inV()}.
   */
  @Test
  void untypedSourceOfAVertexHopIsStillAVertex() {
    assertThat(rows("MATCH {as:e, where:(i = 7)}.inV(){as:w} RETURN e.i AS a, w.k AS b")).isEmpty();
    assertThat(rows("MATCH {as:e}.inV(){as:w, where:(k = 2)} RETURN e.i AS a, w.k AS b")).isEmpty();
  }

  private List<String> rows(final String match) {
    final List<String> result = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", match)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder line = new StringBuilder();
        for (final String column : new String[] { "a", "b", "c" })
          if (row.hasProperty(column)) {
            if (!line.isEmpty())
              line.append('-');
            line.append(row.<Object>getProperty(column));
          }
        result.add(line.toString());
      }
    }
    return result;
  }
}
