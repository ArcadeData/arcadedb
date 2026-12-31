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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A property declared with column types that differ across the types of a view is kept out of its columns. A third type
 * declaring the first type again brought the name back: with {@code A.p INTEGER}, {@code B.p DOUBLE} and {@code C.p INTEGER}
 * the view built an {@code INT} column for {@code p}.
 * <p>
 * The same holds for an edge property declared on only some of the edge types of a view: a slice whose values the column cannot
 * hand back exactly is not served from it.
 */
class GavPropertyTypeConflictTest extends TestHelper {
  private static final double DEFAULT_WEIGHT = 5.0;

  private RID a;
  private RID b;

  /** A.p INTEGER, B.p DOUBLE and C.p INTEGER, with one vertex of A, two of B and one of C. */
  private void createConflictingVertexTypes() {
    database.command("sqlscript", """
        CREATE VERTEX TYPE A; CREATE PROPERTY A.p INTEGER; CREATE PROPERTY A.q INTEGER;
        CREATE VERTEX TYPE B; CREATE PROPERTY B.p DOUBLE;
        CREATE VERTEX TYPE C; CREATE PROPERTY C.p INTEGER;""");
    database.transaction(() -> {
      database.newVertex("A").set("p", 1).set("q", 7).save();
      database.newVertex("B").set("p", 2.5).save();
      database.newVertex("B").set("p", 3.0).save();
      database.newVertex("C").set("p", 4).save();
    });
  }

  @Test
  void aVertexPropertyConflictStaysAcrossALaterType() throws Exception {
    createConflictingVertexTypes();
    assertNoColumnFor(new String[] { "A", "B", "C" }, 4);
  }

  /** With no other declared property the build samples records for schemaless ones: a conflicting name is not one of them. */
  @Test
  void aVertexPropertyConflictIsNotSampledBack() throws Exception {
    createConflictingVertexTypes();
    assertNoColumnFor(new String[] { "A", "B" }, 3);
  }

  /** The exclusion is of the conflicting name alone: a property declared with one type only keeps its column. */
  @Test
  void aVertexPropertyConflictLeavesAnotherDeclaredPropertyItsColumn() throws Exception {
    createConflictingVertexTypes();
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("gv").withVertexTypes("A", "B", "C")
        .withProperties("p", "q").build();
    try {
      assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
      final Map<RID, Object> p = propertyPerVertex(view, new String[] { "A", "B", "C" }, "p");
      final Map<RID, Object> q = propertyPerVertex(view, new String[] { "A", "B", "C" }, "q");
      assertThat(p.values()).as("p as the view holds it, per vertex " + p).containsOnlyNulls();
      assertThat(q.values()).as("q as the view holds it, per vertex " + q).containsOnlyOnce(7).hasSize(4);
    } finally {
      view.drop();
    }
  }

  private void assertNoColumnFor(final String[] types, final int vertices) throws Exception {
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("gv").withVertexTypes(types)
        .withProperties("p").build();
    try {
      assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
      final Map<RID, Object> fromView = propertyPerVertex(view, types, "p");
      // No column holds p: the view answers none of them, and a reader goes to the records
      assertThat(fromView).hasSize(vertices);
      assertThat(fromView.values()).as("p as the view holds it, per vertex " + fromView).containsOnlyNulls();
    } finally {
      view.drop();
    }
  }

  /** What the view answers for {@code property} of every vertex of the types: null when it holds no value for the vertex. */
  private Map<RID, Object> propertyPerVertex(final GraphAnalyticalView view, final String[] types, final String property) {
    final Map<RID, Object> fromView = new HashMap<>();
    for (final String type : types)
      try (final ResultSet rs = database.query("sql", "SELECT FROM " + type)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final RID rid = row.getIdentity().get();
          fromView.put(rid, view.getProperty(view.getNodeId(rid), property));
        }
      }
    return fromView;
  }

  /*
   * Regression for #13188: a Graph Analytical View whose EDGE PROPERTIES (w) is declared on only some of its edge types types the
   * column of w from the types that declare it, and the build wrote the value of every other covered type into that column through
   * Number.intValue() and the like: w = 2.5 on an edge of a type that does not declare w was served as 2.0 from the INTEGER column
   * of another one, while the edge record and the call without a view read 2.5. A slice whose values the column cannot hand back as
   * they are now has no column for the property, so the view says it cannot serve that slice and the caller reads the edge records,
   * as it does for any property without a column.
   */

  /** The value of an edge of the type that does not declare {@code w}, and the type R declares it with: the column's type. */
  static Stream<Arguments> valuesTheColumnCannotHandBack() {
    return Stream.of(
        Arguments.of("INTEGER", 3, 2.5),
        Arguments.of("INTEGER", 3, 5_000_000_000L),
        Arguments.of("INTEGER", 3, Integer.MAX_VALUE + 1.0),
        Arguments.of("INTEGER", 3, Double.NaN),
        Arguments.of("INTEGER", 3, Double.POSITIVE_INFINITY),
        Arguments.of("INTEGER", 3, new BigDecimal("2.5")),
        Arguments.of("INTEGER", 3, 2.5f),
        Arguments.of("LONG", 3L, 2.5),
        Arguments.of("LONG", 3L, Double.NaN),
        Arguments.of("LONG", 3L, Double.NEGATIVE_INFINITY),
        // the STRING column has no numeric reading at all: a number in it is served as the default weight
        Arguments.of("STRING", "heavy", 2.5),
        Arguments.of("STRING", "heavy", 7));
  }

  /** Values a column of the declared type reads back as the same weight the edge record gives. */
  static Stream<Arguments> valuesTheColumnHandsBack() {
    return Stream.of(
        Arguments.of("INTEGER", 3, 7, 7.0),
        Arguments.of("INTEGER", 3, 7L, 7.0),
        Arguments.of("INTEGER", 3, 3.0, 3.0),
        Arguments.of("INTEGER", 3, (short) 4, 4.0),
        Arguments.of("INTEGER", 3, -2.0, -2.0),
        Arguments.of("LONG", 3L, 4, 4.0),
        Arguments.of("LONG", 3L, 5_000_000_000L, 5_000_000_000.0),
        Arguments.of("LONG", 3L, 6.0, 6.0),
        Arguments.of("DOUBLE", 3.0, 2.5, 2.5),
        Arguments.of("DOUBLE", 3.0, 5_000_000_000L, 5_000_000_000.0),
        Arguments.of("DOUBLE", 3.0, 8, 8.0),
        Arguments.of("DOUBLE", 3.0, new BigDecimal("2.5"), 2.5),
        // a value that is not a number weighs the default whatever column the slice is served from
        Arguments.of("INTEGER", 3, "n/a", DEFAULT_WEIGHT),
        Arguments.of("DOUBLE", 3.0, "n/a", DEFAULT_WEIGHT));
  }

  // Regression: #13188
  @ParameterizedTest(name = "R.w {0}, S edge holds {2}")
  @MethodSource("valuesTheColumnCannotHandBack")
  void aSliceWithAValueTheColumnCannotHandBackIsNotServedFromIt(final String declared, final Object rValue, final Object sValue) {
    build(declared, rValue, sValue);
    final GraphAnalyticalView view = view();

    assertThat(view.hasEdgeProperty("R", "w")).as("the type that declares w keeps its column").isTrue();
    assertExactly(view.edgeWeightsForSlice(view.getNodeId(a), Vertex.DIRECTION.OUT, "R", "w", DEFAULT_WEIGHT, null), view.getNodeId(b),
        "STRING".equals(declared) ? DEFAULT_WEIGHT : ((Number) rValue).doubleValue());

    assertThat(view.hasEdgeProperty("S", "w")).as("no column of a type that cannot hold the value of the S edge").isFalse();
    assertThat(view.edgeWeightsForSlice(view.getNodeId(b), Vertex.DIRECTION.OUT, "S", "w", DEFAULT_WEIGHT, null))
        .as("the weights of S would be the truncated value, the caller reads the edge records").isNull();
    assertThat(view.edgeWeightsForSlice(view.getNodeId(a), Vertex.DIRECTION.IN, "S", "w", DEFAULT_WEIGHT, null)).isNull();
    assertThat(view.edgeWeightsOf(view.getNodeId(b), Vertex.DIRECTION.OUT, "w", DEFAULT_WEIGHT, "S")).isNull();
    assertThat(view.edgeWeightsOf(view.getNodeId(b), Vertex.DIRECTION.OUT, "w", DEFAULT_WEIGHT, "R", "S")).isNull();
    assertThat(view.servesEdgeProperty("w", "R", "S")).as("the weighted callers fall back to the records").isFalse();
    assertThat(view.servesEdgeProperty("w", "R")).isTrue();
  }

  // Regression: #13188
  @ParameterizedTest(name = "R.w {0}, S edge holds {2}: served as {3}")
  @MethodSource("valuesTheColumnHandsBack")
  void aSliceWhoseValuesTheColumnHandsBackIsStillServedFromIt(final String declared, final Object rValue, final Object sValue,
      final double expected) {
    build(declared, rValue, sValue);
    final GraphAnalyticalView view = view();

    assertThat(view.hasEdgeProperty("S", "w")).isTrue();
    assertExactly(view.edgeWeightsForSlice(view.getNodeId(b), Vertex.DIRECTION.OUT, "S", "w", DEFAULT_WEIGHT, null), view.getNodeId(a),
        expected);
    assertExactly(view.edgeWeightsForSlice(view.getNodeId(a), Vertex.DIRECTION.IN, "S", "w", DEFAULT_WEIGHT, null), view.getNodeId(b),
        expected);
    assertThat(view.servesEdgeProperty("w", "R", "S")).isTrue();

    // the same number the record gives the weighted callers that read it without a view
    database.transaction(() -> {
      final Object value = b.asVertex().getEdges(Vertex.DIRECTION.OUT, "S").iterator().next().get("w");
      assertThat(value instanceof Number number ? number.doubleValue() : DEFAULT_WEIGHT).isEqualTo(expected);
    });
  }

  // Regression: #13188
  /** One value that does not fit among exact ones is enough: the column is per slice and says nothing about which edge it failed. */
  @Test
  void oneInexactValueAmongManyExactOnesRefusesTheSlice() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE PROPERTY R.w INTEGER");
    database.transaction(() -> {
      final MutableVertex x = database.newVertex("N").set("k", 0).save();
      final MutableVertex y = database.newVertex("N").set("k", 1).save();
      x.newEdge("R", y, "w", 3);
      // more edges than the first block the build collects them in, the inexact one last
      for (int i = 0; i < 600; i++)
        y.newEdge("S", x, "w", i < 599 ? (Object) i : (Object) 2.5);
      a = x.getIdentity();
      b = y.getIdentity();
    });
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (N) EDGE TYPES (R, S) EDGE PROPERTIES (w) UPDATE MODE SYNCHRONOUS");
    final GraphAnalyticalView view = view();

    assertThat(view.hasEdgeProperty("R", "w")).isTrue();
    assertThat(view.hasEdgeProperty("S", "w")).isFalse();
    assertThat(view.edgeWeightsForSlice(view.getNodeId(b), Vertex.DIRECTION.OUT, "S", "w", DEFAULT_WEIGHT, null)).isNull();
  }

  // Regression: #13188
  /** A type with no inexact value keeps its column beside one that has: the refusal is per slice, not per view. */
  @Test
  void aSecondUndeclaringTypeWithExactValuesKeepsItsColumn() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE PROPERTY R.w INTEGER");
    database.transaction(() -> {
      final MutableVertex x = database.newVertex("N").set("k", 0).save();
      final MutableVertex y = database.newVertex("N").set("k", 1).save();
      x.newEdge("R", y, "w", 3);
      y.newEdge("S", x, "w", 2.5);
      y.newEdge("T", x, "w", 4.0);
      a = x.getIdentity();
      b = y.getIdentity();
    });
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (N) EDGE TYPES (R, S, T) EDGE PROPERTIES (w) UPDATE MODE SYNCHRONOUS");
    final GraphAnalyticalView view = view();

    assertThat(view.hasEdgeProperty("S", "w")).isFalse();
    assertThat(view.hasEdgeProperty("T", "w")).isTrue();
    assertExactly(view.edgeWeightsForSlice(view.getNodeId(b), Vertex.DIRECTION.OUT, "T", "w", DEFAULT_WEIGHT, null), view.getNodeId(a),
        4.0);
  }

  // Regression: #13188
  /** A weight an edge added after the build carries is served exactly, and the slice that was refused stays refused. */
  @Test
  void anEdgeAddedAfterTheBuildDoesNotBringTheColumnBack() {
    build("INTEGER", 3, 2.5);
    final GraphAnalyticalView view = view();

    database.transaction(() -> {
      final MutableVertex x = a.asVertex().modify();
      x.newEdge("R", b.asVertex(), "w", 9);
    });
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertThat(view.hasEdgeProperty("S", "w")).isFalse();
    assertThat(view.edgeWeightsForSlice(view.getNodeId(b), Vertex.DIRECTION.OUT, "S", "w", DEFAULT_WEIGHT, null)).isNull();
  }

  // Regression: #13188
  /** The refusal is part of the snapshot: a view restored from its persisted CSR answers the same. */
  @Test
  void aRestoredViewAnswersTheSame() throws Exception {
    build("INTEGER", 3, 2.5);
    assertThat(view().hasEdgeProperty("S", "w")).isFalse();

    reopenDatabase();

    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "gv");
    assertThat(restored).isNotNull();
    assertThat(restored.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.hasEdgeProperty("R", "w")).isTrue();
    assertThat(restored.hasEdgeProperty("S", "w")).isFalse();
    assertThat(restored.edgeWeightsForSlice(restored.getNodeId(b), Vertex.DIRECTION.OUT, "S", "w", DEFAULT_WEIGHT, null)).isNull();
  }

  private void build(final String declared, final Object rValue, final Object sValue) {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE PROPERTY R.w " + declared);
    database.transaction(() -> {
      final MutableVertex x = database.newVertex("N").set("k", 0).save();
      final MutableVertex y = database.newVertex("N").set("k", 1).save();
      x.newEdge("R", y, "w", rValue);
      y.newEdge("S", x, "w", sValue);
      a = x.getIdentity();
      b = y.getIdentity();
    });
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (N) EDGE TYPES (R, S) EDGE PROPERTIES (w) UPDATE MODE SYNCHRONOUS");
  }

  private GraphAnalyticalView view() {
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gv");
    assertThat(view).isNotNull();
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    return view;
  }

  private static void assertExactly(final NodeEdgeWeights served, final int neighbor, final double weight) {
    assertThat(served).isNotNull();
    assertThat(served.neighbors()).containsExactly(neighbor);
    assertThat(served.weights()).containsExactly(weight);
  }
}
