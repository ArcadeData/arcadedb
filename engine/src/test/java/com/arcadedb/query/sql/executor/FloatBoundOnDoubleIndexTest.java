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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A FLOAT is equal to every DOUBLE that narrows to it, each of them a key of its own in an index on a DOUBLE property: the index
 * answers as the comparison of the records does (issue #15884). The type {@code N} has no index and gives the expected rows, the
 * others hold the same rows under indexes of every kind.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class FloatBoundOnDoubleIndexTest extends TestHelper {
  private static final double WIDENED = 0.1f;

  // the ids are the positions from 1. 1 to 4 narrow to 0.1f, 5 and 6 are the floats on each side of it, 8 to 11 narrow to 0f, 12 and 13 to
  // Float.MAX_VALUE and 14 to its opposite
  private static final double[] DOUBLES = { 0.1d, WIDENED, Math.nextUp(WIDENED), Math.nextDown(WIDENED), Math.nextUp(0.1f),
      Math.nextDown(0.1f), 0.5d, 0d, 1e-50d, -1e-50d, Double.MIN_VALUE, Float.MAX_VALUE, Float.MAX_VALUE + 0x1p102, -Float.MAX_VALUE - 0x1p102,
      1e300d, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1d, -0.1d, -WIDENED };

  private static final String[] ORDERED_TYPES = { "I", "IMJ", "IJM" };
  private static final String[] HASH_TYPES    = { "H", "HU", "HMJ", "HJM" };
  private static final Float[]  FLOATS        = { 0.1f, -0.1f, 0.5f, 0.7f, 0f, -0f, 1f, Float.MIN_VALUE, Float.MAX_VALUE, -Float.MAX_VALUE,
      Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.NaN };

  @BeforeEach
  void setup() {
    createType("N");
    for (final String type : ORDERED_TYPES)
      createType(type);
    for (final String type : HASH_TYPES)
      createType(type);
    database.command("sql", "CREATE INDEX ON I (m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON IMJ (m, j) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON IJM (j, m) UNIQUE");
    database.command("sql", "CREATE INDEX ON H (m) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HU (m) UNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HMJ (m, j) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HJM (j, m) UNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : allTypes())
        for (int i = 0; i < DOUBLES.length; i++)
          database.newVertex(type).set("id", i + 1, "m", DOUBLES[i], "j", i % 2).save();
    });
  }

  // Regression: #15884
  @Test
  void aFloatParameterFindsEveryDoubleThatNarrowsToIt() {
    for (final String type : allTypes()) {
      assertThat(ids(type, "m = ?", 0.1f)).as(type + " =").containsExactly(1, 2, 3, 4);
      assertThat(ids(type, "m IN ?", List.of(0.1f, 0.5f))).as(type + " IN").containsExactly(1, 2, 3, 4, 7);
      assertThat(cypherIds("MATCH (n:" + type + ") WHERE n.m = $p RETURN n.id AS id ORDER BY id", "p", 0.1f)).as(type + " openCypher =")
          .containsExactly(1, 2, 3, 4);
    }
    assertThat(ids("I", "m > ?", 0.1f)).containsExactly(5, 7, 12, 13, 15, 16, 18);
    assertThat(ids("I", "m <= ?", 0.1f)).containsExactly(1, 2, 3, 4, 6, 8, 9, 10, 11, 14, 17, 19, 20);
  }

  // Regression: #15884
  @Test
  void aSqlConditionAnswersAsTheScanDoes() {
    SoftAssertions.assertSoftly(softly -> {
      for (final Float value : FLOATS)
        for (final String where : new String[] { "m = ?", "? = m", "m < ?", "m <= ?", "m > ?", "m >= ?", "m <> ?", "m IN [?]", "NOT (m <> ?)",
            "m = ? AND j = 1", "m = ? AND j > 0", "m >= ? AND j = 1", "j = 1 AND m < ?", "m = ? AND id > 1", "m = ? OR id = 7",
            "m > ? AND m < 0.4", "m BETWEEN ? AND 0.5" })
          assertSqlAnswersAsTheScan(softly, where, value);
      assertSqlAnswersAsTheScan(softly, "m BETWEEN ? AND ?", 0.1f, 0.1f);
      assertSqlAnswersAsTheScan(softly, "m BETWEEN ? AND ?", 0.1f, 0.5f);
      assertSqlAnswersAsTheScan(softly, "m >= ? AND m <= ?", 0.1f, 0.1f);
      assertSqlAnswersAsTheScan(softly, "m > ? AND m <= ?", 0.1f, 1f);
      // the seeks of two floats next to each other overlap, and so do the ones of a float and of a double equal to it
      assertSqlAnswersAsTheScan(softly, "m IN ?", List.of(0.1f, Math.nextUp(0.1f), 0.1d));
      assertSqlAnswersAsTheScan(softly, "m IN ? AND j IN ?", List.of(0.1f, 0.5f), List.of(0, 1));
      assertSqlAnswersAsTheScan(softly, "m = ? OR m = ?", 0.1f, 0.5d);
      // a double is one key
      assertSqlAnswersAsTheScan(softly, "m = ?", 0.1d);
      assertSqlAnswersAsTheScan(softly, "m = ?", WIDENED);
    });
  }

  // Regression: #15884
  @Test
  void anOpenCypherConditionAnswersAsTheScanDoes() {
    SoftAssertions.assertSoftly(softly -> {
      for (final Float value : FLOATS) {
        final Object[] parameters = { "p", value, "l", List.of(value, 0.5f), "d", 0.5d };
        // the optimizer, then the steps, which an OPTIONAL MATCH and a CALL subquery in front keep
        for (final String prefix : new String[] { "", "OPTIONAL ", LegacySteps.FIRST_CLAUSE })
          for (final String pattern : new String[] { "(n:%s {m: $p})", "(n:%s {m: $p, j: 1})", "(n:%s) WHERE n.m = $p", "(n:%s) WHERE $p = n.m",
              "(n:%s) WHERE n.m = $p AND n.j = 1", "(n:%s) WHERE n.m IN [$p]", "(n:%s) WHERE n.m IN $l", "(n:%s) WHERE n.m IN $l AND n.j = 0",
              "(n:%s) WHERE n.m = $p OR n.m = $d", "(n:%s) WHERE n.m > $p", "(n:%s) WHERE n.m >= $p", "(n:%s) WHERE n.m < $p",
              "(n:%s) WHERE n.m <= $p", "(n:%s) WHERE n.m >= $p AND n.m <= $p" })
            assertCypherAnswersAsTheScan(softly, prefix + "MATCH " + pattern + " RETURN coalesce(n.id, -1) AS id ORDER BY id", value, parameters);
        for (final String prefix : new String[] { "", LegacySteps.FIRST_CLAUSE })
          for (final String query : new String[] { "UNWIND [$p] AS x MATCH (n:%s) WHERE n.m = x RETURN n.id AS id ORDER BY id",
              "UNWIND [$p] AS x MATCH (n:%s {m: x}) RETURN n.id AS id ORDER BY id",
              "UNWIND [$p] AS x MATCH (n:%s) WHERE n.m = x AND n.j = 1 RETURN n.id AS id ORDER BY id",
              "UNWIND [$l] AS x MATCH (n:%s) WHERE n.m IN x RETURN n.id AS id ORDER BY id" })
            assertCypherAnswersAsTheScan(softly, prefix + query, value, parameters);
      }
    });
  }

  // Regression: #15884
  @Test
  void aStoredFloatFindsEveryDoubleThatNarrowsToIt() {
    database.command("sql", "CREATE VERTEX TYPE F");
    database.command("sql", "CREATE PROPERTY F.f FLOAT");
    database.transaction(() -> {
      for (final float value : new float[] { 0.1f, 0.5f, 0.7f })
        database.newVertex("F").set("f", value).save();
      // no declaration tells the planner this one is a float
      database.newVertex("F").set("g", 0.1f).save();
    });
    for (final String type : allTypes()) {
      for (final String prefix : new String[] { "", LegacySteps.FIRST_CLAUSE }) {
        assertThat(cypherIds(prefix + "MATCH (a:F), (n:" + type + ") WHERE n.m = a.f RETURN n.id AS id ORDER BY id")).as(prefix + type)
            .containsExactly(1, 2, 3, 4, 7);
        assertThat(cypherIds(prefix + "MATCH (a:F) MATCH (n:" + type + ") WHERE a.g = n.m RETURN n.id AS id ORDER BY id"))
            .as(prefix + type + ", undeclared").containsExactly(1, 2, 3, 4);
      }
      assertThat(ids(type, "m IN (SELECT f FROM F WHERE f IS NOT NULL)")).as(type + ", SQL subquery").containsExactly(1, 2, 3, 4, 7);
    }
    // a hash index cannot be read around the floats of the column: the label is not read once per row
    assertThat(cypherProfile("MATCH (a:F), (n:H) WHERE n.m = a.f RETURN n.id AS id")).doesNotContain("IndexNestedLoopJoin");
    assertThat(cypherProfile("MATCH (a:F), (n:H|HU) WHERE n.m = a.f RETURN n.id AS id")).doesNotContain("IndexNestedLoopJoin");
  }

  // Regression: #15884
  @Test
  void aNodeOfSeveralLabelsOrNoneFindsEveryDoubleThatNarrowsToIt() {
    for (final String labels : new String[] { ":I|IMJ", ":H|HU" })
      for (final String prefix : new String[] { "", "OPTIONAL ", LegacySteps.FIRST_CLAUSE })
        for (final String where : new String[] { "n.m = $p", "n.m IN [$p]" })
          assertThat(cypherIds(prefix + "MATCH (n" + labels + ") WHERE " + where + " RETURN n.id AS id ORDER BY id", "p", 0.1f))
              .as(prefix + labels + " " + where).containsExactly(1, 1, 2, 2, 3, 3, 4, 4);
    for (final String query : new String[] { "MATCH (n) WHERE n.m = $p RETURN count(n) AS id", "UNWIND [$p] AS x MATCH (n) WHERE n.m = x RETURN count(n) AS id",
        "UNWIND [$p] AS x MATCH (n:N|I|IMJ|IJM|H|HU|HMJ|HJM) WHERE n.m = x RETURN count(n) AS id" })
      assertThat(cypherIds(query, "p", 0.1f)).as(query).containsExactly(4 * allTypes().size());
  }

  // Regression: #15884
  @Test
  void aMergeByAFloatMatchesTheDoublesThatNarrowToIt() {
    database.transaction(() -> {
      for (final String type : allTypes()) {
        // the key the float converts to is gone: only the doubles next to it are left to match
        database.command("sql", "DELETE FROM " + type + " WHERE id = 1");
        final List<Integer> ids = new ArrayList<>();
        try (final ResultSet rs = database.command("opencypher", "MERGE (n:" + type + " {m: $p}) RETURN coalesce(n.id, -1) AS id ORDER BY id",
            Map.of("p", 0.1f))) {
          while (rs.hasNext())
            ids.add(rs.next().<Number>getProperty("id").intValue());
        }
        assertThat(ids).as(type).containsExactly(2, 3, 4);
        assertThat(database.countType(type, true)).as(type + " created nothing").isEqualTo(DOUBLES.length - 1);
      }
    });
  }

  // Regression: #15884
  @Test
  void anEdgePropertyFindsEveryDoubleThatNarrowsToIt() {
    database.command("sql", "CREATE VERTEX TYPE V");
    for (final String type : new String[] { "EN", "EI", "EMJ", "EH" }) {
      database.command("sql", "CREATE EDGE TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".m DOUBLE");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON EI (m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON EMJ (m, j) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON EH (m) NOTUNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : new String[] { "EN", "EI", "EMJ", "EH" })
        for (int i = 0; i < DOUBLES.length; i++)
          database.newVertex("V").save().asVertex().newEdge(type, database.newVertex("V").save(), "id", i + 1, "m", DOUBLES[i], "j", i % 2);
    });
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "EN", "EI", "EMJ", "EH" })
        for (final String query : new String[] { "MATCH ()-[r:%s {m: $p}]->() RETURN r.id AS id ORDER BY id",
            "MATCH ()-[r:%s]->() WHERE r.m = $p RETURN r.id AS id ORDER BY id", "MATCH ()-[r:%s]->() WHERE r.m IN [$p] RETURN r.id AS id ORDER BY id" })
          softly.assertThat(cypherIds(query.formatted(type), "p", 0.1f)).as(query.formatted(type)).containsExactly(1, 2, 3, 4);
    });
  }

  // Regression: #15884
  @Test
  void aSqlMatchAndASqlWriteReachEveryDoubleThatNarrowsToAFloat() {
    for (final String type : allTypes()) {
      database.transaction(() -> database.command("sql", "DELETE FROM " + type + " WHERE id = 1"));
      final List<Integer> matched = new ArrayList<>();
      // the estimate of the entries of the key the float converts to, 0, is no bound of the rows
      try (final ResultSet rs = database.query("sql", "MATCH {type: " + type + ", as: a, where: (m = :p)} RETURN a.id AS id", Map.of("p", 0.1f))) {
        while (rs.hasNext())
          matched.add(rs.next().getProperty("id"));
      }
      assertThat(matched).as(type).containsExactlyInAnyOrder(2, 3, 4);
      database.transaction(() -> {
        assertThat(affected("UPDATE " + type + " SET hit = true WHERE m = ?", 0.1f)).as(type).isEqualTo(3);
        assertThat(affected("DELETE FROM " + type + " WHERE m IN ?", List.of(0.1f))).as(type).isEqualTo(3);
      });
    }
  }

  // Regression: #15884
  @Test
  void theRowsOfAFloatPrefixAreInTheOrderAsked() {
    for (final String type : new String[] { "N", "IMJ" }) {
      for (final String direction : new String[] { "ASC", "DESC" }) {
        final List<Integer> order = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", "SELECT j FROM " + type + " WHERE m = ? ORDER BY j " + direction, 0.1f)) {
          while (rs.hasNext())
            order.add(rs.next().getProperty("j"));
        }
        assertThat(order).as(type + " " + direction).isEqualTo("ASC".equals(direction) ? List.of(0, 0, 1, 1) : List.of(1, 1, 0, 0));
        assertThat(cypherIds("MATCH (n:" + type + ") WHERE n.m = $p RETURN n.j AS id ORDER BY n.j " + direction, "p", 0.1f))
            .as("openCypher " + type + " " + direction).isEqualTo(order);
      }
      assertThat(cypherIds("MATCH (n:" + type + ") WHERE n.m = $p RETURN n.j AS id ORDER BY n.j LIMIT 2", "p", 0.1f)).containsExactly(0, 0);
    }
  }

  // Regression: #15884
  @Test
  void theSortIsDroppedOnlyWhereTheIndexOrderHolds() {
    final String byNext = "SELECT j FROM IMJ WHERE m = ? ORDER BY j";
    // one statement text: the plan made for one value must not be reused for the other
    for (int i = 0; i < 2; i++) {
      assertThat(sqlProfile(byNext, 0.1d)).contains("FETCH FROM INDEX").doesNotContain("ORDER BY");
      assertThat(sqlProfile(byNext, 0.1f)).contains("FETCH FROM INDEX").contains("ORDER BY");
    }
    // a sort on the key itself does not depend on the value: the plan is kept
    final String byKey = "SELECT id FROM I WHERE m = ? ORDER BY m";
    try (final ResultSet rs = database.query("sql", byKey, 0.1f)) {
      assertThat(rs.stream().count()).isEqualTo(4);
    }
    assertThat(((DatabaseInternal) database).getExecutionPlanCache().contains(byKey)).isTrue();
    // the keys a FLOAT equals are read in their own order, so a sort on them is the index's
    for (final String direction : new String[] { "ASC", "DESC" })
      for (final String query : new String[] { "SELECT m FROM %s WHERE m = ? ORDER BY m " + direction,
          "SELECT m FROM %s WHERE m = ? AND j > -1 ORDER BY m " + direction, "SELECT m FROM %s WHERE m = ? AND j IN [1, 0] ORDER BY m " + direction }) {
        assertThat(doubles(query.formatted("IMJ"), 0.1f)).as(query).hasSize(4).isEqualTo(doubles(query.formatted("N"), 0.1f));
        if (!query.contains(" IN "))
          assertThat(sqlProfile(query.formatted("IMJ"), 0.1f)).contains("FETCH FROM INDEX").doesNotContain("ORDER BY");
      }
  }

  // Regression: #15884
  @Test
  void aHashIndexIsStillReadForADoubleByACachedPlan() {
    final String query = "SELECT id FROM HU WHERE m = ?";
    for (int i = 0; i < 2; i++) {
      assertThat(sqlProfile(query, 0.1d)).contains("FETCH FROM INDEX").contains("served by the index").doesNotContain("FETCH FROM TYPE");
      assertThat(ids("HU", "m = ?", 0.1d)).containsExactly(1);
      assertThat(sqlProfile(query, 0.1f)).contains("served by full scan");
      assertThat(ids("HU", "m = ?", 0.1f)).containsExactly(1, 2, 3, 4);
    }
    final String cypher = "MATCH (n:HU {m: $p}) RETURN n.id AS id";
    assertThat(cypherProfile(cypher, "p", 0.1d)).contains("NodeIndexSeek(n:HU)").doesNotContain("NodeByLabelScan");
    assertThat(cypherProfile(cypher, "p", 0.1f)).contains("read by NodeByLabelScan");
    assertThat(cypherProfile(cypher, "p", 0.1d)).doesNotContain("NodeByLabelScan");
  }

  // Regression: #15884
  @Test
  void anIndexByItemFindsEveryDoubleItemThatNarrowsToAFloat() {
    for (final String type : new String[] { "LN", "LI", "LH" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DOUBLE");
    }
    database.command("sql", "CREATE INDEX ON LI (l BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON LH (l BY ITEM) NOTUNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : new String[] { "LN", "LI", "LH" })
        for (int i = 0; i < DOUBLES.length; i++)
          database.newVertex(type).set("id", i + 1, "l", List.of(8d, DOUBLES[i])).save();
    });
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "LN", "LI", "LH" }) {
        softly.assertThat(ids(type, "l CONTAINS ?", 0.1f)).as(type).containsExactly(1, 2, 3, 4);
        softly.assertThat(ids(type, "l CONTAINSANY ?", List.of(0.1f, 0.5f))).as(type).containsExactly(1, 2, 3, 4, 7);
        softly.assertThat(ids(type, "l CONTAINSALL ?", List.of(0.1f, 8f))).as(type).containsExactly(1, 2, 3, 4);
      }
    });
  }

  // Regression: #15884
  @Test
  void anIndexThatFoldsTheCaseOfAnotherColumnFindsEveryDoubleThatNarrowsToAFloat() {
    for (final String type : new String[] { "CN", "CS" }) {
      createType(type);
      database.command("sql", "CREATE PROPERTY " + type + ".s STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DOUBLE");
    }
    database.command("sql", "CREATE INDEX ON CS (s COLLATE CI, m, j) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON CS (l BY ITEM, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "CN", "CS" })
        for (int i = 0; i < DOUBLES.length; i++)
          // two items of a record can be equal to one float
          database.newVertex(type).set("id", i + 1, "s", "x", "m", DOUBLES[i], "j", i % 2, "l", List.of(WIDENED, DOUBLES[i], 0.5d)).save();
    });
    SoftAssertions.assertSoftly(softly -> {
      for (final Float value : FLOATS)
        for (final String where : new String[] { "m = ?", "m = ? AND j = 1", "m = ? AND j > 0", "m < ?", "m <= ?", "m > ?", "m >= ?", "m IN [?, 0.5]" }) {
          final List<Integer> expected = ids("CN", "s = 'x' AND " + where, value);
          softly.assertThat(ids("CS", "s = 'x' AND " + where, value)).as(where + " " + value).isEqualTo(expected);
        }
      for (final Float value : FLOATS)
        for (final String where : new String[] { "l CONTAINS ?", "l CONTAINS ? AND j = 1", "l CONTAINS ? AND j > 0", "l CONTAINS ? AND j < 1",
            "l CONTAINSANY [?, 0.1]" })
          softly.assertThat(ids("CS", where, value)).as(where + " " + value).isEqualTo(ids("CN", where, value));
    });
  }

  private void assertSqlAnswersAsTheScan(final SoftAssertions softly, final String where, final Object... parameters) {
    final List<Integer> expected = ids("N", where, parameters);
    for (final String type : allTypes())
      softly.assertThat(ids(type, where, parameters)).as("%s: %s %s", type, where, Arrays.toString(parameters)).isEqualTo(expected);
  }

  private void assertCypherAnswersAsTheScan(final SoftAssertions softly, final String query, final Object value, final Object... parameters) {
    final List<Integer> expected = cypherIds(query.formatted("N"), parameters);
    for (final String type : allTypes())
      softly.assertThat(cypherIds(query.formatted(type), parameters)).as("%s, $p = %s", query.formatted(type), value).isEqualTo(expected);
  }

  private static List<String> allTypes() {
    final List<String> types = new ArrayList<>(List.of("N"));
    types.addAll(List.of(ORDERED_TYPES));
    types.addAll(List.of(HASH_TYPES));
    return types;
  }

  private void createType(final String type) {
    database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
    database.command("sql", "CREATE PROPERTY " + type + ".m DOUBLE");
    database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
  }

  private List<Double> doubles(final String query, final Object... parameters) {
    final List<Double> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query, parameters)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("m"));
    }
    return values;
  }

  private int affected(final String command, final Object... parameters) {
    try (final ResultSet rs = database.command("sql", command, parameters)) {
      return rs.next().<Number>getProperty("count").intValue();
    }
  }

  private String sqlProfile(final String query, final Object... parameters) {
    return profileOf(database.command("sql", "PROFILE " + query, parameters));
  }

  private String cypherProfile(final String query, final Object... parameters) {
    return profileOf(database.query("opencypher", "PROFILE " + query, asMap(parameters)));
  }

  private static String profileOf(final ResultSet resultSet) {
    try (resultSet) {
      while (resultSet.hasNext())
        resultSet.next();
      return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<Integer> ids(final String type, final String where, final Object... parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT id FROM " + type + " WHERE " + where + " ORDER BY id", parameters)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  private List<Integer> cypherIds(final String query, final Object... parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, asMap(parameters))) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private static Map<String, Object> asMap(final Object... parameters) {
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i + 1 < parameters.length; i += 2)
      map.put((String) parameters[i], parameters[i + 1]);
    return map;
  }
}
