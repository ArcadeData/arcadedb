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
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A DECIMAL that {@code =} calls equal to a DOUBLE (or FLOAT) bound is neither below nor above that bound, and a DECIMAL index
 * finds it: the ordering operators, BETWEEN and the index answer as {@code =} does. The type {@code I} holds a B-tree index on
 * {@code m} and the type {@code N} holds the same rows with no index.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DecimalDoubleBoundTest extends TestHelper {
  // 0.30000000000000001 and 0.29999999999999999 have 17 digits: they narrow to the double 0.3, as 0.3 does, one from above and one from
  // below. 0.2999999999999999 narrows to another double. 0.10000000001 narrows to the float 0.1f, as 0.1 does. The last two are the
  // exact values of the doubles on each side of 0.3: the ends of the range an index reads for the bound 0.3, which are not equal to it
  private static final BigDecimal[] DECIMALS = { new BigDecimal("0.30000000000000001"), new BigDecimal("0.3"),
      new BigDecimal("0.2999999999999999"), new BigDecimal("0.5"), new BigDecimal("0.1"), new BigDecimal("0.10000000001"),
      new BigDecimal("0.29999999999999999"), new BigDecimal(Math.nextDown(0.3d)), new BigDecimal(Math.nextUp(0.3d)) };

  @BeforeEach
  void setup() {
    database.transaction(() -> {
      for (final String type : new String[] { "I", "N" }) {
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
        database.command("sql", "CREATE PROPERTY " + type + ".d DOUBLE");
      }
      database.command("sql", "CREATE INDEX ON I (m) NOTUNIQUE");
      for (final String type : new String[] { "I", "N" })
        for (int i = 0; i < DECIMALS.length; i++) {
          // the first row also holds the double 0.3, for the column against column comparisons
          if (i == 0)
            database.newVertex(type).set("id", 1, "m", DECIMALS[i], "d", 0.3d).save();
          else
            database.newVertex(type).set("id", i + 1, "m", DECIMALS[i]).save();
        }
    });
  }

  // Regression: #14700
  @Test
  void theIndexIsUsed() {
    try (final ResultSet rs = database.query("sql", "SELECT id FROM I WHERE m = ?", 0.3d)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
    try (final ResultSet rs = database.query("sql", "SELECT id FROM I WHERE m > ?", 0.3d)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
  }

  // Regression: #14700
  @Test
  void aDoubleLiteralBoundIsReadAsTheScanReadsEquality() {
    for (final String type : new String[] { "N", "I" }) {
      assertThat(ids(type, "m = 0.3")).as(type + " =").containsExactly(1, 2, 7);
      assertThat(ids(type, "m > 0.3")).as(type + " >").containsExactly(4, 9);
      assertThat(ids(type, "m >= 0.3")).as(type + " >=").containsExactly(1, 2, 4, 7, 9);
      assertThat(ids(type, "m < 0.3")).as(type + " <").containsExactly(3, 5, 6, 8);
      assertThat(ids(type, "m <= 0.3")).as(type + " <=").containsExactly(1, 2, 3, 5, 6, 7, 8);
      assertThat(ids(type, "m <> 0.3")).as(type + " <>").containsExactly(3, 4, 5, 6, 8, 9);
      assertThat(ids(type, "m >= 0.3 AND m <= 0.3")).as(type + " >= AND <=").containsExactly(1, 2, 7);
      assertThat(ids(type, "m BETWEEN 0.3 AND 0.3")).as(type + " BETWEEN").containsExactly(1, 2, 7);
      assertThat(ids(type, "m IN [0.3]")).as(type + " IN").containsExactly(1, 2, 7);
      assertThat(ids(type, "m IN [0.3, 0.5]")).as(type + " IN two").containsExactly(1, 2, 4, 7);
      assertThat(ids(type, "0.3 < m")).as(type + " mirrored <").containsExactly(4, 9);
      assertThat(ids(type, "0.3 >= m")).as(type + " mirrored >=").containsExactly(1, 2, 3, 5, 6, 7, 8);
    }
  }

  // Regression: #14700
  @Test
  void aDoubleParameterBoundIsReadAsTheScanReadsEquality() {
    for (final String type : new String[] { "N", "I" }) {
      assertThat(ids(type, "m = ?", 0.3d)).as(type + " =").containsExactly(1, 2, 7);
      assertThat(ids(type, "m > ?", 0.3d)).as(type + " >").containsExactly(4, 9);
      assertThat(ids(type, "m >= ?", 0.3d)).as(type + " >=").containsExactly(1, 2, 4, 7, 9);
      assertThat(ids(type, "m < ?", 0.3d)).as(type + " <").containsExactly(3, 5, 6, 8);
      assertThat(ids(type, "m <= ?", 0.3d)).as(type + " <=").containsExactly(1, 2, 3, 5, 6, 7, 8);
      assertThat(ids(type, "m <> ?", 0.3d)).as(type + " <>").containsExactly(3, 4, 5, 6, 8, 9);
      assertThat(ids(type, "m >= ? AND m < ?", 0.3d, 0.5d)).as(type + " range").containsExactly(1, 2, 7, 9);
      assertThat(ids(type, "m > ? AND m <= ?", 0.3d, 0.5d)).as(type + " range, open below").containsExactly(4, 9);
      assertThat(ids(type, "m BETWEEN ? AND ?", 0.3d, 0.3d)).as(type + " BETWEEN").containsExactly(1, 2, 7);
      assertThat(ids(type, "m BETWEEN ? AND ?", 0.3d, 0.5d)).as(type + " BETWEEN to 0.5").containsExactly(1, 2, 4, 7, 9);
      assertThat(ids(type, "m IN ?", List.of(0.3d, 0.1d))).as(type + " IN").containsExactly(1, 2, 5, 7);
    }
  }

  // Regression: #14700
  @Test
  void aFloatParameterBoundIsReadAsTheScanReadsEquality() {
    for (final String type : new String[] { "N", "I" }) {
      assertThat(ids(type, "m = ?", 0.1f)).as(type + " =").containsExactly(5, 6);
      assertThat(ids(type, "m > ?", 0.1f)).as(type + " >").containsExactly(1, 2, 3, 4, 7, 8, 9);
      assertThat(ids(type, "m >= ?", 0.1f)).as(type + " >=").containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9);
      assertThat(ids(type, "m < ?", 0.1f)).as(type + " <").isEmpty();
      assertThat(ids(type, "m <= ?", 0.1f)).as(type + " <=").containsExactly(5, 6);
    }
  }

  // Regression: #14700
  @Test
  void aDecimalAgainstAnExactBoundStaysExact() {
    for (final String type : new String[] { "N", "I" }) {
      assertThat(ids(type, "m = ?", new BigDecimal("0.3"))).as(type + " =").containsExactly(2);
      assertThat(ids(type, "m > ?", new BigDecimal("0.3"))).as(type + " >").containsExactly(1, 4, 9);
      assertThat(ids(type, "m <= ?", new BigDecimal("0.3"))).as(type + " <=").containsExactly(2, 3, 5, 6, 7, 8);
    }
  }

  // Regression: #14700
  @Test
  void aColumnAgainstAColumn() {
    for (final String type : new String[] { "N", "I" }) {
      assertThat(ids(type, "m = d")).as(type + " =").containsExactly(1);
      assertThat(ids(type, "m > d")).as(type + " >").isEmpty();
      assertThat(ids(type, "m < d")).as(type + " <").isEmpty();
      assertThat(ids(type, "m >= d")).as(type + " >=").containsExactly(1);
      assertThat(ids(type, "m <= d")).as(type + " <=").containsExactly(1);
      assertThat(ids(type, "m BETWEEN d AND d")).as(type + " BETWEEN").containsExactly(1);
    }
  }

  // Regression: #14700
  @Test
  void aDoubleColumnIsNeitherAboveNorBelowTheDecimalItEquals() {
    // the row the DOUBLE column holds: a DECIMAL of 17 digits that narrows to it is equal to it and neither above nor below it
    assertThat(ids("N", "d = ?", new BigDecimal("0.30000000000000001"))).containsExactly(1);
    assertThat(ids("N", "d > ?", new BigDecimal("0.30000000000000001"))).isEmpty();
    assertThat(ids("N", "d < ?", new BigDecimal("0.30000000000000001"))).isEmpty();
    assertThat(ids("N", "d >= ?", new BigDecimal("0.30000000000000001"))).containsExactly(1);
    assertThat(ids("N", "d <= ?", new BigDecimal("0.30000000000000001"))).containsExactly(1);
  }

  // Regression: #14700
  @Test
  void aCachedPlanRunWithAnotherBoundAnswersForThatBound() {
    for (final String type : new String[] { "N", "I" }) {
      final String where = "m <= ?";
      assertThat(ids(type, where, 0.3d)).as(type + " 0.3").containsExactly(1, 2, 3, 5, 6, 7, 8);
      assertThat(ids(type, where, 0.5d)).as(type + " 0.5").containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9);
      assertThat(ids(type, where, 0.1d)).as(type + " 0.1").containsExactly(5);
      assertThat(ids(type, where, 0.3d)).as(type + " 0.3 again").containsExactly(1, 2, 3, 5, 6, 7, 8);
    }
  }

  // Regression: #14700
  @Test
  void twoBoundsOfAnInListNextToEachOtherAnswerEachRowOnce() {
    // the seeks around 0.3 and the double next to it overlap: the rows in both are not answered twice
    final List<Double> bounds = List.of(0.3d, Math.nextUp(0.3d));
    for (final String type : new String[] { "N", "I" })
      assertThat(ids(type, "m IN ?", bounds)).as(type).containsExactly(1, 2, 7, 9);
  }

  // Regression: #14700
  @Test
  void aWidenedSeekAndAnExactSeekOfOneValueAnswerEachRowOnce() {
    // 0.3 as a double is read around, as the decimal 0.3 is read exactly: the rows of the exact key are in both
    final List<Object> bounds = List.of(0.3d, new BigDecimal("0.3"));
    for (final String type : new String[] { "N", "I" })
      assertThat(ids(type, "m IN ?", bounds)).as(type).containsExactly(1, 2, 7);
  }

  // Regression: #14700
  @Test
  void aWidenedSeekOfMoreThanOneBatchOfEntriesIsReadWhole() {
    // more equal decimals than an eager read holds before the rest of a range is streamed (ConsistentKeyLookup.MAX_ENTRIES)
    final int rows = 600;
    database.transaction(() -> {
      for (int i = 0; i < rows; i++)
        database.newVertex("I").set("id", 1000 + i, "m", new BigDecimal("0.3")).save();
    });
    final List<Integer> expected = new ArrayList<>(List.of(1, 2, 7));
    for (int i = 0; i < rows; i++)
      expected.add(1000 + i);
    assertThat(cypherIds("MATCH (n:I {m: $p}) RETURN n.id AS id ORDER BY id", "p", 0.3d)).containsExactlyElementsOf(expected);
    assertThat(cypherIds("UNWIND [0.3] AS x MATCH (n:I) WHERE n.m = x RETURN n.id AS id ORDER BY id")).containsExactlyElementsOf(expected);
  }

  // Regression: #14700
  @Test
  void aWidenedPrefixSeekOfMoreThanOneBatchOfEntriesIsStreamedAndAnswersEachRowOnce() {
    // a prefix is less selective than a whole key: past ConsistentKeyLookup.MAX_ENTRIES its rest is streamed as the caller pulls,
    // so a LIMIT stops the read early, and the keys around a double are read the same way (a read whole would buffer the range)
    database.command("sql", "CREATE VERTEX TYPE CP");
    database.command("sql", "CREATE PROPERTY CP.id INTEGER");
    database.command("sql", "CREATE PROPERTY CP.m DECIMAL");
    database.command("sql", "CREATE PROPERTY CP.j INTEGER");
    database.command("sql", "CREATE INDEX ON CP (m, j) NOTUNIQUE");
    final int rows = 600;
    database.transaction(() -> {
      for (int i = 0; i < rows; i++)
        database.newVertex("CP").set("id", i, "m", i % 2 == 0 ? new BigDecimal("0.3") : new BigDecimal("0.30000000000000001"), "j", i).save();
      database.newVertex("CP").set("id", rows, "m", new BigDecimal("0.5"), "j", 0).save();
    });
    final List<Integer> expected = new ArrayList<>();
    for (int i = 0; i < rows; i++)
      expected.add(i);

    // the widened prefix seek is the one of the steps, which a CALL subquery in front keeps; the optimizer joins a DECIMAL key
    // without the index (#15778) and must answer the same rows
    for (final String prefix : new String[] { "CALL { RETURN 1 AS one } ", "" }) {
      final String all = prefix + "UNWIND [0.3] AS x MATCH (n:CP) WHERE n.m = x RETURN n.id AS id ORDER BY id";
      if (!prefix.isEmpty())
        assertThat(cypherProfile(all)).as("the prefix of the composite index is sought").contains("prefix: m");
      assertThat(cypherIds(all)).containsExactlyElementsOf(expected);
      assertThat(cypherIds(prefix + "UNWIND [0.3] AS x MATCH (n:CP) WHERE n.m = x RETURN n.id AS id LIMIT 1")).hasSize(1);
      assertThat(cypherIds(prefix + "UNWIND [0.3] AS x MATCH (n:CP) WHERE n.m = x AND n.j >= 590 RETURN n.id AS id ORDER BY id"))
          .containsExactly(590, 591, 592, 593, 594, 595, 596, 597, 598, 599);
    }
  }

  // Regression: #14700
  @Test
  void aCompositeIndexAnswersAsTheScanDoes() {
    for (final String type : new String[] { "CI", "CN" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON CI (m, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "CI", "CN" }) {
        database.newVertex(type).set("id", 1, "m", new BigDecimal("0.30000000000000001"), "j", 1).save();
        database.newVertex(type).set("id", 2, "m", new BigDecimal("0.3"), "j", 2).save();
        database.newVertex(type).set("id", 3, "m", new BigDecimal("0.3"), "j", 1).save();
        database.newVertex(type).set("id", 4, "m", new BigDecimal("0.5"), "j", 1).save();
      }
    });
    for (final String where : new String[] { "m = ? AND j = 1", "m = ? AND j = 2", "m = ? AND j > 1", "m >= ? AND j = 1", "m > ? AND j = 1",
        "m <= ? AND j = 1" })
      assertThat(ids("CI", where, 0.3d)).as(where).isEqualTo(ids("CN", where, 0.3d));
    assertThat(ids("CI", "m = ? AND j = 1", 0.3d)).containsExactly(1, 3);
  }

  // Regression: #14700
  @Test
  void openCypherSeeksAndRangesOfAnIndexedDecimalAnswerAsTheScanDoes() {
    // openCypher compares a DECIMAL with a DOUBLE in double precision: the same rows as the scan above, with and without the index
    SoftAssertions.assertSoftly(softly -> {
      for (final String label : new String[] { "N", "I" }) {
        final String match = "MATCH (n:" + label + ") WHERE ";
        final String ret = " RETURN n.id AS id ORDER BY id";
        softly.assertThat(cypherIds(match + "n.m = 0.3" + ret)).as(label + " =").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds(match + "n.m > 0.3" + ret)).as(label + " >").containsExactly(4, 9);
        softly.assertThat(cypherIds(match + "n.m >= 0.3" + ret)).as(label + " >=").containsExactly(1, 2, 4, 7, 9);
        softly.assertThat(cypherIds(match + "n.m < 0.3" + ret)).as(label + " <").containsExactly(3, 5, 6, 8);
        softly.assertThat(cypherIds(match + "n.m <= 0.3" + ret)).as(label + " <=").containsExactly(1, 2, 3, 5, 6, 7, 8);
        softly.assertThat(cypherIds(match + "n.m >= 0.3 AND n.m <= 0.3" + ret)).as(label + " range").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds(match + "n.m = $p" + ret, "p", 0.3d)).as(label + " = $p").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds(match + "n.m <= $p" + ret, "p", 0.3d)).as(label + " <= $p").containsExactly(1, 2, 3, 5, 6, 7, 8);
        softly.assertThat(cypherIds(match + "n.m > $p" + ret, "p", 0.3d)).as(label + " > $p").containsExactly(4, 9);
        softly.assertThat(cypherIds(match + "n.m IN [0.3, 0.5]" + ret)).as(label + " IN").containsExactly(1, 2, 4, 7);
        softly.assertThat(cypherIds(match + "n.m IN $l" + ret, "l", List.of(0.3d, 0.5d))).as(label + " IN $l").containsExactly(1, 2, 4, 7);
        softly.assertThat(cypherIds("MATCH (n:" + label + " {m: 0.3})" + ret)).as(label + " inline map").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds("MATCH (n:" + label + " {m: $p})" + ret, "p", 0.3d)).as(label + " inline map $p").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds("UNWIND [0.3] AS x MATCH (n:" + label + ") WHERE n.m = x" + ret)).as(label + " UNWIND").containsExactly(1, 2, 7);
        softly.assertThat(cypherIds("OPTIONAL MATCH (n:" + label + ") WHERE n.m = 0.3" + ret)).as(label + " OPTIONAL MATCH").containsExactly(1, 2, 7);
      }
    });
  }

  // Regression: #14700
  @Test
  void aCompositeDecimalIndexAnswersOpenCypherRangesAsTheScanDoes() {
    for (final String type : new String[] { "CI", "CN" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON CI (m, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "CI", "CN" })
        for (int i = 0; i < DECIMALS.length; i++)
          database.newVertex(type).set("id", i + 1, "m", DECIMALS[i], "j", i % 2).save();
    });
    SoftAssertions.assertSoftly(softly -> {
      for (final String where : new String[] { "n.m > $p", "n.m >= $p", "n.m < $p", "n.m <= $p", "n.m = $p", "n.m >= $p AND n.m <= $p",
          "n.m > $p AND n.m < $q", "n.m >= $p AND n.m < $q", "n.m = $p AND n.j = 1", "n.m >= $p AND n.j = 0" }) {
        final String query = "MATCH (n:%s) WHERE " + where + " RETURN n.id AS id ORDER BY id";
        softly.assertThat(cypherIds(query.formatted("CI"), "p", 0.3d, "q", 0.5d)).as(where)
            .isEqualTo(cypherIds(query.formatted("CN"), "p", 0.3d, "q", 0.5d));
      }
      softly.assertThat(cypherIds("MATCH (n:CI) WHERE n.m >= $p AND n.m <= $p RETURN n.id AS id ORDER BY id", "p", 0.3d))
          .containsExactly(1, 2, 7);
    });
  }

  private String cypherProfile(final String query) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<Integer> cypherIds(final String query, final Object... parameters) {
    final List<Integer> ids = new ArrayList<>();
    final Map<String, Object> params = new HashMap<>();
    for (int i = 0; i + 1 < parameters.length; i += 2)
      params.put((String) parameters[i], parameters[i + 1]);
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  private List<Integer> ids(final String type, final String where, final Object... parameters) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT id FROM " + type + " WHERE " + where + " ORDER BY id", parameters)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }
}
