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
import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.ContainsCondition;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.ValueExpression;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

  // the types createHashTypes() creates with a hash index
  private static final String[] HASH_TYPES = { "HM", "HU", "HMJ", "HJM" };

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

    // the steps, which a CALL subquery in front keeps, and the optimizer (#15794) both seek the widened prefix
    for (final String prefix : new String[] { "CALL { RETURN 1 AS one } ", "" }) {
      final String all = prefix + "UNWIND [0.3] AS x MATCH (n:CP) WHERE n.m = x RETURN n.id AS id ORDER BY id";
      assertThat(cypherProfile(all)).as("the prefix of the composite index is sought")
          .contains(prefix.isEmpty() ? "IndexNestedLoopJoin" : "prefix: m");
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

  // Regression: #15794
  @Test
  void aDecimalKeyReadFromTheRowIsSoughtAndAnswersAsTheScanDoes() {
    final String[] types = { "RN", "RI", "RU", "RL", "RT", "RH" };
    for (final String type : types) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON RI (m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON RU (m) UNIQUE");
    database.command("sql", "CREATE INDEX ON RL (m, j) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON RT (j, m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON RH (m) NOTUNIQUE_HASH");

    final long idOfARid = IdFunction.encodeRidAsLong(new RID("#1:0"));
    final List<BigDecimal> stored = new ArrayList<>(List.of(DECIMALS));
    for (final String text : new String[] { "0", "1.00", "-0.3", "16777217", "33554450", "9007199254740992", "9007199254740993",
        "0.300000000000000012345", "1e400", "-1e400", "1e-400", "4.9e-324", "1.7976931348623157e308", "3.4028235e38", "3.4028234e38" })
      stored.add(new BigDecimal(text));
    stored.add(BigDecimal.valueOf(idOfARid));
    database.transaction(() -> {
      for (final String type : types)
        for (int i = 0; i < stored.size(); i++)
          database.newVertex(type).set("id", i, "m", stored.get(i), "j", i % 2).save();
    });

    final List<Object> values = new ArrayList<>(List.of(0.3d, -0.3d, 0.1d, 0.1f, 0.3f, 0.5f, 0.5d, 0d, -0d, 0f, -0f, 1, 1L, (short) 1, (byte) 1, 1d,
        1f, 2, 16777217, 16777216f, 33554448f, 9007199254740992L, 9007199254740993L, 9007199254740992d, new BigInteger("9007199254740993"),
        new BigDecimal("0.3"), new BigDecimal("0.30"), new BigDecimal("0.30000000000000001"), new BigDecimal("1e400"), Double.MAX_VALUE,
        Double.MIN_VALUE, Float.MAX_VALUE, Double.NaN, Float.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY,
        idOfARid, (double) idOfARid));
    values.addAll(List.of("0.3", "1", "1.0", " 1", "abc", "", "NaN", "Infinity", "#1:0", true, false, List.of(0.3d), Map.of("a", 1)));
    values.add(null);

    SoftAssertions.assertSoftly(softly -> {
      for (final Object value : values) {
        final Map<String, Object> row = new HashMap<>();
        row.put("v", value);
        final Object[] rows = { "rows", List.of(row) };
        for (final String where : new String[] { "n.m = r.v", "r.v = n.m", "n.m = r.v AND n.j = 1", "n.m = r.v AND n.j = 0" }) {
          final String query = "UNWIND $rows AS r MATCH (n:%s) WHERE " + where + " RETURN n.id AS id ORDER BY id";
          final List<Integer> expected = cypherIds(query.formatted("RN"), rows);
          for (int t = 1; t < types.length; t++)
            softly.assertThat(cypherIds(query.formatted(types[t]), rows))
                .as("%s %s, %s %s", types[t], where, value, value == null ? "" : value.getClass().getSimpleName()).isEqualTo(expected);
        }
      }
      softly.assertThat(cypherIds("UNWIND [0.3] AS x MATCH (n:RI) WHERE n.m = x RETURN n.id AS id ORDER BY id")).containsExactly(0, 1, 6, 16);
    });

    // every value in one statement: a seek leaves nothing behind for the row after it
    final Object[] all = { "values", values };
    final String query = "UNWIND range(0, size($values) - 1) AS i WITH i, $values[i] AS x MATCH (n:%s) WHERE n.m = x RETURN i * 1000 + n.id AS id ORDER BY id";
    final List<Integer> expected = cypherIds(query.formatted("RN"), all);
    assertThat(expected).isNotEmpty();
    for (int t = 1; t < types.length; t++)
      assertThat(cypherIds(query.formatted(types[t]), all)).as(types[t]).isEqualTo(expected);

    for (final String type : new String[] { "RI", "RU", "RL" })
      assertThat(cypherProfile("UNWIND [0.3] AS x MATCH (n:" + type + ") WHERE n.m = x RETURN n.id AS id")).as(type)
          .contains("IndexNestedLoopJoin");
    assertThat(cypherProfile("UNWIND [0.3] AS x MATCH (n:RT) WHERE n.m = x AND n.j = 1 RETURN n.id AS id"))
        .contains("IndexNestedLoopJoin").contains("j=1, m=x");
    // the keys around a double are a range, which a hash index cannot walk: the label is read once, not once per row
    assertThat(cypherProfile("UNWIND [0.3] AS x MATCH (n:RH) WHERE n.m = x RETURN n.id AS id")).doesNotContain("IndexNestedLoopJoin");
  }

  // Regression: #15794
  @Test
  void aSeekAroundADoubleSkipsTheRowsDeletedBeforeIt() {
    final String query = "UNWIND [0.3, 0.5] AS x MATCH (n:I) WHERE n.m = x RETURN n.id AS id ORDER BY id";
    assertThat(cypherProfile(query)).contains("IndexNestedLoopJoin");
    assertThat(cypherIds(query)).containsExactly(1, 2, 4, 7);
    database.transaction(() -> {
      // the last keys of the range, then the whole range, in the transaction that reads
      database.command("sql", "DELETE FROM I WHERE id IN [1, 9]");
      assertThat(cypherIds(query)).containsExactly(2, 4, 7);
      database.command("sql", "DELETE FROM I WHERE id IN [2, 7, 8]");
      assertThat(cypherIds(query)).containsExactly(4);
    });
    assertThat(cypherIds(query)).containsExactly(4);
  }

  // Regression: #15794
  @Test
  void aListOfDoublesFindsTheDecimalsTheyEqual() {
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE PROPERTY H.m DECIMAL");
    database.command("sql", "CREATE INDEX ON H (m) NOTUNIQUE_HASH");
    database.transaction(() -> {
      for (int i = 0; i < DECIMALS.length; i++)
        database.newVertex("H").set("id", i + 1, "m", DECIMALS[i]).save();
    });
    for (final String type : new String[] { "N", "I", "H" })
      for (final String match : new String[] { "OPTIONAL MATCH (n:%s) WHERE n.m IN [0.3, 0.5]", "UNWIND [[0.3, 0.5]] AS l MATCH (n:%s) WHERE n.m IN l",
          "CALL { RETURN 1 AS one } UNWIND [[0.3, 0.5]] AS l MATCH (n:%s) WHERE n.m IN l",
          "CALL { RETURN 1 AS one } UNWIND [[0.3, 0.5, 0.30000000000000004]] AS l MATCH (n:%s) WHERE n.m IN l AND n.m <= 0.5 AND n.id <> 9" })
        assertThat(cypherIds(match.formatted(type) + " RETURN n.id AS id ORDER BY id")).as(match.formatted(type)).containsExactly(1, 2, 4, 7);
  }

  // Regression: #15794
  @Test
  void aPatternComprehensionPinnedToADoubleFindsTheDecimalsItEquals() {
    database.command("sql", "CREATE EDGE TYPE E");
    for (final String type : new String[] { "N", "I" }) {
      database.command("opencypher", "MATCH (n:" + type + ") CREATE (n)-[:E]->(n)").close();
      assertThat(cypherIds("RETURN size([(n:" + type + ")-[:E]->() WHERE n.m = 0.3 | n.id]) AS id")).as(type).containsExactly(3);
      assertThat(cypherIds("RETURN size([(n:" + type + " {m: 0.3})-[:E]->() | n.id]) AS id")).as(type + " inline").containsExactly(3);
    }
  }

  // Regression: #15794
  @Test
  void aStatementThatMovesTheDecimalKeyItSeeksServesEachVertexOnce() {
    database.command("sql", "CREATE VERTEX TYPE W");
    database.command("sql", "CREATE PROPERTY W.m DECIMAL");
    database.command("sql", "CREATE INDEX ON W (m) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE X");
    // each under a key of its own, all equal to 0.3; more than an index lookup reads at once (ConsistentKeyLookup.MAX_ENTRIES)
    final int rows = 600;
    database.transaction(() -> {
      database.newVertex("X").set("x", 0.3d).save();
      for (int i = 0; i < rows; i++)
        database.newVertex("W").set("m", new BigDecimal("0.3").subtract(BigDecimal.valueOf(i + 1, 24)), "c", 0).save();
    });
    // the new key is still equal to 0.3 and lies ahead of the seek
    final String update = "MATCH (a:X), (n:W) WHERE n.m = a.x SET n.m = $next, n.c = n.c + 1";
    final Map<String, Object> next = Map.of("next", new BigDecimal("0.30000000000000001"));
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + update, next)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("IndexNestedLoopJoin");
    }
    database.command("opencypher", update, next).close();
    assertThat(cypherIds("MATCH (n:W) WHERE n.c = 1 RETURN count(n) AS id")).containsExactly(rows);
  }

  // Regression: #15849
  @Test
  void aHashIndexFindsEveryDecimalADoubleEquals() {
    createHashTypes();
    final Object[] parameters = { "p", 0.3d, "q", 0.5d, "l", List.of(0.3d, 0.5d), "mixed", List.of(new BigDecimal("0.5"), 0.3d), "f", 0.1f, "one", 1 };
    SoftAssertions.assertSoftly(softly -> {
      // the optimizer, also for an OPTIONAL MATCH, then the steps, which a CALL subquery in front keeps
      for (final String prefix : new String[] { "", "OPTIONAL ", "CALL { RETURN 1 AS one } " })
        for (final String pattern : new String[] { "(n:%s {m: 0.3})", "(n:%s {m: $p})", "(n:%s) WHERE n.m = 0.3", "(n:%s) WHERE n.m = $p",
            "(n:%s) WHERE $p = n.m", "(n:%s) WHERE n.m IN [0.3]", "(n:%s) WHERE n.m IN [0.3, 0.5]", "(n:%s) WHERE n.m IN $l",
            "(n:%s) WHERE n.m IN $mixed", "(n:%s) WHERE n.m = 0.3 OR n.m = $q", "(n:%s) WHERE n.m = 0.3 OR n.id = 3", "(n:%s {m: $f})",
            "(n:%s) WHERE n.m = $f", "(n:%s {m: 0.3, j: 1})", "(n:%s {m: $p, j: $one})", "(n:%s) WHERE n.m = $p AND n.j = $one",
            "(n:%s) WHERE n.m IN $l AND n.j = 1", "(n:%s {m: 0.3}) WHERE n.id > 1", "(n:%s {m: 0.7})" }) {
          final String query = prefix + "MATCH " + pattern + " RETURN coalesce(n.id, -1) AS id ORDER BY id";
          final List<Integer> expected = cypherIds(query.formatted("HN"), parameters);
          for (final String type : HASH_TYPES)
            softly.assertThat(cypherIds(query.formatted(type), parameters)).as(query.formatted(type)).isEqualTo(expected);
        }
      for (final String type : HASH_TYPES) {
        softly.assertThat(cypherIds("MATCH (n:" + type + " {m: 0.3}) RETURN n.id AS id ORDER BY id")).as(type).containsExactly(1, 2, 7);
        softly.assertThat(cypherIds("MATCH (n:" + type + " {m: 0.3}) RETURN count(*) AS id")).as(type + " count").containsExactly(3);
      }
    });
  }

  // Regression: #15849
  @Test
  void aHashIndexDeclaredOnASuperTypeOrReadForSeveralLabelsFindsEveryDecimalADoubleEquals() {
    createHashTypes();
    database.command("sql", "CREATE VERTEX TYPE HChild EXTENDS HM");
    database.transaction(() -> database.newVertex("HChild").set("id", 100, "m", new BigDecimal("0.30000000000000001"), "j", 1).save());
    SoftAssertions.assertSoftly(softly -> {
      for (final String prefix : new String[] { "", "OPTIONAL ", "CALL { RETURN 1 AS one } " }) {
        softly.assertThat(cypherIds(prefix + "MATCH (n:HChild {m: 0.3}) RETURN n.id AS id")).as(prefix + "inherited").containsExactly(100);
        softly.assertThat(cypherIds(prefix + "MATCH (n:HM {m: 0.3}) RETURN n.id AS id ORDER BY id")).as(prefix + "polymorphic")
            .containsExactly(1, 2, 7, 100);
        for (final String where : new String[] { "n.m = 0.3", "n.m = $p", "n.m IN [0.3]" }) {
          softly.assertThat(cypherIds(prefix + "MATCH (n:HM|HU) WHERE " + where + " RETURN n.id AS id ORDER BY id", "p", 0.3d))
              .as(prefix + "disjunction, " + where).containsExactly(1, 1, 2, 2, 7, 7, 100);
          softly.assertThat(cypherIds(prefix + "MATCH (n) WHERE n.id < 200 AND " + where + " RETURN count(n) AS id", "p", 0.3d))
              // the types of setup() and those of createHashTypes() hold three each, HChild one
              .as(prefix + "no label, " + where).containsExactly(3 * (2 + 1 + HASH_TYPES.length) + 1);
        }
      }
    });
  }

  // Regression: #15849
  @Test
  void aHashIndexIsStillSoughtByAnExactKeyAndTheProfileSaysWhenTheLabelIsScanned() {
    createHashTypes();
    final String scanned = "read by NodeByLabelScan: a hash index cannot find every key a DOUBLE or FLOAT equals";
    final String query = "MATCH (n:HU {m: $p}) RETURN n.id AS id";
    assertThat(cypherProfile(query, "p", new BigDecimal("0.3"))).contains("NodeIndexSeek(n:HU)").doesNotContain("NodeByLabelScan");
    assertThat(cypherIds(query, "p", new BigDecimal("0.3"))).containsExactly(2);
    assertThat(cypherProfile(query, "p", 0.3d)).contains(scanned);
    // the plan is cached: what one execution read is not what the next one does
    assertThat(cypherProfile(query, "p", new BigDecimal("0.3"))).doesNotContain("NodeByLabelScan");

    final String optional = "OPTIONAL MATCH (n:HU {m: $p}) RETURN n.id AS id";
    assertThat(cypherProfile(optional, "p", new BigDecimal("0.3"))).contains("NodeIndexSeek(n:HU)").doesNotContain("NodeByLabelScan");
    assertThat(cypherProfile(optional, "p", 0.3d)).contains(scanned);

    // the steps
    final String steps = "OPTIONAL MATCH /*steps*/ (n:HU {m: $p}) RETURN n.id AS id";
    assertThat(cypherProfile(steps, "p", new BigDecimal("0.3"))).contains("HU[m]");
    assertThat(cypherProfile(steps, "p", 0.3d)).doesNotContain("HU[m]");
  }

  // Regression: #15849
  @Test
  void aCountOfAChainKeyedByADoubleCountsEveryDecimalItEquals() {
    createHashTypes();
    database.command("sql", "CREATE INDEX ON HN (m) UNIQUE");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE EDGE TYPE F");
    for (final String type : new String[] { "HN", "HU" }) {
      database.command("opencypher", "MATCH (n:" + type + ") CREATE (n)-[:E]->(n), (n)-[:F]->(n)").close();
      for (final String pattern : new String[] { "(n:%s {m: 0.3})-[:E]->(o)", "(n:%s)-[:E]->(o) WHERE n.m = 0.3", "(o)-[:E]->(n:%s {m: 0.3})",
          "(n:%s {m: 0.3})-[:E]->(o)-[:F]->(q)", "(n:%s {m: 0.3})-[:E*0..1]->(o:%s) WHERE o.m IN [0.3]" })
        assertThat(cypherIds("MATCH " + pattern.replace("%s", type) + " RETURN count(*) AS id")).as(pattern.formatted(type, type))
            .isEqualTo(List.of(pattern.contains("0..1") ? 6 : 3));
    }
  }

  // Regression: #15849
  @Test
  void aMergeByADoubleMatchesEveryDecimalItEquals() {
    createHashTypes();
    database.command("sql", "CREATE VERTEX TYPE ML");
    database.command("sql", "CREATE PROPERTY ML.m DECIMAL");
    database.command("sql", "CREATE INDEX ON ML (m) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE MP");
    database.command("sql", "CREATE PROPERTY MP.m DECIMAL");
    database.command("sql", "CREATE PROPERTY MP.j INTEGER");
    database.command("sql", "CREATE INDEX ON MP (m, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "ML", "MP" })
        for (int i = 0; i < DECIMALS.length; i++)
          database.newVertex(type).set("id", i + 1, "m", DECIMALS[i], "j", i % 2).save();
      // the exact key of 0.3 is gone: only the decimals next to it are left to match
      for (final String type : new String[] { "HN", "HM", "HU", "ML", "MP" })
        database.command("sql", "DELETE FROM " + type + " WHERE id = 2");
    });
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "HN", "HM", "HU", "ML", "MP" }) {
        database.transaction(() -> {
          final List<Integer> ids = new ArrayList<>();
          try (final ResultSet rs = database.command("opencypher", "MERGE (n:" + type + " {m: 0.3}) RETURN coalesce(n.id, -1) AS id ORDER BY id")) {
            while (rs.hasNext())
              ids.add(rs.next().<Number>getProperty("id").intValue());
          }
          softly.assertThat(ids).as(type).containsExactly(1, 7);
        });
        softly.assertThat(database.countType(type, true)).as(type + " created nothing").isEqualTo(DECIMALS.length - 1);
      }
    });
  }

  // Regression: #15849
  @Test
  void aMergeOfARelationshipByADoubleMatchesEveryDecimalItEquals() {
    database.command("sql", "CREATE VERTEX TYPE V");
    for (final String index : new String[] { "", "UNIQUE", "UNIQUE_HASH", "NOTUNIQUE_HASH" }) {
      final String type = "R" + index;
      database.command("sql", "CREATE EDGE TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      if (!index.isEmpty())
        database.command("sql", "CREATE INDEX ON " + type + " (m) " + index);
      database.transaction(() -> {
        database.newVertex("V").set("t", type + "a").save().asVertex()
            .newEdge(type, database.newVertex("V").set("t", type + "b").save(), "m", new BigDecimal("0.30000000000000001"));
        database.command("opencypher",
            "MATCH (a:V {t: '" + type + "a'}), (b:V {t: '" + type + "b'}) MERGE (a)-[r:" + type + " {m: 0.3}]->(b) RETURN r").close();
      });
      assertThat(database.countType(type, false)).as(type).isEqualTo(1);
    }
  }

  // Regression: #15853
  @Test
  void aSqlLookupOfAHashIndexFindsEveryDecimalADoubleEquals() {
    createHashTypes();
    final BigDecimal exact = new BigDecimal("0.3");
    final Object[][] lookups = { { "m = 0.3" }, { "0.3 = m" }, { "m = ?", 0.3d }, { "m = ?", 0.1f }, { "m = ?", exact }, { "m = ?", "0.3" },
        { "m = ?", 0.7d }, { "m = ?", (Object) null }, { "m = ?", Double.NaN }, { "m IN [0.3]" }, { "m IN [0.3, 0.5]" },
        { "m IN ?", List.of(0.3d, 0.5d) }, { "m IN ?", List.of(exact, 0.3d, 0.3d) }, { "m IN ?", List.of(exact) },
        { "m IN (SELECT d FROM N WHERE d IS NOT NULL)" }, { "m IN ? AND j IN ?", List.of(exact, 0.3d), List.of(0, 1) },
        { "m IN (SELECT m FROM N WHERE id = 2)" }, { "m = 0.3 AND j = 1" }, { "j = ? AND m = ?", 0, 0.3d },
        { "m IN ? AND j IN [0, 1]", List.of(0.3d, 0.1f) }, { "m = 0.3 OR m = 0.5" }, { "m = 0.3 OR m IN [0.3, 0.5]" },
        { "(m = 0.3 AND j = 0) OR (m = 0.3 AND j = 1) OR id = 4" }, { "m = 0.3 AND id > 1" }, { "NOT (m <> 0.3)" } };
    SoftAssertions.assertSoftly(softly -> {
      for (final Object[] lookup : lookups) {
        final String where = (String) lookup[0];
        final Object[] parameters = Arrays.copyOfRange(lookup, 1, lookup.length);
        final List<Integer> expected = ids("HN", where, parameters);
        for (final String type : HASH_TYPES) {
          softly.assertThat(ids(type, where, parameters)).as("%s: %s %s", type, where, Arrays.toString(parameters)).isEqualTo(expected);
          try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type + " WHERE " + where, parameters)) {
            softly.assertThat(rs.next().<Number>getProperty("c").intValue()).as("count, %s: %s", type, where).isEqualTo(expected.size());
          }
        }
      }
      for (final String type : HASH_TYPES) {
        softly.assertThat(ids(type, "m = 0.3")).as(type).containsExactly(1, 2, 7);
        softly.assertThat(ids(type, "m = 0.3 AND j = 0")).as(type).containsExactly(1, 7);
      }
    });
  }

  // Regression: #15853
  @Test
  void aSqlHashLookupByAnExactKeyStillReadsTheIndexAndTheProfileSaysWhenTheTypeIsScanned() {
    createHashTypes();
    final String query = "SELECT id FROM HU WHERE m = ?";
    // the plan is cached: what one execution read is not what the next one does
    for (int i = 0; i < 2; i++) {
      assertThat(sqlProfile(query, new BigDecimal("0.3"))).contains("FETCH FROM INDEX").contains("served by the index")
          .doesNotContain("FETCH FROM TYPE");
      assertThat(ids("HU", "m = ?", new BigDecimal("0.3"))).containsExactly(2);
      assertThat(sqlProfile(query, 0.3d)).contains("served by full scan");
      assertThat(ids("HU", "m = ?", 0.3d)).containsExactly(1, 2, 7);
      assertThat(sqlProfile(query, 5)).contains("served by the index");
    }
    // a composite key with its double in the slot of another type is an exact key
    assertThat(sqlProfile("SELECT id FROM HJM WHERE j = ? AND m = ?", 1d, new BigDecimal("0.3"))).contains("served by the index");
  }

  // Regression: #15853
  @Test
  void aSqlHashLookupKeepsToTheTypeItReads() {
    createHashTypes();
    database.command("sql", "CREATE VERTEX TYPE HChild EXTENDS HM");
    database.transaction(() -> {
      database.newVertex("HChild").set("id", 100, "m", new BigDecimal("0.30000000000000001"), "j", 1).save();
      // a record of the transaction that reads
      assertThat(ids("HChild", "m = 0.3")).containsExactly(100);
    });
    assertThat(ids("HChild", "m = ?", 0.3d)).containsExactly(100);
    assertThat(ids("HM", "m = ?", 0.3d)).containsExactly(1, 2, 7, 100);
    assertThat(ids("HM", "m IN [0.3] AND @type = 'HM'")).containsExactly(1, 2, 7);
    final String bucket = database.getSchema().getType("HChild").getBuckets(false).getFirst().getName();
    assertThat(ids("BUCKET:" + bucket, "m = 0.3").size()).isLessThanOrEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT id FROM HM WHERE m = 0.3 LIMIT 2")) {
      assertThat(rs.stream().count()).isEqualTo(2);
    }
  }

  // Regression: #15853
  @Test
  void aHashIndexThatWouldMissEqualDecimalsDropsNoRowOfTheIndexItIntersects() {
    createHashTypes();
    for (final String type : new String[] { "HN", "HM" })
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    for (final Object value : new Object[] { 0.3d, new BigDecimal("0.3") })
      for (final String where : new String[] { "id > 0 AND m = ?", "id IN [1, 2, 3, 7] AND m = ?", "m = ? AND id >= 1" })
        assertThat(ids("HM", where, value)).as(where + " " + value).isEqualTo(ids("HN", where, value));
  }

  // Regression: #15853
  @Test
  void aMatchByADoubleFindsTheDecimalsNextToAKeyThatIsNotThere() {
    createHashTypes();
    database.command("sql", "CREATE INDEX ON HN (m) NOTUNIQUE");
    database.command("sql", "CREATE EDGE TYPE E");
    for (final String type : new String[] { "HN", "HM", "HU" }) {
      // the exact key of 0.3 is gone: the estimate of its entries, 0, said nothing matches
      database.transaction(() -> database.command("sql", "DELETE FROM " + type + " WHERE id = 2"));
      database.command("opencypher", "MATCH (n:" + type + ") CREATE (n)-[:E]->(n)").close();
      for (final String query : new String[] { "MATCH {type: %s, as: a, where: (m = 0.3)} RETURN a.id AS id",
          "MATCH {type: %s, as: a, where: (m = 0.3)}.out('E') {as: b} RETURN b.id AS id",
          "MATCH {type: %s, as: a}.out('E') {as: b, where: (m IN [0.3])} RETURN b.id AS id" }) {
        final List<Integer> ids = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", query.formatted(type))) {
          while (rs.hasNext())
            ids.add(rs.next().getProperty("id"));
        }
        assertThat(ids).as(query.formatted(type)).containsExactlyInAnyOrder(1, 7);
      }
    }
  }

  // Regression: #15853
  @Test
  void aSqlWriteByADoubleReachesEveryDecimalItEquals() {
    createHashTypes();
    for (final String type : HASH_TYPES)
      database.transaction(() -> {
        assertThat(affected("UPDATE " + type + " SET hit = true WHERE m = 0.3")).as(type).isEqualTo(3);
        // the key the lookup reads is the one the statement moves
        assertThat(affected("UPDATE " + type + " SET m = 7 WHERE m = ? AND id = 1", 0.3d)).as(type).isEqualTo(1);
        assertThat(affected("DELETE FROM " + type + " WHERE m IN [0.3]")).as(type).isEqualTo(2);
        assertThat(ids(type, "hit = true")).as(type).containsExactly(1);
      });
    database.transaction(() -> {
      // 0.5 is not a key any more once its record is moved to a decimal next to it: an UPSERT updates that record
      database.command("sql", "UPDATE HU SET m = ? WHERE id = 4", new BigDecimal("0.50000000000000001"));
      assertThat(affected("UPDATE HU SET hit = 1 UPSERT WHERE m = 0.5")).isEqualTo(1);
      assertThat(ids("HU", "hit = 1 AND id = 4")).containsExactly(4);
      assertThat(affected("UPDATE HU SET hit = 2 UPSERT WHERE m = 0.9")).isEqualTo(1);
      assertThat(database.countType("HU", false)).isEqualTo(DECIMALS.length - 2 + 1);
    });
  }

  // Regression: #15853
  @Test
  void aHashIndexByItemFindsEveryDecimalItemADoubleEquals() {
    for (final String type : new String[] { "LN", "LH" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DECIMAL");
    }
    database.command("sql", "CREATE INDEX ON LH (l BY ITEM) NOTUNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : new String[] { "LN", "LH" })
        for (int i = 0; i < DECIMALS.length; i++)
          // the first item is the same everywhere, so that a record has more than one entry
          database.newVertex(type).set("id", i + 1, "l", List.of(new BigDecimal("8"), DECIMALS[i])).save();
    });
    for (final String type : new String[] { "LN", "LH" }) {
      assertThat(ids(type, "l CONTAINS 0.3")).as(type).containsExactly(1, 2, 7);
      assertThat(ids(type, "l CONTAINS ?", new BigDecimal("0.3"))).as(type).containsExactly(2);
      assertThat(ids(type, "l CONTAINSANY [0.3, 0.5]")).as(type).containsExactly(1, 2, 4, 7);
      assertThat(ids(type, "l CONTAINSALL [0.3, 8]")).as(type).containsExactly(1, 2, 7);
    }
  }

  // Regression: #15884
  @Test
  void theRowsOfADoublePrefixAreInTheOrderAsked() {
    database.command("sql", "CREATE VERTEX TYPE OI");
    database.command("sql", "CREATE PROPERTY OI.m DECIMAL");
    database.command("sql", "CREATE PROPERTY OI.id INTEGER");
    database.command("sql", "CREATE INDEX ON OI (m, id) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < DECIMALS.length; i++)
        database.newVertex("OI").set("id", i + 1, "m", DECIMALS[i]).save();
    });
    final String plan;
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM OI WHERE m = ? ORDER BY id", new BigDecimal("0.3"))) {
      plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
    assertThat(plan).as("one key, whose rows are in order").contains("FETCH FROM INDEX").doesNotContain("ORDER BY");
    assertThat(ids("OI", "m = ?", new BigDecimal("0.3"))).containsExactly(2);
    // the same statement, run with a value that equals several keys: 0.29999999999999999 (7), 0.3 (2) and 0.30000000000000001 (1)
    assertThat(ids("OI", "m = ?", 0.3d)).containsExactly(1, 2, 7);
    assertThat(ids("OI", "m = 0.3")).containsExactly(1, 2, 7);
    assertThat(cypherIds("MATCH (n:OI) WHERE n.m = 0.3 RETURN n.id AS id ORDER BY n.id")).containsExactly(1, 2, 7);
  }

  // Regression: #15882
  @Test
  void anOrderedIndexByItemFindsEveryDecimalItemADoubleEquals() {
    for (final String type : new String[] { "LN", "LI" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DECIMAL");
    }
    database.command("sql", "CREATE INDEX ON LI (l BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "LN", "LI" }) {
        for (int i = 0; i < DECIMALS.length; i++)
          // the first item is the same everywhere, so that a record has more than one entry
          database.newVertex(type).set("id", i + 1, "l", List.of(new BigDecimal("8"), DECIMALS[i])).save();
        // two entries of one record in the range read around 0.3
        database.newVertex(type).set("id", 10, "l", List.of(new BigDecimal("0.3"), new BigDecimal("0.30000000000000001"))).save();
      }
    });
    assertThat(sqlProfile("SELECT id FROM LI WHERE l CONTAINS ?", 0.3d)).contains("FETCH FROM INDEX");
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "LN", "LI" }) {
        softly.assertThat(ids(type, "l CONTAINS 0.3")).as(type).containsExactly(1, 2, 7, 10);
        softly.assertThat(ids(type, "l CONTAINS ?", 0.3d)).as(type + " parameter").containsExactly(1, 2, 7, 10);
        softly.assertThat(ids(type, "l CONTAINS ?", 0.1f)).as(type + " float").containsExactly(5, 6);
        softly.assertThat(ids(type, "l CONTAINS ?", new BigDecimal("0.3"))).as(type + " decimal").containsExactly(2, 10);
        softly.assertThat(ids(type, "l CONTAINS 0.7")).as(type + " none").isEmpty();
        softly.assertThat(ids(type, "l CONTAINSANY [0.3, 0.5]")).as(type + " any").containsExactly(1, 2, 4, 7, 10);
        softly.assertThat(ids(type, "l CONTAINSANY ?", List.of(0.3d, Math.nextUp(0.3d)))).as(type + " neighbours").containsExactly(1, 2, 7, 9, 10);
        softly.assertThat(ids(type, "l CONTAINSANY ?", List.of(0.3d, new BigDecimal("0.3")))).as(type + " mixed").containsExactly(1, 2, 7, 10);
        softly.assertThat(ids(type, "l CONTAINSALL [0.3, 8]")).as(type + " all").containsExactly(1, 2, 7);
      }
      softly.assertThat(ids("LI", "l = ?", 0.3d)).as("the whole list").isEqualTo(ids("LN", "l = ?", 0.3d));
      // a range on the index is one on its items: a decimal equal to 0.3 is neither above nor below it
      softly.assertThat(ids("LI", "l < ?", 0.3d)).as("<").containsExactly(3, 5, 6, 8);
      softly.assertThat(ids("LI", "l <= ?", 0.3d)).as("<=").containsExactly(1, 2, 3, 5, 6, 7, 8, 10);
      softly.assertThat(ids("LI", "l > 0.1 AND l < ?", 0.3d)).as("two sides").containsExactly(3, 6, 8);
    });
    database.transaction(() -> {
      assertThat(affected("UPDATE LI SET hit = true WHERE l CONTAINS 0.3")).isEqualTo(4);
      assertThat(affected("DELETE FROM LI WHERE l CONTAINS 0.3")).isEqualTo(4);
    });
  }

  // Regression: #15882
  @Test
  void anOrderedIndexByValueFindsEveryDecimalADoubleEquals() {
    for (final String type : new String[] { "VN", "VI" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".v MAP OF DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
    }
    database.command("sql", "CREATE INDEX ON VI (v BY VALUE) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON VI (m, v BY KEY) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "VN", "VI" })
        for (int i = 0; i < DECIMALS.length; i++)
          database.newVertex(type).set("id", i + 1, "m", DECIMALS[i], "v", Map.of("a", DECIMALS[i], i % 2 == 0 ? "b" : "c", new BigDecimal("8")))
              .save();
    });
    assertThat(sqlProfile("SELECT id FROM VI WHERE v CONTAINSVALUE ?", 0.3d)).contains("FETCH FROM INDEX");
    assertThat(sqlProfile("SELECT id FROM VI WHERE m = ? AND v CONTAINSKEY 'b'", 0.3d)).contains("FETCH FROM INDEX");
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "VN", "VI" }) {
        softly.assertThat(ids(type, "v CONTAINSVALUE 0.3")).as(type).containsExactly(1, 2, 7);
        softly.assertThat(ids(type, "v CONTAINSVALUE ?", new BigDecimal("0.3"))).as(type + " decimal").containsExactly(2);
        // the entries of the other key lie in the range read around 0.3
        softly.assertThat(ids(type, "m = ? AND v CONTAINSKEY 'b'", 0.3d)).as(type + " key").containsExactly(1, 7);
        softly.assertThat(ids(type, "m = ? AND v CONTAINSKEY 'c'", 0.3d)).as(type + " other key").containsExactly(2);
      }
    });
  }

  // Regression: #15882
  @Test
  void anOrderedCompositeIndexWithACaseInsensitivePropertyAnswersAsTheScanDoes() {
    // the same collation on the unindexed type: the index is the only difference
    for (final String type : new String[] { "KN", "KMS", "KSM", "KSD" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".s STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".t DATETIME");
    }
    database.command("sql", "CREATE INDEX ON KMS (m, s COLLATE CI) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON KSM (s COLLATE CI, m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON KSD (s COLLATE CI, t) NOTUNIQUE");
    final String[] texts = { "abc", "xyz", "ABC" };
    database.transaction(() -> {
      for (final String type : new String[] { "KN", "KMS", "KSM", "KSD" })
        for (int i = 0; i < DECIMALS.length * texts.length; i++)
          database.newVertex(type).set("id", i, "m", DECIMALS[i % DECIMALS.length], "s", texts[i / DECIMALS.length], "t",
              LocalDateTime.of(2024, 1, 1 + i, 0, 0)).save();
    });
    for (final String type : new String[] { "KMS", "KSM" })
      assertThat(sqlProfile("SELECT id FROM " + type + " WHERE m = ? AND s.toLowerCase() = 'abc'", 0.3d)).contains("FETCH FROM INDEX");
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "KN", "KMS", "KSM" })
        softly.assertThat(ids(type, "m = ? AND s.toLowerCase() = 'abc'", 0.3d)).as(type).containsExactly(0, 1, 6, 18, 19, 24);
      for (final String type : new String[] { "KMS", "KSM" })
        for (final Object bound : new Object[] { 0.3d, 0.1f, new BigDecimal("0.3") })
          for (final String where : new String[] { "m = ? AND s.toLowerCase() = 'abc'", "m = ? AND s.toLowerCase() = 'xyz'",
              "m = ? AND s.toLowerCase() > 'abc'", "m = ? AND s.toLowerCase() <= 'abc'", "m > ? AND s.toLowerCase() = 'abc'",
              "m <= ? AND s.toLowerCase() = 'abc'", "m BETWEEN 0.1 AND ? AND s.toLowerCase() = 'abc'",
              "m IN [0.3, 0.5, ?] AND s.toLowerCase() = 'abc'", "m = ? AND s.toLowerCase() IN ['abc', 'xyz']" })
            softly.assertThat(ids(type, where, bound)).as(type + " " + where + " " + bound).isEqualTo(ids("KN", where, bound));
      // a numeric string bound of the DATETIME is checked on the entries too
      final String day10 = Long.toString(Date.from(LocalDateTime.of(2024, 1, 10, 0, 0).toInstant(ZoneOffset.UTC)).getTime());
      for (final String where : new String[] { "s.toLowerCase() = 'abc' AND t > ?", "s.toLowerCase() = 'abc' AND t <= ?" })
        softly.assertThat(ids("KSD", where, day10)).as(where).isEqualTo(ids("KN", where, day10)).isNotEmpty();
      // the index folds the bound too, on the seek and on the check of its entries
      softly.assertThat(ids("KMS", "m = ? AND s = 'ABC'", 0.3d)).as("folded, DECIMAL first").isEqualTo(ids("KSM", "s = 'ABC' AND m = ?", 0.3d));
      softly.assertThat(ids("KMS", "m = ? AND s = 'ABC'", 0.3d)).as("folded").containsAll(ids("KMS", "m = ? AND s = 'ABC'", new BigDecimal("0.3")))
          .contains(18, 24);
      softly.assertThat(ids("KSD", "s = 'ABC' AND t > ?", day10)).as("folded, DATETIME")
          .isEqualTo(ids("KSD", "s = 'ABC' AND t > ?", LocalDateTime.of(2024, 1, 10, 0, 0))).isNotEmpty();
    });
  }

  // Regression: #15882
  @Test
  void theEntriesOfTheRunningTransactionAreCheckedAsTheCommittedOnes() {
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.l LIST OF DECIMAL");
    database.command("sql", "CREATE PROPERTY U.s STRING");
    database.command("sql", "CREATE INDEX ON U (l BY ITEM, s COLLATE CI) NOTUNIQUE");
    database.transaction(() -> {
      database.newVertex("U").set("id", 1, "l", List.of(new BigDecimal("0.30000000000000001")), "s", "ABC").save();
      database.newVertex("U").set("id", 2, "l", List.of(new BigDecimal("0.3")), "s", "xyz").save();
      assertThat(ids("U", "l CONTAINS 0.3 AND s.toLowerCase() = 'abc'")).containsExactly(1);
      database.newVertex("U").set("id", 3, "l", List.of(new BigDecimal("0.3")), "s", "Abc").save();
      assertThat(ids("U", "l CONTAINS 0.3 AND s.toLowerCase() = 'abc'")).containsExactly(1, 3);
    });
    assertThat(ids("U", "l CONTAINS 0.3 AND s.toLowerCase() = 'abc'")).containsExactly(1, 3);
  }

  // Regression: #15882
  @Test
  void anOrderedCompositeIndexByItemChecksEverySlot() {
    for (final String type : new String[] { "PN", "PI" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON PI (l BY ITEM, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "PN", "PI" })
        for (int i = 0; i < DECIMALS.length * 2; i++)
          database.newVertex(type).set("id", i, "l", List.of(DECIMALS[i % DECIMALS.length], new BigDecimal("8")), "j", i % 3).save();
    });
    assertThat(sqlProfile("SELECT id FROM PI WHERE l CONTAINS ? AND j = 1", 0.3d)).contains("FETCH FROM INDEX");
    SoftAssertions.assertSoftly(softly -> {
      softly.assertThat(ids("PN", "l CONTAINS 0.3 AND j = 1")).containsExactly(1, 10);
      for (final Object bound : new Object[] { 0.3d, new BigDecimal("0.3") })
        for (final String where : new String[] { "l CONTAINS ?", "l CONTAINS ? AND j = 1", "l CONTAINS ? AND j > 0", "l CONTAINS ? AND j < 2",
            "l CONTAINS ? AND j BETWEEN 1 AND 2", "l CONTAINS ? AND j IN [0, 1]", "l CONTAINS ? AND j > 0.5 AND j < 1.5" })
          softly.assertThat(ids("PI", where, bound)).as(where + " " + bound).isEqualTo(ids("PN", where, bound));
    });
  }

  // Regression: #15882
  @Test
  void anIndexByItemOfDoublesAnswersForTheBoundNotForTheKeyItRoundsTo() {
    for (final String type : new String[] { "DN", "DI", "DH" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF DOUBLE");
    }
    database.command("sql", "CREATE INDEX ON DI (l BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON DH (l BY ITEM) NOTUNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : new String[] { "DN", "DI", "DH" }) {
        database.newVertex(type).set("id", 1, "l", List.of(0.3d, 8d)).save();
        database.newVertex(type).set("id", 2, "l", List.of(0.5d, 9007199254740992d)).save();
      }
    });
    // both narrow to 0.3: "=" calls the one of 17 digits equal to it, not the longer one. 2^53 + 1 is no double
    final BigDecimal equal = new BigDecimal("0.30000000000000001");
    final BigDecimal different = new BigDecimal("0.300000000000000010001");
    SoftAssertions.assertSoftly(softly -> {
      for (final String type : new String[] { "DN", "DI", "DH" }) {
        softly.assertThat(ids(type, "l CONTAINS ?", equal)).as(type + " equal").containsExactly(1);
        softly.assertThat(ids(type, "l CONTAINS ?", different)).as(type + " different").isEmpty();
        softly.assertThat(ids(type, "l CONTAINSANY ?", List.of(different, equal))).as(type + " any").containsExactly(1);
        softly.assertThat(ids(type, "l CONTAINSANY ?", List.of(equal, different))).as(type + " any, reversed").containsExactly(1);
        softly.assertThat(ids(type, "l CONTAINS ?", 9007199254740993L)).as(type + " long").isEmpty();
        softly.assertThat(ids(type, "l CONTAINS ?", 9007199254740992L)).as(type + " exact long").containsExactly(2);
      }
    });
  }

  // Regression: #15882
  @Test
  void aSortTheIndexCoversIsKeptWhenTheEqualityReadsSeveralDecimals() {
    for (final String type : new String[] { "OI", "OL" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".l LIST OF STRING");
    }
    database.command("sql", "CREATE INDEX ON OI (m, j) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON OL (m, l BY ITEM) NOTUNIQUE");
    final BigDecimal low = new BigDecimal("0.3");
    final BigDecimal high = new BigDecimal("0.30000000000000001");
    database.transaction(() -> {
      for (final String type : new String[] { "OI", "OL" }) {
        database.newVertex(type).set("id", 1, "m", low, "j", 2, "l", List.of("b")).save();
        database.newVertex(type).set("id", 2, "m", high, "j", 1, "l", List.of("a")).save();
        database.newVertex(type).set("id", 3, "m", low, "j", 4, "l", List.of("a")).save();
        database.newVertex(type).set("id", 4, "m", high, "j", 3, "l", List.of("b")).save();
      }
    });
    // one statement text: the plan of one bound must not be reused for the other
    final String byNext = "SELECT j AS v FROM OI WHERE m = ? ORDER BY j";
    assertThat(values(byNext, low)).containsExactly(2, 4);
    assertThat(values(byNext, 0.3d)).containsExactly(1, 2, 3, 4);
    assertThat(values(byNext + " LIMIT 2", 0.3d)).containsExactly(1, 2);
    assertThat(values("SELECT j AS v FROM OI WHERE m = 0.3 ORDER BY j DESC LIMIT 2")).containsExactly(4, 3);
    assertThat(values(byNext, low)).containsExactly(2, 4);
    assertThat(sqlProfile(byNext, low)).doesNotContain("ORDER BY");
    assertThat(sqlProfile(byNext, 0.3d)).contains("ORDER BY");

    assertThat(values("SELECT m AS v FROM OL WHERE m = ? AND l CONTAINSANY ['a', 'b'] ORDER BY m LIMIT 2", 0.3d)).containsExactly(low, low);
    assertThat(values("SELECT m AS v FROM OI WHERE m = ? AND j IN [1, 2, 3, 4] ORDER BY m LIMIT 2", 0.3d)).containsExactly(low, low);
  }

  // Regression: #15882
  @Test
  void aSeekThatRejectsEveryEntryStopsAtTheDeadline() {
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.l LIST OF DECIMAL");
    database.command("sql", "CREATE INDEX ON Q (l BY ITEM) NOTUNIQUE");
    // narrows to 0.3 but has more than 17 digits: read around 0.3 and not equal to it
    final BigDecimal rejected = new BigDecimal("0.300000000000000010001");
    database.transaction(() -> {
      for (int i = 0; i < 3_000; i++)
        database.newVertex("Q").set("id", i, "l", List.of(rejected)).save();
    });
    assertThat(ids("Q", "l CONTAINS 0.3")).isEmpty();

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final ContainsCondition contains = new ContainsCondition();
    contains.left = new Expression(new Identifier("l"));
    contains.right = new ValueExpression(0.3d);
    final AndBlock key = new AndBlock();
    key.getSubBlocks().add(contains);
    final RangeIndex index = (RangeIndex) database.getSchema().getIndexByName("Q[lbyitem]");
    context.setCommandDeadline(System.currentTimeMillis() - 1, "the test");
    assertThatThrownBy(() -> new FetchFromIndexStep(index, key, null, context).syncPull(context, 10).hasNext())
        .isInstanceOf(TimeoutException.class);
  }

  private List<Object> values(final String query, final Object... parameters) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query, parameters)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("v"));
    }
    return values;
  }

  private int affected(final String command, final Object... parameters) {
    try (final ResultSet rs = database.command("sql", command, parameters)) {
      return rs.next().<Number>getProperty("count").intValue();
    }
  }

  private String sqlProfile(final String query, final Object... parameters) {
    try (final ResultSet rs = database.command("sql", "PROFILE " + query, parameters)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** The rows of {@link #DECIMALS} in a type with no index (HN) and under hash indexes, of one column and with the DECIMAL first or last. */
  private void createHashTypes() {
    final List<String> types = new ArrayList<>(List.of(HASH_TYPES));
    types.add("HN");
    for (final String type : types) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON HM (m) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HU (m) UNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HMJ (m, j) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON HJM (j, m) UNIQUE_HASH");
    database.transaction(() -> {
      for (final String type : types)
        for (int i = 0; i < DECIMALS.length; i++)
          database.newVertex(type).set("id", i + 1, "m", DECIMALS[i], "j", i % 2).save();
    });
  }

  private String cypherProfile(final String query, final Object... parameters) {
    final Map<String, Object> params = new HashMap<>();
    for (int i = 0; i + 1 < parameters.length; i += 2)
      params.put((String) parameters[i], parameters[i + 1]);
    try (final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + query, params)) {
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
    try (final ResultSet rs = LegacySteps.queryAsMarked(database, query, params)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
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
