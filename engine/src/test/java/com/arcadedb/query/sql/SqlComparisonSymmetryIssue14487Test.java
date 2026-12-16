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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14487: the SQL comparison operators converted the right operand to the class of the left one, so the answer depended on the
 * side a value stood on ({@code true = 12} was true and {@code 12 = true} false, {@code '12' = 12.0} false and {@code 12.0 = '12'} true,
 * {@code '7' < 12} compared as text and {@code 12 > '7'} as numbers), and {@code IN} / {@code CONTAINS} followed rules of their own.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SqlComparisonSymmetryIssue14487Test extends TestHelper {
  private static final String[] LITERALS = { "1", "0", "12", "12.0", "2.5", "-3", "true", "false", "'12'", "'7'", "''", "'abc'", "'12.0'",
      "'true'", "'1'", "date('2020-01-01', 'yyyy-MM-dd')", "'2020-01-01'", "[1]", "[true]", "{'a': 1}", "null" };

  private static final String[][] MIRRORED = { { "=", "=" }, { "<>", "<>" }, { "<", ">" }, { "<=", ">=" }, { ">", "<" }, { ">=", "<=" } };

  /** {@code a op b} and {@code b mirrored(op) a} agree on every pair of literals of mixed types: 2,646 pairs, 460 disagreed. */
  @Test
  void everyOperatorAgreesWithItsMirror() {
    final List<String> disagreements = new ArrayList<>();
    for (final String a : LITERALS)
      for (final String b : LITERALS)
        for (final String[] op : MIRRORED) {
          final Result row = row("SELECT (" + a + " " + op[0] + " " + b + ") AS x, (" + b + " " + op[1] + " " + a + ") AS y");
          if (!Objects.equals(row.getProperty("x"), row.getProperty("y")))
            disagreements.add(a + " " + op[0] + " " + b + " = " + row.getProperty("x") + ", " + b + " " + op[1] + " " + a + " = " + row.getProperty("y"));
        }
    assertThat(disagreements).isEmpty();
  }

  /** The rows of the issue: a boolean equals no number, a text is read as the number it is compared with on either side. */
  @Test
  void theIssueRowsAgree() {
    final Result row = row("SELECT (true = 12) AS a, (12 = true) AS b, (true = 2.5) AS c, (2.5 = true) AS d, ('12' = 12.0) AS e, "
        + "(12.0 = '12') AS f, ('12' < 7) AS g, (7 > '12') AS h, ('7' < 12) AS i, (12 > '7') AS j, (12.0 <= '12') AS k, ('12' >= 12.0) AS l");
    assertThat(row.<Boolean>getProperty("a")).isFalse();
    assertThat(row.<Boolean>getProperty("b")).isFalse();
    assertThat(row.<Boolean>getProperty("c")).isFalse();
    assertThat(row.<Boolean>getProperty("d")).isFalse();
    assertThat(row.<Boolean>getProperty("e")).isTrue();
    assertThat(row.<Boolean>getProperty("f")).isTrue();
    assertThat(row.<Boolean>getProperty("g")).isFalse();
    assertThat(row.<Boolean>getProperty("h")).isFalse();
    assertThat(row.<Boolean>getProperty("i")).isTrue();
    assertThat(row.<Boolean>getProperty("j")).isTrue();
    assertThat(row.<Boolean>getProperty("k")).isTrue();
    assertThat(row.<Boolean>getProperty("l")).isTrue();
  }

  /** An empty text is no number: {@code 0 = ''} was true while {@code '' = 0} was false. */
  @Test
  void anEmptyTextIsNoNumber() {
    final Result row = row("SELECT (0 = '') AS a, ('' = 0) AS b, (0 <> '') AS c, (0 <= '') AS d, ('' >= 0) AS e, (0 IN ['']) AS f");
    assertThat(row.<Boolean>getProperty("a")).isFalse();
    assertThat(row.<Boolean>getProperty("b")).isFalse();
    assertThat(row.<Boolean>getProperty("c")).isTrue();
    assertThat(row.<Boolean>getProperty("d")).isFalse();
    assertThat(row.<Boolean>getProperty("e")).isFalse();
    assertThat(row.<Boolean>getProperty("f")).isFalse();
  }

  /**
   * {@code IN} and {@code NOT IN} of a value in a one-element list answer what {@code =} answers on every pair of the issue. {@code CONTAINS}
   * and {@code CONTAINSANY} read the operand as the elements of the collection, as a {@code LIST OF} property reads it (#8890): they agree
   * with {@code =} except where the element is a text and the operand a number, which is then compared as text.
   */
  @Test
  void membershipAgreesWithEquality() {
    final String[][] pairs = { { "1", "true" }, { "true", "1" }, { "12.0", "'12'" }, { "'12'", "12.0" }, { "[1]", "true" }, { "0", "''" },
        { "'7'", "7" }, { "7", "'7'" }, { "2.5", "'2.5'" }, { "1", "[1]" }, { "true", "'true'" } };
    for (final String[] pair : pairs) {
      final String a = pair[0], b = pair[1];
      final Result row = row("SELECT (" + a + " = " + b + ") AS eq, (" + a + " IN [" + b + "]) AS inList, ([" + b + "] CONTAINS " + a
          + ") AS contains, ([" + b + "] CONTAINSANY [" + a + "]) AS anyOf, (" + a + " NOT IN [" + b + "]) AS notIn");
      final boolean equal = row.<Boolean>getProperty("eq");
      assertThat(row.<Boolean>getProperty("inList")).as(a + " IN [" + b + "]").isEqualTo(equal);
      assertThat(row.<Boolean>getProperty("notIn")).as(a + " NOT IN [" + b + "]").isEqualTo(!equal);
      // a nested list is an element of its own kind for CONTAINS (#11730), so the scalar is never looked for inside it
      final boolean textElementAgainstANumber = b.startsWith("'") && !a.startsWith("'") && !a.equals("true");
      if (!textElementAgainstANumber && !b.startsWith("[")) {
        assertThat(row.<Boolean>getProperty("contains")).as("[" + b + "] CONTAINS " + a).isEqualTo(equal);
        assertThat(row.<Boolean>getProperty("anyOf")).as("[" + b + "] CONTAINSANY [" + a + "]").isEqualTo(equal);
      }
    }
    // the element rule of CONTAINS: the number is read as the text the list holds
    final Result row = row("SELECT (['12'] CONTAINS 12.0) AS a, ([12.0] CONTAINS '12') AS b, (['12'] CONTAINS 12) AS c");
    assertThat(row.<Boolean>getProperty("a")).isFalse();
    assertThat(row.<Boolean>getProperty("b")).isTrue();
    assertThat(row.<Boolean>getProperty("c")).isTrue();
  }

  /** The WHERE of the issue: a record holding {@code true} matched {@code v = 99}, {@code v = 12} and {@code 99 = v}. */
  @Test
  void aBooleanPropertyMatchesNoNumber() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE BB");
      database.command("sql", "INSERT INTO BB SET k = 1, v = true");
      database.command("sql", "INSERT INTO BB SET k = 2, v = 12");
      database.command("sql", "INSERT INTO BB SET k = 3, s = '7', n = 7");
    });
    assertThat(keys("SELECT k FROM BB WHERE v = 99")).isEmpty();
    assertThat(keys("SELECT k FROM BB WHERE 99 = v")).isEmpty();
    assertThat(keys("SELECT k FROM BB WHERE v = 12")).containsExactly(2);
    assertThat(keys("SELECT k FROM BB WHERE 12 = v")).containsExactly(2);
    assertThat(keys("SELECT k FROM BB WHERE v = -3")).isEmpty();
    assertThat(keys("SELECT k FROM BB WHERE v = true")).containsExactly(1);
    // a property is never converted, the constant is converted to it, on whichever side the constant is written (#8913, #12921): the
    // text '7' is ordered against the text '10', the number 7 against the number 10
    assertThat(keys("SELECT k FROM BB WHERE s < 10")).isEmpty();
    assertThat(keys("SELECT k FROM BB WHERE 10 > s")).isEmpty();
    assertThat(keys("SELECT k FROM BB WHERE n < '10'")).containsExactly(3);
    assertThat(keys("SELECT k FROM BB WHERE '10' > n")).containsExactly(3);
    // two values of the record are compared by the values alone: the text against the number is read as the number, either way
    assertThat(keys("SELECT k FROM BB WHERE s = n")).containsExactly(3);
    assertThat(keys("SELECT k FROM BB WHERE n = s")).containsExactly(3);
    assertThat(keys("SELECT k FROM BB WHERE s <= n AND n >= s")).containsExactly(3);
  }

  /** An indexed property answers as the scan does: a boolean against a number, an empty text against a number (#10541). */
  @Test
  void theIndexAnswersAsTheScan() {
    database.transaction(() -> {
      for (final String type : new String[] { "Indexed", "Scanned" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".flag BOOLEAN");
        database.command("sql", "CREATE PROPERTY " + type + ".n INTEGER");
        database.command("sql", "INSERT INTO " + type + " SET k = 1, flag = true, n = 0");
        database.command("sql", "INSERT INTO " + type + " SET k = 2, flag = false, n = 1");
      }
      database.command("sql", "CREATE INDEX ON Indexed (flag) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Indexed (n) NOTUNIQUE");
    });

    for (final String where : new String[] { "flag = 1", "flag = 0", "flag IN [1]", "flag = true", "flag = 'true'", "n = ''", "n IN ['']",
        "n = 0", "n = '0'", "n = true", "n = false" }) {
      final List<Integer> scanned = keys("SELECT k FROM Scanned WHERE " + where);
      assertThat(keys("SELECT k FROM Indexed WHERE " + where)).as(where).containsExactlyInAnyOrderElementsOf(scanned);
    }
    assertThat(keys("SELECT k FROM Indexed WHERE flag = 1")).isEmpty();
    assertThat(keys("SELECT k FROM Indexed WHERE n = ''")).isEmpty();
    assertThat(keys("SELECT k FROM Indexed WHERE flag = 'true'")).containsExactly(1);
    assertThat(keys("SELECT k FROM Indexed WHERE n = '0'")).containsExactly(1);
  }

  /**
   * A constant is any operand that needs no record, not only a literal: an element of a parameter, a value of a sub-query. Against a
   * value of the record it is converted to it, as a bare parameter is.
   */
  @Test
  void anOperandThatNeedsNoRecordIsAConstant() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE C");
      database.command("sql", "INSERT INTO C SET k = 1, tags = [5], s = '07', t = '12', n = 12.0");
    });
    // a LIST property against the value of a sub-query reads it as the singleton list it holds, as against a literal
    assertThat(keys("SELECT k FROM C WHERE tags = 5")).containsExactly(1);
    assertThat(keys("SELECT k FROM C WHERE tags = (SELECT 5 AS v)[0]")).containsExactly(1);
    // a STRING property against an element of a parameter converts the element to a text, as against the bare parameter
    assertThat(keys("SELECT k FROM C WHERE s = :p", Map.of("p", 7))).isEmpty();
    assertThat(keys("SELECT k FROM C WHERE s = :p[0]", Map.of("p", List.of(7)))).isEmpty();
    assertThat(keys("SELECT k FROM C WHERE s = :p[0]", Map.of("p", List.of("07")))).containsExactly(1);
    // two values of the record, in = and in IN alike
    assertThat(keys("SELECT k FROM C WHERE t = n")).containsExactly(1);
    assertThat(keys("SELECT k FROM C WHERE t IN [n]")).containsExactly(1);
    assertThat(keys("SELECT k FROM C WHERE t NOT IN [n]")).isEmpty();
  }

  /** {@code CASE x WHEN v} answers what {@code CASE WHEN x = v} answers. */
  @Test
  void caseComparesAsEquality() {
    final Result row = row("SELECT (CASE '01' WHEN 1 THEN 1 ELSE 0 END) AS a, (CASE WHEN '01' = 1 THEN 1 ELSE 0 END) AS b, "
        + "(CASE 1 WHEN '01' THEN 1 ELSE 0 END) AS c");
    assertThat(row.<Integer>getProperty("a")).isEqualTo(row.<Integer>getProperty("b"));
    assertThat(row.<Integer>getProperty("a")).isEqualTo(row.<Integer>getProperty("c"));
  }

  /** Pairs of bound values the operators converted toward the left one, losing what the right one held. */
  @Test
  void mixedParametersAgreeWithTheirMirror() {
    final Map<String, Object> params = Map.of("i", Instant.ofEpochSecond(0, 1), "d", new Date(0), "ints", new int[] { 1 }, "doubles",
        new double[] { 1.5 }, "text", "[65]", "bytes", new byte[] { 65 }, "floats", new float[] { 0.1f }, "widened",
        new double[] { (double) 0.1f });
    final Result row = row("SELECT (:i > :d) AS a, (:d < :i) AS b, (:i = :d) AS c, (:d = :i) AS d, (:ints < :doubles) AS e, "
        + "(:doubles > :ints) AS f, (:text > :bytes) AS g, (:bytes < :text) AS h, (:floats = :widened) AS i, (:floats < :widened) AS j, "
        + "(:widened > :floats) AS l, (:floats <= :widened) AS m", params);
    // a Date holds milliseconds: the nanosecond of the Instant is kept
    assertThat(row.<Boolean>getProperty("a")).isTrue();
    assertThat(row.<Boolean>getProperty("b")).isTrue();
    assertThat(row.<Boolean>getProperty("c")).isFalse();
    assertThat(row.<Boolean>getProperty("d")).isFalse();
    // two arrays are ordered element by element, 1 < 1.5 without narrowing 1.5 to 1
    assertThat(row.<Boolean>getProperty("e")).isTrue();
    assertThat(row.<Boolean>getProperty("f")).isTrue();
    // a text that is no BINARY has no order against one
    assertThat(row.<Boolean>getProperty("g")).isFalse();
    assertThat(row.<Boolean>getProperty("h")).isFalse();
    // two sequences equal under the rule of "=" are neither below nor above each other, as two scalars are
    assertThat(row.<Boolean>getProperty("i")).isTrue();
    assertThat(row.<Boolean>getProperty("j")).isFalse();
    assertThat(row.<Boolean>getProperty("l")).isFalse();
    assertThat(row.<Boolean>getProperty("m")).isTrue();
  }

  private List<Integer> keys(final String query) {
    return keys(query, Map.of());
  }

  private List<Integer> keys(final String query, final Map<String, Object> params) {
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet resultSet = database.query("sql", query, params)) {
      while (resultSet.hasNext())
        keys.add(resultSet.next().<Number>getProperty("k").intValue());
    }
    return keys;
  }

  private Result row(final String query) {
    return row(query, Map.of());
  }

  private Result row(final String query, final Map<String, Object> params) {
    try (final ResultSet resultSet = database.query("sql", query, params)) {
      return resultSet.next();
    }
  }
}
