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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for #13849: a range on the leading property of a COMPOSITE index over properties the schema does not declare
 * was pushed into the index as it is, and answered by the lexicographic order of the keys. An index over an undeclared property
 * keys it as text, so a number is held as its decimal text: {@code 10} sorts before {@code 5}, {@code 100} before {@code 25}. A
 * single-property index drops a numeric bound from such a key (issue #5225) and lets the filter answer; the check read the key
 * type of a single-column index only, so a composite one was never asked.
 */
class CypherCompositeIndexRangeUndeclaredKeyIssue13849Test extends TestHelper {
  /** Numbers whose decimal text orders differently from the numbers: 10 < 2 and -3 < 2.5 < 7 < 10 as texts. */
  private static final double[] LEVELS = { 2, 10, 100, 7, 25, -3, 2.5 };

  @Override
  protected void beginTest() {
    // no property is declared: the keys of all three indexes are text
    database.command("opencypher", "CREATE INDEX FOR (n:Composite) ON (n.level, n.zone)");
    database.command("opencypher", "CREATE INDEX FOR (n:Single) ON (n.level)");
    database.command("opencypher", "CREATE INDEX FOR (n:Composite3) ON (n.level, n.zone, n.tag)");
    // declared INTEGER keys: the numeric order, which the range must still be pushed into
    database.command("sql", "CREATE VERTEX TYPE Typed");
    database.command("sql", "CREATE PROPERTY Typed.level INTEGER");
    database.command("sql", "CREATE PROPERTY Typed.zone STRING");
    database.command("sql", "CREATE INDEX ON Typed (level, zone) NOTUNIQUE");
    database.transaction(() -> {
      for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
        for (final double level : LEVELS)
          database.command("opencypher", "CREATE (:" + label + " {level: $level, zone: 'z', tag: 't'})",
              Map.of("level", level == Math.rint(level) ? (Object) (long) level : (Object) level));
      for (final double level : LEVELS)
        if (level == Math.rint(level))
          database.command("opencypher", "CREATE (:Typed {level: $level, zone: 'z'})", Map.of("level", (int) level));
    });
  }

  @Test
  void aLowerBoundIsTheNumericOne() {
    assertOnEveryLabel("n.level > 5", 7, 10, 25, 100);
    assertOnEveryLabel("n.level >= 7", 7, 10, 25, 100);
    assertOnEveryLabel("5 < n.level", 7, 10, 25, 100);
  }

  @Test
  void anUpperBoundIsTheNumericOne() {
    assertOnEveryLabel("n.level < 50", -3, 2, 2.5, 7, 10, 25);
    assertOnEveryLabel("n.level <= 25", -3, 2, 2.5, 7, 10, 25);
    assertOnEveryLabel("50 > n.level", -3, 2, 2.5, 7, 10, 25);
  }

  @Test
  void bothBoundsAreTheNumericOnes() {
    assertOnEveryLabel("n.level > 5 AND n.level < 50", 7, 10, 25);
    assertOnEveryLabel("n.level >= 2 AND n.level <= 10", 2, 2.5, 7, 10);
  }

  @Test
  void aBoundBeyondTheIntegerRangeKeepsEveryRow() {
    assertOnEveryLabel("n.level <= 2147483648", -3, 2, 2.5, 7, 10, 25, 100);
    assertOnEveryLabel("n.level < 1.0E10", -3, 2, 2.5, 7, 10, 25, 100);
    assertOnEveryLabel("n.level > -2147483649", -3, 2, 2.5, 7, 10, 25, 100);
  }

  @Test
  void aRangeNextToAnEqualityOnAnotherColumn() {
    assertOnEveryLabel("n.level > 5 AND n.zone = 'z'", 7, 10, 25, 100);
    assertOnEveryLabel("n.level < 50 AND n.zone = 'z' AND n.tag = 't'", -3, 2, 2.5, 7, 10, 25);
  }

  @Test
  void aBoundGivenAsAParameter() {
    for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
      assertThat(levels("MATCH (n:" + label + ") WHERE n.level > $low AND n.level < $high RETURN n.level AS level", Map.of("low", 5, "high", 50)))
          .as(label).containsExactlyInAnyOrder(7.0, 10.0, 25.0);
  }

  @Test
  void aCountOfARange() {
    for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + ") WHERE n.level > 5 RETURN count(*) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as(label).isEqualTo(4L);
      }
  }

  @Test
  void aRangeWithTheOrderOfItsRows() {
    for (final String label : List.of("Composite", "Composite3", "Single", "Plain"))
      assertThat(levels("MATCH (n:" + label + ") WHERE n.level >= 2 RETURN n.level AS level ORDER BY n.level DESC LIMIT 3", Map.of()))
          .as(label).containsExactly(100.0, 25.0, 10.0);
  }

  @Test
  void aStringBoundIsStillPushedIntoATextKey() {
    // a range of text on text keys has nothing to give up: it still goes to the index, and answers the same
    database.command("opencypher", "CREATE INDEX FOR (n:Word) ON (n.text, n.zone)");
    database.transaction(() -> {
      for (final String text : List.of("apple", "banana", "cherry", "date"))
        database.command("opencypher", "CREATE (:Word {text: $text, zone: 'z'})", Map.of("text", text));
    });
    final List<String> got = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Word) WHERE n.text > 'b' AND n.text < 'd' RETURN n.text AS text ORDER BY text")) {
      while (rs.hasNext())
        got.add(rs.next().getProperty("text"));
    }
    assertThat(got).containsExactly("banana", "cherry");
  }

  @Test
  void aDeclaredIntegerCompositeKeyStillSeeksTheRange() {
    final String query = "MATCH (n:Typed) WHERE n.level > 5 AND n.level < 50 RETURN n.level AS level ORDER BY level";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("NodeIndexRangeScan");
    }
    assertThat(levels(query, Map.of())).containsExactly(7.0, 10.0, 25.0);
  }

  @Test
  void anIntegerBoundBeyondWhatADoubleKeyHoldsIsLeftToTheFilter() {
    // 2^53 + 1 is not a double: a bound the index would round onto 2^53 answers for another bound than the exact comparison
    database.command("sql", "CREATE VERTEX TYPE Wide");
    database.command("sql", "CREATE PROPERTY Wide.level DOUBLE");
    database.command("sql", "CREATE PROPERTY Wide.zone STRING");
    database.command("sql", "CREATE INDEX ON Wide (level, zone) NOTUNIQUE");
    database.transaction(() -> {
      for (final double level : new double[] { 9007199254740992.0, 9007199254740994.0, 1.0 })
        database.command("opencypher", "CREATE (:Wide {level: $level, zone: 'z'})", Map.of("level", level));
    });
    assertThat(levels("MATCH (n:Wide) WHERE n.level > 9007199254740993 RETURN n.level AS level", Map.of())).containsExactly(9007199254740994.0);
    assertThat(levels("MATCH (n:Wide) WHERE n.level < 9007199254740993 RETURN n.level AS level ORDER BY level", Map.of()))
        .containsExactly(1.0, 9007199254740992.0);
  }

  private void assertOnEveryLabel(final String predicate, final double... expected) {
    for (final String label : List.of("Composite", "Composite3", "Single", "Plain")) {
      final List<Double> got = levels("MATCH (n:" + label + ") WHERE " + predicate + " RETURN n.level AS level", Map.of());
      got.sort(null);
      assertThat(got).as("%s WHERE %s", label, predicate).containsExactlyElementsOf(boxed(expected));
    }
  }

  private List<Double> levels(final String query, final Map<String, Object> parameters) {
    final List<Double> got = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      while (rs.hasNext())
        got.add(((Number) rs.next().getProperty("level")).doubleValue());
    }
    return got;
  }

  private static List<Double> boxed(final double... values) {
    final List<Double> boxed = new ArrayList<>();
    for (final double value : values)
      boxed.add(value);
    return boxed;
  }
}
