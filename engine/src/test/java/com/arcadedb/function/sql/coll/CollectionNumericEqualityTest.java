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
package com.arcadedb.function.sql.coll;

import com.arcadedb.TestHelper;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for numbers as items of a collection: the set functions, remove(), removeAll(), asSet() and UPDATE ... REMOVE
 * compare numbers by value, as every SQL comparison does, so a Long written by openCypher and an Integer written by SQL are one
 * item, while two DECIMAL values that one double stands for stay two.
 */
class CollectionNumericEqualityTest extends TestHelper {
  /*
   * Regression tests for #11908, which groups:
   * <ul>
   *   <li>#11772: {@code set()}, {@code intersect()}, {@code difference()}, {@code symmetricDifference()} (and openCypher
   *   {@code count(DISTINCT)} / {@code collect(DISTINCT)}) merged two DECIMAL values one double stands for;</li>
   *   <li>#11774: {@code remove()}, {@code removeAll()}, {@code UPDATE ... REMOVE l = v} and {@code asSet()} compared numbers with
   *   Java {@code equals()}, so a list written by openCypher (Long items) kept the item an SQL integer names.</li>
   * </ul>
   */
  private static final BigDecimal TWO_53_PLUS_1 = new BigDecimal("9007199254740993");

  private static final BigDecimal TWO_53        = new BigDecimal("9007199254740992");

  @Nested
  class ExactDecimalKey {
    // Regression: #11908
    @Test
    void decimalsOneDoubleStandsForAreTwoKeys() {
      assertThat(DistinctNumericKey.canonicalize(TWO_53_PLUS_1)).isNotEqualTo(DistinctNumericKey.canonicalize(TWO_53));
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("0.1")))
          .isNotEqualTo(DistinctNumericKey.canonicalize(new BigDecimal("0.10000000000000000001")));
      assertThat(DistinctNumericKey.canonicalize(new BigInteger("9007199254740993")))
          .isEqualTo(DistinctNumericKey.canonicalize(TWO_53_PLUS_1));
    }

    // Regression: #11908
    @Test
    void decimalsStillShareTheKeyOfTheEqualNumberOfAnotherClass() {
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("2.00"))).isEqualTo(DistinctNumericKey.canonicalize(2));
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("2"))).isEqualTo(DistinctNumericKey.canonicalize(2.0d));
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("0.1"))).isEqualTo(DistinctNumericKey.canonicalize(0.1d));
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("0.1"))).isEqualTo(DistinctNumericKey.canonicalize(0.1f));
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("1.50"))).isEqualTo(DistinctNumericKey.canonicalize(1.5d));
      assertThat(DistinctNumericKey.canonicalize(BigDecimal.valueOf(Long.MAX_VALUE))).isEqualTo(Long.MAX_VALUE);
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("0.000"))).isEqualTo(0L);
      assertThat(DistinctNumericKey.canonicalize(new BigDecimal("1E+400"))).isEqualTo(new BigDecimal("1E+400"));
    }

    // Regression: #11908
    @Test
    void setFunctionsKeepTwoDecimalsOneDoubleStandsFor() {
      database.command("sql", "CREATE DOCUMENT TYPE W");
      database.command("sql", "CREATE PROPERTY W.x DECIMAL");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO W SET x = 9007199254740993");
        database.command("sql", "INSERT INTO W SET x = 9007199254740992");
      });

      final Result row = single("SELECT set(x) AS s, count(DISTINCT x) AS cd FROM W");
      assertThat(decimals(row.getProperty("s"))).containsExactlyInAnyOrder(TWO_53_PLUS_1, TWO_53);
      assertThat(row.<Number>getProperty("cd").longValue()).isEqualTo(2L);

      final Result fns = single("SELECT difference(l, [9007199254740992]) AS d, intersect(l, [9007199254740992]) AS i, "
          + "symmetricDifference(l, [9007199254740992]) AS sd FROM (SELECT list(x) AS l FROM W)");
      assertThat(decimals(fns.getProperty("d"))).containsExactly(TWO_53_PLUS_1);
      assertThat(decimals(fns.getProperty("i"))).containsExactly(TWO_53);
      assertThat(decimals(fns.getProperty("sd"))).containsExactly(TWO_53_PLUS_1);
    }

    // Regression: #11908
    @Test
    void cypherDistinctKeepsTwoDecimalsOneDoubleStandsFor() {
      database.command("sql", "CREATE VERTEX TYPE WV");
      database.command("sql", "CREATE PROPERTY WV.x DECIMAL");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO WV SET x = 9007199254740993");
        database.command("sql", "INSERT INTO WV SET x = 9007199254740992");
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (w:WV) RETURN count(DISTINCT w.x) AS cd, collect(DISTINCT w.x) AS c")) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("cd").longValue()).isEqualTo(2L);
        assertThat(decimals(row.getProperty("c"))).containsExactlyInAnyOrder(TWO_53_PLUS_1, TWO_53);
      }
    }
  }

  @Nested
  class RemoveAndAsSet {
    private void createLists() {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:V {id: 1, l: [1, 2, 3]})");
        database.command("sql", "INSERT INTO V SET id = 2, l = [1, 2, 3]");
      });
    }

    // Regression: #11908
    @Test
    void removeAndRemoveAllFindTheItemWhicheverLanguageWroteTheList() {
      createLists();
      try (final ResultSet rs = database.query("sql", "SELECT id, l.remove(2) AS r, l.removeAll(2, 3) AS ra FROM V ORDER BY id")) {
        for (int id = 1; id <= 2; id++) {
          final Result row = rs.next();
          assertThat(longs(row.getProperty("r"))).as("id " + id).containsExactly(1L, 3L);
          assertThat(longs(row.getProperty("ra"))).as("id " + id).containsExactly(1L);
        }
      }
    }

    // Regression: #11908
    @Test
    void updateRemoveFindsTheItemWhicheverLanguageWroteTheList() {
      createLists();
      database.transaction(() -> database.command("sql", "UPDATE V REMOVE l = 2"));
      try (final ResultSet rs = database.query("sql", "SELECT id, l FROM V ORDER BY id")) {
        assertThat(longs(rs.next().getProperty("l"))).containsExactly(1L, 3L);
        assertThat(longs(rs.next().getProperty("l"))).containsExactly(1L, 3L);
      }

      database.transaction(() -> database.command("sql", "UPDATE V SET l = l.removeAll(3)"));
      try (final ResultSet rs = database.query("sql", "SELECT id, l FROM V ORDER BY id")) {
        assertThat(longs(rs.next().getProperty("l"))).containsExactly(1L);
        assertThat(longs(rs.next().getProperty("l"))).containsExactly(1L);
      }
    }

    // Regression: #11908
    @Test
    void literalsAndAsSet() {
      final Result row = single("SELECT [1, 1L, 1.0].asSet() AS a, set([1, 1L, 1.0]) AS s, [1L, 2L].remove(1) AS r, "
          + "[1L, 2L].removeAll(2) AS ra, [1, 2].remove(1L) AS r2, [1, 2, 1L, 1.0].removeAll(1) AS ra2");
      assertThat(row.<Collection<?>>getProperty("a")).hasSize(1);
      assertThat(row.<Collection<?>>getProperty("s")).hasSize(1);
      assertThat(longs(row.getProperty("r"))).containsExactly(2L);
      assertThat(longs(row.getProperty("ra"))).containsExactly(1L);
      assertThat(longs(row.getProperty("r2"))).containsExactly(2L);
      assertThat(longs(row.getProperty("ra2"))).containsExactly(2L);
    }

    // Regression: #11908
    @Test
    void removeOnlyTakesTheFirstOccurrenceAndConvertsNothingButNumbers() {
      final Result row = single("SELECT [1L, 2, 1].remove(1) AS r, ['2', 2].remove(2) AS s, ['a', null, 'b'].removeAll(null) AS n");
      assertThat(row.<List<Object>>getProperty("r")).containsExactly(2, 1);
      assertThat(row.<List<Object>>getProperty("s")).containsExactly("2");
      assertThat(row.<List<Object>>getProperty("n")).containsExactly("a", "b");
    }
  }

  private Result single(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next();
    }
  }

  private static List<Long> longs(final Object value) {
    final List<Long> result = new ArrayList<>();
    for (final Object o : (Collection<?>) value)
      result.add(((Number) o).longValue());
    return result;
  }

  private static List<BigDecimal> decimals(final Object value) {
    final List<BigDecimal> result = new ArrayList<>();
    for (final Object o : (Collection<?>) value)
      result.add(o instanceof BigDecimal bd ? bd.stripTrailingZeros() : new BigDecimal(o.toString()));
    return result;
  }

  /*
   * Regression tests for #11581: {@code set()}, {@code intersect()}, {@code difference()} and {@code symmetricDifference()}
   * kept their items in a {@code HashSet}, so {@code 1} as a {@code Long} (a list written by openCypher) and {@code 1} as an
   * {@code Integer} (a list written by SQL or a literal) were different items, while every SQL comparison calls them equal.
   */
  private void createListsOfBothLanguages() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO V SET src = 'sql', l = [1, 2]");
      database.command("opencypher", "CREATE (:V {src: 'cypher', l: [1, 2]})");
    });
  }

  // Regression: #11581
  @Test
  void inlineFunctionsOnAListWrittenByEitherLanguage() {
    createListsOfBothLanguages();
    for (final String src : new String[] { "sql", "cypher" }) {
      assertThat(longsSetFunctions("SELECT intersect(l, [1, 9]) AS v FROM V WHERE src = '" + src + "'")).as(src).containsExactly(1L);
      assertThat(longsSetFunctions("SELECT difference(l, [1]) AS v FROM V WHERE src = '" + src + "'")).as(src).containsExactly(2L);
      assertThat(longsSetFunctions("SELECT difference([1, 9], l) AS v FROM V WHERE src = '" + src + "'")).as(src).containsExactly(9L);
      assertThat(longsSetFunctions("SELECT symmetricDifference(l, [1, 9]) AS v FROM V WHERE src = '" + src + "'")).as(src)
          .containsExactlyInAnyOrder(2L, 9L);
    }
  }

  // Regression: #11581
  @Test
  void inlineSetOnAListWrittenByEitherLanguage() {
    createListsOfBothLanguages();
    for (final String src : new String[] { "sql", "cypher" }) {
      assertThat(longsSetFunctions("SELECT set(l, [1, 3]) AS v FROM V WHERE src = '" + src + "'")).as(src)
          .containsExactlyInAnyOrder(1L, 2L, 3L);
    }
  }

  // Regression: #11581
  @Test
  void aggregatesOverListsWrittenByBothLanguages() {
    createListsOfBothLanguages();
    assertThat(longsSetFunctions("SELECT set(l) AS v FROM V")).containsExactlyInAnyOrder(1L, 2L);
    assertThat(longsSetFunctions("SELECT intersect(l) AS v FROM V")).containsExactlyInAnyOrder(1L, 2L);
    assertThat(longsSetFunctions("SELECT symmetricDifference(l) AS v FROM V")).isEmpty();
  }

  // Regression: #11581
  @Test
  void theFirstValueOfEachKeyIsKept() {
    createListsOfBothLanguages();
    final Object intersection = new SQLFunctionIntersect().execute(null, null, null,
        new Object[] { List.of(1L, 2L, 1), List.of(1, 2.0) }, new BasicCommandContext());
    assertThat(items(intersection)).containsExactlyInAnyOrder(1L, 2L);

    final Object difference = new SQLFunctionDifference().execute(null, null, null,
        new Object[] { List.of(1, 2, 3), List.of(1L), 3.0 }, new BasicCommandContext());
    assertThat(items(difference)).containsExactly(2);

    final SQLFunctionSet set = new SQLFunctionSet();
    set.execute(null, null, null, new Object[] { List.of(1, 2) }, new BasicCommandContext());
    set.execute(null, null, null, new Object[] { List.of(2L, 3L) }, new BasicCommandContext());
    assertThat(items(set.getResult())).containsExactlyInAnyOrder(1, 2, 3L);

    // A single row aggregates to its own items, read in their order: the Integer 1 comes first and is the one kept
    final SQLFunctionIntersect single = new SQLFunctionIntersect();
    single.execute(null, null, null, new Object[] { List.of(1, 1.0) }, new BasicCommandContext());
    assertThat(items(single.getResult())).containsExactly(1);
  }

  // Regression: #11581
  @Test
  void nullsAndTextsStayDistinctItems() {
    createListsOfBothLanguages();
    final Object difference = new SQLFunctionDifference().execute(null, null, null,
        new Object[] { new ArrayList<>(Arrays.asList(null, "1", 1)), List.of(1L) }, new BasicCommandContext());
    assertThat(items(difference)).containsExactlyInAnyOrder(null, "1");
  }

  private static List<Object> items(final Object value) {
    return new ArrayList<>((Collection<?>) value);
  }

  private List<Long> longsSetFunctions(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      final List<Long> out = new ArrayList<>();
      for (final Object item : rs.next().<Collection<?>>getProperty("v"))
        out.add(((Number) item).longValue());
      return out;
    }
  }
}
