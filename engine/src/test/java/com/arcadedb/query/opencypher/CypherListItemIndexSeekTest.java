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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The index seek of a membership test over a LIST property indexed BY ITEM.
 */
class CypherListItemIndexSeekTest extends TestHelper {
  private static final int ROWS = 50;

  /*
   * Regression test for issue #13115: {@code $x IN n.list} and {@code ANY(x IN n.list WHERE x = $v)} over a LIST property indexed BY ITEM
   * walked every vertex of the label, where SQL {@code CONTAINS} reads the index. The seek only narrows the candidates: the WHERE still
   * runs on every record it yields, so each statement answers what it answers without the index.
   */

  // Regression: #13115
  @Test
  void aParameterMembershipSeeksTheIndex() {
    final String plan = plan("Indexed", "$a IN e.aliases", Map.of("a", "a7"));
    assertThat(plan).contains("NodeIndexSeek").contains("index=Indexed[aliasesbyitem]").doesNotContain("NodeByLabelScan");
    assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "a7"))).containsExactly(7);
  }

  // Regression: #13115
  @Test
  void aLiteralMembershipSeeksTheIndex() {
    assertThat(plan("Indexed", "'b9' IN e.aliases", Map.of())).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    assertThat(keys("Indexed", "'b9' IN e.aliases", Map.of())).containsExactly(9);
  }

  // Regression: #13115
  @Test
  void anAnyOverTheItemsSeeksTheIndex() {
    final String where = "ANY(x IN e.aliases WHERE x = $a)";
    assertThat(plan("Indexed", where, Map.of("a", "b3"))).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    assertThat(keys("Indexed", where, Map.of("a", "b3"))).containsExactly(3);
    assertThat(plan("Indexed", "ANY(x IN e.aliases WHERE $a = x)", Map.of("a", "b3"))).contains("NodeIndexSeek");
  }

  // Regression: #13115
  @Test
  void anItemSharedByEveryRecordAnswersEveryRecord() {
    assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "shared"))).hasSize(ROWS).isEqualTo(
        keys("Plain", "$a IN e.aliases", Map.of("a", "shared")));
  }

  // Regression: #13115
  @Test
  void theSameRowsWithAndWithoutTheIndex() {
    for (final String where : new String[] { "$a IN e.aliases", "$a IN e.aliases AND e.k > 5", "$a IN e.aliases AND e.k < 5",
        "ANY(x IN e.aliases WHERE x = $a)", "ANY(x IN e.aliases WHERE x = $a) AND e.k > 5" })
      for (final String a : new String[] { "a7", "shared", "missing", "A7", "" })
        assertThat(keys("Indexed", where, Map.of("a", a))).as(where + " / " + a).isEqualTo(keys("Plain", where, Map.of("a", a)));
  }

  // Regression: #13115
  @Test
  void aNumberOfAnotherJavaTypeIsConvertedAsTheScanComparesIt() {
    for (final Object a : new Object[] { 7, 7L, 7.0d, 7.5d, "7", 1007, 1007.0f, Long.MAX_VALUE, 4294967303L }) {
      assertThat(keys("Indexed", "$a IN e.numbers", Map.of("a", a))).as("IN " + a).isEqualTo(keys("Plain", "$a IN e.numbers", Map.of("a", a)));
      assertThat(keys("Indexed", "ANY(x IN e.numbers WHERE x = $a)", Map.of("a", a))).as("ANY " + a)
          .isEqualTo(keys("Plain", "ANY(x IN e.numbers WHERE x = $a)", Map.of("a", a)));
    }
    assertThat(plan("Indexed", "$a IN e.numbers", Map.of("a", 7))).contains("NodeIndexSeek");
    assertThat(keys("Indexed", "$a IN e.numbers", Map.of("a", 7.0d))).containsExactly(7);
  }

  // Regression: #13115
  @Test
  void aNullParameterMatchesNothing() {
    final Map<String, Object> params = new HashMap<>();
    params.put("a", null);
    assertThat(keys("Indexed", "$a IN e.aliases", params)).isEmpty();
    assertThat(keys("Plain", "$a IN e.aliases", params)).isEmpty();
    assertThat(keys("Indexed", "ANY(x IN e.aliases WHERE x = $a)", params)).isEqualTo(keys("Plain", "ANY(x IN e.aliases WHERE x = $a)", params));
  }

  // Regression: #13115
  @Test
  void aListParameterIsOneItemNotAListOfKeys() {
    final Map<String, Object> params = Map.of("a", List.of("a7", "b9"));
    assertThat(keys("Indexed", "$a IN e.aliases", params)).isEqualTo(keys("Plain", "$a IN e.aliases", params));
  }

  // Regression: #13115
  @Test
  void aListThatCanHoldMapsIsScannedNotSeeked() {
    // {k: 1.0} equals the stored {k: 1} in Cypher, but the index keys the items by their text: {k=1.0} is not {k=1}
    for (final String[] pair : new String[][] { { "IndexedUntyped", "PlainUntyped" }, { "IndexedMaps", "PlainMaps" } }) {
      final Map<String, Object> params = Map.of("a", Map.of("k", 1.0));
      assertThat(keys(pair[1], "$a IN e.aliases", params)).as(pair[1]).containsExactly(1);
      assertThat(keys(pair[0], "$a IN e.aliases", params)).as(pair[0]).isEqualTo(keys(pair[1], "$a IN e.aliases", params));
      assertThat(plan(pair[0], "$a IN e.aliases", params)).as(pair[0]).doesNotContain("NodeIndexSeek");
      assertThat(keys(pair[0], "ANY(x IN e.aliases WHERE x = $a)", params)).as(pair[0]).isEqualTo(
          keys(pair[1], "ANY(x IN e.aliases WHERE x = $a)", params));
      assertThat(plan(pair[0], "ANY(x IN e.aliases WHERE x = $a)", params)).as(pair[0]).doesNotContain("NodeIndexSeek");
    }
  }

  // Regression: #13115
  @Test
  void aPredicateThatIsNotAlwaysAppliedIsNotSeeked() {
    assertThat(plan("Indexed", "NOT $a IN e.aliases", Map.of("a", "a7"))).doesNotContain("NodeIndexSeek");
    assertThat(keys("Indexed", "NOT $a IN e.aliases", Map.of("a", "a7"))).isEqualTo(keys("Plain", "NOT $a IN e.aliases", Map.of("a", "a7")));
    assertThat(plan("Indexed", "$a IN e.aliases OR e.k = 3", Map.of("a", "a7"))).doesNotContain("index=Indexed[aliasesbyitem]");
    assertThat(keys("Indexed", "$a IN e.aliases OR e.k = 3", Map.of("a", "a7"))).isEqualTo(
        keys("Plain", "$a IN e.aliases OR e.k = 3", Map.of("a", "a7")));
    // an item that is not the plain equality of the variable is a filter over the items, not a lookup of one
    assertThat(plan("Indexed", "ANY(x IN e.aliases WHERE x <> $a)", Map.of("a", "a7"))).doesNotContain("NodeIndexSeek");
    assertThat(plan("Indexed", "ALL(x IN e.aliases WHERE x = $a)", Map.of("a", "a7"))).doesNotContain("NodeIndexSeek");
    assertThat(plan("Indexed", "NONE(x IN e.aliases WHERE x = $a)", Map.of("a", "a7"))).doesNotContain("NodeIndexSeek");
  }

  // Regression: #13115
  @Test
  void aWholeValueEqualityStillAnswersByWholeValue() {
    assertThat(keys("Indexed", "e.aliases = 'a7'", Map.of())).isEqualTo(keys("Plain", "e.aliases = 'a7'", Map.of()));
    assertThat(keys("Indexed", "e.aliases = ['a7', 'b7', 'shared']", Map.of())).containsExactly(7);
    assertThat(keys("Indexed", "e.aliases IN ['a7', 'b9']", Map.of())).isEqualTo(keys("Plain", "e.aliases IN ['a7', 'b9']", Map.of()));
  }

  // Regression: #13115
  @Test
  void aRecordHoldingTheItemTwiceIsAnsweredOnce() {
    database.transaction(() -> {
      for (final String type : new String[] { "Indexed", "Plain" })
        database.command("sql", "INSERT INTO " + type + " SET k = 77, aliases = ['twice', 'twice', 'once'], numbers = [5, 5]");
    });
    for (final String where : new String[] { "$a IN e.aliases", "ANY(x IN e.aliases WHERE x = $a)" }) {
      assertThat(keys("Indexed", where, Map.of("a", "twice"))).as(where).containsExactly(77).isEqualTo(
          keys("Plain", where, Map.of("a", "twice")));
      assertThat(keys("Indexed", where, Map.of("a", "once"))).as(where).containsExactly(77);
    }
    assertThat(keys("Indexed", "$a IN e.numbers", Map.of("a", 5))).containsExactly(5, 77).isEqualTo(
        keys("Plain", "$a IN e.numbers", Map.of("a", 5)));
  }

  // Regression: #13115
  @Test
  void anIndexInheritedFromASupertypeAnswersOnlyTheRecordsOfTheLabel() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Base");
      database.command("sql", "CREATE PROPERTY Base.k INTEGER");
      database.command("sql", "CREATE PROPERTY Base.aliases LIST OF STRING");
      database.command("sql", "CREATE VERTEX TYPE SubA EXTENDS Base");
      database.command("sql", "CREATE VERTEX TYPE SubB EXTENDS Base");
      database.command("sql", "CREATE INDEX ON Base (aliases BY ITEM) NOTUNIQUE");
      for (int i = 0; i < 20; i++) {
        database.command("sql", "INSERT INTO SubA SET k = " + i + ", aliases = ['x" + i + "', 'shared']");
        database.command("sql", "INSERT INTO SubB SET k = " + (100 + i) + ", aliases = ['x" + i + "', 'shared']");
      }
    });
    assertThat(plan("SubA", "$a IN e.aliases", Map.of("a", "x3"))).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    assertThat(keys("SubA", "$a IN e.aliases", Map.of("a", "x3"))).containsExactly(3);
    assertThat(keys("SubB", "$a IN e.aliases", Map.of("a", "x3"))).containsExactly(103);
    assertThat(keys("Base", "$a IN e.aliases", Map.of("a", "x3"))).containsExactly(3, 103);
    assertThat(keys("SubA", "$a IN e.aliases", Map.of("a", "shared"))).hasSize(20);
  }

  // Regression: #13115
  @Test
  void aMembershipAnchorsAPatternThatExpandsFromIt() {
    database.transaction(() -> {
      database.command("sql", "CREATE EDGE TYPE Follows");
      for (final String type : new String[] { "Indexed", "Plain" })
        database.command("sql",
            "CREATE EDGE Follows FROM (SELECT FROM " + type + " WHERE k = 7) TO (SELECT FROM " + type + " WHERE k = 8)");
    });
    for (final String type : new String[] { "Indexed", "Plain" }) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (e:" + type + ")-[:Follows]->(f:" + type + ") WHERE $a IN e.aliases RETURN f.k AS k", Map.of("a", "a7"))) {
        while (rs.hasNext())
          out.add(rs.next().getProperty("k"));
      }
      assertThat(out).as(type).containsExactly(8);
    }
    try (final ResultSet rs = database.query("opencypher",
        "EXPLAIN MATCH (e:Indexed)-[:Follows]->(f:Indexed) WHERE $a IN e.aliases RETURN f.k AS k", Map.of("a", "a7"))) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 3)).contains("NodeIndexSeek(e:Indexed)").contains("aliasesbyitem");
    }
  }

  // Regression: #13115
  @Test
  void aStatementThatWritesTheItemsItSeeksMeetsEachRecordOnce() {
    for (final String type : new String[] { "Indexed", "Plain" }) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (e:" + type + ") WHERE $a IN e.aliases SET e.aliases = e.aliases + ['added', 'added2'] RETURN count(*) AS n",
            Map.of("a", "shared"))) {
          assertThat(rs.next().<Long>getProperty("n")).as(type).isEqualTo(ROWS);
        }
      });
      assertThat(keys(type, "$a IN e.aliases", Map.of("a", "added"))).as(type).hasSize(ROWS);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (e:" + type + ") WHERE size([x IN e.aliases WHERE x = 'added']) = 1 RETURN count(*) AS n")) {
        assertThat(rs.next().<Long>getProperty("n")).as(type).isEqualTo(ROWS);
      }
    }
  }

  // Regression: #13115
  @Test
  void aDeletedRecordIsNotAnswered() {
    database.transaction(() -> database.command("sql", "DELETE FROM Indexed WHERE k = 7"));
    assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "a7"))).isEmpty();
    assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "shared"))).hasSize(ROWS - 1);
  }

  // Regression: #13115
  @Test
  void anItemAddedInTheSameTransactionIsSeen() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Indexed SET k = 99, aliases = ['fresh']");
      assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "fresh"))).containsExactly(99);
      database.command("sql", "UPDATE Indexed SET aliases = ['other'] WHERE k = 99");
      assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "fresh"))).isEmpty();
      assertThat(keys("Indexed", "$a IN e.aliases", Map.of("a", "other"))).containsExactly(99);
    });
  }

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      // The same rows in a type with the BY ITEM index and in one without: the answers must agree
      for (final String type : new String[] { "Indexed", "Plain" }) {
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".aliases LIST OF STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".numbers LIST OF INTEGER");
        for (int i = 0; i < ROWS; i++)
          database.command("sql",
              "INSERT INTO " + type + " SET k = " + i + ", aliases = ['a" + i + "', 'b" + i + "', 'shared'], numbers = [" + i + ", "
                  + (i + 1000) + "]");
      }
      database.command("sql", "CREATE INDEX ON Indexed (aliases BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Indexed (numbers BY ITEM) NOTUNIQUE");

      // Lists that can hold maps keep a nested item under the text of the item, which Cypher equality does not follow:
      // {k: 1.0} equals the stored {k: 1}, the keys {k=1.0} and {k=1} differ. They stay on the scan
      for (final String[] type : new String[][] { { "IndexedUntyped", "LIST" }, { "PlainUntyped", "LIST" },
          { "IndexedMaps", "LIST OF MAP" }, { "PlainMaps", "LIST OF MAP" } }) {
        database.command("sql", "CREATE VERTEX TYPE " + type[0]);
        database.command("sql", "CREATE PROPERTY " + type[0] + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + type[0] + ".aliases " + type[1]);
        for (int i = 0; i < 5; i++)
          database.command("sql", "INSERT INTO " + type[0] + " SET k = " + i + ", aliases = [{'k': " + i + "}, {'k': 100}]");
      }
      database.command("sql", "CREATE INDEX ON IndexedUntyped (aliases BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON IndexedMaps (aliases BY ITEM) NOTUNIQUE");
    });
  }

  private List<Object> keys(final String type, final String where, final Map<String, Object> params) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (e:" + type + ") WHERE " + where + " RETURN e.k AS k", params)) {
      while (rs.hasNext())
        out.add(rs.next().getProperty("k"));
    }
    out.sort(null);
    return out;
  }

  private String plan(final String type, final String where, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (e:" + type + ") WHERE " + where + " RETURN e", params)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 3);
    }
  }
}
