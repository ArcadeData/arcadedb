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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Several indexed properties of one type bounded by a range (issue #16336): the range with the fewest entries is read, whatever the
 * order the WHERE writes them in and whatever bounds the cached plan was made for.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SQLCompetingRangesTest extends TestHelper {
  private static final int SIZE = 10_000;

  @Override
  protected void beginTest() {
    final VertexType type = database.getSchema().buildVertexType().withName("N").withTotalBuckets(3).create();
    for (final String property : List.of("x", "y", "g", "z"))
      type.createProperty(property, Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < SIZE; i++)
        database.newVertex("N").set("x", i).set("y", y(i)).set("g", i % 2).set("z", 0).save();
    });
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "x");
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "y");
  }

  @Test
  void theNarrowestRangeIsReadWhateverTheOrder() {
    for (final String where : List.of("x >= 1000 AND y >= 9980", "y >= 9980 AND x >= 1000", "9980 <= y AND x >= 1000",
        "x BETWEEN 1000 AND 20000 AND y BETWEEN 9980 AND 20000", "x > 999 AND x < 20000 AND y > 9979 AND y < 20000"))
      assertReads(where, Map.of(), "y", i -> i >= 1000 && y(i) >= 9980);
    for (final String where : List.of("x >= 9980 AND y >= 1000", "y >= 1000 AND x >= 9980", "y > 999 AND y < 20000 AND x BETWEEN 9980 AND 20000"))
      assertReads(where, Map.of(), "x", i -> i >= 9980 && y(i) >= 1000);
  }

  @Test
  void theChoiceFollowsTheBoundsOfEachExecutionOfACachedPlan() {
    final String query = "SELECT x FROM N WHERE x >= :x AND y >= :y";
    final Map<String, Object> narrowX = Map.of("x", 9990, "y", 100);
    final Map<String, Object> narrowY = Map.of("x", 100, "y", 9990);
    for (int i = 0; i < 2; i++) {
      assertThat(indexRead(query, narrowX)).isEqualTo("N[x]");
      assertThat(values(query, narrowX)).isEqualTo(expected(n -> n >= 9990 && y(n) >= 100));
      assertThat(indexRead(query, narrowY)).isEqualTo("N[y]");
      assertThat(values(query, narrowY)).isEqualTo(expected(n -> n >= 100 && y(n) >= 9990));
    }
  }

  @Test
  void statementsThatDifferInTheirLiteralsDoNotShareTheChoice() {
    assertThat(indexRead("SELECT x FROM N WHERE x >= 9990 AND y >= 100", Map.of())).isEqualTo("N[x]");
    assertThat(indexRead("SELECT x FROM N WHERE x >= 100 AND y >= 9990", Map.of())).isEqualTo("N[y]");
    assertThat(indexRead("SELECT x FROM N WHERE x >= 9991 AND y >= 101", Map.of())).isEqualTo("N[x]");
  }

  @Test
  void aChoiceThatStillHoldsKeepsThePlanInTheCache() {
    final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
    final String query = "SELECT x FROM N WHERE x >= :x AND y >= :y";
    values(query, Map.of("x", 9990, "y", 100));
    final long puts = cache.getPutCount();
    final long hits = cache.getHitCount();
    // 9 and 60 entries: planning again would cost more than the 51 entries it spares
    for (final int y : new int[] { 200, 5000, 9991, 9940 })
      values(query, Map.of("x", 9940, "y", y));
    assertThat(cache.getPutCount()).isEqualTo(puts);
    assertThat(cache.getHitCount()).isEqualTo(hits + 4);

    values(query, Map.of("x", 100, "y", 9990));
    assertThat(cache.getPutCount()).isEqualTo(puts + 1);
    assertThat(cache.getHitCount()).isEqualTo(hits + 4);
  }

  @Test
  void aLimitAndAnAggregationReadTheNarrowestRange() {
    assertThat(explain("SELECT x FROM N WHERE x >= 1000 AND y >= 9980 LIMIT 5", Map.of())).contains("FETCH FROM INDEX N[y]");
    assertThat(explain("SELECT count(*) AS x FROM N WHERE x >= 1000 AND y >= 9980", Map.of())).contains("FETCH FROM INDEX N[y]");
    assertThat(values("SELECT count(*) AS x FROM N WHERE x >= 1000 AND y >= 9980", Map.of())).containsExactly(
        expected(i -> i >= 1000 && y(i) >= 9980).size());
  }

  @Test
  void anIndexThatServesTheOrderIsKept() {
    // whichever index the type lists first, the order of one of the two is served by it: that statement keeps its index
    int kept = 0;
    for (final String property : List.of("x", "y")) {
      final String other = property.equals("x") ? "y" : "x";
      final String plan = explain("SELECT x FROM N WHERE " + property + " >= 1000 AND " + other + " >= 9980 ORDER BY " + property, Map.of());
      if (plan.contains("FETCH FROM INDEX N[" + property + "]")) {
        ++kept;
        assertThat(plan).doesNotContain("ORDER BY").doesNotContain("narrowest range");
      } else
        assertThat(plan).contains("FETCH FROM INDEX N[" + other + "]").contains("ORDER BY");
    }
    assertThat(kept).isEqualTo(1);
  }

  @Test
  void aBoundNoKeyEqualsAndANullBoundMatchAsWithoutTheIndex() {
    final String query = "SELECT x FROM N WHERE x >= :x AND y >= :y";
    assertThat(values(query, Map.of("x", 100.5, "y", 9989.5))).isEqualTo(expected(i -> i >= 101 && y(i) >= 9990));
    assertThat(indexRead(query, Map.of("x", 100.5, "y", 9989.5))).isEqualTo("N[y]");
    final Map<String, Object> nullBound = new HashMap<>();
    nullBound.put("x", null);
    nullBound.put("y", 100);
    assertThat(values(query, nullBound)).isEmpty();
    // the plan of the null bound is not kept for one that selects most of the type
    assertThat(values(query, Map.of("x", 10, "y", 9990))).isEqualTo(expected(i -> i >= 10 && y(i) >= 9990));
    assertThat(indexRead(query, Map.of("x", 10, "y", 9990))).isEqualTo("N[y]");
  }

  @Test
  void aBoundKnownOnlyWhenTheStatementRunsLeavesTheChoiceToThePlanner() {
    final String query = "SELECT x FROM N LET $lo = (SELECT 9980 AS v) WHERE x >= 1000 AND y >= $lo[0].v";
    assertThat(explain(query, Map.of())).doesNotContain("narrowest range");
    assertThat(values("SELECT x FROM N WHERE x >= 1000 AND y >= (9900 + 80)", Map.of())).isEqualTo(expected(i -> i >= 1000 && y(i) >= 9980));
  }

  @Test
  void compositeIndexesCompeteOnTheRangeAfterTheirEqualities() {
    database.command("sql", "CREATE INDEX ON N (g, x) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON N (g, y) NOTUNIQUE");
    assertReads("g = 1 AND x >= 1000 AND y >= 9980", Map.of(), "g,y", i -> i % 2 == 1 && i >= 1000 && y(i) >= 9980);
    assertReads("g = 1 AND x >= 9980 AND y >= 1000", Map.of(), "g,x", i -> i % 2 == 1 && i >= 9980 && y(i) >= 1000);
    assertReads("g = 1 AND x < 20 AND y < 9000", Map.of(), "g,x", i -> i % 2 == 1 && i < 20 && y(i) < 9000);
  }

  @Test
  void everyBranchOfAnOrReadsItsNarrowestRange() {
    final String where = "(x >= 1000 AND y >= 9980) OR (x < 20 AND y >= 1000)";
    assertThat(explain("SELECT x FROM N WHERE " + where, Map.of())).contains("FETCH FROM INDEX N[x]").contains("FETCH FROM INDEX N[y]");
    assertThat(values("SELECT x FROM N WHERE " + where, Map.of())).isEqualTo(
        expected(i -> i >= 1000 && y(i) >= 9980 || i < 20 && y(i) >= 1000));
    // two branches on the same range are merged in one search
    assertReads("(x >= 1000 AND y >= 9980 AND g = 0) OR (x >= 1000 AND y >= 9980 AND z = 0)", Map.of(), "y", i -> i >= 1000 && y(i) >= 9980);
  }

  @Test
  void aCachedPlanChecksTheChoiceOfEverySubType() {
    // the indexes are on the sub types only: the plan of the super type holds one plan for each of them
    final VertexType parent = database.getSchema().createVertexType("S");
    for (final String property : List.of("x", "y"))
      parent.createProperty(property, Type.INTEGER);
    for (final String name : List.of("S0", "S1")) {
      final VertexType type = database.getSchema().createVertexType(name);
      type.addSuperType(parent);
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "x");
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "y");
    }
    database.transaction(() -> {
      for (int i = 0; i < SIZE; i++)
        database.newVertex("S" + i % 2).set("x", i).set("y", y(i)).save();
    });

    final String query = "SELECT x FROM S WHERE x >= :x AND y >= :y";
    final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
    assertThat(explain(query, Map.of("x", 9990, "y", 100))).contains("FETCH FROM INDEX S0[x]").contains("FETCH FROM INDEX S1[x]");
    assertThat(values(query, Map.of("x", 9990, "y", 100))).isEqualTo(expected(i -> i >= 9990 && y(i) >= 100));
    final long hits = cache.getHitCount();
    assertThat(values(query, Map.of("x", 9991, "y", 100))).isEqualTo(expected(i -> i >= 9991 && y(i) >= 100));
    assertThat(cache.getHitCount()).isEqualTo(hits + 1);
    assertThat(values(query, Map.of("x", 100, "y", 9990))).isEqualTo(expected(i -> i >= 100 && y(i) >= 9990));
    assertThat(cache.getHitCount()).isEqualTo(hits + 1);
  }

  @Test
  void aSubqueryReadsItsNarrowestRange() {
    final String query = "SELECT x FROM (SELECT x FROM N WHERE x >= :x AND y >= :y)";
    assertThat(explain(query, Map.of("x", 9990, "y", 100))).contains("FETCH FROM INDEX N[x]");
    assertThat(explain(query, Map.of("x", 100, "y", 9990))).contains("FETCH FROM INDEX N[y]");
    assertThat(executedPlan(query, Map.of("x", 9990, "y", 100))).contains("FETCH FROM INDEX N[x]");
    assertThat(executedPlan(query, Map.of("x", 100, "y", 9990))).contains("FETCH FROM INDEX N[y]");
    assertThat(values(query, Map.of("x", 9990, "y", 100))).isEqualTo(expected(i -> i >= 9990 && y(i) >= 100));
    assertThat(values(query, Map.of("x", 100, "y", 9990))).isEqualTo(expected(i -> i >= 100 && y(i) >= 9990));
  }

  @Test
  void theNullKeysARangeDoesNotReadAreNotCounted() {
    // most records have no a and no b: a range with no lower bound starts past them, on a single and on a composite index
    final VertexType type = database.getSchema().createVertexType("M");
    for (final String property : List.of("x", "a", "b", "g"))
      type.createProperty(property, Type.INTEGER);
    for (final String[] properties : new String[][] { { "a" }, { "b" }, { "g", "a" }, { "g", "b" } })
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, properties, LSMTreeIndexAbstract.DEF_PAGE_SIZE,
          LSMTreeIndexAbstract.NULL_STRATEGY.INDEX, null);
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++) {
        final MutableVertex v = database.newVertex("M").set("x", i).set("g", 1);
        // a: 1,000 values and 4,000 nulls, b: 2,000 values and 3,000 nulls
        if (i < 1_000)
          v.set("a", i);
        if (i < 2_000)
          v.set("b", i);
        v.save();
      }
    });
    for (final String prefix : List.of("", "g = 1 AND ")) {
      final String key = prefix.isEmpty() ? "" : "g,";
      // 10 entries of a against 1,000 of b, then the other way round: counting the nulls would choose the other index
      final String narrowA = "SELECT x FROM M WHERE " + prefix + "a < 10 AND b >= 1000";
      final String wideA = "SELECT x FROM M WHERE " + prefix + "a < 10 AND b >= 0";
      final String narrowB = "SELECT x FROM M WHERE " + prefix + "b < 10 AND a >= 0";
      assertThat(explain(narrowA, Map.of())).contains("FETCH FROM INDEX M[" + key + "a]");
      assertThat(values(narrowA, Map.of())).isEmpty();
      assertThat(explain(wideA, Map.of())).contains("FETCH FROM INDEX M[" + key + "a]");
      assertThat(values(wideA, Map.of())).isEqualTo(expected(i -> i < 10));
      assertThat(explain(narrowB, Map.of())).contains("FETCH FROM INDEX M[" + key + "b]");
      assertThat(values(narrowB, Map.of())).isEqualTo(expected(i -> i < 10));
    }
  }

  @Test
  void matchUpdateAndDeleteReadTheNarrowestRange() {
    final String where = "x >= 1000 AND y >= 9980";
    assertThat(explain("MATCH {type: N, as: n, where: (" + where + ")} RETURN n.x AS x", Map.of())).contains("FETCH FROM INDEX N[y]");
    assertThat(values("MATCH {type: N, as: n, where: (" + where + ")} RETURN n.x AS x", Map.of())).isEqualTo(
        expected(i -> i >= 1000 && y(i) >= 9980));
    final long matching = expected(i -> i >= 1000 && y(i) >= 9980).size();
    database.transaction(() -> {
      assertThat(explain("UPDATE N SET z = 1 WHERE " + where, Map.of())).contains("FETCH FROM INDEX N[y]");
      assertThat(count(database.command("sql", "UPDATE N SET z = 1 WHERE " + where))).isEqualTo(matching);
      // moves its records along both ranges while it reads one
      assertThat(count(database.command("sql", "UPDATE N SET x = x + 20000, y = y + 20000 WHERE " + where))).isEqualTo(matching);
      assertThat(explain("DELETE FROM N WHERE x >= 1000 AND y >= 29980", Map.of())).contains("FETCH FROM INDEX N[y]");
      assertThat(count(database.command("sql", "DELETE FROM N WHERE x >= 1000 AND y >= 29980"))).isEqualTo(matching);
    });
    assertThat(values("SELECT x FROM N", Map.of())).isEqualTo(expected(i -> !(i >= 1000 && y(i) >= 9980)));
  }

  @Test
  void theChoiceLeavesNoPageInARepeatableReadTransaction() {
    final String query = "SELECT x FROM N WHERE x >= :x AND y >= :y";
    values(query, Map.of("x", 9990, "y", 100));
    database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      database.begin();
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      context.setInputParameters(new HashMap<>(Map.of("x", 9990, "y", 100)));
      final ExecutionPlanCache cache = ((DatabaseInternal) database).getExecutionPlanCache();
      final long hits = cache.getHitCount();
      assertThat(cache.get(query, context)).isNotNull();
      assertThat(cache.getHitCount()).isEqualTo(hits + 1);
      assertThat(((DatabaseInternal) database).getTransaction().holdsPages()).isFalse();
      database.rollback();
    } finally {
      database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    }
  }

  @Test
  void theOtherIndexCanBeDropped() {
    final String query = "SELECT x FROM N WHERE x >= :x AND y >= :y";
    values(query, Map.of("x", 100, "y", 9990));
    database.command("sql", "DROP INDEX `N[y]`");
    assertThat(values(query, Map.of("x", 100, "y", 9990))).isEqualTo(expected(i -> i >= 100 && y(i) >= 9990));
    assertThat(explain(query, Map.of("x", 100, "y", 9990))).contains("FETCH FROM INDEX N[x]").doesNotContain("narrowest range");
  }

  private void assertReads(final String where, final Map<String, Object> params, final String properties, final IntPredicate rows) {
    final String query = "SELECT x FROM N WHERE " + where;
    assertThat(explain(query, params)).as(where).contains("FETCH FROM INDEX N[" + properties + "]").contains("narrowest range among");
    assertThat(values(query, params)).as(where).isEqualTo(expected(rows));
  }

  /** The index an execution of the statement reads, the plan taken from the cache when it holds one. */
  private String indexRead(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", query, new HashMap<>(params))) {
      return ((FetchFromIndexStep) rs.getExecutionPlan().get().getSteps().getFirst()).indexName;
    }
  }

  private String explain(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.command("sql", "EXPLAIN " + query, new HashMap<>(params))) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  /** The plan of an execution that is not profiled, the only kind the plan cache serves. */
  private String executedPlan(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", query, new HashMap<>(params))) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private TreeSet<Integer> values(final String query, final Map<String, Object> params) {
    final TreeSet<Integer> values = new TreeSet<>();
    try (final ResultSet rs = database.query("sql", query, new HashMap<>(params))) {
      while (rs.hasNext())
        assertThat(values.add(rs.next().<Number>getProperty("x").intValue())).isTrue();
    }
    return values;
  }

  private static long count(final ResultSet rs) {
    try (rs) {
      return rs.next().<Number>getProperty("count").longValue();
    }
  }

  private static TreeSet<Integer> expected(final IntPredicate rows) {
    final TreeSet<Integer> values = new TreeSet<>();
    IntStream.range(0, SIZE).filter(rows).forEach(values::add);
    return values;
  }

  private static int y(final int i) {
    return (i * 7919) % SIZE;
  }
}
