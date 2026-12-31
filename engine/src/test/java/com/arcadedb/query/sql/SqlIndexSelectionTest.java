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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the index the SQL planner fetches from: a UNIQUE key and an equality win over a NOTUNIQUE index
 * and a range, a comparison written value first or under NOT is still answered by the index, and an AND of two indexed
 * conditions loads only the records both indexes name.
 */
class SqlIndexSelectionTest extends TestHelper {
  /*
   * An equality (or an IN list) on the key of a UNIQUE index next to an equality on a NOTUNIQUE index fetches from the
   * UNIQUE one (issue #11963). Without recorded statistics every candidate cost the same and the first index the type
   * listed won: a NOTUNIQUE index on a property most records share, read whole to return one record.
   */
  private static final int RECORDS = 200;

  private void createUniqueKeyIndexes() {
    // Every shape is created in both orders, so the answer cannot come from the order the type happens to list its indexes in
    createType("KeyFirst", "(key) UNIQUE", "(grp) NOTUNIQUE");
    createType("GroupFirst", "(grp) NOTUNIQUE", "(key) UNIQUE");
    createType("CompositeKeyFirst", "(k1, k2) UNIQUE", "(g1, g2) NOTUNIQUE");
    createType("CompositeGroupFirst", "(g1, g2) NOTUNIQUE", "(k1, k2) UNIQUE");
    createType("WideGroupFirst", "(grp, sub) NOTUNIQUE", "(key) UNIQUE");
    createType("WideKeyFirst", "(key) UNIQUE", "(grp, sub) NOTUNIQUE");
  }

  private void createType(final String type, final String firstIndex, final String secondIndex) {
    database.command("sql", "CREATE VERTEX TYPE " + type);
    for (final String property : List.of("key", "grp", "sub", "k1", "k2", "g1", "g2"))
      database.command("sql", "CREATE PROPERTY " + type + "." + property + " STRING");
    database.command("sql", "CREATE INDEX ON " + type + " " + firstIndex);
    database.command("sql", "CREATE INDEX ON " + type + " " + secondIndex);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++) {
        // The group is shared by most records, the key by none: the unique one is the selective one
        final String group = i % 7 == 0 ? "b" : "a";
        database.newVertex(type).set("key", "k" + i).set("grp", group).set("sub", "s").set("k1", "k" + i).set("k2", "x")
            .set("g1", group).set("g2", "y").save();
      }
    });
  }

  // Regression: #11963
  @Test
  void anEqualityOnTheUniqueKeyFetchesFromTheUniqueIndex() {
    createUniqueKeyIndexes();
    for (final String type : List.of("KeyFirst", "GroupFirst"))
      assertFetchesFrom(type, "[key]", "[grp]", "SELECT key FROM " + type + " WHERE key = :key AND grp = :grp",
          Map.of("key", "k101", "grp", "a"), List.of("k101"));
  }

  // Regression: #11963
  @Test
  void anInListOnTheUniqueKeyFetchesFromTheUniqueIndex() {
    createUniqueKeyIndexes();
    for (final String type : List.of("KeyFirst", "GroupFirst"))
      assertFetchesFrom(type, "[key]", "[grp]", "SELECT key FROM " + type + " WHERE grp = :grp AND key IN :keys",
          Map.of("keys", List.of("k1", "k2", "k7"), "grp", "a"), List.of("k1", "k2"));
  }

  // Regression: #11963
  @Test
  void aWholeKeyOfACompositeUniqueIndexFetchesFromIt() {
    createUniqueKeyIndexes();
    for (final String type : List.of("CompositeKeyFirst", "CompositeGroupFirst"))
      assertFetchesFrom(type, "[k1,k2]", "[g1,g2]",
          "SELECT k1 AS key FROM " + type + " WHERE g1 = :g1 AND g2 = :g2 AND k1 = :k1 AND k2 = :k2",
          Map.of("k1", "k101", "k2", "x", "g1", "a", "g2", "y"), List.of("k101"));
  }

  // Regression: #11963
  @Test
  void anOrBranchFetchesFromTheUniqueIndexToo() {
    createUniqueKeyIndexes();
    for (final String type : List.of("KeyFirst", "GroupFirst"))
      assertFetchesFrom(type, "[key]", "[grp]",
          "SELECT key FROM " + type + " WHERE (key = :key1 AND grp = :grp) OR (key = :key2 AND grp = :grp)",
          Map.of("key1", "k101", "key2", "k102", "grp", "a"), List.of("k101", "k102"));
  }

  // Regression: #11963
  /** The preference only breaks a tie: an index covering more conditions still wins, as it did before the fix. */
  @Test
  void anIndexCoveringMoreConditionsStillWinsOverTheUniqueKey() {
    createUniqueKeyIndexes();
    for (final String type : List.of("WideKeyFirst", "WideGroupFirst"))
      assertFetchesFrom(type, "[grp,sub]", "[key]",
          "SELECT key FROM " + type + " WHERE key = :key AND grp = :grp AND sub = :sub",
          Map.of("key", "k101", "grp", "a", "sub", "s"), List.of("k101"));
  }

  private void assertFetchesFrom(final String type, final String expectedIndex, final String rejectedIndex, final String sql,
      final Map<String, Object> params, final List<String> expected) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      final List<String> keys = rs.stream().map(r -> r.<String>getProperty("key")).sorted().toList();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("%s plans from %s (issue #11963):%n%s", type, expectedIndex, plan)
          .contains("FETCH FROM INDEX " + type + expectedIndex)
          .doesNotContain("FETCH FROM INDEX " + type + rejectedIndex);
      assertThat(keys).isEqualTo(expected);
    }
  }

  /*
   * A comparison on an indexed property written with the value on the left ({@code 5 = id}, {@code :lo < id}) or under NOT
   * ({@code NOT (id <> 5)}, {@code NOT (id >= 3)}) is answered by the index, as the same comparison written property first is
   * (issue #12281). A range whose value has another type than the property keeps the scan: the two spellings convert in opposite
   * directions and do not select the same records.
   */
  private static final int REVERSED_RECORDS = 2_000;

  private void createReversedComparisonData() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 4");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE PROPERTY T.s STRING");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON T (s) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE DOCUMENT TYPE S EXTENDS T");
    // the same records with no index: what a scan answers, which the indexed type must answer too
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE PROPERTY U.id INTEGER");
    database.command("sql", "CREATE PROPERTY U.s STRING");
    database.transaction(() -> {
      for (int i = 0; i < REVERSED_RECORDS; i++) {
        database.newDocument(i % 7 == 6 ? "S" : "T").set("id", i).set("s", "s" + (i % 50)).set("v", i).save();
        database.newDocument("U").set("id", i).set("s", "s" + (i % 50)).set("v", i).save();
      }
      // records with no id: a comparison with null is unknown, under NOT too
      for (int i = 0; i < 5; i++) {
        database.newDocument("T").set("s", "no-id").save();
        database.newDocument("U").set("s", "no-id").save();
      }
      // texts a number reads as 9 (or does not): an equality converts the right operand to the type of the left one
      final String[] nines = { "09", "9", " 9", "+9", "9.0", "9x" };
      for (int i = 0; i < nines.length; i++) {
        database.newDocument("T").set("id", REVERSED_RECORDS + 100 + i).set("s", nines[i]).save();
        database.newDocument("U").set("id", REVERSED_RECORDS + 100 + i).set("s", nines[i]).save();
      }
    });
    database.transaction(() -> {
      database.command("sql", "DELETE FROM T WHERE id = 4 OR id = 1500");
      database.command("sql", "DELETE FROM U WHERE id = 4 OR id = 1500");
    });

    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.d DOUBLE");
    database.command("sql", "CREATE PROPERTY D.f FLOAT");
    database.command("sql", "CREATE INDEX ON D (d) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE INDEX ON D (f) NOTUNIQUE NULL_STRATEGY SKIP");
    database.command("sql", "CREATE DOCUMENT TYPE DU");
    database.command("sql", "CREATE PROPERTY DU.d DOUBLE");
    database.command("sql", "CREATE PROPERTY DU.f FLOAT");
    database.transaction(() -> {
      for (final String type : new String[] { "D", "DU" }) {
        for (int i = 0; i < 20; i++)
          database.newDocument(type).set("d", i * 0.5).set("f", i * 0.5f).save();
        // no d, no f: unknown under every comparison
        database.newDocument(type).set("name", "empty").save();
      }
    });

    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 4");
    database.command("sql", "CREATE PROPERTY V.id INTEGER");
    database.command("sql", "CREATE INDEX ON V (id) UNIQUE NULL_STRATEGY SKIP");
    database.transaction(() -> {
      for (int i = 0; i < REVERSED_RECORDS; i++)
        database.newVertex("V").set("id", i).save();
      database.newVertex("V").save();
    });
  }

  // Regression: #12281
  @Test
  void aValueOnTheLeftIsAnIndexKey() {
    createReversedComparisonData();
    assertIndexed("SELECT id FROM T WHERE 5 = id", Map.of(), id(i -> i == 5));
    assertIndexed("SELECT id FROM T WHERE :k = id", Map.of("k", 5), id(i -> i == 5));
    assertIndexed("SELECT id FROM T WHERE :lo < id", Map.of("lo", 1990), id(i -> i > 1990));
    assertIndexed("SELECT id FROM T WHERE 3 >= id", Map.of(), id(i -> i <= 3));
    assertIndexed("SELECT id FROM T WHERE 10 > id AND id > 2", Map.of(), id(i -> i > 2 && i < 10));
    assertIndexed("SELECT id FROM T WHERE id > 2 AND 10 > id", Map.of(), id(i -> i > 2 && i < 10));
    assertIndexed("SELECT id FROM T WHERE 's7' = s", Map.of(), d -> "s7".equals(d.getString("s")));
  }

  // Regression: #12281
  @Test
  void aComparisonUnderNotIsAnIndexKey() {
    createReversedComparisonData();
    assertIndexed("SELECT id FROM T WHERE NOT (id <> 5)", Map.of(), id(i -> i == 5));
    assertIndexed("SELECT id FROM T WHERE NOT (id != 5)", Map.of(), id(i -> i == 5));
    assertIndexed("SELECT id FROM T WHERE NOT (id >= 3)", Map.of(), id(i -> i < 3));
    assertIndexed("SELECT id FROM T WHERE NOT (id < 1995)", Map.of(), id(i -> i >= 1995));
    assertIndexed("SELECT id FROM T WHERE NOT (3 <= id)", Map.of(), id(i -> i < 3));
  }

  // Regression: #12281
  @Test
  void aValueOfAnotherTypeKeepsTheScan() {
    createReversedComparisonData();
    // '10' > id compares text, id < '10' numbers: not the same records, so not the index
    assertScanned("SELECT id FROM T WHERE '10' > id", Map.of());
    assertScanned("SELECT id FROM T WHERE 10 > s", Map.of());
    assertScanned("SELECT id FROM T WHERE NOT (id >= 'abc')", Map.of());
  }

  // Regression: #12281
  /**
   * {@code =} converts its right operand to the class of its left one, so it does not compare the same both ways round once the
   * two are not of one class: {@code 9 = s} reads the text "09" as 9 (a match) where the key of {@code s = 9} is the text "9" (no
   * match), and {@code '09' = id} compares the texts "09" and "9" (no match) where {@code id = '09'} reads the text as 9 (a match).
   * The index answers the property-first spelling, so only a value of the property's own kind may be turned round.
   */
  @Test
  void anEqualityWrittenValueFirstIsAnIndexKeyOnlyWhenItComparesAsThePropertyFirstOneDoes() {
    createReversedComparisonData();
    assertSameAsScan("T", "U", "id", "9 = s", Map.of(), false);
    assertSameAsScan("T", "U", "id", ":k = s", Map.of("k", 9), false);
    assertSameAsScan("T", "U", "id", "'09' = id", Map.of(), false);
    assertSameAsScan("T", "U", "id", "'9' = id", Map.of(), false);
    assertSameAsScan("T", "U", "id", ":k = id", Map.of("k", "09"), false);
    assertSameAsScan("T", "U", "id", "NOT ('09' <> id)", Map.of(), false);
    assertSameAsScan("T", "U", "id", "NOT (9 <> s)", Map.of(), false);

    // a value of the property's own kind converts nothing either way round
    assertSameAsScan("T", "U", "id", "9 = id", Map.of(), true);
    assertSameAsScan("T", "U", "id", ":k = id", Map.of("k", 9L), true);
    assertSameAsScan("T", "U", "id", "NOT (9 <> id)", Map.of(), true);
    assertSameAsScan("T", "U", "id", "'s7' = s", Map.of(), true);
    assertSameAsScan("T", "U", "id", ":k = s", Map.of("k", "09"), true);

    // the property first converts the value to its own type, in the index and in the scan alike
    assertSameAsScan("T", "U", "id", "s = 9", Map.of(), true);
    assertSameAsScan("T", "U", "id", "id = '09'", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (id <> '09')", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (s <> 9)", Map.of(), true);
  }

  // Regression: #12281
  @Test
  void aDoubleNegationIsTheConditionItself() {
    createReversedComparisonData();
    assertSameAsScan("T", "U", "id", "NOT (NOT (5 = id))", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (NOT (id = 5))", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (NOT (id < 3))", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (NOT (3 > id))", Map.of(), true);
    assertSameAsScan("T", "U", "id", "NOT (NOT (id <> 5))", Map.of(), false);
  }

  // Regression: #12281
  @Test
  void aNegationThatIsNoKeyKeepsTheScan() {
    createReversedComparisonData();
    for (final String where : new String[] { "NOT (id = 5)", "NOT (id = 5 OR id = 6)", "NOT (id > 2 AND id < 10)",
        "NOT (id <> 5 OR id < 3)", "NOT (id IN [5, 6])", "NOT (id BETWEEN 3 AND 9)" })
      assertSameAsScan("T", "U", "id", where, Map.of(), false);
  }

  // Regression: #12281
  @Test
  void aDecimalPropertyAnswersAsTheScanDoes() {
    createReversedComparisonData();
    for (final String property : new String[] { "d", "f" }) {
      for (final String where : new String[] { "2.5 > P", "NOT (P >= 2.5)", "NOT (2.5 <= P)", "2.5 = P", "NOT (P <> 2.5)", "NOT (2.5 <> P)",
          "P > 1 AND 4 > P", "3 > P", "NOT (P >= 3)", "3 = P" })
        assertSameAsScan("D", "DU", property, where.replace("P", property), Map.of(), true);
      assertSameAsScan("D", "DU", property, "2.5 > " + property + " AND NOT (" + property + " >= 4)", Map.of(), true);
      // a value that is no number is no key of a range, and the answer is the scan's
      assertSameAsScan("D", "DU", property, "'3' > " + property, Map.of(), false);
      assertSameAsScan("D", "DU", property, "NOT (" + property + " >= 'abc')", Map.of(), false);
    }
  }

  // Regression: #12281
  @Test
  void aNaNBoundAnswersAsTheScanDoes() {
    createReversedComparisonData();
    for (final String where : new String[] { "d < :v", ":v > d", "NOT (d >= :v)", "NOT (:v <= d)", ":v = d", "NOT (d <> :v)" })
      assertSameAsScan("D", "DU", "d", where, Map.of("v", Double.NaN), null);
  }

  // Regression: #12281
  /**
   * The planner reads a value it cannot answer from a record only when it is a literal or a bound parameter: any other expression
   * that needs no record (a call of a function) would be invoked once more than the statement asks for (issue #6179).
   */
  @Test
  void aValueThatIsCalledIsNotEvaluatedWhilePlanning() {
    createReversedComparisonData();
    final AtomicInteger calls = new AtomicInteger();
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().register(new SQLFunctionAbstract("counted12281") {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        calls.incrementAndGet();
        return 10;
      }

      @Override
      public String getSyntax() {
        return "counted12281()";
      }
    });
    try {
      for (final String where : new String[] { "counted12281() > id", "NOT (id >= counted12281())", "counted12281() = id",
          "NOT (counted12281() <> id)" }) {
        calls.set(0);
        // the plan alone: no row is pulled, so a call is the planner's
        try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM T WHERE " + where)) {
          final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
          assertThat(calls.get()).as("%s is called by the planner:%n%s", where, plan).isZero();
        }
      }
    } finally {
      sql.getFunctionFactory().unregister("counted12281");
    }
  }

  // Regression: #12281
  @Test
  void aParameterDecidesThePlanForItsOwnBinding() {
    createReversedComparisonData();
    final String sql = "SELECT id FROM T WHERE :v > id";
    assertScanned(sql, Map.of("v", "10"));
    assertIndexed(sql, Map.of("v", 10), id(i -> i < 10));
    assertScanned(sql, Map.of("v", "10"));
  }

  // Regression: #12281
  @Test
  void openCypherSeeksOnANegatedInequality() {
    createReversedComparisonData();
    final String cypher = "MATCH (n:V) WHERE NOT (n.id <> $k) RETURN n.id AS id";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher, Map.of("k", 5))) {
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("issue #12281:%n%s", plan).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    }
    for (final int k : new int[] { 5, 0, 1999, 2000 })
      try (final ResultSet rs = database.query("opencypher", cypher, Map.of("k", k))) {
        assertThat(rs.stream().map(r -> r.<Integer>getProperty("id")).toList()).as("k = %d", k)
            .containsExactlyElementsOf(k < REVERSED_RECORDS ? List.of(k) : List.of());
      }
  }

  // Regression: #12281
  @Test
  void openCypherSeeksOnANegatedInequalityBesideOtherConditions() {
    createReversedComparisonData();
    final String cypher = "MATCH (n:V) WHERE n.id > 2 AND NOT (n.id <> $k) RETURN n.id AS id";
    assertThat(openCypherPlan(cypher, 5)).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    for (final int k : new int[] { 5, 1, 2, 3, 2000 })
      assertThat(openCypherIds(cypher, k)).as("k = %d", k).containsExactlyElementsOf(k > 2 && k < REVERSED_RECORDS ? List.of(k) : List.of());
  }

  // Regression: #12281
  @Test
  void openCypherKeepsTheScanWhereTheNegatedInequalityIsNotTrueOfEveryRow() {
    createReversedComparisonData();
    // an OR holds where one side does, and a NOT over an equality is no key: the label scan answers them
    for (final String where : new String[] { "n.id = 3 OR NOT (n.id <> $k)", "NOT (n.id = $k)", "NOT (n.id <> $k) OR n.id < 0" }) {
      final String cypher = "MATCH (n:V) WHERE " + where + " RETURN n.id AS id";
      assertThat(openCypherPlan(cypher, 5)).as(where).contains("NodeByLabelScan").doesNotContain("NodeIndexSeek");
    }
    assertThat(openCypherIds("MATCH (n:V) WHERE n.id = 3 OR NOT (n.id <> $k) RETURN n.id AS id", 5)).containsExactlyInAnyOrder(3, 5);
    assertThat(openCypherIds("MATCH (n:V) WHERE NOT (NOT (n.id = $k)) RETURN n.id AS id", 5)).containsExactly(5);
    assertThat(openCypherIds("MATCH (n:V) WHERE NOT (n.id = $k) AND n.id < 8 RETURN n.id AS id", 5)).containsExactlyInAnyOrder(0, 1, 2, 3,
        4, 6, 7);
    assertThat(openCypherIds("MATCH (n:V) WHERE NOT (n.id <> $k) OR n.id < 0 RETURN n.id AS id", 5)).containsExactly(5);
  }

  // Regression: #12281
  /**
   * A MATCH after an UNWIND seeks per row from the same equality predicates as a MATCH of a parameter: the negated inequality has to
   * be one of them there too, or the same statement scans the label once per row. The optimizer plans it as an index nested loop
   * join (#15778); behind {@link LegacySteps#FIRST_CLAUSE} it stays on {@code MatchNodeStep}, which must read it the same way.
   */
  @Test
  @SuppressWarnings("unchecked")
  void openCypherSeeksPerRowOnANegatedInequalityOfAnUnwoundValue() {
    createReversedComparisonData();
    final Map<String, Object> params = Map.of("ks", List.of(5, 1999, 2000, 7));
    // the prefix, and what its plan shows: the optimizer, or the steps a CALL subquery in front keeps
    final String[][] routes = { { "", "OPTIMIZED MATCH" }, { LegacySteps.FIRST_CLAUSE, "MATCH NODE" } };
    for (final String[] route : routes) {
      final String equality = route[0] + "UNWIND $ks AS k MATCH (n:V) WHERE n.id = k RETURN n.id AS id";
      final String equalityProfile = profile(equality, params);
      assertThat(equalityProfile).as("the per-row lookup reads the index:%n%s", equalityProfile).contains(route[1]).contains("V[id]");
      // the condition, whether the lookup is a seek, the rows it answers
      final Object[][] cases = {
          { "NOT (n.id <> k)", true, List.of(5, 1999, 7) },
          { "NOT (n.id <> k) AND n.id > 2", true, List.of(5, 1999, 7) },
          { "NOT (n.id <> k) AND n.id > 6", true, List.of(1999, 7) },
          // not true of every row: an OR holds where its other side does
          { "NOT (n.id <> k) OR n.id = 3", false, List.of(5, 3, 1999, 3, 3, 7, 3) } };
      for (final Object[] testCase : cases) {
        final String where = (String) testCase[0];
        final String cypher = route[0] + "UNWIND $ks AS k MATCH (n:V) WHERE " + where + " RETURN n.id AS id";
        assertThat(openCypherIds(cypher, params)).as(where).containsExactlyInAnyOrderElementsOf((List<Integer>) testCase[2]);
        final String profile = profile(cypher, params);
        assertThat(profile).as("%s:%n%s", where, profile).contains(route[1]);
        if ((boolean) testCase[1])
          assertThat(profile).as("%s:%n%s", where, profile).contains("V[id]");
        else
          assertThat(profile).as("%s:%n%s", where, profile).doesNotContain("V[id]");
      }
    }
  }

  // Regression: #12281
  @Test
  void aSqlMatchNodeFilterWithTheValueOnTheLeftIsAnIndexKey() {
    createReversedComparisonData();
    for (final String where : new String[] { "id = 5", "5 = id", "NOT (id <> 5)" })
      try (final ResultSet rs = database.query("sql", "MATCH {type: V, as: a, where: (" + where + ")} RETURN a.id AS id")) {
        final List<Integer> ids = rs.stream().map(r -> r.<Integer>getProperty("id")).toList();
        final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
        assertThat(plan).as("%s (issue #12281):%n%s", where, plan).contains("FETCH FROM INDEX V[id]");
        assertThat(ids).as(where).containsExactly(5);
      }
  }

  // Regression: #12281
  @Test
  void anUpdateFindsItsRecordThroughTheIndex() {
    createReversedComparisonData();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "UPDATE T SET v = -1 WHERE 5 = id")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(1L);
      }
    });
    try (final ResultSet rs = database.query("sql", "SELECT v FROM T WHERE id = 5")) {
      assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(-1);
    }
  }

  // Regression: #12281
  @Test
  void uncommittedChangesAreSeen() {
    createReversedComparisonData();
    database.begin();
    try {
      database.newDocument("T").set("id", 4).set("s", "back").save();
      database.command("sql", "UPDATE T SET id = 99999 WHERE id = 3");
      assertIndexed("SELECT id FROM T WHERE NOT (id >= 5)", Map.of(), id(i -> i < 5));
      assertIndexed("SELECT id FROM T WHERE 4 = id", Map.of(), id(i -> i == 4));
    } finally {
      database.rollback();
    }
  }

  private void assertIndexed(final String sql, final Map<String, Object> params, final Predicate<Document> expected) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      final List<Object> ids = rs.stream().map(r -> (Object) r.getProperty("id")).toList();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("%s %s is answered by an index (issue #12281):%n%s", sql, params, plan).contains("FETCH FROM INDEX T[")
          .doesNotContain("FETCH FROM TYPE");
      assertThat(ids).as("%s %s", sql, params).containsExactlyInAnyOrderElementsOf(expected(expected));
    }
  }

  private String openCypherPlan(final String cypher, final int k) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher, Map.of("k", k))) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<Integer> openCypherIds(final String cypher, final int k) {
    return openCypherIds(cypher, Map.of("k", k));
  }

  private List<Integer> openCypherIds(final String cypher, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", cypher, params)) {
      return rs.stream().map(r -> r.<Integer>getProperty("id")).toList();
    }
  }

  private String profile(final String cypher, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + cypher, params)) {
      rs.stream().count();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private void assertScanned(final String sql, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      rs.stream().count();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("%s %s keeps the scan:%n%s", sql, params, plan).contains("FETCH FROM TYPE").doesNotContain("FETCH FROM INDEX");
    }
  }

  /**
   * The rows of {@code type} that {@code where} keeps are those a scan of {@code twin} (the same records, no index) keeps.
   *
   * @param indexed true when the plan must read an index of {@code type}, false when it must scan it, null when it may do either
   */
  private void assertSameAsScan(final String type, final String twin, final String column, final String where,
      final Map<String, Object> params, final Boolean indexed) {
    final List<Object> scanned;
    try (final ResultSet rs = database.query("sql", "SELECT " + column + " FROM " + twin + " WHERE " + where, params)) {
      scanned = rs.stream().map(r -> (Object) r.getProperty(column)).toList();
    }
    try (final ResultSet rs = database.query("sql", "SELECT " + column + " FROM " + type + " WHERE " + where, params)) {
      final List<Object> answered = rs.stream().map(r -> (Object) r.getProperty(column)).toList();
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(answered).as("%s %s answers as a scan does:%n%s", where, params, plan).containsExactlyInAnyOrderElementsOf(scanned);
      if (indexed == null)
        return;
      if (indexed)
        assertThat(plan).as("%s %s is answered by an index (issue #12281):%n%s", where, params, plan)
            .contains("FETCH FROM INDEX " + type + "[").doesNotContain("FETCH FROM TYPE");
      else
        assertThat(plan).as("%s %s keeps the scan:%n%s", where, params, plan).contains("FETCH FROM TYPE").doesNotContain("FETCH FROM INDEX");
    }
  }

  private static Predicate<Document> id(final IntPredicate test) {
    return d -> d.getInteger("id") != null && test.test(d.getInteger("id"));
  }

  /** What a scan of T and its subtype keeps with {@code filter}. */
  private List<Object> expected(final Predicate<Document> filter) {
    final List<Object> ids = new ArrayList<>();
    final Iterator<?> it = database.iterateType("T", true);
    while (it.hasNext()) {
      final Document document = ((Record) it.next()).asDocument();
      if (filter.test(document))
        ids.add(document.getInteger("id"));
    }
    return ids;
  }

  /*
   * An equality (or an IN list) on one indexed property next to a range on another indexed property fetches from the index of the
   * equality (issue #12282). Both descriptors cover one condition with a whole key and, without recorded statistics, every candidate
   * cost the same: the first index the type listed won, and an open range on it read most of the type to return a handful of records.
   */
  private static final int          EQUALITY_RANGE_RECORDS = 2_000;

  // T1 creates the index of the equality first, T2 the index of the range first: the answer cannot come from the creation order
  private static final List<String> TYPES   = List.of("T1", "T2");

  private void createEqualityRangeData() {
    for (final String type : TYPES) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 4");
      database.command("sql", "CREATE PROPERTY " + type + ".cat STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".score DOUBLE");
      final List<String> order = type.equals("T1") ? List.of("cat", "name", "score") : List.of("score", "name", "cat");
      for (final String property : order)
        database.command("sql",
            "CREATE INDEX ON " + type + " (" + property + ") " + (property.equals("name") ? "UNIQUE" : "NOTUNIQUE NULL_STRATEGY SKIP"));
      // A subtype inherits the indexes: the polymorphic query reads its records through them too
      database.command("sql", "CREATE DOCUMENT TYPE " + type + "Sub EXTENDS " + type);

      database.transaction(() -> {
        for (int i = 0; i < EQUALITY_RANGE_RECORDS; i++) {
          final String target = i % 10 == 9 ? type + "Sub" : type;
          final Object cat = i % 100 == 0 ? "rare" : i % 333 == 1 ? null : "c" + (i % 50);
          final Object score = i % 250 == 0 ? null : 2.0 + (i * 7919 % 1000) / 10.0;
          database.newDocument(target).set("cat", cat).set("name", "n" + i).set("score", score).save();
        }
      });
      // deleted records must stay out of the answer whatever index serves it
      database.transaction(() -> database.command("sql", "DELETE FROM " + type + " WHERE name = 'n300' OR name = 'n700'"));
    }
  }

  // Regression: #12282
  @Test
  void anEqualityBeatsAnOpenRange() {
    createEqualityRangeData();
    for (final String type : TYPES) {
      assertServedBy(type, "SELECT FROM " + type + " WHERE cat = 'rare' AND score > 1", Map.of(), "cat",
          d -> "rare".equals(d.getString("cat")) && greater(d, 1));
      assertServedBy(type, "SELECT FROM " + type + " WHERE score > 1 AND cat = 'rare'", Map.of(), "cat",
          d -> "rare".equals(d.getString("cat")) && greater(d, 1));
      assertServedBy(type, "SELECT FROM " + type + " WHERE cat = :cat AND score >= :min", Map.of("cat", "rare", "min", 50.0), "cat",
          d -> "rare".equals(d.getString("cat")) && d.getDouble("score") != null && d.getDouble("score") >= 50.0);
    }
  }

  // Regression: #12282
  @Test
  void anEqualityBeatsAClosedRange() {
    createEqualityRangeData();
    for (final String type : TYPES) {
      assertServedBy(type, "SELECT FROM " + type + " WHERE cat = 'rare' AND score BETWEEN 1 AND 2000", Map.of(), "cat",
          d -> "rare".equals(d.getString("cat")) && greater(d, 1));
      // two bounds on score: the second one is the descriptor's additional range condition
      assertServedBy(type, "SELECT FROM " + type + " WHERE score > 3 AND cat = 'rare' AND score < 60", Map.of(), "cat",
          d -> "rare".equals(d.getString("cat")) && greater(d, 3) && d.getDouble("score") < 60);
    }
  }

  // Regression: #12282
  @Test
  void anInListBeatsARange() {
    createEqualityRangeData();
    for (final String type : TYPES)
      assertServedBy(type, "SELECT FROM " + type + " WHERE cat IN ['rare', 'c7'] AND score < 30", Map.of(), "cat",
          d -> ("rare".equals(d.getString("cat")) || "c7".equals(d.getString("cat"))) && d.getDouble("score") != null
              && d.getDouble("score") < 30);
  }

  // Regression: #12282
  @Test
  void aContainsOnAnItemIndexAndAContainsKeyOnAKeyIndexBeatARange() {
    createEqualityRangeData();
    // Bag1 creates the indexes of the lookups first, Bag2 the index of the range first: the answer cannot come from the creation order
    for (final String type : List.of("Bag1", "Bag2")) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".tags LIST OF STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".attrs MAP OF STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".score DOUBLE");
      final List<String> indexes = type.equals("Bag1") ? List.of("tags BY ITEM", "attrs BY KEY", "score")
          : List.of("score", "attrs BY KEY", "tags BY ITEM");
      for (final String index : indexes)
        database.command("sql", "CREATE INDEX ON " + type + " (" + index + ") NOTUNIQUE");

      database.transaction(() -> {
        for (int i = 0; i < EQUALITY_RANGE_RECORDS; i++) {
          final List<String> tags = new ArrayList<>(List.of("t" + (i % 50)));
          final Map<String, String> attrs = new HashMap<>(Map.of("k" + (i % 50), "v"));
          if (i % 100 == 0) {
            tags.add("rare");
            attrs.put("rare", "v");
          }
          database.newDocument(type).set("name", "n" + i).set("tags", tags).set("attrs", attrs)
              .set("score", 2.0 + (i * 7919 % 1000) / 10.0).save();
        }
      });

      assertServedBy(type, "SELECT FROM " + type + " WHERE tags CONTAINS 'rare' AND score > 1", Map.of(), "tagsbyitem",
          d -> d.getList("tags").contains("rare") && greater(d, 1));
      assertServedBy(type, "SELECT FROM " + type + " WHERE score > 1 AND tags CONTAINS 'rare'", Map.of(), "tagsbyitem",
          d -> d.getList("tags").contains("rare") && greater(d, 1));
      assertServedBy(type, "SELECT FROM " + type + " WHERE attrs CONTAINSKEY 'rare' AND score > 1", Map.of(), "attrsbykey",
          d -> d.getMap("attrs").containsKey("rare") && greater(d, 1));
      assertServedBy(type, "SELECT FROM " + type + " WHERE score > 1 AND attrs CONTAINSKEY 'rare'", Map.of(), "attrsbykey",
          d -> d.getMap("attrs").containsKey("rare") && greater(d, 1));
    }
  }

  // Regression: #12282
  @Test
  void anEqualityOnAUniqueKeyBeatsARange() {
    createEqualityRangeData();
    for (final String type : TYPES)
      assertServedBy(type, "SELECT FROM " + type + " WHERE name = :name AND score > :min", Map.of("name", "n509", "min", 1), "name",
          d -> "n509".equals(d.getString("name")));
  }

  // Regression: #12282
  @Test
  void anEqualityOnANullKeyFindsNothing() {
    createEqualityRangeData();
    for (final String type : TYPES)
      assertServedBy(type, "SELECT FROM " + type + " WHERE cat = :cat AND score > 1", Collections.singletonMap("cat", null), "cat",
          d -> false);
  }

  // Regression: #12282
  @Test
  void twoRangesStillPlanAsBefore() {
    createEqualityRangeData();
    // no equality among the candidates: the choice is left to the rules that ran before (here the order of the indexes)
    for (final String type : TYPES)
      try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " WHERE cat > 'r' AND score > 100")) {
        assertThat(names(rs)).containsExactlyInAnyOrderElementsOf(
            expectedEqualityRange(type, d -> d.getString("cat") != null && d.getString("cat").compareTo("r") > 0 && greater(d, 100)));
      }
  }

  // Regression: #12282
  @Test
  void uncommittedChangesAreSeenEqualityRange() {
    createEqualityRangeData();
    for (final String type : TYPES) {
      database.begin();
      try {
        database.newDocument(type).set("cat", "rare").set("name", "fresh").set("score", 99.0).save();
        database.command("sql", "UPDATE " + type + " SET cat = 'gone' WHERE name = 'n100'");
        assertServedBy(type, "SELECT FROM " + type + " WHERE cat = 'rare' AND score > 1", Map.of(), "cat",
            d -> "rare".equals(d.getString("cat")) && greater(d, 1));
        assertThat(namesOf("SELECT FROM " + type + " WHERE cat = 'rare' AND score > 1")).contains("fresh").doesNotContain("n100");
      } finally {
        database.rollback();
      }
    }
  }

  private void assertServedBy(final String type, final String sql, final Map<String, Object> params, final String property,
      final Predicate<Document> expectedEqualityRange) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      final List<String> names = names(rs);
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as("%s fetches from the index of the equality (issue #12282):%n%s", sql, plan)
          .contains("FETCH FROM INDEX " + type + "[" + property + "]")
          .doesNotContain("FETCH FROM INDEX " + type + "[score]");
      assertThat(names).as(sql).containsExactlyInAnyOrderElementsOf(expectedEqualityRange(type, expectedEqualityRange));
    }
  }

  private List<String> namesOf(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return names(rs);
    }
  }

  private static List<String> names(final ResultSet rs) {
    return rs.stream().map(r -> r.<String>getProperty("name")).toList();
  }

  /** The answer of a scan of the type and its subtype, filtered here: what any plan must return. */
  private List<String> expectedEqualityRange(final String type, final Predicate<Document> filter) {
    final List<String> names = new ArrayList<>();
    final Iterator<?> it = database.iterateType(type, true);
    while (it.hasNext()) {
      final Document document = ((Record) it.next()).asDocument();
      if (filter.test(document))
        names.add(document.getString("name"));
    }
    return names;
  }

  private static boolean greater(final Document document, final double bound) {
    final Double score = document.getDouble("score");
    return score != null && score > bound;
  }

  /*
   * An AND of conditions answered by two ordinary indexes loads only the records BOTH indexes name (issue #13289): the index the
   * planner fetches from is filtered by the record ids of the second index before a record is loaded. Before, every record of the
   * first index was loaded and the second condition was evaluated on it, 256 records for the 5 rows of the issue.
   */
  private static final int  INTERSECTION_RECORDS = 4096;

  private static final long BASE    = 1704067200000L;

  private void createIntersectionData() {
    database.command("sql", "CREATE DOCUMENT TYPE Tick");
    database.command("sql", "CREATE PROPERTY Tick.id STRING");
    database.command("sql", "CREATE PROPERTY Tick.updated_at DATETIME");
    database.command("sql", "CREATE PROPERTY Tick.grp INTEGER");
    database.command("sql", "CREATE PROPERTY Tick.n INTEGER");
    database.command("sql", "CREATE INDEX ON Tick (updated_at) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Tick (id) UNIQUE");
    database.command("sql", "CREATE INDEX ON Tick (grp) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Tick (n) NOTUNIQUE");

    // seeded as the issue does: 16 timestamps one second apart, 256 records each
    database.transaction(() -> {
      for (int i = 0; i < INTERSECTION_RECORDS; i++)
        database.command("sql", "INSERT INTO Tick SET id = ?, updated_at = date(?), ts = ?, grp = ?, n = ?", String.valueOf(i),
            BASE + (i % 16) * 1000L, BASE + (i % 16) * 1000L, i % 8, i);
    });
  }

  // Regression: #13289
  @Test
  void theKeysetPageOfTheIssueLoadsOnlyTheRecordsBothIndexesName() {
    createIntersectionData();
    final String sql = "SELECT id FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94' ORDER BY id LIMIT 20";
    final long before = readRecords();
    final List<String> ids;
    final String plan;
    try (final ResultSet rs = database.query("sql", sql)) {
      ids = rs.stream().map(r -> r.<String>getProperty("id")).toList();
      plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
    final long loaded = readRecords() - before;

    assertThat(ids).containsExactly("944", "96", "960", "976", "992");
    assertThat(plan).as(plan).contains("FETCH FROM INDEX Tick[updated_at]").contains("intersected with index Tick[id]");
    // 5 records answer, the equality alone matches 256 of them
    assertThat(loaded).as("records loaded, plan:%n%s", plan).isLessThan(20);
  }

  // Regression: #13289
  @Test
  void profileShowsTheIntersection() {
    createIntersectionData();
    try (final ResultSet rs = database.query("sql",
        "PROFILE SELECT id FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94' ORDER BY id LIMIT 20")) {
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as(plan).contains("intersected with index Tick[id]").contains("65 entries");
    }
  }

  // Regression: #13289
  @Test
  void withoutOrderByOrLimit() {
    createIntersectionData();
    assertSameAsScanIntersection("SELECT FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94'", Map.of(),
        d -> d.getLong("ts") == BASE && d.getString("id").compareTo("94") > 0, true);
    // the condition of the second index written first
    assertSameAsScanIntersection("SELECT FROM Tick WHERE id > '94' AND updated_at = date(" + BASE + ")", Map.of(),
        d -> d.getLong("ts") == BASE && d.getString("id").compareTo("94") > 0, true);
  }

  // Regression: #13289
  @Test
  void anAggregationReadsOnlyTheIntersection() {
    createIntersectionData();
    final long before = readRecords();
    try (final ResultSet rs = database.query("sql",
        "SELECT count(*) AS c FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94'")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(5L);
    }
    assertThat(readRecords() - before).isLessThan(20);
  }

  // Regression: #13289
  @Test
  void aPointLookupTooLargeToHoldIsFilteredToo() {
    createIntersectionData();
    // grp = 3 matches 512 records, past what a point lookup loads at once: the streaming path is filtered as well
    final long loaded = assertSameAsScanIntersection("SELECT FROM Tick WHERE grp = 3 AND n < 40", Map.of(),
        d -> d.getInteger("grp") == 3 && d.getInteger("n") < 40, true);
    // 5 rows, 512 records for the equality alone
    assertThat(loaded).as("records loaded").isLessThan(50);
  }

  // Regression: #13289
  @Test
  void aRangeIsFilteredByAnEquality() {
    createIntersectionData();
    // the planner fetches from n (range) or grp (equality): whichever it picks, the other one filters it
    assertSameAsScanIntersection("SELECT FROM Tick WHERE n BETWEEN 100 AND 400 AND updated_at = date(" + (BASE + 3000) + ") ORDER BY n", Map.of(),
        d -> d.getInteger("n") >= 100 && d.getInteger("n") <= 400 && d.getLong("ts") == BASE + 3000, true);
  }

  // Regression: #13289
  @Test
  void threeIndexesIntersect() {
    createIntersectionData();
    final long loaded = assertSameAsScanIntersection("SELECT FROM Tick WHERE grp = 1 AND n < 1000 AND id > '9' ORDER BY n", Map.of(),
        d -> d.getInteger("grp") == 1 && d.getInteger("n") < 1000 && d.getString("id").compareTo("9") > 0, true);
    // a handful of rows, 512 records for the equality alone and 125 for the equality and the first range
    assertThat(loaded).as("records loaded").isLessThan(50);
  }

  // Regression: #13289
  @Test
  void aSecondIndexLargerThanTheFirstIsGivenUp() {
    createIntersectionData();
    // id > '1' matches nearly every record: reading its index costs more than loading the 256 records of the equality
    final String sql = "SELECT FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '1'";
    assertSameAsScanIntersection(sql, Map.of(), d -> d.getLong("ts") == BASE && d.getString("id").compareTo("1") > 0, true);
    try (final ResultSet rs = database.query("sql", "PROFILE " + sql)) {
      final String plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).as(plan).contains("given up");
    }
  }

  // Regression: #13289
  @Test
  void aLimitThatStopsTheSearchEarlyKeepsThePlainSearch() {
    createIntersectionData();
    // no ORDER BY to re-sort and no aggregation: the first rows end the search, which reading a second index whole would not
    try (final ResultSet rs = database.query("sql", "SELECT FROM Tick WHERE grp = 1 AND n < 1000 LIMIT 3")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).hasSize(3);
      assertThat(rows).allMatch(r -> r.<Integer>getProperty("grp") == 1 && r.<Integer>getProperty("n") < 1000);
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).doesNotContain("intersected");
    }
  }

  // Regression: #13289
  @Test
  void parametersBoundToOtherValuesAreAnsweredByTheCachedPlan() {
    createIntersectionData();
    final String sql = "SELECT FROM Tick WHERE updated_at = :t AND id > :after ORDER BY id";
    for (final String after : List.of("94", "1", "999", "0", "95")) {
      for (final long t : new long[] { BASE, BASE + 5000, BASE + 15000 }) {
        final String a = after;
        final long tt = t;
        assertSameAsScanIntersection(sql, Map.of("t", date(t), "after", after), d -> d.getLong("ts") == tt && d.getString("id").compareTo(a) > 0,
            false);
      }
    }
  }

  // Regression: #13289
  @Test
  void uncommittedChangesAreSeenIntersection() {
    createIntersectionData();
    database.begin();
    try {
      // moved into the answer, moved out of it, created in it and deleted from it, all in this transaction
      database.command("sql", "UPDATE Tick SET id = '9500' WHERE id = '16'");
      database.command("sql", "UPDATE Tick SET id = '0944' WHERE id = '944'");
      database.newDocument("Tick").set("id", "99999").set("updated_at", date(BASE)).set("ts", BASE).set("grp", 0).set("n", -1).save();
      database.command("sql", "DELETE FROM Tick WHERE id = '960'");

      final String sql = "SELECT FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94' ORDER BY id";
      try (final ResultSet rs = database.query("sql", sql)) {
        assertThat(rs.stream().map(r -> r.<String>getProperty("id")).toList()).containsExactly("9500", "96", "976", "992", "99999");
      }
    } finally {
      database.rollback();
    }
  }

  // Regression: #13289
  @Test
  void updateAndDeleteReachTheSameRecords() {
    createIntersectionData();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql",
          "UPDATE Tick SET grp = -1 RETURN AFTER WHERE updated_at = date(" + BASE + ") AND id > '94'")) {
        assertThat(rs.stream().map(r -> r.<String>getProperty("id")).toList()).containsExactlyInAnyOrder("944", "96", "960", "976",
            "992");
      }
    });
    assertThat(expectedIntersection(d -> d.getInteger("grp") == -1)).containsExactlyInAnyOrder("944", "96", "960", "976", "992");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94'")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(5L);
      }
    });
    assertThat(expectedIntersection(d -> d.getInteger("grp") == -1)).isEmpty();
    assertThat(expectedIntersection(d -> true)).hasSize(INTERSECTION_RECORDS - 5);
  }

  // Regression: #13289
  @Test
  void aStatementRunAgainReadsTheIndexesAgain() {
    createIntersectionData();
    // a script runs the same statement on every iteration, each one after a commit that changed what the indexes name
    final List<Long> counts = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      try (final ResultSet rs = database.query("sql",
          "SELECT count(*) AS c FROM Tick WHERE updated_at = date(" + BASE + ") AND id > '94'")) {
        counts.add(rs.next().<Long>getProperty("c"));
      }
      final int n = i;
      database.transaction(() -> database.command("sql", "UPDATE Tick SET id = '99" + n + "x' WHERE id = '" + (16 * (n + 1)) + "'"));
    }
    assertThat(counts).containsExactly(5L, 6L, 7L);
  }

  // Regression: #13289
  @Test
  void aRecordACommitMakesMatchAfterTheSecondIndexWasReadIsNotDropped() {
    createIntersectionData();
    // grp = 3 holds 512 entries, read and loaded as the rows are pulled; n < 40 names 5 of them when its index is read, on the first
    // row. A commit then gives n = 1 to a record of grp 3 read near the end: the set does not name it, but it matches now, as it
    // does for the plain search, which loads it after the commit and keeps it
    final List<String> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Tick WHERE grp = 3 AND n < 40")) {
      assertThat(rs.hasNext()).isTrue();
      ids.add(rs.next().getProperty("id"));
      database.transaction(() -> database.command("sql", "UPDATE Tick SET n = 1 WHERE id = '4091'"));
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("intersected with index Tick[n]");
    }
    assertThat(ids).containsExactlyInAnyOrder("3", "11", "19", "27", "35", "4091");
  }

  // Regression: #13289
  @Test
  void aSubTypeIsReadThroughTheInheritedIndexes() {
    createIntersectionData();
    database.command("sql", "CREATE DOCUMENT TYPE SubTick EXTENDS Tick");
    database.transaction(() -> {
      for (int i = 0; i < 64; i++)
        database.newDocument("SubTick").set("id", "s" + i).set("updated_at", date(BASE)).set("ts", BASE).set("grp", 0).set("n", 10_000 + i).save();
    });
    assertSameAsScanIntersection("SELECT FROM Tick WHERE updated_at = date(" + BASE + ") AND n >= 4090 ORDER BY n", Map.of(),
        d -> d.getLong("ts") == BASE && d.getInteger("n") >= 4090, true);
  }

  /**
   * Runs {@code sql} and checks it returns the rows a scan of the type filtered by {@code filter} returns, in the order of its ORDER
   * BY when it has one.
   *
   * @return the records the query loaded
   */
  private long assertSameAsScanIntersection(final String sql, final Map<String, Object> params, final Predicate<Document> filter,
      final boolean expectIntersection) {
    final long before = readRecords();
    final List<Result> rows;
    final String plan;
    try (final ResultSet rs = database.query("sql", sql, params)) {
      rows = rs.stream().toList();
      plan = rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
    final long loaded = readRecords() - before;

    final List<String> ids = rows.stream().map(r -> r.<String>getProperty("id")).toList();
    assertThat(ids).as("%s %s%n%s", sql, params, plan).containsExactlyInAnyOrderElementsOf(expectedIntersection(filter));
    if (sql.contains("ORDER BY")) {
      final String key = sql.substring(sql.indexOf("ORDER BY") + 9).trim().split(" ")[0];
      final List<Result> sorted = new ArrayList<>(rows);
      if (key.equals("n"))
        sorted.sort(Comparator.comparingInt(r -> r.<Integer>getProperty("n")));
      else
        sorted.sort(Comparator.comparing(r -> r.<String>getProperty("id")));
      assertThat(ids).as("order of %s", sql).isEqualTo(sorted.stream().map(r -> r.<String>getProperty("id")).toList());
    }
    if (expectIntersection)
      assertThat(plan).as(plan).contains("intersected with index");
    return loaded;
  }

  /** The answer of a scan of the type, filtered here: what any plan must return. */
  private List<String> expectedIntersection(final Predicate<Document> filter) {
    final List<String> ids = new ArrayList<>();
    final Iterator<?> it = database.iterateType("Tick", true);
    while (it.hasNext()) {
      final Document document = ((Record) it.next()).asDocument();
      if (filter.test(document))
        ids.add(document.getString("id"));
    }
    return ids;
  }

  /** The value `date(millis)` gives in SQL, as the records were seeded with. */
  private Object date(final long millis) {
    try (final ResultSet rs = database.query("sql", "SELECT date(?) AS d", millis)) {
      return rs.next().getProperty("d");
    }
  }

  private long readRecords() {
    return ((Number) database.getStats().get("readRecord")).longValue();
  }
}
