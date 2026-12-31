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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.ExecutionStep;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #6323 item 3: {@code EXPLAIN} used to describe only the count push-down and the
 * cost-based physical plan, so a query the optimizer does not claim - which is where the queries a user is most
 * likely to be investigating land - got a reason and nothing else, while {@code PROFILE} of the same query printed
 * the whole step chain. {@code EXPLAIN} is the command whose entire purpose is inspecting a plan WITHOUT running
 * it, so being less informative than the one that does run the query left no way to inspect a slow query, and no
 * way at all to inspect a writing one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherExplainTraditionalPlanTest {
  private Database database;
  private String   aliceRid;
  private String   bobRid;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/cypher-explain-traditional-plan").create();
    database.getSchema().createVertexType("Person");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:Person {name: 'Alice'})");
      database.command("opencypher", "CREATE (n:Person {name: 'Bob'})");
    });
    aliceRid = ridOf("Alice");
    bobRid = ridOf("Bob");
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  /** The reported case: the plan the traditional path would run is now described instead of withheld. */
  @Test
  void explainDescribesTheStepChainOfAQueryTheOptimizerDoesNotClaim() {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("sourceId", aliceRid);
    parameters.put("targetId", bobRid);

    final String plan = explain(LegacySteps.FIRST_CLAUSE + "MATCH (a),(b) WHERE ID(a) = $sourceId AND ID(b) = $targetId RETURN a, b", parameters);

    assertThat(plan)
        .contains("Using Traditional Execution (Non-Optimized)")
        .contains("MATCH NODE (a)")
        .contains("MATCH NODE (b)")
        .contains("FILTER")
        .contains("PROJECT RETURN a, b");
  }

  /**
   * The {@code [id: ...]} marker added by #6307 exists so a user can confirm the RID push-down fired, and the
   * queries that push a RID down are exactly the ones that land on the traditional path. Before this fix the
   * marker was reachable only through PROFILE, which executes.
   */
  @Test
  void explainShowsTheRidPushDownMarker() {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("sourceId", aliceRid);

    assertThat(explain(LegacySteps.FIRST_CLAUSE + "MATCH (a) WHERE ID(a) = $sourceId RETURN a", parameters)).contains("[id: " + aliceRid + "]");
  }

  /**
   * EXPLAIN and PROFILE must describe the same chain: the difference between them is execution, not detail.
   * The step lines are compared with the per-step timings PROFILE appends stripped off, since those are what
   * running the query buys and are the only thing EXPLAIN cannot know.
   */
  @Test
  void explainAndProfileDescribeTheSameChain() {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("sourceId", aliceRid);
    parameters.put("targetId", bobRid);
    final String query = "MATCH (a),(b) WHERE ID(a) = $sourceId AND ID(b) = $targetId RETURN a, b";

    final List<String> explained = stepLines(explain("EXPLAIN " + query, parameters));
    final List<String> profiled = stepLines(explain("PROFILE " + query, parameters));

    assertThat(explained).isNotEmpty().isEqualTo(profiled);
  }

  /**
   * Describing a write must stay a description. The steps are built and never pulled, which is what makes this
   * safe - and is why the workaround of running PROFILE (which does write) was never one.
   */
  @Test
  void explainingAWriteDescribesItWithoutPerformingIt() {
    final String plan = explain("CREATE (n:Person {name: 'Carol'}) RETURN n", Map.of());

    assertThat(plan).contains("CREATE");
    assertThat(count("MATCH (n:Person) RETURN count(n) AS c")).isEqualTo(2L);
    assertThat(count("MATCH (n:Person {name: 'Carol'}) RETURN count(n) AS c")).isZero();
  }

  /**
   * The same for every other statement that writes. Building a chain is now the answer to EXPLAIN for the whole
   * executor package, not just for {@code CreateStep}, so the property being relied on - a step does its work in
   * {@code syncPull} and nothing in its constructor - is asserted against each kind of step that could break it.
   */
  @Test
  void explainingAnyWriteDescribesItWithoutPerformingIt() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:Person {name: 'Dave', age: 30})"));

    final Map<String, String> writesAndTheirStep = Map.of(
        "MATCH (n:Person {name: 'Dave'}) SET n.age = 99 RETURN n", "SET",
        "MATCH (n:Person {name: 'Dave'}) REMOVE n.age RETURN n", "REMOVE",
        "MATCH (n:Person {name: 'Dave'}) DELETE n", "DELETE",
        "MERGE (n:Person {name: 'Erin'}) RETURN n", "MERGE",
        "FOREACH (i IN range(1, 3) | CREATE (:Person {name: 'foreach'}))", "FOREACH",
        "MATCH (a:Person {name: 'Dave'}), (b:Person {name: 'Alice'}) CREATE (a)-[:KNOWS]->(b)", "CREATE",
        // A CALL is the one step whose body is a plan of its own, so it is the one that could do eager work -
        // opening a cursor, taking a lock - while being built rather than while being pulled.
        "MATCH (n:Person {name: 'Dave'}) CALL { WITH n SET n.age = 77 RETURN n AS m } RETURN m", "CALL",
        "CALL db.labels() YIELD label RETURN label", "CALL");

    for (final Map.Entry<String, String> write : writesAndTheirStep.entrySet()) {
      assertThat(explain(write.getKey(), Map.of()))
          .as("EXPLAIN describes '%s'", write.getKey())
          .containsIgnoringCase(write.getValue());

      assertThat(count("MATCH (n:Person) RETURN count(n) AS c")).as("after EXPLAIN of '%s'", write.getKey()).isEqualTo(3L);
      assertThat(count("MATCH (n:Person {name: 'Dave'}) RETURN n.age AS c")).as("after EXPLAIN of '%s'", write.getKey())
          .isEqualTo(30L);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).as("after EXPLAIN of '%s'", write.getKey()).isZero();
    }
  }

  /** A UNION is answered branch by branch, so describing it means describing every branch. */
  @Test
  void explainDescribesEveryUnionBranch() {
    database.getSchema().createVertexType("Company");

    final String plan = explain("""
        MATCH (n:Person) RETURN n.name AS name \
        UNION \
        MATCH (n:Company) RETURN n.name AS name""", Map.of());

    assertThat(plan)
        .contains("UNION")
        .contains("Branch 1:")
        .contains("Branch 2:")
        .contains("n:Person")
        .contains("n:Company");

    // A UNION has no plan of its own to be optimized or not - each branch is planned separately, and here both
    // branches are the optimizer's. Claiming the optimizer was not used contradicted the branches underneath.
    assertThat(plan)
        .contains("Using Per-Branch Planning (UNION)")
        .doesNotContain("Query pattern not yet supported by optimizer");
    assertThat(plan.split("OPTIMIZED MATCH", -1)).as("both branches report the optimizer they actually use").hasSize(3);
  }

  /**
   * The structured step list backs the text, so a client reading the plan as data sees the same chain - including
   * on the optimized path, where the steps are built from the very {@code PhysicalPlan} instance the text is
   * printed from, and so cannot describe a second, separately optimized plan.
   */
  @Test
  void explainPublishesTheStepsAsStructuredData() {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN MATCH (n:Person) RETURN n.name AS name")) {
      final ExecutionPlan plan = rs.getExecutionPlan().orElseThrow();
      final List<ExecutionStep> steps = plan.getSteps();
      assertThat(steps).isNotEmpty();

      // The operator the printed physical plan names is the one the structured steps describe.
      assertThat(plan.prettyPrint(0, 2)).contains("NodeByLabelScan(n:Person)");
      assertThat(steps.stream().map(ExecutionStep::getDescription).reduce("", String::concat))
          .contains("NodeByLabelScan(n:Person)")
          .contains("PROJECT RETURN name");
    }
  }

  /**
   * The per-step timings PROFILE appends closed their parenthesis before the row count was added to the same
   * group, so a step that returned rows printed {@code (511us), 1 rows)} - one bracket short at the front and one
   * too many at the end. Found comparing the EXPLAIN and PROFILE chains above, which is where the two texts became
   * comparable at all.
   */
  @Test
  void profiledStepsAreBalanced() {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("sourceId", aliceRid);
    parameters.put("targetId", bobRid);

    for (final String line : stepLinesRaw(
        explain("PROFILE MATCH (a),(b) WHERE ID(a) = $sourceId AND ID(b) = $targetId RETURN a, b", parameters))) {
      int open = 0;
      for (int i = 0; i < line.length(); i++) {
        if (line.charAt(i) == '(')
          open++;
        else if (line.charAt(i) == ')')
          open--;
        assertThat(open).as("unbalanced parenthesis in '%s'", line).isNotNegative();
      }
      assertThat(open).as("unbalanced parenthesis in '%s'", line).isZero();
    }
  }

  /**
   * EXPLAIN answers a question about a query, so whatever a query that parses does to the planner, it answers with
   * a plan text: a statement that cannot be planned has its failure named inside the description rather than
   * raised in place of it, or dropped into a log line nobody has enabled. A query that does not parse is a
   * different answer and keeps raising, since there is no plan to describe and the parse error says why.
   */
  @Test
  void explainAnswersWithAPlanWhateverTheQueryAsksFor() {
    for (final String query : new String[] {
        "MATCH (n:NoSuchType) RETURN n",
        "MATCH (n:Person)-[:NO_SUCH_EDGE*2..3]->(m) RETURN m",
        "MATCH (n:Person) WHERE n.name = $neverBound RETURN n",
        "MATCH (n:Person) WITH n ORDER BY n.nothing SKIP 1 LIMIT 0 RETURN count(n) AS c" }) {
      final String plan = explain(query, Map.of());
      assertThat(plan).as("%s", query).contains("OpenCypher Native Execution Plan");
      assertThat(plan).as("%s", query).doesNotContain("Execution plan not available: null");
    }
  }

  /** A query the optimizer does claim keeps describing the physical plan it will run. */
  @Test
  void explainStillDescribesTheOptimizedPlanWhenThereIsOne() {
    final String plan = explain("MATCH (n:Person) RETURN count(n) AS c", Map.of());
    assertThat(plan).containsAnyOf("Using Count Push-Down", "Using Cost-Based Query Optimizer");
  }

  /**
   * Issue #15736: the index was recorded when the step ran, so EXPLAIN printed a lookup as the scan of the whole type. Each statement
   * names in EXPLAIN what PROFILE says was read.
   */
  @Test
  void explainNamesTheIndexTheStepIsGoingToRead() {
    createIndexedTypes();

    final Map<String, String> indexOf = new LinkedHashMap<>();
    indexOf.put("UNWIND [1, 2, 3] AS k MATCH (n:Big {key: k}) RETURN n.key", "[index: Big[key]]");
    indexOf.put("UNWIND [1, 2, 3] AS k MATCH (n:Big) WHERE n.key = k RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Big {key: 5}) RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Big {key: $five}) RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Big {key: 5, other: 5}) RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Big {other: 5}) WHERE n.key = 5 RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Big) WHERE n.key IN [1, 2] RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Sub {key: 7}) RETURN n.key", "[index: Big[key]]");
    indexOf.put("MATCH (n:Pair {a: 1, b: 1}) RETURN n.a", "[index: Pair[a, b]]");
    indexOf.put("MATCH (n:Pair {a: 1}) RETURN n.a", "[index: Pair[a, b], prefix: a]");
    indexOf.put("MATCH (n:Hashed {d: 1.5}) RETURN n.d", "[index: Hashed[d]]");
    indexOf.put("MATCH (n:Big|Pair {key: 5}) RETURN n", null);
    indexOf.put("MATCH (n:Big|Other {key: 5}) RETURN n", "[index: Big[key], Other[key]]");
    indexOf.put("MATCH (n:Big|Other) WHERE n.key IN [1, 2] RETURN n", "[index: Big[key], Other[key]]");
    // nothing answers these: the step reads the type
    indexOf.put("MATCH (n:Big {other: 5}) RETURN n.key", null);
    indexOf.put("MATCH (n:Big) RETURN n.key", null);
    indexOf.put("MATCH (n:Pair {b: 1}) RETURN n.a", null);
    indexOf.put("MATCH (n:Big {key: $missing}) RETURN n.key", null);

    for (final Map.Entry<String, String> entry : indexOf.entrySet()) {
      final String query = LegacySteps.FIRST_CLAUSE + entry.getKey();
      final String explained = matchNodeLine(explain(query, Map.of("five", 5)));
      if (entry.getValue() == null)
        assertThat(explained).as(entry.getKey()).doesNotContain("[index:");
      else {
        assertThat(explained).as(entry.getKey()).contains(entry.getValue());
        assertThat(matchNodeLine(explain("PROFILE " + query, Map.of("five", 5)))).as("PROFILE " + entry.getKey()).contains(entry.getValue());
      }
    }
  }

  /** The index is named only when it is certain to be read: what depends on the value of the row, or on what a range holds, is not. */
  @Test
  void explainNamesNoIndexTheStepMayDecline() {
    createIndexedTypes();

    for (final String query : new String[] {
        // a hash index does not find the DOUBLE keys a FLOAT equals, and only the row tells which one it holds
        "UNWIND [1.5] AS d MATCH (n:Hashed {d: d}) RETURN n.d",
        // an integer can be sought in both indexes, a text in none
        "UNWIND [1] AS k MATCH (n:Big|Other {key: k}) RETURN n",
        "UNWIND [[1]] AS keys MATCH (n:Big) WHERE n.key IN keys RETURN n.key",
        // the step reads the type when the range holds too much of it
        "MATCH (n:Big) WHERE n.key > 0 RETURN n.key" })
      assertThat(matchNodeLine(explain(LegacySteps.FIRST_CLAUSE + query, Map.of()))).as(query).doesNotContain("[index:");
  }

  /** A node the row holds already is checked, not looked for: no index is read for it. */
  @Test
  void explainNamesNoIndexForANodeTheRowHolds() {
    createIndexedTypes();

    final String query = LegacySteps.FIRST_CLAUSE + "MATCH (n:Big) WITH n MATCH (n:Big {key: 5}) RETURN n.key";
    assertThat(explain(query, Map.of())).contains("[properties: {key: 5}]").doesNotContain("[index:");
    assertThat(explain("PROFILE " + query, Map.of())).contains("[properties: {key: 5}]").doesNotContain("[index:");
  }

  /** The first step of an OPTIONAL MATCH gets its row when the statement runs, so EXPLAIN sees it with no step before it. */
  @Test
  void explainNamesTheIndexOfAnOptionalMatch() {
    createIndexedTypes();

    final String query = LegacySteps.FIRST_CLAUSE + "MATCH (b:Big {other: 5}) OPTIONAL MATCH (n:Pair {a: b.key, b: b.other}) RETURN n.a";
    assertThat(explain(query, Map.of())).contains("[index: Pair[a, b]]");
    assertThat(explain("PROFILE " + query, Map.of())).contains("[index: Pair[a, b]]");
  }

  /** Issue #15736: the inline property map was dropped from the step in EXPLAIN and in PROFILE. */
  @Test
  void theInlinePropertyMapIsPrinted() {
    createIndexedTypes();

    final String query = LegacySteps.FIRST_CLAUSE + "UNWIND [1] AS k MATCH (n:Big {key: k, name: 'it\\'s', other: $five}) RETURN n.key";
    for (final String prefix : new String[] { "EXPLAIN ", "PROFILE " })
      assertThat(matchNodeLine(explain(prefix + query, Map.of("five", 5)))).as(prefix)
          .contains("[properties: {key: k, name: 'it\\'s', other: $five}]");
    assertThat(matchNodeLine(explain(LegacySteps.FIRST_CLAUSE + "MATCH (n:Big) RETURN n.key", Map.of()))).doesNotContain("[properties");
  }

  /**
   * Issue #15736: the scan of a type for an equality no index answers reads the whole type, so it costs what an unfiltered scan does.
   * The rows stay the ones it keeps, which is what the operators above it get.
   */
  @Test
  void aFilteredScanCostsTheRecordsItReads() {
    createIndexedTypes();

    assertThat(explain("MATCH (n:Big) WHERE n.other = 5 RETURN n.key", Map.of())).contains("NodeByLabelScan(n:Big)").contains("[cost=100.00, rows=10]");
    assertThat(explain("MATCH (n:Big) RETURN n.key", Map.of())).contains("NodeByLabelScan(n:Big)").contains("[cost=100.00, rows=100]");
  }

  private void createIndexedTypes() {
    final Schema schema = database.getSchema();
    final VertexType big = schema.createVertexType("Big");
    big.createProperty("key", Type.INTEGER);
    big.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "key");
    schema.createVertexType("Sub").addSuperType("Big");
    final VertexType other = schema.createVertexType("Other");
    other.createProperty("key", Type.INTEGER);
    other.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "key");
    final VertexType pair = schema.createVertexType("Pair");
    pair.createProperty("a", Type.INTEGER).setNotNull(true).setMandatory(true);
    pair.createProperty("b", Type.INTEGER).setNotNull(true).setMandatory(true);
    pair.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "a", "b");
    final VertexType hashed = schema.createVertexType("Hashed");
    hashed.createProperty("d", Type.DOUBLE);
    hashed.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "d");
    database.transaction(() -> {
      for (int i = 0; i < 99; i++)
        database.newVertex("Big").set("key", i, "other", i).save();
      database.newVertex("Sub").set("key", 7).save();
      database.newVertex("Other").set("key", 5).save();
      database.newVertex("Pair").set("a", 1, "b", 1).save();
      database.newVertex("Pair").set("a", 5, "b", 5).save();
      database.newVertex("Hashed").set("d", 1.5D).save();
    });
  }

  /** The line of the step that matches {@code n}. */
  private static String matchNodeLine(final String plan) {
    for (final String line : stepLinesRaw(plan))
      if (line.startsWith("+ MATCH NODE (n"))
        return line;
    throw new AssertionError("no MATCH NODE (n) in " + plan);
  }

  /**
   * The step lines of a plan, with the timings PROFILE appends to each of them removed. The pattern matches the
   * shape {@code AbstractExecutionStep} actually appends - a duration in μs, optionally followed by a row count -
   * rather than any parenthesis that starts with a digit, so a step whose own text ends in one keeps taking part
   * in the comparison.
   */
  private static List<String> stepLines(final String plan) {
    final List<String> lines = new ArrayList<>();
    for (final String line : stepLinesRaw(plan))
      lines.add(line.replaceAll("\\s*\\([\\d,.]+\\s*[μµ]s(, [\\d,.]+ rows)?\\)$", ""));
    return lines;
  }

  /** The step lines of a plan, verbatim. */
  private static List<String> stepLinesRaw(final String plan) {
    final List<String> lines = new ArrayList<>();
    for (final String line : plan.split("\n")) {
      final String trimmed = line.trim();
      if (trimmed.startsWith("+"))
        lines.add(trimmed);
    }
    return lines;
  }

  private String explain(final String query, final Map<String, Object> parameters) {
    final String prefixed = query.startsWith("EXPLAIN ") || query.startsWith("PROFILE ") ? query : "EXPLAIN " + query;
    try (final ResultSet rs = database.query("opencypher", prefixed, parameters)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private String ridOf(final String name) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person {name: $name}) RETURN elementId(n) AS id",
        Map.of("name", name))) {
      return rs.next().getProperty("id");
    }
  }
}
