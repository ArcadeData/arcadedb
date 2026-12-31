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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the cost and the side effects of a Cypher label write: reads of the labels planted before the write,
 * RID slot reuse under {@code CALL IN TRANSACTIONS}, UNIQUE indexes inherited by the composite type, and the degree guard.
 *
 * The tests of the issues whose setup is compatible are flat in this class, each group preceded by the description of
 * its issue; a nested class keeps its own fixture.
 */
class CypherLabelWriteRegressionTest extends TestHelper {
  /*
   * Issue #13655: a per-row read of a node's labels (or of its identity, which a label write changes too, since ArcadeDB
   * rewrites the vertex under another type) planted after an aggregation boundary, and followed by a label write of the same
   * node, saw the write of the rows of the first pull batch. Cypher runs a clause for every row before the next one starts,
   * so every row must read the labels the node had before the write, as Neo4j's {@code Eager} makes it.
   */
  private static final String SETUP_1 = "CREATE (s:l4:l7:l10:l9:l6:l0:l3:l2:l8 {k2: true, k6: '\\''})-[:rt1 {k0: 'AAAAAAAAAA', k1: true}]->"
      + "(n0:l10)-[:rt5]->(n1:l0:l10:l2:l3:l4:l5:l6:l7:l9 {k3: 'i8c', id: 90})";

  private static final String SETUP_2 = "UNWIND range(1, 5) AS i CREATE (n2 {k11: true, idx: i})-[:rt1]->(n3 {k3: 'vWW', k7: 1674497568, idx: i})";

  private static final String SETUP_3 = "UNWIND range(1, 118) AS i CREATE (:Dummy {id: i})";

  private static final String MATCH = "OPTIONAL MATCH (:l4:l7:l10:l9:l6:l0:l3:l2:l8 {k2: true, k6: '\\''}) -[{k0: 'AAAAAAAAAA', k1: true}]-> (n0) "
      + "-[r0:rt5]-> (n1 {k3: 'i8c'}), p0 = (n2 {k11: true}) -[]-> (n3 {k3: 'vWW', k7: 1674497568}), () WHERE true\n"
      + "WITH * WHERE n1 IS NOT NULL\n";

  private static final String LEFT = MATCH
      + "WITH *, labels(n1) AS labelsAtBoundary REMOVE n1:l9 RETURN labelsAtBoundary, count(*) AS occurrences";

  private static final String RIGHT = MATCH + """
      WITH collect({n0: n0, n1: n1, n2: n2, n3: n3, r0: r0, p0: p0}) AS rows
      UNWIND CASE WHEN size(rows) = 0 THEN [] ELSE range(0, size(rows) - 1) END AS i
      WITH rows[i] AS row, i
      WITH row.n0 AS n0, row.n1 AS n1, row.n2 AS n2, row.n3 AS n3, row.r0 AS r0, row.p0 AS p0 ORDER BY i
      FOREACH (n IN CASE WHEN n0 IS NULL THEN [] ELSE [n0] END | SET n.tmp = 'x' REMOVE n.tmp)
      FOREACH (n IN CASE WHEN n1 IS NULL THEN [] ELSE [n1] END | SET n.tmp = 'x' REMOVE n.tmp)
      FOREACH (n IN CASE WHEN n2 IS NULL THEN [] ELSE [n2] END | SET n.tmp = 'x' REMOVE n.tmp)
      FOREACH (n IN CASE WHEN n3 IS NULL THEN [] ELSE [n3] END | SET n.tmp = 'x' REMOVE n.tmp)
      WITH *, labels(n1) AS labelsAtBoundary REMOVE n1:l9 RETURN labelsAtBoundary, count(*) AS occurrences""";

  // the node all 150 rows share, read after an aggregation boundary: no MATCH is in flight in front of the write. The FOREACH
  // hands each row on with the node redirected to the record a label write of an earlier row replaced it with, as in the issue
  private static final String SHARED = "MATCH (s:Src) WITH collect(s) AS ns UNWIND range(1, 150) AS i WITH ns[0] AS n, i "
      + "FOREACH (x IN [1] | SET n.tmp = i) ";

  // Regression: #13655
  @Test
  void issueQueriesAgree() {
    database.transaction(() -> {
      database.command("opencypher", SETUP_1).close();
      database.command("opencypher", SETUP_2).close();
      database.command("opencypher", SETUP_3).close();
    });
    final List<String> left = new ArrayList<>();
    database.transaction(() -> left.addAll(groups(LEFT)));
    assertThat(left).hasSize(1);
    assertThat(left.getFirst()).contains("l9").endsWith("=655");

    // the LEFT query took l9 off: put it back
    database.transaction(() -> database.command("opencypher", "MATCH (n {k3: 'i8c'}) SET n:l9").close());

    final List<String> right = new ArrayList<>();
    database.transaction(() -> right.addAll(groups(RIGHT)));
    assertThat(right).containsExactlyElementsOf(left);
  }

  // Regression: #13655
  @Test
  void labelsProjectionSeesTheLabelsBeforeTheRemove() {
    assertThat(sharedNodeGroups("WITH n, labels(n) AS before REMOVE n:B RETURN before AS g, count(*) AS c"))
        .containsExactly("[A, B, Src]=150");
  }

  // Regression: #13655
  @Test
  void labelPredicateProjectionSeesTheLabelsBeforeTheRemove() {
    assertThat(sharedNodeGroups("WITH n, n:B AS before REMOVE n:B RETURN before AS g, count(*) AS c")).containsExactly("true=150");
  }

  // Regression: #13655
  @Test
  void labelFilterSeesTheLabelsBeforeTheRemove() {
    assertThat(sharedNodeGroups("WITH n, i WHERE n:B REMOVE n:B RETURN true AS g, count(*) AS c")).containsExactly("true=150");
  }

  // Regression: #13655
  @Test
  void labelPredicateProjectionSeesTheLabelsBeforeTheSet() {
    assertThat(sharedNodeGroups("WITH n, n:C AS before SET n:C RETURN before AS g, count(*) AS c")).containsExactly("false=150");
  }

  // Regression: #13655
  @Test
  void identityProjectionSeesTheNodeBeforeTheRemove() {
    // the label write moves the vertex to another type, so it changes its id: every row reads the id it had before
    assertThat(sharedNodeGroups("WITH n, elementId(n) AS before REMOVE n:B RETURN before AS g, count(*) AS c")).hasSize(1)
        .allMatch(group -> group.endsWith("=150"));
  }

  // Regression: #13655
  @Test
  void labelsProjectionSeesTheLabelsBeforeAForeachRemove() {
    assertThat(sharedNodeGroups("WITH n, labels(n) AS before FOREACH (x IN [1] | REMOVE n:B) RETURN before AS g, count(*) AS c"))
        .containsExactly("[A, B, Src]=150");
  }

  // Regression: #13655
  @Test
  void labelsProjectionSeesTheLabelsBeforeAForeachSet() {
    assertThat(sharedNodeGroups("WITH n, labels(n) AS before FOREACH (x IN [1] | SET n:C) RETURN before AS g, count(*) AS c"))
        .containsExactly("[A, B, Src]=150");
  }

  // Regression: #13655
  @Test
  void labelsProjectionSeesTheLabelsBeforeAMergeActionSet() {
    assertThat(sharedNodeGroups("WITH n, labels(n) AS before MERGE (n)-[:R]->(:T) ON MATCH SET n:C ON CREATE SET n:C "
        + "RETURN before AS g, count(*) AS c")).containsExactly("[A, B, Src]=150");
  }

  // Regression: #13655
  @Test
  void aLabelReadOfTheRowsOwnNodeKeepsStreaming() {
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 150) AS i CREATE (:Item:B {i: i})").close());
    // n is a grouping key: a different node on every row, so the write of a row cannot reach the read of another one
    final String query = "MATCH (n:Item) WITH n, count(*) AS c WITH n, labels(n) AS before REMOVE n:B RETURN count(*) AS c";
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("EAGER");
    }
    // a label read through another variable than the one written does conflict
    final String other = "MATCH (n:Item) WITH n, count(*) AS c WITH n, n AS m WITH n, labels(m) AS before REMOVE n:B RETURN count(*) AS c";
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + other)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("EAGER");
    }
  }

  // Regression: #13655
  @Test
  void mergeStartsFromTheNodeAnEarlierRowRelabelled() {
    // every row holds the node as it was collected: the ON CREATE label write of the first row replaced it, and the MERGE of
    // the next row has to start from the replacement instead of failing on the deleted record
    database.transaction(() -> database.command("opencypher", "CREATE (:Src:A:B)").close());
    database.transaction(() -> database.command("opencypher", "MATCH (s:Src) WITH collect(s) AS ns UNWIND range(1, 150) AS i "
        + "WITH ns[0] AS n, i MERGE (n)-[:R]->(:T) ON CREATE SET n:C ON MATCH SET n:C RETURN count(*)").close());
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Src)-[r:R]->(t:T) RETURN labels(n) AS l, count(*) AS c")) {
      final Result row = rs.next();
      assertThat(sortedLabels(row.getProperty("l"))).isEqualTo(List.of("A", "B", "C", "Src"));
      assertThat(row.<Long>getProperty("c")).isEqualTo(1L);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  private List<String> sharedNodeGroups(final String tail) {
    database.transaction(() -> database.command("opencypher", "CREATE (:Src:A:B)").close());
    final List<String> groups = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", SHARED + tail)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          groups.add(sortedLabels(r.getProperty("g")) + "=" + r.getProperty("c"));
        }
      }
    });
    return groups;
  }

  private List<String> groups(final String query) {
    final List<String> groups = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        groups.add(sortedLabels(r.getProperty("labelsAtBoundary")) + "=" + r.getProperty("occurrences"));
      }
    }
    return groups;
  }

  private static Object sortedLabels(final Object value) {
    if (value instanceof List<?> list) {
      final List<String> sorted = new ArrayList<>();
      for (final Object label : list)
        sorted.add(String.valueOf(label));
      sorted.sort(null);
      return sorted;
    }
    return value;
  }

  /**
   * Issue #12336: a Cypher label write rewrites the vertex under a new RID and keeps a statement-wide map from the original RID
   * to the replacement. Under {@code CALL { ... } IN TRANSACTIONS} each batch commits, and the engine handed the slot a
   * committed delete freed to a later insert: a plain {@code CREATE} of a later batch took the replaced vertex's RID, and a
   * later MATCH of the same statement that read the new vertex back was redirected to the old vertex's replacement, so the SET
   * landed on the wrong record. The slots of the replaced records are now held until the statement ends.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelWriteSlotReuse extends TestHelper {

    private static final String STATEMENT = """
        MATCH (n:A) CALL (n) { SET n:B REMOVE n:A } IN TRANSACTIONS OF 1 ROW
        WITH count(*) AS c
        CALL () { CREATE (:A {fresh: true}) } IN TRANSACTIONS OF 1 ROW
        WITH c
        MATCH (x:A {fresh: true}) SET x.touched = true
        RETURN x""";

    @Override
    protected void beginTest() {
      // One bucket, so the new A vertex is offered the slot the relabelled one freed
      database.command("sql", "CREATE VERTEX TYPE A BUCKETS 1");
      database.command("sql", "CREATE VERTEX TYPE B BUCKETS 1");
    }

    // Regression: #12336
    @Test
    void aCreateInALaterBatchIsNotRedirectedToTheReplacementOfTheRecordWhoseSlotItWasOffered() {
      final RID freed = createOriginal();

      final List<Result> rows = run(STATEMENT);

      assertThat(rows).hasSize(1);
      // The row answers the new A vertex, not the relabelled vertex its binding was redirected to
      final Vertex returned = rows.getFirst().<Identifiable>getProperty("x").asVertex();
      assertThat(returned.getTypeName()).isEqualTo("A");
      assertThat(returned.getBoolean("fresh")).isTrue();
      assertThat(returned.getIdentity()).isNotEqualTo(freed);

      // The SET reached the new A vertex, and the relabelled vertex was left alone
      assertThat(run("MATCH (x:A) RETURN x.fresh AS fresh, x.touched AS touched")).singleElement().satisfies(row -> {
        assertThat(row.<Boolean>getProperty("fresh")).isTrue();
        assertThat(row.<Boolean>getProperty("touched")).isTrue();
      });
      assertThat(run("MATCH (y:B) RETURN y.name AS name, y.touched AS touched")).singleElement().satisfies(row -> {
        assertThat(row.<String>getProperty("name")).isEqualTo("n1");
        assertThat(row.<Object>getProperty("touched")).isNull();
      });
    }

    // Regression: #12336
    /**
     * The hold lasts as long as the statement, not longer: once it ended the slot is the engine's again, which also shows the
     * test above is not vacuous - the engine does offer that slot to the next A vertex.
     */
    @Test
    void theSlotIsHeldOnlyWhileTheStatementRuns() {
      final RID freed = createOriginal();

      run(STATEMENT);

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(freed.getBucketId());
      assertThat(bucket.isPositionHeld(freed.getPosition())).isFalse();

      final RID[] next = new RID[1];
      database.begin();
      next[0] = database.newVertex("A").save().getIdentity();
      database.rollback();
      assertThat(next[0]).as("the next A vertex takes the slot the statement released").isEqualTo(freed);
    }

    // Regression: #12336
    /** PROFILE runs the statement through its own entry point, which ends the replacement map the same way. */
    @Test
    void aProfiledStatementReleasesTheSlotsItHeld() {
      final RID freed = createOriginal();

      run("PROFILE " + STATEMENT);

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(freed.getBucketId());
      assertThat(bucket.isPositionHeld(freed.getPosition())).isFalse();
      assertThat(run("MATCH (x:A) RETURN x.touched AS touched")).singleElement()
          .satisfies(row -> assertThat(row.<Boolean>getProperty("touched")).isTrue());
    }

    // Regression: #12336
    /** A statement that fails still gives the slots back. */
    @Test
    void aFailedStatementReleasesTheSlotsItHeld() {
      final RID freed = createOriginal();

      try {
        run("""
            MATCH (n:A) CALL (n) { SET n:B REMOVE n:A } IN TRANSACTIONS OF 1 ROW
            WITH count(*) AS c
            RETURN 1 / (c - c) AS boom""");
      } catch (final RuntimeException expected) {
        // division by zero after the batches committed
      }

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(freed.getBucketId());
      assertThat(bucket.isPositionHeld(freed.getPosition())).isFalse();
    }

    private RID createOriginal() {
      final Vertex[] original = new Vertex[1];
      database.transaction(() -> original[0] = database.newVertex("A").set("name", "n1").save());
      return original[0].getIdentity();
    }

    private List<Result> run(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }

  /**
   * Issue #14873: a label write in the {@code ON CREATE SET} / {@code ON MATCH SET} of a MERGE of the outer statement, or of a
   * MERGE inside a FOREACH of the outer statement, got no eager barrier against the MATCH still in flight in front of it, as a
   * plain {@code SET n:C} does. A label write rewrites the node under the type of its new label combination, and the scan of
   * {@code :A} meets the rewritten node again once that type exists: the statements answered 2899, 1501 and 2900 rows for 1500
   * :A nodes, where Neo4j answers 1500. The type of the combination is created first, as the issue does.
   */
  @Nested
  class MergeLabelActionAfterMatch extends TestHelper {
    private static final int SIZE = 1500;

    @Override
    protected void beginTest() {
      // the type of the nodes that carry both labels has to exist before the statement starts, and the label has to have held
      // more nodes than the statement scans, so the rewritten nodes land on pages the scan has not reached yet
      run("CREATE (:A:C {p: 0})");
      run("MATCH (n) DETACH DELETE n");
      run("UNWIND range(1, 9000) AS i CREATE (:A {p: i})");
      run("MATCH (n) DETACH DELETE n");
      run("UNWIND range(1, " + SIZE + ") AS i CREATE (:A {p: i})");
    }

    // Regression: #14873
    // The second column is the number of :A nodes the statement relabels: the first row creates the single :B node, so an
    // ON CREATE action runs once and an ON MATCH action for the 1499 rows after it
    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {//
        "MATCH (n:A) MERGE (m:B {k: 1}) ON MATCH SET n:C RETURN count(*) AS c; 1499",
        "MATCH (n:A) MERGE (m:B {k: 1}) ON CREATE SET n:C RETURN count(*) AS c; 1",
        "MATCH (n:A) MERGE (n)-[:R]->(:B) ON CREATE SET n:C RETURN count(*) AS c; 1500",
        "MATCH (n:A) MERGE (n)-[:R]->(:B) ON MATCH SET n:C ON CREATE SET n:C RETURN count(*) AS c; 1500",
        "MATCH (n:A) FOREACH (x IN [1] | MERGE (m:B {k: 1}) ON MATCH SET n:C) RETURN count(*) AS c; 1499",
        "MATCH (n:A) FOREACH (x IN [1] | MERGE (m:B {k: 1}) ON CREATE SET n:C) RETURN count(*) AS c; 1",
        "MATCH (n:A) FOREACH (x IN [1] | FOREACH (y IN [1] | MERGE (m:B {k: 1}) ON MATCH SET n:C)) RETURN count(*) AS c; 1499",
        "MATCH (n:A) SET n:C RETURN count(*) AS c; 1500" })
    void aLabelActionOfAMergeDoesNotMakeTheScanRepeatTheNodes(final String statement, final long relabelled) {
      assertThat(count(statement)).isEqualTo((long) SIZE);
      assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo((long) SIZE);
      assertThat(count("MATCH (n:A:C) RETURN count(n) AS c")).isEqualTo(relabelled);
      assertThat(explain(statement)).contains("EAGER");
    }

    /**
     * The node the MERGE matches can carry any label besides the ones its pattern names, so a label action of the MERGE's own
     * variable can rewrite a node the scan in flight enumerates: {@code (:A:B {k: 1})} is met by the scan of :A.
     */
    // Regression: #14873
    @Test
    void anOnMatchLabelActionOfTheMergedNodeDoesNotMakeTheScanRepeatIt() {
      run("CREATE (:A:B:C {tmp: true})");
      run("MATCH (n {tmp: true}) DELETE n");
      run("CREATE (:A:B {k: 1, p: 0})");
      final String statement = "MATCH (n:A) MERGE (m:B {k: 1}) ON MATCH SET m:C RETURN count(*) AS c";
      assertThat(count(statement)).isEqualTo(SIZE + 1L);
      assertThat(count("MATCH (n:A:B:C) RETURN count(n) AS c")).isEqualTo(1L);
      assertThat(explain(statement)).contains("EAGER");
    }

    /**
     * A node the MERGE creates holds the labels of its pattern and nothing else, so its {@code ON CREATE SET} label is met by a
     * read in flight only when that read names one of the labels the node ends with. The bulk-load shape, a MATCH feeding a MERGE
     * that tags what it creates, keeps streaming.
     */
    // Regression: #14873
    @Test
    void anOnCreateLabelActionOfTheCreatedNodeIsWeighedByTheLabelsItEndsWith() {
      final String tagged = "MATCH (n:A) MERGE (m:B {k: n.p}) ON CREATE SET m:New RETURN count(*) AS c";
      assertThat(explain(tagged)).doesNotContain("EAGER");
      assertThat(count(tagged)).isEqualTo((long) SIZE);
      assertThat(count("MATCH (m:B:New) RETURN count(m) AS c")).isEqualTo((long) SIZE);

      // the label the action adds is the one the scan reads: the created node becomes a node of the scan
      run("CREATE (:A:D {tmp: true})");
      run("MATCH (n {tmp: true}) DELETE n");
      final String scanned = "MATCH (n:A) MERGE (m:D {k: n.p}) ON CREATE SET m:A RETURN count(*) AS c";
      assertThat(explain(scanned)).contains("EAGER");
      assertThat(count(scanned)).isEqualTo((long) SIZE);
      assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo(2L * SIZE);

      // a dynamic label can be any label, and a node an earlier clause bound can carry any label already
      assertThat(explain("MATCH (n:A) MERGE (m:B {k: n.p}) ON CREATE SET m:$('A') RETURN count(*) AS c")).contains("EAGER");
      assertThat(explain("MATCH (n:A) MATCH (o:B) MERGE (o)-[:R]->(:E) ON CREATE SET o:New RETURN count(*) AS c")).contains("EAGER");
      // with no read in flight there is nothing to protect
      assertThat(explain("UNWIND range(1, 10) AS i MERGE (m:B {k: i}) ON CREATE SET m:New ON MATCH SET m:Old RETURN count(*) AS c"))
          .doesNotContain("EAGER");
    }

    /**
     * A node holds the labels its type inherits too: a node of a type that extends A is a node of A, and the scan of :A meets it.
     * The first column is what the statement writes its nodes as.
     */
    // Regression: #14873
    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {//
        // the pattern's label extends :A, and the action is part of the save that creates the node
        "B:New; MATCH (n:A) MERGE (m:B {k: coalesce(n.p, 0)}) ON CREATE SET m:New RETURN count(*) AS c",
        // the label of the action brings a property of its own, so the action runs on the saved node
        "B:Typed; MATCH (n:A) MERGE (m:B {k: coalesce(n.p, 0)}) ON CREATE SET m:Typed RETURN count(*) AS c",
        // the label the action adds is the one that extends :A
        "E:B; MATCH (n:A) MERGE (m:E {k: coalesce(n.p, 0)}) ON CREATE SET m:B RETURN count(*) AS c",
        "E:Deep; MATCH (n:A) MERGE (m:E {k: coalesce(n.p, 0)}) ON CREATE SET m:Deep RETURN count(*) AS c",
        // no label action at all
        "B; MATCH (n:A) MERGE (m:B {k: coalesce(n.p, 0)}) RETURN count(*) AS c",
        "B; MATCH (n:A) FOREACH (x IN [1] | CREATE (:B)) RETURN count(*) AS c",
        "B; MATCH (n:A) CALL { CREATE (:B) } RETURN count(*) AS c" })
    void aNodeWrittenUnderATypeThatExtendsTheScannedOneDoesNotFeedTheScan(final String written, final String statement) {
      createTypesAroundA();
      // the type the statement writes under has to hold pages before it starts, so its nodes land where the scan has yet to read
      run("UNWIND range(1, 9000) AS i CREATE (:" + written + " {tmp: true})");
      run("MATCH (n {tmp: true}) DELETE n");

      assertThat(count(statement)).isEqualTo((long) SIZE);
      assertThat(explain(statement)).contains("EAGER");
    }

    // Regression: #14873
    @Test
    void aNodeWrittenUnderATypeThatDoesNotExtendTheScannedOneKeepsStreaming() {
      createTypesAroundA();
      // the type of :A:New extends both, which does not make a :New node an :A node
      run("CREATE (:A:New {tmp: true})");
      run("MATCH (n {tmp: true}) DELETE n");

      assertThat(explain("MATCH (n:A) MERGE (m:E {k: n.p}) ON CREATE SET m:New RETURN count(*) AS c")).doesNotContain("EAGER");
      // a node of the super type is not a node of the sub type
      assertThat(explain("MATCH (n:B) MERGE (m:A {k: n.p}) ON CREATE SET m:New RETURN count(*) AS c")).doesNotContain("EAGER");
    }

    private void createTypesAroundA() {
      database.command("sql", "CREATE VERTEX TYPE B EXTENDS A");
      database.command("sql", "CREATE VERTEX TYPE Deep EXTENDS B");
      database.command("sql", "CREATE VERTEX TYPE E");
      database.command("sql", "CREATE VERTEX TYPE New");
      database.command("sql", "CREATE VERTEX TYPE Typed");
      database.command("sql", "CREATE PROPERTY Typed.extra STRING");
    }

    private void run(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private String explain(final String cypher) {
      try (final ResultSet plan = database.command("opencypher", "EXPLAIN " + cypher)) {
        return plan.next().getProperty("executionPlanAsString");
      }
    }

    private long count(final String cypher) {
      final long[] count = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          count[0] = ((Number) rs.next().getProperty("c")).longValue();
        }
      });
      return count[0];
    }
  }

  /**
   * Issue #13477: a Cypher label write rewrites the vertex under the composite type, which inherits the UNIQUE index of the
   * original label. The copy used to be saved while the original was still live in the same transaction, so the copy's key
   * met the original's key in the inherited index and the statement failed with a {@link DuplicatedKeyException}. Neo4j
   * accepts these statements. The original (and its edges) is now deleted before the copy (and its edges) is written.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class LabelWriteUniqueConstraint extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Item) REQUIRE n.id IS UNIQUE");
    }

    // Regression: #13477
    @Test
    void mergeThenSetLabelOnAKeyCreatedInTheSameStatement() {
      database.command("opencypher", """
          UNWIND [{id:'item-0', v:0}, {id:'item-1', v:1}] AS item
          MERGE (i:Item{id: item.id}) SET i.v = item.v, i:Container""");

      assertItemsAreContainers(Map.of("item-0", 0L, "item-1", 1L));
      assertUniquenessStillEnforced();
    }

    // Regression: #13477
    @Test
    void mergeThenSetLabelInsideAnExplicitTransaction() {
      database.transaction(() -> database.command("opencypher", """
          UNWIND [{id:'item-0', v:0}, {id:'item-1', v:1}] AS item
          MERGE (i:Item{id: item.id}) SET i.v = item.v, i:Container"""));

      assertItemsAreContainers(Map.of("item-0", 0L, "item-1", 1L));
      assertUniquenessStillEnforced();
    }

    // Regression: #13477
    @Test
    void setLabelOnCommittedVerticesUpdatedInTheSameStatement() {
      database.command("opencypher", "CREATE (:Item {id:'item-0', v:0}), (:Item {id:'item-1', v:1})");

      database.command("opencypher", "MATCH (i:Item) SET i.v = i.v + 10, i:Container");

      assertItemsAreContainers(Map.of("item-0", 10L, "item-1", 11L));
      assertUniquenessStillEnforced();
    }

    // Regression: #13477
    @Test
    void setLabelOnAVertexCreatedEarlierInTheSameTransaction() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Item {id:'item-0', v:0}), (:Item {id:'item-1', v:1})");
        database.command("opencypher", "MATCH (i:Item) SET i:Container");
      });

      assertItemsAreContainers(Map.of("item-0", 0L, "item-1", 1L));
      assertUniquenessStillEnforced();
    }

    // Regression: #13477
    @Test
    void edgesWithAUniqueKeyAndASelfLoopAreMigratedInTheSameTransaction() {
      database.command("sql", "CREATE EDGE TYPE LINK IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY LINK.key IF NOT EXISTS STRING");
      database.command("sql", "CREATE INDEX IF NOT EXISTS ON LINK (key) UNIQUE");

      database.transaction(() -> {
        database.command("opencypher", """
            CREATE (a:Item {id:'item-0', v:0}), (b:Other {name:'b'}), (c:Other {name:'c'})
            CREATE (a)-[:LINK {key:'out'}]->(b), (c)-[:LINK {key:'in'}]->(a), (a)-[:LINK {key:'self'}]->(a)""");
        database.command("opencypher", "MATCH (i:Item {id:'item-0'}) SET i:Container");
      });

      assertItemsAreContainers(Map.of("item-0", 0L));
      final List<String> links = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s)-[r:LINK]->(t) RETURN r.key AS key, labels(s) AS s, labels(t) AS t ORDER BY key")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          links.add(row.getProperty("key") + ":" + sorted(row.getProperty("s")) + "->" + sorted(row.getProperty("t")));
        }
      }
      assertThat(links).containsExactly(//
          "in:[Other]->[Container, Item]",//
          "out:[Container, Item]->[Other]",//
          "self:[Container, Item]->[Container, Item]");

      // the unique index of the edges still holds every key once and still refuses a duplicate
      assertThat(count("MATCH ()-[r:LINK]->() RETURN count(r) AS c")).isEqualTo(3L);
      assertRefusedAsDuplicate("MATCH (b:Other {name:'b'}), (c:Other {name:'c'}) CREATE (b)-[:LINK {key:'self'}]->(c)");
    }

    // Regression: #13477
    @Test
    void edgesWithAUniqueKeyOfAVertexWithoutUniqueKeysAreMigratedInTheSameTransaction() {
      database.command("sql", "CREATE EDGE TYPE LINK IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY LINK.key IF NOT EXISTS STRING");
      database.command("sql", "CREATE INDEX IF NOT EXISTS ON LINK (key) UNIQUE");

      database.transaction(() -> {
        database.command("opencypher", """
            CREATE (a:Plain {name:'a'}), (b:Other {name:'b'})
            CREATE (a)-[:LINK {key:'out'}]->(b), (b)-[:LINK {key:'in'}]->(a), (a)-[:LINK {key:'self'}]->(a)""");
        database.command("opencypher", "MATCH (p:Plain) SET p:Tagged");
      });

      assertThat(count("MATCH (p:Plain:Tagged)-[r:LINK]-() RETURN count(DISTINCT r) AS c")).isEqualTo(3L);
      assertThat(count("MATCH ()-[r:LINK]->() RETURN count(r) AS c")).isEqualTo(3L);
      assertRefusedAsDuplicate("MATCH (b:Other {name:'b'}) CREATE (b)-[:LINK {key:'out'}]->(b)");
    }

    // Regression: #13477
    /**
     * The rewrite now deletes the original before it saves the copy, so a copy refused by a UNIQUE index of the NEW label fails
     * after the delete. The refused statement must still leave nothing behind: the original vertex and its edge are rolled
     * back into place, under the old label, in an auto-commit statement and in an explicit transaction alike.
     */
    @Test
    void labelWriteRefusedByAUniqueIndexOfTheNewLabelLeavesTheOriginalInPlace() {
      database.command("opencypher", "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Container) REQUIRE n.code IS UNIQUE");
      database.command("opencypher", "CREATE (:Container {code:'taken'})");
      database.command("opencypher", "CREATE (:Item {id:'item-0', v:0, code:'taken'})-[:LINK {key:'out'}]->(:Other {name:'b'})");

      assertRefusedAsDuplicate("MATCH (i:Item {id:'item-0'}) SET i:Container");
      assertOriginalStillInPlace();

      assertRefusedAsDuplicate(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (i:Item {id:'item-0'}) SET i.v = 1, i:Container")));
      assertOriginalStillInPlace();
    }

    private void assertOriginalStillInPlace() {
      assertThat(count("MATCH (i:Item {id:'item-0', v:0})-[:LINK {key:'out'}]->(:Other {name:'b'}) RETURN count(i) AS c"))
          .isEqualTo(1L);
      assertThat(count("MATCH (i:Item) RETURN count(i) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (c:Container) RETURN count(c) AS c")).isEqualTo(1L);
      assertThat(count("MATCH ()-[r:LINK]->() RETURN count(r) AS c")).isEqualTo(1L);
    }

    private void assertItemsAreContainers(final Map<String, Long> expected) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (i:Item) RETURN i.id AS id, i.v AS v, labels(i) AS labels")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(sorted(row.getProperty("labels"))).containsExactly("Container", "Item");
          final String id = row.getProperty("id");
          assertThat(((Number) row.getProperty("v")).longValue()).isEqualTo(expected.get(id));
          rows.add(id);
        }
      }
      assertThat(rows).containsExactlyInAnyOrderElementsOf(expected.keySet());
      assertThat(count("MATCH (c:Container) RETURN count(c) AS c")).isEqualTo((long) expected.size());
    }

    private void assertUniquenessStillEnforced() {
      assertRefusedAsDuplicate("CREATE (:Item {id:'item-0'})");
      assertRefusedAsDuplicate("CREATE (:Container:Item {id:'item-0'})");
      assertThat(count("MATCH (i:Item {id:'item-0'}) RETURN count(i) AS c")).isEqualTo(1L);
    }

    private void assertRefusedAsDuplicate(final String statement) {
      assertRefusedAsDuplicate(() -> database.command("opencypher", statement));
    }

    private void assertRefusedAsDuplicate(final ThrowingCallable write) {
      assertThatThrownBy(write).satisfies(e -> {
        Throwable cause = e;
        while (cause != null && !(cause instanceof DuplicatedKeyException))
          cause = cause.getCause();
        assertThat(cause).as("a DuplicatedKeyException in the cause chain of %s", e).isNotNull();
      });
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private static List<String> sorted(final Object labels) {
      final List<String> list = new ArrayList<>();
      for (final Object label : (List<?>) labels)
        list.add(label.toString());
      list.sort(null);
      return list;
    }
  }

  /**
   * Covers the degree guard of issue #6335. A Cypher label write maps to an ArcadeDB type change, and a record's type
   * comes from the bucket it lives in, so there is no in-place retype: the vertex is rewritten under the new type and
   * every incident edge is re-created, which makes {@code SET n:Label} a write proportional to degree that also
   * changes the RID of the vertex and of all of its edges.
   * <p>
   * That cannot be fixed while a label is a type, so it is made visible instead: it is counted and logged above
   * {@code arcadedb.opencypher.labelWriteDegreeWarning}, and refused above
   * {@code arcadedb.opencypher.labelWriteDegreeLimit} - which is off by default, because the rewrite is slow rather
   * than wrong and refusing it has to be the operator's choice.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelWriteDegreeGuard {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-label-write-degree-6335");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Hub {k:'h'})");
        for (int i = 0; i < 5; i++)
          database.command("opencypher", "CREATE (:Leaf {k:'l" + i + "'})");
        database.command("opencypher", "MATCH (h:Hub), (l:Leaf) CREATE (h)-[:LINK]->(l)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6335
    @Test
    void theLimitIsOffByDefaultSoALabelWriteOnAHubStillRuns() {
      assertThat(database.getConfiguration().getValueAsInteger(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT))
          .isZero();
      database.command("opencypher", "MATCH (h:Hub) SET h:Popular");
      assertThat(labelsOfHub()).contains("Hub", "Popular");
      assertThat(degreeOfHub()).isEqualTo(5);
    }

    // Regression: #6335
    @Test
    void aLabelWriteAboveTheLimitIsRefusedBeforeAnythingMoves() {
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 4);
      try {
        assertThatThrownBy(() -> database.command("opencypher", "MATCH (h:Hub) SET h:Popular"))
            .isInstanceOf(CommandExecutionException.class)
            .hasMessageContaining("labelWriteDegreeLimit");

        // Refused before any record moved: the hub still has its original type and all of its edges.
        assertThat(labelsOfHub()).containsExactly("Hub");
        assertThat(degreeOfHub()).isEqualTo(5);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 0);
      }
    }

    // Regression: #6335
    @Test
    void aRemoveOfALabelIsGuardedTheSameWay() {
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 4);
      try {
        assertThatThrownBy(() -> database.command("opencypher", "MATCH (h:Hub) REMOVE h:Hub"))
            .isInstanceOf(CommandExecutionException.class)
            .hasMessageContaining("labelWriteDegreeLimit");
        assertThat(labelsOfHub()).containsExactly("Hub");
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 0);
      }
    }

    // Regression: #6335
    @Test
    void aLabelWriteAtOrBelowTheLimitIsAllowed() {
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 5);
      try {
        database.command("opencypher", "MATCH (h:Hub) SET h:Popular");
        assertThat(labelsOfHub()).contains("Hub", "Popular");
        assertThat(degreeOfHub()).isEqualTo(5);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 0);
      }
    }

    // Regression: #6335
    @Test
    void crossingTheWarningThresholdReportsWithoutRefusing() {
      final CapturingLogger captured = new CapturingLogger();
      final Logger previous = LogManager.instance().getLogger();
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_WARNING, 1);
      LogManager.instance().setLogger(captured);
      try {
        database.command("opencypher", "MATCH (h:Hub) SET h:Popular");
        assertThat(labelsOfHub()).contains("Hub", "Popular");
        assertThat(degreeOfHub()).isEqualTo(5);
      } finally {
        LogManager.instance().setLogger(previous);
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_WARNING, 10_000);
      }

      // "Silent" is the failure mode the whole issue is about, so the warning is asserted rather than assumed: without
      // this, deleting the log call would leave every other assertion here green.
      assertThat(captured.warnings)
          .as("a label write past the threshold has to say so")
          .anySatisfy(record -> {
            assertThat(record.message).contains("Cypher label write on");
            assertThat(record.args).contains("Hub", "Hub~Popular", 5L);
          });
    }

    // Regression: #6335
    @Test
    void aSelfLoopIsCountedOnceBecauseItIsMigratedOnce() {
      // countEdges(BOTH) sums the two edge lists, so a self-loop - present in both - counts twice, while the migration
      // re-creates it once. The guard has to refuse on the number it would report, or the limit and the warning
      // disagree about the same vertex: here 6 edges are migrated, and countEdges(BOTH) would have said 7.
      database.transaction(() -> database.command("opencypher", "MATCH (h:Hub) CREATE (h)-[:LINK]->(h)"));

      final CapturingLogger captured = new CapturingLogger();
      final Logger previous = LogManager.instance().getLogger();
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 6);
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_WARNING, 1);
      LogManager.instance().setLogger(captured);
      try {
        database.command("opencypher", "MATCH (h:Hub) SET h:Popular");
        assertThat(labelsOfHub()).contains("Hub", "Popular");
        assertThat(degreeOfHub()).isEqualTo(6); // 5 leaves + the self-loop, which relationship uniqueness yields once
      } finally {
        LogManager.instance().setLogger(previous);
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_WARNING, 10_000);
        database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 0);
      }

      assertThat(captured.warnings)
          .as("the warning counts the edges the write re-created, the self-loop once")
          .anySatisfy(record -> assertThat(record.args).contains(6L));
    }

    /** A log record as {@link Logger} receives it, kept only for what these assertions read. */
    private record LogRecord(Level level, String message, List<Object> args) {
    }

    /**
     * Captures WARNING records so a test can assert that something was reported. {@link LogManager#setLogger} documents
     * this as its intended use; the previous logger is always put back.
     * <p>
     * The logger is process-wide, as are the {@code GlobalConfiguration} values these tests set, so this class assumes
     * the sequential execution the module runs under - {@code forkCount=1}, {@code reuseForks=true}, and no JUnit
     * parallel configuration. If class-level parallelism is ever turned on for {@code engine}, this capture has to
     * move to a per-test logger rather than a swap of the global one.
     */
    private static final class CapturingLogger implements Logger {
      private final List<LogRecord> warnings = Collections.synchronizedList(new ArrayList<>());

      // Both overloads record directly: delegating from the fixed-arity one to the varargs one would resolve back to
      // itself (the fixed arity is the exact match) and recurse until the stack gives out.
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4,
          final Object arg5, final Object arg6, final Object arg7, final Object arg8, final Object arg9,
          final Object arg10, final Object arg11, final Object arg12, final Object arg13, final Object arg14,
          final Object arg15, final Object arg16, final Object arg17) {
        record(level, message, new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12,
            arg13, arg14, arg15, arg16, arg17 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object... args) {
        record(level, message, args);
      }

      /** Keeps the non-null arguments, with a RID as its string so an assertion can name it without a live record. */
      private void record(final Level level, final String message, final Object[] args) {
        if (level != Level.WARNING)
          return;
        final List<Object> present = new ArrayList<>();
        if (args != null)
          for (final Object arg : args)
            if (arg != null)
              present.add(arg instanceof RID rid ? rid.toString() : arg);
        warnings.add(new LogRecord(level, message, present));
      }

      @Override
      public void flush() {
      }
    }

    private List<String> labelsOfHub() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (h {k:'h'}) RETURN labels(h) AS l")) {
        assertThat(rs.hasNext()).isTrue();
        final List<String> labels = new ArrayList<>(rs.next().getProperty("l"));
        Collections.sort(labels);
        return labels;
      }
    }

    private long degreeOfHub() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (h {k:'h'})-[r]-() RETURN count(r) AS c")) {
        assertThat(rs.hasNext()).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }
  }
}
