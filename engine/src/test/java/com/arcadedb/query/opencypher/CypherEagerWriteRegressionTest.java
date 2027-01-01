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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.WrittenCopy;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the eager barrier between openCypher writes and later reads: absorbed SETs, property write
 * barriers, held nodes observing later writes, the row order of writes and writes before CALL IN TRANSACTIONS.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherEagerWriteRegressionTest {
  /**
   * Issue #8809: a SET that MERGE/CREATE absorbs (#8735) must not also run as a SET step of its own, and the eager barrier
   * of #8733 must still go in front of a later MATCH that reads the property the absorbed SET writes. Both at once.
   */
  @Nested
  class AbsorbedSetWithEagerBarrier extends TestHelper {
    private static final String  EAGER    = "EAGER";
    // A SET step prints as "+ SET ..." at the start of its line; MERGE's own "ON CREATE SET" does not match
    private static final Pattern SET_STEP = Pattern.compile("(?m)^\\s*\\+ SET\\b");

    // Regression: #8809
    @Test
    void absorbedMergeSetIsNotAlsoPlannedAsASetStep() {
      final String plan = explain("UNWIND $rows AS r MERGE (v:V8809a {id: r.id}) SET v.name = r.name", Map.of("rows", rows(0, 2)));
      assertThat(SET_STEP.matcher(plan).find()).as(plan).isFalse();
    }

    // Regression: #8809
    @Test
    void absorbedCreateSetIsNotAlsoPlannedAsASetStep() {
      final String plan = explain("UNWIND $rows AS r CREATE (v:V8809b {id: r.id}) SET v.name = r.name", Map.of("rows", rows(0, 2)));
      assertThat(SET_STEP.matcher(plan).find()).as(plan).isFalse();
    }

    // Regression: #8809
    @Test
    void absorbedSetKeepsTheBarrierForALaterReadAndWritesEachNewNodeOnce() {
      final String query = "UNWIND $rows AS r MERGE (v:V8809c {id: r.id}) SET v.k = true WITH v MATCH (m:V8809c {k: true}) RETURN count(*) AS c";
      final String plan = explain(query, Map.of("rows", rows(0, 2)));
      assertThat(plan).as(plan).contains(EAGER);
      assertThat(SET_STEP.matcher(plan).find()).as(plan).isFalse();

      database.transaction(() -> {
        final long before = updates(database);
        try (final ResultSet rs = database.command("opencypher", query, Map.of("rows", rows(0, 10)))) {
          // every one of the 10 rows sees all 10 nodes the absorbed SET marked, because the barrier drained the writes first
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(100L);
        }
        assertThat(updates(database) - before).isZero();
      });
    }

    // Regression: #8809
    @Test
    void absorbedSetAfterAReadKeepsTheBarrierAndWritesEachNewNodeOnce() {
      database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:A8809 {id: i})").close();
      final String query = "MATCH (a:A8809) MERGE (n:X8809 {id: a.id}) SET n.k = true WITH n MATCH (m:X8809 {k: true}) RETURN count(*) AS c";
      assertThat(explain(query, Map.of())).contains(EAGER);

      database.transaction(() -> {
        final long before = updates(database);
        try (final ResultSet rs = database.command("opencypher", query)) {
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(100L);
        }
        assertThat(updates(database) - before).isZero();
      });
    }

    // Regression: #8809
    @Test
    void absorbedSetCountsEachAssignedPropertyOnce() {
      try (final ResultSet rs = database.command("opencypher", "CREATE (v:V8809d {id: 1}) SET v.name = 'x', v.other = 2")) {
        while (rs.hasNext())
          rs.next();
        assertThat(rs.getStatistics().orElseThrow().getPropertiesSet()).isEqualTo(3);
      }
    }

    private String explain(final String query, final Map<String, Object> params) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query, params)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private static long updates(final Database db) {
      return ((Number) db.getStats().get("updateRecord")).longValue();
    }

    private static List<Map<String, Object>> rows(final int from, final int to) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = from; i < to; i++)
        rows.add(Map.of("id", (long) i, "name", "n" + i));
      return rows;
    }
  }

  /**
   * Issue #8733: a MATCH that reads a property an earlier clause writes needs an eager barrier in front of it, and one
   * that reads nothing the writes touched must keep streaming. Checked on the plan, because the row-level symptom depends on
   * how many rows the consumer above pulls at a time.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EagerPropertyWriteBarrier extends TestHelper {
    private static final String EAGER = "EAGER";

    // Regression: #8733
    @Test
    void matchReadingAKeyWrittenByAnAbsorbedMergeSetIsEager() {
      assertThat(explain("MATCH (a:A) MERGE (n:X {id: a.id}) SET n.k = true WITH n MATCH (m {k: true}) RETURN count(*) AS c")).contains(EAGER);
    }

    // Regression: #8733
    @Test
    void matchReadingAKeyWrittenByMergeOnMatchIsEager() {
      assertThat(explain("MATCH (a:A) MERGE (n:X {id: a.id}) ON MATCH SET n.k = true WITH n MATCH (m {k: true}) RETURN count(*) AS c")).contains(EAGER);
    }

    // Regression: #8733
    @Test
    void matchReadingAKeyWrittenBySetIsEager() {
      assertThat(explain("MATCH (a:A) SET a.k = 1 WITH a MATCH (m {k: 1}) RETURN count(*) AS c")).contains(EAGER);
    }

    // Regression: #8733
    @Test
    void matchReadingAKeyWrittenByRemoveIsEager() {
      assertThat(explain("MATCH (a:A) REMOVE a.k WITH a MATCH (m) WHERE m.k IS NULL RETURN count(*) AS c")).contains(EAGER);
    }

    // Regression: #8733
    @Test
    void mapWriteIsEagerForAnyKeyRead() {
      assertThat(explain("MATCH (a:A) SET a += {z: 1} WITH a MATCH (m {k: 1}) RETURN count(*) AS c")).contains(EAGER);
      assertThat(explain("MATCH (a:A) SET a = {z: 1} WITH a MATCH (m {k: 1}) RETURN count(*) AS c")).contains(EAGER);
    }

    // Regression: #8733
    @Test
    void matchReadingAnUnrelatedKeyStaysStreaming() {
      assertThat(explain("MATCH (a:A) SET a.k = 1 WITH a MATCH (m {other: 1}) RETURN count(*) AS c")).doesNotContain(EAGER);
    }

    // Regression: #8733
    @Test
    void labelWriteWithNoReadInFlightNeedsNoBarrier() {
      assertThat(explain("UNWIND [1,2] AS i CREATE (n:A) SET n:B RETURN count(*) AS c")).doesNotContain(EAGER);
    }

    // Regression: #8733
    @Test
    void labelWriteAfterAMatchIsEager() {
      assertThat(explain("MATCH (a:A) SET a:B RETURN count(*) AS c")).contains(EAGER);
      assertThat(explain("MATCH (a:A) REMOVE a:B RETURN count(*) AS c")).contains(EAGER);
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression tests for GitHub issue #7171: inserting empty {@code FOREACH} clauses into a query changed its
   * row count, from 480 rows to 474.
   * <p>
   * An empty FOREACH runs no body at all, so it cannot change anything - and it did not. What it changed was
   * the plan around it: a FOREACH followed by a clause that reads the graph is eager (issue #6922), so it
   * drained the MATCH before the write procedure behind it ran, and accidentally supplied a read/write barrier
   * the query was missing. 474 is the correct answer - the pattern matched 79 edges before the query wrote
   * anything, and 79 x 3 {@code alias0} values x 2 {@code n1} bindings is 474. The six extra rows the query
   * without the FOREACH clauses returned were the {@code rt2} edges {@code merge.relationship} had itself just
   * created, re-read by an enumeration that had not yet run when they appeared.
   * <p>
   * openCypher requires a query's reads to be unaffected by that query's own writes, so the fix is the barrier
   * itself rather than the FOREACH: see {@code CypherEagernessAnalyzer} for where it goes and, just as
   * importantly, where it must not.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EagerWriteBarrier {
    /** The reporter's graph: 45 vertices carrying up to twelve labels each, and 78 {@code R} edges. */
    private static final String CREATE_NODES = "CREATE (:l6:l7:l0:l1:l2:l4:l8:l5:l11:l9:l3:l10 {id: 1}), (:l1:l3:l4:l8:l10:l0:l2:l7:l11:l6:l9 {id: 3}), (:l7:l5:l8:l1:l10:l6:l9:l11:l4:l3 {id: 5}), (:l4:l2:l8:l9:l0:l7:l3:l6:l11:l5:l10 {id: 7}), (:l3:l6:l7 {id: 8}), (:l3:l8:l2:l9:l10:l5:l6:l7 {id: 17}), (:l1:l0:l5:l10:l3:l2:l11:l6:l4 {id: 22}), (:l3:l8:l4:l10:l2:l7:l5:l11:l6:l9 {id: 23}), (:l10:l8:l4:l7:l6:l5 {id: 24}), (:l0:l7:l5:l6:l11:l10 {id: 26}), (:l0:l6:l7:l11:l10:l8 {id: 29}), (:l7:l8:l2:l0:l10:l11:l1 {id: 32}), (:l9:l6:l3:l8:l5:l2:l10:l0:l4:l7:l1:l11 {id: 34}), (:l11:l9:l8:l4 {id: 39}), (:l1:l10:l11:l0:l4:l6:l3:l9:l5:l7 {id: 41}), (:l1:l6:l5:l10:l8:l11:l9:l3:l0 {id: 46}), (:l5:l9:l6:l1:l2:l11:l0 {id: 47}), (:l11:l10:l2:l5:l0:l7:l6:l8:l3:l9 {id: 48, k0: ['EccO', 'Ng1RgDR', 'KLaHa4c']}), (:l11:l10:l2:l5:l0:l7:l6:l8:l3:l9 {id: 49, k0: ['EccO', 'Ng1RgDR', 'KLaHa4c']}), (:l3:l1 {id: 52}), (:l10:l11:l3:l7:l9 {id: 53}), (:l1:l6:l10 {id: 55}), (:l1:l8:l4:l3 {id: 58}), (:l5:l0:l2:l3:l6:l9:l1:l10:l11:l7 {id: 61}), (:l4:l8:l6:l7:l9:l2:l5:l11 {id: 63}), (:l8:l1:l5:l7:l10:l2:l6:l0:l11 {id: 65}), (:l10:l5:l8 {id: 68}), (:l2:l3 {id: 70}), (:l3:l8:l2:l1:l11:l7:l10 {id: 72}), (:l10:l6:l0:l3:l2:l7:l9:l11 {id: 75}), (:l7:l8:l5:l10:l6:l11:l0 {id: 76}), (:l11:l3:l4:l8:l6:l7 {id: 77}), (:l11:l6:l2:l5:l10:l1:l9:l3:l4 {id: 78}), (:l7:l6:l11:l5:l2:l8 {id: 80}), (:l10:l6:l2:l4:l5:l1:l3:l8:l9:l7:l0:l11 {id: 87}), (:l5:l7:l10:l9:l3 {id: 92}), (:l11:l9:l0:l6:l4:l3:l2:l1:l10:l8:l5 {id: 94}), (:l0:l1:l10:l3:l11:l5:l9:l8:l7:l2:l4:l6 {id: 96}), (:l0:l6:l3 {id: 97}), (:l2:l4:l9:l7:l3:l10:l6:l11:l5 {id: 105, k1: false, k3: 'vfn', k7: 1727121251}), (:l7:l0:l10:l11:l8:l6:l9:l3:l1:l5 {id: 106}), (:l8:l2:l7:l1:l3:l10:l11:l9:l0:l4:l6:l5 {id: 110}), (:l6:l8 {id: 114}), (:l11:l9:l8:l6:l10:l3:l7:l4:l2 {id: 117}), (:l3:l11:l7:l10:l8:l0:l1:l6:l2:l9 {id: 127})";
    private static final String CREATE_EDGES = "UNWIND [[22, 61], [96, 114], [127, 114], [46, 34], [17, 17], [46, 105], [29, 29], [96, 77], [55, 117], [114, 39], [127, 46], [117, 63], [22, 87], [8, 22], [5, 78], [34, 17], [22, 80], [80, 49], [97, 32], [117, 58], [75, 5], [7, 17], [26, 76], [63, 53], [29, 61], [47, 41], [24, 87], [127, 94], [80, 127], [105, 46], [65, 76], [96, 32], [94, 114], [87, 114], [77, 17], [17, 17], [24, 24], [75, 23], [114, 58], [114, 114], [80, 127], [17, 72], [78, 72], [1, 68], [5, 1], [5, 94], [78, 58], [5, 5], [17, 114], [105, 32], [24, 29], [117, 110], [41, 92], [106, 76], [77, 5], [17, 49], [3, 94], [7, 61], [17, 70], [78, 78], [46, 87], [80, 46], [49, 49], [46, 29], [63, 63], [26, 46], [75, 75], [26, 49], [97, 49], [117, 58], [8, 32], [46, 3], [17, 17], [17, 17], [127, 94], [46, 97], [17, 52], [61, 24], [114, 68]] AS edge MATCH (s {id: edge[0]}), (t {id: edge[1]}) CREATE (s)-[:R]->(t)";

    /** The reporter's query, verbatim. */
    private static final String WITHOUT_FOREACH = """
        FOR alias0 IN [-598838671,-1233757578,-1797380024]
        MATCH p0 = (:l3|l8) <-[r0]- (:l6),
          (n0 {k7: 1727121251, k1: false}),
          (n1:l9&l3&l8&l10&l5&l0&l6&l2&l11&l7
              {k0: ["EccO", "Ng1RgDR", "KLaHa4c"]})
        WHERE (toStringOrNull(n0.k3) > 'S')
        WITH * WHERE n1 IS NOT NULL AND n0 IS NOT NULL
        CALL merge.relationship(n1, 'rt2', {}, {generated: true}, n0) YIELD rel AS alias45
        RETURN {alias0: alias0, n0: n0, n1: n1, r0: r0, p0: p0, alias45: alias45} AS __layer_row""";

    /** The same query with an empty FOREACH before FOR, MATCH, WITH and CALL. */
    private static final String WITH_FOREACH = """
        FOREACH (elem37 IN [] | CREATE (:NoOp))
        FOR alias0 IN [-598838671,-1233757578,-1797380024]
        FOREACH (elem38 IN [] | CREATE (:NoOp))
        MATCH p0 = (:l3|l8) <-[r0]- (:l6),
          (n0 {k7: 1727121251, k1: false}),
          (n1:l9&l3&l8&l10&l5&l0&l6&l2&l11&l7
              {k0: ["EccO", "Ng1RgDR", "KLaHa4c"]})
        WHERE (toStringOrNull(n0.k3) > 'S')
        FOREACH (elem39 IN [] | CREATE (:NoOp))
        WITH * WHERE n1 IS NOT NULL AND n0 IS NOT NULL
        FOREACH (elem40 IN [] | CREATE (:NoOp))
        CALL merge.relationship(n1, 'rt2', {}, {generated: true}, n0) YIELD rel AS alias45
        RETURN {alias0: alias0, n0: n0, n1: n1, r0: r0, p0: p0, alias45: alias45} AS __layer_row""";

    /**
     * 79 edges match {@code (:l3|l8)<-[r0]-(:l6)} in the graph as loaded, and the MATCH cross-joins that with
     * three {@code alias0} values, one {@code n0} and two {@code n1} bindings.
     */
    private static final long ROWS_BEFORE_ANY_WRITE = 79 * 3 * 2;

    private Database database;

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #7171
    @Test
    void emptyForeachClausesDoNotChangeTheRowCount() {
      final long withoutForeach = rowCountOf("without-foreach", WITHOUT_FOREACH);
      final long withForeach = rowCountOf("with-foreach", WITH_FOREACH);

      assertThat(withForeach)
          .as("an empty FOREACH runs no body: it cannot change what the query returns")
          .isEqualTo(withoutForeach);
      assertThat(withoutForeach)
          .as("the rows are the ones the pattern matched before the query created anything")
          .isEqualTo(ROWS_BEFORE_ANY_WRITE);
    }

    // Regression: #7171
    /** No row may report an edge the query's own {@code merge.relationship} created. */
    @Test
    void theQueryNeverReadsBackTheEdgesItCreates() {
      open("no-readback");

      final List<String> types = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", """
          FOR alias0 IN [-598838671,-1233757578,-1797380024]
          MATCH p0 = (:l3|l8) <-[r0]- (:l6),
            (n0 {k7: 1727121251, k1: false}),
            (n1:l9&l3&l8&l10&l5&l0&l6&l2&l11&l7 {k0: ["EccO", "Ng1RgDR", "KLaHa4c"]})
          CALL merge.relationship(n1, 'rt2', {}, {generated: true}, n0) YIELD rel AS alias45
          RETURN type(r0) AS relationshipType""")) {
        while (resultSet.hasNext())
          types.add(resultSet.next().getProperty("relationshipType"));
      }

      assertThat(types).hasSize((int) ROWS_BEFORE_ANY_WRITE).containsOnly("R");
      assertThat(count("MATCH ()-[r:rt2]->() RETURN count(*) AS c"))
          .as("one rt2 edge per (n1, n0) pair, and both n1 bindings resolve to the same n0")
          .isEqualTo(2);
    }

    // Regression: #7171
    /**
     * The same hazard reached through a plain MERGE rather than a procedure: {@code [r0]} is untyped, so it
     * matches the {@code rt2} edges the MERGE adds.
     */
    @Test
    void mergeAfterAnUntypedRelationshipPatternIsEager() {
      open("merge-eager");

      assertThat(rowCount("""
          FOR alias0 IN [-598838671,-1233757578,-1797380024]
          MATCH p0 = (:l3|l8) <-[r0]- (:l6),
            (n0 {k7: 1727121251, k1: false}),
            (n1:l9&l3&l8&l10&l5&l0&l6&l2&l11&l7 {k0: ["EccO", "Ng1RgDR", "KLaHa4c"]})
          MERGE (n1)-[:rt2]->(n0)
          RETURN r0"""))
          .isEqualTo(ROWS_BEFORE_ANY_WRITE);
    }

    // Regression: #7171
    /** A write whose type no pattern reads keeps streaming: the barrier is not a blanket eager mode. */
    @Test
    void aWriteThatNoPatternCanReadKeepsStreaming() {
      open("no-barrier");
      database.getSchema().createVertexType("Person");
      database.transaction(() -> database.command("opencypher", "UNWIND range(1, 5) AS i CREATE (:Person {id: i})"));

      assertThat(explain("MATCH (a:Person)-[r:KNOWS]->(b:Person) CREATE (a)-[:SCORED]->(b) RETURN a"))
          .as("KNOWS is read, SCORED is written: nothing the CREATE adds can feed the MATCH")
          .doesNotContain("EAGER");
      assertThat(explain("UNWIND range(1, 10) AS i CREATE (:Person {id: i}) RETURN i"))
          .as("a bulk insert reads nothing at all")
          .doesNotContain("EAGER");
      assertThat(explain("MATCH (a:Person) CREATE (:Person {name: a.name}) RETURN a"))
          .as("the CREATE adds vertices of the very type the MATCH is scanning")
          .contains("EAGER");
    }

    // Regression: #7171
    /**
     * A FOREACH whose body actually writes goes through the analyzer's recursive body walk, not the
     * empty-body path the reported query exercises: {@code CREATE (:l6)} inside the body adds vertices the
     * MATCH's own {@code (:l6)} anchor scans, so the FOREACH gets a barrier of its own.
     */
    @Test
    void aForeachWhoseBodyWritesAConflictingPatternIsBarriered() {
      open("foreach-body");

      assertThat(explain("""
          MATCH (:l3|l8) <-[r0]- (:l6)
          FOREACH (x IN [1] | CREATE (:l6))
          RETURN r0"""))
          .as("the body creates vertices of a label the MATCH anchor scans")
          .contains("EAGER");
      assertThat(explain("""
          MATCH (:l3|l8) <-[r0]- (:l6)
          FOREACH (x IN [1] | CREATE (:Untouched))
          RETURN r0"""))
          .as("Untouched is a label no pattern reads")
          .doesNotContain("EAGER");
    }

    // Regression: #7171
    /** One barrier is enough for the writes behind it: it already drained every enumeration they could see. */
    @Test
    void consecutiveConflictingWritesShareOneBarrier() {
      open("one-barrier");

      final String plan = explain("""
          MATCH (n:l6)
          CREATE (:l6)
          CREATE (:l6)
          RETURN n""");
      assertThat(plan).contains("EAGER");
      assertThat(plan.split("EAGER", -1).length - 1).as("exactly one barrier, not one per write").isEqualTo(1);
    }

    private long rowCountOf(final String name, final String query) {
      open(name);
      return rowCount(query);
    }

    private long rowCount(final String query) {
      long rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          final Result ignored = resultSet.next();
          ++rows;
        }
      }
      return rows;
    }

    private long count(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return ((Number) resultSet.next().getProperty("c")).longValue();
      }
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private void open(final String name) {
      if (database != null)
        database.drop();
      database = new DatabaseFactory("./target/databases/cypher-eager-write-barrier-7171-" + name).create();
      database.transaction(() -> {
        database.command("opencypher", CREATE_NODES);
        database.command("opencypher", CREATE_EDGES);
      });
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/12565
   * <p>
   * A node held by an earlier row (buffered by an aggregation, held by {@code collect()}) must observe a write a later row of
   * the same clause makes to it, as Neo4j and Memgraph do: a node is a reference, not a snapshot.
   * <p>
   * The rows a pipeline breaker (an aggregation, a sort) hands out read the records as every row before it left them. So do the
   * rows a SET, a REMOVE or a MERGE with ON CREATE / ON MATCH SET hands out, since they run for their whole input first (issue
   * #12656): {@link CypherSubqueryRowBindingIssue6362Test}, and {@link #aRowAfterAWriteReadsTheWriteOfEveryRow()} here.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class HeldNodeObservesLaterWrite extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Node {id: 1, v: 1}), (:Node {id: 2, v: 2})").close());
    }

    // Regression: #12565
    /** The issue's first repro: row 1 holds node 2, row 2 writes it, the held node reads -4. */
    @Test
    void singleHeldNodeSeesTheLaterRowsWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, last(ns) AS h
            SET m.v = -2 * m.v
            WITH head(collect(h)) AS first
            RETURN first.v AS v""")) {
          assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(-4);
          assertThat(rs.hasNext()).isFalse();
        }
      });
    }

    // Regression: #12565
    /** An expression around the aggregate reads the records collect() gathered as the writes of every row left them. */
    @Test
    void anExpressionAroundTheAggregateSeesTheLaterWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, last(ns) AS h
            SET m.v = -2 * m.v
            WITH head(collect(h)).v AS v
            RETURN v""")) {
          assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(-4);
        }
      });
    }

    // Regression: #12565
    /** A sort is a pipeline breaker too: the row it hands out first reads the write the second row made. */
    @Test
    void aSortedRowSeesTheLaterWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, last(ns) AS h
            SET m.v = -2 * m.v
            WITH m, h ORDER BY m.id
            RETURN m.id AS id, h.v AS v""")) {
          Result row = rs.next();
          assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(-4);
          row = rs.next();
          assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(2);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(-4);
        }
      });
    }

    // Regression: #12565
    /**
     * Without a breaker after the write either: the SET runs for every row before the clauses after it read one, so the first
     * row reads the second row's write, as on Neo4j (issues #12627, #12656). It used to answer the value it held (issue #6362).
     */
    @Test
    void aRowAfterAWriteReadsTheWriteOfEveryRow() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, last(ns) AS h
            SET m.v = -2 * m.v
            RETURN m.id AS id, h.v AS v""")) {
          Result row = rs.next();
          assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(-4);
          row = rs.next();
          assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(2);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(-4);
        }
      });
    }

    // Regression: #12565
    /** The issue's second repro: a list of per-row copies, every element reads the written value. */
    @Test
    void heldListOfCopiesSeesEveryWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, [head(ns), last(ns)] AS held
            SET m.v = -2 * m.v
            WITH head(collect(held)) AS first
            RETURN [x IN first WHERE x.v <> -2 * x.id | x.id] AS stale""")) {
          assertThat(rs.next().<List<?>>getProperty("stale")).isEmpty();
        }
      });
    }

    // Regression: #12565
    /** Many rows: the held copies are evicted from the refresher's bounded index, and still read the written state. */
    @Test
    void heldCopiesBeyondTheRefresherBoundSeeEveryWrite() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(3, 600) AS i CREATE (:Node {id: i, v: i})").close());
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, [last(ns), m, head(ns)] AS held
            SET m.v = -2 * m.v
            WITH collect(held) AS all
            UNWIND all AS h
            UNWIND h AS x
            WITH x WHERE x.v <> -2 * x.id
            RETURN count(x) AS stale""")) {
          assertThat(rs.next().<Number>getProperty("stale").intValue()).isZero();
        }
      });
    }

    // Regression: #12565
    /** keys(), properties(), dynamic access and the node returned whole read the written state too. */
    @Test
    void otherReadsOfAHeldNodeSeeTheLaterWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WITH n ORDER BY n.id
            WITH collect(n) AS ns
            UNWIND ns AS m
            WITH m, last(ns) AS h
            SET m.v = -2 * m.v, m.extra = m.id
            WITH head(collect(h)) AS first
            RETURN first['v'] AS dyn, properties(first) AS props, keys(first) AS ks, first AS node, first.extra AS extra""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("dyn").intValue()).isEqualTo(-4);
          assertThat(row.<Map<String, Object>>getProperty("props")).containsEntry("v", -4L).containsEntry("extra", 2);
          assertThat(row.<List<String>>getProperty("ks")).contains("extra");
          assertThat(row.<Number>getProperty("extra").intValue()).isEqualTo(2);
          final Object node = row.getProperty("node");
          assertThat(node).isInstanceOf(Document.class);
          assertThat(((Document) node).getInteger("v")).isEqualTo(-4);
        }
      });
    }

    // Regression: #12565
    /** A held node answered alone (as the row's element), inside a list and through a map projection reads the write. */
    @Test
    void heldNodeAnsweredWholeSeesTheLaterWrite() {
      final String prefix = """
          MATCH (n:Node) WITH n ORDER BY n.id
          WITH collect(n) AS ns
          UNWIND ns AS m
          WITH m, last(ns) AS h
          SET m.v = -2 * m.v
          WITH head(collect(h)) AS first, collect(h) AS all
          """;
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", prefix + "RETURN first")) {
          final Result row = rs.next();
          assertThat(row.isElement()).isTrue();
          assertThat(row.toElement().getInteger("v")).isEqualTo(-4);
          assertThat(row.<Document>getProperty("first").getInteger("v")).isEqualTo(-4);
        }
        try (final ResultSet rs = database.command("opencypher", prefix + "RETURN all, first {.v} AS projected")) {
          final Result row = rs.next();
          final List<?> all = row.getProperty("all");
          assertThat(all).hasSize(2);
          // the second statement doubles and negates again: node 2 holds -2 * -4
          for (final Object held : all)
            assertThat(((Document) held).getInteger("v")).isEqualTo(8);
          assertThat(row.<Map<String, Object>>getProperty("projected")).containsEntry("v", 8L);
        }
      });
    }

    // Regression: #12565
    /**
     * A map projection around an aggregate reads the node from the group's first row: that row is read as the writes of every
     * row left it, with no grouping key, the node as the key and a scalar key beside it.
     */
    @Test
    void aGroupedMapProjectionSeesTheLaterWrite() {
      final String prefix = """
          MATCH (n:Node) WITH n ORDER BY n.id
          WITH collect(n) AS ns
          UNWIND ns AS m
          WITH m, last(ns) AS h
          SET m.v = -2 * m.v
          """;
      for (final String tail : List.of(//
          "WITH h{.v, c: count(*)} AS projected RETURN projected.v AS v, projected.c AS c",
          "WITH h, h{.v, c: count(*)} AS projected RETURN projected.v AS v, projected.c AS c",
          "WITH h.id AS k, h{.v, c: count(*)} AS projected RETURN projected.v AS v, projected.c AS c",
          "WITH h{.v, c: count(*)} AS projected, count(*) AS total RETURN projected.v AS v, projected.c AS c")) {
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher", prefix + tail)) {
            final Result row = rs.next();
            assertThat(row.<Number>getProperty("v").intValue()).as(tail).isEqualTo(-4);
            assertThat(row.<Number>getProperty("c").intValue()).as(tail).isEqualTo(2);
            assertThat(rs.hasNext()).as(tail).isFalse();
          }
          // every variant starts from the same values
          database.rollback();
          database.begin();
        });
      }
    }

    // Regression: #12565
    /**
     * Rows that share one list are resolved with one walk of it: they all end up holding the same rebuilt list, which holds the
     * written copies. Walking the list once per row instead is quadratic in a {@code collect()} list every sorted row holds.
     */
    @Test
    void aListSharedByTheRowsIsResolvedOnce() {
      database.transaction(() -> {
        final List<Object> held = new ArrayList<>();
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node) RETURN n ORDER BY n.id")) {
          while (rs.hasNext())
            held.add(rs.next().getProperty("n"));
        }
        final Map<String, Object> nested = Map.of("list", held);
        final List<Result> rows = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
          final ResultInternal row = new ResultInternal();
          row.setProperty("ns", held);
          row.setProperty("wrapped", List.of(nested));
          rows.add(row);
        }
        database.command("opencypher", "MATCH (n:Node) SET n.v = -2 * n.v").close();

        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);
        WrittenCopy.resolveRows(context, rows);

        final Object resolved = rows.getFirst().getProperty("ns");
        assertThat(resolved).isNotSameAs(held);
        for (final Object node : (List<?>) resolved)
          assertThat(((Document) node).getInteger("v")).isEqualTo(-2 * ((Document) node).getInteger("id"));
        // each row holds its own outer list, around the one map they share: that map is rebuilt once, at any depth
        final Object sharedMap = rows.getFirst().<List<?>>getProperty("wrapped").getFirst();
        assertThat(sharedMap).isNotSameAs(nested);
        for (final Result row : rows) {
          assertThat(row.<Object>getProperty("ns")).isSameAs(resolved);
          assertThat(row.<List<?>>getProperty("wrapped").getFirst()).isSameAs(sharedMap);
        }
        // the list nested in the map is the one the rows hold directly: one walk answered both
        assertThat(((Map<?, ?>) sharedMap).get("list")).isSameAs(resolved);
      });
    }

    // Regression: #12565
    /** A read-only query never replaces a binding with anything (#6362/#11534): the plain read is unchanged. */
    @Test
    void readOnlyQueryUnchanged() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (n:Node) RETURN n.v AS v ORDER BY n.id")) {
          assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(1);
          assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(2);
        }
      });
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/13120
   * <p>
   * A SET, a REMOVE or a MERGE with ON CREATE / ON MATCH SET holds its rows until every row has written only when a clause after
   * it reads what it writes (issue #12656). When nothing after it does, as a FOREACH whose list and body read only row values,
   * the rows run in order, clause after clause, as in Neo4j: a later row's write is not overtaken by an earlier row's FOREACH.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class WriteRowOrder extends TestHelper {
    private static final String ROWS = "UNWIND [{k:'x',v:1},{k:'x',v:null},{k:'x',v:2}] AS row ";
    private static final String NULL_ROW = "FOREACH (_ IN CASE WHEN row.v IS NULL THEN [1] ELSE [] END | ";

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("E");
    }

    private Map<String, Object> runAndRead(final String statement) {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
        database.command("opencypher", "CREATE (:E {k:'x'})").close();
      });
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          while (rs.hasNext())
            rs.next();
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:E) RETURN n.a AS a, n.b AS b")) {
        final Result row = rs.next();
        assertThat(rs.hasNext()).isFalse();
        final Map<String, Object> values = new HashMap<>();
        values.put("a", asLong(row.getProperty("a")));
        values.put("b", asLong(row.getProperty("b")));
        return values;
      }
    }

    private static Object asLong(final Object value) {
      return value instanceof Number number ? number.longValue() : value;
    }

    private List<List<Object>> rows(final String statement, final String... columns) {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
        database.command("opencypher", "CREATE (:E {k:'x'})").close();
      });
      final List<List<Object>> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          while (rs.hasNext()) {
            final Result result = rs.next();
            final List<Object> row = new ArrayList<>();
            for (final String column : columns) {
              final Object value = result.getProperty(column);
              row.add(value instanceof Number number ? number.longValue() : value);
            }
            rows.add(row);
          }
        }
      });
      return rows;
    }

    // Regression: #13120
    @Test
    void aForeachSetOfAnEarlierRowDoesNotOvertakeALaterSet() {
      assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "SET n.a = 99)").get("a"))
          .isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void aForeachRemoveOfAnEarlierRowDoesNotOvertakeALaterSet() {
      assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "REMOVE n.a)").get("a")).isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void theUpsertShapeRunsTheRowsInOrder() {
      assertThat(runAndRead(ROWS + "MERGE (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "REMOVE n.a)").get("a")).isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void aMergeActionIsNotOvertakenByAnEarlierRowsForeach() {
      assertThat(runAndRead(ROWS + "MERGE (n:E {k: row.k}) ON MATCH SET n.a = row.v " + NULL_ROW + "SET n.a = 99)").get("a"))
          .isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void aRemoveIsNotOvertakenByAnEarlierRowsForeach() {
      // row 1 removes a and sets it to 2, row 2 removes it again: Neo4j ends with no property
      assertThat(runAndRead("UNWIND [{k:'x',v:2},{k:'x',v:1}] AS row MATCH (n:E {k: row.k}) REMOVE n.a "
          + "FOREACH (_ IN CASE WHEN row.v = 2 THEN [1] ELSE [] END | SET n.a = row.v)").get("a")).isNull();
    }

    // Regression: #13120
    @Test
    void aForwardingWithBetweenTheWritesKeepsTheRowOrder() {
      assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v WITH n, row " + NULL_ROW + "SET n.a = 99)").get("a"))
          .isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void anUnwindBetweenTheWritesKeepsTheRowOrder() {
      assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v UNWIND [1] AS one " + NULL_ROW + "SET n.a = 99)").get("a"))
          .isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void twoSetsAndAForeachRunRowAfterRow() {
      final Map<String, Object> values = runAndRead(
          ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v SET n.b = row.v " + NULL_ROW + "SET n.a = 99, n.b = 99)");
      assertThat(values.get("a")).isEqualTo(2L);
      assertThat(values.get("b")).isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void theRowsRunInOrderAcrossPullBatches() {
      // more rows than one pull batch: the FOREACH of row 100 runs before the SET of row 101, not after the SET of row 250
      assertThat(runAndRead("UNWIND range(1, 250) AS i MATCH (n:E {k:'x'}) SET n.a = i "
          + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.a = -1)").get("a")).isEqualTo(250L);
    }

    // Regression: #13120
    @Test
    void aRemoveRunsTheRowsInOrderAcrossPullBatches() {
      // the FOREACH of row 100 sets the key, the REMOVE of rows 101 to 250 takes it off again
      assertThat(runAndRead("UNWIND range(1, 250) AS i MATCH (n:E {k:'x'}) REMOVE n.b "
          + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.b = i)").get("b")).isNull();
    }

    // Regression: #13120
    @Test
    void aMergeActionRunsTheRowsInOrderAcrossPullBatches() {
      assertThat(runAndRead("UNWIND range(1, 250) AS i MERGE (n:E {k:'x'}) ON MATCH SET n.a = i "
          + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.a = -1)").get("a")).isEqualTo(250L);
    }

    // Regression: #13120
    @Test
    void aCreateFromTheWrittenNodeKeepsTheReadOfTheWriteOfEveryRow() {
      assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i CREATE (n)-[:R]->(:X) RETURN i, n.a AS a", "i", "a"))
          .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
    }

    // Regression: #13120
    @Test
    void aForeachWriteOfAnotherKeyIsKept() {
      final Map<String, Object> values = runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "SET n.b = 99)");
      assertThat(values.get("a")).isEqualTo(2L);
      assertThat(values.get("b")).isEqualTo(99L);
    }

    // Regression: #13120
    @Test
    void aFollowingSetOfRowValuesRunsInRowOrder() {
      final Map<String, Object> values = runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v SET n.b = coalesce(row.v, 99)");
      assertThat(values.get("a")).isEqualTo(2L);
      assertThat(values.get("b")).isEqualTo(2L);
    }

    // Regression: #13120
    @Test
    void aReturnOfTheWrittenPropertyStillReadsTheWriteOfEveryRow() {
      // issue #12656: the read after the write sees the writes of every row
      assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i " + "FOREACH (_ IN [] | SET n.z = 1) RETURN i, n.a AS a",
          "i", "a")).containsExactly(List.of(1L, 2L), List.of(2L, 2L));
    }

    // Regression: #13120
    @Test
    void aWithProjectionOfTheWrittenPropertyStillReadsTheWriteOfEveryRow() {
      assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i WITH i, n.a AS a RETURN i, a", "i", "a"))
          .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
    }

    // Regression: #13120
    @Test
    void aReadThroughAnotherVariableStillReadsTheWriteOfEveryRow() {
      assertThat(rows("MATCH (n:E {k:'x'}), (m:E {k:'x'}) UNWIND [1, 2] AS i SET n.a = i RETURN i, m.a AS a", "i", "a"))
          .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
    }

    // Regression: #13120
    @Test
    void aReturnedNodeStillReadsTheWriteOfEveryRow() {
      final List<Long> values = new ArrayList<>();
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
        database.command("opencypher", "CREATE (:E {k:'x'})").close();
      });
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i RETURN n")) {
          while (rs.hasNext())
            values.add(rs.next().<Document>getProperty("n").getLong("a"));
        }
      });
      assertThat(values).containsExactly(2L, 2L);
    }

    // Regression: #13120
    @Test
    void aMergeActionReadByTheReturnStillReadsTheWriteOfEveryRow() {
      assertThat(rows("UNWIND [1, 2] AS i MERGE (n:E {k:'x'}) ON MATCH SET n.a = i " + "FOREACH (_ IN [] | SET n.z = 1) RETURN i, n.a AS a",
          "i", "a")).containsExactly(List.of(1L, 2L), List.of(2L, 2L));
    }
  }

  /**
   * Issue #13172: the batches of a {@code CALL { ... } IN TRANSACTIONS} run in transactions of their own, which do not see what the
   * statement wrote before the CALL and has not committed. A label write before the CALL replaces the node by a new record, so the
   * body, pointed at that record, failed with "Record #1:2 not found". The statement's own (implicit) transaction is now committed
   * before each batch begins: IN TRANSACTIONS gives up the atomicity of the statement anyway, each batch committing on its own.
   */
  @Nested
  class CallInTransactionsOuterWrites extends TestHelper {

    private static final String LEFT = "MATCH (a:Probe)-[:R]->(b:Probe) "//
        + "CALL (b) { RETURN 1 AS k } IN TRANSACTIONS OF 10 ROWS "//
        + "RETURN a.id AS a, b.id AS b, k";

    private static final String RIGHT = "MATCH (a:Probe)-[:R]->(b:Probe) "//
        + "FOREACH (n IN [b] | SET n:TmpReview) "//
        + "FOREACH (n IN [b] | REMOVE n:TmpReview) "//
        + "CALL (b) { "//
        + "  FOREACH (n IN [b] | SET n:TmpReview) "//
        + "  FOREACH (n IN [b] | REMOVE n:TmpReview) "//
        + "  RETURN 1 AS k "//
        + "} IN TRANSACTIONS OF 10 ROWS "//
        + "RETURN a.id AS a, b.id AS b, k";

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:Probe {id: 1})-[:R]->(b:Probe {id: 2})"));
    }

    // Regression: #13172
    @Test
    void leftQueryReturnsTheRow() {
      assertSingleProbeRow(rows(LEFT));
    }

    // Regression: #13172
    @Test
    void rightQueryWithTemporaryLabelsReturnsTheSameRow() {
      assertSingleProbeRow(rows(RIGHT));
      assertGraphUnchanged();
    }

    // Regression: #13172
    @Test
    void rightQueryInsideAServerOpenedTransaction() {
      final List<Result> result = new ArrayList<>();
      // What the HTTP auto-commit wrapper does around every command it runs
      database.transaction(() -> {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        result.addAll(rows(RIGHT));
      });
      assertSingleProbeRow(result);
      assertGraphUnchanged();
    }

    // Regression: #13172
    @Test
    void labelRoundTripBeforeTheCallThenLabelWriteInsideIt() {
      final List<Result> result = rows("MATCH (b) SET b:T REMOVE b:T WITH b CALL (b) { SET b:U } IN TRANSACTIONS RETURN b");
      assertThat(result).hasSize(2);
      for (final Result row : result) {
        final Vertex b = row.<Vertex>getProperty("b");
        assertThat(b.getType().getName()).isNotNull();
        assertThat(b.getType().instanceOf("U")).isTrue();
      }
      assertThat(count("MATCH (n:U) RETURN count(n) AS c")).isEqualTo(2L);
      assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (:U)-[r:R]->(:U) RETURN count(r) AS c")).isEqualTo(1L);
    }

    // Regression: #13172
    /**
     * The outer rows of a later batch are produced after the first batch committed, and what the clauses before the CALL write for
     * them sits in the statement's transaction again: it is committed before that batch too, not only before the first one.
     */
    @Test
    void outerWritesForALaterBatchAreCommittedBeforeIt() {
      database.transaction(() -> database.command("opencypher", "UNWIND range(3, 6) AS i CREATE (:Probe {id: i})"));
      final List<Result> result = rows(
          "MATCH (b:Probe) SET b:T REMOVE b:T WITH b CALL (b) { SET b:U, b.done = true } IN TRANSACTIONS OF 1 ROW RETURN b.id AS id");
      assertThat(result).hasSize(6);
      assertThat(count("MATCH (n:U) WHERE n.done = true RETURN count(n) AS c")).isEqualTo(6L);
      assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isZero();
    }

    // Regression: #13172
    /**
     * The documented outcome of committing the statement's writes before the first batch: a batch failing under ON ERROR FAIL
     * fails the statement, the batches committed before it stand, and so does what the statement wrote before the CALL.
     */
    @Test
    void writesBeforeTheCallStandWhenALaterBatchFailsUnderOnErrorFail() {
      database.command("sql", "CREATE VERTEX TYPE Y");
      database.command("sql", "CREATE PROPERTY Y.i INTEGER");
      database.command("sql", "CREATE INDEX ON Y (i) UNIQUE");
      database.transaction(() -> database.command("opencypher", "CREATE (:Y {i: 3})"));

      assertThatThrownBy(() -> database.command("opencypher",
          "CREATE (:Pre {v: 1}) WITH 1 AS one UNWIND range(1, 5) AS i "//
              + "CALL (i) { CREATE (:Y {i: i}) } IN TRANSACTIONS OF 2 ROWS ON ERROR FAIL").close())
          .hasRootCauseInstanceOf(DuplicatedKeyException.class);

      assertThat(count("MATCH (n:Pre) RETURN count(n) AS c")).isEqualTo(1L);
      // the prefilled i = 3 and the first batch, i = 1 and 2: the second batch (3, 4) failed, the third never ran
      assertThat(count("MATCH (n:Y) RETURN count(n) AS c")).isEqualTo(3L);
    }

    // Regression: #13172
    @Test
    void writesBeforeTheCallStandUnderOnErrorContinue() {
      database.command("sql", "CREATE VERTEX TYPE Y");
      database.command("sql", "CREATE PROPERTY Y.i INTEGER");
      database.command("sql", "CREATE INDEX ON Y (i) UNIQUE");
      database.transaction(() -> database.command("opencypher", "CREATE (:Y {i: 3})"));

      database.command("opencypher", "CREATE (:Pre {v: 1}) WITH 1 AS one UNWIND range(1, 5) AS i "//
          + "CALL (i) { CREATE (:Y {i: i}) } IN TRANSACTIONS OF 2 ROWS ON ERROR CONTINUE").close();

      assertThat(count("MATCH (n:Pre) RETURN count(n) AS c")).isEqualTo(1L);
      // batches (1, 2) and (5) committed, (3, 4) failed on the prefilled key
      assertThat(count("MATCH (n:Y) RETURN count(n) AS c")).isEqualTo(4L);
    }

    // Regression: #13172
    /**
     * The commit of what the statement wrote before the CALL fails: the statement fails with that error whatever ON ERROR says
     * (it governs the batches, not the statement's own writes), no batch runs, nothing of the statement is committed, and no
     * transaction is left open behind it.
     */
    @Test
    void aFailedCommitOfTheWritesBeforeTheCallFailsTheStatementAndLeavesNothing() {
      database.command("sql", "CREATE VERTEX TYPE Y");
      database.command("sql", "CREATE PROPERTY Y.i INTEGER");
      database.command("sql", "CREATE INDEX ON Y (i) UNIQUE");
      database.transaction(() -> database.command("opencypher", "CREATE (:Y {i: 3})"));

      assertThatThrownBy(() -> database.command("opencypher",
          "CREATE (:Pre {v: 1}) CREATE (:Y {i: 3}) WITH 1 AS one UNWIND range(1, 3) AS i "//
              + "CALL (i) { CREATE (:Batch {i: i}) } IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE").close())
          .hasRootCauseInstanceOf(DuplicatedKeyException.class);

      assertThat(database.isTransactionActive()).isFalse();
      assertThat(count("MATCH (n:Pre) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:Batch) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:Y) RETURN count(n) AS c")).isEqualTo(1L);
      // The database takes the next statement as usual
      assertSingleProbeRow(rows(RIGHT));
    }

    // Regression: #13172
    /** In a transaction its caller owns, the statement is still refused before anything runs: no prefix commit happens there. */
    @Test
    void explicitTransactionIsStillRefusedAndItsWritesAreNotCommitted() {
      database.begin();
      try {
        database.command("opencypher", "CREATE (:Outer)").close();
        assertThatThrownBy(() -> database.command("opencypher", RIGHT).close())
            .isInstanceOf(ImplicitTransactionRequiredException.class);
      } finally {
        database.rollback();
      }
      assertThat(count("MATCH (n:Outer) RETURN count(n) AS c")).isZero();
      assertGraphUnchanged();
    }

    // Regression: #13172
    /**
     * A transaction nested inside the server-opened one belongs to whoever began it and is not implicit: the statement is refused
     * there before anything runs, so neither its writes nor the outer transaction's are committed by a prefix commit.
     */
    @Test
    void nestedTransactionIsRefusedAndTheOuterWritesAreNotCommitted() {
      database.begin();
      try {
        ((DatabaseInternal) database).getTransaction().setImplicit(true);
        database.command("opencypher", "CREATE (:Outer)").close();
        database.begin();
        assertThat(database.getNestedTransactions()).isEqualTo(2);
        assertThatThrownBy(() -> database.command("opencypher", "CREATE (:Pre) WITH 1 AS one UNWIND range(1, 2) AS i "//
            + "CALL (i) { CREATE (:Batch {i: i}) } IN TRANSACTIONS OF 1 ROW").close())
            .isInstanceOf(ImplicitTransactionRequiredException.class);
      } finally {
        database.rollbackAllNested();
      }
      assertThat(count("MATCH (n:Outer) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:Pre) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:Batch) RETURN count(n) AS c")).isZero();
    }

    // Regression: #13172
    /** A write after the CALL still runs in a transaction, which the statement commits at its end. */
    @Test
    void writesAfterTheCallAreCommittedWithTheStatement() {
      database.command("opencypher",
          "MATCH (b:Probe {id: 2}) SET b:T REMOVE b:T WITH b CALL (b) { SET b.inner = 1 } IN TRANSACTIONS SET b.after = 2").close();
      assertThat(count("MATCH (n:Probe {id: 2}) WHERE n.inner = 1 AND n.after = 2 RETURN count(n) AS c")).isEqualTo(1L);
    }

    private void assertSingleProbeRow(final List<Result> result) {
      assertThat(result).hasSize(1);
      final Result row = result.getFirst();
      assertThat(row.<Number>getProperty("a").intValue()).isEqualTo(1);
      assertThat(row.<Number>getProperty("b").intValue()).isEqualTo(2);
      assertThat(row.<Number>getProperty("k").intValue()).isEqualTo(1);
    }

    private void assertGraphUnchanged() {
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(2L);
      assertThat(count("MATCH (:Probe {id: 1})-[r:R]->(:Probe {id: 2}) RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:TmpReview) RETURN count(n) AS c")).isZero();
    }

    private List<Result> rows(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", cypher)) {
        while (resultSet.hasNext())
          rows.add(resultSet.next());
      }
      return rows;
    }

    private long count(final String cypher) {
      try (final ResultSet resultSet = database.query("opencypher", cypher)) {
        return resultSet.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /** A write of a property the MERGE before it matches on waits for the MERGE of every row. */
  @Nested
  class MergeThenWriteOfMergeKey extends TestHelper {
    // Regression: #10889
    // Cypher clause-at-a-time semantics (Neo4j inserts an Eager barrier between a MERGE and a following SET that
    // writes a property the MERGE pattern reads), so both forms see the MERGE of every row before any SET and produce
    // the same graph: one node.
    @Test
    void mergeFollowedBySetOfMergeKeyIsIndependentOfWithProjections() {
      final List<Result> a = command("UNWIND [1, 2] AS x MERGE (n:Item:Tagged {id: 1, key: 'value'}) SET n.key = null RETURN x, n");
      assertThat(a).hasSize(2);
      final long nodesA = countNodes("Item");

      command("MATCH (n) DETACH DELETE n");

      final List<Result> b = command(
          "UNWIND [1, 2] AS x WITH x MERGE (n:Item:Tagged {id: 1, key: 'value'}) WITH x, n SET n.key = null WITH x, n RETURN x, n");
      assertThat(b).hasSize(2);
      final long nodesB = countNodes("Item");

      assertThat(nodesA).isEqualTo(nodesB);
      assertThat(nodesA).isEqualTo(1L);
    }

    // Regression: #10889
    // the WITH form gave one node only while the input fit one pull batch of 100 rows
    @Test
    void mergeFollowedBySetOfMergeKeyDoesNotDependOnTheBatchSize() {
      final List<Result> rows = command(
          "UNWIND range(1, 250) AS x WITH x MERGE (n:Item {id: 1, key: 'value'}) WITH x, n SET n.key = null RETURN x, n");
      assertThat(rows).hasSize(250);
      assertThat(countNodes("Item")).isEqualTo(1L);
    }

    // Regression: #10889
    // the same conflict through REMOVE, a FOREACH body and a later MERGE's ON MATCH SET
    @Test
    void mergeFollowedByOtherWritesOfMergeKey() {
      command("UNWIND range(1, 3) AS x MERGE (n:Item {id: 1, key: 'value'}) REMOVE n.key");
      assertThat(countNodes("Item")).isEqualTo(1L);
      command("MATCH (n) DETACH DELETE n");

      command("UNWIND range(1, 3) AS x MERGE (n:Item {id: 1, key: 'value'}) FOREACH (i IN [1] | SET n.key = null)");
      assertThat(countNodes("Item")).isEqualTo(1L);
      command("MATCH (n) DETACH DELETE n");

      command("UNWIND range(1, 3) AS x MERGE (n:Item {id: 1, key: 'value'}) SET n += {key: 'other'}");
      assertThat(countNodes("Item")).isEqualTo(1L);
      command("MATCH (n) DETACH DELETE n");

      command("UNWIND range(1, 3) AS x MERGE (n:Item {id: 1, key: 'value'}) MERGE (m:Other {id: x}) ON CREATE SET n.key = 'gone'");
      assertThat(countNodes("Item")).isEqualTo(1L);
    }

    // Regression: #10889
    // a write the MERGE does not match on, and a MERGE that starts the statement, keep streaming
    @Test
    void mergeFollowedByNonConflictingSetPlansNoBarrier() {
      final String nonConflicting = "UNWIND range(1, 3) AS x MERGE (n:Item {id: x}) SET n.name = 'a'";
      assertThat(explain(nonConflicting)).doesNotContain("EAGER");
      command(nonConflicting);
      assertThat(countNodes("Item")).isEqualTo(3L);

      final String standalone = "MERGE (n:Single {id: 1, key: 'value'}) SET n.key = null";
      assertThat(explain(standalone)).doesNotContain("EAGER");
      command(standalone);
      assertThat(countNodes("Single")).isEqualTo(1L);

      assertThat(explain("UNWIND range(1, 3) AS x MERGE (n:Item {id: 1, key: 'value'}) SET n.key = null")).contains("EAGER");
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private long countNodes(final String label) {
      final List<Result> rows = command("MATCH (n:" + label + ") RETURN count(n) AS nodes");
      return ((Number) rows.getFirst().getProperty("nodes")).longValue();
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #16291: a write of a subtype is a write of its supertypes. Every statement runs over 250 rows, more than the 100 of a pull
   * batch, and walks the two writes in opposite orders, so the rows of one batch meet what the rows of a later one write.
   */
  @Nested
  class WriteOfASubtypeAndMergeOfItsSupertype extends TestHelper {
    private static final String ROWS = "UNWIND range(1, 250) AS i ";
    // planned by the optimizer
    private static final String MATCHED_ROWS = "MATCH (s:Seed) WITH s.i AS i ORDER BY i ";

    @Override
    protected void beginTest() {
      database.command("sqlscript", """
          CREATE VERTEX TYPE P;
          CREATE VERTEX TYPE K EXTENDS P;
          CREATE VERTEX TYPE KK EXTENDS K;
          CREATE VERTEX TYPE U;
          CREATE VERTEX TYPE Seed;
          CREATE VERTEX TYPE H;
          CREATE EDGE TYPE R;
          CREATE EDGE TYPE R1 EXTENDS R;
          """);
      command("UNWIND range(1, 250) AS i CREATE (:Seed {i: i})");
    }

    @Test
    void mergeOfTheSupertypeFindsWhatAnEarlierMergeCreates() {
      for (final String rows : List.of(ROWS, MATCHED_ROWS, "MATCH (s:Seed) WITH s, s.i AS i "))
        for (final String subtype : List.of("K", "KK")) {
          final String query = rows + "MERGE (:" + subtype + " {id: 251 - i}) MERGE (p:P {id: i}) RETURN count(*) AS c";
          assertThat(count(query)).as(query).isEqualTo(250);
          assertThat(nodes("P")).as(query).isEqualTo(250);
          clear();
        }
    }

    @Test
    void mergeOfTheSupertypeFindsWhatAnEarlierMergeOfAMatchedRowCreates() {
      final String query = "MATCH (s:Seed) MERGE (:K {id: 251 - s.i}) MERGE (p:P {id: s.i}) RETURN count(*) AS c";
      assertThat(count(query)).isEqualTo(250);
      assertThat(nodes("P")).isEqualTo(250);
    }

    @Test
    void mergeOfTheSupertypeFindsWhatAnEarlierCreateOrCallBodyCreates() {
      for (final String write : List.of("CREATE (:K {id: 251 - i}) ", "CALL (i) { CREATE (:K {id: 251 - i}) } ",
          "CALL (i) { MERGE (:K {id: 251 - i}) } ")) {
        final String query = ROWS + write + "MERGE (p:P {id: i}) RETURN count(*) AS c";
        assertThat(count(query)).as(query).isEqualTo(250);
        assertThat(nodes("P")).as(query).isEqualTo(250);
        clear();
      }
    }

    @Test
    void mergeOfASuperRelationshipFindsWhatAnEarlierMergeCreates() {
      command("UNWIND range(1, 250) AS i CREATE (:H {i: i})");
      final String query = ROWS + "MATCH (a:H {i: 251 - i}), (b:H {i: i}) WITH a, b "
          + "MERGE (a)-[:R1]->(a) MERGE (b)-[:R]->(b) RETURN count(*) AS c";
      assertThat(count(query)).isEqualTo(250);
      assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).isEqualTo(250);
    }

    // The other direction: the MERGE of a later row must not find the subtype node a later clause wrote for an earlier row

    @Test
    void mergeOfTheSupertypeDoesNotSeeWhatALaterMergeCreates() {
      for (final String rows : List.of(ROWS, MATCHED_ROWS)) {
        final String query = rows + "MERGE (p:P {id: i}) MERGE (:K {id: 251 - i}) RETURN count(*) AS c";
        assertThat(count(query)).as(query).isEqualTo(250);
        assertThat(nodes("K")).as(query).isEqualTo(250);
        assertThat(nodes("P")).as(query).isEqualTo(500);
        clear();
      }
    }

    @Test
    void mergeOfTheSupertypeDoesNotSeeWhatALaterCreateOrBodyCreates() {
      for (final String write : List.of("CREATE (:K {id: 251 - i}) ", "CALL (i) { CREATE (:K {id: 251 - i}) } ",
          "FOREACH (x IN [1] | CREATE (:K {id: 251 - i})) ")) {
        final String query = ROWS + "MERGE (p:P {id: i}) " + write + "RETURN count(*) AS c";
        assertThat(count(query)).as(query).isEqualTo(250);
        assertThat(nodes("P")).as(query).isEqualTo(500);
        clear();
      }
    }

    @Test
    void mergeOfASuperRelationshipDoesNotSeeWhatALaterWriteCreates() {
      command("UNWIND range(1, 250) AS i CREATE (:H {i: i})");
      for (final String write : List.of("MERGE", "CREATE")) {
        final String query = ROWS + "MATCH (a:H {i: 251 - i}), (b:H {i: i}) WITH a, b "
            + "MERGE (b)-[:R]->(b) " + write + " (a)-[:R1]->(a) RETURN count(*) AS c";
        assertThat(count(query)).as(query).isEqualTo(250);
        assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).as(query).isEqualTo(500);
        command("MATCH (:H)-[r]->() DELETE r");
      }
    }

    @Test
    void mergeOfTheSupertypeDoesNotSeeALaterLabelWrite() {
      final String query = ROWS + "CREATE (u:U {id: 251 - i}) MERGE (p:P {id: i}) SET u:K RETURN count(*) AS c";
      assertThat(count(query)).isEqualTo(250);
      assertThat(nodes("P")).isEqualTo(500);
    }

    @Test
    void unrelatedTypesAndSameKeyUpsertsKeepStreaming() {
      assertThat(explain(ROWS + "MERGE (:K {id: i}) MERGE (:U {id: i})")).doesNotContain("EAGER");
      assertThat(explain(ROWS + "MERGE (:K {id: i}) MERGE (:K {id: 251 - i})")).doesNotContain("EAGER");
      assertThat(explain(ROWS + "CREATE (:P {id: i}) MERGE (:K {id: i})")).as("a P is not a K").doesNotContain("EAGER");
      assertThat(explain(ROWS + "MERGE (:K {id: i}) CREATE (:P {id: i})")).as("a P is not a K").doesNotContain("EAGER");
      assertThat(explain("MATCH (a:H), (b:H) MERGE (a)-[:R]->(b) MERGE (b)-[:R1 {k: 1}]->(a)")).contains("EAGER");
      assertThat(explain(ROWS + "MERGE (p:P {id: i}) ON CREATE SET p.n = 1 MERGE (:K {id: i})"))
          .as("that MERGE runs for every row before it hands one out").doesNotContain("EAGER");
      assertThat(explain(ROWS + "MERGE (:K {id: i}) MERGE (:P {id: i})")).contains("EAGER");
      assertThat(explain(ROWS + "MERGE (:P {id: i}) MERGE (:K {id: i})")).contains("EAGER");
    }

    private void clear() {
      command("MATCH (n:P) DETACH DELETE n");
    }

    private long nodes(final String label) {
      return count("MATCH (n:" + label + ") RETURN count(n) AS c");
    }

    private long count(final String query) {
      return ((Number) command(query).getFirst().getProperty("c")).longValue();
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #16298: a MERGE in the body of a FOREACH or of a CALL runs after the MERGE before it has run for every row, as the same MERGE
   * outside a body does. Every statement runs over 250 rows, more than the 100 of a pull batch, and walks the two writes in opposite
   * orders, so the rows of one batch meet what the rows of a later one write.
   */
  @Nested
  class MergeThenMergeInABody extends TestHelper {
    private static final String       ROWS   = "UNWIND range(1, 250) AS i ";
    // each one runs the MERGE put in the place of %s once per row
    private static final List<String> BODIES = List.of(
        "FOREACH (x IN [1] | %s) ",
        "FOREACH (x IN [1] | FOREACH (y IN [1] | %s)) ",
        "CALL (i) { %s } ",
        "CALL (*) { %s } ",
        "CALL { WITH i %s } ",
        "CALL (i) { FOREACH (x IN [1] | %s) } ",
        "CALL (i) { CALL (i) { %s } } ",
        "CALL (i) { MERGE (:U {id: i}) RETURN 1 AS one UNION ALL %s RETURN 1 AS one } ");

    @Override
    protected void beginTest() {
      database.command("sqlscript", """
          CREATE VERTEX TYPE P;
          CREATE VERTEX TYPE K EXTENDS P;
          CREATE VERTEX TYPE U;
          CREATE VERTEX TYPE H;
          CREATE EDGE TYPE R;
          CREATE EDGE TYPE R1 EXTENDS R;
          """);
    }

    @Test
    void mergeDoesNotFindWhatTheBodyMergesForEarlierRows() {
      for (final String body : BODIES)
        for (final String merge : List.of("MERGE (:P {id: 251 - i, g: 1})", "MERGE (:K {id: 251 - i})", "MERGE (:K {id: 251 - i, g: 1})",
            "MERGE (:H {id: i})-[:R]->(:P {id: 251 - i})")) {
          final String query = ROWS + "MERGE (p:P {id: i}) " + body.formatted(merge) + "RETURN count(*) AS c";
          command(query);
          assertThat(count("MATCH (n:P) RETURN count(n) AS c")).as(query).isEqualTo(500);
          command("MATCH (n) DETACH DELETE n");
        }
    }

    @Test
    void mergeWithNoLabelDoesNotFindWhatTheBodyMergesForEarlierRows() {
      for (final String body : BODIES)
        for (final String merge : List.of("MERGE (:P {id: 251 - i, g: 1})", "MERGE (:H {k: i})-[:R]->({id: 251 - i})")) {
          final String query = ROWS + "MERGE (p {id: i}) " + body.formatted(merge) + "RETURN count(*) AS c";
          command(query);
          assertThat(count("MATCH (n) WHERE n.id IS NOT NULL AND NOT n:U RETURN count(n) AS c")).as(query).isEqualTo(500);
          command("MATCH (n) DETACH DELETE n");
        }
    }

    @Test
    void mergeDoesNotFindADynamicLabelTheBodyMergesForEarlierRows() {
      for (final String body : BODIES)
        for (final String merge : List.of("MERGE (:$('P') {id: 251 - i, g: 1})", "MERGE (:H {k: i})-[:R]->(:$('P') {id: 251 - i})")) {
          final String query = ROWS + "MERGE (p:P {id: i}) " + body.formatted(merge) + "RETURN count(*) AS c";
          command(query);
          assertThat(count("MATCH (n:P) RETURN count(n) AS c")).as(query).isEqualTo(500);
          command("MATCH (n) DETACH DELETE n");
        }
    }

    @Test
    void bodyMergeFindsWhatTheMergeBeforeItCreatesForEveryRow() {
      for (final String body : BODIES) {
        final String query = ROWS + "MERGE (k:K {id: i}) " + body.formatted("MERGE (:P {id: 251 - i})") + "RETURN count(*) AS c";
        command(query);
        assertThat(count("MATCH (n:P) RETURN count(n) AS c")).as(query).isEqualTo(250);
        command("MATCH (n) DETACH DELETE n");
      }
    }

    @Test
    void pathMergeDoesNotFindTheRelationshipsTheBodyMergesForEarlierRows() {
      command("UNWIND range(1, 250) AS i CREATE (:H {i: i})");
      for (final String body : List.of("FOREACH (x IN [1] | %s) ", "CALL (a) { %s } ", "CALL { WITH a %s } "))
        for (final String merge : List.of("MERGE (a)-[:R1]->(a)", "MERGE (a)-[:R {g: 1}]->(a)")) {
          final String query = ROWS + "MATCH (a:H {i: 251 - i}), (b:H {i: i}) WITH a, b MERGE (b)-[:R]->(b) " + body.formatted(merge) + "RETURN count(*) AS c";
          command(query);
          assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).as(query).isEqualTo(500);
          command("MATCH (:H)-[r]->() DELETE r");
        }
    }

    @Test
    void mergeWithAnActionDoesNotFindWhatTheBodyMergesForEarlierRows() {
      for (final String body : BODIES) {
        final String query = ROWS + "MERGE (p:P {id: i}) ON CREATE SET p.n = 1 " + body.formatted("MERGE (:P {id: 251 - i, g: 1})")
            + "RETURN count(*) AS c";
        command(query);
        assertThat(count("MATCH (n:P) RETURN count(n) AS c")).as(query).isEqualTo(500);
        command("MATCH (n) DETACH DELETE n");
      }
    }

    @Test
    void sameKeyUpsertsAndBoundNodesKeepStreaming() {
      for (final String body : BODIES) {
        assertThat(explain(ROWS + "MERGE (a:P {id: i}) " + body.formatted("MERGE (b:P {id: 251 - i})") + "RETURN count(*) AS c")).as(body).doesNotContain("EAGER");
        assertThat(explain(ROWS + "MERGE (a:P {id: i}) " + body.formatted("MERGE (b:U {id: 251 - i})") + "RETURN count(*) AS c")).as(body).doesNotContain("EAGER");
        assertThat(explain(ROWS + "MERGE (a:P {id: i}) " + body.formatted("MERGE (b:P {id: 251 - i, g: 1})") + "RETURN count(*) AS c")).as(body).contains("EAGER");
      }
      final String friends = "UNWIND [{id: 1, friends: [2, 3]}, {id: 2, friends: [3]}] AS row MERGE (a:P {id: row.id}) ";
      final String load = friends + "FOREACH (x IN row.friends | MERGE (b:P {id: x}) MERGE (a)-[:R]->(b))";
      assertThat(explain(load)).doesNotContain("EAGER");
      assertThat(explain(friends + "CALL (a, row) { UNWIND row.friends AS x MERGE (b:P {id: x}) MERGE (a)-[:R]->(b) }")).doesNotContain(
          "EAGER");
      assertThat(explain(friends + "CALL { WITH a, row UNWIND row.friends AS x MERGE (b:P {id: x}) MERGE (a)-[:R]->(b) }")).doesNotContain(
          "EAGER");
      command(load);
      assertThat(count("MATCH (n:P) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).isEqualTo(3);
    }

    private long count(final String query) {
      return ((Number) command(query).getFirst().getProperty("c")).longValue();
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #16350: a MATCH in the body of a CALL reads every entity the clauses before the CALL create, as the same MATCH outside a body
   * does. Every statement runs over 150 rows, more than the 100 of a pull batch.
   */
  @Nested
  class CreateThenMatchInABody extends TestHelper {
    private static final String       ROWS   = "UNWIND range(1, 150) AS i ";
    private static final long         ALL    = 150L * 150L;
    // each one runs the clauses put in the place of %s, which return n, once per row
    private static final List<String> BODIES = List.of(
        "CALL { %s } ",
        "CALL (i) { %s } ",
        "CALL (*) { %s } ",
        "CALL { WITH i %s } ",
        "CALL { WITH * %s } ",
        "CALL (i) { CALL (i) { %s } RETURN n } ",
        "CALL { MATCH (u:U) RETURN count(u) AS n UNION ALL %s } ",
        "CALL (i) { CREATE (:U {id: i}) WITH i %s } ");

    @Override
    protected void beginTest() {
      database.command("sqlscript", """
          CREATE VERTEX TYPE P;
          CREATE VERTEX TYPE K EXTENDS P;
          CREATE VERTEX TYPE U;
          CREATE VERTEX TYPE H;
          CREATE EDGE TYPE R;
          CREATE EDGE TYPE R1 EXTENDS R;
          CREATE EDGE TYPE S;
          """);
    }

    @Test
    void bodyMatchReadsTheNodesCreatedForEveryRow() {
      for (final String write : List.of("MERGE (p:P {id: i}) ", "CREATE (p:P {id: i}) ", "MERGE (p:K {id: i}) ", "CREATE (p:K {id: i}) ",
          "CREATE (p:$('P') {id: i}) ", "CALL (i) { CREATE (:P {id: i}) } ", "CALL (i) { CALL (i) { MERGE (:K {id: i}) } } "))
        for (final String body : BODIES)
          assertSum(ROWS + write + body.formatted("MATCH (b:P) RETURN count(b) AS n"), ALL);
      for (final String read : List.of("OPTIONAL MATCH (b:P) RETURN count(b) AS n", "MATCH (b) WHERE b:P RETURN count(b) AS n"))
        for (final String body : BODIES)
          assertSum(ROWS + "MERGE (p:P {id: i}) " + body.formatted(read), ALL);
    }

    @Test
    void bodyMatchReadsTheRelationshipsCreatedForEveryRow() {
      for (final String write : List.of("CREATE (:H {id: i})-[:R]->(:H) ", "CREATE (:H {id: i})-[:R1]->(:H) ", "MERGE (:H {id: i})-[:R]->(:H) ",
          "CALL (i) { CREATE (:H {id: i})-[:R]->(:H) } "))
        for (final String body : BODIES)
          assertSum(ROWS + write + body.formatted("MATCH ()-[r:R]->() RETURN count(r) AS n"), ALL);
      for (final String read : List.of("MATCH ()-[r]->() RETURN count(r) AS n", "MATCH (a:H) ((x)-[:R]->(y)){1,1} (b) RETURN count(b) AS n"))
        assertSum(ROWS + "MERGE (:H {id: i})-[:R]->(:H) CALL { " + read + " } ", ALL);
    }

    @Test
    void theWhereOfABodyMatchReadsWhatIsCreatedForEveryRow() {
      for (final String where : List.of("EXISTS { MATCH (:P {id: 151 - i}) }", "COUNT { MATCH (b:P) } = 150",
          "EXISTS { MATCH (:P {id: 151 - i})-[:S]->(:H) }")) {
        command("CREATE (:U {id: 0})");
        assertSum(ROWS + "CREATE (p:P {id: i})-[:S]->(:H) CALL (i) { MATCH (u:U) WHERE " + where + " RETURN count(u) AS n } ", 150);
      }
    }

    /** The names a branch of a UNION does not import are new ones, whatever another branch imports. */
    @Test
    void eachBranchImportsItsOwnNames() {
      assertSum(ROWS + "MERGE (p:P {id: i}) CALL { WITH * RETURN i - i AS n UNION ALL MATCH (p:P) RETURN count(p) AS n } ", ALL);
    }

    @Test
    void bodiesThatReadNothingCreatedKeepStreaming() {
      for (final String write : List.of("MERGE (p:P {id: i}) ", "CREATE (p:P {id: i}) ", "MERGE (p:P {id: i}) MERGE (p)-[:S]->(p) "))
        for (final String body : List.of("CALL { MATCH (b:U) RETURN count(b) AS n } ", "CALL (p) { MATCH (p)-[:R]->(x) RETURN count(x) AS n } ",
            "CALL (*) { MATCH (p)-[:R]->(x) RETURN count(x) AS n } ", "CALL { WITH p MATCH (p)-[:R]->(x) RETURN count(x) AS n } ",
            "CALL { WITH * MATCH (p)-[:R]->(x) RETURN count(x) AS n } ",
            "CALL (p) { CALL { WITH * MATCH (p)-[:R]->(x) RETURN count(x) AS n } RETURN n } ",
            "CALL (p) { CALL (p) { WITH p AS q RETURN * } MATCH (q)-[:R]->(x) RETURN count(x) AS n } ",
            "CALL (p) { WITH 1 AS one MATCH (p)-[:R]->(x) RETURN count(x) AS n } ",
            "CALL (p) { MATCH (p) ((x)-[:R]->(y)){1,2} (b) RETURN count(b) AS n } "))
          assertThat(explain(ROWS + write + body + "RETURN sum(n) AS c")).as(write + body).doesNotContain("EAGER");
      assertThat(explain(ROWS + "MERGE (p:P {id: i}) CALL { MATCH (b:P) RETURN count(b) AS n } RETURN sum(n) AS c")).contains("EAGER");
    }

    /** The batches of a CALL IN TRANSACTIONS hand their rows on as they commit: what they create is no reason to read them all first. */
    @Test
    void bodyMatchAfterCallInTransactionsReadsWhatTheBatchesCommitted() {
      final String batches = "CALL (i) { CREATE (:P {id: i}) } IN TRANSACTIONS OF 50 ROWS ";
      final String body = "CALL { MATCH (b:P) RETURN count(b) AS n } RETURN sum(n) AS c";
      assertThat(explain(ROWS + batches + body)).doesNotContain("EAGER");
      // what another clause creates is weighed, and so are the batches by the MATCH and the MERGE that were already weighed against them
      assertThat(explain(ROWS + "CREATE (:P {id: i}) " + batches + body)).contains("EAGER");
      assertThat(explain(ROWS + batches + "MATCH (b:P) RETURN count(b) AS c")).contains("EAGER");
      assertThat(explain(ROWS + batches + "CALL (i) { MERGE (:P {id: 151 - i, g: 1}) } RETURN count(*) AS c")).contains("EAGER");
    }

    private void assertSum(final String query, final long expected) {
      assertThat(((Number) command(query + "RETURN sum(n) AS c").getFirst().getProperty("c")).longValue()).as(query).isEqualTo(expected);
      command("MATCH (n) DETACH DELETE n");
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #16379: the patterns an expression reads (an EXISTS / COUNT / COLLECT subquery, a pattern predicate, a pattern comprehension)
   * see every entity the clauses before create, whatever the clause that holds the expression. Every statement runs over 150 rows, more
   * than the 100 of a pull batch.
   */
  @Nested
  class CreateThenReadInAnExpression extends TestHelper {
    private static final String       ROWS   = "UNWIND range(1, 150) AS i ";
    private static final long         ALL    = 150L * 150L;
    private static final String       COUNT  = "COUNT { MATCH (b:P) }";
    private static final List<String> WRITES = List.of("MERGE (p:P {id: i}) ", "CREATE (p:P {id: i}) ", "MERGE (p:K {id: i}) ",
        "CREATE (p:$('P') {id: i}) ", "CALL (i) { MERGE (:K {id: i}) } ");

    @Override
    protected void beginTest() {
      // a CREATE collects 20,000 rows before it writes: with a batch of two it writes while the rows after them are still to come
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(2);
      database.command("sqlscript", """
          CREATE VERTEX TYPE P;
          CREATE VERTEX TYPE K EXTENDS P;
          CREATE VERTEX TYPE U;
          CREATE VERTEX TYPE H;
          CREATE EDGE TYPE R;
          CREATE EDGE TYPE S;
          """);
    }

    @Override
    protected void endTest() {
      GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.reset();
    }

    /** The four statements of the issue, and the other clauses an expression can stand in. */
    @Test
    void anExpressionReadsTheNodesCreatedForEveryRow() {
      for (final String write : WRITES)
        for (final String read : List.of(
            "RETURN sum(" + COUNT + ") AS c",
            "WITH " + COUNT + " AS n RETURN sum(n) AS c",
            "CALL { RETURN " + COUNT + " AS n } RETURN sum(n) AS c",
            "UNWIND COLLECT { MATCH (b:P) RETURN b.id } AS n RETURN count(n) AS c",
            "RETURN sum(size(COLLECT { MATCH (b:P) RETURN b.id })) AS c",
            "RETURN sum(COUNT { (:P) }) AS c",
            "RETURN sum(COUNT { MATCH (b) WHERE b:P }) AS c",
            "RETURN sum(COUNT { CALL { MATCH (b:P) RETURN b } RETURN b }) AS c",
            "RETURN sum(COUNT { MATCH (b:P) RETURN b UNION ALL MATCH (b:U) RETURN b }) AS c",
            "WITH i, sum(" + COUNT + ") AS n RETURN sum(n) AS c",
            "CREATE (u:U {n: " + COUNT + "}) RETURN sum(u.n) AS c",
            "MERGE (u:U {id: i}) ON CREATE SET u.n = " + COUNT + " RETURN sum(u.n) AS c",
            "CREATE (u:U) SET u.n = " + COUNT + " RETURN sum(u.n) AS c"))
          assertCount(ROWS + write + read, ALL);
    }

    @Test
    void anExpressionThatFiltersReadsTheNodesCreatedForEveryRow() {
      for (final String write : WRITES)
        for (final String read : List.of(
            "WITH i WHERE EXISTS { MATCH (:P {id: 151 - i}) } RETURN count(*) AS c",
            "WITH i WHERE " + COUNT + " = 150 RETURN count(*) AS c",
            "WITH i, EXISTS { (:P {id: 151 - i}) } AS e WHERE e RETURN count(*) AS c",
            "RETURN sum(CASE WHEN EXISTS { MATCH (:P {id: 151 - i}) } THEN 1 ELSE 0 END) AS c"))
          assertCount(ROWS + write + read, 150);
    }

    @Test
    void anExpressionReadsTheRelationshipsCreatedForEveryRow() {
      for (final String write : List.of("MERGE (:H {id: i})-[:R]->(:H) ", "CREATE (:H {id: i})-[:R]->(:H) ",
          "CALL (i) { CREATE (:H {id: i})-[:R]->(:H) } "))
        for (final String read : List.of("COUNT { ()-[:R]->() }", "COUNT { ()-->() }", "size([()-[r:R]->() | r])",
            "COUNT { MATCH (a:H) ((x)-[:R]->(y)){1,1} (b) }"))
          assertCount(ROWS + write + "RETURN sum(" + read + ") AS c", ALL);
      // a relationship from a node every row holds: its pattern predicate and its comprehension grow with the rows of the write
      for (final String read : List.of("sum(size([(h)-[:R]->(x) | x]))", "sum(COUNT { (h)-[:R]->() })")) {
        command("CREATE (:H {id: 0})");
        assertCount("MATCH (h:H {id: 0}) WITH h " + ROWS + "CREATE (h)-[:R]->(:U) RETURN " + read + " AS c", ALL);
      }
    }

    /** In every clause of a CALL body, at any depth, in each branch of a UNION. */
    @Test
    void anExpressionOfABodyReadsTheNodesCreatedForEveryRow() {
      for (final String write : WRITES)
        for (final String body : List.of(
            "CALL (i) { RETURN " + COUNT + " AS n } ",
            "CALL { WITH i RETURN " + COUNT + " AS n } ",
            "CALL (i) { WITH i, " + COUNT + " AS n RETURN n } ",
            "CALL { UNWIND COLLECT { MATCH (b:P) RETURN b.id } AS x RETURN count(x) AS n } ",
            "CALL (i) { CALL (i) { RETURN " + COUNT + " AS n } RETURN n } ",
            "CALL (i) { RETURN 0 AS n UNION ALL RETURN " + COUNT + " AS n } ",
            "CALL (i) { RETURN count(i) AS one, " + COUNT + " AS n } ",
            "CALL (i) { CREATE (u:U {n: " + COUNT + "}) RETURN u.n AS n } ",
            "CALL (i) { WITH i, count(*) AS one WHERE " + COUNT + " = 150 RETURN 150 * one AS n } "))
          assertCount(ROWS + write + body + "RETURN sum(n) AS c", ALL);
    }

    @Test
    void anExpressionOfAForeachReadsTheNodesCreatedForEveryRow() {
      for (final String write : WRITES)
        for (final String foreach : List.of(
            "FOREACH (x IN [1] | CREATE (:U {n: " + COUNT + "})) ",
            "FOREACH (x IN [1] | FOREACH (y IN [1] | CREATE (:U {n: " + COUNT + "}))) ",
            "FOREACH (x IN [" + COUNT + "] | CREATE (:U {n: x})) ")) {
          command(ROWS + write + foreach);
          assertCount("MATCH (u:U) RETURN sum(u.n) AS c", ALL);
        }
    }

    /** The statement starts with a MATCH the optimizer plans. */
    @Test
    void anExpressionReadsTheNodesCreatedForEveryRowOfAMatch() {
      for (final String write : List.of("MERGE (p:P {id: h.id}) ", "CREATE (p:P {id: h.id}) ", "MERGE (p:K {id: h.id}) "))
        for (final String read : List.of("RETURN sum(" + COUNT + ") AS c", "WITH " + COUNT + " AS n RETURN sum(n) AS c",
            "UNWIND COLLECT { MATCH (b:P) RETURN b.id } AS n RETURN count(n) AS c",
            "CREATE (u:U {n: " + COUNT + "}) RETURN sum(u.n) AS c")) {
          command(ROWS + "CREATE (:H {id: i})");
          assertCount("MATCH (h:H) " + write + read, ALL);
        }
    }

    /** The values a CREATE or a MERGE writes are evaluated before its entities exist: a subquery in them that uses such a name binds a new one. */
    @Test
    void anInlinePropertyReadsTheNodesCreatedForEveryRow() {
      for (final String name : List.of("b", "u"))
        for (final String read : List.of("CREATE (u:U {n: COUNT { MATCH (%s:P) }}) RETURN sum(u.n) AS c",
            "MERGE (u:U {id: i, n: COUNT { MATCH (%s:P) }}) RETURN sum(u.n) AS c"))
          assertCount(ROWS + "MERGE (p:P {id: i}) " + read.formatted(name), ALL);
      for (final String pattern : List.of("(u:U {n: COUNT { MATCH (b:P) }})", "(h:H), (u:U {n: COUNT { MATCH (b:P) }})")) {
        command("CREATE (:U {n: 150}), (:H)");
        assertCount(ROWS + "MERGE (p:P {id: i}) MATCH " + pattern + " RETURN count(*) AS c", 150);
      }
      // in a MATCH the name is the node it finds, which is no read of P
      assertThat(explain(ROWS + "MERGE (p:P {id: i}) MATCH (u:U {n: COUNT { MATCH (u:P) }}) RETURN count(*) AS c")).doesNotContain("EAGER");
    }

    /** A top-k sort evaluates its key as each row arrives. */
    @Test
    void anOrderByReadsTheNodesCreatedForEveryRow() {
      for (final String read : List.of("RETURN i AS c ORDER BY COUNT { MATCH (b:P) WHERE b.id = 151 - i } DESC, i DESC LIMIT 1",
          "WITH i ORDER BY COUNT { MATCH (b:P) WHERE b.id = 151 - i } DESC, i DESC LIMIT 1 RETURN i AS c"))
        assertCount(ROWS + "MERGE (p:P {id: i}) " + read, 150);
    }

    @Test
    void expressionsThatReadNothingCreatedKeepStreaming() {
      for (final String write : List.of("MERGE (p:P {id: i}) ", "CREATE (p:P {id: i}) ", "MERGE (p:P {id: i}) MERGE (p)-[:S]->(p) "))
        for (final String read : List.of(
            "RETURN count(*) AS c",
            "RETURN sum(COUNT { MATCH (b:U) }) AS c",
            "RETURN sum(COUNT { (p)-[:R]->() }) AS c",
            "RETURN sum(size([(p)-[:R]->(x:U) WHERE (x)-[:R]->(:H) | x])) AS c",
            "RETURN sum(COUNT { MATCH (p)-[:R]->(x:U) WITH x MATCH (x)-[:R]->(:H) MATCH (p)-[:R]->(x) }) AS c",
            "RETURN sum(COUNT { MATCH (u:U) WHERE EXISTS { (u)-[:R]->() } }) AS c",
            "RETURN [x IN [p] WHERE EXISTS { (x)-[:R]->() } | x.id] AS c",
            "WITH p WHERE EXISTS { (p)-[:R]->(:U) } RETURN count(p) AS c",
            "WITH p AS q WHERE EXISTS { (q)-[:R]->(:U) } RETURN count(q) AS c",
            "WITH count(p) AS n WHERE n < " + COUNT + " RETURN n AS c",
            "RETURN count(p) AS c ORDER BY " + COUNT,
            "UNWIND COLLECT { MATCH (u:U) RETURN u } AS u RETURN count(u) AS c",
            "CREATE (:U {n: COUNT { (p)-[:R]->() }}) RETURN count(*) AS c",
            "MERGE (u:U {id: i}) ON CREATE SET u.n = COUNT { (u)-[:R]->() } RETURN count(u) AS c",
            "FOREACH (x IN [p] | CREATE (:U {n: COUNT { (x)-[:R]->() }})) RETURN count(*) AS c",
            "CALL (p) { RETURN COUNT { (p)-[:R]->() } AS n } RETURN sum(n) AS c",
            "CALL { WITH p RETURN COUNT { (p)-[:R]->() } AS n } RETURN sum(n) AS c",
            "CALL (p) { MATCH (u:U) WITH u WHERE EXISTS { (u)-[:R]->(p) } RETURN count(u) AS n } RETURN sum(n) AS c"))
          assertThat(explain(ROWS + write + read)).as(write + read).doesNotContain("EAGER");
      assertThat(explain(ROWS + "MERGE (p:P {id: i}) RETURN sum(" + COUNT + ") AS c")).contains("EAGER");
    }

    /** One barrier is enough, however many clauses after it read what was created before it. */
    @Test
    void oneBarrierServesEveryReadAfterIt() {
      final String plan = explain(ROWS + "MERGE (p:P {id: i}) WITH i, " + COUNT + " AS a UNWIND [" + COUNT + "] AS b RETURN sum(a + b + "
          + COUNT + ") AS c");
      assertThat(plan.split("EAGER", -1)).hasSize(2);
    }

    /** The batches of a CALL IN TRANSACTIONS hand their rows on as they commit: an expression after them reads what they committed. */
    @Test
    void anExpressionAfterCallInTransactionsReadsWhatTheBatchesCommitted() {
      final String batches = "CALL (i) { CREATE (:P {id: i}) } IN TRANSACTIONS OF 50 ROWS ";
      for (final String read : List.of("RETURN sum(" + COUNT + ") AS c", "WITH " + COUNT + " AS n RETURN sum(n) AS c",
          "CALL { RETURN " + COUNT + " AS n } RETURN sum(n) AS c")) {
        assertThat(explain(ROWS + batches + read)).as(read).doesNotContain("EAGER");
        assertThat(explain(ROWS + "CREATE (:P {id: i}) " + batches + read)).as(read).contains("EAGER");
      }
    }

    private void assertCount(final String query, final long expected) {
      assertThat(((Number) command(query).getFirst().getProperty("c")).longValue()).as(query).isEqualTo(expected);
      command("MATCH (n) DETACH DELETE n");
    }

    private List<Result> command(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }
}
