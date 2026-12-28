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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for which index a MATCH or a MERGE seeks: the whole key of a composite index over another index that shares
 * its leading column, the bound prefix of a composite key, and the index of every alternative of a label disjunction, which is
 * also costed from every alternative.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue
 * number above each test: their fixtures differ.
 */
class CypherIndexSeekPlanningTest {
  /**
   * Regression tests for #12557: a node pattern that binds every column of a composite index must seek that index on the whole
   * key, whatever other composite index shares its leading column. The cost-based optimizer took the first index whose FIRST column
   * the pattern bound, then filtered the other columns row by row, so a lookup by {@code (tenantId, id)} read the whole tenant
   * whenever an index on {@code (tenantId, name)} sat in front of it. A label disjunction ({@code (n:A|B)}) must seek the index of
   * each type, with the same choice.
   * <p>
   * The types hold the same indexes in the opposite order, because which one used to win depended on the order of the schema.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CompositeIndexFullKeyChoice extends TestHelper {
    private static final int PER_TENANT = 300;

    @Override
    protected void beginTest() {
      // wholeKeyFirst: the (tenantId, id) index is created before the (tenantId, name) one; wholeKeyLast: after it
      createType("EA", true);
      createType("EB", false);
      createType("LA", true);
      createType("LB", false);

      // the whole key is the only index that leads with the tenant
      createTypeWithIndexes("EC", "(tenantId, id) NOTUNIQUE");
      // a UNIQUE whole key next to an index of the same leading column
      createTypeWithIndexes("EU", "(tenantId, name) NOTUNIQUE", "(tenantId, id) UNIQUE");
      // a single-column index on the second column does not hide the whole key either
      createTypeWithIndexes("EI", "(tenantId, name) NOTUNIQUE", "(id) NOTUNIQUE", "(tenantId, id) NOTUNIQUE");
      // a longer key that binds the same columns: the exact key is read as a lookup, the longer one as a prefix range
      createTypeWithIndexes("EL", "(tenantId, id, name) NOTUNIQUE", "(tenantId, id) NOTUNIQUE");
      // a UNIQUE whole key that binds fewer columns than a longer key over the same leading columns
      createTypeWithIndexes("EV", "(tenantId, id, name) NOTUNIQUE", "(tenantId, id) UNIQUE");
    }

    private void createType(final String type, final boolean wholeKeyFirst) {
      if (wholeKeyFirst)
        createTypeWithIndexes(type, "(tenantId, id) NOTUNIQUE", "(tenantId, name) NOTUNIQUE");
      else
        createTypeWithIndexes(type, "(tenantId, name) NOTUNIQUE", "(tenantId, id) NOTUNIQUE");
    }

    private void createTypeWithIndexes(final String type, final String... indexes) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".tenantId STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".id STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
      for (final String index : indexes)
        database.command("sql", "CREATE INDEX ON " + type + " " + index);
      database.transaction(() -> {
        for (final String tenant : List.of("t1", "t2"))
          for (int i = 1; i <= PER_TENANT; i++)
            database.newVertex(type).set("tenantId", tenant).set("id", type + "-" + i).set("name", "n" + i).save();
      });
    }

    // Regression: #12557
    @Test
    void inlineEqualityOnEveryColumnSeeksTheWholeKey() {
      for (final String type : List.of("EA", "EB")) {
        final String plan = explain("MATCH (e:" + type + " {tenantId: $t, id: $v}) RETURN e.id AS id");
        assertThat(plan).as("plan of %s", type).contains("NodeIndexSeek").contains("[tenantId,id]");
        assertThat(plan).as("plan of %s", type).doesNotContain("NodeByLabelScan");
        assertThat(ids("MATCH (e:" + type + " {tenantId: $t, id: $v}) RETURN e.id AS id", type + "-150")).containsExactly(type + "-150");
      }
    }

    // Regression: #12557
    @Test
    void whereEqualityOnEveryColumnSeeksTheWholeKey() {
      for (final String type : List.of("EA", "EB")) {
        final String query = "MATCH (e:" + type + ") WHERE e.tenantId = $t AND e.id = $v RETURN e.id AS id";
        final String plan = explain(query);
        assertThat(plan).as("plan of %s", type).contains("NodeIndexSeek").contains("[tenantId,id]");
        assertThat(ids(query, type + "-7")).containsExactly(type + "-7");
      }
    }

    // Regression: #12557
    @Test
    void theColumnsOfTheKeyMayBeWrittenInAnyOrder() {
      for (final String type : List.of("EA", "EB")) {
        final String query = "MATCH (e:" + type + " {id: $v, tenantId: $t}) RETURN e.id AS id";
        assertThat(explain(query)).as("plan of %s", type).contains("NodeIndexSeek").contains("[tenantId,id]");
        assertThat(ids(query, type + "-299")).containsExactly(type + "-299");
      }
    }

    // Regression: #12557
    @Test
    void theWholeKeyIsSoughtWhateverOtherIndexesTheTypeHolds() {
      for (final String type : List.of("EC", "EU", "EI")) {
        final String query = "MATCH (e:" + type + " {tenantId: $t, id: $v}) RETURN e.id AS id";
        final String plan = explain(query);
        assertThat(plan).as("plan of %s", type).contains("NodeIndexSeek").contains("[tenantId,id]");
        assertThat(plan).as("plan of %s", type).doesNotContain("[tenantId,name]").doesNotContain("NodeByLabelScan");
        assertThat(ids(query, type + "-250")).as("rows of %s", type).containsExactly(type + "-250");
      }
    }

    // Regression: #12557
    @Test
    void theIndexThatBindsFewerColumnsOfAKeyIsNotChosenOverAnExactOne() {
      final String query = "MATCH (e:EL {tenantId: $t, id: $v}) RETURN e.id AS id";
      final String plan = explain(query);
      assertThat(plan).contains("NodeIndexSeek").contains("[tenantId,id]").doesNotContain("[tenantId,id,name]");
      assertThat(ids(query, "EL-5")).containsExactly("EL-5");
    }

    // Regression: #12557
    @Test
    void aUniqueWholeKeyIsChosenOverALongerKeyThatIsFullyBound() {
      final String query = "MATCH (e:EV {tenantId: $t, id: $v, name: 'n5'}) RETURN e.id AS id";
      final String plan = explain(query);
      assertThat(plan).contains("NodeIndexSeek").contains("[tenantId,id]").doesNotContain("[tenantId,id,name]");
      assertThat(ids(query, "EV-5")).containsExactly("EV-5");
    }

    // Regression: #12557
    @Test
    void theColumnsOfAKeyThePatternLeavesUnboundStayPrefixSeeks() {
      // only the tenant is bound: both indexes lead with it and tie, so the index name picks the same one for either creation order,
      // and the id is filtered above the prefix range
      for (final String type : List.of("EA", "EB")) {
        final String query = "MATCH (e:" + type + " {tenantId: $t}) RETURN e.id AS id";
        final String plan = explain(query);
        assertThat(plan).as("plan of %s", type).contains("NodeIndexSeek").contains("[tenantId,id]").doesNotContain("NodeByLabelScan");
        assertThat(ids(query, "x")).as("rows of %s", type).hasSize(PER_TENANT);
      }
    }

    // Regression: #12557
    @Test
    void theSameSchemaIsAlwaysPlannedTheSameWay() {
      final String first = explain("MATCH (e:EA {tenantId: $t}) RETURN e.id AS id");
      for (int i = 0; i < 5; i++)
        assertThat(explain("MATCH (e:EA {tenantId: $t}) RETURN e.id AS id")).isEqualTo(first);
    }

    // Regression: #12557
    @Test
    void aKeyWithNoMatchingTenantAnswersNothing() {
      for (final String type : List.of("EA", "EB"))
        assertThat(ids("MATCH (e:" + type + " {tenantId: 't3', id: $v}) RETURN e.id AS id", type + "-1")).isEmpty();
    }

    // Regression: #12557
    @Test
    void aLabelDisjunctionSeeksTheWholeKeyOfEveryType() {
      final String query = "MATCH (n:EA|LB {tenantId: $t, id: $v}) RETURN n.id AS id";
      final String plan = explain(query);
      assertThat(plan).contains("NodeByLabelDisjunctionIndexSeek").doesNotContain("NodeByLabelDisjunctionScan");
      assertThat(plan).contains("[tenantId,id]");
      assertThat(ids(query, "EA-42")).containsExactly("EA-42");
      assertThat(ids(query, "LB-42")).containsExactly("LB-42");
      assertThat(ids(query, "EB-42")).isEmpty();
    }

    // Regression: #12557
    @Test
    void aLabelDisjunctionAfterUnwindSeeksTheWholeKeyOfEveryType() {
      for (final String types : List.of("EA|LB", "EB|LA")) {
        final String query = "UNWIND [$v] AS v MATCH (n:" + types + " {tenantId: $t, id: v}) RETURN n.id AS id";
        final String first = types.substring(0, 2);
        final String second = types.substring(3, 5);
        assertThat(profile(query, first + "-9")).as("plan of %s", types).contains("[tenantId, id]").doesNotContain("[tenantId, name]");
        assertThat(ids(query, first + "-9")).containsExactly(first + "-9");
        assertThat(ids(query, second + "-9")).containsExactly(second + "-9");
      }
    }

    // Regression: #12557
    @Test
    void aNodeBoundAfterAWithSeeksTheWholeKey() {
      for (final String type : List.of("EA", "EB")) {
        final String query = "WITH $v AS v MATCH (e:" + type + " {tenantId: $t, id: v}) RETURN e.id AS id";
        assertThat(ids(query, type + "-33")).containsExactly(type + "-33");
        // looked up by the value of the row on the optimizer (#15778)
        assertThat(profile(query, type + "-33")).as("plan of %s", type).contains("IndexNestedLoopJoin(e:" + type + ") [index=" + type + "[tenantId,id]");
      }
    }

    private List<String> ids(final String query, final String value) {
      final List<String> got = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, Map.of("t", "t1", "v", value))) {
        while (rs.hasNext())
          got.add(rs.next().getProperty("id"));
      }
      return got;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, Map.of("t", "t1", "v", "x"))) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private String profile(final String query, final String value) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, Map.of("t", "t1", "v", value))) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression tests for #11576: on the non-optimized path a node pattern that binds only the leading properties of a
   * composite index, {@code (n:T {a: $x})} on {@code T(a, b)}, never used the index and scanned the whole type: the step
   * required every property of the index. A MATCH after a CALL and an OPTIONAL MATCH run there, as {@code UNWIND $rows AS row
   * MATCH ...} did before it looked the node up by the value of the row on the optimizer, by a seek of the same prefix (#15778).
   * The step now reads the range of the bound prefix, and its row filter checks the rest as before. A MERGE matches through a lookup
   * of its own, which required the whole key as well: it reads the prefix too, whole and against one committed state, since an entry
   * it missed would make it create a node that exists.
   */
  @Nested
  class CompositeIndexPrefixSeek extends TestHelper {

    private static final String PREFIX_SEEK = "[index: T[a, b], prefix: a]";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE T");
      database.command("sql", "CREATE PROPERTY T.a STRING");
      database.command("sql", "CREATE PROPERTY T.b INTEGER");
      database.command("sql", "CREATE INDEX ON T (a, b) NOTUNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < 200; i++)
          database.newVertex("T").set("a", "k" + (i % 50)).set("b", i).save();
      });
    }

    private void createUnbalancedTypes() {
      // a hash composite index: it answers a whole key only
      database.command("sql", "CREATE VERTEX TYPE H");
      database.command("sql", "CREATE PROPERTY H.a STRING");
      database.command("sql", "CREATE PROPERTY H.b INTEGER");
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.HASH, false, "H", "a", "b");
      // an index declared on a supertype, queried through a subtype that has a sibling
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE PROPERTY P.a STRING");
      database.command("sql", "CREATE PROPERTY P.b INTEGER");
      database.command("sql", "CREATE INDEX ON P (a, b) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE C1 EXTENDS P");
      database.command("sql", "CREATE VERTEX TYPE C2 EXTENDS P");
      // a unique single-column index next to a composite one
      database.command("sql", "CREATE VERTEX TYPE U");
      database.command("sql", "CREATE PROPERTY U.id INTEGER");
      database.command("sql", "CREATE PROPERTY U.a STRING");
      database.command("sql", "CREATE PROPERTY U.b INTEGER");
      database.command("sql", "CREATE PROPERTY U.c INTEGER");
      database.command("sql", "CREATE INDEX ON U (id) UNIQUE");
      database.command("sql", "CREATE INDEX ON U (a, b, c) NOTUNIQUE");
      // a prefix holding more entries than one eager read
      database.command("sql", "CREATE VERTEX TYPE W");
      database.command("sql", "CREATE PROPERTY W.a STRING");
      database.command("sql", "CREATE PROPERTY W.b INTEGER");
      database.command("sql", "CREATE INDEX ON W (a, b) NOTUNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < 20; i++) {
          database.newVertex("H").set("a", "k" + (i % 4)).set("b", i).save();
          database.newVertex("C1").set("a", "k" + (i % 4)).set("b", i).save();
          database.newVertex("C2").set("a", "k" + (i % 4)).set("b", 1000 + i).save();
          database.newVertex("U").set("id", i).set("a", "k" + (i % 4)).set("b", i % 2).set("c", i).save();
        }
        for (int i = 0; i < 600; i++)
          database.newVertex("W").set("a", "same").set("b", i).save();
      });
    }

    // Regression: #11576
    @Test
    void aHashIndexDeclinesAPartialKey() {
      createUnbalancedTypes();
      final String query = LegacySteps.FIRST_CLAUSE + "MATCH (n:H {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(query, Map.of("x", "k1"))).containsExactly(1, 5, 9, 13, 17);
      assertThat(profile(query, Map.of("x", "k1"))).doesNotContain("prefix:");
    }

    // Regression: #11576
    @Test
    void anInheritedIndexDoesNotReturnSiblingRecords() {
      createUnbalancedTypes();
      final String query = LegacySteps.FIRST_CLAUSE + "MATCH (n:C1 {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(query, Map.of("x", "k1"))).containsExactly(1, 5, 9, 13, 17);
      assertThat(profile(query, Map.of("x", "k1"))).contains("prefix: a");
    }

    // Regression: #11576
    @Test
    void aWholeKeyBeatsAPrefixOfAnotherIndex() {
      createUnbalancedTypes();
      final Map<String, Object> params = Map.of("x", "k3", "y", 1, "id", 7);
      final String inline = LegacySteps.FIRST_CLAUSE + "MATCH (n:U {a: $x, b: $y}) WHERE n.id = $id RETURN n.c AS b";
      assertThat(values(inline, params)).containsExactly(7);
      assertThat(profile(inline, params)).contains("U[id]").doesNotContain("prefix:");
      final String mixed = LegacySteps.FIRST_CLAUSE + "MATCH (n:U {id: $id, a: $x}) RETURN n.c AS b";
      assertThat(values(mixed, params)).containsExactly(7);
      assertThat(profile(mixed, params)).contains("U[id]").doesNotContain("prefix:");
    }

    // Regression: #11576
    @Test
    void aPrefixHoldingManyEntriesIsStreamed() {
      createUnbalancedTypes();
      final String query = LegacySteps.FIRST_CLAUSE + "MATCH (n:W {a: $x}) RETURN n.b AS b ORDER BY b";
      final List<Integer> all = new ArrayList<>();
      for (int i = 0; i < 600; i++)
        all.add(i);
      assertThat(values(query, Map.of("x", "same"))).containsExactlyElementsOf(all);
      assertThat(profile(query, Map.of("x", "same"))).contains("prefix: a");
      assertThat(values("WITH 1 AS one MATCH (n:W {a: $x}) RETURN n.b AS b LIMIT 3", Map.of("x", "same"))).hasSize(3);
    }

    // Regression: #11576
    @Test
    void prefixLookupsSeekTheCompositeIndex() {
      final Object[][] cases = {
          { LegacySteps.FIRST_CLAUSE + "MATCH (n:T {a: $x}) RETURN n.b AS b ORDER BY b", Map.of("x", "k7") },
          { "OPTIONAL MATCH /*steps*/ (n:T {a: $x}) RETURN n.b AS b ORDER BY b", Map.of("x", "k7") },
          { "UNWIND $xs AS x MATCH (n:T {a: x}) RETURN n.b AS b ORDER BY b", Map.of("xs", List.of("k7")) },
          { "UNWIND $xs AS x MATCH (n:T) WHERE n.a = x RETURN n.b AS b ORDER BY b", Map.of("xs", List.of("k7")) },
          // the steps seek the prefix with the value of each row too
          { "UNWIND $xs AS x MATCH (n:T {a: x}) OPTIONAL MATCH /*steps*/ (n)-[:NONE]->(z) RETURN n.b AS b ORDER BY b", Map.of("xs", List.of("k7")) } };
      for (final Object[] testCase : cases) {
        @SuppressWarnings("unchecked")
        final Map<String, Object> params = (Map<String, Object>) testCase[1];
        final String query = (String) testCase[0];
        assertThat(values(query, params)).as(query).containsExactly(7, 57, 107, 157);
        // A MATCH after an UNWIND seeks the prefix once per row on the optimizer (#15778)
        assertThat(profile(query, params)).as(query)
            .contains(query.startsWith("UNWIND") && !query.contains("OPTIONAL") ? "IndexNestedLoopJoin(n:T) [index=T[a,b], a=x]" : PREFIX_SEEK);
      }
    }

    // Regression: #11576
    /** MERGE matches through its own node lookup, which required the whole key too and scanned the type for a prefix. */
    @Test
    void mergeSeeksTheBoundPrefix() {
      final String query = "MERGE (n:T {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(query, Map.of("x", "k7"))).containsExactly(7, 57, 107, 157);
      assertThat(profile(query, Map.of("x", "k7"))).contains("+ MERGE " + PREFIX_SEEK);
      assertThat(countT()).isEqualTo(200L);
      // under UNWIND every row seeks, and the vertex the first row created is found by the second through the transaction's own
      // index changes, so one is created, not two
      final String unwind = "UNWIND $xs AS x MERGE (n:T {a: x}) RETURN n.b AS b";
      database.transaction(() -> assertThat(values(unwind, Map.of("xs", List.of("k3", "fresh", "fresh")))).hasSize(4));
      assertThat(countT()).isEqualTo(201L);
      assertThat(profile(unwind, Map.of("xs", List.of("k3")))).contains("+ MERGE " + PREFIX_SEEK);
      // the whole key keeps the exact lookup
      assertThat(profile("MERGE (n:T {a: $x, b: $y}) RETURN n.b AS b", Map.of("x", "k7", "y", 57))).contains("+ MERGE [index: T[a, b]]");
      assertThat(countT()).isEqualTo(201L);
    }

    // Regression: #11576
    /** A deleted entry is not matched: the prefix read skips the tombstones, so MERGE creates exactly one node again. */
    @Test
    void mergeDoesNotMatchADeletedPrefix() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T {a: 'k9'}) DELETE n"));
      assertThat(countT()).isEqualTo(196L);
      database.transaction(() -> assertThat(values("MERGE (n:T {a: $x}) RETURN n.b AS b", Map.of("x", "k9"))).isEmpty());
      assertThat(countT()).isEqualTo(197L);
      assertThat(values("MERGE (n:T {a: $x}) RETURN 1 AS b", Map.of("x", "k9"))).hasSize(1);
      assertThat(countT()).isEqualTo(197L);
    }

    // Regression: #11576
    @Test
    void mergeOnAHashIndexOrAnInheritedIndex() {
      createUnbalancedTypes();
      // a hash index answers a whole key only: the scan answers, with the same rows
      final String hash = "MERGE (n:H {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(hash, Map.of("x", "k1"))).containsExactly(1, 5, 9, 13, 17);
      assertThat(profile(hash, Map.of("x", "k1"))).doesNotContain("prefix:");
      // an index declared on the supertype also holds the sibling's records, which MERGE must not match
      final String inherited = "MERGE (n:C1 {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(inherited, Map.of("x", "k1"))).containsExactly(1, 5, 9, 13, 17);
      assertThat(profile(inherited, Map.of("x", "k1"))).contains("[index: P[a, b], prefix: a]");
      // a prefix over more entries than one consistent read holds is still read whole
      assertThat(values("MERGE (n:W {a: $x}) RETURN n.b AS b", Map.of("x", "same"))).hasSize(600);
      assertThat(values("MATCH (n:W) RETURN count(n) AS b", Map.of())).containsExactly(600);
    }

    // Regression: #11576
    /** A MERGE of a path whose new end is found through its index reads the prefix too. */
    @Test
    void mergeOfAPathSeeksTheBoundPrefix() {
      database.transaction(() -> database.command("opencypher", "CREATE (:K {id: 1})"));
      final String query = "MATCH (k:K {id: 1}) MERGE (k)-[:R]->(n:T {a: $x}) RETURN n.b AS b ORDER BY b";
      // no K-[:R]->T path yet: one is created, with a new T node
      database.transaction(() -> assertThat(values(query.replace("n.b AS b", "1 AS b"), Map.of("x", "k7"))).containsExactly(1));
      assertThat(countT()).isEqualTo(201L);
      database.transaction(() -> database.command("opencypher", "MATCH (k:K), (n:T {a: 'k7', b: 57}) CREATE (k)-[:R]->(n)"));
      assertThat(values(query, Map.of("x", "k7"))).containsExactly(57);
      assertThat(countT()).isEqualTo(201L);
    }

    // Regression: #11576
    /**
     * A range of an LSM index whose last keys were deleted in an earlier transaction ends on tombstones, where the cursor can
     * answer null after an optimistic hasNext(): the seeks read past them rather than handing a null on as a record.
     */
    @Test
    void aPrefixEndingOnDeletedKeysIsReadPastTheTombstones() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) WHERE n.a = 'k7' AND n.b > 100 DELETE n"));
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) WHERE n.a = 'k8' DELETE n"));
      final String match = "WITH 1 AS one MATCH (n:T {a: $x}) RETURN n.b AS b ORDER BY b";
      assertThat(values(match, Map.of("x", "k7"))).containsExactly(7, 57);
      assertThat(values(match, Map.of("x", "k8"))).isEmpty();
      assertThat(values("MATCH (n:T {a: $x}) RETURN n.b AS b ORDER BY b", Map.of("x", "k7"))).containsExactly(7, 57);
      assertThat(values("MERGE (n:T {a: $x}) RETURN n.b AS b ORDER BY b", Map.of("x", "k7"))).containsExactly(7, 57);
      assertThat(countT()).isEqualTo(194L);
    }

    // Regression: #11576
    /**
     * A prefix range reaches a record only through its entries: an unbound column indexed BY ITEM gives a record one entry per
     * element and none for an empty list. Read as a prefix, such an index misses records and repeats others, so MATCH would lose
     * rows and MERGE create duplicates: the scan answers instead, on the ordered path, the optimizer's and MERGE. A null in an
     * unbound column is no hole, even where null keys are skipped: only a key whose every column is null is (issue #8978).
     */
    @Test
    void aPrefixThatMissesRecordsIsNotRead() {
      database.command("sql", "CREATE VERTEX TYPE X");
      database.command("sql", "CREATE PROPERTY X.a STRING");
      database.command("sql", "CREATE PROPERTY X.tags LIST OF STRING");
      database.command("sql", "CREATE INDEX ON X (a, tags BY ITEM) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE S");
      database.command("sql", "CREATE PROPERTY S.a STRING");
      database.command("sql", "CREATE PROPERTY S.b INTEGER");
      database.command("sql", "CREATE INDEX ON S (a, b) NOTUNIQUE NULL_STRATEGY SKIP");
      database.transaction(() -> {
        database.newVertex("X").set("a", "x").set("tags", List.of()).save();
        database.newVertex("X").set("a", "x").set("tags", List.of("t1", "t2", "t3")).save();
        database.newVertex("S").set("a", "s").save();
        database.newVertex("S").set("a", "s").set("b", 1).save();
      });
      for (final String label : List.of("X", "S")) {
        final boolean prefixRead = label.equals("S");
        final Map<String, Object> params = Map.of("v", label.toLowerCase(Locale.ROOT));
        final String ordered = LegacySteps.FIRST_CLAUSE + "MATCH (n:" + label + " {a: $v}) RETURN 1 AS b";
        assertThat(values(ordered, params)).as(ordered).hasSize(2);
        assertThat(profile(ordered, params).contains("prefix: a")).as(ordered).isEqualTo(prefixRead);
        final String optimized = "MATCH (n:" + label + " {a: $v}) RETURN 1 AS b";
        assertThat(values(optimized, params)).as(optimized).hasSize(2);
        final String where = "MATCH (n:" + label + ") WHERE n.a = $v RETURN 1 AS b";
        assertThat(values(where, params)).as(where).hasSize(2);
        final String merge = "MERGE (n:" + label + " {a: $v}) RETURN 1 AS b";
        database.transaction(() -> assertThat(values(merge, params)).as(merge).hasSize(2));
        assertThat(profile(merge, params).contains("prefix: a")).as(merge).isEqualTo(prefixRead);
        assertThat(values("MATCH (n:" + label + ") RETURN count(n) AS b", Map.of())).containsExactly(2);
      }
    }

    private long countT() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM T")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    // Regression: #11576
    @Test
    void theUnboundPropertiesAreStillFiltered() {
      final String query = "WITH 1 AS one MATCH (n:T {a: $x}) WHERE n.b > 100 RETURN n.b AS b ORDER BY b";
      assertThat(values(query, Map.of("x", "k7"))).containsExactly(107, 157);
      assertThat(values("WITH 1 AS one MATCH (n:T {a: $x}) RETURN n.b AS b", Map.of("x", "missing"))).isEmpty();
    }

    // Regression: #11576
    @Test
    void aFullKeyStillUsesTheExactLookup() {
      final String query = LegacySteps.FIRST_CLAUSE + "MATCH (n:T {a: $x, b: $y}) RETURN n.b AS b";
      assertThat(values(query, Map.of("x", "k7", "y", 57))).containsExactly(57);
      assertThat(profile(query, Map.of("x", "k7", "y", 57))).contains("[index: T[a, b]]");
    }

    private List<Integer> values(final String query, final Map<String, Object> params) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = run(query, params)) {
        while (rs.hasNext()) {
          final Number b = rs.next().getProperty("b");
          if (b != null)
            out.add(b.intValue());
        }
      }
      return out;
    }

    /** A MERGE is a write, which only a command may run. */
    private ResultSet run(final String query, final Map<String, Object> params) {
      return query.contains("MERGE") ? database.command("opencypher", query, params) : LegacySteps.queryAsMarked(database, query, params);
    }

    private String profile(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = run("PROFILE " + query, params)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression test for issue #6397: a label disjunction ({@code (n:A|B {id: $x})}) always executed as
   * {@code NodeByLabelDisjunctionScan}, a full scan of every alternative's type, even when every alternative has an
   * index that could resolve the equality predicate with a seek.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DisjunctionIndexSeek extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        final var typeA = database.getSchema().createVertexType("Alpha6397");
        typeA.createProperty("id", String.class);
        typeA.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

        final var typeB = database.getSchema().createVertexType("Bravo6397");
        typeB.createProperty("id", String.class);
        typeB.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

        // No index at all: used to prove the all-or-nothing fallback still returns correct rows.
        final var typeC = database.getSchema().createVertexType("Charlie6397");
        typeC.createProperty("id", String.class);

        // A second, non-indexed property on the indexed types: used to prove a disjunction with more than one
        // equality predicate still finds the indexed one regardless of which the planner sees first.
        typeA.createProperty("tag", String.class);
        typeB.createProperty("tag", String.class);

        // A composite index (id, tag), on its own pair of types so it does not interact with the single-column
        // index above: used to prove the disjunction seek's per-root prefix values are propagated, not collapsed
        // to a single-column seek regardless of how many columns the matched index actually has.
        final var typeE = database.getSchema().createVertexType("Echo6397");
        typeE.createProperty("id", String.class);
        typeE.createProperty("tag", String.class);
        typeE.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id", "tag");

        final var typeF = database.getSchema().createVertexType("Foxtrot6397");
        typeF.createProperty("id", String.class);
        typeF.createProperty("tag", String.class);
        typeF.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id", "tag");
      });

      database.transaction(() -> {
        for (int i = 0; i < 50; i++)
          database.command("opencypher", "CREATE (:Alpha6397 {id: $id, tag: 'unindexed'})", Map.of("id", "a" + i));
        for (int i = 0; i < 50; i++)
          database.command("opencypher", "CREATE (:Bravo6397 {id: $id, tag: 'unindexed'})", Map.of("id", "b" + i));
        for (int i = 0; i < 5; i++)
          database.command("opencypher", "CREATE (:Charlie6397 {id: $id})", Map.of("id", "c" + i));
        for (int i = 0; i < 20; i++)
          database.command("opencypher", "CREATE (:Echo6397 {id: $id, tag: $tag})", Map.of("id", "e" + i, "tag", "t" + i));
        for (int i = 0; i < 20; i++)
          database.command("opencypher", "CREATE (:Foxtrot6397 {id: $id, tag: $tag})", Map.of("id", "f" + i, "tag", "t" + i));
      });
    }

    // Regression: #6397
    @Test
    void inlinePropertyEqualityOnEveryIndexedAlternativeUsesASeek() {
      final String plan = profilePlan("MATCH (n:Alpha6397|Bravo6397 {id: 'a1'}) RETURN n.id AS k");
      assertThat(plan).as("plan\n%s", plan)
          .contains("NodeByLabelDisjunctionIndexSeek")
          .doesNotContain("NodeByLabelDisjunctionScan");

      assertThat(ids("MATCH (n:Alpha6397|Bravo6397 {id: 'a1'}) RETURN n.id AS k")).containsExactly("a1");
    }

    // Regression: #6397
    @Test
    void whereClauseEqualityOnEveryIndexedAlternativeUsesASeek() {
      final String query = "MATCH (n:Alpha6397|Bravo6397) WHERE n.id = 'b7' RETURN n.id AS k";
      final String plan = profilePlan(query);
      assertThat(plan).as("plan\n%s", plan)
          .contains("NodeByLabelDisjunctionIndexSeek")
          .doesNotContain("NodeByLabelDisjunctionScan");

      assertThat(ids(query)).containsExactly("b7");
    }

    // Regression: #6397
    @Test
    void oneNonIndexedAlternativeFallsBackToTheFullScanButStaysCorrect() {
      final String plan = profilePlan("MATCH (n:Alpha6397|Charlie6397 {id: 'a2'}) RETURN n.id AS k");
      assertThat(plan).as("all-or-nothing: Charlie6397 has no index, so the whole disjunction stays a scan\n%s", plan)
          .contains("NodeByLabelDisjunctionScan")
          .doesNotContain("NodeByLabelDisjunctionIndexSeek");

      assertThat(ids("MATCH (n:Alpha6397|Charlie6397 {id: 'a2'}) RETURN n.id AS k")).containsExactly("a2");
      assertThat(ids("MATCH (n:Alpha6397|Charlie6397 {id: 'c3'}) RETURN n.id AS k")).containsExactly("c3");
    }

    // Regression: #6397
    @Test
    void aValueNoAlternativeHasReturnsNothing() {
      assertThat(ids("MATCH (n:Alpha6397|Bravo6397 {id: 'nope'}) RETURN n.id AS k")).isEmpty();
    }

    // Regression: #6397
    @Test
    void aTypeMultiplyInheritingFromTwoIndexedAlternativesIsReturnedOnceNotTwice() {
      database.command("sql", "CREATE VERTEX TYPE Delta6397 EXTENDS Alpha6397, Bravo6397");
      database.transaction(() -> database.command("sql", "INSERT INTO Delta6397 SET id = 'diamond'"));

      final String query = "MATCH (n:Alpha6397|Bravo6397 {id: 'diamond'}) RETURN n.id AS k";
      assertThat(profilePlan(query)).contains("NodeByLabelDisjunctionIndexSeek");
      assertThat(ids(query)).containsExactly("diamond");
    }

    // Regression: #6397
    /**
     * A disjunction with two equality predicates, only one of which ({@code id}) has an index on every root, must
     * still be seeked: the planner must not give up just because a {@code HashMap} happened to offer the
     * non-indexed predicate ({@code tag}) first.
     */
    @Test
    void aSecondNonIndexedPredicateDoesNotBlockTheSeekOnTheIndexedOne() {
      final String query = "MATCH (n:Alpha6397|Bravo6397 {id: 'a3', tag: 'unindexed'}) RETURN n.id AS k";
      assertThat(profilePlan(query)).as("plan\n%s", profilePlan(query))
          .contains("NodeByLabelDisjunctionIndexSeek")
          .doesNotContain("NodeByLabelDisjunctionScan");
      assertThat(ids(query)).containsExactly("a3");

      // The non-indexed predicate must still be enforced, not silently dropped by the seek.
      assertThat(ids("MATCH (n:Alpha6397|Bravo6397 {id: 'a3', tag: 'nope'}) RETURN n.id AS k")).isEmpty();
    }

    // Regression: #6397
    /**
     * Every root's own composite index (id, tag) must be used with BOTH columns pinned down - a single-column
     * prefix seek would still be correct but strictly weaker, and the plan should show the full key was resolved.
     */
    @Test
    void compositeIndexOnEveryRootResolvesTheFullKeyNotJustAPrefix() {
      final String query = "MATCH (n:Echo6397|Foxtrot6397 {id: 'e5', tag: 't5'}) RETURN n.id AS k";
      final String plan = profilePlan(query);
      assertThat(plan).as("plan\n%s", plan)
          .contains("NodeByLabelDisjunctionIndexSeek")
          .contains("id=e5")
          .contains("tag=t5");

      assertThat(ids(query)).containsExactly("e5");
      // A tag that does not match the id's own row must still be rejected, proving both key columns are live.
      assertThat(ids("MATCH (n:Echo6397|Foxtrot6397 {id: 'e5', tag: 't6'}) RETURN n.id AS k")).isEmpty();
    }

    // Regression: #6397
    /**
     * Regression for the review of this fix: a composite-index seek that only pins the leading column (a prefix
     * range, not a single-entry lookup) must not be costed as if the whole key had been resolved. The row estimate
     * for the prefix-only seek (id alone, the entries an id holds in the index, issue #15776) must be higher than for
     * the same predicate with both columns bound (id + tag).
     * This is a cost-estimate concern only: {@link #compositeIndexOnEveryRootResolvesTheFullKeyNotJustAPrefix}
     * already covers that both shapes still return the right rows.
     */
    @Test
    void aPrefixOnlyCompositeSeekIsCostedLessSelectivelyThanAFullyResolvedOne() {
      database.transaction(() -> {
        for (int i = 0; i < 5; i++) {
          database.newVertex("Echo6397").set("id", "e5").set("tag", "other" + i).save();
          database.newVertex("Foxtrot6397").set("id", "e5").set("tag", "other" + i).save();
        }
      });
      final String fullKeyPlan = profilePlan("MATCH (n:Echo6397|Foxtrot6397 {id: 'e5', tag: 't5'}) RETURN n.id AS k");
      final String prefixOnlyPlan = profilePlan("MATCH (n:Echo6397|Foxtrot6397 {id: 'e5'}) RETURN n.id AS k");

      assertThat(prefixOnlyPlan).as("plan\n%s", prefixOnlyPlan).contains("NodeByLabelDisjunctionIndexSeek");

      assertThat(rowsEstimate(fullKeyPlan)).as("full-key plan\n%s", fullKeyPlan).isEqualTo(2L);
      assertThat(rowsEstimate(prefixOnlyPlan)).as("prefix-only plan\n%s", prefixOnlyPlan).isEqualTo(12L);
    }

    /** Extracts the outermost {@code rows=N} the NodeByLabelDisjunctionIndexSeek line reports. */
    private long rowsEstimate(final String plan) {
      final Matcher matcher = Pattern.compile("NodeByLabelDisjunctionIndexSeek.*?rows=(\\d+)").matcher(plan);
      assertThat(matcher.find()).as("plan contains a NodeByLabelDisjunctionIndexSeek rows= figure\n%s", plan).isTrue();
      return Long.parseLong(matcher.group(1));
    }

    // Regression: #6397
    /**
     * Regression for the review of this fix: {@code AnchorSelection.toString()} (and therefore
     * {@code PhysicalPlan.explain()}/{@code AbstractExecutionStep.prettyPrint()}) must not NPE for a
     * disjunction-index-seek anchor. That combination - {@code useIndex() == true} with no single {@code index} -
     * is only reachable through {@code EXPLAIN} on a UNION branch (each branch is described through
     * {@code appendPlanDescription}'s {@code appendStepChain}, which calls {@code prettyPrint} on every step of the
     * branch's own optimized physical plan, including the wrapper step that prints the anchor) - PROFILE and a
     * plain top-level EXPLAIN both print the anchor through the always-safe
     * {@code PhysicalOperator.explain(0)} tree instead, so neither of those exercises this path.
     */
    @Test
    void explainOnAUnionBranchWithADisjunctionSeekAnchorDoesNotThrow() {
      final String query = """
          MATCH (n:Alpha6397|Bravo6397 {id: 'a1'}) RETURN n.id AS k \
          UNION \
          MATCH (m:Charlie6397) RETURN m.id AS k""";

      final String plan = explain(query);
      assertThat(plan).as("plan\n%s", plan)
          .contains("UNION")
          .contains("Branch 1:")
          .contains("OPTIMIZED MATCH")
          .contains("NodeByLabelDisjunctionIndexSeek");
    }

    private String explain(final String cypher) {
      final StringBuilder plan = new StringBuilder();
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher);
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
        rs.close();
      });
      return plan.toString();
    }

    private List<String> ids(final String cypher) {
      final List<String> result = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", cypher);
        while (rs.hasNext())
          result.add(rs.next().getProperty("k"));
        rs.close();
      });
      return result;
    }

    private String profilePlan(final String cypher) {
      final StringBuilder plan = new StringBuilder();
      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", "PROFILE " + cypher);
        while (rs.hasNext())
          rs.next();
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
        rs.close();
      });
      return plan.toString();
    }
  }

  /**
   * Regression test for the two small items of issue #6363: a label disjunction anchor was costed from its first
   * alternative alone while the operator scanned every type any alternative accepted, and {@link Schema} had no
   * non-throwing type accessor, so every caller that could tolerate an absent type probed the same map twice.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DisjunctionCardinality {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-disjunction-cardinality-6363");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        // 2 :Author, 3 :Topic, and 4 :Reader vertices - three counts no pair of which sums to a third.
        for (int i = 0; i < 2; i++)
          database.command("opencypher", "CREATE (:Author {k:$k})", Map.of("k", "a" + i));
        for (int i = 0; i < 3; i++)
          database.command("opencypher", "CREATE (:Topic {k:$k})", Map.of("k", "t" + i));
        for (int i = 0; i < 4; i++)
          database.command("opencypher", "CREATE (:Reader {k:$k})", Map.of("k", "r" + i));
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6363
    @Test
    void aDisjunctionAnchorIsCostedOverEveryTypeItScans() {
      // Was rows=2, the :Author count alone, for a scan that returns 5 rows.
      assertThat(explain("MATCH (n:Author|Topic) RETURN n.k AS k"))
          .contains("NodeByLabelDisjunctionScan(n:Author|Topic)")
          .contains("rows=5");
      // Order of the alternatives cannot change the estimate any more.
      assertThat(explain("MATCH (n:Topic|Author) RETURN n.k AS k")).contains("rows=5");
      assertThat(explain("MATCH (n:Author|Topic|Reader) RETURN n.k AS k")).contains("rows=9");
    }

    // Regression: #6363
    @Test
    void anAlternativeTheSchemaDoesNotHaveContributesNothingToTheEstimate() {
      assertThat(explain("MATCH (n:Author|NoSuchLabel) RETURN n.k AS k")).contains("rows=2");
      assertThat(explain("MATCH (n:NoSuchLabel|NorThisOne) RETURN n.k AS k")).contains("rows=0");
    }

    // Regression: #6363
    @Test
    void aSubtypeIsCountedOnceAndOnlyThroughTheAlternativesThatAcceptIt() {
      database.command("sql", "CREATE VERTEX TYPE Special EXTENDS Author, Topic");
      database.transaction(() -> database.command("sql", "INSERT INTO Special SET k = 'sp1'"));

      // Special answers to both alternatives; it must be added once, not once per ancestor that accepts it.
      assertThat(explain("MATCH (n:Author|Topic) RETURN n.k AS k")).contains("rows=6");
    }

    // Regression: #6363
    @Test
    void theEstimateFollowsTheDataItDoesNotStayAtAPlanningTimeGuess() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Topic {k:'t9'})"));
      assertThat(explain("MATCH (n:Author|Topic) RETURN n.k AS k")).contains("rows=6");
    }

    // Regression: #6363
    @Test
    void schemaAnswersForAnAbsentTypeWithoutThrowing() {
      final Schema schema = database.getSchema();

      final DocumentType author = schema.getTypeOrNull("Author");
      assertThat(author).isNotNull();
      assertThat(author.getName()).isEqualTo("Author");
      assertThat(author).isSameAs(schema.getType("Author"));

      assertThat(schema.getTypeOrNull("NoSuchLabel")).isNull();
      assertThatThrownBy(() -> schema.getType("NoSuchLabel")).hasMessageContaining("NoSuchLabel");
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #13603: a chain of fixed-length hops whose last node an index seek answers, with the value of the seek read from a variable
   * an earlier clause bound ({@code UNWIND}, {@code WITH}, the variable a {@code CALL} subquery imports: LDBC SNB BI 16), was walked
   * in the order written, from a scan of every vertex of its first node, where the same chain with a literal or a parameter is an
   * index seek. The step-based plan now starts from the indexed node. Each test checks the plan's starting node and compares the
   * rows with the same pattern written from the indexed end.
   */
  // Regression: #13603
  @Nested
  class IndexedLastNodeAnchor {
    private static final String PATH     = "./target/databases/cypher-indexed-last-node-anchor";
    private static final int    PERSONS  = 40;
    private static final int    TAGS     = 20;
    private static final int    MESSAGES = 400;

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE VERTEX TYPE Message");
      database.command("sql", "CREATE VERTEX TYPE Tag");
      database.command("sql", "CREATE VERTEX TYPE Country");
      database.command("sql", "CREATE EDGE TYPE HAS_CREATOR");
      database.command("sql", "CREATE EDGE TYPE HAS_TAG");
      database.command("sql", "CREATE EDGE TYPE IS_LOCATED_IN");
      database.command("opencypher", "CREATE INDEX FOR (n:Tag) ON (n.name)");
      database.command("opencypher", "CREATE INDEX FOR (n:Message) ON (n.id)");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, $t - 1) AS i CREATE (:Tag {id: i, name: 'tag' + toString(i)})", Map.of("t", TAGS));
        database.command("opencypher", "UNWIND range(0, $p - 1) AS i CREATE (:Person {id: i})", Map.of("p", PERSONS));
        database.command("opencypher", "UNWIND range(0, $m - 1) AS i MATCH (p:Person {id: i % $p}), (t:Tag {id: (i * 7) % $t}) "
            + "CREATE (p)<-[:HAS_CREATOR]-(:Message {id: i})-[:HAS_TAG]->(t)", Map.of("m", MESSAGES, "p", PERSONS, "t", TAGS));
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private static final String WRITTEN_FROM_PERSON =
        "MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN p.id AS p, m.id AS m ORDER BY m";
    private static final String WRITTEN_FROM_TAG =
        "MATCH (t:Tag {name: v})<-[:HAS_TAG]-(m:Message)-[:HAS_CREATOR]->(p:Person) RETURN p.id AS p, m.id AS m ORDER BY m";

    @Test
    void anUnwindValueSeeksTheIndexedLastNodeFirst() {
      final String query = "UNWIND ['tag5', 'tag6'] AS v " + WRITTEN_FROM_PERSON;
      final String plan = profile(query);
      // the optimizer looks the Tag up by the value of the row, then expands from it (#15778)
      assertThat(plan).as(plan).doesNotContain("MATCH NODE (p:Person").contains("IndexNestedLoopJoin(t:Tag)");

      final List<String> rows = rows(query);
      assertThat(rows).hasSize(2 * MESSAGES / TAGS);
      assertThat(rows).isEqualTo(rows("UNWIND ['tag5', 'tag6'] AS v " + WRITTEN_FROM_TAG));
    }

    @Test
    void aWithValueAndTheWhereFormSeekTheIndexedLastNodeFirst() {
      final String with = "WITH 'tag5' AS v " + WRITTEN_FROM_PERSON;
      assertThat(profile(with)).doesNotContain("MATCH NODE (p:Person");
      assertThat(rows(with)).hasSize(MESSAGES / TAGS).isEqualTo(rows("WITH 'tag5' AS v " + WRITTEN_FROM_TAG));

      final String where = "UNWIND ['tag5'] AS v MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag) WHERE t.name = v "
          + "RETURN p.id AS p, m.id AS m ORDER BY m";
      assertThat(profile(where)).doesNotContain("MATCH NODE (p:Person");
      assertThat(rows(where)).isEqualTo(rows(with));
    }

    /** An IN-list the row gives on the last node: the optimizer seeks its keys in the index of the Tag, then expands from it (#15778). */
    @Test
    void anInListOnTheLastNodeIsSoughtFirstAndAnswersTheSameRows() {
      final String in = "UNWIND ['tag5'] AS v MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag) WHERE t.name IN [v, 'tag6'] "
          + "RETURN p.id AS p, m.id AS m ORDER BY m";
      assertThat(profile(in)).contains("MultiTypeIndexNestedLoopJoin(t:Tag) [index: Tag[name]").doesNotContain("NodeByLabelScan(p:Person");
      assertThat(rows(in)).isEqualTo(rows("UNWIND ['tag5', 'tag6'] AS v " + WRITTEN_FROM_TAG));
    }

    @Test
    void aSingleHopAndAnAnonymousLastNode() {
      final String single = "UNWIND ['tag5'] AS v MATCH (m:Message)-[:HAS_TAG]->(:Tag {name: v}) RETURN m.id AS m ORDER BY m";
      assertThat(profile(single)).doesNotContain("MATCH NODE (m:Message");
      assertThat(rows(single)).hasSize(MESSAGES / TAGS);
    }

    /**
     * The same statement in a CALL subquery (LDBC SNB BI 16) reads the same rows, and its body starts from the Tag seek: the plan
     * of the body is not printed by the outer statement's profile, so the records it reads say which end it started from. The
     * body written from the Tag end is the reference; the written order would read every Person of the label for each outer row.
     */
    @Test
    void aCallSubqueryStartsItsBodyFromTheIndexedLastNode() {
      final List<String> expected = rows("UNWIND ['tag5', 'tag6'] AS v " + WRITTEN_FROM_TAG);
      final String importing = "UNWIND ['tag5', 'tag6'] AS v CALL (v) { MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) "
          + "RETURN p.id AS p, m.id AS m } RETURN p, m ORDER BY m";
      final String withImport = "UNWIND ['tag5', 'tag6'] AS v CALL { WITH v MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) "
          + "RETURN p.id AS p, m.id AS m } RETURN p, m ORDER BY m";
      final String fromTag = "UNWIND ['tag5', 'tag6'] AS v CALL (v) { MATCH (t:Tag {name: v})<-[:HAS_TAG]-(m:Message)-[:HAS_CREATOR]->(p:Person) "
          + "RETURN p.id AS p, m.id AS m } RETURN p, m ORDER BY m";
      assertThat(rows(importing)).isEqualTo(expected);
      assertThat(rows(withImport)).isEqualTo(expected);

      // the written order reads every Person and every Message it reaches from them, once per outer row, before it meets a Tag
      final long readFromTag = recordsRead(fromTag);
      assertThat(readFromTag).isPositive();
      assertThat(recordsRead(importing)).as("records read by the body importing v").isEqualTo(readFromTag);
      assertThat(recordsRead(withImport)).as("records read by the body importing v through WITH").isEqualTo(readFromTag);
    }

    private long recordsRead(final String query) {
      final long before = ((Number) database.getStats().get("readRecord")).longValue();
      rows(query);
      return ((Number) database.getStats().get("readRecord")).longValue() - before;
    }

    @Test
    void aValueThatMatchesNoTagKeepsNoRow() {
      assertThat(rows("UNWIND ['nope'] AS v " + WRITTEN_FROM_PERSON)).isEmpty();
      assertThat(rows("UNWIND [null] AS v " + WRITTEN_FROM_PERSON)).isEmpty();
    }

    @Test
    void whatTheWrittenOrderDecidesStaysInTheWrittenOrder() {
      // on the steps a path variable binds the pattern as written, optional or not
      assertThat(profile("UNWIND ['tag5'] AS v OPTIONAL MATCH /*steps*/ path = (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN count(*)"))
          .contains("MATCH NODE (p:Person");
      assertThat(profile("UNWIND ['tag5'] AS v OPTIONAL MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN count(*)"))
          .contains("IndexNestedLoopJoin(t:Tag)");
      assertThat(profile("UNWIND ['tag5'] AS v MATCH /*steps*/ path = (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN count(*)"))
          .contains("MATCH NODE (p:Person");
      // the optimizer looks a node up by the value of the row whenever an index takes it, whatever node is written first (#15778): a
      // first node pinned by a constant no index takes, and an unlabelled first node
      assertThat(profile("UNWIND ['tag5'] AS v MATCH (p:Person {id: 3})<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN count(*)"))
          .contains("IndexNestedLoopJoin(t:Tag)");
      // the indexed node is bound already: nothing to seek
      assertThat(profile("UNWIND ['tag5'] AS v MATCH (t:Tag {name: v}) MATCH (p:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t) RETURN count(*)"))
          .doesNotContain("MATCH NODE (p:Person");
      assertThat(profile("UNWIND ['tag5'] AS v MATCH (m)-[:HAS_TAG]->(t:Tag {name: v}) RETURN count(*)")).contains("IndexNestedLoopJoin(t:Tag)");
      // a label of no index is no seek
      assertThat(profile("UNWIND ['tag5'] AS v MATCH (m:Message)-[:HAS_CREATOR]->(p:Person {id: v}) RETURN count(*)"))
          .doesNotContain("IndexNestedLoopJoin");
    }

    @Test
    void theRowsOfEveryDirectionAreThoseOfTheIndexedEnd() {
      assertThat(rows("UNWIND ['tag5'] AS v MATCH (p:Person)-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]-(t:Tag {name: v}) "
          + "RETURN p.id AS p, m.id AS m ORDER BY m")).isEqualTo(rows("WITH 'tag5' AS v " + WRITTEN_FROM_TAG));
      // a direction no edge has still finds nothing
      assertThat(rows("UNWIND ['tag5'] AS v MATCH (p:Person)-[:HAS_CREATOR]->(m:Message)-[:HAS_TAG]->(t:Tag {name: v}) RETURN p")).isEmpty();
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder value = new StringBuilder();
          for (final String column : row.getPropertyNames())
            value.append(value.isEmpty() ? "" : ":").append((Object) row.getProperty(column));
          rows.add(value.toString());
        }
      }
      return rows;
    }

    private String profile(final String query) {
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression test for issue #14775: {@code ORDER BY a, b LIMIT n} answered from a composite index {@code (a, b, c)} under a
   * range on {@code a} put the rows whose {@code b} is null first ascending and last descending, where openCypher sorts null
   * last ascending and first descending.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  // Regression: #14775
  @Nested
  class CompositeIndexOrderNullTrailingKey extends TestHelper {
    @Override
    protected void beginTest() {
      for (final String name : new String[] { "T", "O", "M" }) {
        final VertexType type = database.getSchema().createVertexType(name);
        type.createProperty("a", Type.INTEGER);
        type.createProperty("b", Type.STRING);
        type.createProperty("c", Type.INTEGER);
      }
      database.transaction(() -> {
        for (final String name : new String[] { "T", "O" }) {
          database.command("sql", "INSERT INTO " + name + " SET a = 1, b = 'x', c = 1").close();
          database.command("sql", "INSERT INTO " + name + " SET a = 1, b = null, c = 1").close();
          database.command("sql", "INSERT INTO " + name + " SET a = 1, b = 'x', c = null").close();
          database.command("sql", "INSERT INTO " + name + " SET a = 2, b = 'y', c = 2").close();
        }
        database.command("sql", "INSERT INTO M SET a = 1, b = 'x', c = 2").close();
        database.command("sql", "INSERT INTO M SET a = 1, b = 'w', c = 1").close();
        database.command("sql", "INSERT INTO M SET a = 2, b = 'y', c = 2").close();
      });
      database.command("sql", "CREATE INDEX ON T (a, b, c) NOTUNIQUE").close();
      // every vertex holds every key: the index order is the openCypher order
      database.command("sql", "ALTER PROPERTY M.b MANDATORY true").close();
      database.command("sql", "ALTER PROPERTY M.b NOTNULL true").close();
      database.command("sql", "CREATE INDEX ON M (a, b, c) NOTUNIQUE").close();
    }

    @Test
    void aNullTrailingKeySortsLastAscendingAndFirstDescending() {
      // the rows are compared on the ORDER BY items only (c is not returned, so it reads null): rows that tie on them may come in any order
      assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1");
      assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a DESC, n.b DESC LIMIT 2");
      assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 WITH n ORDER BY n.a, n.b LIMIT 1 RETURN n.a AS a, n.b AS b");
      assertSameAsUnindexed(
          "MATCH (n:%s) WHERE n.a > 0 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b, n.c AS c ORDER BY n.a, n.b, n.c LIMIT 2");

      assertThat(rows("MATCH (n:T) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1")).containsExactly("1|x|null");
    }

    @Test
    void theIndexStillAnswersTheOrderWhenNoTrailingKeyCanBeNull() {
      final String query = "MATCH (n:M) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 2";
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("index order");
      }
      final List<String> found = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          found.add(row.getProperty("a") + "|" + row.getProperty("b"));
        }
      }
      assertThat(found).containsExactly("1|w", "1|x");
    }

    @Test
    void theIndexStillAnswersTheOrderWhenTheWhereExcludesTheNullTrailingKeys() {
      final String query = "MATCH (n:%s) WHERE n.a >= 1 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b, n.c AS c ORDER BY n.a DESC, n.b DESC LIMIT 2";
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query.formatted("T"))) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("index order");
      }
      // the two rows (1, 'x') tie on the ORDER BY: either may come second
      final List<String> found = rows(query.formatted("T"));
      assertThat(found).hasSize(2);
      assertThat(found.getFirst()).isEqualTo("2|y|2");
      assertThat(found.get(1)).startsWith("1|x|");
    }

    private void assertSameAsUnindexed(final String template) {
      assertThat(rows(template.formatted("T"))).as(template).isEqualTo(rows(template.formatted("O")));
    }

    private List<String> rows(final String cypher) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("a") + "|" + row.getProperty("b") + "|" + row.getProperty("c"));
        }
      }
      return rows;
    }
  }
}
