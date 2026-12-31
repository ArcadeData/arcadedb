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
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for openCypher UNWIND: native arrays of every component type, MATCH ... UNWIND ... MATCH ordering
 * and UNWIND + MATCH with a type constraint.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherUnwindRegressionTest {
  /**
   * Regression tests for #11586: in {@code MATCH ... UNWIND ... MATCH} the cost-based optimizer planned both MATCH clauses
   * as one physical plan and ran the UNWIND after it, so the second MATCH read the UNWIND variable before it was bound and
   * returned no rows. Clauses apply in order: the second MATCH runs once per UNWIND row. Each answer is checked against the
   * same statement with {@code WITH r} before the UNWIND, which always kept the clauses in order.
   */
  @Nested
  class MatchUnwindMatch extends TestHelper {

    private static final String[] QUERIES = {
        "MATCH (r:Record {id: 1}) UNWIND r.chunk_ids AS cid MATCH (c:Chunk {id: cid}) RETURN c.id AS v ORDER BY v",
        "MATCH (r:Record {id: 1}) UNWIND r.chunk_ids AS cid MATCH (c:Chunk) WHERE c.id = cid RETURN c.id AS v ORDER BY v",
        "MATCH (r:Record {id: 1}) UNWIND r.chunk_ids AS cid MATCH (c:Chunk) WHERE c.id > cid RETURN count(*) AS v",
        "MATCH (r:Record) WHERE r.id = 1 UNWIND r.chunk_ids AS cid MATCH (c:Chunk) WHERE c.id = cid RETURN c.id AS v ORDER BY v",
        "MATCH (r:Record {id: 1}) UNWIND r.chunk_ids AS cid MATCH (r)-[:HAS]->(c:Chunk) WHERE c.k = cid RETURN c.id AS v" };

    private static final List<List<Long>> EXPECTED = List.of(List.of(10L, 11L), List.of(10L, 11L), List.of(5L),
        List.of(10L, 11L), List.of(13L));

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (r:Record {id: 1, chunk_ids: [10, 11]}), (:Chunk {id: 10}), (:Chunk {id: 11}), (:Chunk {id: 12}), "
              + "(r)-[:HAS]->(:Chunk {id: 13, k: 10})"));
    }

    // Regression: #11586
    @Test
    void theSecondMatchRunsOncePerUnwindRow() {
      for (int i = 0; i < QUERIES.length; i++)
        assertThat(values(QUERIES[i])).as(QUERIES[i]).isEqualTo(EXPECTED.get(i));
    }

    // Regression: #11586
    @Test
    void sameAnswersWithWithBeforeTheUnwind() {
      for (int i = 0; i < QUERIES.length; i++) {
        final String withFirst = QUERIES[i].replace(" UNWIND ", " WITH r UNWIND ");
        assertThat(values(withFirst)).as(withFirst).isEqualTo(EXPECTED.get(i));
      }
    }

    private List<Long> values(final String query) {
      final List<Long> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().<Number>getProperty("v").longValue());
      }
      return out;
    }
  }

  /**
   * Regression tests for issue #8036: openCypher {@code UNWIND} over a native-array property returned zero
   * rows - silently dropping the whole input row - whenever the array's component type was not one of the six
   * spelled out in {@code UnwindStep}'s {@code instanceof} ladder ({@code Object[]}, {@code int[]},
   * {@code long[]}, {@code double[]}, {@code float[]}, {@code boolean[]}). {@code short[]} (an
   * {@code ARRAY_OF_SHORTS} property), {@code byte[]} (a {@code BINARY} property) and {@code char[]} matched
   * no arm, left the accumulator list empty, and produced no output row and no error.
   * <p>
   * The step now shares the decision SQL {@code UNWIND} and SQL {@code expand()} already share -
   * {@code MultiValue.isSequenceArray()} (issue #7923) - so a {@code BINARY} blob stays one opaque value and
   * every other component type is boxed reflectively. The cross-language assertions below are what pins the
   * three clauses to that one rule.
   */
  @Nested
  class UnwindArrayComponentType {
    private static final String DB_PATH = "./target/testunwindarraycomponenttypes8036";
    private Database database;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
      database = new DatabaseFactory(DB_PATH).create();

      final VertexType type = database.getSchema().createVertexType("V1");
      type.createProperty("arrs", Type.ARRAY_OF_SHORTS);
      type.createProperty("arri", Type.ARRAY_OF_INTEGERS);
      type.createProperty("arrl", Type.ARRAY_OF_LONGS);
      type.createProperty("arrf", Type.ARRAY_OF_FLOATS);
      type.createProperty("arrd", Type.ARRAY_OF_DOUBLES);
      type.createProperty("blob", Type.BINARY);

      database.transaction(() -> {
        final MutableVertex v = database.newVertex("V1");
        v.set("arrs", new short[] { 7, 8 });
        v.set("arri", new int[] { 4, 5 });
        v.set("arrl", new long[] { 100L, 200L });
        v.set("arrf", new float[] { 1, 2, 3 });
        v.set("arrd", new double[] { 1.5, 2.5 });
        v.set("blob", new byte[] { 10, 11, 12, 13 });
        v.set("list", List.of(10, 20));
        v.save();
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    // Regression: #8036
    /**
     * The headline repro: an {@code ARRAY_OF_SHORTS} property produced zero rows because {@code short[]} had
     * no arm in the ladder.
     */
    @Test
    void unwindArrayOfShortsPropertyYieldsOneRowPerElement() {
      final List<Object> values = unwindProperty("arrs");

      assertThat(values).hasSize(2);
      assertThat(values).extracting(v -> ((Number) v).intValue()).containsExactly(7, 8);
    }

    // Regression: #8036
    /**
     * A {@code BINARY} property is an opaque blob, not a sequence of bytes: SQL {@code UNWIND} forwards it as
     * one row and openCypher must agree. Before the fix openCypher answered zero rows.
     */
    @Test
    void unwindBinaryPropertyYieldsOneOpaqueRow() {
      final List<Object> values = unwindProperty("blob");

      assertThat(values).hasSize(1);
      assertThat(values.getFirst()).isInstanceOf(byte[].class);
      assertThat((byte[]) values.getFirst()).containsExactly((byte) 10, (byte) 11, (byte) 12, (byte) 13);
    }

    // Regression: #8036
    /**
     * The parity assertion the issue asked for: for every declared array property type on one record, the
     * openCypher {@code UNWIND} row count equals the SQL {@code UNWIND} row count.
     */
    @Test
    void unwindRowCountMatchesSqlForEveryDeclaredArrayType() {
      for (final String property : List.of("arrs", "arri", "arrl", "arrf", "arrd", "blob", "list")) {
        final int cypherRows = unwindProperty(property).size();

        int sqlRows = 0;
        try (final ResultSet rs = database.query("sql", "SELECT " + property + " FROM V1 UNWIND " + property)) {
          while (rs.hasNext()) {
            rs.next();
            sqlRows++;
          }
        }

        assertThat(cypherRows).as("row count for property '%s'", property).isEqualTo(sqlRows);
      }
    }

    // Regression: #8036
    /**
     * {@code FOR x IN ...} is the ISO/IEC 39075 synonym of {@code UNWIND} and builds the very same
     * {@code UnwindStep}, so it carried the same defect.
     */
    @Test
    void forInOverArrayOfShortsPropertyYieldsOneRowPerElement() {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:V1) FOR x IN t.arrs RETURN x")) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("x"));
      }

      assertThat(values).hasSize(2);
      assertThat(values).extracting(v -> ((Number) v).intValue()).containsExactly(7, 8);
    }

    // Regression: #8036
    /**
     * A standalone {@code UNWIND $param} has no previous step and takes the array straight from the parameter
     * map, so it exercises the same ladder on component types no declared property type can produce.
     */
    @Test
    void unwindPrimitiveArrayParametersYieldOneRowPerElement() {
      assertThat(unwindParameter(new short[] { 7, 8, 9 })).hasSize(3);
      assertThat(unwindParameter(new char[] { 'a', 'b' })).hasSize(2);
      assertThat(unwindParameter(new boolean[] { true, false })).hasSize(2);
      assertThat(unwindParameter(new int[] { 1, 2, 3, 4 })).hasSize(4);

      // A byte[] parameter is a BINARY blob, so it stays a single opaque value, exactly as in SQL.
      final List<Object> blob = unwindParameter(new byte[] { 1, 2, 3 });
      assertThat(blob).hasSize(1);
      assertThat(blob.getFirst()).isInstanceOf(byte[].class);
    }

    // Regression: #8036
    /**
     * {@code ListPredicateExpression} carries the same shape of defect through its own ladder, which covered
     * only {@code Object[]}, {@code int[]}, {@code long[]} and {@code double[]}. An {@code ARRAY_OF_FLOATS} or
     * {@code ARRAY_OF_SHORTS} property produced an empty element list, which silently turns {@code all()} into
     * vacuous truth and {@code any()} into false rather than raising anything.
     */
    @Test
    void listPredicatesSeeEveryElementOfAFloatOrShortArrayProperty() {
      assertThat(predicate("all(x IN t.arrf WHERE x > 0)")).isEqualTo(Boolean.TRUE);
      assertThat(predicate("all(x IN t.arrf WHERE x > 2)")).isEqualTo(Boolean.FALSE);
      assertThat(predicate("any(x IN t.arrf WHERE x = 3.0)")).isEqualTo(Boolean.TRUE);
      assertThat(predicate("any(x IN t.arrf WHERE x = 99.0)")).isEqualTo(Boolean.FALSE);

      assertThat(predicate("all(x IN t.arrs WHERE x > 0)")).isEqualTo(Boolean.TRUE);
      assertThat(predicate("any(x IN t.arrs WHERE x = 8)")).isEqualTo(Boolean.TRUE);
      assertThat(predicate("none(x IN t.arrs WHERE x = 99)")).isEqualTo(Boolean.TRUE);
      assertThat(predicate("single(x IN t.arrs WHERE x = 7)")).isEqualTo(Boolean.TRUE);
    }

    // Regression: #8036
    /**
     * #8098 settled the question this test used to pin as a deliberate, temporary asymmetry: a {@code BINARY}
     * property is one opaque value to every openCypher clause, {@code UNWIND} included, not a sequence to explode
     * one byte at a time. The list predicates now apply the same {@code MultiValue.isSequenceArray()} guard
     * {@code UNWIND} always has, so treating {@code t.blob} as iterable raises the same "not iterable" error any
     * other non-list scalar already gets, instead of silently evaluating once per byte.
     */
    @Test
    void listPredicatesOverABinaryPropertyAreOpaqueLikeUnwind() {
      assertThatThrownBy(() -> predicate("all(x IN t.blob WHERE x > 100)"))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> predicate("any(x IN t.blob WHERE x = 11)"))
          .isInstanceOf(IllegalArgumentException.class);

      // UNWIND, on the same property, still answers one opaque row - both clauses now agree.
      assertThat(unwindProperty("blob")).hasSize(1);
    }

    private List<Object> unwindProperty(final String property) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:V1) UNWIND t." + property + " AS x RETURN x")) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("x"));
      }
      return values;
    }

    private List<Object> unwindParameter(final Object array) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "UNWIND $arr AS x RETURN x", Map.of("arr", array))) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("x"));
      }
      return values;
    }

    private Object predicate(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:V1) RETURN " + expression + " AS p")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        return row.getProperty("p");
      }
    }
  }

  /**
   * Test for GitHub Issue #1948: UNWIND + MATCH with type check returns incomplete results.
   * <p>
   * When executing a Cypher query that combines UNWIND, a type constraint on a node match,
   * and batch processing where multiple batch entries share the same source_id,
   * ArcadeDB should return results for all batch entries, not just the first one.
   * <p>
   * Bug: With type constraint (a:CHUNK), only 1 result returned instead of expected 2.
   * Workaround: Removing type constraint makes the query work correctly.
   * <p>
   * Each statement runs as it is, planned by the optimizer, and behind {@link LegacySteps#FIRST_CLAUSE}, which keeps it on the steps the issue is about.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/1948">Issue #1948</a>
   */
  @Nested
  class UnwindMatchType {
    private static Database database;
    private static final String DB_PATH = "./target/test-databases/issue-1948-test";

    @BeforeAll
    static void setup() {
      FileUtils.deleteRecursively(new File(DB_PATH));
      database = new DatabaseFactory(DB_PATH).create();
    }

    @AfterAll
    static void teardown() {
      if (database != null) {
        database.drop();
        database = null;
      }
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @BeforeEach
    void setupTypes() {
      database.transaction(() -> {
        // Create types if they don't exist
        if (!database.getSchema().existsType("CHUNK")) {
          database.getSchema().createVertexType("CHUNK");
        }
        if (!database.getSchema().existsType("TARGET")) {
          database.getSchema().createVertexType("TARGET");
        }
        if (!database.getSchema().existsType("TEST_EDGE")) {
          database.getSchema().createEdgeType("TEST_EDGE");
        }
      });
    }

    @AfterEach
    void cleanupData() {
      // Clean up any edges and vertices created during tests
      database.transaction(() -> {
        try {
          database.command("sql", "DELETE FROM TEST_EDGE");
        } catch (Exception e) {
          // Ignore if type doesn't exist
        }
      });
    }

    // Regression: #1948
    /**
     * This test reproduces the exact bug from Issue #1948.
     *
     * The problematic query:
     * UNWIND $batch as row
     * MATCH (a:CHUNK) WHERE ID(a) = row.source_id
     * MATCH (b) WHERE ID(b) = row.target_id
     * MERGE (a)-[r:TEST_EDGE]->(b)
     * RETURN a, b, r
     *
     * With batch containing 2 entries with the same source_id but different target_ids,
     * only 1 result is returned instead of 2.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void unwindMatchWithTypeConstraintSameSource(final String clauseBefore) {
      // Create test vertices
      RID chunkRid = null;
      RID target1Rid = null;
      RID target2Rid = null;

      database.transaction(() -> {
        database.command("opencypher", "CREATE (c:CHUNK {name: 'chunk1'})");
        database.command("opencypher", "CREATE (t1:TARGET {name: 'target1'})");
        database.command("opencypher", "CREATE (t2:TARGET {name: 'target2'})");
      });

      // Get the RIDs
      try (ResultSet rs = database.query("opencypher", "MATCH (c:CHUNK {name: 'chunk1'}) RETURN c")) {
        assertThat(rs.hasNext()).as("CHUNK vertex should exist").isTrue();
        Vertex chunk = (Vertex) rs.next().toElement();
        chunkRid = chunk.getIdentity();
      }

      try (ResultSet rs = database.query("opencypher", "MATCH (t:TARGET {name: 'target1'}) RETURN t")) {
        assertThat(rs.hasNext()).as("TARGET1 vertex should exist").isTrue();
        Vertex target1 = (Vertex) rs.next().toElement();
        target1Rid = target1.getIdentity();
      }

      try (ResultSet rs = database.query("opencypher", "MATCH (t:TARGET {name: 'target2'}) RETURN t")) {
        assertThat(rs.hasNext()).as("TARGET2 vertex should exist").isTrue();
        Vertex target2 = (Vertex) rs.next().toElement();
        target2Rid = target2.getIdentity();
      }

      // Create batch with 2 entries having the same source_id but different target_ids
      final List<Map<String, Object>> batch = new ArrayList<>();
      final RID finalChunkRid = chunkRid;
      final RID finalTarget1Rid = target1Rid;
      final RID finalTarget2Rid = target2Rid;
      batch.add(Map.of("source_id", finalChunkRid.toString(), "target_id", finalTarget1Rid.toString()));
      batch.add(Map.of("source_id", finalChunkRid.toString(), "target_id", finalTarget2Rid.toString()));

      // Execute the query with type constraint - THIS IS THE BUG
      final List<Map<String, Object>> resultsWithType = new ArrayList<>();
      database.transaction(() -> {
        final String queryWithType =
            """
            UNWIND $batch as row \
            MATCH (a:CHUNK) WHERE ID(a) = row.source_id \
            MATCH (b) WHERE ID(b) = row.target_id \
            MERGE (a)-[r:TEST_EDGE]->(b) \
            RETURN a, b, r""";

        try (ResultSet rs = database.command("opencypher", clauseBefore + queryWithType, Map.of("batch", batch))) {
          while (rs.hasNext()) {
            var row = rs.next();
            resultsWithType.add(Map.of(
                "a", row.getProperty("a"),
                "b", row.getProperty("b"),
                "r", row.getProperty("r")));
          }
        }
      });

      // Bug: With type constraint, only 1 result is returned
      // Expected: 2 results (one for each batch entry)
      assertThat(resultsWithType.size()).as("With type constraint (a:CHUNK), should return 2 results for 2 batch entries with same source_id").isEqualTo(2);
    }

    // Regression: #1948
    /**
     * This test verifies that removing the type constraint works correctly (workaround).
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void unwindMatchWithoutTypeConstraintSameSource(final String clauseBefore) {
      // Create test vertices
      RID chunkRid = null;
      RID target1Rid = null;
      RID target2Rid = null;

      database.transaction(() -> {
        database.command("opencypher", "CREATE (c:CHUNK {name: 'chunk2'})");
        database.command("opencypher", "CREATE (t1:TARGET {name: 'target3'})");
        database.command("opencypher", "CREATE (t2:TARGET {name: 'target4'})");
      });

      // Get the RIDs
      try (ResultSet rs = database.query("opencypher", "MATCH (c:CHUNK {name: 'chunk2'}) RETURN c")) {
        assertThat(rs.hasNext()).as("CHUNK vertex should exist").isTrue();
        Vertex chunk = (Vertex) rs.next().toElement();
        chunkRid = chunk.getIdentity();
      }

      try (ResultSet rs = database.query("opencypher", "MATCH (t:TARGET {name: 'target3'}) RETURN t")) {
        assertThat(rs.hasNext()).as("TARGET vertex should exist").isTrue();
        Vertex target1 = (Vertex) rs.next().toElement();
        target1Rid = target1.getIdentity();
      }

      try (ResultSet rs = database.query("opencypher", "MATCH (t:TARGET {name: 'target4'}) RETURN t")) {
        assertThat(rs.hasNext()).as("TARGET vertex should exist").isTrue();
        Vertex target2 = (Vertex) rs.next().toElement();
        target2Rid = target2.getIdentity();
      }

      // Create batch with 2 entries having the same source_id but different target_ids
      final List<Map<String, Object>> batch = new ArrayList<>();
      final RID finalChunkRid = chunkRid;
      final RID finalTarget1Rid = target1Rid;
      final RID finalTarget2Rid = target2Rid;
      batch.add(Map.of("source_id", finalChunkRid.toString(), "target_id", finalTarget1Rid.toString()));
      batch.add(Map.of("source_id", finalChunkRid.toString(), "target_id", finalTarget2Rid.toString()));

      // Execute the query WITHOUT type constraint - THIS WORKS
      final List<Map<String, Object>> resultsWithoutType = new ArrayList<>();
      database.transaction(() -> {
        final String queryWithoutType =
            """
            UNWIND $batch as row \
            MATCH (a) WHERE ID(a) = row.source_id \
            MATCH (b) WHERE ID(b) = row.target_id \
            MERGE (a)-[r:TEST_EDGE]->(b) \
            RETURN a, b, r""";

        try (ResultSet rs = database.command("opencypher", clauseBefore + queryWithoutType, Map.of("batch", batch))) {
          while (rs.hasNext()) {
            var row = rs.next();
            resultsWithoutType.add(Map.of(
                "a", row.getProperty("a"),
                "b", row.getProperty("b"),
                "r", row.getProperty("r")));
          }
        }
      });

      // Without type constraint, correctly returns 2 results
      assertThat(resultsWithoutType.size()).as("Without type constraint, should return 2 results for 2 batch entries with same source_id").isEqualTo(2);
    }

    // Regression: #1948
    /**
     * Simpler test: UNWIND + MATCH with type constraint, verifying the step chain works correctly.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void unwindMatchWithTypeConstraintSimple(final String clauseBefore) {
      // Create test vertices
      database.transaction(() ->
        database.command("opencypher", "CREATE (c:CHUNK {name: 'simple_chunk'})"));

      final RID chunkRid;
      try (ResultSet rs = database.query("opencypher", "MATCH (c:CHUNK {name: 'simple_chunk'}) RETURN c")) {
        assertThat(rs.hasNext()).isTrue();
        chunkRid = ((Vertex) rs.next().toElement()).getIdentity();
      }

      // Create batch with 3 entries all referencing the same CHUNK
      final List<Map<String, Object>> batch = new ArrayList<>();
      batch.add(Map.of("id", chunkRid.toString()));
      batch.add(Map.of("id", chunkRid.toString()));
      batch.add(Map.of("id", chunkRid.toString()));

      // Simple query: UNWIND + MATCH with type constraint + RETURN
      final String query =
          """
          UNWIND $batch as row \
          MATCH (a:CHUNK) WHERE ID(a) = row.id \
          RETURN a, row""";

      final List<Object> results = new ArrayList<>();
      try (ResultSet rs = database.query("opencypher", clauseBefore + query, Map.of("batch", batch))) {
        while (rs.hasNext()) {
          var row = rs.next();
          results.add(row.getProperty("a"));
        }
      }

      // Should return 3 results (one for each batch entry)
      assertThat(results.size()).as("UNWIND + MATCH with type constraint should return one result per batch entry").isEqualTo(3);
    }

    // Regression: #1948
    /**
     * Test with different source IDs to verify basic UNWIND + MATCH + type constraint works.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void unwindMatchWithTypeConstraintDifferentSources(final String clauseBefore) {
      // Create multiple CHUNK vertices
      database.transaction(() -> {
        database.command("opencypher", "CREATE (c1:CHUNK {name: 'diff_chunk1'})");
        database.command("opencypher", "CREATE (c2:CHUNK {name: 'diff_chunk2'})");
      });

      final RID chunk1Rid;
      final RID chunk2Rid;

      try (ResultSet rs = database.query("opencypher", "MATCH (c:CHUNK {name: 'diff_chunk1'}) RETURN c")) {
        assertThat(rs.hasNext()).isTrue();
        chunk1Rid = ((Vertex) rs.next().toElement()).getIdentity();
      }

      try (ResultSet rs = database.query("opencypher", "MATCH (c:CHUNK {name: 'diff_chunk2'}) RETURN c")) {
        assertThat(rs.hasNext()).isTrue();
        chunk2Rid = ((Vertex) rs.next().toElement()).getIdentity();
      }

      // Create batch with 2 entries with DIFFERENT source_ids
      final List<Map<String, Object>> batch = new ArrayList<>();
      batch.add(Map.of("id", chunk1Rid.toString()));
      batch.add(Map.of("id", chunk2Rid.toString()));

      final String query =
          """
          UNWIND $batch as row \
          MATCH (a:CHUNK) WHERE ID(a) = row.id \
          RETURN a""";

      final List<Object> results = new ArrayList<>();
      try (ResultSet rs = database.query("opencypher", clauseBefore + query, Map.of("batch", batch))) {
        while (rs.hasNext()) {
          var row = rs.next();
          results.add(row.getProperty("a"));
        }
      }

      // Should return 2 results (one for each batch entry)
      assertThat(results.size()).as("UNWIND + MATCH with type constraint should work with different source IDs").isEqualTo(2);
    }
  }
}
