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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import static com.arcadedb.query.opencypher.paths.LegacySteps.MARK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DISTINCT and grouping-key equality: numeric equality, lists, hidden path variables, key delimiters, single-entry maps holding
 * a null and temporal keys.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or its Javadoc carries.
 */
class CypherDistinctAndGroupingTest {
  /**
   * Issue #4141 (ISO GQL / Cypher 25 cleanup): grouping keys in aggregating RETURN must be explicit.
   * <p>
   * GQL forbids ambiguous (implicit) grouping: an aggregating projection that also references a
   * non-grouping-key variable/property is an error. This verifies that explicit grouping works as
   * expected and that ambiguous grouping is rejected with {@code AmbiguousAggregationExpression}.
   */
  @Nested
  class Issue4141GroupingKeys {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/testIssue4141GroupingKeys");
      if (factory.exists())
        factory.open().drop(); // defend against a leftover db from a previously interrupted run
      database = factory.create();
      database.getSchema().createVertexType("Person");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (p:Person {name: 'Alice', dept: 'eng', team: 'core', age: 30})");
        database.command("opencypher", "CREATE (p:Person {name: 'Bob',   dept: 'eng', team: 'core', age: 40})");
        database.command("opencypher", "CREATE (p:Person {name: 'Carol', dept: 'sales', team: 'west', age: 50})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---- Explicit grouping keys work ------------------------------------------------------------

    @Test
    void singleGroupingKey() {
      final Map<String, Long> counts = new HashMap<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) RETURN p.dept AS dept, count(*) AS c")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          counts.put(r.getProperty("dept"), ((Number) r.getProperty("c")).longValue());
        }
      }
      assertThat(counts).containsEntry("eng", 2L).containsEntry("sales", 1L);
    }

    @Test
    void multipleGroupingKeys() {
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) RETURN p.dept AS dept, p.team AS team, count(*) AS c")) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      // (eng,core) and (sales,west) -> 2 distinct groups
      assertThat(rows).isEqualTo(2);
    }

    @Test
    void aggregationMixedWithAGroupingKeyIsAllowed() {
      // p.age is a grouping key here (first item), so 'count(*) + p.age' is unambiguous.
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) RETURN p.age AS age, count(*) + p.age AS expr ORDER BY age")) {
        assertThat(rs.hasNext()).isTrue();
        final Result first = rs.next();
        // age 30 appears once -> 1 + 30 = 31
        assertThat(((Number) first.getProperty("age")).longValue()).isEqualTo(30L);
        assertThat(((Number) first.getProperty("expr")).longValue()).isEqualTo(31L);
      }
    }

    // ---- Ambiguous (implicit) grouping is rejected ----------------------------------------------

    @Test
    void aggregationMixedWithNonGroupingKeyIsRejected() {
      // p.age is NOT a grouping key (no non-aggregating item references it), so mixing it into an
      // aggregating projection is an ambiguous implicit grouping.
      assertThatThrownBy(() ->
          database.query("opencypher", "MATCH (p:Person) RETURN count(*) + p.age AS expr").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("AmbiguousAggregationExpression");
    }

    @Test
    void aggregationInWhereIsRejected() {
      assertThatThrownBy(() ->
          database.query("opencypher", "MATCH (p:Person) WHERE count(*) > 1 RETURN p").close())
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation: Aggregation functions are not allowed in WHERE");
    }
  }

  /**
   * Issue #5789: ArcadeDB evaluates {@code 1 = 1.0} as {@code true}, but its duplicate-elimination
   * paths (UNION, RETURN DISTINCT, count(DISTINCT ...), collect(DISTINCT ...)) treated the same
   * finite, non-null numeric values as distinct when they had different boxed numeric types
   * (INTEGER vs FLOAT). This left UNION and DISTINCT out of sync with expression equality.
   */
  @Nested
  class Issue5789NumericDistinctEquality {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue5789-numeric-distinct").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void unionCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "RETURN 1 AS x UNION RETURN 1.0 AS x")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
    }

    @Test
    void unionStillDeduplicatesSameTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "RETURN 1 AS x UNION RETURN 1 AS x")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
    }

    @Test
    void unionAllStillPreservesCrossTypeDuplicates() {
      try (final ResultSet rs = database.query("opencypher", "RETURN 1 AS x UNION ALL RETURN 1.0 AS x")) {
        assertThat(rs.stream().count()).isEqualTo(2);
      }
    }

    @Test
    void returnDistinctCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 1.0] AS x RETURN DISTINCT x")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
    }

    @Test
    void returnDistinctStillKeepsNumericallyDifferentValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 2.0] AS x RETURN DISTINCT x")) {
        assertThat(rs.stream().count()).isEqualTo(2);
      }
    }

    @Test
    void countDistinctCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 1.0] AS x RETURN count(DISTINCT x) AS c")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
      }
    }

    @Test
    void collectDistinctCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 1.0] AS x RETURN collect(DISTINCT x) AS c")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        @SuppressWarnings("unchecked")
        final List<Object> collected = (List<Object>) row.getProperty("c");
        assertThat(collected).hasSize(1);
      }
    }

    @Test
    void minDistinctAndMaxDistinctCollapseNumericallyEqualCrossTypeValues() {
      // A regression guard for the shared DistinctAggregationWrapper used by min/max/avg DISTINCT.
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND [1, 1.0, 2] AS x RETURN min(DISTINCT x) AS mn, max(DISTINCT x) AS mx, avg(DISTINCT x) AS av")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("mn")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) row.getProperty("mx")).doubleValue()).isEqualTo(2.0);
        // Only two distinct values (1 and 2) should be averaged: (1 + 2) / 2 = 1.5
        assertThat(((Number) row.getProperty("av")).doubleValue()).isEqualTo(1.5);
      }
    }

    @Test
    void equalityOperatorAndDistinctPathsAgree() {
      try (final ResultSet rs = database.query("opencypher", "RETURN 1 = 1.0 AS eq")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat((Boolean) row.getProperty("eq")).isTrue();
      }
    }
  }

  /**
   * Regression test for issue #6488: {@code RETURN DISTINCT} (and {@code WITH DISTINCT}) must collapse
   * rows whose projected variables are equal, even when one of the two matching rows binds its variable
   * to a graph-element reference whose property buffer has not yet been deserialized.
   * <p>
   * On a single self-looping node, the quantified relationship {@code [*0..1]} enumerates two paths
   * that both bind {@code n0} and {@code n1} to the same node: the zero-length path (whose {@code n1}
   * reference is the already-loaded start vertex) and the one-edge self-loop path (whose {@code n1}
   * reference is freshly obtained from the edge's endpoint and not yet deserialized). Both references
   * carry the same RID, but {@code Document.toString()} renders a not-yet-loaded reference as a
   * placeholder (e.g. {@code #1:0[?]}) instead of the actual property values - the root cause was
   * DISTINCT building its deduplication key by rendering values with {@code toString()} instead of by
   * their stable identity. {@code RETURN DISTINCT n1, n0} (and {@code WITH DISTINCT n1, n0}) must
   * collapse the two rows to one - matching Neo4j, the openCypher reference implementation.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue6488DistinctHiddenPathVariable {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue6488");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        database.command("cypher", "CREATE (a:A {name: 'a'})");
        database.command("cypher", "MATCH (a:A {name: 'a'}) CREATE (a)-[:R]->(a)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    /**
     * The reported case: an unreturned path variable {@code p} must not defeat {@code DISTINCT}.
     */
    @Test
    void distinctCollapsesSelfLoopZeroAndOneHopPaths() {
      try (ResultSet rs = database.query("cypher", """
          MATCH p = WALK (n0)-[*0..1]->(n1)
          RETURN DISTINCT n1, n0""")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
        assertThat(rs.hasNext()).as("DISTINCT must collapse the zero-length and self-loop paths into a single row").isFalse();
      }
    }

    /**
     * Same query, but with an identity {@code CALL (*)} boundary interposed between the MATCH and the
     * final RETURN. Both forms must agree.
     */
    @Test
    void distinctCollapsesSelfLoopPathsAcrossIdentitySubquery() {
      try (ResultSet rs = database.query("cypher", """
          MATCH p = WALK (n0)-[*0..1]->(n1)
          WITH n0, n1
          CALL (*) {
            RETURN 0 AS marker
          }
          WITH n0, n1
          RETURN DISTINCT n1, n0""")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    /**
     * {@code WITH DISTINCT} hit the same root cause via a different code path: it built its
     * deduplication key from the projected row's {@code toString()} instead of canonicalizing each
     * value, so it was equally susceptible to the {@code Document.toString()} load-state instability.
     */
    @Test
    void withDistinctCollapsesSelfLoopZeroAndOneHopPaths() {
      try (ResultSet rs = database.query("cypher", """
          MATCH p = WALK (n0)-[*0..1]->(n1)
          WITH DISTINCT n1, n0
          RETURN n1, n0""")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
        assertThat(rs.hasNext()).as("WITH DISTINCT must collapse the zero-length and self-loop paths into a single row").isFalse();
      }
    }

    /**
     * {@code UNION} (implicit DISTINCT) deduplicates through the very same
     * {@code DistinctNumericKey.canonicalize()} utility as {@code RETURN DISTINCT}. Union the
     * already-loaded reference from a plain match with the freshly-fetched, not-yet-deserialized
     * reference from the self-loop traversal, and confirm they still collapse to one row.
     */
    @Test
    void unionCollapsesLoadedAndUnloadedReferencesToSameNode() {
      try (ResultSet rs = database.query("cypher", """
          MATCH p = WALK (n0)-[*0..1]->(n1)
          RETURN n1 AS x
          UNION
          MATCH (a:A)
          RETURN a AS x""")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
        assertThat(rs.hasNext()).as("UNION must collapse references to the same node regardless of load state").isFalse();
      }
    }

    /**
     * {@code collect(DISTINCT ...)} and {@code count(DISTINCT ...)} go through
     * {@code DistinctAggregationWrapper}, which also canonicalizes via {@code DistinctNumericKey}.
     */
    @Test
    void collectAndCountDistinctCollapseSelfLoopZeroAndOneHopPaths() {
      try (ResultSet rs = database.query("cypher", """
          MATCH p = WALK (n0)-[*0..1]->(n1)
          RETURN collect(DISTINCT n1) AS xs, count(DISTINCT n1) AS c""")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat((List<?>) row.getProperty("xs")).hasSize(1);
        assertThat(row.<Number>getProperty("c").intValue()).isEqualTo(1);
      }
    }
  }

  /**
   * Issue #6540: {@code ProjectReturnStep}, {@code UnionStep} and {@code WithStep} built their
   * DISTINCT/UNION deduplication key by concatenating {@code name=value|} for every projected property
   * into one string. A projected value whose rendering itself contains {@code =} or {@code |} could make
   * two genuinely different rows concatenate to the same key string and get wrongly collapsed - e.g. a
   * single property {@code a = "1|b=2"} and two properties {@code a=1, b=2} both used to render as
   * {@code "a=1|b=2|"}.
   * <p>
   * {@code UNION} puts the rows of two branches through the same dedup key. The branches must answer the same columns
   * (issue #11775 closed the {@code RETURN *} loophole that let them differ), so the collision is written with the same two
   * columns and the delimiters moved from one value to the other.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue6540DistinctKeyDelimiterCollision {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-6540-distinct-key-collision");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    /**
     * Two rows whose values carry the delimiters of a rendered {@code name=value|name=value|} key must not collide: both
     * of these used to render as {@code "a=1|b=2|b=3|"}.
     */
    @Test
    void unionDoesNotCollapseRowsThatRenderToTheSameDelimitedString() {
      final List<Result> rows = new ArrayList<>();
      try (ResultSet rs = database.query("cypher", """
          RETURN '1|b=2' AS a, '3' AS b
          UNION
          RETURN '1' AS a, '2|b=3' AS b""")) {
        while (rs.hasNext())
          rows.add(rs.next());
      }

      assertThat(rows).hasSize(2);
      assertThat(rows).anySatisfy(row -> {
        assertThat(row.<String>getProperty("a")).isEqualTo("1|b=2");
        assertThat(row.<String>getProperty("b")).isEqualTo("3");
      });
      assertThat(rows).anySatisfy(row -> {
        assertThat(row.<String>getProperty("a")).isEqualTo("1");
        assertThat(row.<String>getProperty("b")).isEqualTo("2|b=3");
      });
    }

    /**
     * Sanity check: two rows that really do carry equal names/values must still collapse under UNION's
     * implicit DISTINCT.
     */
    @Test
    void unionStillCollapsesTrueDuplicates() {
      final List<Result> rows = new ArrayList<>();
      try (ResultSet rs = database.query("cypher", """
          RETURN 1 AS a, 2 AS b
          UNION
          RETURN 1 AS a, 2 AS b""")) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      assertThat(rows).hasSize(1);
    }
  }

  /**
   * Issue #6676: Cypher {@code GROUP BY} (the implicit grouping {@link
   * com.arcadedb.query.opencypher.executor.steps.GroupByAggregationStep} performs when a RETURN/WITH clause mixes
   * aggregations with non-aggregated expressions) keyed its groups on the raw boxed grouping value instead of
   * canonicalizing numeric types the way its sibling DISTINCT paths do (issue #5789, {@link
   * com.arcadedb.function.DistinctNumericKey}). A value present as different numeric runtime types (Integer 1 vs Long 1
   * vs Double 1.0) therefore split into separate groups, even though {@code 1 = 1.0} evaluates to {@code true}.
   */
  @Nested
  class Issue6676NumericGroupByEquality {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue6676-numeric-groupby").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void singleKeyGroupByCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 1.0, 1] AS x RETURN x, count(*) AS c")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("x")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(3L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void singleKeyGroupByStillSeparatesNumericallyDifferentValues() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 1.0, 2] AS x RETURN x, count(*) AS c ORDER BY c DESC")) {
        assertThat(rs.hasNext()).isTrue();
        final Result first = rs.next();
        assertThat(((Number) first.getProperty("c")).longValue()).isEqualTo(2L);
        assertThat(rs.hasNext()).isTrue();
        final Result second = rs.next();
        assertThat(((Number) second.getProperty("c")).longValue()).isEqualTo(1L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void multiKeyGroupByCollapsesNumericallyEqualCrossTypeValues() {
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND [[1, 'a'], [1.0, 'a'], [2, 'b']] AS pair RETURN pair[0] AS n, pair[1] AS label, count(*) AS c")) {
        long total = 0;
        int rows = 0;
        while (rs.hasNext()) {
          final Result row = rs.next();
          total += ((Number) row.getProperty("c")).longValue();
          rows++;
        }
        assertThat(rows).isEqualTo(2); // (1/1.0, 'a') collapses into one group, (2, 'b') is the other
        assertThat(total).isEqualTo(3);
      }
    }
  }

  /**
   * The {@code coll} list functions must compare elements the way Cypher's {@code =} and {@code IN} do, so {@code 1}
   * and {@code 1.0} are the same element (issue #8561).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue8561CollNumericEquality extends TestHelper {

    private Object one(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().getProperty("r");
      }
    }

    @Test
    void indexOfMatchesAcrossNumericTypes() {
      assertThat(((Number) one("RETURN coll.indexOf([1.0, 2], 1) AS r")).longValue()).isEqualTo(0L);
      assertThat(((Number) one("RETURN coll.indexOf([1, 2.0], 2) AS r")).longValue()).isEqualTo(1L);
      assertThat(((Number) one("RETURN coll.indexOf([1, 2], 3) AS r")).longValue()).isEqualTo(-1L);
    }

    @Test
    void distinctCollapsesNumericTwins() {
      assertThat((List<?>) one("RETURN coll.distinct([1, 1.0, 2, 'a', 'a']) AS r")).hasSize(3);
      assertThat(((Number) one("RETURN size(coll.toSet([1, 1.0])) AS r")).longValue()).isEqualTo(1L);
    }

    @Test
    void nestedNumericsAreComparedLikeCypherEquality() {
      assertThat((List<?>) one("RETURN coll.distinct([[1], [1.0], {a: 1}, {a: 1.0}]) AS r")).hasSize(2);
      assertThat(((Number) one("RETURN coll.indexOf([[1.0, 2]], [1, 2]) AS r")).longValue()).isEqualTo(0L);
    }

    @Test
    void rangeIndexOfAcceptsAnIntegralFloat() {
      assertThat(((Number) one("RETURN coll.indexOf(range(1, 5), 2.0) AS r")).longValue()).isEqualTo(1L);
      assertThat(((Number) one("RETURN coll.indexOf(range(1, 5), 2.5) AS r")).longValue()).isEqualTo(-1L);
    }

    @Test
    void distinctAndGroupByFollowNestedCypherEquality() {
      try (final ResultSet rs = database.query("opencypher", "UNWIND [[1], [1.0], [2]] AS x RETURN count(DISTINCT x) AS r")) {
        assertThat(((Number) rs.next().getProperty("r")).longValue()).isEqualTo(2L);
      }
      try (final ResultSet rs = database.query("opencypher", "UNWIND [[1], [1.0], [2]] AS x RETURN x, count(*) AS c ORDER BY c DESC")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(2L);
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    @Test
    void unionCollapsesNumericTwins() {
      assertThat((List<?>) one("RETURN coll.union([1], [1.0, 2]) AS r")).hasSize(2);
    }
  }

  /**
   * Issue #10152: {@code collect(DISTINCT x)} over a variable-length hop answers the same SET of values whether the hop is walked path
   * by path or with a visited set, but its list carries the order the walk met the values in, which is depth first for the first and
   * breadth first for the second. Cypher promises no order for {@code collect} without an {@code ORDER BY} (the reference
   * documentation says so), so the shortcut stays - dropping it would bring back the walk over every path for the most common way to
   * ask "everything this reaches" - and what is pinned is what the shortcut does promise:
   * <ul>
   *   <li>the values, each once, are those of the path enumeration;</li>
   *   <li>a statement that reads the ORDER of the list is not one of the shapes the shortcut takes, so it keeps the enumeration order.</li>
   * </ul>
   * The differential fuzz of issue #10062 compares the lists of a {@code collect} as sets over random multigraphs.
   * <p>
   * The graph has four vertices 0..3 and the edges 0-&gt;1, 0-&gt;2, 2-&gt;0: the list was [2, 1, 0] without a named path and [2, 0, 1] with one.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10152CollectDistinctEndpointsOrder extends TestHelper {
    private static final String ENDPOINTS = "DISTINCT ENDPOINTS";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("V").createProperty("id", Type.INTEGER);
        database.getSchema().createEdgeType("E");
        final List<MutableVertex> vertices = new ArrayList<>();
        for (int i = 0; i < 4; i++)
          vertices.add(database.newVertex("V").set("id", i).save());
        vertices.get(0).newEdge("E", vertices.get(1)).save();
        vertices.get(0).newEdge("E", vertices.get(2)).save();
        vertices.get(2).newEdge("E", vertices.get(0)).save();
      });
    }

    @Test
    void theListHoldsTheValuesOfThePathEnumerationEachOnce() {
      final String walked = "MATCH (a:V {id: 0})-[:E*1..2]->(b:V) RETURN a.id AS s, collect(DISTINCT b.id) AS l";
      final String enumerated = MARK + "MATCH p = (a:V {id: 0})-[:E*1..2]->(b:V) RETURN a.id AS s, collect(DISTINCT b.id) AS l";
      assertThat(planOf(walked)).contains(ENDPOINTS);
      assertThat(planOf(enumerated)).doesNotContain(ENDPOINTS);

      final List<Object> fromWalk = list(walked);
      assertThat(fromWalk).containsExactlyInAnyOrder(0, 1, 2);
      assertThat(fromWalk).containsExactlyInAnyOrderElementsOf(list(enumerated));
    }

    @Test
    void aStatementThatReadsTheOrderOfTheListKeepsTheEnumerationOrder() {
      for (final String projection : new String[] { "head(collect(DISTINCT b.id))", "collect(DISTINCT b.id)[0]",
          "collect(DISTINCT b.id)[0..1]", "last(collect(DISTINCT b.id))" }) {
        final String walked = "MATCH (a:V {id: 0})-[:E*1..2]->(b:V) RETURN a.id AS s, " + projection + " AS x";
        final String enumerated = MARK + "MATCH p = (a:V {id: 0})-[:E*1..2]->(b:V) RETURN a.id AS s, " + projection + " AS x";
        assertThat(planOf(walked)).as(walked).doesNotContain(ENDPOINTS);
        assertThat(rows(walked)).as(walked).isEqualTo(rows(enumerated));
      }
    }

    private String planOf(final String query) {
      try (final ResultSet resultSet = LegacySteps.queryAsMarked(database, "EXPLAIN " + query)) {
        return String.valueOf(resultSet.next().<Object>getProperty("executionPlan"));
      }
    }

    private List<Object> list(final String query) {
      try (final ResultSet resultSet = LegacySteps.queryAsMarked(database, query)) {
        final Result row = resultSet.next();
        final List<Object> values = new ArrayList<>(row.<List<Object>>getProperty("l"));
        assertThat(resultSet.hasNext()).isFalse();
        return values;
      }
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet resultSet = LegacySteps.queryAsMarked(database, query)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          final List<String> cells = new ArrayList<>();
          for (final String name : row.getPropertyNames())
            cells.add(name + "=" + row.<Object>getProperty(name));
          rows.add(String.join(",", cells));
        }
      }
      Collections.sort(rows);
      return rows;
    }
  }

  /**
   * Issue #10254: a list kept next to an aggregate in a WITH ({@code WITH r1, collect(DISTINCT b) AS r2}) is the very same
   * object on every row, and the grouping canonicalized and hashed it again for each of them, so the query was quadratic.
   * The cost is pinned by counting the element reads of a list passed as a parameter, which reaches every row as the same
   * object: a per-row walk reads it once per row, the memory of the row before reads it a bounded number of times.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10254ListGroupingKey extends TestHelper {
    private static final int ROWS   = 1_000;
    private static final int LENGTH = 500;

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.transaction(() -> {
        for (int i = 0; i < ROWS; i++)
          database.newVertex("A").set("i", i).set("g", i % 3).save();
      });
    }

    @Test
    void issueShapesAnswerTheSame() {
      final String list = "MATCH (a:A) WITH collect(a) AS r1 MATCH (b:A) WITH r1, collect(DISTINCT b) AS r2 RETURN size(r1) AS s1, size(r2) AS s2";
      final String scalar = "MATCH (a:A) WITH count(a) AS c1 MATCH (b:A) WITH c1, collect(DISTINCT b) AS r2 RETURN c1 AS s1, size(r2) AS s2";
      for (final String query : new String[] { list, scalar }) {
        final Result row = single(query, Map.of());
        assertThat(row.<Number>getProperty("s1").intValue()).isEqualTo(ROWS);
        assertThat(row.<Number>getProperty("s2").intValue()).isEqualTo(ROWS);
      }

      // the chain of the discussion that found it: each WITH keeps the lists of the WITH before as keys
      final Result chained = single("MATCH (a:A) WITH collect(a) AS r1 MATCH (b:A) WITH r1, collect(DISTINCT b) AS r2 "
          + "MATCH (c:A) WITH r1, r2, collect(DISTINCT c) AS r3 RETURN size(r1) AS s1, size(r2) AS s2, size(r3) AS s3", Map.of());
      assertThat(chained.<Number>getProperty("s3").intValue()).isEqualTo(ROWS);
    }

    @Test
    void singleListKeyIsNotWalkedPerRow() {
      final CountingList key = new CountingList(LENGTH);
      final Result row = single("MATCH (b:A) WITH $l AS r1, b WITH r1, collect(DISTINCT b) AS r2 RETURN size(r1) AS s1, size(r2) AS s2",
          Map.of("l", key));
      assertThat(row.<Number>getProperty("s1").intValue()).isEqualTo(LENGTH);
      assertThat(row.<Number>getProperty("s2").intValue()).isEqualTo(ROWS);
      assertBounded(key);
    }

    @Test
    void listKeyNextToAVaryingKeyIsNotWalkedPerRow() {
      final CountingList key = new CountingList(LENGTH);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (b:A) WITH $l AS r1, b WITH r1, b.g AS g, count(b) AS n RETURN size(r1) AS s, g, n ORDER BY g", Map.of("l", key))) {
        final List<Long> counts = new ArrayList<>();
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("s").intValue()).isEqualTo(LENGTH);
          counts.add(row.<Number>getProperty("n").longValue());
        }
        assertThat(counts).containsExactly(334L, 333L, 333L);
      }
      assertBounded(key);
    }

    @Test
    void listKeyOfAReturnAggregationIsNotWalkedPerRow() {
      // grouped straight off the label scan, which can aggregate in the workers of a parallel scan
      final CountingList key = new CountingList(LENGTH);
      final Result row = single("MATCH (b:A) RETURN $l AS r1, count(b) AS n", Map.of("l", key));
      assertThat(row.<Number>getProperty("n").longValue()).isEqualTo(ROWS);
      assertBounded(key);
    }

    @Test
    void distinctOverAListIsNotWalkedPerRow() {
      final CountingList key = new CountingList(LENGTH);
      final Result with = single("MATCH (b:A) WITH DISTINCT $l AS r1, b.g AS g RETURN count(*) AS n", Map.of("l", key));
      assertThat(with.<Number>getProperty("n").longValue()).isEqualTo(3L);
      assertBounded(key);

      final CountingList returned = new CountingList(LENGTH);
      try (final ResultSet rs = database.query("opencypher", "MATCH (b:A) RETURN DISTINCT $l AS r1, b.g AS g", Map.of("l", returned))) {
        int rows = 0;
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
        assertThat(rows).isEqualTo(3);
      }
      assertBounded(returned);
    }

    @Test
    void equalListsOfDifferentObjectsStillShareTheirGroup() {
      // [1] and [1.0] are equal under Cypher's = (issue #8561), and two literals are two objects
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND [[1], [1.0], [2], [1], [2, 3], [2]] AS l RETURN l, count(*) AS n ORDER BY n DESC, size(l)")) {
        final List<Long> counts = new ArrayList<>();
        while (rs.hasNext())
          counts.add(rs.next().<Number>getProperty("n").longValue());
        assertThat(counts).containsExactly(3L, 2L, 1L);
      }
      try (final ResultSet rs = database.query("opencypher",
          "UNWIND [null, 1, null, 1.0, null] AS x WITH x, 'k' AS k RETURN x, k, count(*) AS n ORDER BY n DESC")) {
        final List<Long> counts = new ArrayList<>();
        while (rs.hasNext())
          counts.add(rs.next().<Number>getProperty("n").longValue());
        assertThat(counts).containsExactly(3L, 2L);
      }
      try (final ResultSet rs = database.query("opencypher", "UNWIND [[1], [1.0], [1], [2]] AS l RETURN DISTINCT l")) {
        int rows = 0;
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
        assertThat(rows).isEqualTo(2);
      }
    }

    /** A per-row walk reads the list ROWS times over; a bounded number of walks is what the memory of the row before costs. */
    private static void assertBounded(final CountingList key) {
      assertThat(key.reads).as("element reads of a %d-long list over %d rows", LENGTH, ROWS).isLessThan(20L * LENGTH);
    }

    private Result single(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        return rs.next();
      }
    }

    /** A list of distinct longs that counts how many times its elements are read. */
    private static final class CountingList extends AbstractList<Object> {
      private final int  size;
      private       long reads;

      CountingList(final int size) {
        this.size = size;
      }

      @Override
      public Object get(final int index) {
        if (index < 0 || index >= size)
          throw new IndexOutOfBoundsException(index);
        reads++;
        return (long) index;
      }

      @Override
      public int size() {
        return size;
      }
    }
  }

  /**
   * Regression for issue #7907, end to end. The openCypher map-literal evaluator takes a single-entry fast path into
   * {@code com.arcadedb.utility.SingletonMap}, whose {@code hashCode()} dereferenced the value without a null guard,
   * so any hashing operator over a one-entry map literal with a null value - {@code DISTINCT},
   * {@code collect(DISTINCT ...)}, {@code count(DISTINCT ...)} - died with a raw NullPointerException reaching the
   * client. The identical query with a second map entry succeeded, because arity 2+ builds a {@code LinkedHashMap}.
   * <p>
   * Neo4j, the openCypher reference implementation, answers all of these: a map is an ordinary value, a null entry in
   * one is ordinary, and two maps that are equal collapse under DISTINCT. So the arity-1 behaviour was ours alone.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DistinctOverSingleEntryMap {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-7907-distinct-singleton-map");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.getSchema().createVertexType("Person");

      database.transaction(() -> {
        final MutableDocument alice = database.newVertex("Person");
        alice.set("name", "Alice");
        alice.set("city", "Rome");
        alice.save();

        // No 'city' at all: n.city evaluates to null, which is the common way to reach a null-valued map entry.
        final MutableDocument bob = database.newVertex("Person");
        bob.set("name", "Bob");
        bob.save();
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #7907
    @Test
    void distinctOverASingleEntryMapLiteralWithANullValue() {
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Person) RETURN DISTINCT {city: n.city} AS m")) {
        final List<Object> maps = rs.stream().map(r -> r.getProperty("m")).map(Object.class::cast).toList();
        assertThat(maps).hasSize(2);
      }
    }

    // Regression: #7907
    @Test
    void collectDistinctOverASingleEntryMapLiteralWithANullValue() {
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Person) RETURN collect(DISTINCT {city: n.city}) AS m")) {
        assertThat(rs.hasNext()).isTrue();
        final List<?> collected = rs.next().getProperty("m");
        assertThat(collected).hasSize(2);
      }
    }

    // Regression: #7907
    @Test
    void countDistinctOverRepeatedNullValuedMaps() {
      try (final ResultSet rs = database.query("cypher", "UNWIND [{a: null}, {a: null}] AS m RETURN count(DISTINCT m) AS c")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
      }
    }

    // Regression: #7907
    /**
     * Pure literals, no data at all: the narrowest form of the defect.
     */
    @Test
    void distinctOverAPureNullValuedMapLiteral() {
      try (final ResultSet rs = database.query("cypher", "RETURN DISTINCT {a: null} AS m")) {
        assertThat(rs.hasNext()).isTrue();
        final Map<String, Object> m = rs.next().getProperty("m");
        assertThat(m).hasSize(1).containsEntry("a", null);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #7907
    /**
     * The arity-2 form always worked; kept so the fast path and the general path stay pinned to the same answer.
     */
    @Test
    void theArityTwoFormStillAgrees() {
      try (final ResultSet rs = database.query("cypher", "RETURN DISTINCT {a: null, b: null} AS m")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat((Map<?, ?>) rs.next().getProperty("m")).hasSize(2);
        assertThat(rs.hasNext()).isFalse();
      }
    }
  }

  /**
   * Issue #10526: openCypher {@code DISTINCT}, {@code GROUP BY} and {@code UNION} keyed a temporal value by its Java class, so a stored
   * DATETIME ({@code LocalDateTime}) and {@code datetime()} ({@code ZonedDateTime}) that {@code =} reports equal landed in two groups,
   * and so did a {@code Set} and the list of the same elements. {@code DistinctNumericKey.canonicalize()} had no arm for either.
   * <p>
   * The rule, stated by #10380 for the other kinds: a value that {@code =} reports equal is one value to {@code DISTINCT}, {@code GROUP BY}
   * and {@code UNION}. Two zoned datetimes at one instant in different zones, and a {@code localdatetime()} against a {@code datetime()},
   * are different values to {@code =} and stay different groups.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DistinctTemporalKey extends TestHelper {
    private static final String DATETIME = "datetime('2026-01-02T03:04:05Z')";

    private void storedDatetime() {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.command("sql", "CREATE PROPERTY A.t DATETIME");
      database.transaction(() -> database.command("sql", "INSERT INTO A SET t = '2026-01-02 03:04:05'"));
    }

    // ---------------------------------------------------------------------------------------------------- the repro of the issue

    // Regression: #10526
    @Test
    void aStoredDatetimeAndDatetimeAreOneValueToEveryDuplicateElimination() {
      storedDatetime();

      assertThat(scalar("MATCH (a:A) RETURN a.t = " + DATETIME + " AS v")).isEqualTo(true);
      assertThat(scalar("MATCH (a:A) UNWIND [a.t, " + DATETIME + "] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("MATCH (a:A) UNWIND [a.t, " + DATETIME + "] AS x WITH x AS g, count(*) AS c RETURN count(*) AS v")).isEqualTo(1L);
      assertThat(rows("MATCH (a:A) RETURN a.t AS t UNION RETURN " + DATETIME + " AS t")).hasSize(1);
      assertThat(rows("MATCH (a:A) UNWIND [a.t, " + DATETIME + "] AS x RETURN DISTINCT x")).hasSize(1);
      assertThat(scalar("MATCH (a:A) UNWIND [a.t, " + DATETIME + "] AS t RETURN size(collect(DISTINCT t)) AS v")).isEqualTo(1L);
    }

    // Regression: #10526
    @Test
    void aDifferentInstantIsAnotherGroup() {
      storedDatetime();

      assertThat(scalar("MATCH (a:A) UNWIND [a.t, datetime('2026-01-02T03:04:06Z')] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
    }

    // Regression: #10526
    @Test
    void aSetAndTheListOfItsElementsAreOneValue() {
      // an ordered set: Set.of() iterates in an order that changes from one JVM run to the next, and = reads a Set as a sequence
      assertThat(scalar("RETURN $a = $b AS v", Map.of("a", new int[] { 1, 2 }, "b", new LinkedHashSet<>(List.of(1, 2))))).isEqualTo(true);
      assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", Map.of("a", new int[] { 1, 2 }, "b", new LinkedHashSet<>(List.of(1, 2)))))
          .isEqualTo(1L);
      assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", Map.of("a", List.of(1L, 2L), "b", new LinkedHashSet<>(List.of(1.0, 2.0)))))
          .isEqualTo(1L);
    }

    // Regression: #10526
    @Test
    void twoSetsOfTheSameElementsInAnotherOrderAreTreatedAsEqualsTreatsThem() {
      // a Set has no order, but = reads it as a sequence, so the order it iterates in is part of the value: whichever way = answers, the
      // duplicate elimination has to answer the same, or two sets that = calls equal would be two groups (or the reverse)
      final Map<String, Object> parameters = Map.of("a", new LinkedHashSet<>(List.of(1, 2, 3)), "b", new LinkedHashSet<>(List.of(3, 2, 1)));
      final boolean equal = Boolean.TRUE.equals(scalar("RETURN $a = $b AS v", parameters));

      // = compares element by element in iteration order, so [1, 2, 3] and [3, 2, 1] differ; pinned, so a change of that rule shows here
      assertThat(equal).isFalse();
      assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", parameters)).isEqualTo(equal ? 1L : 2L);
      assertThat(scalar("UNWIND [$a, $b] AS x WITH x AS g, count(*) AS c RETURN count(*) AS v", parameters)).isEqualTo(equal ? 1L : 2L);

      // the same set, iterated in the same order, is one value
      final Map<String, Object> same = Map.of("a", new LinkedHashSet<>(List.of(1, 2, 3)), "b", new LinkedHashSet<>(List.of(1, 2, 3)));
      assertThat(scalar("RETURN $a = $b AS v", same)).isEqualTo(true);
      assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", same)).isEqualTo(1L);
    }

    // ------------------------------------------------------------------------------------- every representation of one instant

    /** One instant, as every temporal class an openCypher query can meet. */
    private static List<Object> oneInstant() {
      final LocalDateTime local = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
      final Instant instant = local.toInstant(ZoneOffset.UTC);
      final Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
      calendar.setTimeInMillis(instant.toEpochMilli());
      return List.of(local, new Date(instant.toEpochMilli()), instant, calendar, ZonedDateTime.of(local, ZoneOffset.UTC),
          OffsetDateTime.of(local, ZoneOffset.UTC));
    }

    // Regression: #10526
    @Test
    void everyRepresentationOfOneInstantInUtcIsOneValueWhereverTheEqualityIs() {
      final List<Object> values = oneInstant();
      for (final Object a : values)
        for (final Object b : values) {
          final String what = a.getClass().getSimpleName() + " vs " + b.getClass().getSimpleName();
          assertThat(scalar("RETURN $a = $b AS v", Map.of("a", a, "b", b))).as("= " + what).isEqualTo(true);
          assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", Map.of("a", a, "b", b))).as("DISTINCT " + what).isEqualTo(1L);
          assertThat(scalar("UNWIND [$a, $b] AS x WITH x AS g, count(*) AS c RETURN count(*) AS v", Map.of("a", a, "b", b))).as("GROUP BY " + what)
              .isEqualTo(1L);
          assertThat(DistinctNumericKey.canonicalize(a)).as("key " + what).isEqualTo(DistinctNumericKey.canonicalize(b));
        }
    }

    // Regression: #10526
    @Test
    void datetimesAtOneInstantInDifferentZonesAreDifferentValuesAndStayDifferentGroups() {
      final LocalDateTime local = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
      final ZonedDateTime utc = ZonedDateTime.of(local, ZoneOffset.UTC);
      final ZonedDateTime paris = utc.withZoneSameInstant(ZoneId.of("Europe/Paris"));

      assertThat(scalar("RETURN $a = $b AS v", Map.of("a", utc, "b", paris))).isEqualTo(false);
      assertThat(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", Map.of("a", utc, "b", paris))).isEqualTo(2L);
      assertThat(DistinctNumericKey.canonicalize(utc)).isNotEqualTo(DistinctNumericKey.canonicalize(paris));
    }

    // Regression: #10526
    @Test
    void aLocalDatetimeBuiltByTheQueryIsNotADatetime() {
      assertThat(scalar("RETURN localdatetime('2026-01-02T03:04:05') = " + DATETIME + " AS v")).isEqualTo(false);
      assertThat(scalar("UNWIND [localdatetime('2026-01-02T03:04:05'), " + DATETIME + "] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
      assertThat(scalar("UNWIND [localdatetime('2026-01-02T03:04:05'), localdatetime('2026-01-02T03:04:05')] AS x RETURN count(DISTINCT x) AS v"))
          .isEqualTo(1L);
    }

    // Regression: #10526
    @Test
    void theOtherTemporalClassesAreOneValueWithTheirCypherTwin() {
      assertThat(scalar("UNWIND [$a, date('2026-01-02')] AS x RETURN count(DISTINCT x) AS v", Map.of("a", LocalDate.of(2026, 1, 2)))).isEqualTo(1L);
      assertThat(scalar("UNWIND [$a, localtime('03:04:05')] AS x RETURN count(DISTINCT x) AS v", Map.of("a", LocalTime.of(3, 4, 5)))).isEqualTo(1L);
      assertThat(scalar("UNWIND [$a, time('03:04:05Z')] AS x RETURN count(DISTINCT x) AS v", Map.of("a", OffsetTime.of(3, 4, 5, 0, ZoneOffset.UTC))))
          .isEqualTo(1L);
      assertThat(scalar("UNWIND [$a, duration('PT24H')] AS x RETURN count(DISTINCT x) AS v", Map.of("a", Duration.ofHours(24)))).isEqualTo(1L);
      assertThat(scalar("UNWIND [$a, duration('P1M')] AS x RETURN count(DISTINCT x) AS v", Map.of("a", Period.ofMonths(1)))).isEqualTo(1L);
      // components, as = reads them: a day is not 24 hours
      assertThat(scalar("UNWIND [duration('P1D'), duration('PT24H')] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
    }

    // ------------------------------------------------------------------------------------------------ the sweep the report asks for

    /**
     * One value per {@link Type}, and one alternative Java representation of it where there is one, which is what a query can be handed:
     * {@code canonicalize()} and {@code =} are two lists of value kinds kept by hand, and this is what makes the next drift between them a
     * failing build. The kinds left out hold records or documents, which a parameter cannot carry; they key by their RID.
     */
    private static Map<Type, List<Object>> samplesByType() {
      final LocalDateTime local = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
      final Map<Type, List<Object>> samples = new LinkedHashMap<>();
      samples.put(Type.BOOLEAN, List.of(true, false));
      samples.put(Type.BYTE, List.of((byte) 1));
      samples.put(Type.SHORT, List.of((short) 1));
      samples.put(Type.INTEGER, List.of(1, 2));
      samples.put(Type.LONG, List.of(1L));
      samples.put(Type.FLOAT, List.of(1.0f, 0.1f));
      samples.put(Type.DOUBLE, List.of(1.0d, 0.1d));
      samples.put(Type.DECIMAL, List.of(BigDecimal.ONE, new BigDecimal("0.1")));
      samples.put(Type.STRING, List.of("1", "a"));
      samples.put(Type.BINARY, List.of(new byte[] { 1, 2 }, new byte[] { 1, 2 }, new byte[] { 1, 3 }));
      samples.put(Type.LIST, List.of(List.of(1L, 2L), new LinkedList<>(List.of(1L, 2L)), List.of(1.0d, 2.0d)));
      samples.put(Type.MAP, List.of(Map.of("a", 1L), Map.of("a", 1.0d)));
      samples.put(Type.DATE, List.of(LocalDate.of(2026, 1, 2)));
      samples.put(Type.DATETIME, List.of(local, new Date(local.toInstant(ZoneOffset.UTC).toEpochMilli()), local.toInstant(ZoneOffset.UTC)));
      samples.put(Type.DATETIME_SECOND, List.of(local.plusSeconds(1)));
      samples.put(Type.DATETIME_MICROS, List.of(local.withNano(123_000)));
      samples.put(Type.DATETIME_NANOS, List.of(local.withNano(123_456_789)));
      samples.put(Type.ZONED_DATETIME, List.of(ZonedDateTime.of(local, ZoneOffset.UTC), ZonedDateTime.of(local, ZoneId.of("Europe/Paris")),
          OffsetDateTime.of(local, ZoneOffset.UTC)));
      samples.put(Type.LOCAL_TIME, List.of(LocalTime.of(3, 4, 5)));
      samples.put(Type.OFFSET_TIME, List.of(OffsetTime.of(3, 4, 5, 0, ZoneOffset.UTC)));
      samples.put(Type.DURATION, List.of(Duration.ofHours(24), Period.ofDays(1)));
      samples.put(Type.ARRAY_OF_SHORTS, List.of(new short[] { 1, 2 }));
      samples.put(Type.ARRAY_OF_INTEGERS, List.of(new int[] { 1, 2 }, new LinkedHashSet<>(List.of(1, 2))));
      samples.put(Type.ARRAY_OF_LONGS, List.of(new long[] { 1, 2 }));
      samples.put(Type.ARRAY_OF_FLOATS, List.of(new float[] { 1, 2 }));
      samples.put(Type.ARRAY_OF_DOUBLES, List.of(new double[] { 1, 2 }));
      return samples;
    }

    // Regression: #10526
    @Test
    void everyKindOfValueHasASampleExceptTheRecords() {
      // a Type added later fails here until it is given a sample (or named as a record kind), so the sweep below covers it
      final Set<Type> records = Set.of(Type.LINK, Type.EMBEDDED);
      for (final Type type : Type.values())
        if (!records.contains(type))
          assertThat(samplesByType()).as("a sample of %s", type).containsKey(type);
    }

    // Regression: #10526
    @Test
    void equalsAndDistinctAgreeOnEveryPairOfValues() {
      final List<Object> values = new ArrayList<>();
      for (final List<Object> sample : samplesByType().values())
        values.addAll(sample);

      final List<String> disagreements = new ArrayList<>();
      for (int i = 0; i < values.size(); i++)
        for (int j = i; j < values.size(); j++) {
          final Map<String, Object> parameters = Map.of("a", values.get(i), "b", values.get(j));
          final boolean equal = Boolean.TRUE.equals(scalar("RETURN $a = $b AS v", parameters));
          final boolean oneValue = Long.valueOf(1L).equals(scalar("UNWIND [$a, $b] AS x RETURN count(DISTINCT x) AS v", parameters));
          final boolean oneGroup = Long.valueOf(1L).equals(scalar("UNWIND [$a, $b] AS x WITH x AS g, count(*) AS c RETURN count(*) AS v", parameters));
          if (equal != oneValue || equal != oneGroup)
            disagreements.add(describe(values.get(i)) + " vs " + describe(values.get(j)) + ": = " + equal + ", DISTINCT " + oneValue + ", GROUP BY " + oneGroup);
        }

      assertThat(disagreements).as("pairs on which = and the duplicate elimination disagree").isEmpty();
    }

    private static String describe(final Object value) {
      return value.getClass().getSimpleName() + (value.getClass().isArray() ? "" : " " + value);
    }

    // ---------------------------------------------------------------------------------------------------- the key is the same one

    // Regression: #10526
    @Test
    void theKeyOfAValueNeedingNoKeyIsTheValueItself() {
      assertThat(DistinctNumericKey.canonicalize("text")).isEqualTo("text");
      assertThat(DistinctNumericKey.canonicalize(true)).isEqualTo(true);
      assertThat(DistinctNumericKey.canonicalize(null)).isNull();
    }

    // Regression: #10526
    @Test
    void needsKeyAnswersForEveryKindCanonicalizeChanges() {
      final Map<String, Object> samples = new LinkedHashMap<>();
      samples.put("LocalDateTime", LocalDateTime.of(2026, 1, 2, 3, 4, 5));
      samples.put("ZonedDateTime", ZonedDateTime.of(LocalDateTime.of(2026, 1, 2, 3, 4, 5), ZoneOffset.UTC));
      samples.put("Date", new Date(0));
      samples.put("Instant", Instant.EPOCH);
      samples.put("LocalDate", LocalDate.EPOCH);
      samples.put("Duration", Duration.ofHours(1));
      samples.put("Set", Set.of(1, 2));
      for (final Map.Entry<String, Object> sample : samples.entrySet())
        assertThat(DistinctNumericKey.needsKey(sample.getValue())).as(sample.getKey()).isTrue();
      assertThat(DistinctNumericKey.needsKey("text")).isFalse();
    }

    // ---------------------------------------------------------------------------------------------------------------------- helpers

    private Object scalar(final String query) {
      return scalar(query, Map.of());
    }

    private Object scalar(final String query, final Map<String, Object> parameters) {
      try (final ResultSet resultSet = database.query("opencypher", query, parameters)) {
        final Result row = resultSet.next();
        return row.getProperty("v");
      }
    }

    private List<Result> rows(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return resultSet.stream().toList();
      }
    }
  }

  // Regression: #13840
  /**
   * Issue #13840: {@code DISTINCT}, {@code count(DISTINCT ...)}, {@code collect(DISTINCT ...)}, grouping keys and {@code UNION} kept a FLOAT and
   * an INTEGER of the same value apart when the magnitude is above 2^53, although {@code =} reports them equal and Neo4j merges them. The key of
   * an integral double was its {@code long} only up to 2^53; every double from there up to 2^63 is an exact integer, so it is the {@code long}
   * of that value too.
   * <p>
   * 2^63 itself is not a {@code long}: {@code (long) 2^63} saturates to {@code Long.MAX_VALUE}, and {@code =} says the two differ (the exact
   * answer, unlike Neo4j's), so they stay two keys.
   */
  @Nested
  class DistinctNumericBeyond2Pow53 extends TestHelper {
    private static final String BILLION_BILLION = "1000000000000000000";

    @Test
    void aFloatAndAnIntegerOfTheSameValueAreOneValueToEveryDuplicateElimination() {
      assertThat(scalar("RETURN 1e18 = " + BILLION_BILLION + " AS v")).isEqualTo(true);

      assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [" + BILLION_BILLION + ", 1e18] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(rows("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN DISTINCT x")).hasSize(1);
      assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x WITH DISTINCT x RETURN count(*) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN size(collect(DISTINCT x)) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN sum(DISTINCT x) AS v")).isEqualTo(1e18);

      final List<Result> groups = rows("UNWIND [1e18, " + BILLION_BILLION + "] AS x RETURN x, count(*) AS c");
      assertThat(groups).hasSize(1);
      assertThat((Object) groups.getFirst().getProperty("c")).isEqualTo(2L);

      assertThat(rows("RETURN 1e18 AS x UNION RETURN " + BILLION_BILLION + " AS x")).hasSize(1);
      assertThat(rows("RETURN 1e18 AS x UNION ALL RETURN " + BILLION_BILLION + " AS x")).hasSize(2);
    }

    @Test
    void theSameHoldsInsideListsAndMaps() {
      assertThat(scalar("UNWIND [[1e18], [" + BILLION_BILLION + "]] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [{a: 1e18}, {a: " + BILLION_BILLION + "}] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    }

    @Test
    void storedValuesGroupLikeLiterals() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:N {v: 1e18}), (:N {v: " + BILLION_BILLION + "}), (:N {v: 1000000000000000001})"));

      assertThat(scalar("MATCH (n:N) RETURN count(DISTINCT n.v) AS v")).isEqualTo(2L);
      assertThat(rows("MATCH (n:N) RETURN n.v AS v, count(*) AS c")).hasSize(2);
      assertThat(rows("MATCH (n:N) RETURN DISTINCT n.v AS v")).hasSize(2);
    }

    @Test
    void theBoundariesOfTheRangeOfALong() {
      // the first doubles above the 2^53 cap, a power of two inside the range and both ends of the long range
      assertThat(scalar("UNWIND [9007199254740994.0, 9007199254740994] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [4611686018427387904.0, 4611686018427387904] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [-4611686018427387904.0, -4611686018427387904] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [-9223372036854775808.0, -9223372036854775808] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);

      // a long next to the double is not that double: the neighbours stay apart
      assertThat(scalar("UNWIND [4611686018427387904.0, 4611686018427387904, 4611686018427387905] AS x RETURN count(DISTINCT x) AS v"))
          .isEqualTo(2L);
      assertThat(scalar("UNWIND [1e18, 1000000000000000001] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
    }

    @Test
    void twoToTheSixtyThreeIsNotTheLargestLong() {
      // = is exact here: 2^63 is not Long.MAX_VALUE, so they are two values to DISTINCT as well
      assertThat(scalar("RETURN 9223372036854775807 = 9.223372036854775807E18 AS v")).isEqualTo(false);
      assertThat(scalar("UNWIND [9223372036854775807, 9.223372036854775807E18] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
      // beyond the range of a long a double is its own key
      assertThat(scalar("UNWIND [1e19, 1e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(scalar("UNWIND [1e19, 2e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(2L);
      assertThat(scalar("UNWIND [-1e19, -1e19] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
    }

    @Test
    void theKeysOfTheTwoRepresentationsAreEqual() {
      assertThat(DistinctNumericKey.canonicalize(1e18)).isEqualTo(DistinctNumericKey.canonicalize(1_000_000_000_000_000_000L));
      assertThat(DistinctNumericKey.canonicalize(-0x1p63)).isEqualTo(DistinctNumericKey.canonicalize(Long.MIN_VALUE));
      assertThat(DistinctNumericKey.canonicalize(0x1p63)).isNotEqualTo(DistinctNumericKey.canonicalize(Long.MAX_VALUE));
      assertThat(DistinctNumericKey.canonicalize(1e300)).isEqualTo(DistinctNumericKey.canonicalize(1e300));
    }

    private Object scalar(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        final Result row = resultSet.next();
        return row.getProperty("v");
      }
    }

    private List<Result> rows(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return resultSet.stream().toList();
      }
    }
  }
}
