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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.sql.vector.RecordPredicateRidSet;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.opencypher.procedures.db.DbIndexVectorQueryNodes;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * The Cypher SEARCH clause.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherSearchClauseTest {
  /**
   * Issue #10776: the Cypher 25 {@code SEARCH} subclause of a {@code MATCH} was parsed and dropped, so
   * {@code MATCH (d:Doc) SEARCH d IN (VECTOR INDEX ... LIMIT 3)} answered every {@code Doc} and a {@code SCORE AS} variable was
   * undefined. Fixture: 30 {@code Doc} vertices {@code d0..d29} with the EUCLIDEAN vector {@code [i, 1]}, so the neighbors of
   * {@code [0, 1]} are {@code d0, d1, d2, ...} in that order, with the score {@code 1 / (1 + i^2)}.
   */
  @Nested
  class Issue10776CypherSearchClause extends TestHelper {
    private static final String              INDEX = "`Doc[vector]`";
    private static final Map<String, Object> Q     = Map.of("q", List.of(0f, 1f));

    @BeforeEach
    void createDocs() {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.name STRING");
      database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE VERTEX TYPE Cat");
      database.command("sql", "CREATE EDGE TYPE IN");
      database.command("sql",
          "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"EUCLIDEAN\" }");
      database.transaction(() -> {
        final MutableVertex cat = database.newVertex("Cat").set("name", "even").save();
        for (int i = 0; i < 30; i++) {
          final MutableVertex doc = database.newVertex("Doc").set("name", "d" + i, "i", i, "vector", new float[] { i, 1f }).save();
          if (i % 2 == 0)
            doc.newEdge("IN", cat).save();
        }
      });
    }

    @Test
    void searchWithoutScoreAnswersOnlyTheKNearest() {
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX + " FOR $q LIMIT 3) RETURN d.name AS name", Q))
          .containsExactly("d0", "d1", "d2");
    }

    @Test
    void scoreAsBindsTheNeo4jScore() {
      final List<Result> rows = rows(
          "MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX + " FOR $q LIMIT 3) SCORE AS s RETURN d.name AS name, s ORDER BY s DESC",
          Q);
      assertThat(rows).hasSize(3);
      for (int i = 0; i < 3; i++) {
        assertThat(rows.get(i).<String>getProperty("name")).isEqualTo("d" + i);
        assertThat(((Number) rows.get(i).getProperty("s")).doubleValue()).isCloseTo(1.0 / (1.0 + i * i), within(1e-5));
      }
    }

    @Test
    void whereInsideTheSearchFiltersBeforeTheLimit() {
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE d.name <> 'd0' LIMIT 3) SCORE AS s RETURN d.name AS name, s", Q)).containsExactly("d1", "d2", "d3");
    }

    @Test
    void selectiveWhereInsideTheSearchWidensUntilKRowsMatch() {
      // Only d9, d19 and d29 match: the first k=3 candidates hold none of them, so the search must widen past 29 candidates
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE d.i % 10 = 9 LIMIT 3) RETURN d.name AS name", Q)).containsExactly("d9", "d19", "d29");
    }

    @Test
    void whereInsideTheSearchReadsVariablesOfEarlierClauses() {
      assertThat(names("WITH 'd1' AS skip MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE d.name <> skip LIMIT 2) RETURN d.name AS name", Q)).containsExactly("d0", "d2");
    }

    @Test
    void whereOfTheMatchFiltersAfterTheSearch() {
      // After SEARCH: a post-filter of the 3 nearest
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 3) WHERE d.name <> 'd0' RETURN d.name AS name", Q)).containsExactly("d1", "d2");
      // Before SEARCH: the same clause WHERE, spelled first
      assertThat(names("MATCH (d:Doc) WHERE d.name <> 'd0' SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 3) RETURN d.name AS name", Q)).containsExactly("d1", "d2");
    }

    @Test
    void patternOfTheMatchFiltersAfterTheSearch() {
      // Of the 3 nearest, only the even ones have an IN edge
      assertThat(names("MATCH (d:Doc)-[:IN]->(c:Cat) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 3) RETURN d.name AS name, c.name AS cat", Q)).containsExactly("d0", "d2");
    }

    @Test
    void queryVectorAndLimitAreEvaluatedPerInputRow() {
      assertThat(names("UNWIND [[0.0, 1.0], [29.0, 1.0]] AS v MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR v LIMIT 1) RETURN d.name AS name", Map.of())).containsExactly("d0", "d29");
      assertThat(names("MATCH (q:Doc {name: 'd10'}) MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR q.vector LIMIT 1) RETURN d.name AS name", Map.of())).containsExactly("d10");
      assertThat(names("WITH 2 AS k MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT k) RETURN d.name AS name", Q)).containsExactly("d0", "d1");
    }

    @Test
    void searchRunsInsideACallSubquery() {
      assertThat(names("CALL () { MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 2) SCORE AS s RETURN d, s } RETURN d.name AS name ORDER BY s DESC", Q)).containsExactly("d0", "d1");
    }

    @Test
    void indexNameCanBeAStringParameter() {
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX $idx FOR $q LIMIT 2) RETURN d.name AS name",
          Map.of("q", List.of(0f, 1f), "idx", "Doc[vector]"))).containsExactly("d0", "d1");
    }

    @Test
    void bindingVariableMustBeANodeOfTheMatchPattern() {
      assertThatThrownBy(() -> names("MATCH (d:Doc) SEARCH x IN (VECTOR INDEX " + INDEX + " FOR $q LIMIT 2) RETURN d", Q))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("'x'");
    }

    @Test
    void bindingVariableBoundByAnEarlierClauseIsRestrictedNotRebound() {
      // d5 is not among the 2 nearest: the row goes, rather than d being rebound to d0 and d1
      assertThat(names("MATCH (d:Doc {name: 'd5'}) WITH d MATCH (d) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 2) RETURN d.name AS name", Q)).isEmpty();
      // d1 is: the row stays, with its score
      final List<Result> rows = rows("MATCH (d:Doc {name: 'd1'}) WITH d MATCH (d) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 2) SCORE AS s RETURN d.name AS name, s", Q);
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("d1");
      assertThat(((Number) rows.getFirst().getProperty("s")).doubleValue()).isCloseTo(0.5, within(1e-5));
    }

    @Test
    void optionalMatchWithSearchIsRefused() {
      assertThatThrownBy(() -> names("OPTIONAL MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 2) RETURN d.name AS name", Q)).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("OPTIONAL MATCH");
    }

    @Test
    void unknownIndexIsAnError() {
      assertThatThrownBy(() -> names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[name]` FOR $q LIMIT 2) RETURN d", Q))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("No vector index found on property 'name'");
    }

    @Test
    void whereMatchingNoCandidateStopsAtTheEndOfTheIndex() {
      // Rejects every candidate (false) and answers null for every one (missing property): the widening stops once the index
      // has handed over all it holds, and the answer is empty rather than a hang
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE d.name = 'none' LIMIT 3) RETURN d.name AS name", Q)).isEmpty();
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE d.missing = 1 LIMIT 3) RETURN d.name AS name", Q)).isEmpty();
    }

    @Test
    void labelOfTheMatchFiltersAfterTheSearch() {
      // The 2 nearest are Doc records, which a Cat pattern does not match
      assertThat(names("MATCH (d:Cat) SEARCH d IN (VECTOR INDEX " + INDEX + " FOR $q LIMIT 2) RETURN d.name AS name", Q))
          .isEmpty();
    }

    @Test
    void nullLimitIsAClearError() {
      assertThatThrownBy(() -> names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT null) RETURN d.name AS name", Q)).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("k must be a number");
    }

    @Test
    void twoSearchesInOneQuery() {
      final List<Result> rows = rows("MATCH (a:Doc) SEARCH a IN (VECTOR INDEX " + INDEX + " FOR $q LIMIT 1) "
          + "MATCH (b:Doc) SEARCH b IN (VECTOR INDEX " + INDEX + " FOR [29.0, 1.0] LIMIT 2) RETURN a.name AS a, b.name AS b", Q);
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(row.<String>getProperty("a")).isEqualTo("d0");
      assertThat(List.of(rows.get(0).<String>getProperty("b"), rows.get(1).<String>getProperty("b"))).containsExactly("d29", "d28");
    }

    @Test
    void backtickQuotedVariables() {
      assertThat(names("MATCH (`my doc`:Doc) SEARCH `my doc` IN (VECTOR INDEX " + INDEX
          + " FOR $q WHERE `my doc`.name <> 'd0' LIMIT 1) SCORE AS `the score` RETURN `my doc`.name AS name, `the score`", Q))
          .containsExactly("d1");
    }

    @Test
    void scoreVariableAlreadyDefinedIsRefused() {
      assertThatThrownBy(() -> names("WITH 1 AS s MATCH (d:Doc) SEARCH d IN (VECTOR INDEX " + INDEX
          + " FOR $q LIMIT 1) SCORE AS s RETURN d.name AS name", Q)).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("'s'");
    }

    private List<String> names(final String query, final Map<String, Object> params) {
      final List<String> names = new ArrayList<>();
      for (final Result row : rows(query, params))
        names.add(row.getProperty("name"));
      return names;
    }

    private List<Result> rows(final String query, final Map<String, Object> params) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }

  /**
   * Issue #10782: the {@code WHERE} of the Cypher 25 {@code SEARCH} clause was applied to a widening window of the index's
   * nearest candidates, doubled until k rows matched or the window reached {@link VectorUtils#MAX_FETCH_CANDIDATES}. A filter
   * that kept fewer than k of the 100,000 nearest answered short although the index held matching records further away, and
   * every widening reloaded and re-tested the candidates of the pass before. The filter is now the index's allow-list: tested
   * once per record as the walk meets it, the walk expanding until it holds k matches or has met every vector it can reach.
   * <p>
   * Fixture: {@code Doc} vertices {@code d0..d(n-1)} with the EUCLIDEAN vector {@code [i, 1]}, so the neighbors of
   * {@code [0, 1]} are {@code d0, d1, ...} in that order, and the few {@code small} tenant records are the farthest.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue10782SearchClauseSelectiveWhere extends TestHelper {
    private static final Map<String, Object> Q = Map.of("q", List.of(0f, 1f));

    @Test
    void aWhereMatchingOnlyTheFarthestRecordsAnswersK() {
      createDocs(2_000, 5, "");

      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR $q WHERE d.tenant = 'small' LIMIT 3) "
          + "RETURN d.name AS name")).containsExactly("d1995", "d1996", "d1997");
      // Fewer matches than k: every one of them, nearest first, and no other row
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR $q WHERE d.tenant = 'small' LIMIT 10) "
          + "RETURN d.name AS name")).containsExactly("d1995", "d1996", "d1997", "d1998", "d1999");
    }

    @Test
    void eachRecordIsTestedOncePerSearch() {
      createDocs(2_000, 5, "");

      final List<RID> tested = new ArrayList<>();
      final Predicate<Document> small = record -> {
        tested.add(record.getIdentity());
        return "small".equals(record.getString("tenant"));
      };
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      final List<Result> rows = DbIndexVectorQueryNodes.search("Doc[vector]", 3, new float[] { 0f, 1f }, small, context, "test");

      assertThat(rows).extracting(r -> r.<Document>getProperty("node").getString("name"))
          .containsExactly("d1995", "d1996", "d1997");
      // A widening window re-tested the candidates of every earlier pass: 3, 6, 12, ... 2048 of them
      assertThat(tested).as("no record may be tested twice in one search").doesNotHaveDuplicates();
    }

    @Test
    void aSelectiveWalkStopsAtTheStatementsDeadline() {
      createDocs(2_000, 5, "");

      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      context.setCommandDeadline(System.currentTimeMillis() + 2_000, "the test deadline");
      final int[] tested = new int[1];
      // The deadline passes while the walk runs, at the 10th record: the walk itself is JVector's and has no check of its
      // own, so without one per record it would test the whole graph and answer as if there were no deadline
      final Predicate<Document> small = record -> {
        if (++tested[0] == 10)
          try {
            Thread.sleep(2_500);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        return "small".equals(record.getString("tenant"));
      };

      assertThatThrownBy(() -> DbIndexVectorQueryNodes.search("Doc[vector]", 3, new float[] { 0f, 1f }, small, context, "test"))
          .isInstanceOf(TimeoutException.class);
      assertThat(tested[0]).as("no record is tested past the deadline").isEqualTo(10);
    }

    @Test
    void aProductQuantizedFilteredWalkStopsAtTheDeadline() {
      createDocs(6_000, 5, ", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
      final LSMVectorIndex index = indexOf();
      index.buildVectorGraphNow();
      assertThat(index.isPQSearchAvailable()).as("the PQ path must be the one tested").isTrue();

      // A plain allow-list, not a predicate one, so nothing but the search's own checks can stop it. Unbounded in size, so the
      // walk is taken rather than the pre-filter plan; the deadline passes on its first membership test
      final WorkGuard guard = WorkGuard.forDeadline("test", System.currentTimeMillis() + 2_000);
      final int[] tested = new int[1];
      final Set<RID> slowAllowList = admitNothingAfterTheDeadline(tested, index);

      assertThatThrownBy(() -> index.findNeighbors(new float[] { 0f, 1f }, 3, -1, 0, slowAllowList, guard))
          .isInstanceOf(TimeoutException.class);
      // Issue #11110: the search tests every one of the 6,000 vectors once, but not all of them in the walk. On this
      // collinear data a build can leave thousands of nodes unreachable, and those are re-queued into the delta buffer and
      // tested by its scan instead; a walk shorter than one check stride (1024 tests) never looked at the deadline, and
      // the scan never looked at it at all. Both check now, each once per stride, so the search stops within a stride
      // of each whichever way the build split the vectors
      assertThat(tested[0]).as("membership tests before the search stopped").isLessThanOrEqualTo(2 * 1024);
    }

    /**
     * Issue #11110: the vectors written since the last graph build are answered by a linear scan of the delta buffer, which
     * tests the allow-list once per entry and did not look at the search's deadline. Here the allow-list admits the 1,200
     * vectors of the graph, so the walk fills its beam and ends long before its first check, and rejects the 3,000 of the
     * buffer: the scan is what has to stop.
     */
    @Test
    void theDeltaBufferScanStopsAtTheDeadline() {
      assertDeltaScanStopsAtTheDeadline("", -1);
    }

    /** A set efSearch keeps the graph walk: at the default beam a small graph is scanned, and that scan stops first (#15423). */
    @Test
    void theDeltaBufferScanOfAProductQuantizedIndexStopsAtTheDeadline() {
      assertDeltaScanStopsAtTheDeadline(", \"quantization\": \"PRODUCT\", \"pqClusters\": 16", 100);
    }

    /** At the default beam the small graph of a PQ index is scanned (issue #15423), and that scan looks at the deadline too. */
    @Test
    void theGraphScanOfAProductQuantizedIndexStopsAtTheDeadline() {
      final Set<RID> inTheGraph = new HashSet<>();
      final LSMVectorIndex index = indexWithAFilledDeltaBuffer(", \"quantization\": \"PRODUCT\", \"pqClusters\": 16", inTheGraph);

      final WorkGuard guard = WorkGuard.forDeadline("test", System.currentTimeMillis() + 2_000);
      final int[] tested = new int[2];
      final Set<RID> slowAllowList = admitAfterTheDeadline(tested, inTheGraph, index);

      assertThatThrownBy(() -> index.findNeighbors(new float[] { 0f, 1f }, 3, -1, 0, slowAllowList, guard))
          .isInstanceOf(TimeoutException.class);
      assertThat(tested[0]).as("membership tests before the search stopped").isBetween(1, 2 * 1024);
      assertThat(tested[1]).as("membership tests of a record of the delta buffer").isZero();
    }

    @Test
    void theDeltaBufferScanOfAGroupedSearchStopsAtTheDeadline() {
      final Set<RID> inTheGraph = new HashSet<>();
      final LSMVectorIndex index = indexWithAFilledDeltaBuffer("", inTheGraph);

      final WorkGuard guard = WorkGuard.forDeadline("test", System.currentTimeMillis() + 2_000);
      final int[] tested = new int[2];
      final Set<RID> slowAllowList = admitAfterTheDeadline(tested, inTheGraph, index);

      // efSearch is set so that the graph is walked, not scanned (issue #15423): the scan of the buffer is what has to stop
      assertThatThrownBy(() -> index.findNeighborsFromVectorGrouped(new float[] { 0f, 1f }, 3, 1, 100, slowAllowList,
          RID::getPosition, guard)).isInstanceOf(TimeoutException.class);
      assertThat(tested[0]).as("membership tests before the search stopped").isLessThanOrEqualTo(2 * 1024);
      assertThat(tested[1]).as("membership tests of a record of the delta buffer").isGreaterThan(0);
    }

    private void assertDeltaScanStopsAtTheDeadline(final String extraMetadata, final int efSearch) {
      final Set<RID> inTheGraph = new HashSet<>();
      final LSMVectorIndex index = indexWithAFilledDeltaBuffer(extraMetadata, inTheGraph);

      final WorkGuard guard = WorkGuard.forDeadline("test", System.currentTimeMillis() + 2_000);
      final int[] tested = new int[2];
      final Set<RID> slowAllowList = admitAfterTheDeadline(tested, inTheGraph, index);

      assertThatThrownBy(() -> index.findNeighbors(new float[] { 0f, 1f }, 3, efSearch, 0, slowAllowList, guard))
          .isInstanceOf(TimeoutException.class);
      assertThat(tested[0]).as("membership tests before the search stopped").isLessThanOrEqualTo(2 * 1024);
      // The walk ends on the graph's records; it is the scan of the buffer, which tests the others, that has to stop
      assertThat(tested[1]).as("membership tests of a record of the delta buffer").isGreaterThan(0);
    }

    /**
     * 1,200 vectors in the graph (a graph of 1,000 or more is not rebuilt synchronously before a search), then 3,000 more that
     * no rebuild takes out of the delta buffer. {@code inTheGraph} receives the records of the first 1,200.
     */
    private LSMVectorIndex indexWithAFilledDeltaBuffer(final String extraMetadata, final Set<RID> inTheGraph) {
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, 0f);
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
      createDocs(1_200, 0, extraMetadata);
      final LSMVectorIndex index = indexOf();
      index.buildVectorGraphNow();
      try (final ResultSet rs = database.query("sql", "SELECT FROM Doc")) {
        while (rs.hasNext())
          inTheGraph.add(rs.next().getIdentity().get());
      }
      database.transaction(() -> {
        for (int i = 0; i < 3_000; i++)
          database.newVertex("Doc").set("name", "late" + i, "tenant", "big", "vector", new float[] { 10_000 + i, 1f }).save();
      });
      final long buffered = index.getStats().getOrDefault("deltaVectorsCount", -1L);
      assertThat(buffered).as("the late vectors must be in the delta buffer, not in the graph").isGreaterThanOrEqualTo(3_000L);
      return index;
    }

    /** {@link #admitAfterTheDeadline(int[], Set, LSMVectorIndex)} admitting nothing. */
    private static Set<RID> admitNothingAfterTheDeadline(final int[] tested, final LSMVectorIndex index) {
      return admitAfterTheDeadline(tested, Set.of(), index);
    }

    /**
     * Counts its membership tests, sleeps past the deadline on the first one and admits only {@code admitted}, so a search that
     * needs a record outside it keeps testing until something looks at the deadline. Unbounded in size and in its members of
     * {@code index}'s bucket (issue #11765: a sub-index counts the members of its own bucket), so no pre-filter plan is taken.
     * Iterating it tests no membership.
     */
    private static Set<RID> admitAfterTheDeadline(final int[] tested, final Set<RID> admitted, final LSMVectorIndex index) {
      final int bucketId = index.getAssociatedBucketId();
      return new AbstractSet<>() {
        @Override
        public boolean contains(final Object o) {
          if (tested[0]++ == 0)
            try {
              Thread.sleep(2_500);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          if (admitted.contains(o))
            return true;
          // tested[1], when the caller passes one, counts the tests of a record outside `admitted`
          if (tested.length > 1)
            tested[1]++;
          return false;
        }

        @Override
        public int size() {
          return Integer.MAX_VALUE;
        }

        @Override
        public Iterator<RID> iterator() {
          return new Iterator<>() {
            private long position = 1_000_000_000L;

            @Override
            public boolean hasNext() {
              return true;
            }

            @Override
            public RID next() {
              return new RID(bucketId, position++);
            }
          };
        }
      };
    }

    @Test
    void aProductQuantizedIndexAnswersEveryFarMatch() {
      createDocs(2_000, 5, ", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
      final LSMVectorIndex index = indexOf();
      index.buildVectorGraphNow();
      assertThat(index.isPQSearchAvailable()).as("the PQ path must be the one tested").isTrue();

      final Set<String> small = Set.of("d1995", "d1996", "d1997", "d1998", "d1999");
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);

      // The PQ codes alone: the filtered beam keeps expanding past the nearest records, which all fail the predicate, until it
      // holds k matches or has met the whole graph, so the five farthest are all found
      final Set<RID> pqOnly = RecordPredicateRidSet.matching(r -> "small".equals(r.getString("tenant")), context);
      assertThat(names(index.findNeighbors(new float[] { 0f, 1f }, 10, -1, 0, pqOnly, WorkGuard.forCommandDeadline(null))))
          .containsExactlyInAnyOrderElementsOf(small);

      // Re-ranked on the stored vectors: in their exact order
      final Set<RID> reranked = RecordPredicateRidSet.matching(r -> "small".equals(r.getString("tenant")), context);
      assertThat(names(index.findNeighbors(new float[] { 0f, 1f }, 3, -1, 4, reranked, WorkGuard.forCommandDeadline(null))))
          .containsExactly("d1995", "d1996", "d1997");

      // And through the clause
      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR $q WHERE d.tenant = 'small' LIMIT 10) "
          + "RETURN d.name AS name")).containsExactlyInAnyOrderElementsOf(small);
    }

    /**
     * The issue's case: more records nearer than every match than the widening could ever reach. 100,005 records, the 5 of the
     * {@code small} tenant the farthest: the 100,000 nearest hold none of them.
     */
    @Tag("slow")
    @Test
    void matchesBeyondTheWideningCapAreFound() {
      final int records = VectorUtils.MAX_FETCH_CANDIDATES + 5;
      createDocs(records, 5, "");

      assertThat(names("MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR $q WHERE d.tenant = 'small' LIMIT 3) "
          + "RETURN d.name AS name")).containsExactly("d" + (records - 5), "d" + (records - 4), "d" + (records - 3));
    }

    private void createDocs(final int count, final int small, final String extraMetadata) {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.name STRING");
      database.command("sql", "CREATE PROPERTY Doc.tenant STRING");
      database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"EUCLIDEAN\"" + extraMetadata + " }");
      database.transaction(() -> {
        for (int i = 0; i < count; i++)
          database.newVertex("Doc").set("name", "d" + i, "tenant", i >= count - small ? "small" : "big", "vector",
              new float[] { i, 1f }).save();
      });
    }

    private LSMVectorIndex indexOf() {
      return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets()[0];
    }

    private List<String> names(final String cypher) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher, Q)) {
        while (rs.hasNext())
          names.add(rs.next().getProperty("name"));
      }
      return names;
    }

    private List<String> names(final List<Pair<RID, Float>> rows) {
      final List<String> names = new ArrayList<>();
      final Set<RID> seen = new HashSet<>();
      for (final Pair<RID, Float> row : rows)
        if (seen.add(row.getFirst()))
          names.add(row.getFirst().asDocument().getString("name"));
      return names;
    }
  }
}
