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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.DenseNodeIdProvider;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for a Graph Analytical View whose types change under it: a sub-type of a listed edge or vertex type that
 * is dropped, detached, renamed, or dropped and created again under the same name leaves the view stale until it rebuilds,
 * and the view never answers from a slice or node mapping scanned from a type that is not the one the name now names.
 */
class GavTypeChangeTest {
  /**
   * Regression for #12032: a Graph Analytical View over an edge type {@code E0} kept the edges of a sub-type {@code E1} after
   * {@code DROP TYPE E1 UNSAFE} or {@code ALTER TYPE E1 SUPERTYPE -E0}. It stayed READY with the old edge count, and a Cypher
   * {@code count(*)} it answered still counted them: the renumbered neighbour views kept with the snapshot were held by the type
   * name asked rather than by the slices it resolves to, and nothing told the view a slice it holds had left its types.
   */
  @Nested
  class GavEdgeSubTypeLeaves extends TestHelper {
    private static final String COUNT       = "MATCH (a:V0)-[e:E0]->(b:V0) RETURN count(*) AS c";
    private static final String SUM         = "MATCH (a:V0)-[e:E0]->(b:V0) RETURN sum(1) AS c";
    private static final String CHAIN_COUNT = "MATCH (a:V)-[e:E0]->(b:V) RETURN count(*) AS c";
    private static final String VIEW_HOP    = "GAVExpandAll";

    /** DROP TYPE ... UNSAFE leaves the vertices' edge lists pointing at the dropped edges, by design. */
    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      return false;
    }

    // Regression: #12032
    @ParameterizedTest
    @ValueSource(strings = { "DROP TYPE E1 UNSAFE", "ALTER TYPE E1 SUPERTYPE -E0" })
    void theCountAnsweredFromTheViewLeavesOutTheEdgesOfASubTypeThatLeft(final String change) {
      final GraphAnalyticalView view = overlayWithHoles();
      database.query("opencypher", "MATCH (a:W)-[e:E0]->(b:W) RETURN count(*) AS c").close();
      assertThat(cypherPlan(COUNT)).contains(VIEW_HOP);
      assertThat(count(COUNT)).isEqualTo(1L);

      database.command("sql", change).close();

      // count(@rid), not count(*): the record scan is the reference, count(*) reads a counter
      assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).isZero();
      assertThat(sumOfOnes(SUM)).isZero();
      assertThat(count(COUNT)).isZero();

      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isZero();
      assertThat(count(COUNT)).isZero();
    }

    // Regression: #12032
    @Test
    void aRenumberedViewKeptWithTheSnapshotFollowsTheSubTypesOfTheTypeAsked() {
      final GraphAnalyticalView view = overlayWithHoles();
      final GraphAnalyticalView.Pinned pinned = view.pinned();
      final GraphTraversalProvider dense = DenseNodeIdProvider.wrap(pinned);
      assertThat(dense).as("a deleted vertex leaves a hole: the ids are renumbered").isInstanceOf(DenseNodeIdProvider.class);
      assertThat(entries(dense.getNeighborView(Vertex.DIRECTION.OUT, "E0"))).isEqualTo(1);

      // NO COMMIT: THE SNAPSHOT, AND THE RENUMBERING KEPT WITH IT, STAY
      database.command("sql", "DROP TYPE E1 UNSAFE").close();
      final GraphTraversalProvider again = DenseNodeIdProvider.wrap(pinned);
      assertThat(again).isSameAs(dense);
      assertThat(entries(pinned.getNeighborView(Vertex.DIRECTION.OUT, "E0"))).isZero();
      assertThat(entries(again.getNeighborView(Vertex.DIRECTION.OUT, "E0"))).isZero();
    }

    // Regression: #12032
    /**
     * What a renumbered view is kept on: the names resolve to the same slices before and after a type is detached and attached
     * again, so resolving them twice cannot tell that a view was built across those two changes. The generation of the types can.
     */
    @Test
    void theTypesGenerationMovesForATypeDetachedAndAttachedAgain() {
      final GraphAnalyticalView view = overlayWithHoles();
      final GraphAnalyticalView.Pinned pinned = view.pinned();
      final GraphTraversalProvider dense = DenseNodeIdProvider.wrap(pinned);
      assertThat(dense).isInstanceOf(DenseNodeIdProvider.class);
      final long before = dense.getTypesGeneration();
      assertThat(pinned.getTypesGeneration()).as("the renumbering answers what the view it wraps answers").isEqualTo(before);
      assertThat(dense.resolveEdgeTypes("E0")).containsExactly("E0", "E1");

      database.command("sql", "ALTER TYPE E1 SUPERTYPE -E0").close();
      database.command("sql", "ALTER TYPE E1 SUPERTYPE +E0").close();

      assertThat(dense.resolveEdgeTypes("E0")).as("the same slices as before").containsExactly("E0", "E1");
      assertThat(dense.getTypesGeneration()).as("and a type changed in between").isGreaterThan(before);
    }

    // Regression: #12032
    /**
     * A renumbered view is built from a resolution of the names that the delegate repeats while it builds. A sub-type attached and
     * detached again in that time leaves the names resolving to the same slices, and the view of the wider selection was kept under
     * the narrower key. The changes are made from inside the build, by the delegate the renumbering is put in front of.
     */
    @Test
    void aRenumberedViewBuiltAcrossATypeAttachedAndDetachedAgainIsNotKept() {
      final GraphAnalyticalView view = overlayWithHoles();
      database.command("sql", "ALTER TYPE E1 SUPERTYPE -E0").close();
      final GraphTraversalProvider pinned = view.pinned();
      final boolean[] armed = { true };
      final GraphTraversalProvider delegate = (GraphTraversalProvider) Proxy.newProxyInstance(
          GraphTraversalProvider.class.getClassLoader(), new Class<?>[] { GraphTraversalProvider.class }, (proxy, method, args) -> {
            if ("pinned".equals(method.getName()))
              return proxy;
            final boolean building = armed[0] && "getNeighborView".equals(method.getName());
            if (building) {
              armed[0] = false;
              database.command("sql", "ALTER TYPE E1 SUPERTYPE +E0").close();
            }
            try {
              return method.invoke(pinned, args);
            } catch (final InvocationTargetException e) {
              throw e.getCause();
            } finally {
              if (building)
                database.command("sql", "ALTER TYPE E1 SUPERTYPE -E0").close();
            }
          });
      final GraphTraversalProvider dense = DenseNodeIdProvider.wrap(delegate);
      assertThat(dense).as("a deleted vertex leaves a hole: the ids are renumbered").isInstanceOf(DenseNodeIdProvider.class);
      assertThat(dense.resolveEdgeTypes("E0")).as("E1 is detached").containsExactly("E0");

      // BUILT WHILE E1 IS ATTACHED, THEN DETACHED AGAIN BEFORE THE RENUMBERING DECIDES WHETHER TO KEEP IT
      assertThat(entries(dense.getNeighborView(Vertex.DIRECTION.OUT, "E0"))).as("the view built across the two changes").isEqualTo(1);

      assertThat(dense.resolveEdgeTypes("E0")).as("E1 is detached again").containsExactly("E0");
      assertThat(entries(dense.getNeighborView(Vertex.DIRECTION.OUT, "E0"))).as("a later request is not answered with E1's edge").isZero();
    }

    // Regression: #12032
    @ParameterizedTest
    @CsvSource({ "DROP TYPE E1 UNSAFE, SYNCHRONOUS", "ALTER TYPE E1 SUPERTYPE -E0, SYNCHRONOUS", "DROP TYPE E1 UNSAFE, OFF",
        "ALTER TYPE E1 SUPERTYPE -E0, OFF" })
    void aViewHoldingTheEdgesOfASubTypeThatLeftIsNotServedUntilRebuilt(final String change, final String mode) {
      final GraphAnalyticalView view = edgesOfASubTypeInTheBaseCsr(mode);

      final CountDownLatch gate = new CountDownLatch(1);
      view.setBeforeBuildScanForTest(() -> {
        try {
          gate.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        database.command("sql", change).close();
        assertThat(view.isReady()).as("the CSR still holds E1's edges").isFalse();
        final Result row = schemaRow();
        assertThat(row.<String>getProperty("status")).as("not READY with E1's edges counted").isNotEqualTo("READY");
        assertThat(cypherPlan(CHAIN_COUNT)).doesNotContain(VIEW_HOP);
        assertThat(count(CHAIN_COUNT)).isEqualTo(3L);
      } finally {
        gate.countDown();
        view.setBeforeBuildScanForTest(null);
      }

      if ("OFF".equals(mode)) {
        assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.STALE);
        database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW G").close();
      }
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isEqualTo(3);
      assertThat(schemaRow().<Number>getProperty("edgeCount").intValue()).isEqualTo(3);
      assertThat(cypherPlan(CHAIN_COUNT)).contains(VIEW_HOP);
      assertThat(count(CHAIN_COUNT)).isEqualTo(3L);
      assertThat(sumOfOnes("MATCH (a:V)-[e:E0]->(b:V) RETURN sum(1) AS c")).isEqualTo(3L);
    }

    // Regression: #12032
    /**
     * A DDL statement in an open transaction changes the types at once and saves the schema, which moves its version, at the commit:
     * a verdict "every slice is still covered" taken before it must not be served until then.
     */
    @ParameterizedTest
    @CsvSource({ "ALTER TYPE E1 SUPERTYPE -E0, 3", "DROP TYPE E1 UNSAFE, 3", "ALTER TYPE E1 NAME E1R, 6" })
    void aChangeInsideAnOpenTransactionIsNotAnsweredFromTheVerdictOfBefore(final String change, final long edgesOfE0AndItsSubTypes) {
      final GraphAnalyticalView view = edgesOfASubTypeInTheBaseCsr("SYNCHRONOUS");
      assertThat(view.isReady()).as("every slice is covered: the verdict the change must not be answered from").isTrue();

      database.begin();
      try {
        database.command("sql", change).close();
        assertThat(view.isReady()).as("the CSR holds a slice named E1, which is no longer a type of the view").isFalse();
        assertThat(count(CHAIN_COUNT)).isEqualTo(edgesOfE0AndItsSubTypes);
      } finally {
        database.commit();
      }

      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isEqualTo(edgesOfE0AndItsSubTypes);
      assertThat(count(CHAIN_COUNT)).isEqualTo(edgesOfE0AndItsSubTypes);
    }

    // Regression: #12032
    /**
     * The check that finds a slice left behind hands the change to the build executor, and a REBUILD of an OFF view can publish
     * before that task runs: it must not mark the snapshot the rebuild published STALE, which would take a repaired view out of
     * service until the next rebuild.
     */
    @Test
    void aTypeChangeFoundBeforeARebuildDoesNotMarkTheRebuiltViewStale() {
      final GraphAnalyticalView view = edgesOfASubTypeInTheBaseCsr("OFF");
      database.command("sql", "ALTER TYPE E1 SUPERTYPE -E0").close();
      // WHAT THE CHECK THAT FINDS E1'S SLICE HANDS TO THE TASK IT DISPATCHES, TAKEN BEFORE THE REBUILD
      final BooleanSupplier stillNeeded = view.unlessRebuiltSinceNow();
      assertThat(stillNeeded.getAsBoolean()).as("nothing has been rebuilt yet").isTrue();

      database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW G").close();
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(stillNeeded.getAsBoolean()).as("a rebuild has published since").isFalse();

      // THE TASK OF THE CHECK RUNS AFTER THE REBUILD
      view.onTypeChange("a check made before the rebuild", stillNeeded);

      assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
      assertThat(view.isReady()).isTrue();
      assertThat(count(CHAIN_COUNT)).isEqualTo(3L);
    }

    // Regression: #12032
    /**
     * The task of the check is not decided afresh: a type that is attached again by the time it runs may have been written to while
     * it was detached, and nobody of the view heard those edges, so the rebuild that takes them in is still due.
     */
    @Test
    void aTypeChangeFoundIsStillActedOnWhenTheTypeIsAttachedAgainBeforeTheTaskRuns() {
      final GraphAnalyticalView view = edgesOfASubTypeInTheBaseCsr("OFF");
      database.command("sql", "ALTER TYPE E1 SUPERTYPE -E0").close();
      final BooleanSupplier stillNeeded = view.unlessRebuiltSinceNow();
      write("CREATE EDGE E1 FROM (SELECT FROM V WHERE i = 0) TO (SELECT FROM V WHERE i = 3)");
      database.command("sql", "ALTER TYPE E1 SUPERTYPE +E0").close();

      view.onTypeChange("a check made while E1 was detached", stillNeeded);

      assertThat(view.getStatus()).as("the view is not served as complete").isEqualTo(GraphAnalyticalView.Status.STALE);
      database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW G").close();
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isEqualTo(7);
      assertThat(count(CHAIN_COUNT)).isEqualTo(7L);
    }

    /** E0 and its sub-type E1, 3 edges each, in the base CSR of a view over E0 (the table 2 of the issue). */
    private GraphAnalyticalView edgesOfASubTypeInTheBaseCsr(final String mode) {
      database.command("sql", "CREATE VERTEX TYPE V").close();
      database.command("sql", "CREATE EDGE TYPE E0").close();
      database.command("sql", "CREATE EDGE TYPE E1 EXTENDS E0").close();
      for (int i = 0; i < 4; i++)
        write("INSERT INTO V SET i = " + i);
      for (int i = 0; i < 3; i++) {
        write("CREATE EDGE E0 FROM (SELECT FROM V WHERE i = " + i + ") TO (SELECT FROM V WHERE i = " + (i + 1) + ")");
        write("CREATE EDGE E1 FROM (SELECT FROM V WHERE i = " + (i + 1) + ") TO (SELECT FROM V WHERE i = " + i + ")");
      }
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G VERTEX TYPES (V) EDGE TYPES (E0) UPDATE MODE " + mode).close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.getEdgeCount()).isEqualTo(6);
      return view;
    }

    /**
     * The issue's minimized trace: an E1 edge only the overlay holds, and a vertex inserted and deleted, which leaves a hole in the
     * view's ids so the count reads the renumbered views kept with the snapshot.
     */
    private GraphAnalyticalView overlayWithHoles() {
      for (final String statement : new String[] { "CREATE VERTEX TYPE V0", "CREATE VERTEX TYPE V1 EXTENDS V0",
          "CREATE VERTEX TYPE V3 EXTENDS V0", "CREATE VERTEX TYPE W", "CREATE EDGE TYPE E0", "CREATE EDGE TYPE E1 EXTENDS E0" })
        database.command("sql", statement).close();
      write("INSERT INTO V1 SET uid = 'a'");
      write("INSERT INTO V0 SET uid = 'b'");
      write("INSERT INTO W SET uid = 'w'");
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G0 VERTEX TYPES (V0, W) EDGE TYPES (E0) UPDATE MODE SYNCHRONOUS").close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G0");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      write("CREATE EDGE E1 FROM (SELECT FROM V1 WHERE uid = 'a') TO (SELECT FROM V0 WHERE uid = 'b')");
      write("INSERT INTO V3 SET uid = 'c'");
      write("DELETE VERTEX FROM V3 WHERE uid = 'c'");
      return view;
    }

    /** One statement in its own transaction, committed before the next: what the view hears one commit at a time. */
    private void write(final String statement) {
      database.transaction(() -> database.command("sql", statement).close());
    }

    private static int entries(final NeighborView view) {
      if (view == null)
        return 0;
      int entries = 0;
      for (int v = 0; v < view.nodeCount(); v++)
        entries += view.degree(v);
      return entries;
    }

    private Result schemaRow() {
      try (final ResultSet rs = database.query("sql", "SELECT FROM schema:graphAnalyticalViews")) {
        return rs.next();
      }
    }

    /** A {@code count(*)}: a number, zero included, never null. */
    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        assertThat(n).as("count(*) answers a number: " + cypher).isNotNull();
        return n.longValue();
      }
    }

    /** A {@code sum(1)}, which is null over no row at all. */
    private long sumOfOnes(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        return n == null ? 0L : n.longValue();
      }
    }

    private long sqlCount(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private String cypherPlan(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression for #12039: with a Graph Analytical View over {@code E0}, renaming an edge sub-type {@code F} of {@code E0}
   * ({@code ALTER TYPE F NAME FR}) left the view's slice of F's edges under the old name, so SQL {@code out('FR')} and Cypher
   * {@code ()-[:FR]->()} served by the view found none of them until a restart. The view definition names only {@code E0}, so the
   * rename never reached it; the view now finds the slice of a type that is gone and rebuilds before it serves again.
   */
  @Nested
  class GavRenamedEdgeSubType extends TestHelper {

    // Regression: #12039
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void aRenamedEdgeSubTypeIsWalkedByItsNewName(final boolean joinedAfterTheBuild) {
      database.command("sql", "CREATE VERTEX TYPE V").close();
      database.command("sql", "CREATE EDGE TYPE E0").close();
      database.command("sql", "CREATE EDGE TYPE F" + (joinedAfterTheBuild ? "" : " EXTENDS E0")).close();
      for (int i = 0; i < 4; i++)
        write("INSERT INTO V SET i = " + i);
      for (int i = 0; i < 3; i++) {
        write("CREATE EDGE E0 FROM (SELECT FROM V WHERE i = " + i + ") TO (SELECT FROM V WHERE i = " + (i + 1) + ")");
        write("CREATE EDGE F FROM (SELECT FROM V WHERE i = " + (i + 1) + ") TO (SELECT FROM V WHERE i = " + i + ")");
      }
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G VERTEX TYPES (V) EDGE TYPES (E0) UPDATE MODE SYNCHRONOUS").close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      if (joinedAfterTheBuild) {
        // THE READ FINDS F JOINED WITH EDGES THE CSR DOES NOT HOLD, AND THE REBUILD SCANS F INTO ITS OWN SLICE
        database.command("sql", "ALTER TYPE F SUPERTYPE +E0").close();
        database.query("opencypher", "MATCH ()-[e:E0]->() RETURN count(*) AS c").close();
        awaitServed(view);
      }
      assertThat(walkedOut("F")).isEqualTo(3L);

      // THE REBUILD THE RENAME STARTS IS HELD AT ITS SCAN: THE VIEW STILL HOLDS THE SLICE UNDER THE OLD NAME, AND IS ASKED WITH IT
      final CountDownLatch gate = new CountDownLatch(1);
      view.setBeforeBuildScanForTest(() -> {
        try {
          gate.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        database.command("sql", "ALTER TYPE F NAME FR").close();

        assertThat(view.isReady()).as("the CSR holds F's edges under a name that is no longer a type").isFalse();
        assertThat(walkedOut("FR")).isEqualTo(3L);
        assertThat(count("MATCH ()-[e:FR]->() RETURN count(*) AS c")).isEqualTo(3L);
        assertThat(sumOfOnes("MATCH ()-[e:FR]->() RETURN sum(1) AS c")).isEqualTo(3L);
      } finally {
        gate.countDown();
        view.setBeforeBuildScanForTest(null);
      }

      awaitServed(view);
      assertThat(walkedOut("FR")).isEqualTo(3L);
      try (final ResultSet rs = database.query("sql", "SELECT out('FR') AS o FROM V")) {
        while (rs.hasNext())
          rs.next();
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("CSR-accelerated via Graph Analytical View");
      }
      assertThat(count("MATCH (a:V)-[e:FR]->(b:V) RETURN count(*) AS c")).isEqualTo(3L);
      assertThat(count("MATCH (a:V)-[e:E0]->(b:V) RETURN count(*) AS c")).isEqualTo(6L);
    }

    private static void awaitServed(final GraphAnalyticalView view) {
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
    }

    private void write(final String statement) {
      database.transaction(() -> database.command("sql", statement).close());
    }

    private long walkedOut(final String edgeType) {
      long walked = 0;
      try (final ResultSet rs = database.query("sql", "SELECT out('" + edgeType + "') AS o FROM V")) {
        while (rs.hasNext()) {
          final Iterable<?> out = rs.next().getProperty("o");
          if (out != null)
            for (final Object ignored : out)
              ++walked;
        }
      }
      return walked;
    }

    /** A {@code count(*)}: a number, zero included, never null. */
    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        assertThat(n).as("count(*) answers a number: " + cypher).isNotNull();
        return n.longValue();
      }
    }

    /** A {@code sum(1)}, which is null over no row at all. */
    private long sumOfOnes(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        return n == null ? 0L : n.longValue();
      }
    }
  }

  /**
   * Regression for #12507: a Graph Analytical View keeps one CSR slice per concrete edge type, keyed by the type's NAME, and the check
   * of #12032 and #12039 asked only whether a type of that name is still an edge type the view covers. Two DDL statements with no read
   * of the view between them can leave a type of the same name behind that is not the one the slice was scanned from: a type dropped
   * and created again, a rename swap. And a type detached from the listed type, written to and attached again was taken as joined by
   * its name alone, though nobody of the view heard the edge written while it was detached. The view stayed READY and answered from
   * the old slice. A slice is now identified by the buckets of its type, which survive a rename and do not survive a drop.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class GavEdgeSliceIdentity extends TestHelper {
    private static final String E0_COUNT = "MATCH (a:V)-[e:E0]->(b:V) RETURN count(*) AS c";
    private static final String VIEW_HOP = "GAVExpandAll";

    /** DROP TYPE ... UNSAFE leaves the vertices' edge lists pointing at the dropped edges, by design. */
    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      return false;
    }

    // Regression: #12507
    @ParameterizedTest
    @ValueSource(strings = { "SYNCHRONOUS", "OFF" })
    void aTypeDroppedAndCreatedAgainUnderTheSameNameIsNotServedFromTheOldSlice(final String mode) {
      final GraphAnalyticalView view = viewOverTheFamily(mode, false);
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        // BACK TO BACK: NO READ OF THE VIEW BETWEEN THE TWO
        database.command("sql", "DROP TYPE F UNSAFE").close();
        database.command("sql", "CREATE EDGE TYPE F EXTENDS E0").close();

        assertThat(view.isReady()).as("the CSR holds the edges of the F that was dropped").isFalse();
        assertThat(count(E0_COUNT)).as("the edges of the old F are gone").isEqualTo(3L);
        assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      rebuildIfOff(view, mode);
      assertServedWith(view, 3);
      assertThat(walkedOut("F")).isZero();
    }

    // Regression: #12507
    @ParameterizedTest
    @ValueSource(strings = { "SYNCHRONOUS", "OFF" })
    void aRenameSwapIsNotServedFromTheOldSlices(final String mode) {
      final GraphAnalyticalView view = viewOverTheFamily(mode, true);
      assertThat(walkedOut("F")).isEqualTo(3L);

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        // BACK TO BACK: F's edges move to F_old, and the empty G is the F of the schema from now on
        database.command("sql", "ALTER TYPE F NAME F_old").close();
        database.command("sql", "ALTER TYPE G NAME F").close();

        assertThat(view.isReady()).as("the CSR holds the edges of the old F under the name F").isFalse();
        assertThat(walkedOut("F_old")).isEqualTo(3L);
        assertThat(walkedOut("F")).isZero();
        assertThat(count("MATCH ()-[e:F_old]->() RETURN count(*) AS c")).isEqualTo(3L);
        assertThat(count("MATCH ()-[e:F]->() RETURN count(*) AS c")).isZero();
        assertThat(count(E0_COUNT)).isEqualTo(6L);
      } finally {
        release(view, gate);
      }

      rebuildIfOff(view, mode);
      assertServedWith(view, 6);
      assertThat(walkedOut("F_old")).isEqualTo(3L);
      assertThat(walkedOut("F")).isZero();
      assertThat(count("MATCH ()-[e:F_old]->() RETURN count(*) AS c")).isEqualTo(3L);
      assertThat(count("MATCH ()-[e:F]->() RETURN count(*) AS c")).isZero();
    }

    // Regression: #12507
    @ParameterizedTest
    @ValueSource(strings = { "SYNCHRONOUS", "OFF" })
    void aTypeDetachedWrittenToAndAttachedAgainIsNotServedWithoutThatEdge(final String mode) {
      final GraphAnalyticalView view = viewOverTheFamily(mode, false);
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "ALTER TYPE F SUPERTYPE -E0").close();
        write("CREATE EDGE F FROM (SELECT FROM V WHERE i = 0) TO (SELECT FROM V WHERE i = 3)");
        database.command("sql", "ALTER TYPE F SUPERTYPE +E0").close();

        assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).as("the reference: the record scan").isEqualTo(7L);
        assertThat(view.isReady()).as("an edge of F was written while nobody of the view was listening").isFalse();
        assertThat(count(E0_COUNT)).isEqualTo(7L);
      } finally {
        release(view, gate);
      }

      rebuildIfOff(view, mode);
      assertServedWith(view, 7);
      assertThat(walkedOut("F")).isEqualTo(4L);
    }

    // Regression: #12507
    /** The same with a lightweight edge, which has no record and reaches the view through the edge-write listener. */
    @Test
    void aLightweightEdgeWrittenWhileTheTypeWasDetachedIsNotMissed() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS", false);
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "ALTER TYPE F SUPERTYPE -E0").close();
        database.transaction(() -> {
          final Vertex from = database.query("sql", "SELECT FROM V WHERE i = 0").next().getVertex().get();
          final Vertex to = database.query("sql", "SELECT FROM V WHERE i = 2").next().getVertex().get();
          from.newLightEdge("F", to);
        });
        database.command("sql", "ALTER TYPE F SUPERTYPE +E0").close();

        assertThat(view.isReady()).as("an edge of F was written while nobody of the view was listening").isFalse();
        assertThat(count(E0_COUNT)).isEqualTo(7L);
      } finally {
        release(view, gate);
      }
      // NO RECORD STANDS FOR A LIGHTWEIGHT EDGE: THE RECORD SCAN CANNOT COUNT IT
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isEqualTo(7);
      assertThat(count(E0_COUNT)).isEqualTo(7L);
      assertThat(cypherPlan(E0_COUNT)).contains(VIEW_HOP);
    }

    // Regression: #12507
    /** What the rule must not cost: a type detached and attached again, or given a bucket, holds what the view holds. */
    @Test
    void aTypeDetachedAndAttachedAgainWithNoWriteDoesNotRebuildTheView() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS", false);
      final Object base = view.pinned().snapshot().csrPerType;

      database.command("sql", "ALTER TYPE F SUPERTYPE -E0").close();
      database.command("sql", "ALTER TYPE F SUPERTYPE +E0").close();

      assertThat(view.isReady()).as("nothing was written while F was detached").isTrue();
      assertThat(count(E0_COUNT)).isEqualTo(6L);
      assertThat(cypherPlan(E0_COUNT)).contains(VIEW_HOP);
      assertThat(view.pinned().snapshot().csrPerType).as("no rebuild").isSameAs(base);
    }

    // Regression: #12507
    @Test
    void aTypeGivenAnotherBucketKeepsItsSliceAndDoesNotRebuildTheView() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS", false);
      final Object base = view.pinned().snapshot().csrPerType;

      database.command("sql", "CREATE BUCKET F_extra").close();
      database.command("sql", "ALTER TYPE F BUCKET +F_extra").close();

      assertThat(view.isReady()).as("F owns every bucket its slice was scanned from").isTrue();
      assertThat(count(E0_COUNT)).isEqualTo(6L);
      assertThat(view.pinned().snapshot().csrPerType).as("no rebuild").isSameAs(base);

      // AN EDGE OF THE NEW BUCKET IS HEARD LIKE ANY OTHER OF A COVERED TYPE
      write("CREATE EDGE F BUCKET F_extra FROM (SELECT FROM V WHERE i = 0) TO (SELECT FROM V WHERE i = 2)");
      assertThat(view.isReady()).isTrue();
      assertThat(count(E0_COUNT)).isEqualTo(7L);
      assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).isEqualTo(7L);
    }

    // Regression: #12507
    /** The slice of a type created after the build lives only in the overlay, and is identified by the buckets of its edges. */
    @Test
    void anOverlayOnlySliceOfATypeDroppedAndCreatedAgainIsNotServed() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS", false);
      database.command("sql", "CREATE EDGE TYPE H EXTENDS E0").close();
      write("CREATE EDGE H FROM (SELECT FROM V WHERE i = 0) TO (SELECT FROM V WHERE i = 3)");
      write("CREATE EDGE H FROM (SELECT FROM V WHERE i = 1) TO (SELECT FROM V WHERE i = 3)");
      assertThat(count(E0_COUNT)).as("the overlay holds the edges of H").isEqualTo(8L);
      assertThat(view.isReady()).isTrue();

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE H UNSAFE").close();
        database.command("sql", "CREATE EDGE TYPE H EXTENDS E0").close();

        assertThat(view.isReady()).as("the overlay holds the edges of the H that was dropped").isFalse();
        assertThat(count(E0_COUNT)).isEqualTo(6L);
      } finally {
        release(view, gate);
      }

      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(count(E0_COUNT)).isEqualTo(6L);
      assertThat(view.getEdgeCount()).isEqualTo(6);
    }

    // Regression: #12507
    /** What a slice is made of: the buckets its type owned when the scan read it, and still the same after a restore from disk. */
    @Test
    void theSnapshotRecordsTheBucketsEachSliceWasScannedFrom() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS", true);
      final GraphAnalyticalView.Snapshot built = view.pinned().snapshot();
      assertThat(built.edgeTypeBuckets).as("every concrete edge type of the family, empty ones too").containsOnlyKeys("E0", "F", "G");
      for (final String type : new String[] { "E0", "F", "G" })
        assertThat(boxed(built.edgeTypeBuckets.get(type))).as("the buckets of " + type).containsExactlyInAnyOrderElementsOf(bucketsOf(type));
      for (final int bucket : built.edgeTypeBuckets.get("F"))
        assertThat(bucketsOf("E0")).as("a sub-type owns buckets of its own").doesNotContain(bucket);

      reopenDatabase();
      final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(restored.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(restored.isRestoredFromPersistedCsr()).as("restored, not rebuilt").isTrue();
      final GraphAnalyticalView.Snapshot snapshot = restored.pinned().snapshot();
      assertThat(snapshot.edgeTypeBuckets).as("the file carries them").containsOnlyKeys("E0", "F", "G");
      for (final String type : new String[] { "E0", "F", "G" })
        assertThat(boxed(snapshot.edgeTypeBuckets.get(type))).as("the buckets of " + type)
            .containsExactlyInAnyOrderElementsOf(bucketsOf(type));
    }

    // Regression: #12507
    /** A view restored from its persisted CSR identifies its slices the same way. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void aViewRestoredFromDiskIsNotServedFromTheSliceOfADroppedType(final boolean queriedBeforeTheChange) {
      final GraphAnalyticalView built = viewOverTheFamily("SYNCHRONOUS", false);
      assertThat(built.isReady()).isTrue();

      reopenDatabase();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view).isNotNull();
      if (queriedBeforeTheChange) {
        assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
        assertThat(view.isRestoredFromPersistedCsr()).as("restored, not rebuilt").isTrue();
      }

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE F UNSAFE").close();
        database.command("sql", "CREATE EDGE TYPE F EXTENDS E0").close();

        assertThat(count(E0_COUNT)).isEqualTo(3L);
        assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 3);
    }

    // Regression: #12507
    @Test
    void aRestoredViewWhoseTypeWasDetachedWrittenToAndAttachedAgainIsNotServedWithoutThatEdge() {
      final GraphAnalyticalView built = viewOverTheFamily("SYNCHRONOUS", false);
      assertThat(built.isReady()).isTrue();

      reopenDatabase();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.isRestoredFromPersistedCsr()).as("restored, not rebuilt").isTrue();

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "ALTER TYPE F SUPERTYPE -E0").close();
        write("CREATE EDGE F FROM (SELECT FROM V WHERE i = 0) TO (SELECT FROM V WHERE i = 3)");
        database.command("sql", "ALTER TYPE F SUPERTYPE +E0").close();

        assertThat(count(E0_COUNT)).isEqualTo(7L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 7);
    }

    /**
     * V (4 vertices, {@code i = 0..3}), E0 (3 edges {@code i -> i+1}) and F EXTENDS E0 (3 edges {@code i+1 -> i}), under a view over V and
     * E0, which is READY. {@code withEmptySibling} adds G EXTENDS E0, created before the view and empty.
     */
    private GraphAnalyticalView viewOverTheFamily(final String mode, final boolean withEmptySibling) {
      database.command("sql", "CREATE VERTEX TYPE V").close();
      database.command("sql", "CREATE EDGE TYPE E0").close();
      database.command("sql", "CREATE EDGE TYPE F EXTENDS E0").close();
      if (withEmptySibling)
        database.command("sql", "CREATE EDGE TYPE G EXTENDS E0").close();
      for (int i = 0; i < 4; i++)
        write("INSERT INTO V SET i = " + i);
      for (int i = 0; i < 3; i++) {
        write("CREATE EDGE E0 FROM (SELECT FROM V WHERE i = " + i + ") TO (SELECT FROM V WHERE i = " + (i + 1) + ")");
        write("CREATE EDGE F FROM (SELECT FROM V WHERE i = " + (i + 1) + ") TO (SELECT FROM V WHERE i = " + i + ")");
      }
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW GV VERTEX TYPES (V) EDGE TYPES (E0) UPDATE MODE " + mode).close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.isReady()).isTrue();
      assertThat(view.getEdgeCount()).isEqualTo(6);
      return view;
    }

    /** The rebuild the change starts is held at its scan: what the view answers until then is what the old CSR says, or the record path. */
    private static CountDownLatch holdTheRebuild(final GraphAnalyticalView view) {
      final CountDownLatch gate = new CountDownLatch(1);
      view.setBeforeBuildScanForTest(() -> {
        try {
          gate.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      return gate;
    }

    private static void release(final GraphAnalyticalView view, final CountDownLatch gate) {
      gate.countDown();
      view.setBeforeBuildScanForTest(null);
    }

    private void rebuildIfOff(final GraphAnalyticalView view, final String mode) {
      if ("OFF".equals(mode)) {
        // THE CHECK HANDS THE CHANGE TO THE BUILD EXECUTOR, WHICH MARKS THE VIEW STALE WHEN IT RUNS
        Awaitility.await("the view turns STALE").atMost(30, TimeUnit.SECONDS)
            .until(() -> view.getStatus() == GraphAnalyticalView.Status.STALE);
        database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW GV").close();
      }
    }

    /** READY again, with the edges of the types as they are, and the Cypher hop answered by the view. */
    private void assertServedWith(final GraphAnalyticalView view, final long edges) {
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getEdgeCount()).isEqualTo((int) edges);
      assertThat(count(E0_COUNT)).isEqualTo(edges);
      assertThat(sqlCount("SELECT count(@rid) AS c FROM E0")).isEqualTo(edges);
      assertThat(cypherPlan(E0_COUNT)).contains(VIEW_HOP);
    }

    private static List<Integer> boxed(final int[] ids) {
      return Arrays.stream(ids).boxed().toList();
    }

    private List<Integer> bucketsOf(final String type) {
      return database.getSchema().getType(type).getBucketIds(false);
    }

    /** One statement in its own transaction, committed before the next: what the view hears one commit at a time. */
    private void write(final String statement) {
      database.transaction(() -> database.command("sql", statement).close());
    }

    private long walkedOut(final String edgeType) {
      long walked = 0;
      try (final ResultSet rs = database.query("sql", "SELECT out('" + edgeType + "') AS o FROM V")) {
        while (rs.hasNext()) {
          final Iterable<?> out = rs.next().getProperty("o");
          if (out != null)
            for (final Object ignored : out)
              ++walked;
        }
      }
      return walked;
    }

    /** A {@code count(*)}: a number, zero included, never null. */
    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        assertThat(n).as("count(*) answers a number: " + cypher).isNotNull();
        return n.longValue();
      }
    }

    private long sqlCount(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private String cypherPlan(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression for #12549: the vertex-side sibling of #12032. A Graph Analytical View over a vertex type holds the vertices of its
   * sub-types in its node mapping, and nothing asked whether the types those buckets were scanned from still exist: the coverage checks
   * range over the CURRENT schema, where a type removed with {@code DROP TYPE ... UNSAFE} no longer appears. The view stayed READY and
   * every whole-graph procedure it serves ({@code algo.wcc} here) counted the vertices of the dropped type, until a restart. The node
   * buckets of the snapshot are now checked against the schema the way its edge slices are.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class GavVertexSubTypeLeaves extends TestHelper {
    private static final String WCC_ROWS = "CALL algo.wcc() YIELD componentId RETURN count(*) AS c";

    /** DROP TYPE ... UNSAFE leaves the edges pointing at the dropped vertices, by design. */
    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      return false;
    }

    // Regression: #12549
    @ParameterizedTest
    @ValueSource(strings = { "SYNCHRONOUS", "OFF" })
    void aDroppedVertexSubTypeIsNotServedFromTheView(final String mode) {
      final GraphAnalyticalView view = viewOverTheFamily(mode);
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE W UNSAFE").close();

        assertThat(sqlCount("SELECT count(@rid) AS c FROM V0")).as("the reference: the record scan").isEqualTo(3L);
        assertThat(view.isReady()).as("the CSR holds the vertices of the dropped W").isFalse();
        assertThat(count(WCC_ROWS)).as("one row per vertex that is left").isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      rebuildIfOff(view, mode);
      assertServedWith(view, 3);
    }

    // Regression: #12549
    @ParameterizedTest
    @ValueSource(strings = { "SYNCHRONOUS", "OFF" })
    void aVertexSubTypeDroppedAndCreatedAgainUnderTheSameNameIsNotServedFromTheOldBucket(final String mode) {
      final GraphAnalyticalView view = viewOverTheFamily(mode);
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        // BACK TO BACK: NO READ OF THE VIEW BETWEEN THE TWO
        database.command("sql", "DROP TYPE W UNSAFE").close();
        database.command("sql", "CREATE VERTEX TYPE W EXTENDS V0").close();

        assertThat(view.isReady()).as("the CSR holds the vertices of the W that was dropped").isFalse();
        assertThat(count(WCC_ROWS)).isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      rebuildIfOff(view, mode);
      assertServedWith(view, 3);
    }

    // Regression: #12549
    /** A sub-type renamed keeps its vertices, but not under the name the view holds its bucket by. */
    @Test
    void aRenamedVertexSubTypeIsServedUnderItsNewName() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS");
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "ALTER TYPE W NAME WR").close();

        assertThat(view.isReady()).as("the CSR holds the vertices of WR under the name W").isFalse();
        assertThat(count(WCC_ROWS)).isEqualTo(5L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 5);
      assertThat(view.pinned().snapshot().nodeMapping.getTypeName(view.pinned().snapshot().nodeMapping.getGlobalId(firstOf("WR"))))
          .isEqualTo("WR");
    }

    // Regression: #12549
    /** A sub-type detached from the listed type: its vertices leave the view, whose type no longer covers them. */
    @Test
    void aDetachedVertexSubTypeIsNotServedFromTheView() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS");
      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "ALTER TYPE W SUPERTYPE -V0").close();

        assertThat(view.isReady()).as("the CSR holds the vertices of W, which V0 no longer covers").isFalse();
      } finally {
        release(view, gate);
      }

      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getNodeCount()).as("the view holds V0 alone").isEqualTo(3);
      assertThat(sqlCount("SELECT count(@rid) AS c FROM V0")).isEqualTo(3L);
      // W HOLDS VERTICES THE VIEW DOES NOT: THE WHOLE-GRAPH PROCEDURE TAKES THE RECORD PATH AND COUNTS THEM
      assertThat(view.coversVertexType(null)).isFalse();
      assertThat(count(WCC_ROWS)).isEqualTo(5L);
    }

    // Regression: #12549
    /** The vertices of a sub-type created after the build live only in the overlay, and leave with it as well. */
    @Test
    void anOverlayOnlyVertexSubTypeThatIsDroppedIsNotServed() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS");
      database.command("sql", "CREATE VERTEX TYPE X EXTENDS V0").close();
      write("INSERT INTO X SET name = 'x0'");
      write("INSERT INTO X SET name = 'x1'");
      assertThat(view.isReady()).isTrue();
      assertThat(view.getNodeCount()).as("the overlay holds the vertices of X").isEqualTo(7);
      assertThat(count(WCC_ROWS)).isEqualTo(7L);

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE X UNSAFE").close();

        assertThat(view.isReady()).as("the overlay holds the vertices of the dropped X").isFalse();
        assertThat(count(WCC_ROWS)).isEqualTo(5L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 5);
    }

    // Regression: #12549
    /** A view built over every vertex type holds the vertices of a dropped type just the same. */
    @Test
    void aViewOverEveryVertexTypeIsNotServedFromTheBucketOfADroppedType() {
      database.command("sql", "CREATE VERTEX TYPE V0").close();
      database.command("sql", "CREATE VERTEX TYPE W").close();
      database.command("sql", "CREATE EDGE TYPE E0").close();
      for (int i = 0; i < 3; i++)
        write("INSERT INTO V0 SET name = 'v" + i + "'");
      for (int i = 0; i < 2; i++)
        write("INSERT INTO W SET name = 'w" + i + "'");
      write("CREATE EDGE E0 FROM (SELECT FROM V0 WHERE name = 'v0') TO (SELECT FROM W WHERE name = 'w0')");
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW GV EDGE TYPES (E0) UPDATE MODE SYNCHRONOUS").close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.getNodeCount()).isEqualTo(5);
      assertThat(count(WCC_ROWS)).isEqualTo(5L);

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE W UNSAFE").close();

        assertThat(view.isReady()).as("the CSR holds the vertices of the dropped W").isFalse();
        assertThat(count(WCC_ROWS)).isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 3);
    }

    // Regression: #12549
    /** A view restored from its persisted CSR checks its node buckets the same way. */
    @Test
    void aViewRestoredFromDiskIsNotServedFromTheBucketOfADroppedVertexType() {
      final GraphAnalyticalView built = viewOverTheFamily("SYNCHRONOUS");
      assertThat(built.isReady()).isTrue();

      reopenDatabase();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.isRestoredFromPersistedCsr()).as("restored, not rebuilt").isTrue();

      final CountDownLatch gate = holdTheRebuild(view);
      try {
        database.command("sql", "DROP TYPE W UNSAFE").close();

        assertThat(view.isReady()).isFalse();
        assertThat(count(WCC_ROWS)).isEqualTo(3L);
      } finally {
        release(view, gate);
      }

      assertServedWith(view, 3);
    }

    // Regression: #12549
    /** What the rule must not cost: a schema change that leaves every node bucket with its type does not rebuild the view. */
    @Test
    void aSchemaChangeThatKeepsEveryNodeBucketDoesNotRebuildTheView() {
      final GraphAnalyticalView view = viewOverTheFamily("SYNCHRONOUS");
      final Object base = view.pinned().snapshot().nodeMapping;

      database.command("sql", "CREATE VERTEX TYPE Unrelated").close();
      database.command("sql", "CREATE BUCKET W_extra").close();
      database.command("sql", "ALTER TYPE W BUCKET +W_extra").close();
      database.command("sql", "CREATE PROPERTY V0.name STRING").close();

      assertThat(view.isReady()).as("every node bucket is still of the type it was scanned from").isTrue();
      assertThat(count(WCC_ROWS)).isEqualTo(5L);
      assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
      assertThat(view.pinned().snapshot().nodeMapping).as("no rebuild").isSameAs(base);
    }

    /**
     * V0 (3 vertices) and W EXTENDS V0 (2 vertices), E0 edges {@code v0 -> v1} and {@code v1 -> w0}, under a view over V0 and E0 that is
     * READY and holds the 5 vertices.
     */
    private GraphAnalyticalView viewOverTheFamily(final String mode) {
      database.command("sql", "CREATE VERTEX TYPE V0").close();
      database.command("sql", "CREATE VERTEX TYPE W EXTENDS V0").close();
      database.command("sql", "CREATE EDGE TYPE E0").close();
      for (int i = 0; i < 3; i++)
        write("INSERT INTO V0 SET name = 'v" + i + "'");
      for (int i = 0; i < 2; i++)
        write("INSERT INTO W SET name = 'w" + i + "'");
      write("CREATE EDGE E0 FROM (SELECT FROM V0 WHERE name = 'v0') TO (SELECT FROM V0 WHERE name = 'v1')");
      write("CREATE EDGE E0 FROM (SELECT FROM V0 WHERE name = 'v1') TO (SELECT FROM W WHERE name = 'w0')");
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW GV VERTEX TYPES (V0) EDGE TYPES (E0) UPDATE MODE " + mode).close();
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "GV");
      assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
      assertThat(view.isReady()).isTrue();
      assertThat(view.getNodeCount()).isEqualTo(5);
      assertThat(count(WCC_ROWS)).isEqualTo(5L);
      return view;
    }

    /** The rebuild the change starts is held at its scan: what the view answers until then is the record path. */
    private static CountDownLatch holdTheRebuild(final GraphAnalyticalView view) {
      final CountDownLatch gate = new CountDownLatch(1);
      view.setBeforeBuildScanForTest(() -> {
        try {
          gate.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      return gate;
    }

    private static void release(final GraphAnalyticalView view, final CountDownLatch gate) {
      gate.countDown();
      view.setBeforeBuildScanForTest(null);
    }

    private void rebuildIfOff(final GraphAnalyticalView view, final String mode) {
      if ("OFF".equals(mode)) {
        // THE CHECK HANDS THE CHANGE TO THE BUILD EXECUTOR, WHICH MARKS THE VIEW STALE WHEN IT RUNS
        Awaitility.await("the view turns STALE").atMost(30, TimeUnit.SECONDS)
            .until(() -> view.getStatus() == GraphAnalyticalView.Status.STALE);
        database.command("sql", "REBUILD GRAPH ANALYTICAL VIEW GV").close();
      }
    }

    /** READY again, with the vertices of the types as they are, and offered to the whole-graph procedures. */
    private void assertServedWith(final GraphAnalyticalView view, final int vertices) {
      Awaitility.await("the rebuild").atMost(30, TimeUnit.SECONDS).until(() -> view.awaitReady(1, TimeUnit.SECONDS) && view.isReady());
      assertThat(view.getNodeCount()).isEqualTo(vertices);
      assertThat(view.coversVertexType(null)).as("the view covers every vertex").isTrue();
      assertThat(count(WCC_ROWS)).isEqualTo(vertices);
      assertThat(sqlCount("SELECT count(@rid) AS c FROM V0")).isEqualTo(vertices);
    }

    private RID firstOf(final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " LIMIT 1")) {
        return rs.next().getIdentity().get();
      }
    }

    /** One statement in its own transaction, committed before the next: what the view hears one commit at a time. */
    private void write(final String statement) {
      database.transaction(() -> database.command("sql", statement).close());
    }

    private long count(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        final Number n = rs.next().getProperty("c");
        assertThat(n).as("count(*) answers a number: " + cypher).isNotNull();
        return n.longValue();
      }
    }

    private long sqlCount(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }
}
