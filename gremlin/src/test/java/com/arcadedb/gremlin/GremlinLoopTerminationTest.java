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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.branch.RepeatStep;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalHelper;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalMetrics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A terminate and the time limit of the statement (arcadedb.command.timeout, the readTimeout of the groups) reach every pass of a
 * {@code repeat()} loop, whatever the loop does: the body of every {@code repeat()} checks the statement it runs for.
 * <p>
 * Every loop here that is meant to be stopped is given a condition that never holds, or a count of passes it cannot get through while
 * the test waits: TinkerPop counts the passes of a loop in an int, so that count is in the billions (alone, or as the product of nested
 * ones). A smaller one is met, and the loop ends on its own. The hang detector is the bounded wait for the thread to end, never a
 * latency bound.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinLoopTerminationTest {
  private static final String PATH               = "target/databases/GremlinLoopTerminationTest";
  private static final String ENDLESS            = "g.inject(1).repeat(__.identity()).times(2000000000).count()";
  private static final String ENDLESS_OVER_EDGES =
      "g.V().hasLabel('Spin').has('name', 'x').repeat(__.out('Loops')).times(2000000000).count()";
  private static final long   HANG_DETECTOR      = 60_000L;

  private final RunningQueryRegistry registry = new RunningQueryRegistry();

  private DatabaseFactory factory;
  private Database        database;
  private ArcadeGraph     graph;

  @BeforeEach
  void setUp() {
    // A SECURITY MANAGER, OR THE DATABASE READS NO QUOTA FROM THE CURRENT USER AT ALL
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();

    database = factory.create();
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
    database.getSchema().createVertexType("Spin");
    database.getSchema().createEdgeType("Loops");
    database.transaction(() -> {
      final var a = database.newVertex("Person").set("name", "a").save();
      final var b = database.newVertex("Person").set("name", "b").save();
      final var c = database.newVertex("Person").set("name", "c").save();
      a.newEdge("Knows", b);
      b.newEdge("Knows", c);
      // A CYCLE, SO A LOOP THAT READS ITS EDGES NEVER RUNS OUT OF TRAVERSERS
      final var x = database.newVertex("Spin").set("name", "x").save();
      final var y = database.newVertex("Spin").set("name", "y").save();
      x.newEdge("Loops", y);
      y.newEdge("Loops", x);
    });
    graph = ArcadeGraph.openShared(database);
  }

  @AfterEach
  void tearDown() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    graph.close();
    database.drop();
    factory.close();
  }

  @Test
  void aLoopThatReadsNoEdgeStopsWhenTerminated() throws Exception {
    assertStopsWhenTerminated(ENDLESS);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // THE COUNT IS NEVER REACHED, WITH A ROW AT THE END
      "g.inject(1).repeat(__.constant(1)).times(2000000000).count()",
      // THE EXIT CONDITION NEVER HOLDS
      "g.inject(1).repeat(__.identity()).until(__.is(lt(0))).count()",
      "g.inject(1).until(__.is(lt(0))).repeat(__.identity()).count()",
      // AN EAGER TERMINAL STEP RUNS THE LOOP WHILE THE STATEMENT IS EVALUATED, AND ANSWERS NO ROW
      "g.inject(1).repeat(__.identity()).times(2000000000).iterate()",
      // THE LOOP IS ONE BRANCH OF A STEP THAT NEVER ASKS FOR ITS ROWS
      "g.inject(1).sideEffect(__.repeat(__.identity()).times(2000000000)).count()",
      "g.inject(1).coalesce(__.repeat(__.identity()).times(2000000000), __.constant(2))",
      "g.inject(1).local(__.repeat(__.identity()).times(2000000000)).count()",
      "g.inject(1).union(__.repeat(__.identity()).times(2000000000), __.constant(2)).count()",
      // THE LOOP IS INSIDE ANOTHER ONE, OR INSIDE THE CONDITION THAT ENDS ONE
      "g.inject(1).repeat(__.local(__.flatMap(__.identity()))).times(2000000000).count()",
      "g.inject(1).repeat(__.repeat(__.identity()).times(2000000000)).times(2).count()",
      "g.inject(1).repeat(__.identity()).until(__.repeat(__.identity()).times(2000000000)).count()",
      "g.inject(1).repeat(__.identity()).emit(__.repeat(__.identity()).times(2000000000)).times(2).count()",
      // A LOOP OVER EDGES WITH A COUNT TOO LARGE TO UNROLL: IT RUNS AS A LOOP
      ENDLESS_OVER_EDGES,
      "g.V().hasLabel('Spin').has('name', 'x').repeat(__.repeat(__.out('Loops')).times(100000)).times(100000).count()" })
  void everyLoopShapeStopsWhenTerminated(final String statement) throws Exception {
    assertStopsWhenTerminated(statement);
  }

  @Test
  void aLoopOverEdgesWithAHugeCountIsNotUnrolledBeforeItRuns() throws Exception {
    // A COUNT THIS LARGE IS NOT UNROLLED INTO COPIES OF THE BODY WHEN THE STRATEGIES ARE APPLIED: THE LOOP RUNS, AND THE CHECKS APPLY
    assertStopsWhenTerminated(ENDLESS_OVER_EDGES);
  }

  @Test
  void theFluentApiStopsWhenTerminated() throws Exception {
    final Run run = new Run();
    run.start(() -> graph.traversal().inject(1).repeat(__.identity()).times(2000000000).count().next());
    stopAndExpect(run, QueryTerminatedException.class);
  }

  @Test
  void aTimeLimitStopsALoop() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
    assertStopsAtTheTimeLimit(ENDLESS);
    assertStopsAtTheTimeLimit("g.inject(1).repeat(__.identity()).until(__.is(lt(0))).iterate()");
    assertStopsAtTheTimeLimit("g.inject(1).sideEffect(__.repeat(__.identity()).times(2000000000)).count()");
    assertStopsAtTheTimeLimit(ENDLESS_OVER_EDGES);
  }

  @Test
  void theTimeLimitOfTheGroupStopsALoopThatOnlyReads() throws Exception {
    final Run run = new Run();
    run.start(() -> {
      bindUser(readTimeout(300L));
      drain(ENDLESS);
    });
    assertThat(run.awaitEnd()).as("the loop must end at the readTimeout of the group").isTrue();
    assertThat(run.cause(TimeoutException.class)).as("failure: %s", run.failure).isNotNull();
  }

  @Test
  void theTimeLimitOfTheGroupDoesNotBoundATraversalThatWrites() throws Exception {
    // MORE TIME THAN THE LIMIT ALLOWS A READ, BUT A WRITE KEEPS THE PACE IT HAD, AS IN EVERY OTHER LANGUAGE
    final Run run = new Run();
    run.start(() -> {
      bindUser(readTimeout(1L));
      database.transaction(() -> execute("g.addV('Person').property('name', 'w').inject(1).repeat(__.identity()).times(30000).count()"));
    });
    assertThat(run.awaitEnd()).isTrue();
    assertThat(run.failure).as("a traversal that writes is not bounded by the readTimeout").isNull();
  }

  @Test
  void theCommandTimeoutBoundsATraversalThatWrites() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
    final Run run = new Run();
    run.start(() -> database.transaction(
        () -> execute("g.addV('Person').property('name', 'w').inject(1).repeat(__.identity()).times(2000000000).count()")));
    assertThat(run.awaitEnd()).isTrue();
    assertThat(run.cause(TimeoutException.class)).as("failure: %s", run.failure).isNotNull();
    assertThat(database.countType("Person", false)).as("what the stopped statement wrote is rolled back").isEqualTo(3L);
  }

  @Test
  void aLoopThatEndsInTimeIsAnswered() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 60_000L);
    assertThat(count(ENDLESS.replace("2000000000", "20000"))).isEqualTo(1);
    try (final ResultSet rs = database.query("gremlin", "g.V().has('name', 'a').repeat(__.out('Knows')).times(2).values('name')")) {
      assertThat(rs.next().<String>getProperty("result")).isEqualTo("c");
    }
    assertThat(graph.traversal().V().has("name", "a").repeat(__.out("Knows")).emit().values("name").toList()).containsExactly("b", "c");
    assertThat(graph.traversal().V().has("name", "a").repeat(__.out("Knows")).until(__.has("name", "c")).values("name").toList())
        .containsExactly("c");
    // A COUNT TOO LARGE TO UNROLL, AND PAST WHAT A SHORT HOLDS: THE GUARDED LOOP GETS THROUGH IT AND ANSWERS (AN ODD NUMBER OF PASSES
    // OVER THE CYCLE ENDS ON THE OTHER VERTEX)
    assertThat(graph.traversal().V().hasLabel("Spin").has("name", "x").repeat(__.out("Loops")).times(40001).values("name").toList())
        .containsExactly("y");
  }

  @Test
  void theGuardCannotBeRemovedFromATraversalSource() throws Exception {
    final GraphTraversalSource source = graph.traversal().withoutStrategies(ArcadeLoopGuardStrategy.class);
    assertThat(source.getStrategies().getStrategy(ArcadeLoopGuardStrategy.class)).isPresent();
    assertThat(ArcadeTraversalStrategies.isPinned(ArcadeLoopGuardStrategy.class)).isTrue();
    assertThat(graph.traversal().withoutStrategies(ArcadeRepeatUnrollLimitStrategy.class).getStrategies()
        .getStrategy(ArcadeRepeatUnrollLimitStrategy.class)).isPresent();
    assertThat(ArcadeTraversalStrategies.isPinned(ArcadeRepeatUnrollLimitStrategy.class)).isTrue();

    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 300L);
    assertStopsAtTheTimeLimit("g.withoutStrategies(ArcadeLoopGuardStrategy).inject(1).repeat(__.identity()).times(2000000000).count()");
  }

  @Test
  void theBodyOfEveryLoopEndsInOneGuard() {
    // AN until() IS NOT UNROLLED, AND THE COUNT OF THE INNER LOOP IS TOO LARGE TO BE: BOTH ARE STILL LOOPS WHEN THE STRATEGIES ARE DONE
    final Traversal.Admin<?, ?> traversal = graph.traversal().V().repeat(__.out("Knows").repeat(__.out("Knows")).times(40000))
        .until(__.has("name", "c")).asAdmin();
    traversal.applyStrategies();

    final List<RepeatStep> loops = TraversalHelper.getStepsOfAssignableClassRecursively(RepeatStep.class, traversal);
    assertThat(loops).hasSize(2);
    for (final RepeatStep<?> loop : loops) {
      final List<Step> body = loop.getRepeatTraversal().getSteps();
      assertThat(body.get(body.size() - 1)).isInstanceOf(RepeatStep.RepeatEndStep.class);
      assertThat(body.get(body.size() - 2)).isInstanceOf(ArcadeLoopGuardStep.class);
      assertThat(body.stream().filter(step -> step instanceof ArcadeLoopGuardStep).count()).isEqualTo(1);
    }
  }

  @Test
  void aSmallLoopIsStillUnrolled() {
    // THE OPTIMIZATION STAYS: THE LOOP BECOMES STRAIGHT STEPS, AND THERE IS NO LOOP LEFT TO GUARD
    final Traversal.Admin<?, ?> traversal = graph.traversal().V().hasLabel("Spin").repeat(__.out("Loops")).times(3).asAdmin();
    traversal.applyStrategies();

    assertThat(TraversalHelper.hasStepOfAssignableClassRecursively(RepeatStep.class, traversal)).isFalse();
    assertThat(TraversalHelper.hasStepOfAssignableClassRecursively(ArcadeLoopGuardStep.class, traversal)).isFalse();
    assertThat(graph.traversal().V().hasLabel("Spin").has("name", "x").repeat(__.out("Loops")).times(3).values("name").toList())
        .containsExactly("y");
  }

  @Test
  void loopsThatAddUpToTooManyStepsAreNotUnrolled() {
    // 100 x 100 COPIES OF THE BODY: PAST THE LIMIT, SO THE OUTER LOOP STAYS A LOOP. THE INNER ONE IS WITHIN IT ON ITS OWN
    final Traversal.Admin<?, ?> traversal = graph.traversal().V().hasLabel("Spin")
        .repeat(__.repeat(__.out("Loops")).times(100)).times(100).asAdmin();
    traversal.applyStrategies();

    final RepeatStep<?> outer = TraversalHelper.getFirstStepOfAssignableClass(RepeatStep.class, traversal).orElseThrow();
    assertThat(outer.getRepeatTraversal().getSteps().stream().anyMatch(step -> step instanceof ArcadeLoopGuardStep)).isTrue();
    assertThat(TraversalHelper.getStepsOfAssignableClassRecursively(Step.class, traversal).size()).isLessThan(2_000);
    assertThat(graph.traversal().V().hasLabel("Spin").has("name", "x").repeat(__.repeat(__.out("Loops")).times(100)).times(100).count()
        .next()).isEqualTo(1L);
  }

  @Test
  void aProfiledLoopListsNoStepOfTheGuard() {
    final TraversalMetrics metrics = graph.traversal().V().has("name", "a").repeat(__.out("Knows")).until(__.has("name", "c")).profile()
        .next();
    assertThat(metrics.toString()).contains("RepeatStep").doesNotContain("Guard");
    assertThat(graph.traversal().V().has("name", "a").repeat(__.out("Knows")).until(__.has("name", "c")).values("name").toList())
        .containsExactly("c");
  }

  private void assertStopsWhenTerminated(final String statement) throws Exception {
    final Run run = new Run();
    run.start(() -> drain(statement));
    stopAndExpect(run, QueryTerminatedException.class);
  }

  private void stopAndExpect(final Run run, final Class<? extends Throwable> expected) throws Exception {
    // WELL INTO THE LOOP
    await().atMost(Duration.ofSeconds(30)).until(() -> run.entry != null);
    Thread.sleep(300);
    assertThat(run.finished).as("the loop is still running, nothing has stopped it yet").isFalse();

    run.entry.terminate("test");
    assertThat(run.awaitEnd()).as("the loop must end once the statement is terminated").isTrue();
    assertThat(run.cause(expected)).as("failure: %s", run.failure).isNotNull();
    assertThat(run.entry.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
  }

  private void assertStopsAtTheTimeLimit(final String statement) throws Exception {
    final Run run = new Run();
    run.start(() -> drain(statement));
    assertThat(run.awaitEnd()).as("the loop must end at the time limit: %s", statement).isTrue();
    assertThat(run.cause(TimeoutException.class)).as("failure: %s", run.failure).isNotNull();
  }

  private void drain(final String statement) {
    try (final ResultSet rs = database.query("gremlin", statement)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private void execute(final String statement) {
    try (final ResultSet rs = database.command("gremlin", statement)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private int count(final String statement) {
    int count = 0;
    try (final ResultSet rs = database.query("gremlin", statement)) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(user);
  }

  private static SecurityDatabaseUser readTimeout(final long readTimeout) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "limited";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return readTimeout;
      }
    };
  }

  /** A statement run on a thread of its own, inside the registry entry the protocol would open for it. */
  private final class Run {
    volatile RunningQuery entry;
    volatile Throwable    failure;
    volatile boolean      finished;
    private Thread        thread;

    void start(final Runnable work) {
      thread = new Thread(() -> {
        try (final RunningQuery query = registry.register(database.getName(), "root", "test", null, null,
            RunningQuery.Client.NONE)) {
          entry = query;
          work.run();
        } catch (final Throwable e) {
          failure = e;
        } finally {
          finished = true;
        }
      }, "gremlin-loop-test");
      // A LOOP THAT IS NOT STOPPED MUST NOT KEEP THE JVM ALIVE
      thread.setDaemon(true);
      thread.start();
    }

    /** Whether the thread ended inside the hang detector. */
    boolean awaitEnd() throws InterruptedException {
      thread.join(HANG_DETECTOR);
      return !thread.isAlive();
    }

    <T extends Throwable> T cause(final Class<T> type) {
      Throwable t = failure;
      for (int depth = 0; t != null && depth < 16; t = t.getCause(), depth++)
        if (type.isInstance(t))
          return type.cast(t);
      return null;
    }
  }
}
