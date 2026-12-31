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
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code CALL} of a procedure that only reads, made for every row of the clauses before it, ran for every input row before the
 * first of its rows was handed on, and held the rows of every invocation at once, charged to no limit: a procedure answering 36
 * rows over 100,000 input rows held 3.6 million of them and ended the JVM with an {@code OutOfMemoryError} (issue #15421). It
 * runs for a row when the rows of the one before it were read, unless a later clause writes with no eager barrier in between:
 * a procedure may read anything, and it reads for every row before that write. A call that can write always runs for every
 * input row up front, and holds its rows under the heap budget (issue #15808).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherChainedCallStreamingTest extends TestHelper {
  private static final String PROBE         = "probe15421.made";
  private static final String LAZY_PROBE    = "probe15499.lazy";
  private static final String HEAP_GAUGE    = "probe15499.gauge";
  private static final String WRITE_PROBE   = "probe15808.write";
  private static final int    ROWS_PER_CALL = 3;
  /** Makes the rows a call holds outweigh what its transaction holds for the record the call writes: both take from the same budget. */
  private static final String FILLER        = "x".repeat(8_000);

  /** Answers, in {@link #ROWS_PER_CALL} rows, how many {@code Made} nodes it found, and counts the streams it has open. */
  private static class MadeProbe implements CypherProcedure {
    private int invocations;
    private int open;
    private int mostOpen;

    @Override
    public String getName() {
      return PROBE;
    }

    @Override
    public int getMinArgs() {
      return 0;
    }

    @Override
    public int getMaxArgs() {
      return 0;
    }

    @Override
    public String getDescription() {
      return "Returns the number of Made nodes, three times";
    }

    @Override
    public List<String> getYieldFields() {
      return List.of("made");
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      ++invocations;
      mostOpen = Math.max(mostOpen, ++open);
      final long made = context.getDatabase().countType("Made", false);
      final List<Result> rows = new ArrayList<>(ROWS_PER_CALL);
      for (int i = 0; i < ROWS_PER_CALL; i++)
        rows.add(new ResultInternal().setProperty("made", made));
      return rows.stream().onClose(() -> --open);
    }
  }

  /** Answers one row, the number of {@code Made} nodes, which it counts only when the row is read. */
  private static final class LazyMadeProbe extends MadeProbe {
    @Override
    public String getName() {
      return LAZY_PROBE;
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      return Stream.of(1).map(i -> new ResultInternal().setProperty("made", context.getDatabase().countType("Made", false)));
    }
  }

  /** Answers no row, and notes the heap reserved by all the queries every time it is called. */
  private static final class HeapGauge extends MadeProbe {
    private final List<Long> reserved = new ArrayList<>();

    @Override
    public String getName() {
      return HEAP_GAUGE;
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      reserved.add(QueryHeapBudget.getReservedBytes());
      return Stream.empty();
    }
  }

  /** Creates a {@code Made} node and answers {@link #ROWS_PER_CALL} rows, each made when it is read. */
  private static final class WriteProbe extends MadeProbe {
    private int          calls;
    private int          openStreams;
    private int          mostOpenStreams;
    private long         pauseMillis;
    private List<String> yields = List.of("made");

    @Override
    public List<String> getYieldFields() {
      return yields;
    }

    @Override
    public String getName() {
      return WRITE_PROBE;
    }

    @Override
    public boolean isWriteProcedure() {
      return true;
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      ++calls;
      if (pauseMillis > 0)
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(pauseMillis));
      mostOpenStreams = Math.max(mostOpenStreams, ++openStreams);
      context.getDatabase().newVertex("Made").save();
      return Stream.of(1, 2, 3).<Result>map(i -> new ResultInternal().setProperty("made", FILLER)).onClose(() -> --openStreams);
    }
  }

  private static final String SET_BEHIND_A_CALL =
      "MATCH (n:Node) CALL probe15421.made() YIELD made SET n.seen = true RETURN count(*) AS c";

  private MadeProbe  probe;
  private WriteProbe writeProbe;

  @BeforeEach
  void registerProbe() {
    probe = new MadeProbe();
    CypherProcedureRegistry.registerOrReplace(probe);
    CypherProcedureRegistry.registerOrReplace(new LazyMadeProbe());
    writeProbe = new WriteProbe();
    CypherProcedureRegistry.registerOrReplace(writeProbe);
    database.getSchema().createVertexType("Made");
  }

  @AfterEach
  void unregisterProbe() {
    CypherProcedureRegistry.unregister(PROBE);
    CypherProcedureRegistry.unregister(LAZY_PROBE);
    CypherProcedureRegistry.unregister(HEAP_GAUGE);
    CypherProcedureRegistry.unregister(WRITE_PROBE);
  }

  @Test
  void aReadCallHoldsTheRowsOfOneInvocationAtATime() {
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND range(1, 500) AS i CALL probe15421.made() YIELD made RETURN count(made) AS rows, sum(i) AS total")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("rows").longValue()).isEqualTo(500L * ROWS_PER_CALL);
      assertThat(row.<Number>getProperty("total").longValue()).isEqualTo(ROWS_PER_CALL * 500L * 501 / 2);
    }
    assertThat(probe.invocations).isEqualTo(500);
    assertThat(probe.mostOpen).as("the invocations whose rows were held at once").isEqualTo(1);
    assertThat(probe.open).isZero();
  }

  @Test
  void aReadCallStopsRunningWhenNoMoreRowsAreRead() {
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND range(1, 5000) AS i CALL probe15421.made() YIELD made RETURN i, made LIMIT 4")) {
      final List<Result> rows = new ArrayList<>();
      rs.forEachRemaining(rows::add);
      assertThat(rows).hasSize(4);
      assertThat(rows.get(3).<Number>getProperty("i").longValue()).isEqualTo(2L);
    }
    assertThat(probe.invocations).as("the call ran for the rows the LIMIT read, not for every input row").isLessThan(5000);
    assertThat(probe.open).isZero();
  }

  @Test
  void aReadCallAnsweredByItsRowCountAloneCountsEveryInvocation() {
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND range(1, 500) AS i CALL probe15421.made() YIELD made RETURN count(*) AS rows")) {
      assertThat(rs.next().<Number>getProperty("rows").longValue()).isEqualTo(500L * ROWS_PER_CALL);
    }
    assertThat(probe.invocations).isEqualTo(500);
    assertThat(probe.open).isZero();
  }

  @Test
  void aReadCallReadsForEveryRowBeforeALaterClauseWrites() {
    // No barrier stands between the CALL and the CREATE: the call still runs for every row before the first CREATE
    final String statement = "UNWIND range(1, 50) AS i CALL probe15421.made() YIELD made CREATE (:Made) RETURN made";
    assertThat(explain(statement)).doesNotContain("EAGER");
    final List<Long> read = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", statement)) {
      rs.forEachRemaining(row -> read.add(row.<Number>getProperty("made").longValue()));
    }
    assertThat(read).hasSize(50 * ROWS_PER_CALL).as("no call read a node the CREATE of an earlier row made").containsOnly(0L);
    assertThat(database.countType("Made", false)).isEqualTo(50L * ROWS_PER_CALL);
    assertThat(probe.invocations).isEqualTo(50);
    assertThat(probe.open).isZero();
  }

  @Test
  void aReadCallBehindTheBarrierOfALaterWriteHoldsOneInvocationAtATime() {
    database.command("opencypher", "UNWIND range(1, 50) AS i CREATE (:Node {id: i})").close();
    // The label write reads the nodes the MATCH is still enumerating, so a barrier stands in front of it: the statement of the issue
    final String statement = "MATCH (n:Node) CALL probe15421.made() YIELD made SET n:Made RETURN made";
    assertThat(explain(statement)).contains("EAGER");
    final List<Long> read = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", statement)) {
      rs.forEachRemaining(row -> read.add(row.<Number>getProperty("made").longValue()));
    }
    assertThat(read).hasSize(50 * ROWS_PER_CALL).as("no call read a node the SET of an earlier row labelled").containsOnly(0L);
    assertThat(database.countType("Made", true)).isEqualTo(50L);
    assertThat(probe.invocations).isEqualTo(50);
    assertThat(probe.mostOpen).as("the invocations whose rows were held at once").isEqualTo(1);
    assertThat(probe.open).isZero();
  }

  @Test
  void aReadCallAfterAWriteReadsWhatItWroteForItsRow() {
    final List<Long> read = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher",
        "UNWIND range(1, 5) AS i CREATE (:Made) WITH i CALL probe15421.made() YIELD made RETURN DISTINCT i, made ORDER BY i")) {
      rs.forEachRemaining(row -> read.add(row.<Number>getProperty("made").longValue()));
    }
    // The CREATE has run for every row by the time its rows reach the CALL
    assertThat(read).containsExactly(5L, 5L, 5L, 5L, 5L);
    assertThat(probe.open).isZero();
  }

  @Test
  void theRowsOfAReadCallBehindTheBarrierOfALaterWriteAreHeldUnderTheHeapBudget() {
    database.command("opencypher", "UNWIND range(1, 20000) AS i CREATE (:Node {id: i})").close();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:Node) CALL probe15421.made() YIELD made SET n:Made").close())
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(probe.mostOpen).as("the invocations whose rows were held at once").isEqualTo(1);
    assertThat(probe.open).isZero();
    assertThat(database.countType("Made", true)).isZero();
  }

  // Issue #15499: with no barrier in front of the write the call runs for every row up front, and holds the rows itself

  @Test
  void theRowsAReadCallHoldsAheadOfAWriteWithNoBarrierAreUnderTheHeapBudget() {
    database.command("opencypher", "UNWIND range(1, 20000) AS i CREATE (:Node {id: i})").close();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
    assertThat(explain(SET_BEHIND_A_CALL)).doesNotContain("EAGER");

    assertThatThrownBy(() -> database.command("opencypher", SET_BEHIND_A_CALL).close())
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

    assertRefusedWithNothingLeftBehind();
  }

  @Test
  void theRowsAReadCallHoldsAheadOfAWriteWithNoBarrierAreUnderTheElementCap() {
    database.command("opencypher", "UNWIND range(1, 50) AS i CREATE (:Node {id: i})").close();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);

    assertThatThrownBy(() -> database.command("opencypher", SET_BEHIND_A_CALL).close())
        .isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());

    assertRefusedWithNothingLeftBehind();
  }

  @Test
  void theRowsOfTheOnlyInvocationAreNotHeldAheadOfAnother() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 2L);
    // The one input row: its rows are read as the procedure answers them, as those of a standalone call are
    try (final ResultSet rs = database.command("opencypher",
        "WITH 1 AS i CALL probe15421.made() YIELD made CREATE (:Made) RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(ROWS_PER_CALL);
    }
    assertThat(probe.open).isZero();
  }

  @Test
  void theHeapOfTheRowsHeldAheadOfAWriteIsGivenBack() {
    database.command("opencypher", "UNWIND range(1, 1000) AS i CREATE (:Node {id: i})").close();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();

    try (final ResultSet rs = database.command("opencypher", SET_BEHIND_A_CALL)) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1000L * ROWS_PER_CALL);
    }
    assertThat(probe.invocations).isEqualTo(1000);
    assertThat(probe.mostOpen).as("the streams open at once: the rows are held, not the streams").isEqualTo(1);
    assertThat(probe.open).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node) WHERE n.seen RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1000L);
    }
  }

  @Test
  void theHeapOfTheRowsHeldAheadOfAWriteIsGivenBackAsTheyAreRead() {
    final HeapGauge gauge = new HeapGauge();
    CypherProcedureRegistry.registerOrReplace(gauge);
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();

    // The second call holds nothing, as it answers no row: what it sees reserved is what the first one still holds
    database.command("opencypher",
        "UNWIND range(1, 2000) AS i CALL probe15421.made() YIELD made CALL probe15499.gauge() YIELD made AS other CREATE (:Made)").close();

    assertThat(gauge.reserved).hasSize(2000 * ROWS_PER_CALL);
    final long whenTheFirstRowIsRead = gauge.reserved.getFirst();
    assertThat(whenTheFirstRowIsRead).isGreaterThan(100_000L);
    assertThat(gauge.reserved.get(gauge.reserved.size() / 2)).isLessThan(whenTheFirstRowIsRead * 3 / 4);
    assertThat(gauge.reserved.getLast()).isLessThan(whenTheFirstRowIsRead / 4);
  }

  @Test
  void aLazyReadCallReadsForEveryRowBeforeALaterClauseWrites() {
    final List<Long> read = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher",
        "UNWIND range(1, 1000) AS i CALL probe15499.lazy() YIELD made CREATE (:Made) RETURN made")) {
      rs.forEachRemaining(row -> read.add(row.<Number>getProperty("made").longValue()));
    }
    // The rows of the last invocation are read as they are answered, the others before the first CREATE
    assertThat(read).hasSize(1000);
    assertThat(read.subList(0, 999)).containsOnly(0L);
  }

  @Test
  void anOptionalReadCallAheadOfAWriteKeepsTheRowsThatFoundNothing() {
    try (final ResultSet rs = database.command("opencypher", """
        UNWIND range(1, 5) AS i OPTIONAL CALL probe15421.made() YIELD made WHERE i % 2 = 0 \
        CREATE (:Node {id: i}) RETURN i, made""")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows.stream().map(row -> row.<Number>getProperty("i").longValue())).containsExactly(1L, 2L, 2L, 2L, 3L, 4L, 4L, 4L,
          5L);
      assertThat(rows.getFirst().<Object>getProperty("made")).isNull();
      assertThat(rows.get(1).<Number>getProperty("made").longValue()).isZero();
    }
  }

  // Issue #15808: a call that can write runs for every input row up front, and holds its rows under the heap budget alone

  @Test
  void theRowsAWriteCallHoldsAreUnderTheHeapBudgetAndARefusalLeavesNothingBehind() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    assertRefusedByTheBudget(() -> database.command("opencypher",
        "UNWIND range(1, 20000) AS i CALL probe15808.write() YIELD made RETURN count(made) AS c").close());

    assertThat(writeProbe.calls).as("the refusal came while the calls were running").isBetween(2, 19_999);
    assertThat(writeProbe.mostOpenStreams).as("the streams open at once: the rows are held, not the streams").isEqualTo(1);
    assertThat(writeProbe.openStreams).isZero();
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(recordsOf("Made")).isZero();
  }

  @Test
  void aRefusedWriteCallIsTakenBackFromTheTransactionOfItsCaller() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    // The caller keeps its transaction and commits what it wrote itself
    database.begin();
    database.newVertex("Made").set("byTheCaller", true).save();
    assertRefusedByTheBudget(() -> database.command("opencypher",
        "UNWIND range(1, 20000) AS i CALL probe15808.write() YIELD made RETURN count(made) AS c").close());
    assertThat(writeProbe.calls).isGreaterThan(1);
    assertThat(writeProbe.openStreams).isZero();
    assertThat(database.isTransactionActive()).isTrue();
    database.commit();

    assertThat(recordsOf("Made")).isEqualTo(1L);
    assertThat(database.iterateType("Made", true).next().asDocument().getBoolean("byTheCaller")).isTrue();
  }

  @Test
  void theRelationshipsOfARefusedMergeAreNotWritten() {
    createPairs(1_000);
    database.getSchema().createEdgeType("LINKED");
    final Map<String, Object> pairs = Map.of("pairs", pairs());
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    // The call of the issue, in its own transaction and in one of the caller
    final String statement =
        "UNWIND $pairs AS pair CALL merge.relationship(pair.a, 'LINKED', {}, {}, pair.b) YIELD rel RETURN count(rel) AS c";
    assertRefusedByTheBudget(() -> database.command("opencypher", statement, pairs).close());
    assertThat(recordsOf("LINKED")).isZero();

    assertRefusedByTheBudget(() -> database.transaction(() -> database.command("opencypher", statement, pairs).close()));
    assertThat(recordsOf("LINKED")).isZero();
    assertThat(count("MATCH (:Node)-[r]->(:Node) RETURN count(r) AS c")).isZero();
  }

  @Test
  void theHeapOfTheBarrierAheadOfARefusedWriteCallIsGivenBack() {
    database.command("opencypher", "UNWIND range(1, 1500) AS i CREATE (:Node {id: i})").close();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    // A CALL that ends the statement is refused by its very first pull, before there is any result set to close
    for (final String statement : new String[] { "MATCH (n:Node) CALL probe15808.write() YIELD made RETURN count(made) AS c",
        "MATCH (n:Node) CALL probe15808.write()" }) {
      assertThat(explain(statement)).contains("EAGER");
      for (final String prefix : new String[] { "", "PROFILE " }) {
        writeProbe.calls = 0;
        assertRefusedByTheBudget(() -> database.command("opencypher", prefix + statement).close());
        assertThat(writeProbe.calls).as("the barrier fits the budget: the rows of the calls do not").isPositive();
        assertThat(recordsOf("Made")).isZero();
      }
    }
  }

  @Test
  void aVoidWriteCallHoldsTheInputRowsItPassesOnUnderTheHeapBudget() {
    writeProbe.yields = List.of();
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    try (final ResultSet rs = database.command("opencypher", "UNWIND range(1, 50) AS i CALL probe15808.write() RETURN sum(i) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(50L * 51 / 2);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    assertRefusedByTheBudget(() -> database.command("opencypher",
        "UNWIND range(1, 20000) AS i WITH i, $text AS text CALL probe15808.write() RETURN sum(i) AS c, count(text) AS texts",
        Map.of("text", FILLER)).close());
    assertThat(recordsOf("Made")).isEqualTo(50L);
  }

  @Test
  void aWriteCallThatFitsTheHeapBudgetRunsPastTheElementCap() {
    createPairs(200);
    database.getSchema().createEdgeType("LINKED");
    final Map<String, Object> pairs = Map.of("pairs", pairs());
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);

    try (final ResultSet rs = database.command("opencypher",
        "UNWIND $pairs AS pair CALL merge.relationship(pair.a, 'LINKED', {}, {}, pair.b) YIELD rel RETURN count(rel) AS c", pairs)) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(200L);
    }
    assertThat(recordsOf("LINKED")).isEqualTo(200L);

    assertThat(count("UNWIND range(1, 500) AS i CALL probe15808.write() YIELD made RETURN count(*) AS c")).isEqualTo(500L * ROWS_PER_CALL);
    assertThat(writeProbe.mostOpenStreams).isEqualTo(1);
    assertThat(writeProbe.openStreams).isZero();
    assertThat(recordsOf("Made")).isEqualTo(500L);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aLimitDoesNotStopTheCallsThatWrite() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    try (final ResultSet rs = database.command("opencypher",
        "UNWIND range(1, 1000) AS i CALL probe15808.write() YIELD made RETURN i, made LIMIT 4")) {
      assertThat(rs.stream().map(row -> row.<Number>getProperty("i").longValue())).containsExactly(1L, 1L, 1L, 2L);
    }
    assertThat(writeProbe.calls).isEqualTo(1000);
    assertThat(writeProbe.openStreams).isZero();
    assertThat(recordsOf("Made")).isEqualTo(1000L);
    // The LIMIT left most of the held rows unread
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aWriteCallStopsAtTheDeadlineOfItsStatement() {
    writeProbe.pauseMillis = 1;
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 50L);

    // The calls take 20 seconds at least: a deadline seen only once they all ran would let every one of them run
    assertThatThrownBy(() -> database.command("opencypher",
        "UNWIND range(1, 20000) AS i CALL probe15808.write() YIELD made RETURN count(made) AS c").close())
        .hasRootCauseInstanceOf(TimeoutException.class);

    assertThat(writeProbe.calls).isLessThan(20_000);
    assertThat(writeProbe.openStreams).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(recordsOf("Made")).isZero();
  }

  @Test
  void theHeapOfTheRowsAWriteCallHoldsIsGivenBackAsTheyAreRead() {
    final HeapGauge gauge = new HeapGauge();
    CypherProcedureRegistry.registerOrReplace(gauge);
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();

    database.command("opencypher",
        "UNWIND range(1, 2000) AS i CALL probe15808.write() YIELD made CALL probe15499.gauge() YIELD made AS other RETURN count(*)").close();

    assertThat(gauge.reserved).hasSize(2000 * ROWS_PER_CALL);
    final long whenTheFirstRowIsRead = gauge.reserved.getFirst();
    assertThat(whenTheFirstRowIsRead).isGreaterThan(100_000L);
    assertThat(gauge.reserved.getLast()).isLessThan(whenTheFirstRowIsRead / 4);
  }

  @Test
  void anOptionalWriteCallKeepsTheRowsThatFoundNothing() {
    try (final ResultSet rs = database.command("opencypher",
        "UNWIND range(1, 5) AS i OPTIONAL CALL probe15808.write() YIELD made WHERE i % 2 = 0 RETURN i, made")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows.stream().map(row -> row.<Number>getProperty("i").longValue())).containsExactly(1L, 2L, 2L, 2L, 3L, 4L, 4L, 4L,
          5L);
      assertThat(rows.getFirst().<Object>getProperty("made")).isNull();
      assertThat(rows.get(1).<Object>getProperty("made")).isNotNull();
    }
    assertThat(writeProbe.calls).isEqualTo(5);
  }

  @Test
  void theRowsHeldForAWriteCallThatMovesNodesPointAtTheLiveRecords() {
    database.command("opencypher", "CREATE (:Hub {id: 0})").close();
    for (int i = 1; i <= 5; i++)
      database.command("opencypher", "CREATE (:Node:T%d {id: %d})".formatted(i, i)).close();

    // Every call adds a label to the hub, which moves it to a new record: the rows of the calls before it follow it there
    try (final ResultSet rs = database.command("opencypher", """
        MATCH (h:Hub), (n:Node) WITH h, n ORDER BY n.id \
        CALL apoc.refactor.mergeNodes([h, n], {properties: 'discard'}) YIELD node \
        WITH h, node, labels(h) AS hubLabels, labels(node) AS labels \
        SET h.seen = coalesce(h.seen, 0) + 1 RETURN h, node, hubLabels, labels""")) {
      final List<Result> rows = rs.stream().toList();
      assertThat(rows).hasSize(5);
      final RID live = rows.getLast().<Vertex>getProperty("node").getIdentity();
      for (final Result row : rows) {
        assertThat(row.<Vertex>getProperty("h").getIdentity()).isEqualTo(live);
        assertThat(row.<Vertex>getProperty("node").getIdentity()).isEqualTo(live);
        assertThat(row.<List<String>>getProperty("hubLabels")).contains("Hub", "Node", "T1", "T2", "T3", "T4", "T5");
        assertThat(row.<List<String>>getProperty("labels")).contains("Hub", "Node", "T1", "T2", "T3", "T4", "T5");
      }
      assertThat(database.lookupByRID(live, true).asVertex().getInteger("seen")).isEqualTo(5);
    }
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(1L);
  }

  private void createPairs(final int pairs) {
    database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:Node {id: i, text: $text}), (:Node {id: -i, text: $text})",
        Map.of("n", pairs, "text", FILLER)).close();
  }

  private List<Map<String, Object>> pairs() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:Node), (b:Node) WHERE a.id > 0 AND b.id = -a.id RETURN a, b")) {
      return rs.stream().map(row -> Map.of("a", row.getProperty("a"), "b", row.getProperty("b"))).toList();
    }
  }

  /** The records a scan finds, not the counters of the buckets, which a rollback restores on their own. */
  private long recordsOf(final String type) {
    long records = 0;
    for (final Iterator<Record> iterator = database.iterateType(type, true); iterator.hasNext(); iterator.next())
      ++records;
    return records;
  }

  private long count(final String statement) {
    try (final ResultSet rs = database.command("opencypher", statement)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static void assertRefusedByTheBudget(final ThrowingCallable statement) {
    assertThatThrownBy(statement).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey()).hasMessageContaining("procedure call");
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  private void assertRefusedWithNothingLeftBehind() {
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(probe.open).isZero();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node) WHERE n.seen RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).as("the nodes the refused statement wrote").isZero();
    }
  }

  private String explain(final String statement) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + statement)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }
}
