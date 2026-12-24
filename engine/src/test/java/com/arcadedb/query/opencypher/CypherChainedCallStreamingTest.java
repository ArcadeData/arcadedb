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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code CALL} of a procedure that only reads, made for every row of the clauses before it, ran for every input row before the
 * first of its rows was handed on, and held the rows of every invocation at once, charged to no limit: a procedure answering 36
 * rows over 100,000 input rows held 3.6 million of them and ended the JVM with an {@code OutOfMemoryError} (issue #15421). It
 * runs for a row when the rows of the one before it were read, unless a later clause writes with no eager barrier in between:
 * a procedure may read anything, and it reads for every row before that write.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherChainedCallStreamingTest extends TestHelper {
  private static final String PROBE         = "probe15421.made";
  private static final String LAZY_PROBE    = "probe15499.lazy";
  private static final String HEAP_GAUGE    = "probe15499.gauge";
  private static final int    ROWS_PER_CALL = 3;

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

  private static final String SET_BEHIND_A_CALL =
      "MATCH (n:Node) CALL probe15421.made() YIELD made SET n.seen = true RETURN count(*) AS c";

  private MadeProbe probe;

  @BeforeEach
  void registerProbe() {
    probe = new MadeProbe();
    CypherProcedureRegistry.registerOrReplace(probe);
    CypherProcedureRegistry.registerOrReplace(new LazyMadeProbe());
    database.getSchema().createVertexType("Made");
  }

  @AfterEach
  void unregisterProbe() {
    CypherProcedureRegistry.unregister(PROBE);
    CypherProcedureRegistry.unregister(LAZY_PROBE);
    CypherProcedureRegistry.unregister(HEAP_GAUGE);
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
