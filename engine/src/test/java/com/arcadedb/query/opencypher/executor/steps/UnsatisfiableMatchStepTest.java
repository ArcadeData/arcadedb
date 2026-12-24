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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15851: a MATCH that can never match reads its input to the end, and pulled the step before it again and again until one
 * pull answered no row. A pull covers the whole input, and a WITH starts over on each one, so {@code MATCH ... WITH ... MATCH ...
 * WHERE false SET} never ended, and a write before the WITH ran again on each round.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class UnsatisfiableMatchStepTest extends TestHelper {
  /** More than the 100 rows a step hands on in one batch */
  private static final int  ROWS          = 250;
  /** Stops the statement when the loop is back: the scan it runs again checks the deadline. A hang detector, not a latency bound */
  private static final long HANG_GUARD_MS = 60_000L;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("T");
    database.getSchema().createVertexType("U");
    database.getSchema().createVertexType("X");
    database.getSchema().createEdgeType("REL");
    database.transaction(() -> {
      for (int i = 0; i < ROWS; i++)
        database.newVertex("T").set("id", i).save();
      for (int i = 0; i < 3; i++)
        database.newVertex("U").set("id", i).save();
    });
  }

  @BeforeEach
  void setHangGuard() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, HANG_GUARD_MS);
  }

  @AfterEach
  void removeHangGuard() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
  }

  @Test
  void aWriteAfterTheClauseEndsAndWritesNothing() {
    assertThat(run("MATCH (t:T) WITH t.id AS k MATCH (m:U) WHERE false SET m.x = 1")).isZero();
    assertThat(count("MATCH (m:U) WHERE m.x IS NOT NULL RETURN count(m) AS c")).isZero();
  }

  @Test
  void aCreateBeforeTheClauseRunsOncePerRow() {
    assertThat(run("MATCH (t:T) CREATE (:X {id: t.id}) WITH t MATCH (m:U) WHERE false SET m.x = 1")).isZero();
    assertThat(count("MATCH (x:X) RETURN count(x) AS c")).isEqualTo(ROWS);
    assertThat(count("MATCH (x:X) RETURN count(DISTINCT x.id) AS c")).isEqualTo(ROWS);
  }

  @Test
  void aSetBeforeTheClauseRunsOncePerRow() {
    assertThat(run("MATCH (t:T) SET t.hits = coalesce(t.hits, 0) + 1 WITH t MATCH (m:U) WHERE false SET m.x = 1")).isZero();
    assertThat(count("MATCH (t:T) WHERE t.hits = 1 RETURN count(t) AS c")).isEqualTo(ROWS);
  }

  @Test
  void aRepeatedRelationshipVariableEndsAndWritesNothing() {
    assertThat(run("MATCH (t:T) CREATE (:X {id: t.id}) WITH t MATCH (a)-[r:REL]->(b), (c)-[r:REL]->(d) SET a.x = 1")).isZero();
    assertThat(count("MATCH (x:X) RETURN count(x) AS c")).isEqualTo(ROWS);
  }

  @Test
  void anOptionalMatchHandsOnEveryRowOnce() {
    assertThat(run("MATCH (t:T) WITH t OPTIONAL MATCH (m:U) WHERE false SET t.seen = coalesce(t.seen, 0) + 1 RETURN t, m"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (t:T) WHERE t.seen = 1 RETURN count(t) AS c")).isEqualTo(ROWS);
  }

  /** The step alone, whatever the planner builds before it. */
  @Test
  void theInputIsPulledOnceReadToTheEndAndClosed() {
    final CommandContext context = newContext();
    final RestartingStep input = new RestartingStep(context, 0);
    final UnsatisfiableMatchStep step = UnsatisfiableMatchStep.whereNeverHolds(List.of("U"), context);
    step.setPrevious(input);

    try (final ResultSet rs = step.syncPull(context, 100)) {
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(input.pulls).isEqualTo(1);
    assertThat(input.rowsRead).isEqualTo(ROWS);
    assertThat(input.resultSetsClosed).isEqualTo(1);
  }

  @Test
  void theCommandDeadlineStopsTheDrainAndTheInputIsClosed() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 1L);
    final CommandContext context = newContext();
    final RestartingStep input = new RestartingStep(context, context.getCommandDeadline());
    final UnsatisfiableMatchStep step = UnsatisfiableMatchStep.whereNeverHolds(List.of("U"), context);
    step.setPrevious(input);

    assertThatThrownBy(() -> step.syncPull(context, 100)).isInstanceOf(TimeoutException.class);
    assertThat(input.rowsRead).isLessThan(ROWS);
    assertThat(input.resultSetsClosed).isEqualTo(1);
  }

  private CommandContext newContext() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private long run(final String statement) {
    long rows = 0;
    try (final ResultSet rs = database.command("opencypher", statement)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        if (row.getPropertyNames().contains("m"))
          assertThat((Object) row.getProperty("m")).isNull();
        ++rows;
      }
    }
    return rows;
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  /** Answers its whole input on every pull, as a WITH does, and does no check of the deadline of its own. */
  private static final class RestartingStep extends AbstractExecutionStep {
    private final long readyAfter;
    private       int  pulls;
    private       int  rowsRead;
    private       int  resultSetsClosed;

    /** @param readyAfter the first row is handed out once the clock is past this instant, in epoch milliseconds */
    private RestartingStep(final CommandContext context, final long readyAfter) {
      super(context);
      this.readyAfter = readyAfter;
    }

    @Override
    public ResultSet syncPull(final CommandContext context, final int nRecords) {
      if (++pulls > 5)
        throw new IllegalStateException("the input is pulled again and again");
      return new ResultSet() {
        private int emitted = 0;

        @Override
        public boolean hasNext() {
          while (System.currentTimeMillis() <= readyAfter)
            Thread.onSpinWait();
          return emitted < ROWS;
        }

        @Override
        public Result next() {
          if (!hasNext())
            throw new NoSuchElementException();
          ++emitted;
          ++rowsRead;
          return new ResultInternal();
        }

        @Override
        public void close() {
          ++resultSetsClosed;
        }
      };
    }
  }
}
