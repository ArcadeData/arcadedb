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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13872: CALL { ... } IN TRANSACTIONS inside a transaction its caller owns is refused when a row reaches the CALL (Neo4j),
 * not when the statement is planned: a statement whose MATCH or UNWIND yields no row starts no batch and is accepted, such as
 * {@code MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS} in an explicit transaction on an empty graph. What a refused
 * statement wrote before the CALL is taken back with it, and only the outermost IN TRANSACTIONS of the statement asks.
 */
class CallInTransactionsLazyRefusalIssue13872Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.getSchema().createVertexType("X"));
    CypherProcedureRegistry.registerOrReplace(new RunInTransactionsProcedure());
  }

  @AfterEach
  void unregisterProcedure() {
    CypherProcedureRegistry.unregister(RunInTransactionsProcedure.NAME);
  }

  @Test
  void aMatchWithoutRowsIsAcceptedInAnExplicitTransaction() {
    inClientTransaction(() -> {
      assertThat(count("MATCH (x:X) CALL { WITH x DETACH DELETE x } IN TRANSACTIONS OF 100 ROWS RETURN 1 AS r")).isZero();
      database.command("opencypher", "MATCH (x:X) CALL { WITH x SET x.t = 1 } IN TRANSACTIONS OF 100 ROWS").close();
    });
  }

  @Test
  void anEmptyUnwindIsAcceptedInAnExplicitTransaction() {
    inClientTransaction(
        () -> database.command("opencypher", "UNWIND [] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS").close());
    assertThat(countX()).isZero();
  }

  @Test
  void aRowThatReachesTheCallIsRefusedAndNothingIsWritten() {
    inClientTransaction(() -> assertThatThrownBy(
        () -> database.command("opencypher", "UNWIND [1, 2] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS").close())
        .isInstanceOf(ImplicitTransactionRequiredException.class)
        .hasMessageContaining("implicit transaction"));

    assertThat(countX()).isZero();
  }

  @Test
  void aMatchThatFindsANodeIsRefusedAndTheNodeSurvives() {
    database.transaction(() -> database.command("opencypher", "CREATE (:X {i: 7})").close());

    inClientTransaction(() -> assertThatThrownBy(
        () -> database.command("opencypher", "MATCH (x:X) CALL { WITH x DETACH DELETE x } IN TRANSACTIONS OF 100 ROWS").close())
        .isInstanceOf(ImplicitTransactionRequiredException.class));

    assertThat(countX()).isEqualTo(1L);
  }

  @Test
  void onErrorContinueDoesNotSwallowTheRefusal() {
    // The refusal is not a failed batch: ON ERROR CONTINUE must not carry on past it
    inClientTransaction(() -> assertThatThrownBy(() -> database.command("opencypher",
        "UNWIND [1] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 100 ROWS ON ERROR CONTINUE").close())
        .isInstanceOf(ImplicitTransactionRequiredException.class));

    assertThat(countX()).isZero();
  }

  @Test
  void aNestedInTransactionsThatReceivesNoRowIsAcceptedInAnExplicitTransaction() {
    inClientTransaction(() -> database.command("opencypher",
        "UNWIND [] AS i CALL { WITH i CALL { WITH i CREATE (:X) } IN TRANSACTIONS OF 1 ROWS } IN TRANSACTIONS OF 2 ROWS").close());
  }

  @Test
  void aWriteOfTheSameExplicitTransactionIsRolledBackAfterAnAcceptedStatement() {
    database.begin();
    ((DatabaseInternal) database).getTransaction().setClientManaged(true);
    try {
      database.command("opencypher", "UNWIND [] AS i CALL { WITH i CREATE (:X) } IN TRANSACTIONS OF 100 ROWS").close();
      database.command("opencypher", "CREATE (:X {i: 1})").close();
    } finally {
      database.rollback();
    }

    assertThat(countX()).isZero();
  }

  @Test
  void aWriteBeforeTheCallIsTakenBackWithTheRefusedStatementAndTheCallersOwnWritesStay() {
    // The refusal now comes after the clauses in front of the CALL ran: what they wrote goes with the failed statement, what the
    // caller wrote before it stays, so a client that carries on and commits keeps exactly its own writes
    database.begin();
    ((DatabaseInternal) database).getTransaction().setClientManaged(true);
    try {
      database.command("opencypher", "CREATE (:X {i: 100})").close();
      assertThatThrownBy(() -> database.command("opencypher",
          "CREATE (:X {i: 0}) WITH 1 AS one UNWIND [1, 2] AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 1 ROWS").close())
          .isInstanceOf(ImplicitTransactionRequiredException.class);
      assertThat(database.isTransactionActive()).as("the refusal leaves the caller's transaction open").isTrue();
      assertThat(countX()).isEqualTo(1L);
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertThat(countX()).isEqualTo(1L);
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:X) RETURN x.i AS i")) {
      assertThat(rs.next().<Number>getProperty("i").intValue()).isEqualTo(100);
    }
  }

  @Test
  void aWriteBeforeAnInTransactionsNestedInAPlainCallIsTakenBackWithTheRefusedStatement() {
    inClientTransaction(() -> {
      assertThatThrownBy(() -> database.command("opencypher",
          "UNWIND [1] AS i CALL { WITH i CREATE (:X {i: i}) } WITH i CALL { WITH i CREATE (:X {i: i + 10}) } IN TRANSACTIONS OF 1 ROWS").close())
          .isInstanceOf(ImplicitTransactionRequiredException.class);
      assertThat(countX()).isZero();
    });
  }

  @Test
  void aReadOnlyBodyIsRefusedWhenARowReachesTheCallAndAcceptedWithoutOne() {
    // Accepted before #13872 because the statement writes nothing; refused when a row reaches the CALL, as Neo4j does
    inClientTransaction(() -> {
      assertThatThrownBy(() -> count("UNWIND [1, 2] AS i CALL { WITH i RETURN i * 2 AS j } IN TRANSACTIONS OF 1 ROWS RETURN j"))
          .isInstanceOf(ImplicitTransactionRequiredException.class);
      assertThat(count("UNWIND [] AS i CALL { WITH i RETURN i * 2 AS j } IN TRANSACTIONS OF 1 ROWS RETURN j")).isZero();
    });
  }

  @Test
  void aNestedInTransactionsReachedByARowRunsInsideTheOuterBatch() {
    // No caller's transaction: the outer batches ask once, the nested IN TRANSACTIONS runs inside the batch's own transaction. The
    // property names are known up front, or registering them would take one more nested transaction than the default limit allows
    database.transaction(() -> database.newVertex("X").set("i", 0).set("k", 0).save().delete());
    database.command("opencypher",
        "UNWIND [1, 2] AS i CALL { WITH i UNWIND [1, 2] AS k CALL { WITH i, k CREATE (:X {i: i, k: k}) } IN TRANSACTIONS OF 1 ROWS }"
            + " IN TRANSACTIONS OF 1 ROWS").close();

    assertThat(countX()).isEqualTo(4L);
  }

  @Test
  void aSeparateStatementRunFromInsideABatchBodyIsStillAsked() {
    // The mark of a running batch belongs to its statement, not to the thread: a statement a procedure runs from inside a batch
    // body runs in the batch's transaction, which is not implicit, and is refused as it is anywhere else
    final List<String> outcomes = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher",
        "UNWIND [1] AS i CALL { WITH i CALL test.issue13872.runInTransactions() YIELD outcome RETURN outcome } IN TRANSACTIONS OF 1 ROWS"
            + " RETURN outcome")) {
      while (rs.hasNext())
        outcomes.add(rs.next().getProperty("outcome"));
    }

    assertThat(outcomes).containsExactly("refused");
    assertThat(countX()).isZero();
  }

  @Test
  void withoutATransactionTheStatementStillRunsInBatches() {
    database.command("opencypher", "UNWIND range(1, 25) AS i CALL { WITH i CREATE (:X {i: i}) } IN TRANSACTIONS OF 10 ROWS").close();

    assertThat(countX()).isEqualTo(25L);
  }

  private void inClientTransaction(final Runnable body) {
    database.begin();
    // What the Bolt BEGIN and the HTTP /begin do for the transaction the client owns
    ((DatabaseInternal) database).getTransaction().setClientManaged(true);
    try {
      body.run();
    } finally {
      database.rollback();
    }
  }

  private long count(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      long n = 0;
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
      return n;
    }
  }

  private long countX() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:X) RETURN count(x) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  /** Runs a separate CALL { ... } IN TRANSACTIONS statement on the database of its caller and answers whether it was refused. */
  private static final class RunInTransactionsProcedure implements CypherProcedure {
    private static final String NAME = "test.issue13872.runInTransactions";

    @Override
    public String getName() {
      return NAME;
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
      return "Runs a statement with CALL { ... } IN TRANSACTIONS";
    }

    @Override
    public List<String> getYieldFields() {
      return List.of("outcome");
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
      String outcome;
      try {
        context.getDatabase()
            .command("opencypher", "UNWIND [1, 2] AS j CALL { WITH j CREATE (:X {j: j}) } IN TRANSACTIONS OF 1 ROWS").close();
        outcome = "accepted";
      } catch (final ImplicitTransactionRequiredException e) {
        outcome = "refused";
      }
      final ResultInternal row = new ResultInternal();
      row.setProperty("outcome", outcome);
      return Stream.of(row);
    }
  }
}
