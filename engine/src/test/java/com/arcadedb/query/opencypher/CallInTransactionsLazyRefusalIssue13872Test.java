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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13872: CALL { ... } IN TRANSACTIONS inside a transaction its caller owns is refused when a row reaches the CALL (Neo4j),
 * not when the statement is planned: a statement whose MATCH or UNWIND yields no row starts no batch and is accepted. The neo4j
 * JDBC driver clears the database with {@code MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS} in an explicit
 * transaction, on an empty graph at the start of every test.
 */
class CallInTransactionsLazyRefusalIssue13872Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.getSchema().createVertexType("X"));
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
    return database.query("opencypher", "MATCH (x:X) RETURN count(x) AS c").next().<Number>getProperty("c").longValue();
  }
}
