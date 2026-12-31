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
package com.arcadedb.bolt;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.TimeoutException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13717: a statement or transaction stopped by a timeout is answered with the code a live Neo4j 5.26 answers it with,
 * {@code Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration}, for the `tx_timeout` of the client and for the
 * server's own `db.transaction.timeout` alike. Not the plain {@code TransactionTimedOut} the documentation lists, which no timeout of
 * Neo4j 5.26 produced.
 */
class Issue13717BoltTransactionTimedOutCodeTest {

  private static final String NEO4J_5_26_CODE = "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration";

  @Test
  void theTimeoutCodeIsTheOneNeo4j526Answers() {
    assertThat(BoltErrorCodes.TRANSACTION_TIMED_OUT_ERROR).isEqualTo(NEO4J_5_26_CODE);
  }

  @Test
  void aDeadlineTheEngineEnforcedIsAnsweredWithIt() {
    assertThat(BoltNetworkExecutor.classifyExecutionError(new TimeoutException("the command exceeded the arcadedb.command.timeout of 1000ms"),
        BoltErrorCodes.DATABASE_ERROR)).isEqualTo(NEO4J_5_26_CODE);
    // through the wrapper a query engine puts around every failure of a statement
    assertThat(BoltNetworkExecutor.classifyExecutionError(
        new CommandExecutionException("Error executing Cypher command", new TimeoutException("deadline exceeded")),
        BoltErrorCodes.DATABASE_ERROR)).isEqualTo(NEO4J_5_26_CODE);
  }

  @Test
  void aLockTimeoutIsStillAConflictToRetry() {
    assertThat(BoltNetworkExecutor.classifyExecutionError(new LockTimeoutException("Timeout on acquiring lock"), BoltErrorCodes.DATABASE_ERROR))
        .isEqualTo(BoltErrorCodes.TRANSIENT_CONFLICT_ERROR);
  }
}
