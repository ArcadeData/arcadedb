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

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.TransactionConfig;
import org.neo4j.driver.exceptions.ClientException;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #13717: what a client reads when its `tx_timeout` stops a statement. A live Neo4j 5.26.33 answers
 * {@code Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration} to both an explicit transaction and an auto-commit query
 * (the code is spelled out here, not read from {@link BoltErrorCodes}, so the test pins what the server answers on the wire).
 */
public class Issue13717BoltTransactionTimedOutIT extends BaseBoltServerTest {

  private static final String NEO4J_5_26_CODE = "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration";
  private static final String LONG_QUERY =
      "UNWIND range(1, 5000) AS a UNWIND range(1, 5000) AS b WITH a, b WHERE (a + b) % 7 = 0 RETURN count(*) AS c";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aStatementOfAnExplicitTransactionPastItsTimeoutIsAnsweredWithTheClientConfigurationCode() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      final ClientException stopped = catchThrowableOfType(ClientException.class,
          () -> session.executeRead(tx -> tx.run(LONG_QUERY).consume(), TransactionConfig.builder().withTimeout(Duration.ofMillis(50)).build()));

      assertThat(stopped).isNotNull();
      assertThat(stopped.code()).isEqualTo(NEO4J_5_26_CODE);
    }
  }

  @Test
  void anAutoCommitQueryPastItsTimeoutIsAnsweredWithTheClientConfigurationCode() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      final ClientException stopped = catchThrowableOfType(ClientException.class,
          () -> session.run(LONG_QUERY, TransactionConfig.builder().withTimeout(Duration.ofMillis(50)).build()).consume());

      assertThat(stopped).isNotNull();
      assertThat(stopped.code()).isEqualTo(NEO4J_5_26_CODE);
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().withMaxTransactionRetryTime(0, TimeUnit.MILLISECONDS).build());
  }

  private Session session(final Driver driver) {
    return driver.session(SessionConfig.forDatabase(getDatabaseName()));
  }
}
