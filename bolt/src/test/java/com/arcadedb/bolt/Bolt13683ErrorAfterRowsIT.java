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
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.exceptions.ClientException;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #13683 over the wire: the RUN of a statement whose later row fails succeeds, the rows before the failing one reach the
 * driver, and the failure comes when the driver reaches the failing row, as on Neo4j (testkit
 * {@code test_session_run.test_recover_from_fail_on_streaming}). Before the fix the RUN itself answered the failure.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Bolt13683ErrorAfterRowsIT extends BaseBoltServerTest {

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
  void theRowsBeforeTheFailingOneReachTheDriverWithTheDefaultFetchSize() {
    assertRowsThenArithmeticError(SessionConfig.forDatabase(getDatabaseName()));
  }

  @Test
  void theRowsBeforeTheFailingOneReachTheDriverOneRowPerPull() {
    assertRowsThenArithmeticError(SessionConfig.builder().withDatabase(getDatabaseName()).withFetchSize(1).build());
  }

  private void assertRowsThenArithmeticError(final SessionConfig sessionConfig) {
    try (final Driver driver = GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
        final Session session = driver.session(sessionConfig)) {
      final List<Long> seen = new ArrayList<>();
      final Throwable failure = catchThrowable(() -> {
        final Result result = session.run("UNWIND [1, 2, 0, 5] AS x RETURN 10 / x AS v");
        while (result.hasNext())
          seen.add(result.next().get("v").asLong());
      });

      assertThat(seen).containsExactly(10L, 5L);
      assertThat(failure).isInstanceOf(ClientException.class);
      assertThat(((ClientException) failure).code()).isEqualTo("Neo.ClientError.Statement.ArithmeticError");

      // The session recovers: the next statement runs
      assertThat(session.run("RETURN 1 AS one").single().get("one").asLong()).isEqualTo(1L);
    }
  }
}
