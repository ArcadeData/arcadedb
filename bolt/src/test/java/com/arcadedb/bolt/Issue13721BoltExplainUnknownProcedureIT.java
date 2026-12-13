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
import org.neo4j.driver.exceptions.ClientException;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #13721: over Bolt, {@code EXPLAIN} of a {@code CALL} that names a procedure nothing answers is refused with
 * {@code Neo.ClientError.Procedure.ProcedureNotFound}, as Neo4j refuses it while it plans, instead of answering a plan. This is
 * the probe Neo4j-Migrations sends to learn whether the server has {@code dbms.procedures()}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class Issue13721BoltExplainUnknownProcedureIT extends BaseBoltServerTest {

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
  void explainOfAnUnknownProcedureIsProcedureNotFound() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      for (final String query : new String[] { "EXPLAIN CALL dbms.procedures() YIELD name RETURN count(*)",
          "EXPLAIN CALL nosuch.proc() YIELD x RETURN x", "EXPLAIN UNWIND [1] AS i CALL nosuch.proc() YIELD x RETURN x" }) {
        final ClientException autoCommit = catchThrowableOfType(ClientException.class, () -> session.run(query).consume());
        assertThat(autoCommit).as(query).isNotNull();
        assertThat(autoCommit.code()).as(query).isEqualTo(BoltErrorCodes.PROCEDURE_NOT_FOUND_ERROR);

        final ClientException read = catchThrowableOfType(ClientException.class,
            () -> session.executeRead(tx -> tx.run(query).consume()));
        assertThat(read).as(query).isNotNull();
        assertThat(read.code()).as(query).isEqualTo(BoltErrorCodes.PROCEDURE_NOT_FOUND_ERROR);
      }

      // a procedure that is there is still planned, and the session goes on
      session.run("EXPLAIN CALL db.labels() YIELD label RETURN label").consume();
      assertThat(session.run("RETURN 42 AS v").single().get("v").asLong()).isEqualTo(42L);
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
