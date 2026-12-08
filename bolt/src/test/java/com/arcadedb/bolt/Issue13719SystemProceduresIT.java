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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13719: {@code dbms.components()}, {@code dbms.info()}, {@code db.ping()} and {@code dbms.clientConfig()} answered
 * ProcedureNotFound anywhere but as a standalone statement. The statements of the report, through the Neo4j driver, in an
 * auto-commit query and in the read and write transactions of a driver.
 */
public class Issue13719SystemProceduresIT extends BaseBoltServerTest {
  // Set in the server's own configuration only, as server-configuration.json and every server of an in-JVM cluster do: the
  // static GlobalConfiguration value keeps the default, which is what a database opened by the server reads back
  private static final String SERVER_NAME = "issue13719-node";

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    config.setValue(GlobalConfiguration.SERVER_NAME, SERVER_NAME);
  }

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
  void chainedAfterUnwindWithAndInSubqueries() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      assertThat(session.run("UNWIND [1] AS x CALL dbms.components() YIELD name RETURN name").list(r -> r.get("name").asString()))
          .containsExactly("Neo4j Kernel");
      assertThat(session.run("WITH 1 AS x CALL dbms.info() YIELD id RETURN id").list()).hasSize(1);
      assertThat(session.run("CALL () { CALL db.ping() YIELD success RETURN success AS v } RETURN v").single().get("v").asBoolean())
          .isTrue();
      final List<Record> union = session.run("RETURN 1 AS v UNION CALL dbms.clientConfig() YIELD name AS v RETURN v").list();
      assertThat(union).hasSize(1);
    }
  }

  /** A driver's execute_read runs in a READ access mode transaction, where an unknown procedure used to read as a write. */
  @Test
  void inTheReadAndWriteTransactionsOfADriver() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      final String query = "UNWIND [1, 2] AS x CALL dbms.components() YIELD edition RETURN x, edition";
      final List<Record> read = session.executeRead(tx -> tx.run(query).list());
      final List<Record> written = session.executeWrite(tx -> tx.run(query).list());
      assertThat(read).hasSize(2);
      assertThat(written).hasSize(2);
      try (final var tx = session.beginTransaction()) {
        assertThat(tx.run("WITH 1 AS x CALL db.ping() YIELD success RETURN success").single().get("success").asBoolean()).isTrue();
        tx.commit();
      }
    }
  }

  /** The standalone forms keep answering as before, columns included when no row comes back. */
  @Test
  void theStandaloneFormsStillAnswer() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      final Result components = session.run("CALL dbms.components()");
      assertThat(components.keys()).containsExactly("name", "versions", "edition");
      final Record record = components.single();
      assertThat(record.get("name").asString()).isEqualTo("Neo4j Kernel");
      assertThat(record.get("versions").asList()).containsExactly("5.26.0");

      assertThat(session.run("CALL db.ping()").single().get("success").asBoolean()).isTrue();
      assertThat(session.run("CALL dbms.info() YIELD id, name RETURN id, name").list()).hasSize(1);

      final Result config = session.run("CALL dbms.clientConfig()");
      assertThat(config.keys()).containsExactly("name", "description", "value", "dynamic", "defaultValue", "startupValue",
          "explicitlySet", "validValues");
      assertThat(config.list()).isEmpty();

      assertThat(session.run("CALL dbms.components() YIELD versions, edition UNWIND versions AS version RETURN version, edition")
          .single().get("version").asString()).isEqualTo("5.26.0");
    }
  }

  /**
   * dbms.info names the server the statement runs on, by the name that server was configured with, whichever way the call is
   * reached: the standalone form used to read it from the server and must not start answering the static default.
   */
  @Test
  void dbmsInfoNamesTheServerItRunsOn() {
    assertThat(getServer(0).getServerName()).isEqualTo(SERVER_NAME);
    assertThat(GlobalConfiguration.SERVER_NAME.getValueAsString()).isNotEqualTo(SERVER_NAME);
    try (final Driver driver = driver(); final Session session = session(driver)) {
      for (final String query : List.of("CALL dbms.info()", "CALL dbms.info() YIELD id, name RETURN id, name",
          "UNWIND [1] AS x CALL dbms.info() YIELD id, name RETURN id, name")) {
        final Record record = session.run(query).single();
        assertThat(record.get("name").asString()).as(query).isEqualTo(SERVER_NAME);
        assertThat(record.get("id").asString()).as(query).isEqualTo("arcadedb-" + SERVER_NAME);
      }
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
