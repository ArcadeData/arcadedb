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
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13921: {@code CALL dbms.showCurrentUser()} is the procedure of Neo4j that yields {@code (username, roles, flags)}; it answered the columns
 * of {@code SHOW CURRENT USER} ({@code user}, ...), so {@code YIELD username} was an undefined variable. The neo4j-migrations tool calls it as
 * {@code CALL dbms.showCurrentUser() YIELD username RETURN username} once it finds the procedure.
 */
public class BoltShowCurrentUserProcedureColumnsIT extends BaseBoltServerTest {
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
  void theProcedureYieldsUsernameRolesAndFlags() {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final List<Record> rows = session.run("CALL dbms.showCurrentUser() YIELD username, roles, flags RETURN username, roles, flags").list();
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().get("username").asString()).isEqualTo("root");
      assertThat(rows.getFirst().get("roles").asList()).containsExactly("admin");
      assertThat(rows.getFirst().get("flags").asList()).isEmpty();

      assertThat(session.run("CALL dbms.showCurrentUser() YIELD username RETURN username").single().get("username").asString())
          .isEqualTo("root");
    }
  }

  @Test
  void theProcedureAnswersItsOwnColumnsAndShowCurrentUserKeepsItsOwn() {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      // exactly the three of Neo4j's procedure: a client that reads the record by position, or all of it, gets nothing else
      assertThat(session.run("CALL dbms.showCurrentUser()").single().keys()).containsExactly("username", "roles", "flags");
      assertThat(session.run("CALL dbms.showCurrentUser() YIELD *").single().keys()).containsExactly("username", "roles", "flags");
      assertThat(session.run("SHOW CURRENT USER").single().keys()).containsExactly("user", "roles", "passwordChangeRequired", "suspended", "home");
    }
  }

  /** What SHOW PROCEDURES lists for the procedure is what the call answers: the signature is how a client learns what to YIELD. */
  @Test
  void showProceduresListsTheColumnsTheCallAnswers() {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final List<String> answered = session.run("CALL dbms.showCurrentUser()").single().keys();
      final Record listed = session.run("SHOW PROCEDURES YIELD name, signature WHERE name = 'dbms.showCurrentUser' RETURN signature").single();
      assertThat(listed.get("signature").asString()).isEqualTo(
          "dbms.showCurrentUser() :: (" + String.join(", ", answered.stream().map(column -> column + " :: ANY").toList()) + ")");
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS), Config.builder().withoutEncryption().build());
  }
}
