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
import org.neo4j.driver.exceptions.ClientException;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #14061: every statement that started with {@code show database} was answered as the full database listing, whatever
 * followed it. The name {@code SHOW DATABASES <name>} selects was ignored, and text that is no part of the command was not a syntax
 * error.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue14061BoltShowDatabasesNameIT extends BaseBoltServerTest {
  private static final String SYNTAX_ERROR = "Neo.ClientError.Statement.SyntaxError";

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

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
  }

  /** Text that is no part of {@code SHOW DATABASES} is a syntax error, not the listing. */
  @Test
  void trailingTextIsASyntaxError() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      for (final String query : List.of("SHOW DATABASES garbage garbage", "SHOW DATABASES * name RETURN count(*) AS c", "SHOW DATABASES )",
          "SHOW DATABASES " + getDatabaseName() + " garbage", "SHOW DATABASES garbage garbage YIELD name", "SHOW DATABASES nosuchdb YIELD name garbage", "SHOW DATABASES a.b.", "SHOW DATABASES 5",
          "SHOW DATABASES x ; SHOW DATABASES", "SHOW DATABASES UNION SHOW DATABASES")) {
        final ClientException refused = catchThrowableOfType(ClientException.class, () -> session.run(query).list());
        assertThat(refused).as(query).isNotNull();
        assertThat(refused.code()).as(query).isEqualTo(SYNTAX_ERROR);
      }
      // the session serves the next statement
      assertThat(session.run("SHOW DATABASES").list()).isNotEmpty();
    }
  }

  /** What is only the prefix of another word is no SHOW DATABASES either. */
  @Test
  void aLongerKeywordIsNotTheListing() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      for (final String query : List.of("SHOW DATABASESX", "SHOW DATABASE_LIST", "SHOW DATABASE1 YIELD name")) {
        final ClientException refused = catchThrowableOfType(ClientException.class, () -> session.run(query).list());
        assertThat(refused).as(query).isNotNull();
        assertThat(refused.code()).as(query).isEqualTo(SYNTAX_ERROR);
      }
    }
  }

  /** The name selects the database, with or without a YIELD or a WHERE, as a parameter, quoted, and for the virtual system database. */
  @Test
  void theNameSelectsTheDatabase() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      final String name = getDatabaseName();
      assertThat(session.run("SHOW DATABASES").list()).hasSizeGreaterThan(1);

      for (final String query : List.of("SHOW DATABASES " + name, "SHOW DATABASE " + name, "SHOW DATABASES `" + name + "`",
          "SHOW DATABASES " + name + ";", "/* probe */ SHOW DATABASES " + name, "SHOW DATABASES " + name + " YIELD name",
          "SHOW DATABASES " + name + " WHERE name <> 'nothing'", "SHOW DATABASES " + name + " YIELD name WHERE name = '" + name + "' RETURN name")) {
        final List<Record> rows = session.run(query).list();
        assertThat(rows).as(query).hasSize(1);
        assertThat(rows.getFirst().get("name").asString()).as(query).isEqualTo(name);
      }

      final List<Record> byParameter = session.run("SHOW DATABASES $db YIELD name", Map.of("db", name)).list();
      assertThat(byParameter).hasSize(1);
      assertThat(byParameter.getFirst().get("name").asString()).isEqualTo(name);

      // a parameter named like a clause, and a character outside the Basic Multilingual Plane in front of the tail
      assertThat(session.run("SHOW DATABASES $where YIELD name", Map.of("where", name)).list()).hasSize(1);
      final String emoji = "😀";
      assertThat(session.run("SHOW DATABASES /*" + emoji + "*/ " + name + ";").list()).hasSize(1);
      final List<Record> afterEmoji = session.run("SHOW DATABASES /*" + emoji + "*/ " + name + " YIELD name WHERE name = '" + name + "'").list();
      assertThat(afterEmoji).hasSize(1);
      assertThat(afterEmoji.getFirst().get("name").asString()).isEqualTo(name);

      final List<Record> system = session.run("SHOW DATABASES system").list();
      assertThat(system).hasSize(1);
      assertThat(system.getFirst().get("name").asString()).isEqualTo("system");
    }
  }

  /** A name that is no database answers no row, columns included, so a bootstrap can tell the two answers apart. */
  @Test
  void aNameThatIsNoDatabaseAnswersNoRows() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      assertThat(session.run("SHOW DATABASES nosuchdb").list()).isEmpty();
      assertThat(session.run("SHOW DATABASES nosuchdb YIELD name").list()).isEmpty();
      assertThat(session.run("SHOW DATABASES `no such db`").list()).isEmpty();
      assertThat(session.run("SHOW DATABASES $db", Map.of("db", "nosuchdb")).list()).isEmpty();
      assertThat(session.run("SHOW DATABASES nosuchdb").keys()).contains("name", "type", "currentStatus");
    }
  }

  /** A parameter that is not bound is a missing parameter, and one that is no string cannot name a database. */
  @Test
  void aParameterThatIsNotAStringNameIsRefused() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      final ClientException missing = catchThrowableOfType(ClientException.class, () -> session.run("SHOW DATABASES $db").list());
      assertThat(missing).isNotNull();
      assertThat(missing.code()).isEqualTo("Neo.ClientError.Statement.ParameterMissing");

      final ClientException notAString = catchThrowableOfType(ClientException.class,
          () -> session.run("SHOW DATABASES $db", Map.of("db", 5)).list());
      assertThat(notAString).isNotNull();
      assertThat(notAString.code()).isEqualTo("Neo.ClientError.Statement.SemanticError");
    }
  }

  /** The bare command and the two calls that are the same listing answer every database, as before. */
  @Test
  void theBareCommandAndTheCallsAreUnchanged() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase("system"))) {
      final List<Record> all = session.run("SHOW DATABASES").list();
      assertThat(all).hasSizeGreaterThan(1);
      assertThat(session.run("SHOW DATABASES;").list()).hasSameSizeAs(all);
      assertThat(session.run("SHOW DATABASE").list()).hasSameSizeAs(all);
      assertThat(session.run("show   databases").list()).hasSameSizeAs(all);
      assertThat(session.run("CALL dbms.listDatabases()").list()).hasSameSizeAs(all);
      assertThat(session.run("SHOW DATABASES YIELD name WHERE name = 'system'").list()).hasSize(1);
    }
  }
}
