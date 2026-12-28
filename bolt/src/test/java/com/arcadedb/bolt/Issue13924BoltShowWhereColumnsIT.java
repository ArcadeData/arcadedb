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
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13924: over Bolt a {@code SHOW INDEXES} / {@code CONSTRAINTS} / {@code TRANSACTIONS} / {@code FUNCTIONS} /
 * {@code PROCEDURES} with a {@code WHERE} and no {@code YIELD} answered every column of the command, where Neo4j answers the default
 * ones: a driver that reads the columns by position, or prints them, saw the extra ones. The {@code WHERE} may still read any column.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue13924BoltShowWhereColumnsIT extends BaseBoltServerTest {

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
  void indexesAndConstraintsWithAWhereAnswerTheDefaultColumns() {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      session.run("CREATE CONSTRAINT con13924 FOR (n:Show13924) REQUIRE n.a IS UNIQUE").consume();
      session.run("CREATE INDEX idx13924 FOR (n:Show13924) ON (n.b)").consume();
    }

    final List<String> indexColumns = keys("SHOW INDEXES");
    assertThat(indexColumns).hasSize(12);
    assertThat(keys("SHOW INDEXES WHERE type = 'RANGE'")).isEqualTo(indexColumns);
    assertThat(keys("SHOW INDEXES WHERE name = 'idx13924'")).isEqualTo(indexColumns);
    // the WHERE reads a column that is not a default one
    assertThat(keys("SHOW INDEXES WHERE createStatement CONTAINS 'idx13924'")).isEqualTo(indexColumns);
    assertThat(rows("SHOW INDEXES WHERE createStatement CONTAINS 'idx13924'")).hasSize(1);
    // no row: the columns are reported all the same
    assertThat(keys("SHOW INDEXES WHERE name = 'no-such-index'")).isEqualTo(indexColumns);

    final List<String> constraintColumns = keys("SHOW CONSTRAINTS");
    assertThat(constraintColumns).hasSize(8);
    assertThat(keys("SHOW CONSTRAINTS WHERE type = 'UNIQUENESS'")).isEqualTo(constraintColumns);
    assertThat(keys("SHOW CONSTRAINTS WHERE createStatement CONTAINS 'con13924'")).isEqualTo(constraintColumns);
    assertThat(rows("SHOW CONSTRAINTS WHERE createStatement CONTAINS 'con13924'")).hasSize(1);
    assertThat(keys("SHOW CONSTRAINTS WHERE name = 'no-such-constraint'")).isEqualTo(constraintColumns);
  }

  @Test
  void routinesAndTransactionsWithAWhereAnswerTheDefaultColumns() {
    assertThat(keys("SHOW FUNCTIONS WHERE name = 'abs'")).containsExactly("name", "category", "description");
    assertThat(keys("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).containsExactly("name", "category", "description");
    assertThat(rows("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).hasSize(1);
    assertThat(keys("SHOW PROCEDURES WHERE name = 'db.labels'")).containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(keys("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'"))
        .containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(rows("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'")).hasSize(1);

    assertThat(keys("SHOW TRANSACTIONS WHERE true")).isEqualTo(keys("SHOW TRANSACTIONS"));
    assertThat(keys("SHOW TRANSACTIONS WHERE true")).hasSize(10);
  }

  /** A {@code YIELD} chooses its own columns and {@code YIELD *} reaches all of them, with or without a {@code WHERE}. */
  @Test
  void aYieldKeepsChoosingItsColumns() {
    assertThat(keys("SHOW FUNCTIONS YIELD name WHERE name = 'abs'")).containsExactly("name");
    assertThat(keys("SHOW FUNCTIONS YIELD * WHERE name = 'abs'")).hasSize(12);
    assertThat(keys("SHOW PROCEDURES YIELD * WHERE name = 'db.labels'")).hasSize(13);
  }

  private List<String> keys(final String statement) {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final Result result = session.run(statement);
      final List<String> keys = result.keys();
      result.consume();
      return keys;
    }
  }

  private List<Record> rows(final String statement) {
    try (final Driver driver = driver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      return session.run(statement).list();
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
  }
}
