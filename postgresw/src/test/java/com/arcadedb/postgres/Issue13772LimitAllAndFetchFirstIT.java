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
package com.arcadedb.postgres;

import com.arcadedb.database.Database;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13772: over the Postgres wire protocol, the row-limiting forms PostgreSQL clients and ORMs emit beside
 * {@code LIMIT n OFFSET m} - {@code LIMIT ALL} and {@code FETCH { FIRST | NEXT } [n] { ROW | ROWS } ONLY} - were refused with a
 * syntax error. They are answered on both the simple and the extended query protocol.
 */
class Issue13772LimitAllAndFetchFirstIT extends PostgresWireProtocolTestBase {

  @BeforeEach
  void createSchema() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T13772");
      database.command("sql", "CREATE PROPERTY T13772.id INTEGER");
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO T13772 SET id = ?", i);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "simple", "extended" })
  void theRowLimitingFormsOfPostgresAreAnswered(final String mode) throws Exception {
    try (final Connection connection = connect(mode)) {
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id LIMIT ALL")).containsExactly(0, 1, 2, 3, 4);
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id LIMIT ALL OFFSET 3")).containsExactly(3, 4);
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id OFFSET 1 FETCH FIRST 2 ROWS ONLY")).containsExactly(1, 2);
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id FETCH NEXT 2 ROWS ONLY")).containsExactly(0, 1);
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id FETCH FIRST ROW ONLY")).containsExactly(0);
      // the full SQL:2008 shape ORMs emit, with the ROWS noise word on OFFSET too
      assertThat(ids(connection, "SELECT id FROM T13772 ORDER BY id OFFSET 2 ROWS FETCH NEXT 2 ROWS ONLY")).containsExactly(2, 3);
    }
  }

  /** Bound parameters travel as such on the extended protocol only: the simple one inlines them into the text. */
  @Test
  void fetchFirstTakesBoundParameters() throws Exception {
    try (final Connection connection = connect("extended");
        final PreparedStatement statement = connection.prepareStatement(
            "SELECT id FROM T13772 ORDER BY id OFFSET ? ROWS FETCH FIRST ? ROWS ONLY")) {
      statement.setInt(1, 2);
      statement.setInt(2, 2);
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = statement.executeQuery()) {
        while (rs.next())
          ids.add(rs.getInt(1));
      }
      assertThat(ids).containsExactly(2, 3);
    }
  }

  private static List<Integer> ids(final Connection connection, final String query) throws Exception {
    final List<Integer> ids = new ArrayList<>();
    try (final Statement statement = connection.createStatement(); final ResultSet rs = statement.executeQuery(query)) {
      while (rs.next())
        ids.add(rs.getInt(1));
    }
    return ids;
  }

  private Connection connect(final String mode) throws Exception {
    final Properties properties = new Properties();
    properties.setProperty("user", "root");
    properties.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    properties.setProperty("sslmode", "disable");
    // simple: every statement is a 'Q' message; extended: Parse/Bind/Describe/Execute
    properties.setProperty("preferQueryMode", mode);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), properties);
  }
}
