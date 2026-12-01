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

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The text of a statement is not a name: it was read into the same 32 KiB buffer, so a statement of 32,768 bytes or more (a
 * generated INSERT, a long IN list, a long literal) closed the connection of an extended-protocol client with a FATAL error and
 * failed a simple query with XX000, where PostgreSQL accepts up to 1 GB. It is now read as its bytes arrive and bounded by
 * {@link GlobalConfiguration#POSTGRES_MAX_PARAM_SIZE}.
 */
public class PostgresStatementTextLengthIT extends PostgresWireProtocolTestBase {
  private static final int LIMIT = 200_000;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // Read when the server starts, so it has to be in place before it comes up
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.setValue(LIMIT);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.reset();
    super.endTest();
  }

  /** The two protocols a JDBC driver speaks: Parse/Bind/Execute, and the simple Query message. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "extended", "simple" })
  void aStatementLongerThanTheReadBufferRuns(final String mode) throws Exception {
    try (final Connection connection = connect(mode)) {
      for (final int length : new int[] { 32_000, 32_768, 65_536, 150_000 }) {
        final String literal = "x".repeat(length);
        try (final Statement statement = connection.createStatement();
            final ResultSet resultSet = statement.executeQuery("SELECT '" + literal + "' AS v")) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getString("v")).as("a literal of %d characters", length).isEqualTo(literal);
        }
      }

      // A long IN list, the other way a statement grows: 8,000 numbers are about 50 KB of text
      final StringBuilder in = new StringBuilder("SELECT count(*) AS c FROM schema:types WHERE name IN ['none'");
      for (int i = 0; i < 8_000; i++)
        in.append(",'name").append(i).append('\'');
      in.append(']');
      assertThat(in.length()).isGreaterThan(32_768);
      for (int run = 0; run < 2; run++)
        try (final PreparedStatement statement = connection.prepareStatement(in.toString());
            final ResultSet resultSet = statement.executeQuery()) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getInt("c")).isZero();
        }
    }
  }

  @Test
  void aLongInsertStoresItsLiteral() throws Exception {
    final String literal = "y".repeat(100_000);
    try (final Connection connection = connect("extended"); final Statement statement = connection.createStatement()) {
      statement.execute("CREATE DOCUMENT TYPE LongText");
      statement.execute("INSERT INTO LongText SET v = '" + literal + "'");
      try (final ResultSet resultSet = statement.executeQuery("SELECT v FROM LongText")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getString("v")).isEqualTo(literal);
      }
    }
  }

  @Test
  void aSimpleQueryPastTheLimitIsRefusedAndTheConnectionStaysUsable() throws Exception {
    try (final Connection connection = connect("simple"); final Statement statement = connection.createStatement()) {
      assertThatThrownBy(() -> statement.executeQuery("SELECT '" + "x".repeat(LIMIT + 10) + "' AS v")).isInstanceOf(PSQLException.class)
          .satisfies(e -> {
            assertThat(((PSQLException) e).getSQLState()).isEqualTo("54000");
            assertThat(e.getMessage()).contains(GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.getKey());
          });

      // The text was read off the wire to its end, so the next message is read from its own boundary
      try (final ResultSet resultSet = statement.executeQuery("SELECT 1 AS one")) {
        assertThat(resultSet.next()).isTrue();
        assertThat(resultSet.getInt("one")).isEqualTo(1);
      }
    }
  }

  @Test
  void aParsePastTheLimitIsRefusedWithoutHoldingTheText() throws Exception {
    try (final Connection connection = connect("extended"); final Statement statement = connection.createStatement()) {
      assertThatThrownBy(() -> statement.executeQuery("SELECT '" + "x".repeat(LIMIT + 10) + "' AS v")).isInstanceOf(PSQLException.class)
          .satisfies(e -> assertThat(((PSQLException) e).getSQLState()).isEqualTo("54000"));
    }

    // The connection is closed, as it is for any other message that does not fit, and the server serves the next client
    try (final Connection connection = connect("extended"); final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SELECT 1 AS one")) {
      assertThat(resultSet.next()).isTrue();
    }
  }

  private Connection connect(final String mode) throws Exception {
    final Properties properties = new Properties();
    properties.setProperty("user", "root");
    properties.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    properties.setProperty("preferQueryMode", mode);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), properties);
  }
}
