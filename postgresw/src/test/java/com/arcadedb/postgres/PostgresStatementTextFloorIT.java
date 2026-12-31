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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link GlobalConfiguration#POSTGRES_MAX_PARAM_SIZE} bounded a bind parameter only, and a statement text of up to 32,767 bytes ran
 * whatever its value. Now that it bounds the statement text too (issue #14305), a server that lowered it for its parameters must
 * not start refusing the statements it ran before: the statement limit is never less than those 32,767 bytes.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class PostgresStatementTextFloorIT extends PostgresWireProtocolTestBase {
  private static final int PARAM_LIMIT     = 4_096;
  // The longest text the 32 KiB read buffer took, its terminator apart
  private static final int STATEMENT_FLOOR = 32 * 1024 - 1;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // Read when the server starts, so it has to be in place before it comes up
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.setValue(PARAM_LIMIT);
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.POSTGRES_MAX_PARAM_SIZE.reset();
    super.endTest();
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "extended", "simple" })
  void aStatementLongerThanALoweredParameterLimitStillRuns(final String mode) throws Exception {
    final String prefix = "SELECT '";
    final String suffix = "' AS v";
    try (final Connection connection = connect(mode); final Statement statement = connection.createStatement()) {
      // Past the parameter limit, and up to the last byte the read buffer took
      for (final int textLength : new int[] { 10_000, STATEMENT_FLOOR }) {
        final String literal = "x".repeat(textLength - prefix.length() - suffix.length());
        try (final ResultSet resultSet = statement.executeQuery(prefix + literal + suffix)) {
          assertThat(resultSet.next()).isTrue();
          assertThat(resultSet.getString("v")).as("a statement of %d bytes", textLength).isEqualTo(literal);
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "extended", "simple" })
  void aStatementOneBytePastTheFloorIsRefused(final String mode) throws Exception {
    final String prefix = "SELECT '";
    final String suffix = "' AS v";
    final String literal = "x".repeat(STATEMENT_FLOOR + 1 - prefix.length() - suffix.length());
    try (final Connection connection = connect(mode); final Statement statement = connection.createStatement()) {
      assertThatThrownBy(() -> statement.executeQuery(prefix + literal + suffix)).isInstanceOf(PSQLException.class)
          .satisfies(e -> {
            assertThat(((PSQLException) e).getSQLState()).isEqualTo("54000");
            assertThat(e.getMessage()).contains(String.valueOf(STATEMENT_FLOOR));
          });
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
