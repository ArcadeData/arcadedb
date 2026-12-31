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
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement over {@link GlobalConfiguration#QUERY_MAX_STATEMENT_LENGTH} is refused on the simple and on the extended protocol,
 * whether the engine or the emulated catalog answers it, and the connection stays usable.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresStatementLengthLimitIT extends PostgresWireProtocolTestBase {
  @Test
  void aLongerStatementIsRefused() throws Exception {
    getServerDatabase(0, getDatabaseName()).getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH, 1000L);
    final String comment = " /*" + "x".repeat(1000) + "*/";

    for (final String mode : new String[] { "simple", "extended" })
      try (final Connection conn = getConnection(mode); final Statement st = conn.createStatement()) {
        for (final String query : List.of("SELECT 1 AS one", "{opencypher}RETURN 1 AS one", "SELECT typname FROM pg_catalog.pg_type"))
          assertThatThrownBy(() -> st.executeQuery(query + comment)).as(mode + ": " + query).isInstanceOf(SQLException.class)
              .hasMessageContaining("arcadedb.queryMaxStatementLength");

        try (final ResultSet rs = st.executeQuery("SELECT 1 AS one")) {
          assertThat(rs.next()).isTrue();
          assertThat(rs.getInt("one")).isEqualTo(1);
        }
      }
  }

  private Connection getConnection(final String mode) throws Exception {
    Class.forName("org.postgresql.Driver");
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("ssl", "false");
    // simple: every statement is a 'Q' message; extended: Parse/Bind/Describe/Execute
    props.setProperty("preferQueryMode", mode);
    return DriverManager.getConnection(getServerPostgresJdbcUrl(), props);
  }
}
