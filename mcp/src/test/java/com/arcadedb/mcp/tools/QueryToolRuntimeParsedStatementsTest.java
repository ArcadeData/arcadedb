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
package com.arcadedb.mcp.tools;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.mcp.MCPConfiguration;
import com.arcadedb.mcp.MCPPlugin;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code query} and {@code execute_command} tools classify a statement before it runs, and a configuration that allows reads
 * only keeps the records as they are. What a statement runs without naming it, the text of an {@code eval()} condition and the
 * body of a library function it calls, is part of that classification: a text that writes is refused, a function that writes is
 * a write, and nothing is written.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class QueryToolRuntimeParsedStatementsTest extends BaseGraphServerTest {
  private static final String LIBRARY = "mcplib";

  private MCPConfiguration   config;
  private ServerSecurityUser user;

  @BeforeEach
  void setupMCP() {
    config = MCPPlugin.of(getServer(0)).getConfiguration();
    config.setEnabled(true);
    config.setAllowReads(true);
    config.setAllowInsert(false);
    config.setAllowUpdate(false);
    config.setAllowDelete(false);
    config.setAllowSchemaChange(false);
    config.setAllowAdmin(false);
    config.setAllowedUsers(List.of("root"));
    final JSONObject clearOverrides = new JSONObject();
    clearOverrides.put("databases", (Object) null);
    config.updateFrom(clearOverrides);
    user = getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);

    db().command("sql", "DEFINE FUNCTION " + LIBRARY + ".add \"INSERT INTO " + VERTEX1_TYPE_NAME
        + " SET name = 'added'\" LANGUAGE sql");
    db().command("sql", "DEFINE FUNCTION " + LIBRARY + ".total \"SELECT count(*) AS c FROM " + VERTEX1_TYPE_NAME
        + "\" LANGUAGE sql");
  }

  @AfterEach
  void unbind() {
    // the tools bind their principal on the calling thread; the dispatcher clears it, a direct call does not
    DatabaseContext.INSTANCE.removeCurrentThreadContexts();
    db().command("sql", "DELETE FUNCTION " + LIBRARY + ".add");
    db().command("sql", "DELETE FUNCTION " + LIBRARY + ".total");
  }

  private Database db() {
    return getServerDatabase(0, getDatabaseName());
  }

  private JSONObject query(final String text) {
    return QueryTool.execute(getServer(0), user,
        new JSONObject().put("database", getDatabaseName()).put("language", "sql").put("query", text), config);
  }

  private JSONObject command(final String text) {
    return ExecuteCommandTool.execute(getServer(0), user,
        new JSONObject().put("database", getDatabaseName()).put("language", "sql").put("command", text), config);
  }

  private long vertices() {
    return db().countType(VERTEX1_TYPE_NAME, true);
  }

  @Test
  void aConditionThatWritesIsRefusedByBothTools() {
    final long before = vertices();

    for (final String condition : new String[] { "(DELETE FROM " + VERTEX1_TYPE_NAME + ") IS NOT NULL",
        "(INSERT INTO " + VERTEX1_TYPE_NAME + " SET name = 'added') IS NOT NULL",
        "(UPDATE " + VERTEX1_TYPE_NAME + " SET name = 'changed') IS NOT NULL" }) {
      final String statement = "SELECT eval(\"" + condition + "\") AS done";
      assertThatThrownBy(() -> query(statement)).as(statement).hasMessageContaining("cannot contain a statement that writes");
      assertThatThrownBy(() -> command(statement)).as(statement).hasMessageContaining("cannot contain a statement that writes");
    }

    assertThat(vertices()).isEqualTo(before);
  }

  @Test
  void aConditionThatOnlyReadsIsStillAnswered() {
    final JSONObject answer = query("SELECT eval(\"(SELECT count(*) AS c FROM " + VERTEX1_TYPE_NAME + ") IS NOT NULL\") AS done");
    assertThat(answer.getInt("count")).isEqualTo(1);
  }

  @Test
  void aFunctionThatWritesIsRefusedByBothTools() {
    final long before = vertices();
    final String statement = "SELECT `" + LIBRARY + ".add`() AS r";

    assertThatThrownBy(() -> query(statement)).isInstanceOf(SecurityException.class).hasMessageContaining("execute_command");
    assertThatThrownBy(() -> command(statement)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("Insert operations are not allowed");

    final String insideCondition = "SELECT eval(\"`" + LIBRARY + ".add`() IS NOT NULL\") AS done";
    assertThatThrownBy(() -> query(insideCondition)).hasMessageContaining("cannot contain a statement that writes");
    assertThatThrownBy(() -> command(insideCondition)).hasMessageContaining("cannot contain a statement that writes");

    assertThat(vertices()).isEqualTo(before);
  }

  @Test
  void aFunctionThatOnlyReadsIsStillAnswered() {
    assertThat(query("SELECT `" + LIBRARY + ".total`() AS r").getInt("count")).isEqualTo(1);
    assertThat(command("SELECT `" + LIBRARY + ".total`() AS r").getInt("count")).isEqualTo(1);
  }

  @Test
  void aConfigurationThatAllowsInsertsStillRunsAFunctionThatWrites() {
    config.setAllowInsert(true);
    final long before = vertices();

    assertThat(command("SELECT `" + LIBRARY + ".add`() AS r").getInt("count")).isEqualTo(1);

    assertThat(vertices()).isEqualTo(before + 1);
  }
}
