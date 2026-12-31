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
package com.arcadedb.mcp;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.mcp.tools.ExecuteCommandTool;
import com.arcadedb.mcp.tools.MCPToolUtils;
import com.arcadedb.mcp.tools.UpsertEntityTool;
import com.arcadedb.mcp.tools.UpsertRelationshipTool;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The tools that write follow the MCP configuration in what they answer and in the principal they run as: with
 * {@code allowReads=false} a write answers the affected count and no record, and with {@code allowAdmin=false} the
 * principal is not the server administrator.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MCPConfiguredPermissionsInWritesTest extends BaseGraphServerTest {
  private MCPConfiguration   config;
  private ServerSecurityUser root;

  @BeforeEach
  void setupMCP() {
    config = MCPPlugin.of(getServer(0)).getConfiguration();
    config.setEnabled(true);
    config.setAllowReads(false);
    config.setAllowInsert(true);
    config.setAllowUpdate(true);
    config.setAllowDelete(true);
    config.setAllowSchemaChange(false);
    config.setAllowAdmin(false);
    config.setAllowedUsers(List.of("root"));
    root = getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);

    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType("McpCustomer");
    database.getSchema().createVertexType("McpNote");
    database.getSchema().createEdgeType("McpKnows");
    database.transaction(() -> {
      for (int i = 1; i <= 3; i++)
        database.newVertex("McpCustomer").set("id", i).set("card", "stored-" + i).save();
    });
  }

  @AfterEach
  void unbind() {
    // the tools bind their principal on the calling thread: the dispatcher clears it, a direct call does not
    DatabaseContext.INSTANCE.removeCurrentThreadContexts();
  }

  @Test
  void cypherWritesAnswerTheCountAndNoRecord() {
    assertCountOnly(command("cypher", "CREATE (n:McpNote) WITH n MATCH (c:McpCustomer) RETURN c.card AS card"), 3);
    assertCountOnly(command("cypher", "MATCH (c:McpCustomer) SET c.seen = true RETURN c"), 3);
    assertCountOnly(command("cypher", "MERGE (c:McpCustomer {id: 1}) RETURN c"), 1);
  }

  @Test
  void sqlWritesAnswerTheAffectedCountAndNoRecord() {
    assertCountOnly(command("sql", "UPDATE McpCustomer SET seen = true"), 3);
    assertCountOnly(command("sql", "UPDATE McpCustomer SET seen = false RETURN AFTER"), 3);
    assertCountOnly(command("sql", "INSERT INTO McpNote FROM SELECT card FROM McpCustomer"), 3);
    assertCountOnly(command("sql", "INSERT INTO McpNote SET card = 'x'"), 1);
    assertCountOnly(command("sql", "DELETE FROM McpNote"), 4);
    // a count the caller aliased is a value of a record, not the affected count
    assertCountOnly(command("sql", "UPDATE McpCustomer SET seen = true RETURN AFTER id AS count"), 3);
  }

  @Test
  void theWritesAreApplied() {
    command("sql", "UPDATE McpCustomer SET seen = true");

    DatabaseContext.INSTANCE.removeCurrentThreadContexts();
    assertThat(getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM McpCustomer WHERE seen = true").stream().count())
        .isEqualTo(3);
  }

  @Test
  void upsertEntityAnswersTheCountAndNoRecord() {
    final JSONObject result = UpsertEntityTool.execute(getServer(0), root, new JSONObject()
        .put("database", getDatabaseName())
        .put("typeName", "McpCustomer")
        .put("matchKeys", new JSONObject().put("id", 1)), config);

    assertCountOnly(result, 1);
  }

  @Test
  void upsertRelationshipAnswersTheCountAndNoRecord() {
    final JSONObject result = UpsertRelationshipTool.execute(getServer(0), root, new JSONObject()
        .put("database", getDatabaseName())
        .put("fromType", "McpCustomer")
        .put("fromMatchKeys", new JSONObject().put("id", 1))
        .put("toType", "McpCustomer")
        .put("toMatchKeys", new JSONObject().put("id", 2))
        .put("relType", "McpKnows"), config);

    assertCountOnly(result, 1);
  }

  @Test
  void recordsAreAnsweredWhenReadsAreAllowed() {
    config.setAllowReads(true);

    final JSONObject result = command("cypher", "MATCH (c:McpCustomer) SET c.seen = true RETURN c.card AS card");
    assertThat(result.getInt("count")).isEqualTo(3);
    assertThat(result.getJSONArray("records").length()).isEqualTo(3);
  }

  @Test
  void thePrincipalIsTheServerAdministratorOnlyWithAllowAdmin() {
    for (final boolean allowSchemaChange : new boolean[] { false, true }) {
      config.setAllowSchemaChange(allowSchemaChange);

      config.setAllowAdmin(false);
      assertThat(boundPrincipal().isServerAdministrator()).as("allowSchemaChange=" + allowSchemaChange).isFalse();

      config.setAllowAdmin(true);
      assertThat(boundPrincipal().isServerAdministrator()).as("allowSchemaChange=" + allowSchemaChange).isTrue();
    }
  }

  private SecurityDatabaseUser boundPrincipal() {
    final Database database = MCPToolUtils.resolveDatabase(getServer(0), root, getDatabaseName(), config,
        MCPToolUtils.RequiredAccess.ACCESS).database();
    return DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath()).getCurrentUser();
  }

  private JSONObject command(final String language, final String command) {
    return ExecuteCommandTool.execute(getServer(0), root, new JSONObject()
        .put("database", getDatabaseName())
        .put("language", language)
        .put("command", command), config);
  }

  private static void assertCountOnly(final JSONObject result, final int count) {
    assertThat(result.getJSONArray("records").length()).as(result.toString()).isZero();
    assertThat(result.getInt("count")).as(result.toString()).isEqualTo(count);
  }
}
