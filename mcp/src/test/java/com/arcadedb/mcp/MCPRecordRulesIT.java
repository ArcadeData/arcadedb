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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The principal an MCP tool runs as is wrapped when the configuration does not allow schema changes (the default), and the wrapper
 * must carry the record and property read rules of the caller's group: a user the rules narrow sees through MCP what it sees over
 * every other surface.
 */
class MCPRecordRulesIT extends BaseGraphServerTest {
  private static final String USER     = "mcp-ruled";
  private static final String PASSWORD = "mcpruledpass1";
  private static final String GROUP    = "mcpRuled";
  private static final String TYPE     = "McpRuledDoc";

  @Test
  void aUserUnderRecordAndPropertyRulesSeesOnlyWhatTheRulesAllowThroughMcp() throws Exception {
    final MCPConfiguration mcp = MCPPlugin.of(getServer(0)).getConfiguration();
    final boolean savedEnabled = mcp.isEnabled();
    final List<String> savedUsers = mcp.getAllowedUsers();
    final ServerSecurity security = getServer(0).getSecurity();
    final Database database = getServerDatabase(0, getDatabaseName());
    try {
      database.getSchema().createDocumentType(TYPE);
      database.transaction(() -> {
        database.newDocument(TYPE).set("name", "a").set("secret", false).set("ssn", "1").save();
        database.newDocument(TYPE).set("name", "b").set("secret", false).set("ssn", "2").save();
        database.newDocument(TYPE).set("name", "s").set("secret", true).set("ssn", "3").save();
      });

      mcp.setEnabled(true);
      mcp.setAllowedUsers(List.of("*"));
      assertThat(mcp.isAllowSchemaChange()).as("the default configuration wraps the principal").isFalse();

      final JSONObject entry = new JSONObject()
          .put("access", new JSONArray().put("readRecord"))
          .put("privileges", new JSONArray()
              .put(new JSONObject().put("effect", "deny").put("action", "readRecord")
                  .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true)))
              .put(new JSONObject().put("effect", "deny").put("action", "readProperty")
                  .put("properties", new JSONArray().put("ssn"))));
      new ServerControlPlane(getServer(0)).saveGroup(getDatabaseName(), GROUP,
          new JSONObject().put("access", new JSONArray()).put("types", new JSONObject().put("*", entry)));
      if (security.existsUser(USER))
        security.dropUser(USER);
      security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));

      final JSONObject response = mcp(basicAuth(USER, PASSWORD), new JSONObject().put("jsonrpc", "2.0").put("id", 1)
          .put("method", "tools/call").put("params", new JSONObject().put("name", "query").put("arguments",
              new JSONObject().put("database", getDatabaseName()).put("language", "sql")
                  .put("query", "SELECT FROM " + TYPE))));
      assertThat(response.getJSONObject("result").getBoolean("isError", false)).as(response.toString()).isFalse();

      final String text = response.getJSONObject("result").getJSONArray("content").getJSONObject(0).getString("text");
      final JSONArray records = new JSONObject(text).getJSONArray("records");
      final Set<String> names = new HashSet<>();
      for (int i = 0; i < records.length(); i++) {
        final JSONObject record = records.getJSONObject(i);
        names.add(record.getString("name"));
        assertThat(record.has("ssn")).as("the hidden property is not in %s", record).isFalse();
      }
      assertThat(names).containsExactlyInAnyOrder("a", "b");
    } finally {
      if (security.existsUser(USER))
        security.dropUser(USER);
      new ServerControlPlane(getServer(0)).deleteGroup(getDatabaseName(), GROUP);
      database.command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
      mcp.setEnabled(savedEnabled);
      mcp.setAllowedUsers(savedUsers);
    }
  }

  private JSONObject mcp(final String auth, final JSONObject body) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/mcp")).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", auth);
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "application/json");
    connection.getOutputStream().write(body.toString().getBytes(StandardCharsets.UTF_8));
    try {
      final int code = connection.getResponseCode();
      final InputStream in = code >= 200 && code < 400 ? connection.getInputStream() : connection.getErrorStream();
      return new JSONObject(in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }

  private static String basicAuth(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes());
  }
}
