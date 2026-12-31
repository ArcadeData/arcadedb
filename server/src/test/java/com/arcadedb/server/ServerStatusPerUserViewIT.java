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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.OperationProgress;
import com.arcadedb.engine.OperationProgressRegistry;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What {@code GET /api/v1/server} and {@code GET /api/v1/progress/{database}} show follows the grants of the caller: the
 * sparse vector indexes of the types it may read, the step of a running operation only when it may read every type, and
 * {@code arcadedb.server.defaultDatabases} only to the server administrator.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ServerStatusPerUserViewIT extends BaseGraphServerTest {

  private static final String OPEN_TYPE         = "StatusViewOpen";
  private static final String CLOSED_TYPE       = "StatusViewClosed";
  private static final String GROUP             = "statusViewSomeTypes";
  private static final String SOME_TYPES_USER   = "statusviewsometypes";
  private static final String EVERY_TYPE_USER   = "statusvieweverytype";
  private static final String PASSWORD          = "statusviewpassword1";
  private static final String DEFAULT_DATABASES =
      "statusviewother[statusviewowner:hunter2hunter2:admin]{import:https://store.example/seed.csv?sig=k3yOfTheSeed}";

  @Test
  void statusFollowsTheGrantsOfTheCaller() throws Exception {
    final String database = getDatabaseName();
    createSparseType(OPEN_TYPE);
    createSparseType(CLOSED_TYPE);
    createUsers();

    final ContextConfiguration configuration = getServer(0).getConfiguration();
    final Object previous = configuration.getValue(GlobalConfiguration.SERVER_DEFAULT_DATABASES);
    // set on the running server, so no database is created from it: only what is reported is checked
    configuration.setValue(GlobalConfiguration.SERVER_DEFAULT_DATABASES, DEFAULT_DATABASES);
    final OperationProgress operation = OperationProgressRegistry.instance().register(database, "rebuild index");
    try {
      operation.onProgress("Rebuilding index '" + CLOSED_TYPE + "[tokens,weights]'", 2, 3, 7, 4321);

      final JSONObject root = get("root", DEFAULT_PASSWORD_FOR_TESTS, "/api/v1/server");
      assertThat(sparseIndexes(root)).contains(OPEN_TYPE + "[tokens,weights]", CLOSED_TYPE + "[tokens,weights]");
      assertThat(setting(root)).isEqualTo(
          "statusviewother[statusviewowner:*****:admin]{import:https://store.example/seed.csv?*****}");

      final JSONObject everyType = get(EVERY_TYPE_USER, PASSWORD, "/api/v1/server");
      assertThat(sparseIndexes(everyType)).contains(OPEN_TYPE + "[tokens,weights]", CLOSED_TYPE + "[tokens,weights]");
      assertThat(setting(everyType)).isEqualTo("*****");

      final JSONObject someTypes = get(SOME_TYPES_USER, PASSWORD, "/api/v1/server");
      assertThat(sparseIndexes(someTypes)).contains(OPEN_TYPE + "[tokens,weights]")
          .doesNotContain(CLOSED_TYPE + "[tokens,weights]");
      assertThat(setting(someTypes)).isEqualTo("*****");
      assertThat(someTypes.toString()).doesNotContain(CLOSED_TYPE).doesNotContain("statusviewowner")
          .doesNotContain("k3yOfTheSeed");

      for (final String[] reader : new String[][] { { "root", DEFAULT_PASSWORD_FOR_TESTS }, { EVERY_TYPE_USER, PASSWORD } }) {
        final JSONObject full = progress(reader[0], reader[1], database);
        assertThat(full.getString("stepName")).isEqualTo("Rebuilding index '" + CLOSED_TYPE + "[tokens,weights]'");
        assertThat(full.getLong("done")).isEqualTo(7L);
        assertThat(full.getLong("total")).isEqualTo(4321L);
      }

      final JSONObject partial = progress(SOME_TYPES_USER, PASSWORD, database);
      assertThat(partial.getString("operation")).isEqualTo("rebuild index");
      assertThat(partial.getString("stepName")).isEmpty();
      assertThat(partial.getLong("done")).isZero();
      assertThat(partial.getLong("total")).isEqualTo(-1L);
      assertThat(partial.getInt("percentage")).isEqualTo(-1);
      assertThat(partial.getInt("stepIndex")).isEqualTo(2);
      assertThat(partial.getInt("totalSteps")).isEqualTo(3);
    } finally {
      OperationProgressRegistry.instance().unregister(operation);
      configuration.setValue(GlobalConfiguration.SERVER_DEFAULT_DATABASES, previous);
      final ServerSecurity security = getServer(0).getSecurity();
      security.dropUser(SOME_TYPES_USER);
      security.dropUser(EVERY_TYPE_USER);
      security.deleteGroup(database, GROUP);
    }
  }

  private void createSparseType(final String type) {
    final ServerDatabase db = getServer(0).getDatabaseForOperator(getDatabaseName());
    db.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
    db.command("sql", "CREATE PROPERTY " + type + ".tokens ARRAY_OF_INTEGERS");
    db.command("sql", "CREATE PROPERTY " + type + ".weights ARRAY_OF_FLOATS");
    db.command("sql", "CREATE INDEX ON " + type + " (tokens, weights) LSM_SPARSE_VECTOR"
        + " METADATA { dimensions: 8, weightQuantization: 'FP32' }");
    db.transaction(() -> db.newDocument(type).set("tokens", new int[] { 1, 5 }).set("weights", new float[] { 0.1f, 0.3f })
        .save());
  }

  private void createUsers() {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(getDatabaseName(), GROUP, new JSONObject().put("types", new JSONObject()
        .put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))
        .put(CLOSED_TYPE, new JSONObject().put("access", new JSONArray()))));
    createUser(security, SOME_TYPES_USER, GROUP);
    createUser(security, EVERY_TYPE_USER, "admin");
  }

  private void createUser(final ServerSecurity security, final String name, final String group) {
    security.createUser(new JSONObject()
        .put("name", name)
        .put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(group))));
  }

  private Set<String> sparseIndexes(final JSONObject status) {
    return status.getJSONObject("metrics").getJSONObject("sparseVectorIndexes").getJSONObject(getDatabaseName()).keySet();
  }

  private String setting(final JSONObject status) {
    final JSONArray settings = status.getJSONArray("settings");
    for (int i = 0; i < settings.length(); i++)
      if (GlobalConfiguration.SERVER_DEFAULT_DATABASES.getKey().equals(settings.getJSONObject(i).getString("key")))
        return settings.getJSONObject(i).getString("value");
    throw new AssertionError("The setting is not reported");
  }

  private JSONObject progress(final String user, final String password, final String database) throws Exception {
    final JSONArray result = get(user, password, "/api/v1/progress/" + database).getJSONArray("result");
    assertThat(result.length()).isEqualTo(1);
    return result.getJSONObject(0);
  }

  private JSONObject get(final String user, final String password, final String path) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, path)).toURL().openConnection();
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
    try {
      assertThat(connection.getResponseCode()).isEqualTo(200);
      return new JSONObject(new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }
}
