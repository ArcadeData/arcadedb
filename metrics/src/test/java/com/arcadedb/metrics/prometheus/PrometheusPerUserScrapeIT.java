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
package com.arcadedb.metrics.prometheus;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * With authentication on, {@code /prometheus} answers a user other than the server administrator with the series of the
 * databases and types it may access, plus the series that name no database.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PrometheusPerUserScrapeIT extends BaseGraphServerTest {

  private static final String OTHER_DATABASE = "zzscrapeotherdb";
  private static final String OPEN_TYPE      = "ScrapeOpen";
  private static final String CLOSED_TYPE    = "ScrapeClosed";
  private static final String GROUP          = "scrapeSomeTypes";
  private static final String USER           = "scrapeuser";
  private static final String PASSWORD       = "scrapepassword1";

  private final HttpClient client = HttpClient.newHttpClient();

  @Override
  protected int getServerCount() {
    return 1;
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("PrometheusMetricsPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void scrapeFollowsTheGrantsOfTheCaller() throws Exception {
    final ServerDatabase db = getServer(0).getDatabaseForOperator(getDatabaseName());
    createColumnarType(db, OPEN_TYPE);
    createColumnarType(db, CLOSED_TYPE);
    final ServerDatabase other = getServer(0).createDatabase(OTHER_DATABASE, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      security.saveGroup(getDatabaseName(), GROUP, new JSONObject().put("types", new JSONObject()
          .put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))
          .put(CLOSED_TYPE, new JSONObject().put("access", new JSONArray()))));
      security.createUser(new JSONObject()
          .put("name", USER)
          .put("password", security.encodePassword(PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));

      // a request on each database, and one naming a database that does not exist, so each has its series
      query("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName());
      query("root", DEFAULT_PASSWORD_FOR_TESTS, OTHER_DATABASE);
      query("root", DEFAULT_PASSWORD_FOR_TESTS, "zzscrapenosuchdb");

      // the columnar series are registered on the binder's 5 s refresh
      await().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
        final String all = scrape("root", DEFAULT_PASSWORD_FOR_TESTS);
        assertThat(all).contains("type=\"" + OPEN_TYPE + "\"", "type=\"" + CLOSED_TYPE + "\"",
            "db=\"" + OTHER_DATABASE + "\"", "db=\"unknown\"");
      });

      final String scoped = scrape(USER, PASSWORD);
      assertThat(scoped).contains("database=\"" + getDatabaseName() + "\"", "type=\"" + OPEN_TYPE + "\"",
          "db=\"" + getDatabaseName() + "\"", "jvm_memory_used_bytes", "database=\"*\"", "# TYPE ");
      assertThat(scoped).doesNotContain(CLOSED_TYPE, OTHER_DATABASE, "db=\"unknown\"");
    } finally {
      if (security.getUser(USER) != null)
        security.dropUser(USER);
      security.deleteGroup(getDatabaseName(), GROUP);
      other.getEmbedded().drop();
      getServer(0).removeDatabase(OTHER_DATABASE);
    }
  }

  private void createColumnarType(final ServerDatabase db, final String type) {
    db.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
    db.command("sql", "CREATE PROPERTY " + type + ".brand STRING");
    db.transaction(() -> db.newDocument(type).set("brand", "b").save());
    db.command("sql", "CREATE INDEX ON " + type + " (brand) COLUMNAR");
  }

  private void query(final String user, final String password, final String database) throws Exception {
    client.send(request(user, password, "/api/v1/query/" + database).POST(HttpRequest.BodyPublishers.ofString(
        new JSONObject().put("language", "sql").put("command", "SELECT 1").toString())).build(),
        HttpResponse.BodyHandlers.discarding());
  }

  private String scrape(final String user, final String password) throws Exception {
    final HttpResponse<String> response = client.send(request(user, password, "/prometheus").GET().build(),
        HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    return response.body();
  }

  private HttpRequest.Builder request(final String user, final String password, final String path) {
    return HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, path))).header("Authorization",
        "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
  }
}
