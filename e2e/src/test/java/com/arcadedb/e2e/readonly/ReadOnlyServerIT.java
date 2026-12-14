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
package com.arcadedb.e2e.readonly;

import com.arcadedb.e2e.TestImage;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.github.dockerjava.api.model.AccessMode;
import com.github.dockerjava.api.model.Bind;
import com.github.dockerjava.api.model.Volume;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An ArcadeDB server whose {@code databases} directory is mounted {@code :ro}, with
 * {@code arcadedb.server.defaultDatabaseMode=read_only} (issue #15512).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ReadOnlyServerIT {
  private static final String     PASSWORD = "playwithdata";
  private static final HttpClient HTTP     = HttpClient.newHttpClient();

  private static GenericContainer<?> server;

  @BeforeAll
  static void startServer() {
    ProbeContainers.assumeJvmImage();
    final String volume = ProbeContainers.newFixtureVolume("/data/db");
    server = new GenericContainer<>(TestImage.NAME)
        .withExposedPorts(2480)
        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
            .withBinds(new Bind(volume, new Volume("/home/arcadedb/databases"), AccessMode.ro)))
        .withEnv(Map.of(
            "arcadedb.server.rootPassword", PASSWORD,
            "arcadedb.server.defaultDatabaseMode", "read_only"))
        .withStartupTimeout(Duration.ofSeconds(90))
        .waitingFor(Wait.forHttp("/api/v1/ready").forPort(2480).forStatusCode(204));
    server.start();
  }

  @AfterAll
  static void stopServer() {
    if (server != null)
      server.stop();
    ProbeContainers.removeVolumes();
  }

  @Test
  @Order(1)
  void queriesWorkOverHttp() throws Exception {
    assertThat(single("sql", "SELECT count(*) AS c FROM Person")).isEqualTo(2_000);
    assertThat(single("sql", "SELECT count(*) AS c FROM " + ReadOnlyProbe.LONG_TYPE)).isEqualTo(100);
    assertThat(single("sql", "SELECT count(*) AS c FROM Reading")).isEqualTo(1_000);
    assertThat(rows("sql", "SELECT FROM Person WHERE id = 1234").length()).isEqualTo(1);
    assertThat(single("opencypher", "MATCH (a:Person {id: 0})-[:Knows*3]->(b) RETURN b.id AS c")).isEqualTo(3);
    assertThat(single("opencypher",
        "MATCH p = shortestPath((a:Person {id: 0})-[:Knows*]->(b:Person {id: 10})) RETURN length(p) AS c")).isEqualTo(10);
    assertThat(single("sql", "SELECT count(*) AS c FROM Person WHERE SEARCH_INDEX('Person[bio]', 'alpha') = true")).isEqualTo(20);
    assertThat(rows("sql", "SELECT vectorNeighbors('Person[embedding]', [1, 1, 1, 1], 5) AS n").getJSONObject(0)
        .getJSONArray("n").length()).isEqualTo(5);
    assertThat(rows("sql", "SELECT grp, count(*) FROM Person GROUP BY grp").length()).isEqualTo(10);
  }

  @Test
  @Order(2)
  void writesAreRejectedOverHttp() throws Exception {
    assertRejected("sql", "INSERT INTO Person SET id = -1");
    assertRejected("sql", "UPDATE Person SET grp = 99 WHERE id = 1");
    assertRejected("sql", "DELETE FROM Person WHERE id = 1");
    assertRejected("opencypher", "CREATE (:Person {id: -2})");
    assertRejected("sql", "CREATE VERTEX TYPE Intruder");
    assertThat(single("sql", "SELECT count(*) AS c FROM Person")).isEqualTo(2_000);
  }

  // last: it has to see what the queries and the refused writes logged
  @Test
  @Order(3)
  void logHasNoFilesystemErrors() throws Exception {
    single("sql", "SELECT count(*) AS c FROM Person");
    assertThat(server.getLogs()).doesNotContain("ReadOnlyFileSystemException");
    assertThat(server.getLogs().lines()
        .filter(line -> line.contains("Read-only file system") && !ProbeContainers.isKnownDefect(line))).isEmpty();
  }

  private static long single(final String language, final String query) throws IOException, InterruptedException {
    return rows(language, query).getJSONObject(0).getLong("c");
  }

  private static JSONArray rows(final String language, final String query) throws IOException, InterruptedException {
    final HttpResponse<String> response = post("query", language, query);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body()).getJSONArray("result");
  }

  private static void assertRejected(final String language, final String command) throws IOException, InterruptedException {
    final HttpResponse<String> response = post("command", language, command);
    assertThat(response.statusCode()).as(command).isGreaterThanOrEqualTo(400);
    assertThat(response.body()).as(command).contains("DatabaseIsReadOnlyException");
  }

  private static HttpResponse<String> post(final String endpoint, final String language, final String command)
      throws IOException, InterruptedException {
    final HttpRequest request = HttpRequest.newBuilder(
            URI.create("http://" + server.getHost() + ":" + server.getMappedPort(2480) + "/api/v1/" + endpoint + "/db"))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + PASSWORD).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(
            new JSONObject().put("language", language).put("command", command).toString()))
        .build();
    return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
  }
}
