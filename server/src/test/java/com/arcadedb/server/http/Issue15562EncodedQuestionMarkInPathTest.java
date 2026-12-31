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
package com.arcadedb.server.http;

import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import io.undertow.Undertow;
import io.undertow.predicate.Predicates;
import io.undertow.server.HttpHandler;
import io.undertow.server.handlers.PathHandler;
import io.undertow.util.PathTemplateMatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Deque;

import static com.arcadedb.server.StaticBaseServerTest.allocateFreePorts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #15562: the path of a request is decoded before it is matched against the route templates, and the template matching ended
 * at the first {@code ?} of the decoded path. A request for {@code /exists/a%3Fb} was answered for the database {@code a}, a command
 * sent to {@code /command/a%3Fb} ran on {@code a}, and what followed the {@code ?} was dropped with it, further path segments
 * included.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15562EncodedQuestionMarkInPathTest {

  /** The router alone, behind a listener of its own: what each handler is given for a path with an encoded '?'. */
  @Nested
  class Router {
    // Answers with the parameters as the handlers read them: from the template match and from the query parameters
    private static final HttpHandler ECHO = exchange -> {
      final PathTemplateMatch match = exchange.getAttachment(PathTemplateMatch.ATTACHMENT_KEY);
      final StringBuilder body = new StringBuilder(match.getMatchedTemplate());
      for (final String name : match.getParameters().keySet()) {
        final Deque<String> query = exchange.getQueryParameters().get(name);
        body.append(' ').append(name).append('=').append(match.getParameters().get(name)).append('|')
            .append(query == null ? null : query.getLast());
      }
      exchange.getResponseSender().send(body.toString(), StandardCharsets.UTF_8);
    };

    private final RouteRecordingRoutingHandler router = new RouteRecordingRoutingHandler();
    private       Undertow                     undertow;
    private       HttpClient                   client;
    private       String                       baseUrl;

    @AfterEach
    void stopListener() {
      if (undertow != null)
        undertow.stop();
      if (client != null)
        client.close();
    }

    @Test
    void theParameterKeepsTheQuestionMarkAndWhatFollowsIt() throws Exception {
      router.get("/exists/{database}", ECHO);
      startListener();

      assertThat(send("GET", "/api/v1/exists/a").body()).isEqualTo("/exists/{database} database=a|a");
      assertThat(send("GET", "/api/v1/exists/a%3Fb").body()).isEqualTo("/exists/{database} database=a?b|a?b");
      assertThat(send("GET", "/api/v1/exists/a%3F").body()).isEqualTo("/exists/{database} database=a?|a?");
      assertThat(send("GET", "/api/v1/exists/%3Fb").body()).isEqualTo("/exists/{database} database=?b|?b");
      assertThat(send("GET", "/api/v1/exists/a%3Fb%3Fc").body()).isEqualTo("/exists/{database} database=a?b?c|a?b?c");
      // The real query string is not part of the path
      assertThat(send("GET", "/api/v1/exists/a%3Fb?x=1").body()).isEqualTo("/exists/{database} database=a?b|a?b");
    }

    @Test
    void everyParameterOfTheTemplateIsRead() throws Exception {
      router.get("/query/{database}/{language}/{command}", ECHO).post("/vector/{database}/search", ECHO);
      startListener();

      assertThat(send("GET", "/api/v1/query/a%3Fb/sql/c%3Fd").body()).isEqualTo(
          "/query/{database}/{language}/{command} database=a?b|a?b language=sql|sql command=c?d|c?d");
      assertThat(send("GET", "/api/v1/query/a/sql/c%3Fd").body()).isEqualTo(
          "/query/{database}/{language}/{command} database=a|a language=sql|sql command=c?d|c?d");
      assertThat(send("POST", "/api/v1/vector/a%3Fb/search").body()).isEqualTo("/vector/{database}/search database=a?b|a?b");
    }

    @Test
    void whatFollowsTheQuestionMarkIsNotDropped() throws Exception {
      router.get("/exists/{database}", ECHO).post("/vector/{database}/search", ECHO);
      startListener();

      // Each of these was served by the route its path spells up to the '?'
      assertThat(send("GET", "/api/v1/exists/a%3F/x/y").statusCode()).isEqualTo(404);
      assertThat(send("GET", "/api/v1/exists/a%3Fb/c").statusCode()).isEqualTo(404);
      assertThat(send("POST", "/api/v1/vector/a/search%3Fx").statusCode()).isEqualTo(404);
      assertThat(send("POST", "/api/v1/vector/a/search%3F/x").statusCode()).isEqualTo(404);
    }

    @Test
    void theRouteOfTheMethodAnswersAndAnotherMethodIsNotAllowed() throws Exception {
      router.get("/a/{x}", ECHO).post("/a/{x}/b", ECHO).get("/ready", ECHO);
      startListener();

      assertThat(send("GET", "/api/v1/a/b%3F").body()).isEqualTo("/a/{x} x=b?|b?");
      assertThat(send("HEAD", "/api/v1/a/b%3F").statusCode()).as("the HEAD derived from the GET").isEqualTo(200);

      final HttpResponse<String> notAllowed = send("PUT", "/api/v1/a/b%3Fc");
      assertThat(notAllowed.statusCode()).isEqualTo(405);
      assertThat(notAllowed.headers().firstValue("Allow")).hasValue("GET, HEAD");

      assertThat(send("GET", "/api/v1/ready%3F").statusCode()).as("a route without a parameter").isEqualTo(404);
      assertThat(send("PUT", "/api/v1/nothing%3F").statusCode()).isEqualTo(404);
    }

    @Test
    void aPredicatedRouteIsTriedBeforeTheDefaultOne() throws Exception {
      router.add("GET", "/p/{x}", Predicates.falsePredicate(), exchange -> exchange.getResponseSender().send("refused"));
      router.add("GET", "/p/{x}", Predicates.truePredicate(), exchange -> exchange.getResponseSender().send("predicated"));
      router.get("/p/{x}", ECHO).get("/d/{x}", ECHO);
      startListener();

      assertThat(send("GET", "/api/v1/p/a%3Fb").body()).isEqualTo("predicated");
      assertThat(send("GET", "/api/v1/d/a%3Fb").body()).isEqualTo("/d/{x} x=a?b|a?b");
    }

    @Test
    void aCharacterOfThePrivateUseAreaInThePathIsNotTakenForAQuestionMark() throws Exception {
      router.get("/exists/{database}", ECHO);
      startListener();

      // U+E000 and U+E001, the first characters the router would otherwise stand a '?' in with
      assertThat(send("GET", "/api/v1/exists/%EE%80%80%3F%EE%80%81").body()).isEqualTo(
          "/exists/{database} database=\uE000?\uE001|\uE000?\uE001");
    }

    private void startListener() {
      final PathHandler paths = new PathHandler();
      paths.addPrefixPath("/api/v1", router);
      final int port = allocateFreePorts(1)[0];
      undertow = Undertow.builder().addHttpListener(port, "127.0.0.1").setHandler(paths).build();
      undertow.start();
      baseUrl = "http://127.0.0.1:" + port;
      client = HttpClient.newHttpClient();
    }

    private HttpResponse<String> send(final String method, final String path) throws Exception {
      return client.send(HttpRequest.newBuilder(URI.create(baseUrl + path)).method(method, HttpRequest.BodyPublishers.noBody()).build(),
          HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
  }

  /** The real server: a request that names "graph?..." is not served by the database "graph". */
  @Nested
  class LiveServer extends BaseGraphServerTest {
    private static final String LEGACY = "legacy?15562";
    private static final String DECOY  = "legacy";

    @Test
    void existsDoesNotAnswerForTheDatabaseNamedBeforeTheQuestionMark() throws Exception {
      try (final HttpClient client = HttpClient.newHttpClient()) {
        assertThat(exists(client, getDatabaseName())).isTrue();

        for (final String segment : new String[] { getDatabaseName() + "%3Fb", getDatabaseName() + "%3F", "%3Fb",
            getDatabaseName() + "%3F%3F" })
          assertThat(exists(client, segment)).as("exists/%s", segment).isFalse();
      }
    }

    @Test
    void aRequestForAnotherNameDoesNotRunOnTheDatabaseNamedBeforeTheQuestionMark() throws Exception {
      final String wrong = getDatabaseName() + "%3Fb";
      final String create = new JSONObject().put("language", "sql").put("command", "CREATE DOCUMENT TYPE Q15562").toString();
      final String batch = "{\"@type\":\"d\",\"@class\":\"Q15562Batch\"}\n";

      try (final HttpClient client = HttpClient.newHttpClient()) {
        // What the same request answers for a name that never matched a database: the answer the wrong name must get too
        final String missing = "missing15562";

        final String[][] requests = {//
            { "POST", "/api/v1/command/", "", create },//
            { "POST", "/api/v1/query/", "", new JSONObject().put("language", "sql").put("command", "SELECT 1").toString() },//
            { "GET", "/api/v1/query/", "/sql/select%201", null },//
            { "POST", "/api/v1/begin/", "", null },//
            { "POST", "/api/v1/commit/", "", null },//
            { "POST", "/api/v1/rollback/", "", null },//
            { "POST", "/api/v1/batch/", "", batch },//
            { "GET", "/api/v1/ts/", "/grafana/health", null },//
        };

        for (final String[] request : requests) {
          final int onMissing = send(client, request[0], request[1] + missing + request[2], request[3]).statusCode();
          final HttpResponse<String> onWrong = send(client, request[0], request[1] + wrong + request[2], request[3]);

          assertThat(onWrong.statusCode()).as("%s %s%s%s answered %s", request[0], request[1], wrong, request[2], onWrong.body())
              .isEqualTo(onMissing).isGreaterThanOrEqualTo(400);
        }

        // A statement of the query route still carries its own '?', and runs on the database the path names
        final HttpResponse<String> literal = send(client, "GET",
            "/api/v1/query/" + getDatabaseName() + "/sql/select%20%27a%3Fb%27%20as%20s", null);
        assertThat(literal.statusCode()).as(literal.body()).isEqualTo(200);
        assertThat(new JSONObject(literal.body()).getJSONArray("result").getJSONObject(0).getString("s")).isEqualTo("a?b");

        // Path segments after the '?' are not dropped: these were served by /command/{database} and /exists/{database}
        assertThat(send(client, "POST", "/api/v1/command/" + getDatabaseName() + "%3F/x/y", create).statusCode()).isEqualTo(404);
        assertThat(send(client, "GET", "/api/v1/exists/" + getDatabaseName() + "%3Fb/c", null).statusCode()).isEqualTo(404);
      }

      assertThat(getServer(0).getDatabaseForOperator(getDatabaseName()).getSchema().existsType("Q15562")).as(
          "the database '%s' ran a command sent to another name", getDatabaseName()).isFalse();
      assertThat(getServer(0).getDatabaseForOperator(getDatabaseName()).getSchema().existsType("Q15562Batch")).as(
          "the database '%s' loaded a batch sent to another name", getDatabaseName()).isFalse();
    }

    /** A database created with a '?' in its name before the commands refused one (issue #14612) is reached by its encoded name. */
    @Test
    void aDatabaseThatHoldsAQuestionMarkInItsNameIsReached() throws Exception {
      // The file system of Windows refuses a '?' in a file name
      assumeTrue(File.separatorChar != '\\');

      final ArcadeDBServer server = getServer(0);
      try (final HttpClient client = HttpClient.newHttpClient()) {
        server.createDatabase(DECOY, ComponentFile.MODE.READ_WRITE);
        assertThat(exists(client, "legacy%3F15562")).as("before it is created").isFalse();
        server.createDatabase(LEGACY, ComponentFile.MODE.READ_WRITE);
        assertThat(exists(client, "legacy%3F15562")).as("once created").isTrue();

        final HttpResponse<String> created = send(client, "POST", "/api/v1/command/legacy%3F15562",
            new JSONObject().put("language", "sql").put("command", "CREATE DOCUMENT TYPE L15562").toString());
        assertThat(created.statusCode()).as(created.body()).isEqualTo(200);

        final HttpResponse<String> inserted = send(client, "POST", "/api/v1/command/legacy%3F15562",
            new JSONObject().put("language", "sql").put("command", "INSERT INTO L15562 SET name = 'x'").toString());
        assertThat(inserted.statusCode()).as(inserted.body()).isEqualTo(200);

        final HttpResponse<String> read = send(client, "GET", "/api/v1/query/legacy%3F15562/sql/select%20count%28%2A%29%20as%20c%20from%20L15562",
            null);
        assertThat(read.statusCode()).as(read.body()).isEqualTo(200);
        assertThat(new JSONObject(read.body()).getJSONArray("result").getJSONObject(0).getLong("c")).isEqualTo(1L);

        assertThat(server.getDatabaseForOperator(LEGACY).getSchema().existsType("L15562")).isTrue();
        assertThat(server.getDatabaseForOperator(DECOY).getSchema().existsType("L15562")).as(
            "the database '%s' received a request meant for '%s'", DECOY, LEGACY).isFalse();
      } finally {
        for (final String name : new String[] { LEGACY, DECOY })
          if (server.existsDatabase(name))
            serverCommand("drop database " + name);
      }
    }

    private boolean exists(final HttpClient client, final String segment) throws Exception {
      final HttpResponse<String> response = send(client, "GET", "/api/v1/exists/" + segment, null);
      assertThat(response.statusCode()).as("exists/%s answered %s", segment, response.body()).isEqualTo(200);
      return new JSONObject(response.body()).getBoolean("result");
    }

    private void serverCommand(final String command) throws Exception {
      try (final HttpClient client = HttpClient.newHttpClient()) {
        final HttpResponse<String> response = send(client, "POST", "/api/v1/server", new JSONObject().put("command", command).toString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      }
    }

    private HttpResponse<String> send(final HttpClient client, final String method, final String path, final String body)
        throws Exception {
      return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, path)))
          .header("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build(),
          HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
  }
}
