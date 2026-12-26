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
package com.arcadedb.remote;

import com.arcadedb.serializer.json.JSONObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The server accepts a database name with a space, a quote or a '#', '?' or ';' in it ({@code create database "a b"} works, as does
 * opening it embedded). The remote client wrote the name into the request URL as it is: a space or a quote made the URL invalid (an
 * IllegalArgumentException from {@code URI.create}, whatever the credentials), and '#', '?', ';' ended the path early, so the request went
 * to another database (or to none).
 * <p>
 * These tests look at the client only: what it writes on the wire, read back as the raw (still encoded) path a stub server received.
 * That the server then resolves the encoded name to the right database is {@code Issue15135RemoteDatabaseNameIT} in the server module,
 * for every name but the one with a '?', which the server no longer gives to a new database (issue #14612): the client encodes it
 * as the others ({@code %3F}), and that the server reads it back as part of the name is {@code Issue15562EncodedQuestionMarkInPathTest}
 * (issue #15562).
 */
// A hang detector, not a latency bound: every request here is answered at once by a stub on the loopback interface
@Timeout(value = 2, unit = TimeUnit.MINUTES)
class RemoteDatabaseNameInUrlTest {
  private static final Map<String, String> NAME_TO_SEGMENT = Map.of("a b", "a%20b", "q\"q", "q%22q", "a#b", "a%23b", "a?b", "a%3Fb",
      "a;b", "a%3Bb", "x%20y", "x%2520y", "a+b", "a%2Bb", "ünï", "%C3%BCn%C3%AF");

  private final List<String> requests = new CopyOnWriteArrayList<>();
  private       HttpServer   server;

  @BeforeEach
  void startStub() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", this::answer);
    server.start();
  }

  @AfterEach
  void stopStub() {
    server.stop(0);
  }

  @Test
  void theNameReachesTheServerAsOnePathSegment() {
    for (final Map.Entry<String, String> entry : NAME_TO_SEGMENT.entrySet()) {
      final String name = entry.getKey();
      final String encoded = entry.getValue();
      requests.clear();

      final RemoteDatabase db = new RemoteDatabase("127.0.0.1", port(), name, "root", "pw");
      try {
        db.query("sql", "select 1").close();
        db.command("sql", "select 1").close();
      } finally {
        db.close();
      }

      assertThat(requests).as("requests for the database '%s'", name)
          .contains("POST /api/v1/query/" + encoded, "POST /api/v1/command/" + encoded);
    }
  }

  /** begin is built on its own, commit and rollback through the URL every raw request of a database shares. */
  @Test
  void aTransactionNamesTheDatabaseTheSameWay() {
    for (final Map.Entry<String, String> entry : NAME_TO_SEGMENT.entrySet()) {
      final String name = entry.getKey();
      final String encoded = entry.getValue();
      requests.clear();

      final RemoteDatabase db = new RemoteDatabase("127.0.0.1", port(), name, "root", "pw");
      try {
        db.begin();
        db.command("sql", "select 1").close();
        db.commit();
        db.begin();
        db.rollback();
      } finally {
        db.close();
      }

      assertThat(requests).as("requests for the database '%s'", name)
          .containsSubsequence("POST /api/v1/begin/" + encoded, "POST /api/v1/command/" + encoded, "POST /api/v1/commit/" + encoded,
              "POST /api/v1/begin/" + encoded, "POST /api/v1/rollback/" + encoded);
    }
  }

  /** The routes that do not go through {@code httpCommand}: the streamed answer, the vector routes and the progress one. */
  @Test
  void theRawRoutesNameTheDatabaseTheSameWay() {
    for (final Map.Entry<String, String> entry : NAME_TO_SEGMENT.entrySet()) {
      final String name = entry.getKey();
      final String encoded = entry.getValue();
      requests.clear();

      final RemoteDatabase db = new RemoteDatabase("127.0.0.1", port(), name, "root", "pw");
      try {
        db.queryStream("sql", "select 1").close();
        db.commandStream("sql", "select 1", Map.of()).close();
        db.vectorSearch(new JSONObject());
        db.getProgress();
      } finally {
        db.close();
      }

      assertThat(requests).as("requests for the database '%s'", name)
          .contains("POST /api/v1/query/" + encoded, "POST /api/v1/command/" + encoded, "POST /api/v1/vector/" + encoded + "/search",
              "GET /api/v1/progress/" + encoded);
    }
  }

  /**
   * accept-diverged wrote the name with the encoding of a query string, where a space is a '+'. In a path the server reads that as
   * a plus sign, so the override named another database.
   */
  @Test
  void theServerRoutesNameTheDatabaseTheSameWay() {
    final RemoteServer remote = new RemoteServer("127.0.0.1", port(), "root", "pw");
    try {
      for (final Map.Entry<String, String> entry : NAME_TO_SEGMENT.entrySet()) {
        final String name = entry.getKey();
        final String encoded = entry.getValue();
        requests.clear();

        assertThat(remote.exists(name)).isTrue();
        remote.acceptDivergedDatabase(name);

        assertThat(requests).as("requests for the database '%s'", name)
            .contains("GET /api/v1/exists/" + encoded, "POST /api/v1/cluster/accept-diverged/" + encoded);
      }
    } finally {
      remote.close();
    }
  }

  @Test
  void aSegmentIsPercentEncodedAndASpaceIsNeverAPlus() {
    for (final Map.Entry<String, String> entry : NAME_TO_SEGMENT.entrySet())
      assertThat(RemoteHttpComponent.pathSegment(entry.getKey())).as("segment of '%s'", entry.getKey()).isEqualTo(entry.getValue());

    assertThat(RemoteHttpComponent.pathSegment("my-db_1.2")).as("a plain name is written as it is").isEqualTo("my-db_1.2");
    // What is already an escape is a name like any other: encoding it once more is what makes the server decode it back to itself
    assertThat(RemoteHttpComponent.pathSegment("%20")).isEqualTo("%2520");
    assertThat(RemoteHttpComponent.pathSegment("")).isEmpty();
  }

  /** No name was no path segment before the encoding, and the answer was the server's: it must not become a NullPointerException. */
  @Test
  void noNameIsNoSegment() {
    assertThat(RemoteHttpComponent.pathSegment(null)).isNull();

    final RemoteServer remote = new RemoteServer("127.0.0.1", port(), "root", "pw");
    try {
      remote.exists(null);
    } finally {
      remote.close();
    }
    assertThat(requests).contains("GET /api/v1/exists");
  }

  private int port() {
    return server.getAddress().getPort();
  }

  /** Answers every route the way the server does when all is well, and records the path as it came, still encoded. */
  private void answer(final HttpExchange exchange) throws IOException {
    final String path = exchange.getRequestURI().getRawPath();
    requests.add(exchange.getRequestMethod() + " " + path);

    if (path.startsWith("/api/v1/begin/"))
      exchange.getResponseHeaders().add(RemoteDatabase.ARCADEDB_SESSION_ID, "AS-15135");

    if (path.startsWith("/api/v1/begin/") || path.startsWith("/api/v1/commit/") || path.startsWith("/api/v1/rollback/")) {
      exchange.sendResponseHeaders(204, -1);
      exchange.close();
      return;
    }

    final String accept = exchange.getRequestHeaders().getFirst("Accept");
    final boolean streamed = accept != null && accept.contains(RemoteDatabase.NDJSON_CONTENT_TYPE);
    final String json = path.startsWith("/api/v1/exists") ?
        "{\"result\":true}" :
        "{\"result\":[],\"limit\":20000,\"returned\":0,\"truncated\":false}";
    final byte[] body = (streamed ? "" : json).getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", streamed ? RemoteDatabase.NDJSON_CONTENT_TYPE : "application/json");
    exchange.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
    if (body.length > 0)
      exchange.getResponseBody().write(body);
    exchange.close();
  }
}
