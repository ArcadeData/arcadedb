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

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The server accepts a database name with a space, a quote or a '#', '?' or ';' in it ({@code create database "a b"} works, as does
 * opening it embedded). The remote client wrote the name into the request URL as it is: a space or a quote made the URL invalid (an
 * IllegalArgumentException from {@code URI.create}, whatever the credentials), and '#', '?', ';' ended the path early, so the request went
 * to another database (or to none).
 */
class RemoteDatabaseNameInUrlTest {
  private static final Map<String, String> NAME_TO_SEGMENT = Map.of("a b", "a%20b", "q\"q", "q%22q", "a#b", "a%23b", "a?b", "a%3Fb",
      "a;b", "a%3Bb", "x%20y", "x%2520y", "a+b", "a%2Bb", "ünï", "%C3%BCn%C3%AF");

  @Test
  void theNameReachesTheServerAsOnePathSegment() throws Exception {
    final List<String> paths = new CopyOnWriteArrayList<>();
    final HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", exchange -> {
      paths.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath());
      final byte[] body = "{\"result\":[],\"limit\":20000,\"returned\":0,\"truncated\":false}".getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    });
    server.start();
    try {
      for (final String name : NAME_TO_SEGMENT.keySet()) {
        paths.clear();
        final RemoteDatabase db = new RemoteDatabase("127.0.0.1", server.getAddress().getPort(), name, "root", "pw");
        try {
          db.query("sql", "select 1").close();
          db.command("sql", "select 1").close();
        } finally {
          db.close();
        }
        final String encoded = NAME_TO_SEGMENT.get(name);
        assertThat(paths).as("requests for the database '%s'", name)
            .contains("POST /api/v1/query/" + encoded, "POST /api/v1/command/" + encoded);
      }
    } finally {
      server.stop(0);
    }
  }
}
