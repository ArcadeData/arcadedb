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
package com.arcadedb.server.http.handler;

import com.arcadedb.server.http.PluginRoutes;
import io.undertow.Undertow;
import io.undertow.server.HttpHandler;
import io.undertow.server.handlers.PathHandler;
import io.undertow.util.Methods;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicReference;

import static com.arcadedb.server.StaticBaseServerTest.allocateFreePorts;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code path} tag of {@code arcadedb.http.requests} is the route template Undertow's routing handler attaches. A route a plugin
 * declares through {@link PluginRoutes} is reached through the outer path handler, which attaches none, so every plugin route (the
 * Prometheus scrape, the cluster and MCP routes) was filed under the constant {@code unmatched} with the Studio assets and the 404
 * probes. The route is labelled with the path it was declared at, which is bounded by what plugins declare.
 */
class PluginRouteMetricsPathTest {
  private final AtomicReference<String> seen = new AtomicReference<>();

  private Undertow   undertow;
  private HttpClient client;
  private String     baseUrl;

  @BeforeEach
  void startListener() {
    final HttpHandler record = exchange -> {
      seen.set(AbstractServerHttpHandler.pathTemplate(exchange));
      exchange.getResponseSender().send("ok");
    };
    final PathHandler paths = new PathHandler();
    new PluginRoutes(paths)//
        .get("/prometheus", record)//
        .prefix(Methods.DELETE, "/api/v1/cluster/peer/", record);

    final int port = allocateFreePorts(1)[0];
    undertow = Undertow.builder().addHttpListener(port, "127.0.0.1").setHandler(paths).build();
    undertow.start();
    baseUrl = "http://127.0.0.1:" + port;
    client = HttpClient.newHttpClient();
  }

  @AfterEach
  void stopListener() {
    if (undertow != null)
      undertow.stop();
    if (client != null)
      client.close();
  }

  @Test
  void anExactPluginRouteIsLabelledWithItsPath() throws Exception {
    assertThat(send("GET", "/prometheus")).isEqualTo(200);

    assertThat(seen.get()).isEqualTo("/prometheus");
  }

  @Test
  void aPrefixPluginRouteIsLabelledWithTheDeclaredPrefixNotTheRequestedPath() throws Exception {
    assertThat(send("DELETE", "/api/v1/cluster/peer/some-peer-id-12345")).isEqualTo(200);

    assertThat(seen.get()).as("never the raw path, which is chosen by the caller").isEqualTo("/api/v1/cluster/peer/");
  }

  private int send(final String method, final String path) throws Exception {
    final HttpResponse<String> response = client.send(
        HttpRequest.newBuilder(URI.create(baseUrl + path)).method(method, HttpRequest.BodyPublishers.noBody()).build(),
        HttpResponse.BodyHandlers.ofString());
    return response.statusCode();
  }
}
