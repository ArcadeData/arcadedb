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
package com.arcadedb.server.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.gremlin.io.ArcadeIoRegistry;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.RequestOptions;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.io.binary.TypeSerializerRegistry;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The limits on what the steps of a traversal hold on the heap apply on every way a statement reaches the server: a script and a
 * bytecode traversal sent to the Gremlin Server, and the HTTP endpoint.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinHeapLimitServerTest extends AbstractGremlinServerIT {
  private static final String SETTING = GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey();
  // 16384 EQUAL RESULTS, WHICH TRAVEL AS ONE
  private static final String MANY    = "g.inject(1).repeat(__.union(__.identity(),__.identity())).times(14)";
  // THE LANGUAGE EVERY USER CAN SEND
  private static final RequestOptions GREMLIN_LANG = RequestOptions.build().language("gremlin-lang").create();

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.reset();
    super.endTest();
  }

  @Test
  void aScriptOfTheGremlinServerIsHeldToTheLimits() throws Exception {
    limitElements();
    final Cluster cluster = createCluster();
    try {
      final Client client = cluster.connect();
      for (final String statement : List.of(MANY + ".fold()", MANY + ".group()", MANY + ".toList()", "g.inject(1).tail(5000)"))
        assertThat(catchThrowable(() -> client.submit(statement, GREMLIN_LANG).all().get())).as(statement).isNotNull().hasStackTraceContaining(SETTING);

      // THE WORKER SERVES THE NEXT REQUEST
      assertThat(client.submit(MANY + ".count()", GREMLIN_LANG).all().get().getFirst().getLong()).isEqualTo(16_384L);
      assertThat(client.submit("g.inject(3,1,2).order().tail(2)", GREMLIN_LANG).all().get().stream().map(result -> result.getInt())).containsExactly(2, 3);
    } finally {
      cluster.close();
    }
  }

  @Test
  void aBytecodeTraversalIsHeldToTheLimits() throws Exception {
    limitElements();
    final Cluster cluster = createCluster();
    try (final GraphTraversalSource g = AnonymousTraversalSource.traversal().with(DriverRemoteConnection.using(cluster))) {
      assertThatThrownBy(() -> g.inject(1).repeat(__.union(__.identity(), __.identity())).times(14).fold().toList())
          .hasStackTraceContaining(SETTING);
      assertThatThrownBy(() -> g.inject(1).tail(5_000).toList()).hasStackTraceContaining(SETTING);
      assertThatThrownBy(() -> g.inject(1).union(__.identity(), __.tail(5_000)).toList()).hasStackTraceContaining(SETTING);
      assertThat(g.inject(1, 2, 3).tail(2).fold().next()).isEqualTo(List.of(2, 3));
    } finally {
      cluster.close();
    }
  }

  @Test
  void anHttpCommandIsHeldToTheLimits() throws Exception {
    limitElements();
    for (final String statement : List.of(MANY + ".fold()", MANY + ".toList()", "g.inject(1).tail(5000)")) {
      final HttpResponse<String> refused = post(statement);
      assertThat(refused.statusCode()).as(statement).isBetween(400, 599);
      assertThat(refused.body()).as(statement).contains(SETTING);
    }
    assertThat(post(MANY + ".count()").statusCode()).isEqualTo(200);
  }

  private void limitElements() {
    GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.setValue(1_000L);
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 1_000L);
  }

  private HttpResponse<String> post(final String command) throws Exception {
    final String credentials = "root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS;
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())))
          .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes()))
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("language", "gremlin").put("command", command).toString())).build(),
          HttpResponse.BodyHandlers.ofString());
    }
  }

  private Cluster createCluster() {
    final GraphBinaryMessageSerializerV1 serializer = new GraphBinaryMessageSerializerV1(
        new TypeSerializerRegistry.Builder().addRegistry(new ArcadeIoRegistry()));
    return Cluster.build().enableSsl(false).addContactPoint("localhost").port(getGremlinPort())
        .credentials("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).serializer(serializer).create();
  }
}
