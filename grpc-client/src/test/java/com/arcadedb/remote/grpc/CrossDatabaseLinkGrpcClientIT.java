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
package com.arcadedb.remote.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Type;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Java gRPC client declares that it reads linked RIDs, and follows one, in a transaction too (issue #15819).
 */
public class CrossDatabaseLinkGrpcClientIT extends BaseGrpcClientServerTest {
  private static final String TARGET = "linkgrpcclienttarget";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @Test
  void followsALinkedRid() {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    try (final RemoteGrpcServer server = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, true,
        List.of());
        final RemoteGrpcDatabase remote = new RemoteGrpcDatabase(server, "localhost", getServerGrpcPort(), getServerHttpPort(),
            getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS)) {
      final RID[] linked = new RID[1];
      target.getSchema().createVertexType("Bike").createProperty("built", Type.DATE);
      source.getSchema().createVertexType("Order");
      source.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
      DatabaseLinks.createUnidirectional(source, TARGET);
      target.getSchema().createEdgeType("Has");
      target.transaction(() -> {
        final MutableVertex bike = target.newVertex("Bike").set("name", "bike", "serial", 7L, "built", LocalDate.of(2026, 1, 2)).save();
        bike.newEdge("Has", target.newVertex("Bike").set("name", "wheel").save(), "since", 2020);
        linked[0] = DatabaseLinks.newRID(source, TARGET, bike.getIdentity());
      });
      source.transaction(() -> source.newVertex("Order").save().newEdge("Contains", linked[0]));

      assertFollowed(remote, linked[0]);
      remote.begin();
      assertFollowed(remote, linked[0]);
      remote.rollback();
    } finally {
      if (target.isOpen())
        ((ServerDatabase) target).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  private static void assertFollowed(final RemoteGrpcDatabase remote, final RID linked) {
    final RID in = remote.query("sql", "SELECT FROM Contains").next().getEdge().get().getIn();
    assertThat(in).isEqualTo(linked);
    final Vertex product = in.asVertex();
    assertThat(product.getIdentity()).isEqualTo(linked);
    assertThat(product.getString("name")).isEqualTo("bike");

    // the columns of a projection are records too, though the schema of this database has no Bike
    final Result row = remote.query("opencypher", "MATCH (o:Order)-[c:Contains]->(p) RETURN o, c, p, [p] AS list").next();
    assertThat(row.<Object>getProperty("o")).isInstanceOf(Vertex.class);
    assertThat(row.<Object>getProperty("c")).isInstanceOf(Edge.class);
    final Vertex projected = row.getProperty("p");
    assertThat(projected.getIdentity()).isEqualTo(linked);
    assertThat(projected.getTypeName()).isEqualTo("Bike");
    assertThat(projected.getLong("serial")).isEqualTo(7L);
    assertThat(projected.<Object>get("built")).isEqualTo(product.get("built"));
    assertThat(row.<List<Object>>getProperty("list").getFirst()).isInstanceOf(Vertex.class);

    final Edge has = product.getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next();
    assertThat(has.getInteger("since")).isEqualTo(2020);
    assertThat(has.getOut()).isEqualTo(linked);
    final Vertex part = product.getVertices(Vertex.DIRECTION.OUT).iterator().next();
    assertThat(part.getString("name")).isEqualTo("wheel");
    assertThat(part.getIdentity()).isEqualTo(has.getIn());
  }
}
