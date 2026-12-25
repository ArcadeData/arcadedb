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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ha.raft.BaseRaftHATest;
import com.arcadedb.server.ha.raft.RaftReplicatedDatabase;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A write a follower forwards over HTTP for a gRPC client that did not declare that it reads linked RIDs (issue #15819): the leader refuses
 * a linked RID before it commits, and takes a text that looks like one for what it is, as the gRPC answer keeps the two apart.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("slow")
class CrossDatabaseLinkGrpcFollowerIT extends BaseRaftHATest {
  private static final String TARGET = "linkgrpcfollowertarget";

  private final int[] grpcPorts = allocateFixturePorts(2);

  private ManagedChannel channel;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    final String serverName = config.getValueAsString(GlobalConfiguration.SERVER_NAME);
    final int index = Integer.parseInt(serverName.substring(serverName.lastIndexOf('_') + 1));
    config.setValue("arcadedb.grpc.enabled", "true");
    config.setValue("arcadedb.grpc.port", String.valueOf(grpcPorts[index]));
    config.setValue("arcadedb.grpc.host", "localhost");
    config.setValue("arcadedb.grpc.reflection.enabled", "false");
    config.setValue("arcadedb.grpc.health.enabled", "false");
    final String plugins = config.getValueAsString(GlobalConfiguration.SERVER_PLUGINS);
    final String grpc = "GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin";
    config.setValue(GlobalConfiguration.SERVER_PLUGINS, plugins == null || plugins.isEmpty() ? grpc : plugins + "," + grpc);
  }

  @Override
  protected int getServerCount() {
    return 2;
  }

  @AfterEach
  void cleanUp() {
    if (channel != null)
      channel.shutdownNow();
    for (int i = 0; i < getServerCount(); i++)
      if (getServer(i) != null && getServer(i).isStarted() && getServer(i).existsDatabase(TARGET)) {
        getServer(i).getDatabaseForOperator(TARGET).getEmbedded().drop();
        getServer(i).removeDatabase(TARGET);
      }
  }

  @Test
  void aForwardedWriteIsRefusedForALinkedRidAndNotForAText() {
    final int leader = findLeaderIndex();
    assertThat(leader).isGreaterThanOrEqualTo(0);
    final ArcadeDBServer server = getServer(leader);
    server.createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    ((RaftReplicatedDatabase) server.getDatabaseForOperator(TARGET).getWrappedDatabaseInstance()).createInReplicas();
    final Database target = server.getDatabaseForOperator(TARGET);
    final Database source = getServerDatabase(leader, getDatabaseName());
    target.command("sql", "CREATE VERTEX TYPE Bike").close();
    source.command("sql", "CREATE DOCUMENT TYPE Audit").close();
    source.command("sql", "CREATE DATABASE LINK catalog TO " + TARGET).close();
    final RID[] bike = new RID[1];
    target.transaction(() -> bike[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity());
    final RID linked = DatabaseLinks.newRID(source, "catalog", bike[0]);
    waitForAllServers();

    channel = ManagedChannelBuilder.forAddress("localhost", grpcPorts[(leader + 1) % getServerCount()]).usePlaintext().build();
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub older = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())));

    assertThat(insert(older, "'#1:2:3'").getSuccess()).isTrue();
    assertThat(source.countType("Audit", false)).isEqualTo(1);

    assertThatThrownBy(() -> {
      final ExecuteCommandResponse answer = insert(older, linked.toString());
      if (!answer.getSuccess())
        throw new IllegalStateException(answer.getMessage());
    }).hasMessageContaining("inked");
    assertThat(source.countType("Audit", false)).as("refused before the commit").isEqualTo(1);

    // IN A PATH TOO
    source.command("sql", "CREATE VERTEX TYPE LinkedOrder").close();
    source.command("sql", "CREATE EDGE TYPE Rides UNIDIRECTIONAL").close();
    source.transaction(() -> source.newVertex("LinkedOrder").set("note", "new").save().newEdge("Rides", linked));
    waitForAllServers();
    final String write = "MATCH p = (o:LinkedOrder)-[:Rides]->(v) SET o.note = 'changed' RETURN ";
    assertThatThrownBy(() -> {
      final ExecuteCommandResponse answer = execute(older, "opencypher", write + "p");
      if (!answer.getSuccess())
        throw new IllegalStateException(answer.getMessage());
    }).hasMessageContaining("inked");
    assertThat(note(source)).as("refused before the commit").isEqualTo("new");
    assertThat(execute(older, "opencypher", write + "o.note").getSuccess()).isTrue();
    assertThat(note(source)).isEqualTo("changed");
  }

  private static String note(final Database database) {
    try (final ResultSet result = database.query("sql", "SELECT note FROM LinkedOrder")) {
      return result.next().getProperty("note");
    }
  }

  private ExecuteCommandResponse insert(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub, final String value) {
    return execute(stub, "sql", "INSERT INTO Audit SET item = " + value);
  }

  private ExecuteCommandResponse execute(final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub, final String language, final String command) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setLanguage(language)
        .setCommand(command).setReturnRows(true).setCredentials(
            DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build()).build());
  }
}
