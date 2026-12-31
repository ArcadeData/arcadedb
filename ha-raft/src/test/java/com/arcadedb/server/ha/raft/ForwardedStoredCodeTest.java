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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.StoredCodeUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.StaticBaseServerTest;
import com.arcadedb.server.TestServerHelper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A follower forwards a command by the name of its user. When code stored in the database runs the command, the forward says so in a
 * header of its own, and everything else in it is as an older leader expects it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ForwardedStoredCodeTest {
  private static final String PATH = "target/databases/ForwardedStoredCodeTest";

  private final List<String>           users      = new CopyOnWriteArrayList<>();
  private final List<Boolean>          storedCode = new CopyOnWriteArrayList<>();
  private final List<Boolean>          clientKeys = new CopyOnWriteArrayList<>();
  private       HttpServer             leader;
  private       DatabaseFactory        factory;
  private       LocalDatabase          local;
  private       RaftReplicatedDatabase replicated;

  @BeforeEach
  void startLeader() throws Exception {
    leader = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), StaticBaseServerTest.allocateFreePorts(1)[0]), 16);
    leader.createContext("/", exchange -> {
      users.add(exchange.getRequestHeaders().getFirst(PeerRequest.FORWARDED_USER_HEADER));
      storedCode.add(exchange.getRequestHeaders().containsKey(LeaderForwardContext.FORWARDED_STORED_CODE_HEADER));
      clientKeys.add(exchange.getRequestHeaders().containsKey(ForwardedRequestIdContext.CLIENT_KEY_HEADER));
      exchange.getRequestBody().readAllBytes();
      final byte[] answer = "{\"result\":[]}".getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, answer.length);
      try (final OutputStream out = exchange.getResponseBody()) {
        out.write(answer);
      }
    });
    leader.start();

    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    local = (LocalDatabase) factory.create();
    local.getSchema().createDocumentType("Item");

    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_PROXY_COMMAND_TIMEOUT, 30_000L);
    final String address = leader.getAddress().getAddress().getHostAddress() + ":" + leader.getAddress().getPort();
    replicated = new RaftReplicatedDatabase(TestServerHelper.unstartedServer((String) null, configuration), local,
        FakeRaftHAServer.detached().leaderHttpAddress(address).clusterToken("test-token").leader(false));
  }

  @AfterEach
  void stopLeader() {
    leader.stop(0);
    bind(null);
    local.close();
    // Dropped through a fresh instance, which no replicated wrapper holds
    factory.open().drop();
    factory.close();
  }

  @Test
  void theLeaderIsToldWhenStoredCodeRunsTheCommand() {
    bind(root());
    replicated.command("sql", "INSERT INTO Item SET n = 1").close();
    StoredCodeUser.run(replicated, () -> {
      replicated.command("sql", "INSERT INTO Item SET n = 2").close();
      return null;
    });
    replicated.command("sql", "INSERT INTO Item SET n = 3").close();

    assertThat(users).containsExactly("root", "root", "root");
    assertThat(storedCode).containsExactly(false, true, false);
  }

  /** A body that runs the very statement of the client does not take the answer of the client's request for its own. */
  @Test
  void theForwardOfStoredCodeIsNotTheRequestOfTheClient() {
    final String sql = "INSERT INTO Item SET n = 1";
    bind(root());
    try {
      publishRequest(sql);
      replicated.command("sql", sql).close();
      publishRequest(sql);
      StoredCodeUser.run(replicated, () -> {
        replicated.command("sql", sql).close();
        return null;
      });
    } finally {
      ForwardedRequestIdContext.clear();
    }
    assertThat(clientKeys).containsExactly(true, false);
  }

  private static void publishRequest(final String sql) {
    ForwardedRequestIdContext.set("client-1", "a".repeat(64), true);
    ForwardedRequestIdContext.declareWholeRequestCommand("sql", sql, new JSONObject().put("language", "sql").put("command", sql).toString());
  }

  private void bind(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(local.getDatabasePath()).setCurrentUser(user);
  }

  private static SecurityDatabaseUser root() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "root";
      }

      @Override
      public boolean isServerAdministrator() {
        return true;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
