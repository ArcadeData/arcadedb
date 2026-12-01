/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import com.arcadedb.database.Database;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.api.AsyncApi;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.concurrent.CompletableFuture;

import static com.arcadedb.utility.SubclassMocks.mock;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

/**
 * A LINEARIZABLE read on a node that cannot reach the leader's quorum must fail within {@code arcadedb.ha.quorumTimeout} and
 * must be answered as retryable (HTTP 503). It used to wait for the 60 attempts of the shared Raft client (73 to 83 s measured
 * on an isolated follower and on an isolated leader) and then leave as a {@link ReplicationException}, which the HTTP layer
 * answers 500 "Internal error".
 */
class LinearizableReadWithoutAQuorumTest {
  private static final String DB_NAME           = "linearizable503";
  private static final long   QUORUM_TIMEOUT_MS = 300L;
  private static final long   TRIPWIRE_MS       = 30_000L;

  @AfterEach
  void clearContext() {
    RaftReplicatedDatabase.removeReadConsistencyContext();
  }

  @Test
  void aFollowerThatGetsNoReadIndexGivesUpAtTheQuorumTimeoutAndCancelsTheRequest() {
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final DetachedServer raft = new DetachedServer();
    raft.raftClient = clientSending(request);

    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> raft.ensureLinearizableFollowerRead(DB_NAME)).isInstanceOf(ReplicationException.class)
        .hasMessageContaining("ReadIndex gave up");
    watch.assertGaveUpWithin(TRIPWIRE_MS, "a ReadIndex round bounded by arcadedb.ha.quorumTimeout from the minute of the client's retries");
    assertThat(request.isCancelled()).as("the request stops retrying once the read gave up").isTrue();
  }

  @Test
  void aLeaderThatGetsNoReadIndexGivesUpAtTheQuorumTimeoutAndCancelsTheRequest() {
    final CompletableFuture<RaftClientReply> request = new CompletableFuture<>();
    final DetachedServer raft = new DetachedServer();
    raft.raftClient = clientSending(request);

    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> raft.ensureLinearizableRead(DB_NAME)).isInstanceOf(ReplicationException.class)
        .hasMessageContaining("ReadIndex gave up");
    watch.assertGaveUpWithin(TRIPWIRE_MS, "a ReadIndex round bounded by arcadedb.ha.quorumTimeout from the minute of the client's retries");
    assertThat(request.isCancelled()).as("the request stops retrying once the read gave up").isTrue();
  }

  @Test
  void aFollowerReadThatCannotBeConfirmedIsRefusedAsRetryable() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().leader(false).returns("isRemovedFromConfiguration", false);
    raft.on("ensureLinearizableFollowerRead", args -> {
      throw new ReplicationException("ReadIndex gave up after 300ms: no leader answered");
    });
    RaftReplicatedDatabase.applyReadConsistencyContext(Database.READ_CONSISTENCY.LINEARIZABLE, -1L);

    assertThatThrownBy(() -> databaseWith(raft).query("sql", "SELECT FROM V")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("LINEARIZABLE").hasMessageContaining("no leader answered").hasCauseInstanceOf(ReplicationException.class);
  }

  @Test
  void aLeaderReadThatCannotBeConfirmedIsRefusedAsRetryable() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().leader(true).returns("isRemovedFromConfiguration", false);
    raft.on("ensureLinearizableRead", args -> {
      throw new ReplicationException("Lost leadership after ReadIndex confirmation");
    });
    RaftReplicatedDatabase.applyReadConsistencyContext(Database.READ_CONSISTENCY.LINEARIZABLE, -1L);

    assertThatThrownBy(() -> databaseWith(raft).query("sql", "SELECT FROM V")).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("Lost leadership").hasCauseInstanceOf(ReplicationException.class);
  }

  private static RaftReplicatedDatabase databaseWith(final RaftHAServer raft) {
    final LocalDatabase proxied = mock(LocalDatabase.class);
    when(proxied.getName()).thenReturn(DB_NAME);
    final ArcadeDBServer server = TestServerHelper.unstartedServer();
    return new RaftReplicatedDatabase(server, proxied, raft);
  }

  /** A Raft client whose unordered read-only request is {@code request}, which stays pending. */
  private static RaftClient clientSending(final CompletableFuture<RaftClientReply> request) {
    final AsyncApi async = (AsyncApi) Proxy.newProxyInstance(AsyncApi.class.getClassLoader(), new Class<?>[] { AsyncApi.class },
        (proxy, method, args) -> {
          if ("sendReadOnlyUnordered".equals(method.getName()))
            return request;
          if ("toString".equals(method.getName()))
            return "AsyncApi stand-in";
          throw new UnsupportedOperationException(method.getName());
        });
    return (RaftClient) Proxy.newProxyInstance(RaftClient.class.getClassLoader(), new Class<?>[] { RaftClient.class },
        (proxy, method, args) -> {
          if ("async".equals(method.getName()))
            return async;
          if ("toString".equals(method.getName()))
            return "RaftClient stand-in";
          throw new UnsupportedOperationException(method.getName());
        });
  }

  /** A real, detached {@link RaftHAServer} with a short quorum timeout. */
  private static final class DetachedServer extends RaftHAServer {
    DetachedServer() {
      super(TestServerHelper.unstartedServer("localhost"), configuration());
    }

    private static ContextConfiguration configuration() {
      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.HA_SERVER_LIST, "localhost:2434:2480");
      configuration.setValue(GlobalConfiguration.HA_QUORUM_TIMEOUT, QUORUM_TIMEOUT_MS);
      return configuration;
    }

    @Override
    public boolean isLeader() {
      return true;
    }
  }
}
