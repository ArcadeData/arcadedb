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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.LeaderNotAvailableException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ReadConsistencyNotConfirmedException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.api.AsyncApi;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Map;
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
 * <p>
 * The refusal is not a {@link NeedRetryException}: the transaction an HTTP request runs in retries those in place, and every attempt
 * would wait for the quorum again. The same holds for a write a follower has to forward while no leader is elected.
 */
class LinearizableReadWithoutAQuorumTest {
  private static final String DB_NAME           = "linearizable503";
  private static final long   QUORUM_TIMEOUT_MS = 300L;
  private static final long   TRIPWIRE_MS       = 30_000L;

  @TempDir
  Path tempDir;

  private LocalDatabase local;

  @AfterEach
  void clearContext() {
    RaftReplicatedDatabase.removeReadConsistencyContext();
    if (local != null && local.isOpen())
      local.drop();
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

    assertThatThrownBy(() -> databaseWith(raft).query("sql", "SELECT FROM V"))
        .isInstanceOf(ReadConsistencyNotConfirmedException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("LINEARIZABLE").hasMessageContaining("no leader answered").hasCauseInstanceOf(ReplicationException.class);
  }

  @Test
  void aLeaderReadThatCannotBeConfirmedIsRefusedAsRetryable() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().leader(true).returns("isRemovedFromConfiguration", false);
    raft.on("ensureLinearizableRead", args -> {
      throw new ReplicationException("Lost leadership after ReadIndex confirmation");
    });
    RaftReplicatedDatabase.applyReadConsistencyContext(Database.READ_CONSISTENCY.LINEARIZABLE, -1L);

    assertThatThrownBy(() -> databaseWith(raft).query("sql", "SELECT FROM V"))
        .isInstanceOf(ReadConsistencyNotConfirmedException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("Lost leadership").hasCauseInstanceOf(ReplicationException.class);
  }

  /**
   * The transaction of an atomic HTTP request ({@code Database.transaction} with {@code arcadedb.txRetries} attempts) runs the read
   * once: refused as a {@code NeedRetryException}, the block was run again and every attempt waited the quorum timeout.
   */
  @Test
  void aReadRefusedInsideATransactionWithRetriesAsksTheQuorumOnce() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().leader(false).returns("isRemovedFromConfiguration", false);
    raft.on("ensureLinearizableFollowerRead", args -> {
      throw new ReplicationException("ReadIndex gave up after 300ms: no leader answered");
    });
    final RaftReplicatedDatabase database = overARealDatabase(raft, new ContextConfiguration());
    RaftReplicatedDatabase.applyReadConsistencyContext(Database.READ_CONSISTENCY.LINEARIZABLE, -1L);

    assertThatThrownBy(() -> database.transaction(() -> database.query("sql", "SELECT FROM Doc").close(), false, 3))
        .isInstanceOf(ReadConsistencyNotConfirmedException.class).hasMessageContaining("no leader answered");

    assertThat(raft.calls("ensureLinearizableFollowerRead")).as("one wait for the quorum, not one per attempt").hasSize(1);
    assertThat(database.isTransactionActive()).as("the refused transaction is rolled back").isFalse();
  }

  /**
   * A write a follower has to forward while no leader is elected gives up after {@code arcadedb.ha.forwardLeaderWaitTimeoutMs} with
   * the retryable refusal (HTTP 503). It was a plain {@code TransactionException}, answered 500 "Error on transaction commit".
   */
  @Test
  void aWriteForwardedWithNoLeaderElectedIsRefusedAsLeaderNotAvailable() throws Exception {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_FORWARD_LEADER_WAIT_TIMEOUT_MS, 50);
    // No leader address is known to the fake: the wait for one runs out
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().leader(false);
    final RaftReplicatedDatabase database = overARealDatabase(raft, configuration);
    final Method forward = RaftReplicatedDatabase.class.getDeclaredMethod("forwardCommandToLeaderViaRaft", String.class,
        String.class, Map.class, Object[].class, boolean.class);
    forward.setAccessible(true);

    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> {
      try {
        forward.invoke(database, "sql", "INSERT INTO Doc SET a = 1", null, new Object[0], true);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }).isInstanceOf(LeaderNotAvailableException.class).isNotInstanceOf(NeedRetryException.class)
        .hasMessageContaining("Cannot forward command to leader").hasMessageContaining("no leader elected within 50ms");
    watch.assertGaveUpWithin(TRIPWIRE_MS, "a forward bounded by arcadedb.ha.forwardLeaderWaitTimeoutMs from one that waits for a leader for ever");
  }

  /** The HA wrapper over a real database with a {@code Doc} type, dropped when the test ends. */
  private RaftReplicatedDatabase overARealDatabase(final RaftHAServer raft, final ContextConfiguration configuration) {
    local = (LocalDatabase) new DatabaseFactory(tempDir.resolve(DB_NAME).toString()).create();
    local.getSchema().createDocumentType("Doc");
    return new RaftReplicatedDatabase(TestServerHelper.unstartedServer("replica", configuration), local, raft);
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
