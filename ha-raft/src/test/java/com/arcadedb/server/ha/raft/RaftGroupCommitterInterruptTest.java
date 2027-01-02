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

import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.api.AsyncApi;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code QuorumNotReachedException} says that the entry is certainly not committed, so the entry must not be sent afterwards
 * (issue #15999).
 */
class RaftGroupCommitterInterruptTest {
  private static final long WAIT_MS = 10_000;

  private final List<String>                       sent       = new CopyOnWriteArrayList<>();
  private final CompletableFuture<RaftClientReply> firstReply = new CompletableFuture<>();
  private final RaftGroupCommitter                 committer  = new RaftGroupCommitter(client(), Quorum.MAJORITY, 30_000);

  @AfterEach
  void stopCommitter() {
    committer.stop();
  }

  @Test
  void anEntryWhoseCallerWasInterruptedBeforeItsDispatchIsNeverSent() throws Exception {
    // the flusher waits for the reply of the first entry, so the second one stays in the queue
    final Submitter first = new Submitter("first");
    await(() -> sent.size() == 1, "the first entry to be sent");

    final Submitter second = new Submitter("second");
    await(() -> committer.getQueuedBytes() == "second".length() && second.isWaiting(), "the second entry to be queued");
    second.thread.interrupt();
    assertThat(second.outcome()).isInstanceOf(QuorumNotReachedException.class)
        .isNotInstanceOf(ReplicationDispatchedTimeoutException.class);

    firstReply.complete(success());
    assertThat(first.outcome()).isNull();
    // a third entry goes through after the second one had its turn
    committer.submitAndWait("third".getBytes());

    assertThat(sent).containsExactly("first", "third");
  }

  @Test
  void anEntryWhoseCallerWasInterruptedAfterItsDispatchHasAnUnknownOutcome() throws Exception {
    final Submitter first = new Submitter("first");
    await(() -> sent.size() == 1 && first.isWaiting(), "the first entry to be sent");
    first.thread.interrupt();

    assertThat(first.outcome()).isInstanceOf(ReplicationDispatchedTimeoutException.class);
  }

  /** Submits one entry on its own thread and keeps how that ended. */
  private final class Submitter {
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Thread                     thread;

    private Submitter(final String entry) {
      thread = new Thread(() -> {
        try {
          committer.submitAndWait(entry.getBytes());
        } catch (final Throwable e) {
          failure.set(e);
        }
      }, "submitter-" + entry);
      thread.setDaemon(true);
      thread.start();
    }

    private boolean isWaiting() {
      return thread.getState() == Thread.State.TIMED_WAITING;
    }

    /** What the submission threw, null when it was replicated. */
    private Throwable outcome() throws InterruptedException {
      await(() -> !thread.isAlive(), thread.getName() + " to end");
      return failure.get();
    }
  }

  /** A Raft client that records what it is asked to send: the first entry waits for {@link #firstReply}, the others succeed. */
  private RaftClient client() {
    final AsyncApi async = (AsyncApi) Proxy.newProxyInstance(AsyncApi.class.getClassLoader(), new Class<?>[] { AsyncApi.class },
        (proxy, method, args) -> {
          if (!"send".equals(method.getName()))
            throw new UnsupportedOperationException(method.getName());
          sent.add(((Message) args[0]).getContent().toStringUtf8());
          return sent.size() == 1 ? firstReply : CompletableFuture.completedFuture(success());
        });
    return (RaftClient) Proxy.newProxyInstance(RaftClient.class.getClassLoader(), new Class<?>[] { RaftClient.class },
        (proxy, method, args) -> {
          if ("async".equals(method.getName()))
            return async;
          throw new UnsupportedOperationException(method.getName());
        });
  }

  private static RaftClientReply success() {
    return RaftClientReply.newBuilder().setClientId(ClientId.randomId()).setServerId(RaftPeerId.valueOf("A"))
        .setGroupId(RaftGroupId.randomId()).setCallId(1).setSuccess(true).build();
  }

  private static void await(final BooleanSupplier condition, final String what) throws InterruptedException {
    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    while (!condition.getAsBoolean()) {
      stopwatch.assertGaveUpWithin(WAIT_MS, "a short wait for " + what + " from one that never ends");
      Thread.sleep(5);
    }
  }
}
