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
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A {@code QuorumNotReachedException} says that the entry is certainly not committed, so the entry must not be sent afterwards.
 */
class RaftGroupCommitterInterruptTest {

  @Test
  void anEntryWhoseCallerWasInterruptedBeforeItsDispatchIsNeverSent() throws Exception {
    final RaftClient client = mock(RaftClient.class, RETURNS_DEEP_STUBS);
    final RaftClientReply success = mock(RaftClientReply.class);
    when(success.isSuccess()).thenReturn(true);
    final CompletableFuture<RaftClientReply> firstReply = new CompletableFuture<>();
    final List<String> sent = new CopyOnWriteArrayList<>();
    when(client.async().send(any(Message.class))).thenAnswer(invocation -> {
      sent.add(invocation.<Message>getArgument(0).getContent().toStringUtf8());
      return sent.size() == 1 ? firstReply : CompletableFuture.completedFuture(success);
    });

    final RaftGroupCommitter committer = new RaftGroupCommitter(client, Quorum.MAJORITY, 30_000);
    try {
      // the flusher waits for the reply of the first entry, so the second one stays in the queue
      final Thread first = new Thread(() -> committer.submitAndWait("first".getBytes()));
      first.start();
      await(() -> sent.size() == 1);

      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread second = new Thread(() -> {
        try {
          committer.submitAndWait("second".getBytes());
        } catch (final Throwable e) {
          failure.set(e);
        }
      });
      second.start();
      await(() -> committer.getQueuedBytes() == "second".length() && second.getState() == Thread.State.TIMED_WAITING);
      second.interrupt();
      second.join(10_000);
      assertThat(failure.get()).isInstanceOf(QuorumNotReachedException.class)
          .isNotInstanceOf(ReplicationDispatchedTimeoutException.class);

      firstReply.complete(success);
      first.join(10_000);
      // a third entry goes through after the second one had its turn
      committer.submitAndWait("third".getBytes());

      assertThat(sent).containsExactly("first", "third");
    } finally {
      committer.stop();
    }
  }

  private static void await(final BooleanSupplier condition) throws InterruptedException {
    final long deadline = System.nanoTime() + 10_000_000_000L;
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(deadline);
      Thread.sleep(5);
    }
  }
}
