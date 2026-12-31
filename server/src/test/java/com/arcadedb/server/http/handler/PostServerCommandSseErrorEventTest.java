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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15761: the SSE {@code error} event of a streamed restore or import named the class of the failure's
 * <b>cause</b>, whatever the failure was. That is right for a wrapper that only says "Error restoring database", and
 * wrong when the outer exception is the one that carries the meaning: a restore the majority committed, whose last
 * member did not confirm in time, is raised as a {@link TransactionCommittedRemotelyException} subtype caused by a
 * {@link TimeoutException}, and the stream reported the timeout. A client took a committed restore for one that
 * timed out, and in production mode, where the message is concealed, the class name is all it has.
 * <p>
 * The event is built by the real handler of a real server that is never started: the failure is the one the control
 * plane raises once the stream has begun, which is the only point where the answer is an event and not a status code.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PostServerCommandSseErrorEventTest {
  private static final String COMMITTED_MESSAGE = "ALL quorum not reached after MAJORITY commit at logIndex=42: do NOT retry";
  private static final String TIMEOUT_MESSAGE   = "no confirmation from peer-2 within 10000ms";

  @RegisterExtension
  final UnstartedHttpServers httpServers = new UnstartedHttpServers();

  /** What the HA leader raises when the majority committed and one member did not confirm in time. */
  private static final class CommittedButNotConfirmedByEveryPeer extends TransactionCommittedRemotelyException {
    private CommittedButNotConfirmedByEveryPeer(final String message, final Throwable cause) {
      super(message, cause);
    }
  }

  @Test
  void aCommittedOutcomeIsNamedAndNotTheTimeoutThatCausedIt() {
    final JSONObject event = errorEvent("development",
        new CommittedButNotConfirmedByEveryPeer(COMMITTED_MESSAGE, new TimeoutException(TIMEOUT_MESSAGE)));

    assertThat(event.getString("status")).isEqualTo("error");
    assertThat(event.getString("exception"))
        .as("the event names the failure the non-streaming answer names with its 409: " + event)
        .isEqualTo(CommittedButNotConfirmedByEveryPeer.class.getName());
    assertThat(event.getString("message")).as("and its message, not the one of the cause").isEqualTo(COMMITTED_MESSAGE);
  }

  @Test
  void aCommittedOutcomeIsNamedInProductionModeWhereTheClassIsAllTheClientHas() {
    final JSONObject event = errorEvent("production",
        new CommittedButNotConfirmedByEveryPeer(COMMITTED_MESSAGE, new TimeoutException(TIMEOUT_MESSAGE)));

    assertThat(event.getString("exception")).isEqualTo(CommittedButNotConfirmedByEveryPeer.class.getName());
    assertThat(event.getString("message"))
        .as("the message stays concealed in production mode (issue #7472): " + event)
        .isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    assertThat(event.toString()).doesNotContain(COMMITTED_MESSAGE).doesNotContain(TIMEOUT_MESSAGE);
  }

  @Test
  void aCommittedOutcomeUnderAGenericWrapperIsStillNamed() {
    final JSONObject event = errorEvent("development", new TransactionException("Error on transaction commit",
        new CommittedButNotConfirmedByEveryPeer(COMMITTED_MESSAGE, new TimeoutException(TIMEOUT_MESSAGE))));

    assertThat(event.getString("exception")).isEqualTo(CommittedButNotConfirmedByEveryPeer.class.getName());
    assertThat(event.getString("message")).isEqualTo(COMMITTED_MESSAGE);
  }

  @Test
  void anUnknownOutcomeIsNamedAndNotTheTimeoutThatCausedIt() {
    final String message = "The outcome of the write is unknown: it may have been applied";
    for (final String mode : new String[] { "development", "production" }) {
      final JSONObject event = errorEvent(mode, new TransactionOutcomeUnknownException(message, new TimeoutException(TIMEOUT_MESSAGE)));

      assertThat(event.getString("exception")).as(mode + ": " + event).isEqualTo(TransactionOutcomeUnknownException.class.getName());
      assertThat(event.getString("message")).as(mode + ": " + event)
          .isEqualTo("production".equals(mode) ? ArcadeDBServer.CONCEALED_ERROR_MESSAGE : message);
    }
  }

  /**
   * The control plane wraps what the restore or import machinery raised in a {@link CommandExecutionException} that
   * says only which operation failed. No mapping recognises it, so the event keeps naming the failure underneath.
   */
  @Test
  void aPlainWrapperStillNamesTheFailureItWraps() {
    final String diagnosis = "No space left on device";
    final JSONObject event = errorEvent("development", new CommandExecutionException("Error restoring database", new IOException(diagnosis)));

    assertThat(event.getString("exception")).as(event.toString()).isEqualTo(IOException.class.getName());
    assertThat(event.getString("message")).isEqualTo(diagnosis);

    final JSONObject concealed = errorEvent("production",
        new CommandExecutionException("Error restoring database", new IOException(diagnosis)));
    assertThat(concealed.getString("exception")).isEqualTo(IOException.class.getName());
    assertThat(concealed.getString("message")).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  @Test
  void aFailureWithNoCauseIsNamedAsItself() {
    final String message = "The target of the restore appeared while it was running";
    final JSONObject event = errorEvent("development", new CommandExecutionException(message));

    assertThat(event.getString("exception")).isEqualTo(CommandExecutionException.class.getName());
    assertThat(event.getString("message")).isEqualTo(message);
  }

  @Test
  void aWrapperWhoseCauseHasNoMessageKeepsItsOwn() {
    final JSONObject event = errorEvent("development", new CommandExecutionException("Error restoring database", new IOException()));

    assertThat(event.getString("exception")).isEqualTo(IOException.class.getName());
    assertThat(event.getString("message")).isEqualTo("Error restoring database");
  }

  private JSONObject errorEvent(final String serverMode, final RuntimeException failure) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.SERVER_MODE, serverMode);
    final ArcadeDBServer server = TestServerHelper.unstartedServer("issue15761", configuration);
    return new PostServerCommandHandler(httpServers.of(server)).errorEvent(failure);
  }
}
