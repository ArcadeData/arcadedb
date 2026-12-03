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
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.http.RetryLaterException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A LINEARIZABLE read that arrives while the Raft client of the node is not started yet (the HTTP server answers before the HA
 * plugin has started Raft) used to die on a NullPointerException, which the HTTP layer answers 500 with a stack trace in the log. It
 * is now refused with a RetryLaterException, which the HTTP layer answers 503 with a Retry-After.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ReadIndexBeforeTheRaftClientStartsTest {
  private static final class DetachedServer extends RaftHAServer {
    DetachedServer() {
      super(TestServerHelper.unstartedServer("localhost"), configuration());
    }

    private static ContextConfiguration configuration() {
      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.HA_SERVER_LIST, "localhost:2434:2480");
      return configuration;
    }

    @Override
    public boolean isLeader() {
      return false;
    }
  }

  @Test
  void aFollowerReadIsRefusedWithARetryableException() {
    assertThatThrownBy(() -> new DetachedServer().ensureLinearizableFollowerRead("db")).isInstanceOf(RetryLaterException.class)
        .hasMessageContaining("not started yet");
  }

  @Test
  void aReadIndexWithADeadlineIsRefusedWithARetryableException() {
    assertThatThrownBy(() -> new DetachedServer().fetchReadIndex(false, 100L)).isInstanceOf(RetryLaterException.class)
        .hasMessageContaining("not started yet");
  }
}
