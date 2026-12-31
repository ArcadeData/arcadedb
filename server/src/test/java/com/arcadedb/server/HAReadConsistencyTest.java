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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.Test;

import static com.arcadedb.database.Database.READ_CONSISTENCY.EVENTUAL;
import static com.arcadedb.database.Database.READ_CONSISTENCY.LINEARIZABLE;
import static com.arcadedb.database.Database.READ_CONSISTENCY.READ_YOUR_WRITES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14725: the rule that says which reads need the Raft log, and the level a request that names none is read at, exist once
 * for HTTP and gRPC. The transports only read their own headers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HAReadConsistencyTest {

  /** The configuration of a server whose default read consistency is {@code level}. */
  private static ContextConfiguration serverDefault(final String level) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_READ_CONSISTENCY, level);
    return configuration;
  }

  @Test
  void linearizableNeedsTheRaftLogWithOrWithoutABookmark() {
    assertThat(HAReadConsistency.needsTheRaftLog(LINEARIZABLE, false)).isTrue();
    assertThat(HAReadConsistency.needsTheRaftLog(LINEARIZABLE, true)).isTrue();
  }

  @Test
  void readYourWritesNeedsItOnlyWithABookmark() {
    assertThat(HAReadConsistency.needsTheRaftLog(READ_YOUR_WRITES, true)).isTrue();
    assertThat(HAReadConsistency.needsTheRaftLog(READ_YOUR_WRITES, false)).isFalse();
  }

  @Test
  void eventualAndNoLevelNeverNeedIt() {
    assertThat(HAReadConsistency.needsTheRaftLog(EVENTUAL, false)).isFalse();
    assertThat(HAReadConsistency.needsTheRaftLog(EVENTUAL, true)).isFalse();
    assertThat(HAReadConsistency.needsTheRaftLog(null, false)).isFalse();
    assertThat(HAReadConsistency.needsTheRaftLog(null, true)).isFalse();
  }

  @Test
  void aLevelIsReadInAnyCaseAndAnUnknownNameIsNone() {
    assertThat(HAReadConsistency.levelOf("linearizable")).isEqualTo(LINEARIZABLE);
    assertThat(HAReadConsistency.levelOf("Read_Your_Writes")).isEqualTo(READ_YOUR_WRITES);
    assertThat(HAReadConsistency.levelOf("EVENTUAL")).isEqualTo(EVENTUAL);
    assertThat(HAReadConsistency.levelOf("strict")).isNull();
    assertThat(HAReadConsistency.levelOf(null)).isNull();
  }

  @Test
  void theRequestedLevelPrecedesTheDefaultOfTheServer() {
    assertThat(HAReadConsistency.effectiveLevel(EVENTUAL, serverDefault("linearizable"))).isEqualTo(EVENTUAL);
    assertThat(HAReadConsistency.effectiveLevel(null, serverDefault("linearizable"))).isEqualTo(LINEARIZABLE);
    assertThat(HAReadConsistency.effectiveLevel(null, serverDefault("eventual"))).isEqualTo(EVENTUAL);
  }

  /** The level an installation gets when nobody configures one, on which both transports rely for a request without headers. */
  @Test
  void theDefaultOfAnUnconfiguredServerIsReadYourWrites() {
    final ContextConfiguration unconfigured = new ContextConfiguration();
    unconfigured.setValue(GlobalConfiguration.HA_READ_CONSISTENCY, GlobalConfiguration.HA_READ_CONSISTENCY.getDefValue());
    assertThat(HAReadConsistency.serverDefault(unconfigured)).isEqualTo(READ_YOUR_WRITES);
  }
}
