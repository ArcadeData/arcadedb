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
import com.arcadedb.database.Database;
import io.undertow.util.HeaderMap;
import io.undertow.util.HttpString;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A server configured for HA whose HA plugin has not wrapped the databases yet serves plain instances, from what the crash recovery
 * left on disk and before the Raft log was replayed over it. The reads that need the Raft log to be answered correctly are refused
 * there (503): the ones whose EFFECTIVE consistency is LINEARIZABLE, or READ_YOUR_WRITES with a bookmark to wait for. The effective
 * consistency is the one the HA branch of the handler applies once the database is wrapped: the request header, else the default of
 * the server ({@code arcadedb.ha.readConsistency}).
 */
class ConsistentReadRequestHeadersTest {
  private static final String CONSISTENCY_HEADER = "X-ArcadeDB-Read-Consistency";
  private static final String READ_AFTER_HEADER  = "X-ArcadeDB-Read-After";
  private static final String COMMIT_INDEX       = "X-ArcadeDB-Commit-Index";

  private static HeaderMap headers(final String... namesAndValues) {
    final HeaderMap map = new HeaderMap();
    for (int i = 0; i < namesAndValues.length; i += 2)
      map.put(new HttpString(namesAndValues[i]), namesAndValues[i + 1]);
    return map;
  }

  /** The configuration of a server whose default read consistency is {@code level}. */
  private static ContextConfiguration serverDefault(final String level) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_READ_CONSISTENCY, level);
    return configuration;
  }

  @Test
  void aLinearizableHeaderAsksForAConsistentReadWhateverTheDefault() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "linearizable"),
        serverDefault("read_your_writes"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "LINEARIZABLE"),
        serverDefault("read_your_writes"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "linearizable"),
        serverDefault("eventual"))).isTrue();
  }

  /**
   * The HA branch of the handler falls back to the default of the server when the header is absent, so a cluster configured with
   * {@code arcadedb.ha.readConsistency=linearizable} reads LINEARIZABLE with no header at all.
   */
  @Test
  void aLinearizableDefaultAsksForAConsistentReadWithNoHeader() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), serverDefault("linearizable"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), serverDefault("LINEARIZABLE"))).isTrue();
  }

  @Test
  void anExplicitEventualHeaderOverridesALinearizableDefault() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "eventual"),
        serverDefault("linearizable"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(
        headers(CONSISTENCY_HEADER, "eventual", READ_AFTER_HEADER, "915"), serverDefault("linearizable"))).isFalse();
  }

  @Test
  void readYourWritesAsksForAConsistentReadOnlyWithABookmark() {
    // The default: no bookmark, nothing to be consistent with
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), serverDefault("read_your_writes"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "read_your_writes"),
        serverDefault("eventual"))).isFalse();

    // With the bookmark of a write, from the default or from the header
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(READ_AFTER_HEADER, "915"),
        serverDefault("read_your_writes"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(COMMIT_INDEX, "915"),
        serverDefault("read_your_writes"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(
        headers(CONSISTENCY_HEADER, "read_your_writes", READ_AFTER_HEADER, "915"), serverDefault("eventual"))).isTrue();
  }

  @Test
  void aBlankBookmarkIsNoBookmark() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(READ_AFTER_HEADER, " "),
        serverDefault("read_your_writes"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(READ_AFTER_HEADER, ""),
        serverDefault("read_your_writes"))).isFalse();
  }

  @Test
  void eventualReadsAndPlainRequestsDoNot() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "eventual"),
        serverDefault("read_your_writes"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), serverDefault("eventual"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(READ_AFTER_HEADER, "915"), serverDefault("eventual"))).isFalse();
  }

  /**
   * A value that names no level sets no read-consistency context in the HA branch, so such a request is served as EVENTUAL: refusing
   * it here would refuse what the wrapped database serves.
   */
  @Test
  void aValueThatNamesNoLevelDoesNot() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers(CONSISTENCY_HEADER, "strict"),
        serverDefault("linearizable"))).isFalse();
    assertThat(DatabaseAbstractHandler.requestedReadConsistency(headers(CONSISTENCY_HEADER, "strict"),
        serverDefault("linearizable"))).isNull();
  }

  @Test
  void theHeaderPrecedesTheDefaultAndTheDefaultIsTheFallback() {
    assertThat(DatabaseAbstractHandler.requestedReadConsistency(headers(CONSISTENCY_HEADER, "Eventual"),
        serverDefault("linearizable"))).isEqualTo(Database.READ_CONSISTENCY.EVENTUAL);
    assertThat(DatabaseAbstractHandler.requestedReadConsistency(new HeaderMap(), serverDefault("linearizable")))
        .isEqualTo(Database.READ_CONSISTENCY.LINEARIZABLE);
  }

  @Test
  void theReadAfterHeaderPrecedesTheLegacyCommitIndexHeader() {
    assertThat(DatabaseAbstractHandler.readBookmarkHeader(headers(READ_AFTER_HEADER, "7", COMMIT_INDEX, "9")).getFirst()).isEqualTo("7");
    assertThat(DatabaseAbstractHandler.readBookmarkHeader(headers(COMMIT_INDEX, "9")).getFirst()).isEqualTo("9");
    assertThat(DatabaseAbstractHandler.readBookmarkHeader(new HeaderMap())).isNull();
  }
}
