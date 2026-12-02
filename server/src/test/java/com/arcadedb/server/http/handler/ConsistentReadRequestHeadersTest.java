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

import io.undertow.util.HeaderMap;
import io.undertow.util.HttpString;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A server configured for HA whose HA plugin has not wrapped the databases yet serves plain instances, from what the crash recovery
 * left on disk and before the Raft log was replayed over it. The reads that need the Raft log to be answered correctly are refused
 * there (503): the ones whose EFFECTIVE consistency is LINEARIZABLE, or READ_YOUR_WRITES with a bookmark to wait for. The effective
 * consistency is the one the HA branch of the handler applies once the database is wrapped: the request header, else the configured
 * default ({@code arcadedb.ha.readConsistency}).
 */
class ConsistentReadRequestHeadersTest {
  private static final String READ_YOUR_WRITES = "read_your_writes";
  private static final String LINEARIZABLE     = "linearizable";

  private static HeaderMap headers(final String... namesAndValues) {
    final HeaderMap map = new HeaderMap();
    for (int i = 0; i < namesAndValues.length; i += 2)
      map.put(new HttpString(namesAndValues[i]), namesAndValues[i + 1]);
    return map;
  }

  @Test
  void aLinearizableHeaderAsksForAConsistentReadWhateverTheDefault() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "linearizable"), READ_YOUR_WRITES)).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "LINEARIZABLE"), READ_YOUR_WRITES)).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "linearizable"), "eventual")).isTrue();
  }

  /**
   * The HA branch of the handler falls back to the configured default when the header is absent, so a cluster configured with
   * {@code arcadedb.ha.readConsistency=linearizable} reads LINEARIZABLE with no header at all.
   */
  @Test
  void aLinearizableDefaultAsksForAConsistentReadWithNoHeader() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), LINEARIZABLE)).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), "LINEARIZABLE")).isTrue();
  }

  @Test
  void anExplicitEventualHeaderOverridesALinearizableDefault() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "eventual"), LINEARIZABLE)).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(
        headers("X-ArcadeDB-Read-Consistency", "eventual", "X-ArcadeDB-Read-After", "915"), LINEARIZABLE)).isFalse();
  }

  @Test
  void readYourWritesAsksForAConsistentReadOnlyWithABookmark() {
    // The default: no bookmark, nothing to be consistent with
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), READ_YOUR_WRITES)).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "read_your_writes"), "eventual")).isFalse();

    // With the bookmark of a write, from the default or from the header
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-After", "915"), READ_YOUR_WRITES)).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Commit-Index", "915"), READ_YOUR_WRITES)).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(
        headers("X-ArcadeDB-Read-Consistency", "read_your_writes", "X-ArcadeDB-Read-After", "915"), "eventual")).isTrue();
  }

  @Test
  void aBlankBookmarkIsNoBookmark() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-After", " "), READ_YOUR_WRITES)).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-After", ""), READ_YOUR_WRITES)).isFalse();
  }

  @Test
  void eventualReadsAndPlainRequestsDoNot() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "eventual"), READ_YOUR_WRITES)).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), "eventual")).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-After", "915"), "eventual")).isFalse();
  }

  /**
   * A value that names no level sets no read-consistency context in the HA branch, so such a request is served as EVENTUAL: refusing
   * it here would refuse what the wrapped database serves.
   */
  @Test
  void aValueThatNamesNoLevelDoesNot() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "strict"), LINEARIZABLE)).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), "strict")).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap(), null)).isFalse();
  }
}
