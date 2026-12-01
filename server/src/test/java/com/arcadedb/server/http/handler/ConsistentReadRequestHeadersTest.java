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
 * left on disk and before the Raft log was replayed over it. The reads that ask for more than EVENTUAL consistency are refused
 * there (503), so they are recognised from the request headers alone.
 */
class ConsistentReadRequestHeadersTest {
  private static HeaderMap headers(final String name, final String value) {
    final HeaderMap map = new HeaderMap();
    map.put(new HttpString(name), value);
    return map;
  }

  @Test
  void linearizableAndReadYourWritesAskForAConsistentRead() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "linearizable"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "LINEARIZABLE"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "read_your_writes"))).isTrue();
  }

  @Test
  void aBookmarkAsksForAConsistentRead() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-After", "915"))).isTrue();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Commit-Index", "915"))).isTrue();
  }

  @Test
  void eventualReadsAndPlainRequestsDoNot() {
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(headers("X-ArcadeDB-Read-Consistency", "eventual"))).isFalse();
    assertThat(DatabaseAbstractHandler.asksForAConsistentRead(new HeaderMap())).isFalse();
  }
}
