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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A read that asks for LINEARIZABLE is refused while the databases are plain instances. The window did not end when the HA wrapper
 * was installed ({@code setDatabaseWrapper}) but when the databases opened before it were re-wrapped ({@code rewrapDatabases}):
 * a read that arrived in between was answered from the plain database, with no read-consistency context, as if it were EVENTUAL.
 */
class HaWrapperPendingWindowTest {

  @Test
  void theWindowStaysOpenUntilTheDatabasesAreRewrapped() {
    final ArcadeDBServer server = TestServerHelper.unstartedServer("localhost");

    server.setDatabaseWrapper(db -> db);
    assertThat(server.isAwaitingHAWrapper()).as("wrapper installed, databases not re-wrapped yet").isTrue();

    server.rewrapDatabases();
    assertThat(server.isAwaitingHAWrapper()).as("every database is wrapped now").isFalse();
  }

  @Test
  void removingTheWrapperClosesTheWindow() {
    final ArcadeDBServer server = TestServerHelper.unstartedServer("localhost");
    server.setDatabaseWrapper(db -> db);

    server.setDatabaseWrapper(null);

    assertThat(server.isAwaitingHAWrapper()).isFalse();
  }
}
