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

import com.arcadedb.engine.MaintenanceCoordinator.Operation;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code open database} met a {@code close database} still unwinding on the same database and answered 500 "Found active
 * instance of database ... already in use" about one time in three. Like every other whole-database operation it now answers
 * the in-progress refusal (409) and works once the close is over.
 */
class OpenDatabaseWhileClosingIT extends BaseGraphServerTest {
  @Test
  void openAnswersInProgressWhileACloseHoldsTheDatabase() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final String name = "openclose";
    controlPlane.createDatabase(name);
    try {
      controlPlane.closeDatabase(name);

      assertThat(getServer(0).getBackupCoordinator().begin(name, Operation.CLOSE)).as("the slot was free").isNull();
      try {
        assertThatThrownBy(() -> controlPlane.openDatabase(name)).isInstanceOf(ServerControlPlane.OperationInProgressException.class)
            .hasMessageContaining("already in progress");
      } finally {
        getServer(0).getBackupCoordinator().end(name, Operation.CLOSE);
      }

      controlPlane.openDatabase(name);
      assertThat(getServer(0).getRegisteredDatabase(name).isOpen()).isTrue();
      controlPlane.openDatabase(name);
    } finally {
      controlPlane.dropDatabase(name);
    }
  }
}
