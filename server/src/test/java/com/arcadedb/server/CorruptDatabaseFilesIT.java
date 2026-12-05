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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A database whose configuration.json is empty cannot be opened. It must not keep the other databases down at boot, and it
 * must be possible to drop it through the control plane (the only other way out was deleting its directory by hand).
 */
class CorruptDatabaseFilesIT extends StaticBaseServerTest {
  private static final String ROOT = "./target/corrupt-database-files";

  private ArcadeDBServer server;

  @BeforeEach
  public void beginTest() {
    super.beginTest();
    FileUtils.deleteRecursively(new File(ROOT));
    for (final String name : new String[] { "good", "bad" }) {
      try (final DatabaseFactory factory = new DatabaseFactory(ROOT + "/databases/" + name); final Database db = factory.create()) {
        db.getSchema().createVertexType("V");
      }
    }
    try {
      Files.write(new File(ROOT + "/databases/bad/configuration.json").toPath(), new byte[0]);
    } catch (final java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }

  @AfterEach
  public void endTest() {
    if (server != null && server.isStarted())
      server.stop();
    FileUtils.deleteRecursively(new File(ROOT));
    super.endTest();
  }

  @Test
  void theServerBootsAndTheUnreadableDatabaseCanBeDropped() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, ROOT);
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, ROOT + "/databases");
    config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
    config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
    config.setValue(GlobalConfiguration.SERVER_PLUGINS, "");

    server = new ArcadeDBServer(config);
    server.start();

    assertThat(server.isStarted()).as("one unreadable database does not stop the server").isTrue();
    assertThat(server.getDatabase("good").getSchema().existsType("V")).isTrue();

    final ServerControlPlane controlPlane = new ServerControlPlane(server);
    controlPlane.dropDatabase("bad");

    assertThat(new File(ROOT + "/databases/bad")).doesNotExist();
    assertThat(server.getAvailableDatabaseNames()).contains("good").doesNotContain("bad");
    assertThat(server.getDatabase("good").getSchema().existsType("V")).isTrue();
  }
}
