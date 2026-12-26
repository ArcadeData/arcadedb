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
package com.arcadedb.server.event;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.StaticBaseServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The event log keeps at most ten files, the one of the running server included, and lists them all - the current one too: it
 * is the one {@code get server events} answers by default, and a client has to be able to name it.
 */
class FileServerEventLogFilesTest extends StaticBaseServerTest {
  private static final String ROOT = "./target/event-log-files";

  private ArcadeDBServer server;

  @BeforeEach
  public void beginTest() {
    super.beginTest();
    FileUtils.deleteRecursively(new File(ROOT));
    final File logDirectory = new File(ROOT + "/log");
    assertThat(logDirectory.mkdirs()).isTrue();
    try {
      for (int i = 0; i < 12; i++)
        Files.writeString(new File(logDirectory, "server-event-log-20200101-000000." + i + ".jsonl").toPath(), "");
    } catch (final IOException e) {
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
  void tenFilesAreKeptTheCurrentOneIncludedAndAllAreListed() {
    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, ROOT);
    config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
    config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
    config.setValue(GlobalConfiguration.SERVER_PLUGINS, "");
    server = new ArcadeDBServer(config);
    server.start();

    final File[] onDisk = new File(ROOT + "/log").listFiles((d, n) -> n.startsWith("server-event-log-") && n.endsWith(".jsonl"));
    assertThat(onDisk).hasSize(10);

    final List<Object> listed = server.getEventLog().getFiles().toList();
    assertThat(listed).hasSize(10);
    for (final File f : onDisk)
      assertThat(listed).as("every file on disk is listed").contains(f.getName());
    assertThat(listed.getFirst()).as("the current file, the one with the highest counter, is listed first").asString()
        .endsWith(".12.jsonl");
    assertThat(new File(ROOT + "/log/server-event-log-20200101-000000.2.jsonl")).as("the oldest ones are deleted").doesNotExist();
    assertThat(new File(ROOT + "/log/server-event-log-20200101-000000.3.jsonl")).as("the newest ten are kept").exists();
  }
}
