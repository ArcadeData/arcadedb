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
package com.arcadedb.server.backup;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code set backup config} wrote the document to {@code config/backup.json} and only then, if the auto-backup plugin was running,
 * asked the plugin to reload it. A document the plugin refuses (a frequency below one minute, a CRON expression that does not parse,
 * a retention of zero files) was therefore either accepted with {@code ok} (plugin not running) or answered with an error (plugin
 * running) and in both cases left on disk, and the plugin refuses that same file when the server starts: "Error starting plugin",
 * the server does not come up. The document is now validated the way the server reads it before it is written.
 */
class SetBackupConfigValidationIT extends BaseGraphServerTest {
  private static final String[] REFUSED_AT_STARTUP = {
      "{\"enabled\":true,\"defaults\":{\"schedule\":{\"type\":\"frequency\",\"frequencyMinutes\":0}}}",
      "{\"enabled\":true,\"defaults\":{\"schedule\":{\"type\":\"cron\",\"expression\":\"every day\"}}}",
      "{\"enabled\":true,\"defaults\":{\"retention\":{\"maxFiles\":0}}}",
      "{\"enabled\":true,\"databases\":{\"mydb\":{\"schedule\":{\"type\":\"hourly\"}}}}",
      "{\"enabled\":true,\"defaults\":{\"schedule\":{\"frequencyMinutes\":\"often\"}}}",
      "{\"enabled\":true,\"defaults\":{\"compressionLevel\":10}}",
      "{\"enabled\":true,\"defaults\":{\"schedule\":{\"type\":\"frequency\",\"timeWindow\":{\"start\":\"25:00\"}}}}",
      "{\"enabled\":true,\"defaults\":\"yes\"}",
      "{\"enabled\":true,\"backupDirectory\":{\"path\":\"backups\"}}" };

  private static final String GOOD = "{\"version\":1,\"enabled\":false,\"backupDirectory\":\"set-backup-config-validation\","
      + "\"defaults\":{\"schedule\":{\"type\":\"frequency\",\"frequencyMinutes\":30},\"retention\":{\"maxFiles\":3}}}";

  private Path configFile;

  @BeforeEach
  void locateTheConfigFile() throws IOException {
    configFile = Path.of(getServer(0).getConfigPath(), AutoBackupConfig.CONFIG_FILE_NAME);
    Files.deleteIfExists(configFile);
  }

  @AfterEach
  void deleteTheConfigFile() throws IOException {
    Files.deleteIfExists(configFile);
  }

  @Test
  void aDocumentTheServerWouldRefuseAtStartupIsRefusedAndNotWritten() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));

    for (final String refused : REFUSED_AT_STARTUP) {
      assertThatThrownBy(() -> controlPlane.setBackupConfig(new JSONObject(refused))).as(refused)
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(configFile).as("nothing is written for " + refused).doesNotExist();
    }
  }

  @Test
  void aRefusedDocumentLeavesTheLastGoodOneInPlace() throws IOException {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));

    controlPlane.setBackupConfig(new JSONObject(GOOD));
    final String good = Files.readString(configFile);

    for (final String refused : REFUSED_AT_STARTUP) {
      assertThatThrownBy(() -> controlPlane.setBackupConfig(new JSONObject(refused))).as(refused)
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(Files.readString(configFile)).as("the file after " + refused).isEqualTo(good);
    }

    final BackupConfigLoader loader = new BackupConfigLoader(getServer(0).getConfigPath(),
        getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
    assertThat(loader.loadConfig()).as("what is on disk is what the plugin loads at startup").isNotNull();
  }
}
