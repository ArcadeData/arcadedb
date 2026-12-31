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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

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

  // A root of its own, so the default backup directory under it belongs to this test alone
  private static final String ROOT = "./target/set-backup-config-validation-root";

  private Path configFile;
  private Path defaultBackupDirectory;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, ROOT);
  }

  @BeforeEach
  void locateTheConfigFile() throws IOException {
    configFile = Path.of(getServer(0).getConfigPath(), AutoBackupConfig.CONFIG_FILE_NAME);
    defaultBackupDirectory = Path.of(getServer(0).getRootPath(), AutoBackupConfig.DEFAULT_BACKUP_DIR).normalize();
    Files.deleteIfExists(configFile);
    Files.deleteIfExists(defaultBackupDirectory);
  }

  @AfterEach
  void deleteTheConfigFile() throws IOException {
    Files.deleteIfExists(configFile);
    Files.deleteIfExists(defaultBackupDirectory);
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

  @Test
  void theCommandAnswersARefusedDocumentAsAClientErrorAndWritesNothing() throws Exception {
    final HttpClient client = HttpClient.newHttpClient();

    for (final String refused : REFUSED_AT_STARTUP) {
      final JSONObject payload = new JSONObject().put("command", "set backup config").put("config", new JSONObject(refused));
      final HttpRequest request = HttpRequest.newBuilder().uri(new URI(getServerHttpUrl("/api/v1/server")))
          .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
          .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(payload.toString())).build();

      assertThat(client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).as(refused).isEqualTo(400);
      assertThat(configFile).as("nothing is written for " + refused).doesNotExist();
    }
  }

  /**
   * An enabled document that names no backup directory gets the default one, and the plugin checks that directory when the server
   * starts like one the document names. A default that leaves the server root through a symbolic link was accepted and written,
   * and stopped the next start.
   */
  @Test
  void anEnabledDocumentWhoseDefaultBackupDirectoryLeavesTheRootIsRefusedAndNotWritten() throws IOException {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final Path outsideTheRoot = Path.of(getServer(0).getRootPath()).toAbsolutePath().normalize().getParent();
    Files.createDirectories(defaultBackupDirectory.getParent());
    Files.createSymbolicLink(defaultBackupDirectory, outsideTheRoot);

    final String enabled = "{\"enabled\":true,\"defaults\":{\"schedule\":{\"type\":\"frequency\",\"frequencyMinutes\":30}}}";
    assertThatThrownBy(() -> controlPlane.setBackupConfig(new JSONObject(enabled))).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("outside server root");
    assertThat(configFile).doesNotExist();

    // Disabled, the plugin never resolves the directory, so the document is the operator's way to switch auto-backup off
    controlPlane.setBackupConfig(new JSONObject("{\"enabled\":false}"));
    assertThat(configFile).exists();
  }
}
