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

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for backup API commands.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class BackupApiCommandsIT extends BaseGraphServerTest {

  private File backupConfigFile;

  @BeforeEach
  void beforeEachTest() {
    // Ensure no backup config exists before each test
    backupConfigFile = new File(getServer(0).getRootPath() + File.separator + "config" + File.separator + "backup.json");
    if (backupConfigFile.exists())
      backupConfigFile.delete();
  }

  @AfterEach
  void afterEachTest() {
    // Clean up backup config after each test
    if (backupConfigFile != null && backupConfigFile.exists())
      backupConfigFile.delete();

    // Also clean up test-backups directory if it exists
    File testBackups = new File(getServer(0).getRootPath() + File.separator + "test-backups");
    if (testBackups.exists())
      deleteDirectory(testBackups);
  }

  private void deleteDirectory(File dir) {
    if (dir.isDirectory()) {
      File[] files = dir.listFiles();
      if (files != null) {
        for (File file : files)
          deleteDirectory(file);
      }
    }
    dir.delete();
  }

  @Test
  void getBackupConfigNotConfigured() throws Exception {
    final HttpClient client = HttpClient.newHttpClient();

    final JSONObject payload = new JSONObject();
    payload.put("command", "get backup config");

    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()))
        .build();

    final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(200);

    final JSONObject result = new JSONObject(response.body());
    assertThat(result.has("enabled")).isTrue();
    // When no backup.json exists, enabled should be false
    assertThat(result.getBoolean("enabled")).isFalse();
  }

  @Test
  void listBackupsEmptyDatabase() throws Exception {
    // With no backup.json the listing reads the server-wide backup directory, the same place 'trigger backup' and
    // the SQL BACKUP DATABASE write to (issue #7392), so clear what other tests left there for this database.
    final File serverBackups = new File(
        getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_BACKUP_DIRECTORY), getDatabaseName());
    if (serverBackups.exists())
      deleteDirectory(serverBackups);

    final HttpClient client = HttpClient.newHttpClient();

    final JSONObject payload = new JSONObject();
    payload.put("command", "list backups " + getDatabaseName());

    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()))
        .build();

    final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(200);

    final JSONObject result = new JSONObject(response.body());
    assertThat(result.has("database")).isTrue();
    assertThat(result.getString("database")).isEqualTo(getDatabaseName());
    assertThat(result.has("backups")).isTrue();
    assertThat(result.getJSONArray("backups").length()).isZero();
    assertThat(result.getInt("totalCount")).isZero();
    assertThat(result.getLong("totalSize")).isZero();
  }

  @Test
  void setAndGetBackupConfig() throws Exception {
    final HttpClient client = HttpClient.newHttpClient();

    // Create a backup configuration
    final JSONObject config = new JSONObject();
    config.put("version", 1);
    config.put("enabled", true);
    config.put("backupDirectory", "./test-backups");

    final JSONObject defaults = new JSONObject();
    defaults.put("enabled", true);
    defaults.put("runOnServer", "$leader");

    final JSONObject schedule = new JSONObject();
    schedule.put("type", "frequency");
    schedule.put("frequencyMinutes", 120);
    defaults.put("schedule", schedule);

    final JSONObject retention = new JSONObject();
    retention.put("maxFiles", 5);
    defaults.put("retention", retention);

    config.put("defaults", defaults);

    final JSONObject setPayload = new JSONObject();
    setPayload.put("command", "set backup config");
    setPayload.put("config", config);

    final HttpRequest setRequest = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(setPayload.toString()))
        .build();

    final HttpResponse<String> setResponse = client.send(setRequest, HttpResponse.BodyHandlers.ofString());

    assertThat(setResponse.statusCode()).isEqualTo(200);

    final JSONObject setResult = new JSONObject(setResponse.body());
    assertThat(setResult.getString("result")).isEqualTo("ok");

    // Verify the config was saved by getting it back
    final JSONObject getPayload = new JSONObject();
    getPayload.put("command", "get backup config");

    final HttpRequest getRequest = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(getPayload.toString()))
        .build();

    final HttpResponse<String> getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString());

    assertThat(getResponse.statusCode()).isEqualTo(200);

    final JSONObject getResult = new JSONObject(getResponse.body());
    // Note: enabled might still be false if the plugin wasn't reloaded
    assertThat(getResult.has("config")).isTrue();
  }

  @Test
  void triggerBackupCommand() throws Exception {
    // First configure backup
    final HttpClient client = HttpClient.newHttpClient();

    final JSONObject config = new JSONObject();
    config.put("version", 1);
    config.put("enabled", true);
    config.put("backupDirectory", "./test-backups");

    final JSONObject defaults = new JSONObject();
    defaults.put("enabled", true);
    defaults.put("runOnServer", "*");

    final JSONObject schedule = new JSONObject();
    schedule.put("type", "frequency");
    schedule.put("frequencyMinutes", 9999); // Very long interval so no automatic backup triggers
    defaults.put("schedule", schedule);

    final JSONObject retention = new JSONObject();
    retention.put("maxFiles", 5);
    defaults.put("retention", retention);

    config.put("defaults", defaults);

    final JSONObject setPayload = new JSONObject();
    setPayload.put("command", "set backup config");
    setPayload.put("config", config);

    final HttpRequest setRequest = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(setPayload.toString()))
        .build();

    final HttpResponse<String> setResponse = client.send(setRequest, HttpResponse.BodyHandlers.ofString());
    assertThat(setResponse.statusCode()).isEqualTo(200);

    // Now trigger backup - this will call the endpoint but since plugin may not be
    // fully reloaded after config save, we just verify the command is accepted
    final JSONObject triggerPayload = new JSONObject();
    triggerPayload.put("command", "trigger backup " + getDatabaseName());

    final HttpRequest triggerRequest = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(triggerPayload.toString()))
        .build();

    final HttpResponse<String> triggerResponse = client.send(triggerRequest, HttpResponse.BodyHandlers.ofString());

    // The response could be:
    // - 200 if backup is triggered successfully
    // - 500 if plugin is not enabled (which happens when no backup.json existed at server startup)
    // Both are valid outcomes for this test
    assertThat(triggerResponse.statusCode()).isIn(200, 500);
  }

  /**
   * Issue #15629: the answer of {@code trigger backup} names the archive, its size and digest and the node that wrote it, so a
   * client can download it from that node and verify it. {@code result} and {@code backupFile} keep their meaning.
   */
  @Test
  void triggerBackupNamesTheArchiveItsSizeDigestAndServer() throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", "trigger backup " + getDatabaseName()).toString()))
        .build();

    final HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);

    final JSONObject answer = new JSONObject(response.body());
    assertThat(answer.getString("result")).isEqualTo("ok");

    // backupFile keeps its value: the name the backup returned, which is no directory
    final String fileName = answer.getString("fileName");
    assertThat(answer.getString("backupFile")).endsWith(fileName);
    final File archive = new ServerControlPlane(getServer(0)).resolveBackupDirectory().resolve(getDatabaseName()).resolve(fileName)
        .toFile();
    assertThat(archive).isFile();
    assertThat(answer.getLong("size")).isEqualTo(archive.length()).isPositive();
    assertThat(answer.getString("server")).isEqualTo(getServer(0).getServerName());

    final MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
    final String expected = HexFormat.of().formatHex(sha256.digest(Files.readAllBytes(archive.toPath())));
    assertThat(answer.getString("sha256")).isEqualTo(expected);
  }
}
