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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15629: the server reports the SHA-256 file a backup writes beside its archive, and removes it with the archive.
 */
class BackupDigestLifecycleIT extends BaseGraphServerTest {
  private static final String BACKUP_DIR_NAME = "test-backups-15629";
  private static final int    MAX_FILES       = 2;
  private static final String OTHER_DIGEST    = "0123456789abcdef".repeat(4);
  private static final String BACKUP_CONFIG   = """
      {
        "version": 1,
        "enabled": true,
        "backupDirectory": "%s",
        "defaults": {
          "enabled": true,
          "runOnServer": "*",
          "schedule": {
            "type": "frequency",
            "frequencyMinutes": 9999
          },
          "retention": {
            "maxFiles": %d
          }
        }
      }
      """.formatted(BACKUP_DIR_NAME, MAX_FILES);

  private File backupConfigFile;
  private File backupDir;

  @Override
  protected boolean isCreateDatabases() {
    return true;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);

    try {
      final File configDir = new File("./target/config");
      configDir.mkdirs();
      backupConfigFile = new File(configDir, "backup.json");
      Files.writeString(backupConfigFile.toPath(), BACKUP_CONFIG);

      backupDir = new File("./target/" + BACKUP_DIR_NAME);
      FileUtils.deleteRecursively(backupDir);
      backupDir.mkdirs();
    } catch (final IOException e) {
      throw new RuntimeException("Failed to set up backup config", e);
    }

    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
    config.setValue(GlobalConfiguration.SERVER_PLUGINS, "auto-backup:" + AutoBackupSchedulerPlugin.class.getName());
  }

  @AfterEach
  void cleanUp() {
    if (backupConfigFile != null && backupConfigFile.exists())
      backupConfigFile.delete();
    if (backupDir != null && backupDir.exists())
      FileUtils.deleteRecursively(backupDir);
  }

  @Test
  void listBackupsReportsTheDigest() throws Exception {
    final Path archive = triggerBackup();

    assertThat(onlyListedBackup().getString("sha256", null)).isEqualTo(sha256(archive));
  }

  @Test
  void listBackupsOmitsTheDigestOfAnOlderArchive() throws Exception {
    final Path archive = triggerBackup();
    Files.delete(digestOf(archive));

    final JSONObject backup = onlyListedBackup();
    assertThat(backup.getString("fileName")).isEqualTo(archive.getFileName().toString());
    assertThat(backup.has("sha256")).isFalse();
  }

  /** A digest that is cut short, or does not start with exactly 64 hex characters, is no digest. */
  @Test
  void listBackupsOmitsADigestThatIsNotOne() throws Exception {
    final Path archive = triggerBackup();
    assertThat(onlyListedBackup().has("sha256")).as("the digest is reported until it is damaged").isTrue();

    for (final String content : new String[] { "", OTHER_DIGEST.substring(1), OTHER_DIGEST + "0", "g".repeat(64), "\u00e9".repeat(32) }) {
      Files.writeString(digestOf(archive), content);
      assertThat(onlyListedBackup().has("sha256")).as("digest file holding '%s'", content).isFalse();
    }
  }

  /** An archive put there after the digest was written, by hand or by an older server, is not the one the digest is of. */
  @Test
  void listBackupsOmitsTheDigestOfAnArchiveReplacedSince() throws Exception {
    final Path archive = triggerBackup();
    final FileTime written = Files.getLastModifiedTime(digestOf(archive));
    assertThat(onlyListedBackup().has("sha256")).as("the digest is reported until the archive is replaced").isTrue();

    Files.writeString(archive, "another archive");
    Files.setLastModifiedTime(archive, FileTime.fromMillis(written.toMillis() + 10_000));

    assertThat(onlyListedBackup().has("sha256")).isFalse();
  }

  @Test
  void deleteBackupRemovesTheDigestFile() throws Exception {
    final Path archive = triggerBackup();
    assertThat(digestOf(archive)).exists();

    postCommand("delete backup " + getDatabaseName() + " " + archive.getFileName());

    assertThat(archive).doesNotExist();
    assertThat(digestOf(archive)).doesNotExist();
  }

  @Test
  void deleteBackupOfAnArchiveWithoutDigestSucceeds() throws Exception {
    final Path archive = triggerBackup();
    Files.deleteIfExists(digestOf(archive));

    postCommand("delete backup " + getDatabaseName() + " " + archive.getFileName());

    assertThat(archive).doesNotExist();
  }

  @Test
  void retentionRemovesTheDigestFile() throws Exception {
    final Path first = triggerBackup();
    assertThat(digestOf(first)).exists();
    final Path second = triggerBackup();
    final Path third = triggerBackup();

    assertThat(first).as("pruned by maxFiles").doesNotExist();
    assertThat(digestOf(first)).doesNotExist();
    assertThat(digestOf(second)).exists();
    assertThat(digestOf(third)).exists();
  }

  /** What an archive deleted by hand, or a digest that could not be removed, leaves is removed by the next backup. */
  @Test
  void aStaleDigestWithoutArchiveIsSweptByTheNextBackup() throws Exception {
    final Path directory = Files.createDirectories(backupDir.toPath().resolve(getDatabaseName()));
    final FileTime stale = FileTime.fromMillis(System.currentTimeMillis() - BackupRetentionManager.STALE_PARTIAL_MILLIS - 60_000);

    final Path orphan = Files.writeString(directory.resolve(getDatabaseName() + "-backup-20200101-000000000.zip.sha256"),
        OTHER_DIGEST + "  " + getDatabaseName() + "-backup-20200101-000000000.zip\n");
    final Path fresh = Files.writeString(directory.resolve(getDatabaseName() + "-backup-20200102-000000000.zip.sha256"),
        OTHER_DIGEST);
    final Path ofTheOperator = Files.writeString(directory.resolve("weekly.zip.sha256"), OTHER_DIGEST + "  weekly.zip\n");
    final Path kept = Files.writeString(directory.resolve("kept-backup-20200103-000000000.zip"), "x");
    final Path digestOfKept = Files.writeString(digestOf(kept), OTHER_DIGEST);
    for (final Path file : new Path[] { orphan, ofTheOperator, kept, digestOfKept })
      Files.setLastModifiedTime(file, stale);

    triggerBackup();

    assertThat(orphan).doesNotExist();
    assertThat(fresh).as("a running backup may be about to publish its archive").exists();
    assertThat(ofTheOperator).as("not named after an archive the server generated").exists();
    assertThat(digestOfKept).as("its archive is there").exists();
  }

  @Test
  void digestFilesAreNotListedAsBackups() throws Exception {
    final Path archive = triggerBackup();
    assertThat(digestOf(archive)).exists();

    final JSONObject listing = listBackups();
    assertThat(listing.getInt("totalCount")).isEqualTo(1);
    assertThat(listing.getLong("totalSize")).isEqualTo(Files.size(archive));
    assertThat(onlyListedBackup().getString("fileName")).isEqualTo(archive.getFileName().toString());
  }

  private Path triggerBackup() throws Exception {
    final String backupFile = postCommand("trigger backup " + getDatabaseName()).getString("backupFile");
    final Path archive = backupDir.toPath().resolve(getDatabaseName()).resolve(Path.of(backupFile).getFileName());
    assertThat(archive).exists();
    return archive;
  }

  private JSONObject listBackups() throws Exception {
    return postCommand("list backups " + getDatabaseName());
  }

  private JSONObject onlyListedBackup() throws Exception {
    final JSONArray backups = listBackups().getJSONArray("backups");
    assertThat(backups.length()).isEqualTo(1);
    return backups.getJSONObject(0);
  }

  private static Path digestOf(final Path archive) {
    return archive.resolveSibling(archive.getFileName() + ".sha256");
  }

  private static String sha256(final Path file) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }

  private JSONObject postCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();
    final HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body());
  }
}
