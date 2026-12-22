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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15629: a backup archive is downloaded from the node that wrote it. Two servers, each with its own backup directory as
 * separate hosts have, so a test can tell which node holds an archive.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BackupDownloadIT extends BaseRaftHATest {

  private static final String BACKUP_ROOT = "./target/backups-download15629";

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    final File directory = new File(BACKUP_ROOT, "server" + serverIndexOf(config));
    FileUtils.deleteRecursively(directory);
    config.setValue(GlobalConfiguration.SERVER_BACKUP_DIRECTORY, directory.getPath());
  }

  @AfterEach
  void deleteArchives() {
    FileUtils.deleteRecursively(new File(BACKUP_ROOT));
  }

  /** {@code trigger backup} is forwarded to the leader, so the node it names is the one that holds the archive. */
  @Test
  void aBackupTriggeredThroughAFollowerNamesTheLeader() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    waitForAllServers();

    final HttpResponse<String> trigger = postCommand(follower, "trigger backup " + getDatabaseName());
    assertThat(trigger.statusCode()).as(trigger.body()).isEqualTo(200);

    final JSONObject answer = new JSONObject(trigger.body());
    assertThat(answer.getString("server")).as("the node that wrote the archive, not the one asked")
        .isEqualTo(getServer(leader).getServerName()).isNotEqualTo(getServer(follower).getServerName());

    final String archive = answer.getString("fileName");
    assertThat(backupDirectoryOf(leader).resolve(getDatabaseName()).resolve(archive)).isRegularFile();
    assertThat(backupDirectoryOf(follower).resolve(getDatabaseName()).resolve(archive)).doesNotExist();
    assertThat(answer.getString("sha256")).hasSize(64);
  }

  /** The node that is asked answers for its own directory: neither method is sent on to the leader. */
  @Test
  void aFollowerServesAndDeletesItsOwnArchive() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    waitForAllServers();

    final String name = "only-on-the-follower.zip";
    final byte[] content = "the follower's archive".getBytes(StandardCharsets.UTF_8);
    final Path archive = Files.write(Files.createDirectories(backupDirectoryOf(follower).resolve(getDatabaseName())).resolve(name), content);

    assertThat(sendToArchive(leader, "GET", name).statusCode()).isEqualTo(404);
    assertThat(sendToArchive(leader, "DELETE", name).statusCode()).isEqualTo(404);
    assertThat(archive).exists();

    final HttpResponse<byte[]> download = sendToArchive(follower, "GET", name);
    assertThat(download.statusCode()).isEqualTo(200);
    assertThat(download.body()).isEqualTo(content);

    // An archive of the same name on the leader stays: the DELETE is the follower's own
    final Path sameName = Files.write(Files.createDirectories(backupDirectoryOf(leader).resolve(getDatabaseName())).resolve(name), content);
    assertThat(sendToArchive(follower, "DELETE", name).statusCode()).isEqualTo(200);
    assertThat(archive).doesNotExist();
    assertThat(sameName).exists();
    assertThat(sendToArchive(follower, "DELETE", name).statusCode()).isEqualTo(404);
  }

  /** What a client does with the answer of {@code trigger backup}: download from the server it names. */
  @Test
  void theArchiveNamedByTriggerIsOnTheNamedServer() throws Exception {
    final int follower = firstFollowerOf(requireLeaderIndex());
    waitForAllServers();

    final HttpResponse<String> trigger = postCommand(follower, "trigger backup " + getDatabaseName());
    assertThat(trigger.statusCode()).as(trigger.body()).isEqualTo(200);
    final JSONObject answer = new JSONObject(trigger.body());

    for (int i = 0; i < getServerCount(); i++) {
      final HttpResponse<byte[]> download = sendToArchive(i, "GET", answer.getString("fileName"));
      if (getServer(i).getServerName().equals(answer.getString("server"))) {
        assertThat(download.statusCode()).isEqualTo(200);
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(download.body())))
            .isEqualTo(answer.getString("sha256"));
      } else
        assertThat(download.statusCode()).isEqualTo(404);
    }
  }

  private HttpResponse<byte[]> sendToArchive(final int serverIndex, final String method, final String archive) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl(serverIndex, "/api/v1/server/backups/" + getDatabaseName() + "/" + archive)))
        .header("Authorization", rootAuthorization())
        .method(method, HttpRequest.BodyPublishers.noBody())
        .build();
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofByteArray());
  }

  private static String rootAuthorization() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }

  private Path backupDirectoryOf(final int serverIndex) {
    return new ServerControlPlane(getServer(serverIndex)).resolveBackupDirectory();
  }

  private HttpResponse<String> postCommand(final int serverIndex, final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl(serverIndex, "/api/v1/server")))
        .header("Authorization", rootAuthorization())
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
  }
}
