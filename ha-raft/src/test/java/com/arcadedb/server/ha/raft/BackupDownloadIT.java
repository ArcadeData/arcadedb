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
import java.nio.file.Path;
import java.util.Base64;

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

  protected Path backupDirectoryOf(final int serverIndex) {
    return new ServerControlPlane(getServer(serverIndex)).resolveBackupDirectory();
  }

  protected HttpResponse<String> postCommand(final int serverIndex, final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl(serverIndex, "/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
  }
}
