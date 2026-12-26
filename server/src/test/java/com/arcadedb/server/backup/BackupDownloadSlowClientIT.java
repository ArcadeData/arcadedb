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
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15629: the client of a download sends nothing while it reads, so {@code arcadedb.network.socketTimeout}, which bounds how long a
 * connection may stay without a byte from the client, must not cut a download that takes longer.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Tag("slow")
class BackupDownloadSlowClientIT extends BaseGraphServerTest {
  private static final String BACKUP_ROOT       = "./target/backups-slowclient15629";
  private static final int    SOCKET_TIMEOUT_MS = 1_000;
  private static final long   SIZE              = 64L * 1024 * 1024;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    FileUtils.deleteRecursively(new File(BACKUP_ROOT));
    config.setValue(GlobalConfiguration.SERVER_BACKUP_DIRECTORY, BACKUP_ROOT);
    config.setValue(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT, SOCKET_TIMEOUT_MS);
  }

  @AfterEach
  void deleteArchives() {
    FileUtils.deleteRecursively(new File(BACKUP_ROOT));
  }

  @ParameterizedTest
  @EnumSource(HttpClient.Version.class)
  void aDownloadLongerThanTheSocketTimeoutCompletes(final HttpClient.Version version) throws Exception {
    final Path directory = Files.createDirectories(
        new ServerControlPlane(getServer(0)).resolveBackupDirectory().resolve(getDatabaseName()));
    try (final FileChannel channel = FileChannel.open(directory.resolve("slow.zip"), StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE)) {
      channel.position(SIZE - 1);
      channel.write(ByteBuffer.wrap(new byte[1]));
    }

    final HttpRequest request = HttpRequest.newBuilder(
            URI.create(getServerHttpUrl("/api/v1/server/backups/" + getDatabaseName() + "/slow.zip")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    final HttpResponse<InputStream> response = HttpClient.newBuilder().version(version).build()
        .send(request, HttpResponse.BodyHandlers.ofInputStream());
    assertThat(response.statusCode()).isEqualTo(200);

    final byte[] buffer = new byte[64 * 1024];
    long total = 0;
    try (final InputStream in = response.body()) {
      total += in.readNBytes(buffer, 0, buffer.length);
      // The buffers between the two ends are far smaller than the archive, so the server is in the middle of the transfer meanwhile
      Thread.sleep(4 * SOCKET_TIMEOUT_MS);
      for (int n = in.read(buffer); n >= 0; n = in.read(buffer))
        total += n;
    }
    assertThat(total).isEqualTo(SIZE);
  }
}
