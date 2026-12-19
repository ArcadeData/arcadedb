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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A database a client asks the server to create cannot have a reserved name (a leading '.', or {@code lost+found}). The server does
 * not register, list or open such a name, so {@code create database .hidden} answered 200 and left a directory that no request
 * could reach: absent from {@code list databases}, 404 on every query, and a second create of the name refused only after
 * the directory was there. Import and restore create their target the same way and get the same refusal.
 */
class HttpReservedDatabaseNameIT extends BaseGraphServerTest {

  @Test
  void createDatabaseWithAReservedNameAnswers400AndCreatesNothing() throws Exception {
    for (final String name : new String[] { ".hidden", ".arcadedb", "lost+found" }) {
      final HttpResponse<String> response = postCommand("create database " + name);

      assertThat(response.statusCode()).as(name).isEqualTo(400);
      assertThat(response.body()).as(name).contains("reserved");
      assertThat(new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), name))
          .as(name).doesNotExist();
    }
  }

  /** A database that has a reserved name already (made before the refusal) is not locked out of the one command that removes it. */
  @Test
  void aDatabaseThatAlreadyHasAReservedNameCanStillBeDropped() throws Exception {
    final String name = ".legacy14596";
    // Not through the HTTP command: that is the entry point which refuses the name now
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE);
    final File directory = new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY),
        name);
    assertThat(directory).exists();

    final HttpResponse<String> dropped = postCommand("drop database " + name);

    assertThat(dropped.statusCode()).as("body=%s", dropped.body()).isEqualTo(200);
    assertThat(directory).doesNotExist();
  }

  /** The shared gate does not refuse a reserved name: the server validates the names of its own directories through it. */
  @Test
  void onlyTheGateOfANewNameRefusesAReservedName() {
    for (final String name : new String[] { ".restore-tmp-x-1", ".raft", "lost+found" }) {
      assertThatCode(() -> getServer(0).checkDatabaseNameIsValid(name)).as(name).doesNotThrowAnyException();

      assertThatThrownBy(() -> getServer(0).checkNewDatabaseNameIsValid(name)).as(name).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("reserved");
    }

    for (final String name : new String[] { "a.b", "trailing.", "lost+found2", "Lost+Found" })
      assertThatCode(() -> getServer(0).checkNewDatabaseNameIsValid(name)).as(name).doesNotThrowAnyException();
  }

  @Test
  void aNameThatMerelyContainsADotIsStillACreatableDatabase() throws Exception {
    final String name = getDatabaseName() + ".archive";
    try {
      assertThat(postCommand("create database " + name).statusCode()).isEqualTo(200);
      assertThat(getServer(0).existsDatabase(name)).isTrue();
    } finally {
      assertThat(postCommand("drop database " + name).statusCode()).isEqualTo(200);
    }
  }

  @Test
  void importAndRestoreIntoAReservedNameAreRefusedBeforeAnythingIsRead() throws Exception {
    final String url = "file://" + new File("target/never-read-reserved.zip").getAbsolutePath();

    final HttpResponse<String> imported = postCommand("import database .imported " + url);
    assertThat(imported.statusCode()).isEqualTo(400);
    assertThat(imported.body()).contains("reserved");

    final HttpResponse<String> restored = postCommand("restore database .restored " + url);
    assertThat(restored.statusCode()).isEqualTo(400);
    assertThat(restored.body()).contains("reserved");

    final HttpResponse<String> restoredBackup = postCommand("restore backup " + getDatabaseName() + " none.zip as .restored");
    assertThat(restoredBackup.statusCode()).isEqualTo(400);
    assertThat(restoredBackup.body()).contains("reserved");
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    // The import and restore tests name a local file, which the SSRF guard refuses by default before the name is looked at
    config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
  }

  private HttpResponse<String> postCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, "/api/v1/server")))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString())).build();
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
  }
}
