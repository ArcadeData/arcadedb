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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A file in the database directory with the name of the database to create is a conflict (409), not an internal error (500). */
class CreateDatabaseOverAFileIT extends BaseGraphServerTest {
  @Test
  void createDatabaseNamedLikeAFileIsAConflict() throws Exception {
    final File file = new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), "foreign.txt");
    Files.writeString(file.toPath(), "not a database");
    try {
      assertThatThrownBy(() -> new ServerControlPlane(getServer(0)).createDatabase("foreign.txt"))
          .isInstanceOf(DatabaseAlreadyExistsException.class).hasMessageContaining("foreign.txt");
      assertThat(file).as("the file is left alone").hasContent("not a database");
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  /** The symptom of issue #15064 as a client sees it: the HTTP answer is 409, where it was 500 "Not a directory". */
  @Test
  void createDatabaseNamedLikeAFileIsAnsweredConflictOverHttp() throws Exception {
    final File file = new File(databaseDirectory(), "foreign.txt");
    Files.writeString(file.toPath(), "not a database");
    try {
      final HttpResponse<String> response = serverCommand("create database foreign.txt");

      assertThat(response.statusCode()).as(response.body()).isEqualTo(409);
      assertThat(response.body()).contains("foreign.txt").doesNotContain("Not a directory");
      assertThat(getServer(0).existsDatabase("foreign.txt")).isFalse();
      assertThat(file).as("the file is left alone").hasContent("not a database");
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  /** The refusal is of a file only: a directory of that name holding no database is created into, as before. */
  @Test
  void createDatabaseNamedLikeAnEmptyDirectoryIsStillCreated() throws Exception {
    final File directory = new File(databaseDirectory(), "emptyDirectory15064");
    assertThat(directory.mkdirs()).isTrue();
    try {
      final HttpResponse<String> response = serverCommand("create database emptyDirectory15064");

      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      assertThat(getServer(0).existsDatabase("emptyDirectory15064")).isTrue();
    } finally {
      if (getServer(0).existsDatabase("emptyDirectory15064"))
        serverCommand("drop database emptyDirectory15064");
      FileUtils.deleteRecursively(directory);
    }
  }

  private String databaseDirectory() {
    return getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY);
  }

  private HttpResponse<String> serverCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    return HttpClient.newHttpClient().send(request, BodyHandlers.ofString());
  }
}
