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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The keyword of a server command ends at a word boundary: {@code create databases foo} is not {@code create database} of a
 * database named {@code s foo}, {@code drop databases} is not a drop of a database named {@code s}, and {@code create database1}
 * does not create {@code 1}.
 */
class ServerCommandKeywordBoundaryIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  @Test
  void aKeywordFollowedByLettersOrDigitsIsNotTheCommand() throws Exception {
    try {
      assertThat(execute("create databases foo").statusCode()).as("create databases foo").isEqualTo(400);
      assertThat(execute("create database1").statusCode()).as("create database1").isEqualTo(400);
      assertThat(databases()).doesNotContain("s foo", "1");
    } finally {
      execute("drop database s foo");
      execute("drop database 1");
    }
  }

  @Test
  void dropDatabasesDoesNotDropTheDatabaseNamedS() throws Exception {
    try {
      assertThat(execute("create database s").statusCode()).isEqualTo(200);

      final HttpResponse<String> response = execute("drop databases");

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("Server command not valid");
      assertThat(databases()).as("the database named s is still there").contains("s");
    } finally {
      execute("drop database s");
    }
  }

  @Test
  void aSettingCommandWithATrailingLetterIsNotStored() throws Exception {
    assertThat(execute("set server settings foo bar").statusCode()).isEqualTo(400);

    assertThat(getServer(0).getConfiguration().hasValue("s")).as("key 's' was not stored").isFalse();
    assertThat(getServer(0).getOperatorSettingSource("s")).isNull();
  }

  @Test
  void theCommandsAreStillRecognisedInAnyCase() throws Exception {
    try {
      assertThat(execute("CREATE DATABASE keywordboundary").statusCode()).isEqualTo(200);
      assertThat(databases()).contains("keywordboundary");
      assertThat(execute("Drop Database keywordboundary").statusCode()).isEqualTo(200);
      assertThat(databases()).doesNotContain("keywordboundary");
    } finally {
      execute("drop database keywordboundary");
    }
  }

  private List<String> databases() throws Exception {
    final HttpResponse<String> response = execute("list databases");
    assertThat(response.statusCode()).isEqualTo(200);
    final JSONArray names = new JSONObject(response.body()).getJSONArray("result");
    return names.toList().stream().map(String::valueOf).toList();
  }

  private HttpResponse<String> execute(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }
}
