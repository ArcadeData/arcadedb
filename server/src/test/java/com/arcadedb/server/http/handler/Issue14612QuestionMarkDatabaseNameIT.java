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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14612: {@code create database what?} answered 200 and created a database that no HTTP request could address afterwards,
 * because the path template of the HTTP server ends the {@code {database}} segment at the decoded {@code ?}. A request meant for
 * {@code hs_q?x} even ran on {@code hs_q} when that database existed. A name that cannot be reached is refused when it is given to
 * a NEW database; a database that already has one keeps working through the commands that read the name from the command text.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14612QuestionMarkDatabaseNameIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  @ParameterizedTest
  @ValueSource(strings = { "what?", "a?b", "?b", "trailing?" })
  void createDatabaseRefusesANameWithAQuestionMark(final String name) throws Exception {
    final HttpResponse<String> response = executeServerCommand("create database " + name);

    assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
    assertThat(response.body()).contains("'?'");
    assertThat(getServer(0).existsDatabase(name)).isFalse();
    assertThat(new File(databasesDirectory(), name)).doesNotExist();
    assertThat(executeServerCommand("list databases").body()).doesNotContain(name);
  }

  @Test
  void importDatabaseRefusesANameWithAQuestionMarkBeforeCreatingAnything() throws Exception {
    final String url = "file://" + new File("target/issue14612-never-read.zip").getAbsolutePath();

    for (final String name : new String[] { "imp?", "i?mp" }) {
      final HttpResponse<String> response = executeServerCommand("import database " + name + " " + url);

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(response.body()).contains("'?'");
      assertThat(new File(databasesDirectory(), name)).doesNotExist();
    }
  }

  @Test
  void restoreDatabaseRefusesANameWithAQuestionMark() throws Exception {
    final String url = "file://" + new File("target/issue14612-never-read.zip").getAbsolutePath();

    final HttpResponse<String> response = executeServerCommand("restore database res? " + url);

    assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
    assertThat(response.body()).contains("'?'");
    assertThat(new File(databasesDirectory(), "res?")).doesNotExist();
  }

  @Test
  void restoreBackupRefusesATargetWithAQuestionMark() throws Exception {
    final HttpResponse<String> response = executeServerCommand(
        "restore backup " + getDatabaseName() + " never-read.zip as target?");

    assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
    assertThat(response.body()).contains("'?'");
    assertThat(new File(databasesDirectory(), "target?")).doesNotExist();
  }

  /** A database that has such a name already (made before the refusal) is not locked out of the commands that can still reach it. */
  @Test
  void aDatabaseThatAlreadyHasAQuestionMarkCanStillBeDropped() throws Exception {
    final String name = "legacy?name";
    // Not through the HTTP command: that is the entry point which refuses the name now
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE);
    assertThat(getServer(0).existsDatabase(name)).isTrue();

    final HttpResponse<String> dropped = executeServerCommand("drop database " + name);

    assertThat(dropped.statusCode()).as("body=%s", dropped.body()).isEqualTo(200);
    assertThat(getServer(0).existsDatabase(name)).isFalse();
  }

  /** The gate of every open, backup and drop does not refuse it, which is what keeps such a database reachable. */
  @Test
  void onlyTheGateOfANewNameRefusesAQuestionMark() {
    assertThatCode(() -> getServer(0).checkDatabaseNameIsValid("a?b")).doesNotThrowAnyException();

    assertThatThrownBy(() -> getServer(0).checkNewDatabaseNameIsValid("a?b")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'?'");

    // every other character a name can hold is reachable once percent-encoded, so the new gate takes it as it always did
    for (final String name : new String[] { "a#b", "a b", "a%b", "a;b", "a&b", "a=b", "a+b", "a'b", "café" })
      assertThatCode(() -> getServer(0).checkNewDatabaseNameIsValid(name)).as(name).doesNotThrowAnyException();
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    // The restore and import tests name a local file, which the SSRF guard refuses by default before the name is looked at
    config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
  }

  private File databasesDirectory() {
    return new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
  }

  private HttpResponse<String> executeServerCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl(0, "/api/v1/server")))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();

    return client.send(request, BodyHandlers.ofString());
  }
}
