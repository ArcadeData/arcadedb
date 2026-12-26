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
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14074: {@code trigger backup} of a database the server does not have answered HTTP 500 "Internal error",
 * while the sibling commands of the same handler - {@code align database}, {@code close database},
 * {@code open database} - answer the identical condition with HTTP 404 "Database not found".
 * <p>
 * The refusal is the caller's (a database name that names nothing), the server is healthy and a retry cannot help,
 * so it is a 4xx.
 */
class Issue14074TriggerBackupMissingDatabaseTest extends BaseGraphServerTest {

  private static final String MISSING_DATABASE    = "issue14074_no_such_database";
  private static final String RECOVERING_DATABASE = "issue14074_recovering_database";

  @Test
  void triggerBackupOfAMissingDatabaseIs404() throws Exception {
    final HttpResponse<String> response = postCommand("trigger backup " + MISSING_DATABASE);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(404);
    assertThat(response.body()).contains("Database not found").contains(MISSING_DATABASE);
  }

  /**
   * The missing name was one refusal of the resolver among several: one it gives for a database that exists but cannot be
   * served now (here a directory an interrupted HA snapshot install left behind, which must be reconciled first) went
   * through the same wrapper and answered 500 too, where the classifier gives the 503 of its reason.
   */
  @Test
  void triggerBackupOfADatabaseAwaitingRecoveryIs503() throws Exception {
    final File directory = new File(
        getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), RECOVERING_DATABASE);
    try {
      assertThat(directory.mkdirs()).isTrue();
      assertThat(new File(directory, ArcadeDBServer.SNAPSHOT_PENDING_FILE).createNewFile()).isTrue();

      final HttpResponse<String> response = postCommand("trigger backup " + RECOVERING_DATABASE);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(503);
      assertThat(response.body()).contains(DatabaseNotAvailableException.Reason.RECOVERING.label());
    } finally {
      FileUtils.deleteRecursively(directory);
    }
  }

  @Test
  void theSiblingCommandsOfTheSameHandlerAnswer404Too() throws Exception {
    for (final String command : new String[] { "align database " + MISSING_DATABASE,
        "close database " + MISSING_DATABASE, "open database " + MISSING_DATABASE }) {
      final HttpResponse<String> response = postCommand(command);
      assertThat(response.statusCode()).as(command + " -> " + response.body()).isEqualTo(404);
    }
  }

  private HttpResponse<String> postCommand(final String command) throws Exception {
    final JSONObject payload = new JSONObject().put("command", command);
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()))
        .build();
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
  }
}
