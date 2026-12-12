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
package com.arcadedb.server.http;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14703: a repartition clears {@code needsRepartition} only when the rebuild owns its transaction, since the flag is schema
 * and a rollback of a caller's transaction would not take its clearing back. A plain {@code POST /api/v1/command} must therefore
 * run {@code REBUILD TYPE ... WITH repartition = true} and {@code ALTER TYPE ... WITH repartition = true} without the auto-commit
 * wrapper, or the flag could never be cleared over HTTP. A caller that asks for the wrapper gets it, and the flag is then kept.
 */
class Issue14703HttpRepartitionClearsTheFlagTest extends BaseGraphServerTest {
  private static final int RECORDS = 100;

  @Test
  void plainCommandRebuildTypeClearsTheFlag() throws Exception {
    createMisplacedRecords();

    final String body = command(0, "REBUILD TYPE P14703 WITH repartition = true");
    assertThat(body).doesNotContain("warning");
    assertThat(needsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  @Test
  void plainCommandAlterTypeWithRepartitionClearsTheFlag() throws Exception {
    createMisplacedRecords();
    command(0, "CREATE BUCKET P14703_extra2");

    final String body = command(0, "ALTER TYPE P14703 BUCKET +P14703_extra2 WITH repartition = true");
    assertThat(body).doesNotContain("warning");
    assertThat(needsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  @Test
  void rebuildTypeInsideTheWrapperTheCallerAskedForKeepsTheFlagAndSaysSo() throws Exception {
    createMisplacedRecords();

    // An explicit autoCommit keeps the wrapper: the rebuild runs in a transaction that is not its own
    final String body = commandWithAutoCommit("REBUILD TYPE P14703 WITH repartition = true");
    assertThat(body).contains("warning").contains("keeps needsRepartition = true");
    assertThat(needsRepartition()).isTrue();
    assertEveryLookupFindsItsRow();

    // The moves are committed: the plain command has nothing left to move and clears the flag
    assertThat(command(0, "REBUILD TYPE P14703 WITH repartition = true")).doesNotContain("warning");
    assertThat(needsRepartition()).isFalse();
    assertEveryLookupFindsItsRow();
  }

  private void createMisplacedRecords() throws Exception {
    for (final String sql : new String[] { "CREATE DOCUMENT TYPE P14703 BUCKETS 4", "CREATE PROPERTY P14703.k INTEGER",
        "CREATE INDEX ON P14703 (k) UNIQUE", "ALTER TYPE P14703 BUCKETSELECTIONSTRATEGY `partitioned('k')`" })
      command(0, sql);
    for (int k = 0; k < RECORDS; k++)
      command(0, "INSERT INTO P14703 SET k = " + k);
    command(0, "CREATE BUCKET P14703_extra");
    command(0, "ALTER TYPE P14703 BUCKET +P14703_extra");
    assertThat(needsRepartition()).isTrue();
  }

  private boolean needsRepartition() {
    return getServerDatabase(0, getDatabaseName()).getSchema().getType("P14703").isNeedsRepartition();
  }

  private void assertEveryLookupFindsItsRow() throws Exception {
    for (int k = 0; k < RECORDS; k++) {
      final JSONObject response = new JSONObject(command(0, "SELECT FROM P14703 WHERE k = " + k));
      assertThat(response.getJSONArray("result").length()).as("rows with k = %d", k).isEqualTo(1);
    }
  }

  private String commandWithAutoCommit(final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, new JSONObject().put("language", "sql").put("command", command).put("autoCommit", true));
      connection.connect();

      final String response = readResponse(connection);
      assertThat(connection.getResponseCode()).isEqualTo(200);
      return response;
    } finally {
      connection.disconnect();
    }
  }
}
