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
import com.arcadedb.server.StaticBaseServerTest;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14703: a repartition clears {@code needsRepartition} only when the rebuild owns its transaction, since the flag is schema
 * and a rollback of a caller's transaction would not take its clearing back. A plain {@code POST /api/v1/command} must therefore
 * run {@code REBUILD TYPE} and {@code ALTER TYPE ... WITH repartition = true} without the auto-commit wrapper, or the flag could
 * never be cleared over HTTP.
 */
class Issue14703HttpRepartitionClearsTheFlagTest extends BaseGraphServerTest {

  @Test
  void plainCommandRebuildTypeClearsTheFlag() throws Exception {
    createMisplacedRecords();

    final String body = command("REBUILD TYPE P14703 WITH repartition = true");
    assertThat(body).doesNotContain("warning");
    assertThat(needsRepartition()).isFalse();
  }

  @Test
  void plainCommandAlterTypeWithRepartitionClearsTheFlag() throws Exception {
    createMisplacedRecords();
    command("CREATE BUCKET P14703_extra2");

    final String body = command("ALTER TYPE P14703 BUCKET +P14703_extra2 WITH repartition = true");
    assertThat(body).doesNotContain("warning");
    assertThat(needsRepartition()).isFalse();
  }

  private void createMisplacedRecords() throws Exception {
    for (final String sql : new String[] { "CREATE DOCUMENT TYPE P14703 BUCKETS 4", "CREATE PROPERTY P14703.k INTEGER",
        "CREATE INDEX ON P14703 (k) UNIQUE", "ALTER TYPE P14703 BUCKETSELECTIONSTRATEGY `partitioned('k')`" })
      command(sql);
    for (int k = 0; k < 100; k++)
      command("INSERT INTO P14703 SET k = " + k);
    command("CREATE BUCKET P14703_extra");
    command("ALTER TYPE P14703 BUCKET +P14703_extra");
    assertThat(needsRepartition()).isTrue();
  }

  private boolean needsRepartition() {
    return getServerDatabase(0, getDatabaseName()).getSchema().getType("P14703").isNeedsRepartition();
  }

  private String command(final String command) throws Exception {
    final HttpURLConnection connection =
        (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Content-Type", "application/json");
    final String credentials =
        Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    connection.setRequestProperty("Authorization", "Basic " + credentials);
    connection.setDoOutput(true);
    final byte[] payload = new JSONObject().put("language", "sql").put("command", command).toString().getBytes(StandardCharsets.UTF_8);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(payload);
    }
    try {
      final int status = connection.getResponseCode();
      final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
      final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
      assertThat(status).as(command + ": " + body).isEqualTo(200);
      return body;
    } finally {
      connection.disconnect();
    }
  }
}
