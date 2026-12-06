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
package com.arcadedb.server.ws;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14120: an insert-session frame naming a database the server does not have was answered
 * "Internal error", so the client was told the server broke for a name that does not exist.
 * <p>
 * {@code WebSocketInsertProtocol} names the mistakes of the caller it answers as such ({@code SecurityException},
 * {@code DuplicatedKeyException}, {@code JSONException|IllegalArgumentException|IllegalStateException}), but a
 * {@link com.arcadedb.exception.DatabaseOperationException} - and so the {@code DatabaseNotFoundException} that
 * {@code ArcadeDBServer.getDatabaseForRequest} raises - was not among them: it reached the catch-all, which answers
 * "Internal error" and logs the failure with a stack trace. The SUBSCRIBE frame of the SAME connection answers the
 * same database with a "Database error".
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14120WebSocketInsertDatabaseErrorTest extends BaseGraphServerTest {

  @Test
  void aStartFrameOfAnUnknownDatabaseIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final String answer = client.send("{\"action\":\"start\",\"database\":\"nosuchdb_issue14120\"}");

      final JSONObject json = new JSONObject(answer);
      assertThat(json.getString("result", "")).isEqualTo("error");
      assertThat(json.getString("error", "")).as("the mistake is the caller's, not the server's").isNotEqualTo("Internal error");
      assertThat(json.getString("error", "")).isEqualTo("Database error");
      assertThat(json.getString("detail", "")).contains("nosuchdb_issue14120");
    }
  }

  @Test
  void aStartFrameOfAKnownDatabaseIsStillAccepted() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final String answer = client.send("{\"action\":\"start\",\"database\":\"" + getDatabaseName() + "\"}");

      final JSONObject json = new JSONObject(answer);
      assertThat(json.getString("result", "")).isEqualTo("ok");
    }
  }

  private WebSocketClientHelper client() throws Exception {
    return new WebSocketClientHelper(getServerWsUrl("/ws"), "root", DEFAULT_PASSWORD_FOR_TESTS);
  }
}
