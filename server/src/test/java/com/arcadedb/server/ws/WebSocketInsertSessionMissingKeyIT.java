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

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13240 on a {@code /ws} insert session, the HTTP mirror of the gRPC InsertStream: under {@code update} or {@code ignore}
 * a row whose key column is absent or null cannot match anything, and used to be inserted as a keyless record on every send
 * (a UNIQUE index takes any number of null keys). It is refused instead, as a Cypher MERGE on a null key is: a failed row with
 * code {@code MISSING_KEY} naming the column, and nothing is stored.
 */
class WebSocketInsertSessionMissingKeyIT extends BaseGraphServerTest {
  private static final String TYPE      = "Keyed13240";
  private static final String PAIR_TYPE = "Pair13240";
  private static final String EDGE_TYPE = "KeyedEdge13240";

  private Database database;

  @BeforeEach
  void createKeyedTypes() {
    database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
    database.command("sql", "CREATE PROPERTY " + TYPE + ".name STRING");
    database.command("sql", "CREATE INDEX ON " + TYPE + " (name) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE " + PAIR_TYPE);
    database.command("sql", "CREATE PROPERTY " + PAIR_TYPE + ".a INTEGER");
    database.command("sql", "CREATE PROPERTY " + PAIR_TYPE + ".b INTEGER");
    database.command("sql", "CREATE INDEX ON " + PAIR_TYPE + " (a, b) UNIQUE");
    database.command("sql", "CREATE EDGE TYPE " + EDGE_TYPE);
    database.command("sql", "CREATE PROPERTY " + EDGE_TYPE + ".name STRING");
    database.command("sql", "CREATE INDEX ON " + EDGE_TYPE + " (name) UNIQUE");
  }

  @AfterEach
  void dropKeyedTypes() {
    database.command("sql", "DROP TYPE " + EDGE_TYPE + " IF EXISTS UNSAFE");
    database.command("sql", "DROP TYPE " + PAIR_TYPE + " IF EXISTS UNSAFE");
    database.command("sql", "DROP TYPE " + TYPE + " IF EXISTS UNSAFE");
  }

  @Test
  void anUpdateRowWithoutItsKeyIsRefusedOnEverySend() throws Throwable {
    for (int i = 0; i < 3; i++)
      assertRefused(options(TYPE, "update", "name"), new JSONArray().put(new JSONObject().put("x", 1)), "name");
    assertRefused(options(TYPE, "update", "name"), new JSONArray().put(new JSONObject().put("name", JSONObject.NULL).put("x", 1)),
        "name");
    assertThat(database.countType(TYPE, false)).isZero();
  }

  @Test
  void anIgnoreRowWithoutItsKeyIsRefusedOnEverySend() throws Throwable {
    for (int i = 0; i < 2; i++)
      assertRefused(options(TYPE, "ignore", "name"), new JSONArray().put(new JSONObject().put("x", 1)), "name");
    assertThat(database.countType(TYPE, false)).isZero();
  }

  @Test
  void aCompositeKeyWithOneNullPartIsRefused() throws Throwable {
    for (final String mode : new String[] { "update", "ignore" })
      assertRefused(options(PAIR_TYPE, mode, "a", "b"), new JSONArray().put(new JSONObject().put("a", 1).put("x", 1)), "b");
    assertThat(database.countType(PAIR_TYPE, false)).isZero();
  }

  @Test
  void anEdgeRowWithoutItsKeyIsRefused() throws Throwable {
    final String fromRid = ridOfFirst(VERTEX1_TYPE_NAME);
    final String toRid = ridOfFirst(VERTEX2_TYPE_NAME);
    for (final String mode : new String[] { "update", "ignore" })
      assertRefused(options(EDGE_TYPE, mode, "name"),
          new JSONArray().put(new JSONObject().put("weight", 1).put("@from", fromRid).put("@to", toRid)), "name");
    assertThat(database.countType(EDGE_TYPE, false)).isZero();
  }

  @Test
  void aKeyedRowNextToAKeylessOneStillGoesIn() throws Throwable {
    try (final var client = newClient()) {
      final String sessionId = new JSONObject(client.send(start(options(TYPE, "update", "name")))).getString("sessionId");
      final JSONArray records = new JSONArray().put(new JSONObject().put("x", 1)).put(new JSONObject().put("name", "a").put("x", 2));
      final JSONObject ack = new JSONObject(client.send(chunk(sessionId, records)));
      assertThat(ack.getLong("inserted", -1)).isEqualTo(1);
      assertThat(ack.getLong("failed", -1)).isEqualTo(1);
      assertThat(ack.getJSONArray("errors").getJSONObject(0).getInt("rowIndex", -1)).isZero();
      new JSONObject(client.send(control("commit", sessionId)));
    }
    assertThat(database.countType(TYPE, false)).isEqualTo(1);
  }

  private void assertRefused(final JSONObject options, final JSONArray records, final String column) throws Throwable {
    try (final var client = newClient()) {
      final String sessionId = new JSONObject(client.send(start(options))).getString("sessionId");
      final JSONObject ack = new JSONObject(client.send(chunk(sessionId, records)));
      assertThat(ack.getLong("inserted", -1)).as("%s", ack).isZero();
      assertThat(ack.getLong("failed", -1)).as("%s", ack).isEqualTo(1);
      final JSONObject error = ack.getJSONArray("errors").getJSONObject(0);
      assertThat(error.getInt("rowIndex", -1)).isZero();
      assertThat(error.getString("code", "")).isEqualTo("MISSING_KEY");
      assertThat(error.getString("field", "")).isEqualTo(column);
      new JSONObject(client.send(control("commit", sessionId)));
    }
  }

  private WebSocketClientHelper newClient() throws Exception {
    return new WebSocketClientHelper(getServerWsUrl(0, "/ws"), "root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
  }

  private static JSONObject options(final String type, final String conflictMode, final String... keyColumns) {
    return new JSONObject().put("targetType", type).put("conflictMode", conflictMode).put("keyColumns", new JSONArray(keyColumns));
  }

  private String start(final JSONObject options) {
    return new JSONObject().put("action", "start").put("database", getDatabaseName()).put("options", options).toString();
  }

  private static String chunk(final String sessionId, final JSONArray records) {
    return new JSONObject().put("action", "chunk").put("sessionId", sessionId).put("chunkSeq", 1).put("records", records).toString();
  }

  private static String control(final String action, final String sessionId) {
    return new JSONObject().put("action", action).put("sessionId", sessionId).toString();
  }

  private String ridOfFirst(final String type) {
    try (final var rs = database.query("sql", "select from " + type + " limit 1")) {
      return rs.next().getIdentity().orElseThrow().toString();
    }
  }
}
