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
import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #15234
/**
 * A property whose name starts with {@code @} but is not one of the record's metadata names ({@code @special}) is an ordinary
 * property: the gRPC inserts keep it (#14201), as the JSONL import does (#14170). The {@code /ws} insert session, the WebSocket
 * twin of the gRPC insert stream, wrote a new row through {@code MutableDocument.set(Map)}, which skips EVERY {@code @}-prefixed
 * key, and merged an upsert with a {@code startsWith("@")} filter: the row was acknowledged as inserted or updated without it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class WebSocketInsertSessionAtPrefixedPropertyIT extends BaseGraphServerTest {
  private static final String DOCUMENT_TYPE = "AtDoc15234";
  private static final String VERTEX_TYPE   = "AtVertex15234";
  private static final String EDGE_TYPE     = "AtEdge15234";

  private Database database;

  @BeforeEach
  void createTypes() {
    database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE " + DOCUMENT_TYPE);
    database.command("sql", "CREATE PROPERTY " + DOCUMENT_TYPE + ".name STRING");
    database.command("sql", "CREATE INDEX ON " + DOCUMENT_TYPE + " (name) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE " + VERTEX_TYPE);
    database.command("sql", "CREATE EDGE TYPE " + EDGE_TYPE);
  }

  @AfterEach
  void dropTypes() {
    database.command("sql", "DROP TYPE " + EDGE_TYPE + " IF EXISTS UNSAFE");
    database.command("sql", "DROP TYPE " + VERTEX_TYPE + " IF EXISTS UNSAFE");
    database.command("sql", "DROP TYPE " + DOCUMENT_TYPE + " IF EXISTS UNSAFE");
  }

  /** A new document of a session with no conflict handling keeps {@code @special}. */
  @Test
  void anInsertedDocumentKeepsAnAtPrefixedProperty() throws Throwable {
    final JSONObject summary = send(new JSONObject().put("targetType", DOCUMENT_TYPE),
        new JSONObject().put("name", "a").put("@special", "kept").put("role", "r"));
    assertThat(summary.getLong("inserted", -1)).isEqualTo(1);

    final Document stored = stored(DOCUMENT_TYPE, "name", "a");
    assertThat(stored.get("@special").toString()).isEqualTo("kept");
    assertThat(stored.get("role").toString()).isEqualTo("r");
  }

  /** The vertex of a session is written through its own setter, and keeps {@code @special} too. */
  @Test
  void anInsertedVertexKeepsAnAtPrefixedProperty() throws Throwable {
    final JSONObject summary = send(new JSONObject().put("targetType", VERTEX_TYPE),
        new JSONObject().put("name", "v").put("@special", "kept"));
    assertThat(summary.getLong("inserted", -1)).isEqualTo(1);

    assertThat(stored(VERTEX_TYPE, "name", "v").get("@special").toString()).isEqualTo("kept");
  }

  /** An edge is created with its properties; {@code @special} is one of them. */
  @Test
  void anInsertedEdgeKeepsAnAtPrefixedProperty() throws Throwable {
    final String[] rids = new String[2];
    database.transaction(() -> {
      rids[0] = database.newVertex(VERTEX_TYPE).set("name", "from").save().getIdentity().toString();
      rids[1] = database.newVertex(VERTEX_TYPE).set("name", "to").save().getIdentity().toString();
    });

    final JSONObject summary = send(new JSONObject().put("targetType", EDGE_TYPE),
        new JSONObject().put("name", "e").put("@special", "kept").put("@from", rids[0]).put("@to", rids[1]));
    assertThat(summary.getLong("inserted", -1)).isEqualTo(1);

    assertThat(stored(EDGE_TYPE, "name", "e").get("@special").toString()).isEqualTo("kept");
  }

  /** An upsert merges {@code @special} onto the row it matches, and writes it on the row it inserts. */
  @Test
  void anUpsertWritesAnAtPrefixedPropertyOnTheUpdatedRowAndOnTheInsertedOne() throws Throwable {
    database.transaction(() -> database.newDocument(DOCUMENT_TYPE).set("name", "a").set("role", "old").set("@special", "old").save());

    final JSONObject summary = send(keyed("update"),
        new JSONObject().put("name", "a").put("role", "new").put("@special", "new"),
        new JSONObject().put("name", "b").put("role", "new").put("@special", "new"));
    assertThat(summary.getLong("inserted", -1)).isEqualTo(1);
    assertThat(summary.getLong("updated", -1)).isEqualTo(1);

    final Document updated = stored(DOCUMENT_TYPE, "name", "a");
    assertThat(updated.get("role").toString()).isEqualTo("new");
    assertThat(updated.get("@special").toString()).isEqualTo("new");
    assertThat(stored(DOCUMENT_TYPE, "name", "b").get("@special").toString()).isEqualTo("new");
  }

  /** {@code updateColumnsOnConflict} may name an {@code @}-prefixed property as it names any other. */
  @Test
  void updateColumnsOnConflictCanNameAnAtPrefixedProperty() throws Throwable {
    database.transaction(() -> database.newDocument(DOCUMENT_TYPE).set("name", "a").set("role", "old").set("@special", "old").save());

    final JSONObject summary = send(keyed("update").put("updateColumnsOnConflict", new JSONArray().put("@special")),
        new JSONObject().put("name", "a").put("role", "must-not-land").put("@special", "new"));
    assertThat(summary.getLong("updated", -1)).isEqualTo(1);

    final Document updated = stored(DOCUMENT_TYPE, "name", "a");
    assertThat(updated.get("@special").toString()).isEqualTo("new");
    assertThat(updated.get("role").toString()).isEqualTo("old");
  }

  /**
   * The record's own metadata names are still not properties: a row that carries them ({@code toMap(true)} of a record read from
   * the database does) is applied without them, on an insert and on an upsert, and without an error.
   */
  @Test
  void theReservedMetadataNamesAreStillLeftOut() throws Throwable {
    final JSONObject insert = send(new JSONObject().put("targetType", DOCUMENT_TYPE),
        new JSONObject().put("name", "a").put("@rid", "#1:1").put("@type", "Other").put("@cat", "d").put("@special", "kept"));
    assertThat(insert.getLong("inserted", -1)).isEqualTo(1);
    assertThat(insert.getLong("failed", -1)).isZero();

    final JSONObject upsert = send(keyed("update"),
        new JSONObject().put("name", "a").put("@rid", "#1:1").put("@type", "Other").put("@cat", "d").put("@special", "again"));
    assertThat(upsert.getLong("updated", -1)).isEqualTo(1);
    assertThat(upsert.getLong("failed", -1)).isZero();

    final Document stored = stored(DOCUMENT_TYPE, "name", "a");
    assertThat(stored.getTypeName()).isEqualTo(DOCUMENT_TYPE);
    assertThat(stored.getPropertyNames()).containsExactlyInAnyOrder("name", "@special");
    assertThat(stored.get("@special").toString()).isEqualTo("again");
  }

  private static JSONObject keyed(final String conflictMode) {
    return new JSONObject().put("targetType", DOCUMENT_TYPE).put("conflictMode", conflictMode).put("keyColumns", new JSONArray().put("name"));
  }

  /** Runs one session of the {@code records}, commits it and answers the summary of the commit. */
  private JSONObject send(final JSONObject options, final JSONObject... records) throws Throwable {
    try (final var client = new WebSocketClientHelper("ws://localhost:" + getServer(0).getHttpServer().getPort() + "/ws", "root",
        BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS)) {
      final JSONObject start = new JSONObject().put("action", "start").put("database", getDatabaseName()).put("options", options);
      final JSONObject started = new JSONObject(client.send(start.toString()));
      assertThat(started.getString("action", "")).isEqualTo("started");
      final String sessionId = started.getString("sessionId");

      final JSONObject chunk = new JSONObject().put("action", "chunk").put("sessionId", sessionId).put("chunkSeq", 1)
          .put("records", new JSONArray(records));
      final JSONObject ack = new JSONObject(client.send(chunk.toString()));
      assertThat(ack.getString("action", "")).isEqualTo("batchAck");
      assertThat(ack.getLong("failed", -1)).as("rows refused: %s", ack).isZero();

      final JSONObject committed = new JSONObject(
          client.send(new JSONObject().put("action", "commit").put("sessionId", sessionId).toString()));
      assertThat(committed.getString("result", "")).isEqualTo("ok");
      return committed.getJSONObject("summary");
    }
  }

  private Document stored(final String type, final String key, final String value) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " WHERE " + key + " = ?", value)) {
      assertThat(rs.hasNext()).as("a %s with %s = %s", type, key, value).isTrue();
      return rs.next().getElement().orElseThrow();
    }
  }
}
