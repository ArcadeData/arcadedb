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
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #15235
/**
 * The key of a {@code conflictMode} {@code update} or {@code ignore} row is looked up in the database as the row sent it, but the
 * insert stores it as its column holds it: a DATETIME keeps milliseconds, a DATETIME_SECOND seconds, a DATETIME_MICROS
 * microseconds. A key sent finer than its column, which is what {@code Instant.now()} gives, never matched what the first send
 * stored, so every send of the same row inserted it again. The gRPC inserts convert the key first (#14139); the {@code /ws}
 * insert session did not.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class WebSocketInsertSessionKeyPrecisionIT extends BaseGraphServerTest {
  private static final Type[] PRECISIONS = { Type.DATETIME, Type.DATETIME_SECOND, Type.DATETIME_MICROS };
  private static final String COMPOSITE  = "WsUpsertKey_Composite";
  private static final String UNDECLARED = "WsUpsertKey_Undeclared";

  /** The key {@code 2024-01-15 10:20:30.123456789}: finer than every column it is sent to. */
  private static final String NANOSECONDS = "2024-01-15 10:20:30.123456789";

  private Database database;

  @BeforeEach
  void createTypes() {
    database = getServerDatabase(0, getDatabaseName());
    // The schema is declared on the database itself and read back: a key column left undeclared would store the value as sent,
    // and the lookup would match it with or without the conversion under test
    for (final Type precision : PRECISIONS) {
      database.command("sql", "CREATE DOCUMENT TYPE " + typeOf(precision));
      database.command("sql", "CREATE PROPERTY " + typeOf(precision) + ".k " + precision.name());
      assertThat(database.getSchema().getType(typeOf(precision)).getProperty("k").getType()).isEqualTo(precision);
    }
    database.command("sql", "CREATE DOCUMENT TYPE " + COMPOSITE);
    database.command("sql", "CREATE PROPERTY " + COMPOSITE + ".source STRING");
    database.command("sql", "CREATE PROPERTY " + COMPOSITE + ".at DATETIME");
    database.command("sql", "CREATE INDEX ON " + COMPOSITE + " (source, at) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE " + UNDECLARED);
  }

  @AfterEach
  void dropTypes() {
    database.command("sql", "DROP TYPE " + UNDECLARED + " IF EXISTS UNSAFE");
    database.command("sql", "DROP TYPE " + COMPOSITE + " IF EXISTS UNSAFE");
    for (final Type precision : PRECISIONS)
      database.command("sql", "DROP TYPE " + typeOf(precision) + " IF EXISTS UNSAFE");
  }

  private static String typeOf(final Type precision) {
    return "WsUpsertKey_" + precision.name();
  }

  /** The row of the key and a payload that tells which send wrote it last. */
  private static JSONObject row(final String key, final int send) {
    return new JSONObject().put("k", key).put("v", send);
  }

  @Test
  void anUpdateOfAKeyFinerThanItsColumnMatchesTheRowTheFirstSendStored() throws Throwable {
    for (final Type precision : PRECISIONS) {
      final String type = typeOf(precision);

      final JSONObject first = send(type, "update", row(NANOSECONDS, 1));
      assertThat(first.getLong("inserted", -1)).as("%s send #1", precision).isEqualTo(1);

      for (int send = 2; send <= 3; send++) {
        final JSONObject again = send(type, "update", row(NANOSECONDS, send));
        assertThat(again.getLong("inserted", -1)).as("%s send #%d inserts nothing", precision, send).isZero();
        assertThat(again.getLong("updated", -1)).as("%s send #%d updates the row", precision, send).isEqualTo(1);
      }

      assertThat(database.countType(type, false)).as("rows of %s after three sends", precision).isEqualTo(1);
      assertThat(onlyRow(type).<Integer>get("v")).as("%s keeps the last send", precision).isEqualTo(3);
    }
  }

  @Test
  void anIgnoreOfAKeyFinerThanItsColumnMatchesTheRowTheFirstSendStored() throws Throwable {
    for (final Type precision : PRECISIONS) {
      final String type = typeOf(precision);

      final JSONObject first = send(type, "ignore", row(NANOSECONDS, 1));
      assertThat(first.getLong("inserted", -1)).as("%s send #1", precision).isEqualTo(1);

      for (int send = 2; send <= 3; send++) {
        final JSONObject again = send(type, "ignore", row(NANOSECONDS, send));
        assertThat(again.getLong("inserted", -1)).as("%s send #%d inserts nothing", precision, send).isZero();
        assertThat(again.getLong("ignored", -1)).as("%s send #%d is ignored", precision, send).isEqualTo(1);
      }

      assertThat(database.countType(type, false)).as("rows of %s after three sends", precision).isEqualTo(1);
      assertThat(onlyRow(type).<Integer>get("v")).as("%s keeps the first send", precision).isEqualTo(1);
    }
  }

  /**
   * A timestamp sent as a number, the epoch milliseconds, is finer than a DATETIME_SECOND column too: the conversion of a number
   * kept its milliseconds in memory, which the column drops when the record is written, so the key never matched the stored row.
   */
  @Test
  void anEpochMillisecondsKeyFinerThanItsColumnMatchesTheRowTheFirstSendStored() throws Throwable {
    final String type = typeOf(Type.DATETIME_SECOND);
    final long epochMillis = 1705314030123L;

    assertThat(send(type, "update", new JSONObject().put("k", epochMillis).put("v", 1)).getLong("inserted", -1)).isEqualTo(1);

    final JSONObject updated = send(type, "update", new JSONObject().put("k", epochMillis).put("v", 2));
    assertThat(updated.getLong("inserted", -1)).as("an update inserts nothing").isZero();
    assertThat(updated.getLong("updated", -1)).isEqualTo(1);

    final JSONObject ignored = send(type, "ignore", new JSONObject().put("k", epochMillis).put("v", 3));
    assertThat(ignored.getLong("inserted", -1)).as("an ignore inserts nothing").isZero();
    assertThat(ignored.getLong("ignored", -1)).isEqualTo(1);

    assertThat(database.countType(type, false)).isEqualTo(1);
    assertThat(onlyRow(type).<Integer>get("v")).isEqualTo(2);
  }

  /** The key a column holds already, a millisecond one on a DATETIME, matched before: it must keep matching. */
  @Test
  void aKeyAtTheColumnPrecisionStillMatches() throws Throwable {
    final String type = typeOf(Type.DATETIME);
    assertThat(send(type, "update", row("2024-01-15 10:20:31.123", 1)).getLong("inserted", -1)).isEqualTo(1);

    final JSONObject again = send(type, "update", row("2024-01-15 10:20:31.123", 2));
    assertThat(again.getLong("inserted", -1)).isZero();
    assertThat(again.getLong("updated", -1)).isEqualTo(1);
    assertThat(database.countType(type, false)).isEqualTo(1);
  }

  /**
   * With a UNIQUE index on the key the second insert of a missed key raised a duplicate, which the update mode answers by looking the
   * key up again: it missed the same way and the row was reported as a CONFLICT although the client had asked for an upsert.
   */
  @Test
  void anUpsertOnAUniqueCompositeKeyWithAFinerTimestampUpdatesTheRow() throws Throwable {
    final JSONObject first = send(COMPOSITE, "update", new String[] { "source", "at" },
        new JSONObject().put("source", "s").put("at", NANOSECONDS).put("reading", 1));
    assertThat(first.getLong("inserted", -1)).isEqualTo(1);

    final JSONObject again = send(COMPOSITE, "update", new String[] { "source", "at" },
        new JSONObject().put("source", "s").put("at", NANOSECONDS).put("reading", 2));
    assertThat(again.getLong("inserted", -1)).isZero();
    assertThat(again.getLong("updated", -1)).isEqualTo(1);

    assertThat(database.countType(COMPOSITE, false)).isEqualTo(1);
    assertThat(onlyRow(COMPOSITE).<Integer>get("reading")).isEqualTo(2);
  }

  /** A key column the type does not declare has no type to convert to: the value is looked up as it was sent, as it is stored. */
  @Test
  void aKeyColumnTheTypeDoesNotDeclareIsStillLookedUpAsSent() throws Throwable {
    assertThat(send(UNDECLARED, "update", row(NANOSECONDS, 1)).getLong("inserted", -1)).isEqualTo(1);

    final JSONObject again = send(UNDECLARED, "update", row(NANOSECONDS, 2));
    assertThat(again.getLong("inserted", -1)).isZero();
    assertThat(again.getLong("updated", -1)).isEqualTo(1);
    assertThat(database.countType(UNDECLARED, false)).isEqualTo(1);
  }

  private JSONObject send(final String type, final String conflictMode, final JSONObject... rows) throws Throwable {
    return send(type, conflictMode, new String[] { "k" }, rows);
  }

  /** Runs one session of the {@code rows}, commits it and answers the summary of the commit. */
  private JSONObject send(final String type, final String conflictMode, final String[] keyColumns, final JSONObject... rows)
      throws Throwable {
    try (final var client = new WebSocketClientHelper("ws://localhost:" + getServer(0).getHttpServer().getPort() + "/ws", "root",
        BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS)) {
      final JSONObject options = new JSONObject().put("targetType", type).put("conflictMode", conflictMode)
          .put("keyColumns", new JSONArray(keyColumns));
      final JSONObject start = new JSONObject().put("action", "start").put("database", getDatabaseName()).put("options", options);
      final JSONObject started = new JSONObject(client.send(start.toString()));
      assertThat(started.getString("action", "")).isEqualTo("started");
      final String sessionId = started.getString("sessionId");

      final JSONObject chunk = new JSONObject().put("action", "chunk").put("sessionId", sessionId).put("chunkSeq", 1)
          .put("records", new JSONArray(rows));
      final JSONObject ack = new JSONObject(client.send(chunk.toString()));
      assertThat(ack.getString("action", "")).isEqualTo("batchAck");
      assertThat(ack.getLong("failed", -1)).as("rows refused: %s", ack).isZero();

      final JSONObject committed = new JSONObject(
          client.send(new JSONObject().put("action", "commit").put("sessionId", sessionId).toString()));
      assertThat(committed.getString("result", "")).isEqualTo("ok");
      return committed.getJSONObject("summary");
    }
  }

  private Document onlyRow(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type)) {
      final Document row = rs.next().getElement().orElseThrow();
      assertThat(rs.hasNext()).as("one row of %s", type).isFalse();
      return row;
    }
  }
}
