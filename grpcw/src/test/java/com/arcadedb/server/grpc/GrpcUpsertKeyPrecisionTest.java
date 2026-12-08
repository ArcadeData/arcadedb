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
package com.arcadedb.server.grpc;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.server.BaseGraphServerTest;
import com.google.protobuf.Timestamp;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #14139
/**
 * A key of CONFLICT_UPDATE / CONFLICT_IGNORE is looked up in the database as the row sent it, but stored as its column holds it. For
 * a DATETIME (milliseconds), DATETIME_SECOND or DATETIME_MICROS key sent with a finer timestamp, which is what
 * {@code Instant.now()} gives, the lookup never matched what the first send stored: every send of the same row inserted it again.
 */
class GrpcUpsertKeyPrecisionTest extends BaseGraphServerTest {
  private static final Type[] PRECISIONS = { Type.DATETIME, Type.DATETIME_SECOND, Type.DATETIME_MICROS };
  private static final String COMPOSITE  = "UpsertKey_Composite";

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);

    // The schema is declared on the database itself and read back: a key column left undeclared would store the timestamp as
    // sent, and the lookup would match it with or without the conversion under test
    final Database database = getServerDatabase(0, getDatabaseName());
    for (final Type precision : PRECISIONS) {
      database.command("sql", "CREATE DOCUMENT TYPE " + typeOf(precision) + " IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY " + typeOf(precision) + ".k IF NOT EXISTS " + precision.name());
      assertThat(database.getSchema().getType(typeOf(precision)).getProperty("k").getType()).isEqualTo(precision);
    }
    database.command("sql", "CREATE DOCUMENT TYPE " + COMPOSITE + " IF NOT EXISTS");
    database.command("sql", "CREATE PROPERTY " + COMPOSITE + ".source IF NOT EXISTS STRING");
    database.command("sql", "CREATE PROPERTY " + COMPOSITE + ".at IF NOT EXISTS DATETIME");
    database.command("sql", "CREATE PROPERTY " + COMPOSITE + ".reading IF NOT EXISTS INTEGER");
    database.command("sql", "CREATE INDEX IF NOT EXISTS ON " + COMPOSITE + " (source, at) UNIQUE");
    assertThat(database.getSchema().getType(COMPOSITE).getProperty("at").getType()).isEqualTo(Type.DATETIME);
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private static String typeOf(final Type precision) {
    return "UpsertKey_" + precision.name();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  /** The key {@code 2024-01-15T10:20:30.123456789Z}: finer than every column it is sent to. */
  private static GrpcValue timestampKey() {
    return GrpcValue.newBuilder().setTimestampValue(Timestamp.newBuilder().setSeconds(1705314030L).setNanos(123_456_789)).build();
  }

  /** Sends the one row of key {@code 2024-01-15T10:20:30.123456789Z} and answers what the load did with it. */
  private InsertSummary send(final Type precision, final InsertOptions.ConflictMode mode) {
    return send(typeOf(precision), mode, GrpcRecord.newBuilder().putProperties("k", timestampKey()).build(), "k");
  }

  private InsertSummary send(final String type, final InsertOptions.ConflictMode mode, final GrpcRecord row, final String... keyColumns) {
    final InsertOptions.Builder options = InsertOptions.newBuilder().setTargetClass(type).setDatabase(getDatabaseName())
        .setCredentials(credentials()).setConflictMode(mode);
    for (final String keyColumn : keyColumns)
      options.addKeyColumns(keyColumn);

    final RecordingObserver<InsertSummary> resp = new RecordingObserver<>();
    service.bulkInsert(
        BulkInsertRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setOptions(options).addRows(row)
            .build(), resp);
    assertThat(resp.error).as("bulkInsert into %s", type).isNull();
    assertThat(resp.values).as("bulkInsert into %s answers one summary", type).hasSize(1);
    assertThat(resp.completed).isTrue();
    final InsertSummary summary = resp.values.get(0);
    assertThat(summary.getErrorsList()).as("row errors of bulkInsert into %s", type).isEmpty();
    return summary;
  }

  private static GrpcRecord reading(final String source, final int reading) {
    return GrpcRecord.newBuilder().putProperties("source", GrpcValue.newBuilder().setStringValue(source).build())
        .putProperties("at", timestampKey()).putProperties("reading", GrpcValue.newBuilder().setInt32Value(reading).build()).build();
  }

  private long count(final String type) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select count(*) as c from " + type)) {
      return rs.next().<Long>getProperty("c");
    }
  }

  private int readingOf(final String source) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql",
        "select reading from " + COMPOSITE + " where source = ?", source)) {
      return rs.next().<Integer>getProperty("reading");
    }
  }

  @Test
  void anUpsertOfAKeyFinerThanItsColumnUpdatesTheRowItStoredInsteadOfInsertingItAgain() {
    for (final Type precision : PRECISIONS) {
      assertThat(send(precision, InsertOptions.ConflictMode.CONFLICT_UPDATE).getInserted()).as("%s first send", precision).isEqualTo(1);
      for (int again = 0; again < 2; again++) {
        final InsertSummary summary = send(precision, InsertOptions.ConflictMode.CONFLICT_UPDATE);
        assertThat(summary.getUpdated()).as("%s send #%d updates the stored row", precision, again + 2).isEqualTo(1);
        assertThat(summary.getInserted()).as("%s send #%d inserts nothing", precision, again + 2).isZero();
      }
      assertThat(count(typeOf(precision))).as("%s rows after three sends of one key", precision).isEqualTo(1);
    }
  }

  @Test
  void anIgnoreOfAKeyFinerThanItsColumnIgnoresTheRowItStored() {
    for (final Type precision : PRECISIONS) {
      assertThat(send(precision, InsertOptions.ConflictMode.CONFLICT_IGNORE).getInserted()).as("%s first send", precision).isEqualTo(1);
      final InsertSummary summary = send(precision, InsertOptions.ConflictMode.CONFLICT_IGNORE);
      assertThat(summary.getIgnored()).as("%s second send is ignored", precision).isEqualTo(1);
      assertThat(summary.getInserted()).as("%s second send inserts nothing", precision).isZero();
      assertThat(count(typeOf(precision))).as("%s rows after two sends of one key", precision).isEqualTo(1);
    }
  }

  /**
   * The key of an event load: a text column and a timestamp column under a UNIQUE index. Each part is converted by its own
   * column, and the second send of a source updates its row instead of being refused by the index as a duplicate.
   */
  @Test
  void anUpsertByACompositeKeyConvertsEachPartByItsOwnColumn() {
    assertThat(send(COMPOSITE, InsertOptions.ConflictMode.CONFLICT_UPDATE, reading("north", 1), "source", "at").getInserted()).isEqualTo(1);
    assertThat(send(COMPOSITE, InsertOptions.ConflictMode.CONFLICT_UPDATE, reading("south", 2), "source", "at").getInserted()).isEqualTo(1);

    final InsertSummary summary = send(COMPOSITE, InsertOptions.ConflictMode.CONFLICT_UPDATE, reading("north", 3), "source", "at");
    assertThat(summary.getUpdated()).isEqualTo(1);
    assertThat(summary.getInserted()).isZero();

    final InsertSummary ignored = send(COMPOSITE, InsertOptions.ConflictMode.CONFLICT_IGNORE, reading("south", 4), "source", "at");
    assertThat(ignored.getIgnored()).isEqualTo(1);
    assertThat(ignored.getInserted()).isZero();

    assertThat(count(COMPOSITE)).isEqualTo(2);
    assertThat(readingOf("north")).as("the upsert wrote the row it matched").isEqualTo(3);
    assertThat(readingOf("south")).as("the ignore left the row it matched as it was").isEqualTo(2);
  }

  /** What a unary call answered: the service runs it on the calling thread, so nothing here is shared. */
  private static final class RecordingObserver<T> implements StreamObserver<T> {
    final List<T> values = new ArrayList<>(1);
    Throwable     error;
    boolean       completed;

    @Override
    public void onNext(final T value) {
      values.add(value);
    }

    @Override
    public void onError(final Throwable t) {
      error = t;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }
  }
}
