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
package com.arcadedb.remote;

import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13936: {@code RemoteDatabase.batch()} wrote every date-time value as its {@code toString()}, so a {@link Date} failed the
 * whole load on a DATETIME property (HTTP 400) and a {@link LocalDateTime}, an {@link Instant} or a {@link LocalDate} on an
 * undeclared property was stored as a STRING. Each value now reaches the server as the typed marker the parameter route sends,
 * so the batch stores it with the type {@code command} stores it with.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13936RemoteBatchTypedValuesIT extends BaseGraphServerTest {
  private static final String DATABASE_NAME = "remote-database-13936";

  private RemoteDatabase remote;

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  /** Values a DATETIME property takes: stored on a declared property and on an undeclared one. */
  private static Map<String, Object> dateTimeValues() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1709212455123L);

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("Date", new Date(1709212455123L));
    values.put("Calendar", calendar);
    values.put("LocalDateTime", LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123456789));
    values.put("Instant", Instant.parse("2024-02-29T13:14:15.123Z"));
    values.put("LocalDate", LocalDate.of(2024, 2, 29));
    values.put("ZonedDateTime", ZonedDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneId.of("Europe/Rome")));
    values.put("OffsetDateTime", OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneOffset.ofHours(2)));
    return values;
  }

  @Test
  void aDeclaredDatetimePropertyTakesEveryDateTimeValueAndStoresWhatCommandStores() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE VERTEX TYPE VB");
    db.command("sql", "CREATE PROPERTY VB.dt DATETIME");

    for (final Map.Entry<String, Object> entry : dateTimeValues().entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();

      // One batch for each value: a value the server refuses fails the whole load, as the Date did
      try (final RemoteGraphBatch batch = db.batch().build()) {
        batch.createVertex("VB", "k", "batch-" + name, "dt", value, "u", value);
      }
      db.command("sql", "INSERT INTO VB SET k = :k, dt = :v, u = :v", Map.of("k", "command-" + name, "v", value));

      assertSameStored(db, "VB", name, new String[] { "dt", "u" });
    }
  }

  @Test
  void anUndeclaredPropertyStoresADatetimeNotAString() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE VERTEX TYPE VB");

    try (final RemoteGraphBatch batch = db.batch().build()) {
      batch.createVertex("VB", "k", "ldt", "u", LocalDateTime.of(2024, 2, 29, 13, 14, 15));
      batch.createVertex("VB", "k", "instant", "u", Instant.parse("2024-02-29T13:14:15.123Z"));
      batch.createVertex("VB", "k", "date", "u", new Date(1709212455123L));
      batch.createVertex("VB", "k", "day", "u", LocalDate.of(2024, 2, 29));
    }

    assertThat(typeOf(db, "VB", "ldt", "u")).isEqualTo("DATETIME");
    assertThat(typeOf(db, "VB", "instant", "u")).isEqualTo("DATETIME");
    assertThat(typeOf(db, "VB", "date", "u")).isEqualTo("DATETIME");
    assertThat(typeOf(db, "VB", "day", "u")).isEqualTo("DATE");
  }

  @Test
  void theOtherTypedValuesStoreWhatCommandStores() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE VERTEX TYPE VB");
    final RID target = db.command("sql", "INSERT INTO VB SET k = 'target'").next().getIdentity().get();

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("LocalTime", LocalTime.of(10, 15, 30));
    values.put("OffsetTime", OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)));
    values.put("BigDecimal", new BigDecimal("0.10"));
    values.put("RID", target);

    for (final Map.Entry<String, Object> entry : values.entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();

      try (final RemoteGraphBatch batch = db.batch().build()) {
        batch.createVertex("VB", "k", "batch-" + name, "u", value);
      }
      db.command("sql", "INSERT INTO VB SET k = :k, u = :v", Map.of("k", "command-" + name, "v", value));

      assertSameStored(db, "VB", name, new String[] { "u" });
    }
    assertThat(typeOf(db, "VB", "batch-BigDecimal", "u")).isEqualTo("DECIMAL");
    assertThat(typeOf(db, "VB", "batch-RID", "u")).isEqualTo("LINK");
  }

  @Test
  void aDatetimeOnAnEdgeIsTypedToo() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE VERTEX TYPE VB");
    db.command("sql", "CREATE EDGE TYPE EB");

    try (final RemoteGraphBatch batch = db.batch().build()) {
      final String a = batch.createVertex("VB", "k", "a");
      final String b = batch.createVertex("VB", "k", "b");
      batch.createEdge("EB", a, b, "since", LocalDate.of(2024, 2, 29), "at", new Date(1709212455123L));
    }

    final Result row = db.query("sql", "SELECT since.type() AS s, at.type() AS a FROM EB").next();
    assertThat(row.<String>getProperty("s")).isEqualTo("DATE");
    assertThat(row.<String>getProperty("a")).isEqualTo("DATETIME");
  }

  @Test
  void aRecordWhoseValueCannotBeWrittenIsRefusedAndTheLoadGoesOn() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE VERTEX TYPE VB");
    db.command("sql", "CREATE EDGE TYPE EB");

    // A non-lenient calendar holding an impossible date throws when asked for its instant, halfway through the record
    final Calendar impossible = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    impossible.setLenient(false);
    impossible.set(2024, Calendar.FEBRUARY, 30);

    try (final RemoteGraphBatch batch = db.batch().build()) {
      final String a = batch.createVertex("VB", "k", "a");
      assertThatThrownBy(() -> batch.createVertex("VB", "k", "bad", "at", impossible)).isInstanceOf(IllegalArgumentException.class);
      final String b = batch.createVertex("VB", "k", "b");
      assertThatThrownBy(() -> batch.createEdge("EB", a, b, "at", impossible)).isInstanceOf(IllegalArgumentException.class);
      batch.createEdge("EB", a, b, "since", LocalDate.of(2024, 2, 29));
    }

    // The refused records left no half of a line behind: the load reached the server whole
    assertThat(db.query("sql", "SELECT count(*) AS c FROM VB").next().<Long>getProperty("c")).isEqualTo(2L);
    assertThat(db.query("sql", "SELECT count(*) AS c FROM EB").next().<Long>getProperty("c")).isEqualTo(1L);
    assertThat(typeOfEdge(db)).isEqualTo("DATE");
  }

  private static String typeOfEdge(final RemoteDatabase db) {
    return db.query("sql", "SELECT since.type() AS t FROM EB").next().getProperty("t");
  }

  private static void assertSameStored(final RemoteDatabase db, final String type, final String name, final String[] properties) {
    for (final String property : properties) {
      final String projection = "SELECT " + property + ".type() AS t, " + property + ".asString() AS s FROM " + type + " WHERE k = :k";
      final Result viaBatch;
      final Result viaCommand;
      try (final ResultSet rs = db.query("sql", projection, Map.of("k", "batch-" + name))) {
        viaBatch = rs.next();
      }
      try (final ResultSet rs = db.query("sql", projection, Map.of("k", "command-" + name))) {
        viaCommand = rs.next();
      }
      assertThat(viaBatch.<String>getProperty("t")).as(name + "." + property + " type").isEqualTo(viaCommand.<String>getProperty("t"));
      assertThat(viaBatch.<String>getProperty("s")).as(name + "." + property + " value").isEqualTo(viaCommand.<String>getProperty("s"));
    }
  }

  private static String typeOf(final RemoteDatabase db, final String type, final String key, final String property) {
    try (final ResultSet rs = db.query("sql", "SELECT " + property + ".type() AS t FROM " + type + " WHERE k = :k", Map.of("k", key))) {
      return rs.next().getProperty("t");
    }
  }

  private RemoteDatabase database() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
    return remote;
  }

  @BeforeEach
  public void beginTest() {
    super.beginTest();
    final RemoteServer server = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    if (server.exists(DATABASE_NAME))
      server.drop(DATABASE_NAME);
    server.create(DATABASE_NAME);
  }

  @AfterEach
  public void endTest() {
    if (remote != null)
      remote.close();
    final RemoteServer server = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    if (server.exists(DATABASE_NAME))
      server.drop(DATABASE_NAME);
    super.endTest();
  }
}
