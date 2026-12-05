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

import com.arcadedb.database.Database;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13937: a {@link Calendar}, a {@link LocalTime} and an {@link OffsetTime} bound through the HTTP remote client reached the
 * server as LONG epoch millis and as text, so an undeclared property stored a LONG and two STRINGs where the embedded API stores a
 * DATETIME, a LOCAL_TIME and an OFFSET_TIME. They now bind as the embedded API binds them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13937RemoteCalendarAndTimeIT extends BaseGraphServerTest {
  private static final String DATABASE_NAME = "remote-database-13937";

  private RemoteDatabase remote;

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  private static Map<String, Object> values() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1709212455123L);

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("Calendar", calendar);
    values.put("LocalTime", LocalTime.of(10, 15, 30));
    values.put("OffsetTime", OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)));
    return values;
  }

  @Test
  void anUndeclaredPropertyStoresWhatTheEmbeddedApiStores() {
    final RemoteDatabase db = database();
    final Database embedded = getServer(0).getDatabaseForOperator(DATABASE_NAME);

    for (final Map.Entry<String, Object> entry : values().entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();

      final RID rid = db.command("sql", "INSERT INTO V13937 SET k = :k, p = :v", Map.of("k", name, "v", value)).next().getIdentity()
          .get();
      final RID[] embeddedRid = new RID[1];
      embedded.transaction(() -> embeddedRid[0] = embedded.newVertex("V13937").set("k", "embedded-" + name).set("p", value).save()
          .getIdentity());

      final String projection = "SELECT p.type() AS t, p.asString() AS s FROM ";
      final Result fromRemote = db.query("sql", projection + rid).next();
      final Result fromEmbedded = db.query("sql", projection + embeddedRid[0]).next();
      assertThat(fromRemote.<String>getProperty("t")).as(name + " type").isEqualTo(fromEmbedded.<String>getProperty("t"));
      assertThat(fromRemote.<String>getProperty("s")).as(name + " value").isEqualTo(fromEmbedded.<String>getProperty("s"));
    }

    assertThat(typeOf(db, "Calendar")).isEqualTo("DATETIME");
    assertThat(typeOf(db, "LocalTime")).isEqualTo("LOCAL_TIME");
    assertThat(typeOf(db, "OffsetTime")).isEqualTo("OFFSET_TIME");
  }

  @Test
  void aSavedDocumentStoresTheTypedValues() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE DOCUMENT TYPE D13937");

    for (final Map.Entry<String, Object> entry : values().entrySet()) {
      final MutableDocument doc = db.newDocument("D13937");
      doc.set("k", entry.getKey());
      doc.set("p", entry.getValue());
      doc.save();
    }

    final Map<String, String> expected = Map.of("Calendar", "DATETIME", "LocalTime", "LOCAL_TIME", "OffsetTime", "OFFSET_TIME");
    for (final Map.Entry<String, String> entry : expected.entrySet())
      assertThat(db.query("sql", "SELECT p.type() AS t FROM D13937 WHERE k = :k", Map.of("k", entry.getKey())).next()
          .<String>getProperty("t")).as(entry.getKey()).isEqualTo(entry.getValue());
  }

  @Test
  void aDeclaredPropertyAndAPredicateTakeTheTypedValues() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE PROPERTY V13937.lt LOCAL_TIME");
    db.command("sql", "CREATE PROPERTY V13937.ot OFFSET_TIME");
    db.command("sql", "CREATE PROPERTY V13937.dt DATETIME");

    final Map<String, Object> values = values();
    db.command("sql", "INSERT INTO V13937 SET k = 'declared', lt = :lt, ot = :ot, dt = :dt",
        Map.of("lt", values.get("LocalTime"), "ot", values.get("OffsetTime"), "dt", values.get("Calendar")));

    final Result row = db.query("sql", "SELECT lt.type() AS lt, ot.type() AS ot, dt.type() AS dt FROM V13937 WHERE k = 'declared'")
        .next();
    assertThat(row.<String>getProperty("lt")).isEqualTo("LOCAL_TIME");
    assertThat(row.<String>getProperty("ot")).isEqualTo("OFFSET_TIME");
    assertThat(row.<String>getProperty("dt")).isEqualTo("DATETIME");

    assertThat(db.query("sql", "SELECT count(*) AS c FROM V13937 WHERE lt = :v", Map.of("v", values.get("LocalTime"))).next()
        .<Long>getProperty("c")).isEqualTo(1L);
    assertThat(db.query("sql", "SELECT count(*) AS c FROM V13937 WHERE ot = :v", Map.of("v", values.get("OffsetTime"))).next()
        .<Long>getProperty("c")).isEqualTo(1L);
    assertThat(db.query("sql", "SELECT count(*) AS c FROM V13937 WHERE dt = :v", Map.of("v", values.get("Calendar"))).next()
        .<Long>getProperty("c")).isEqualTo(1L);
  }

  private static String typeOf(final RemoteDatabase db, final String name) {
    return db.query("sql", "SELECT p.type() AS t FROM V13937 WHERE k = :k", Map.of("k", name)).next().getProperty("t");
  }

  private RemoteDatabase database() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
    remote.command("sql", "CREATE VERTEX TYPE V13937");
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
