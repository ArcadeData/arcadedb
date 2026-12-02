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

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13181: an {@link OffsetDateTime} bound through the HTTP remote client reached the server as a bare epoch-millis
 * number, so an undeclared property stored a LONG and a predicate compared a datetime with a number. It now binds as the
 * datetime of the same instant and offset: a predicate matches what the embedded {@link OffsetDateTime} matches, in SQL and in
 * openCypher, and a declared property converts it as it converts the embedded value.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13181RemoteOffsetDateTimeIT extends BaseGraphServerTest {
  private static final String         DATABASE_NAME = "remote-database-13181";
  private static final OffsetDateTime ODT           = OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 123456789, ZoneOffset.ofHours(2));

  private RemoteDatabase remote;

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @Test
  void anUndeclaredPropertyStoresADatetimeNotANumber() {
    final RemoteDatabase db = database();
    final RID rid = db.command("sql", "INSERT INTO V13181 SET p = :v", Map.of("v", ODT)).next().getIdentity().get();

    final Result row = db.query("sql", "SELECT p.type() AS t, p.asString() AS s FROM " + rid).next();
    // A datetime that keeps the offset it was given, not the LONG epoch millis it used to be
    assertThat(row.<String>getProperty("t")).isEqualTo("ZONED_DATETIME");
    assertThat(row.<String>getProperty("s")).isEqualTo("2024-02-29T13:14:15.123456789+02:00");
    assertMatchedByTheParameter(db);
  }

  @Test
  void aSavedDocumentStoresADatetimeNotANumber() {
    final RemoteDatabase db = database();
    final MutableDocument doc = db.newDocument("D13181");
    doc.set("p", ODT);
    doc.save();

    assertThat(db.query("sql", "SELECT p.type() AS t FROM " + doc.getIdentity()).next().<String>getProperty("t")).isNotEqualTo("LONG")
        .isEqualTo("ZONED_DATETIME");
    assertThat(db.query("sql", "SELECT count(*) AS c FROM D13181 WHERE p = :v", Map.of("v", ODT)).next().<Long>getProperty("c"))
        .isEqualTo(1L);
  }

  @Test
  void aDeclaredPropertyStoresWhatTheEmbeddedApiStores() {
    final RemoteDatabase db = database();
    db.command("sql", "CREATE PROPERTY V13181.dt DATETIME_NANOS");
    db.command("sql", "CREATE PROPERTY V13181.zdt ZONED_DATETIME");
    final RID rid = db.command("sql", "INSERT INTO V13181 SET dt = :v, zdt = :v", Map.of("v", ODT)).next().getIdentity().get();

    final Database embedded = getServer(0).getDatabaseForOperator(DATABASE_NAME);
    final RID[] embeddedRids = new RID[1];
    embedded.transaction(() -> embeddedRids[0] = embedded.command("sql", "INSERT INTO V13181 SET dt = :v, zdt = :v", Map.of("v", ODT))
        .next().getIdentity().get());
    final RID embeddedRid = embeddedRids[0];

    final String projection = "SELECT dt.type() AS dt, dt.asString() AS dts, zdt.type() AS zt, zdt.asString() AS zts FROM ";
    final Result fromRemote = db.query("sql", projection + rid).next();
    final Result fromEmbedded = db.query("sql", projection + embeddedRid).next();
    for (final String column : new String[] { "dt", "dts", "zt", "zts" })
      assertThat(fromRemote.<String>getProperty(column)).as(column).isEqualTo(fromEmbedded.<String>getProperty(column));
    assertThat(fromRemote.<String>getProperty("zts")).isEqualTo("2024-02-29T13:14:15.123456789+02:00");

    for (final String property : new String[] { "dt", "zdt" })
      assertThat(db.query("sql", "SELECT count(*) AS c FROM V13181 WHERE " + property + " = :v", Map.of("v", ODT)).next()
          .<Long>getProperty("c")).as(property).isEqualTo(2L);
  }

  @Test
  void aValueTheEmbeddedApiStoredIsMatchedByTheRemoteParameter() {
    final RemoteDatabase db = database();
    final Database embedded = getServer(0).getDatabaseForOperator(DATABASE_NAME);
    // The embedded API stores an undeclared OffsetDateTime as a DATETIME anchored to UTC
    embedded.transaction(() -> embedded.newVertex("V13181").set("p", ODT).save());
    assertThat(db.query("sql", "SELECT p.type() AS t FROM V13181").next().<String>getProperty("t")).isEqualTo("DATETIME");

    assertMatchedByTheParameter(db);
  }

  private static void assertMatchedByTheParameter(final RemoteDatabase db) {
    assertThat(db.query("sql", "SELECT count(*) AS c FROM V13181 WHERE p = :v", Map.of("v", ODT)).next().<Long>getProperty("c"))
        .as("sql").isEqualTo(1L);
    assertThat(db.query("opencypher", "MATCH (n:V13181) WHERE n.p = $v RETURN count(n) AS c", Map.of("v", ODT)).next()
        .<Number>getProperty("c").longValue()).as("opencypher").isEqualTo(1L);
  }

  private RemoteDatabase database() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
    remote.command("sql", "CREATE VERTEX TYPE V13181");
    remote.command("sql", "CREATE DOCUMENT TYPE D13181");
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
