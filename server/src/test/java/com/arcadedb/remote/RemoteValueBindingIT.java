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
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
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
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A value saved or bound as a parameter through the HTTP {@link RemoteDatabase} is stored with the type the embedded API gives
 * it.
 * <p>
 * Each nested class keeps its own server fixture.
 */
class RemoteValueBindingIT {
  // Regression: #12186
  // Issues #12186 and #12187: a value of an undeclared property saved with save(), or bound as a parameter, kept its Java type
  // only as far as plain JSON could carry it. A link became text, a record an embedded copy, a decimal a double, binary a list
  // and every date-time a number. The stored type is read on the server with {@code <property>.type()}.
  @Nested
  class UndeclaredPropertyAndParameterTypes extends BaseGraphServerTest {
    private static final String DATABASE_NAME = "remote-database-12186";

    private RemoteDatabase remote;

    @Override
    protected boolean isCreateDatabases() {
      return false;
    }

    private static Map<String, Object> values(final RID target) {
      final Map<String, Object> values = new LinkedHashMap<>();
      values.put("link", target);
      values.put("decimal", new BigDecimal("0.10"));
      values.put("binary", new byte[] { 1, 2, 3 });
      values.put("day", LocalDate.of(2024, 2, 29));
      values.put("localDateTime", LocalDateTime.of(2024, 2, 29, 13, 14, 15));
      values.put("javaDate", new Date(1700000000123L));
      values.put("instant", Instant.ofEpochMilli(1700000000123L));
      values.put("zoned", ZonedDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneId.of("Europe/Rome")));
      return values;
    }

    private static final Map<String, String> STORED_TYPES = Map.of("link", "LINK", "decimal", "DECIMAL", "binary", "BINARY", "day",
        "DATE", "localDateTime", "DATETIME", "javaDate", "DATETIME", "instant", "DATETIME", "zoned", "ZONED_DATETIME");

    @Test
    void saveKeepsTheTypeOfAnUndeclaredProperty() {
      final RemoteDatabase db = database();
      final RID target = target(db);
      final Map<String, Object> values = values(target);

      final MutableDocument doc = db.newDocument("Doc");
      values.forEach(doc::set);
      doc.save();

      assertStored(db, doc.getIdentity(), values);
      assertThat(db.query("sql", "SELECT link.name AS n FROM " + doc.getIdentity()).next().<String>getProperty("n")).isEqualTo("target");
    }

    @Test
    void updateKeepsTheTypeOfAnUndeclaredProperty() {
      final RemoteDatabase db = database();
      final RID target = target(db);
      final Map<String, Object> values = values(target);

      final MutableDocument doc = db.newDocument("Doc");
      doc.set("name", "first");
      doc.save();
      final MutableDocument modified = db.lookupByRID(doc.getIdentity(), true).asDocument().modify();
      values.forEach(modified::set);
      modified.save();

      assertStored(db, doc.getIdentity(), values);
    }

    @Test
    void aRecordSetAsAValueIsStoredAsALink() {
      final RemoteDatabase db = database();
      final RID target = target(db);
      final MutableDocument doc = db.newDocument("Doc");
      doc.set("owner", db.lookupByRID(target, true));
      doc.set("owners", List.of(target));
      doc.save();

      final Result row = db.query("sql",
          "SELECT owner.type() AS t, owner.name AS n, owners[0].type() AS lt FROM " + doc.getIdentity()).next();
      assertThat(row.<String>getProperty("t")).isEqualTo("LINK");
      assertThat(row.<String>getProperty("n")).isEqualTo("target");
      assertThat(row.<String>getProperty("lt")).isEqualTo("LINK");
    }

    @Test
    void aSavedValueIsFoundByAParameterOfTheSameJavaValue() {
      final RemoteDatabase db = database();
      final Map<String, Object> values = values(target(db));
      final MutableDocument doc = db.newDocument("Doc");
      values.forEach(doc::set);
      doc.save();

      for (final Map.Entry<String, Object> e : values.entrySet())
        assertThat(db.query("sql", "SELECT count(*) AS c FROM Doc WHERE " + e.getKey() + " = :v", Map.of("v", e.getValue())).next()
            .<Long>getProperty("c")).as(e.getKey()).isEqualTo(1L);
    }

    @Test
    void collectionsNullsAndUnusualNamesKeepTheirShape() {
      final RemoteDatabase db = database();
      final MutableDocument doc = db.newDocument("Doc");
      doc.set("numbers", List.of(1, 2, 3));
      doc.set("words", List.of("a", "b"));
      doc.set("nested", Map.of("inner", List.of(1, 2)));
      doc.set("nothing", null);
      doc.set("we\"ird \\ name\n", "x");
      doc.save();

      final Result row = db.query("sql", "SELECT numbers.type() AS n, words.type() AS w, nested.type() AS m, nested.inner.type() AS mi, "
          + "(nothing IS DEFINED) AS d FROM " + doc.getIdentity()).next();
      assertThat(row.<String>getProperty("n")).isEqualTo("LIST");
      assertThat(row.<String>getProperty("w")).isEqualTo("LIST");
      assertThat(row.<String>getProperty("m")).isEqualTo("MAP");
      assertThat(row.<String>getProperty("mi")).isEqualTo("LIST");
      assertThat(row.<Boolean>getProperty("d")).isTrue();
      final Document read = db.lookupByRID(doc.getIdentity(), true).asDocument();
      assertThat(read.getPropertyNames()).contains("we\"ird \\ name\n", "nothing");
      assertThat(read.getString("we\"ird \\ name\n")).isEqualTo("x");
    }

    @Test
    void parametersAreBoundWithTheirJavaType() {
      final RemoteDatabase db = database();
      final Map<String, Object> values = values(target(db));
      for (final Map.Entry<String, Object> e : values.entrySet()) {
        final RID rid = db.command("sql", "INSERT INTO Doc SET v = :v", Map.of("v", e.getValue())).next().getIdentity().get();
        assertThat(db.query("sql", "SELECT v.type() AS t FROM " + rid).next().<String>getProperty("t")).as(e.getKey())
            .isEqualTo(STORED_TYPES.get(e.getKey()));
      }
    }

    @Test
    void decimalParametersKeepTheirPrecisionAndScale() {
      final RemoteDatabase db = database();
      assertThat(db.query("sql", "SELECT :a + :b AS s", Map.of("a", new BigDecimal("0.1"), "b", new BigDecimal("0.2"))).next()
          .<Object>getProperty("s")).isEqualTo(new BigDecimal("0.3"));

      db.command("sql", "CREATE PROPERTY Doc.price DECIMAL");
      final RID rid = db.command("sql", "INSERT INTO Doc SET price = ?", new BigDecimal("19.90")).next().getIdentity().get();
      assertThat(db.query("sql", "SELECT price.asString() AS p FROM " + rid).next().<String>getProperty("p")).isEqualTo("19.90");
    }

    /**
     * An embedded document used to travel inside the JSON text of the CONTENT clause; it is a parameter now, a map with its
     * {@code @type}. A record read, modified in one property and saved again writes every other property back, the embedded
     * documents among them.
     */
    @Test
    void aSavedRecordKeepsItsEmbeddedDocuments() {
      final RemoteDatabase db = database();
      db.command("sql", "CREATE DOCUMENT TYPE Emb");
      final RID rid = db.command("sql", "INSERT INTO Doc CONTENT {\"name\": \"first\", \"emb\": {\"@type\": \"Emb\", \"x\": 1, \"s\": \"a\"}, "
          + "\"embs\": [{\"@type\": \"Emb\", \"x\": 2}, {\"@type\": \"Emb\", \"x\": 3}]}").next().getIdentity().get();

      final String projection = "SELECT name, emb.type() AS et, emb.x AS ex, emb.s AS es, emb.@type AS ety, embs.type() AS lt, "
          + "embs[0].@type AS e0ty, embs[1].x AS e1x FROM " + rid;
      final Map<String, Object> before = db.query("sql", projection).next().toMap();

      final MutableDocument modified = db.lookupByRID(rid, true).asDocument().modify();
      modified.set("name", "second");
      modified.save();

      final Map<String, Object> after = db.query("sql", projection).next().toMap();
      assertThat(after.get("name")).isEqualTo("second");
      assertThat(after.get("et")).isEqualTo("EMBEDDED");
      assertThat(((Number) after.get("ex")).intValue()).isEqualTo(1);
      assertThat(after.get("es")).isEqualTo("a");
      assertThat(after.get("ety")).isEqualTo("Emb");
      assertThat(after.get("lt")).isEqualTo("LIST");
      assertThat(after.get("e0ty")).isEqualTo("Emb");
      assertThat(((Number) after.get("e1x")).intValue()).isEqualTo(3);
      // whatever the server says about the record, it says it as before the save, apart from the property that was modified
      before.put("name", "second");
      assertThat(after).isEqualTo(before);
    }

    /**
     * A new embedded document built on the client, alone and in a list, travels as a parameter too (a document without an
     * identity is encoded as a map of its properties with its {@code @type}).
     */
    @Test
    void aNewEmbeddedDocumentIsStoredAsEmbedded() {
      final RemoteDatabase db = database();
      db.command("sql", "CREATE DOCUMENT TYPE Emb");
      final RID rid = db.command("sql", "INSERT INTO Doc CONTENT {\"name\": \"first\", \"emb\": {\"@type\": \"Emb\", \"x\": 1}}").next()
          .getIdentity().get();
      final Document read = db.lookupByRID(rid, true).asDocument();

      final MutableDocument doc = db.newDocument("Doc");
      doc.set("copy", read.get("emb"));
      doc.set("copies", List.of(read.get("emb"), read.get("emb")));
      doc.save();

      final Result row = db.query("sql", "SELECT copy.type() AS t, copy.x AS x, copies.type() AS lt, copies[1].x AS lx FROM " + doc.getIdentity())
          .next();
      assertThat(row.<String>getProperty("t")).isEqualTo("EMBEDDED");
      assertThat(row.<Number>getProperty("x").intValue()).isEqualTo(1);
      assertThat(row.<String>getProperty("lt")).isEqualTo("LIST");
      assertThat(row.<Number>getProperty("lx").intValue()).isEqualTo(1);
    }

    @Test
    void aVertexSaveKeepsTheTypeOfAnUndeclaredProperty() {
      final RemoteDatabase db = database();
      db.command("sql", "CREATE VERTEX TYPE Node");
      final Map<String, Object> values = values(target(db));

      final MutableVertex vertex = db.newVertex("Node");
      values.forEach(vertex::set);
      vertex.save();

      assertStored(db, vertex.getIdentity(), values);
    }

    /** A marker that does not decode is a client error, and a decimal the JSON number parser would refuse is one too. */
    @Test
    void aHostileDecimalIsRefusedByTheServer() {
      final RemoteDatabase db = database();
      for (final String text : List.of("1E+999999999", "1E-999999999"))
        assertThatThrownBy(() -> db.query("sql", "SELECT :p + 1 AS s", Map.of("p", new BigDecimal(text))).next())
            .as(text)
            .hasMessageContaining("$decimal");
      // the connection is still usable
      assertThat(db.query("sql", "SELECT :p + 1 AS s", Map.of("p", new BigDecimal("1.5"))).next().<Object>getProperty("s"))
          .isEqualTo(new BigDecimal("2.5"));
    }

    private void assertStored(final RemoteDatabase db, final RID rid, final Map<String, Object> values) {
      for (final String name : values.keySet())
        assertThat(db.query("sql", "SELECT " + name + ".type() AS t FROM " + rid).next().<String>getProperty("t")).as(name)
            .isEqualTo(STORED_TYPES.get(name));
      assertThat(db.query("sql", "SELECT decimal.asString() AS d FROM " + rid).next().<String>getProperty("d")).isEqualTo("0.10");
    }

    private static RID target(final RemoteDatabase db) {
      return db.command("sql", "INSERT INTO Doc SET name = 'target'").next().getIdentity().get();
    }

    private RemoteDatabase database() {
      remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), DATABASE_NAME, "root", DEFAULT_PASSWORD_FOR_TESTS);
      remote.command("sql", "CREATE DOCUMENT TYPE Doc");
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

  // Regression: #13181
  // An {@link OffsetDateTime} bound through the HTTP remote client reached the server as a bare epoch-millis
  // number, so an undeclared property stored a LONG and a predicate compared a datetime with a number. It now binds as the
  // datetime of the same instant and offset: a predicate matches what the embedded {@link OffsetDateTime} matches, in SQL and in
  // openCypher, and a declared property converts it as it converts the embedded value.
  @Nested
  class OffsetDateTimeBinding extends BaseGraphServerTest {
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

      // openCypher reads that DATETIME of an undeclared property back as a local datetime, which never equals a zoned datetime
      // (#13827, as in Neo4j 5.26), so the parameter does not match it there. The embedded OffsetDateTime parameter answers the same.
      try (final ResultSet rs = embedded.query("opencypher", "MATCH (n:V13181) WHERE n.p = $v RETURN count(n) AS c", Map.of("v", ODT))) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).as("embedded opencypher").isZero();
      }
      assertMatchedByTheParameter(db, 0L);
    }

    private static void assertMatchedByTheParameter(final RemoteDatabase db) {
      assertMatchedByTheParameter(db, 1L);
    }

    private static void assertMatchedByTheParameter(final RemoteDatabase db, final long expectedInOpenCypher) {
      assertThat(db.query("sql", "SELECT count(*) AS c FROM V13181 WHERE p = :v", Map.of("v", ODT)).next().<Long>getProperty("c"))
          .as("sql").isEqualTo(1L);
      assertThat(db.query("opencypher", "MATCH (n:V13181) WHERE n.p = $v RETURN count(n) AS c", Map.of("v", ODT)).next()
          .<Number>getProperty("c").longValue()).as("opencypher").isEqualTo(expectedInOpenCypher);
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

  // Regression: #13937
  // A {@link Calendar}, a {@link LocalTime} and an {@link OffsetTime} bound through the HTTP remote client reached the
  // server as LONG epoch millis and as text, so an undeclared property stored a LONG and two STRINGs where the embedded API stores a
  // DATETIME, a LOCAL_TIME and an OFFSET_TIME. They now bind as the embedded API binds them.
  @Nested
  class CalendarAndTimeOfDayBinding extends BaseGraphServerTest {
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

  // Regression: #13936
  // {@code RemoteDatabase.batch()} wrote every date-time value as its {@code toString()}, so a {@link Date} failed the
  // whole load on a DATETIME property (HTTP 400) and a {@link LocalDateTime}, an {@link Instant} or a {@link LocalDate} on an
  // undeclared property was stored as a STRING. Each value now reaches the server as the typed marker the parameter route sends,
  // so the batch stores it with the type {@code command} stores it with.
  @Nested
  class BatchTypedValues extends BaseGraphServerTest {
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
}
