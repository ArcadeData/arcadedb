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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link Result#toJSON()} and {@link Result#valueToJSON(Object)}: what a projected row serializes, and how its values are
 * rendered.
 */
class ResultToJsonTest extends TestHelper {

  // ---- #7773: toJSON() of a projected row ----
  /*
   * Regression test for issue #7773: {@code Result.toJSON()} short-circuited to the backing record whenever the row
   * {@code isElement()}, but {@code Projection#calculateSingle()} builds exactly such a row for {@code SELECT *} plus
   * an extra projection item - it sets the element (for the {@code *}) AND writes the explicit items into the row's
   * own content, so the two disagree. The element short-circuit therefore answered the record instead of the row: a
   * computed alias was dropped, an alias colliding with a real column answered the stored value instead of the
   * computed one, and an excluded column ({@code !col}) leaked back in - even though {@code JsonSerializer
   * .serializeResult()} (which drives the HTTP/remote path) and {@code getPropertyNames()}/{@code getProperty()} were
   * already correct in all three cases.
   */

  /** Regression test for issue #7773. */
  @Test
  void starPlusComputedAliasIsNotDropped() throws Exception {
    TestHelper.executeInNewDatabase("issue7773Alias", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE T");
      db.command("sql", "INSERT INTO T SET n = 1, d = 500");

      try (final ResultSet rs = db.query("sql", "SELECT *, n+1 AS z FROM T")) {
        final Result row = rs.next();
        assertThat(row.getPropertyNames()).contains("z");
        assertThat(row.<Integer>getProperty("z")).isEqualTo(2);

        final JSONObject json = row.toJSON();
        assertThat(json.has("z")).as("computed alias must not be dropped from toJSON()").isTrue();
        assertThat(json.getInt("z")).isEqualTo(2);
        assertThat(json.getInt("n")).isEqualTo(1);
        assertThat(json.getInt("d")).isEqualTo(500);
      }
    });
  }

  /** Regression test for issue #7773. */
  @Test
  void starPlusAliasCollidingWithARealColumnAnswersTheComputedValue() throws Exception {
    TestHelper.executeInNewDatabase("issue7773Collide", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE T");
      db.command("sql", "INSERT INTO T SET n = 1, d = 500");

      try (final ResultSet rs = db.query("sql", "SELECT *, n+1 AS d FROM T")) {
        final Result row = rs.next();
        assertThat(row.<Integer>getProperty("d")).isEqualTo(2);

        final JSONObject json = row.toJSON();
        assertThat(json.getInt("d")).as("the computed alias must win over the stored column of the same name")
            .isEqualTo(2);
      }
    });
  }

  /** Regression test for issue #7773. */
  @Test
  void starMinusAnExcludedColumnIsNotLeakedBackIn() throws Exception {
    TestHelper.executeInNewDatabase("issue7773Exclude", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE T");
      db.command("sql", "INSERT INTO T SET n = 1, secret = 'hunter2'");

      try (final ResultSet rs = db.query("sql", "SELECT *, !secret FROM T")) {
        final Result row = rs.next();
        assertThat(row.getPropertyNames()).doesNotContain("secret");

        final JSONObject json = row.toJSON();
        assertThat(json.has("secret")).as("excluded column must not leak back into toJSON()").isFalse();
        assertThat(json.getInt("n")).isEqualTo(1);
      }
    });
  }

  /** Regression test for issue #7773. */
  @Test
  void plainSelectStarIsUnchangedAndStillCarriesRidAndType() throws Exception {
    TestHelper.executeInNewDatabase("issue7773PlainStar", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE T");
      db.command("sql", "INSERT INTO T SET n = 1");

      try (final ResultSet rs = db.query("sql", "SELECT * FROM T")) {
        final Result row = rs.next();
        final JSONObject json = row.toJSON();
        assertThat(json.getInt("n")).isEqualTo(1);
        assertThat(json.has("@rid")).isTrue();
        assertThat(json.has("@type")).isTrue();
      }
    });
  }

  /** Regression test for issue #7773. */
  @Test
  void asJSONSqlMethodAgreesWithResultToJSON() throws Exception {
    TestHelper.executeInNewDatabase("issue7773AsJson", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE T");
      db.command("sql", "INSERT INTO T SET n = 1");

      try (final ResultSet rs = db.query("sql",
          "SELECT $a.asJSON() AS j FROM T LET $a = (SELECT *, n+1 AS z FROM T)")) {
        final Object j = rs.next().getProperty("j");
        // asJSON() on a Result dispatches through Result.toJSON() (SQLMethodAsJSON), so it must now include z too.
        assertThat(j.toString()).contains("\"z\"");
      }
    });
  }

  // ---- #9810: zoned temporals in toJSON() ----
  /*
   * Issue #9810: {@code Result.toJSON()} rendered a ZONED_DATETIME as epoch millis (the zone is gone) and an OFFSET_TIME as
   * {@code null} (the value is gone), while the server's own {@link JsonSerializer} rendered both as ISO text. Equality, the
   * indexes and ORDER BY now tell two zones at one instant apart, so a client that cannot read the zone back cannot write a
   * predicate that matches. The two renderings of one row must agree.
   */

  private static final String ZONED  = "2026-01-01T00:30+02:00";
  private static final String OFFSET = "00:30+02:00";

  private void load() {
    final var type = database.getSchema().createVertexType("Z");
    type.createProperty("z", Type.ZONED_DATETIME);
    type.createProperty("t", Type.OFFSET_TIME);
    type.createProperty("l", Type.LOCAL_TIME);
    database.transaction(() -> database.newVertex("Z")
        .set("z", ZonedDateTime.parse(ZONED))
        .set("t", OffsetTime.parse(OFFSET))
        .set("l", LocalTime.parse("07:15:30"))
        .save());
  }

  /** Regression test for issue #9810. */
  @Test
  void projectionKeepsTheZoneAndTheOffsetTime() {
    load();
    try (final ResultSet rs = database.query("sql", "SELECT z, t, l FROM Z")) {
      final Result row = rs.next();
      final JSONObject json = row.toJSON();
      assertThat(json.getString("z")).isEqualTo(ZONED);
      assertThat(json.getString("t")).isEqualTo(OFFSET);
      assertThat(json.getString("l")).isEqualTo("07:15:30");
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void elementResultKeepsTheZoneAndTheOffsetTime() {
    load();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Z")) {
      final JSONObject json = rs.next().toJSON();
      assertThat(json.getString("z")).isEqualTo(ZONED);
      assertThat(json.getString("t")).isEqualTo(OFFSET);
      assertThat(json.getString("l")).isEqualTo("07:15:30");
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void resultAndServerSerializerAgree() {
    load();
    try (final ResultSet rs = database.query("sql", "SELECT z, t, l FROM Z")) {
      final Result row = rs.next();
      final JSONObject viaResult = row.toJSON();
      final JSONObject viaSerializer = JsonSerializer.createJsonSerializer().serializeResult(database, row);
      for (final String property : new String[] { "z", "t", "l" })
        assertThat(viaResult.get(property)).as(property).isEqualTo(viaSerializer.get(property));
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void renderedZoneParsesBackToTheStoredValue() {
    load();
    try (final ResultSet rs = database.query("sql", "SELECT z, t FROM Z")) {
      final JSONObject json = rs.next().toJSON();
      assertThat(ZonedDateTime.parse(json.getString("z"))).isEqualTo(ZonedDateTime.parse(ZONED));
      assertThat(OffsetTime.parse(json.getString("t"))).isEqualTo(OffsetTime.parse(OFFSET));
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void temporalsInsideAListAndAMapKeepTheirText() {
    load();
    try (final ResultSet rs = database.query("sql", "SELECT [z, t] AS list, {'k': z} AS map FROM Z")) {
      final JSONObject json = rs.next().toJSON();
      final JSONArray list = json.getJSONArray("list");
      assertThat(list.getString(0)).isEqualTo(ZONED);
      assertThat(list.getString(1)).isEqualTo(OFFSET);
      assertThat(json.getJSONObject("map").getString("k")).isEqualTo(ZONED);
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void asJsonMethodOnARowKeepsTheZoneAndTheOffsetTime() {
    load();
    // asJSON() on a projected row goes through Result.toJSON(); the text round trips through a serialized JSON string too
    try (final ResultSet rs = database.query("sql", "SELECT $current.asJSON() AS j FROM (SELECT z, t FROM Z)")) {
      final JSONObject json = new JSONObject(rs.next().<Object>getProperty("j").toString());
      assertThat(json.getString("z")).isEqualTo(ZONED);
      assertThat(json.getString("t")).isEqualTo(OFFSET);
    }
  }

  /** Regression test for issue #9810. */
  @Test
  void aTimeOfDayWrittenToAJsonObjectKeepsItsTextInsteadOfNull() {
    final JSONObject json = new JSONObject().put("t", OffsetTime.parse(OFFSET)).put("l", LocalTime.parse("07:15:30"));
    assertThat(json.getString("t")).isEqualTo(OFFSET);
    assertThat(json.getString("l")).isEqualTo("07:15:30");
  }

  /**
   * Regression test for issue #9810.
   * <p>
   * The Map arm recurses now: what it did for a nested Map, a List, a null and plain scalars must not change.
   */
  @Test
  void aMapKeepsItsNestedMapListNullAndScalarValues() {
    final Map<String, Object> inner = new LinkedHashMap<>();
    inner.put("x", "y");
    inner.put("t", OffsetTime.parse(OFFSET));
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("n", null);
    map.put("i", 1);
    map.put("b", true);
    map.put("s", "text");
    map.put("r", new RID(1, 0));
    map.put("m", inner);
    map.put("l", List.of(1, 2));

    final JSONObject json = (JSONObject) new ResultInternal(database).valueToJSON(map);

    assertThat(json.toString()).isEqualTo(
        "{\"n\":null,\"i\":1,\"b\":true,\"s\":\"text\",\"r\":\"#1:0\",\"m\":{\"x\":\"y\",\"t\":\"" + OFFSET + "\"},\"l\":[1,2]}");
  }

  /**
   * Regression test for issue #9810.
   * <p>
   * A null key is written as the text "null" rather than refusing the whole map: a deliberate contract, pinned here.
   */
  @Test
  void aMapWithANullKeyIsWrittenWithTheTextNullAsItsKey() {
    final Map<String, Object> map = new HashMap<>();
    map.put(null, "orphan");

    final JSONObject json = (JSONObject) new ResultInternal(database).valueToJSON(map);

    assertThat(json.getString("null")).isEqualTo("orphan");
  }

  /** Regression test for issue #9810. */
  @Test
  void valueToJsonRendersTheNativeTemporalsAsText() {
    final Result row = new ResultInternal(database);
    assertThat(row.valueToJSON(ZonedDateTime.parse(ZONED))).isEqualTo(ZONED);
    assertThat(row.valueToJSON(OffsetTime.parse(OFFSET))).isEqualTo(OFFSET);
    assertThat(row.valueToJSON(LocalTime.parse("07:15:30"))).isEqualTo("07:15:30");
    assertThat(row.valueToJSON(CypherDuration.parse("PT1H"))).isEqualTo(CypherDuration.parse("PT1H").toString());

    final JSONObject nested = (JSONObject) row.valueToJSON(Map.of("k", List.of(OffsetTime.parse(OFFSET))));
    assertThat(nested.getJSONArray("k").getString(0)).isEqualTo(OFFSET);
  }

  // ---- toJSON() of a projected embedded document: it was rendered as null, matched against the generic Record branch first

  // Regression: #6945
  @Test
  void projectedEmbeddedDocumentSerializesInline() {
    database.getSchema().createDocumentType("Address6945").createProperty("city", Type.STRING);
    database.getSchema().createDocumentType("Person6945").createProperty("address", Type.EMBEDDED).setOfType("Address6945");

    database.transaction(() -> database.newDocument("Person6945").set("address", Map.of("city", "Rome")).save());

    try (final ResultSet rs = database.query("sql", "SELECT address FROM Person6945")) {
      final JSONObject json = rs.next().toJSON();
      final JSONObject address = json.getJSONObject("address");
      assertThat(address).isNotNull();
      assertThat(address.getString("city")).isEqualTo("Rome");
    }

    try (final ResultSet rs = database.query("sql", "SELECT address AS aliased FROM Person6945")) {
      final JSONObject json = rs.next().toJSON();
      assertThat(json.getJSONObject("aliased").getString("city")).isEqualTo("Rome");
    }
  }

  // Regression: #6945
  @Test
  void projectedEmbeddedDocumentListSerializesInline() {
    database.getSchema().createDocumentType("Address6945b").createProperty("city", Type.STRING);
    database.getSchema().createDocumentType("Person6945b").createProperty("tags", Type.LIST).setOfType("Address6945b");

    database.transaction(() -> database.newDocument("Person6945b").set("tags", List.of(Map.of("city", "A"))).save());

    try (final ResultSet rs = database.query("sql", "SELECT tags FROM Person6945b")) {
      final JSONArray tags = rs.next().toJSON().getJSONArray("tags");
      assertThat(tags.length()).isEqualTo(1);
      assertThat(tags.getJSONObject(0).getString("city")).isEqualTo("A");
    }
  }

  // ---- toJSON() of primitive-array properties: they were serialized as the Java array's toString()

  // Regression: #4967
  @Test
  void projectedPrimitiveArraySerializesAsJsonArray() throws Exception {
    TestHelper.executeInNewDatabase("primitiveArrayJson4967", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE Item");
      db.command("sql", "CREATE PROPERTY Item.emb ARRAY_OF_FLOATS");
      db.command("sql", "INSERT INTO Item SET emb = [1.5, 2.5]");

      // Projection path (ResultInternal.toJSON building JSON from properties)
      try (final ResultSet rs = db.query("sql", "SELECT emb FROM Item")) {
        final JSONArray emb = rs.next().toJSON().getJSONArray("emb");
        assertThat(emb.length()).isEqualTo(2);
        assertThat(emb.getFloat(0)).isEqualTo(1.5f);
        assertThat(emb.getFloat(1)).isEqualTo(2.5f);
      }

      // Element-backed path (SELECT FROM without projection)
      try (final ResultSet rs = db.query("sql", "SELECT FROM Item")) {
        final JSONArray emb = rs.next().toJSON().getJSONArray("emb");
        assertThat(emb.length()).isEqualTo(2);
        assertThat(emb.getFloat(0)).isEqualTo(1.5f);
        assertThat(emb.getFloat(1)).isEqualTo(2.5f);
      }
    });
  }

  // Regression: #4967
  @Test
  void allPrimitiveArrayTypesSerializeAsJsonArray() throws Exception {
    TestHelper.executeInNewDatabase("primitiveArrayJson4967Types", (db) -> {
      db.command("sql", "CREATE DOCUMENT TYPE Item");
      db.command("sql", "CREATE PROPERTY Item.floats ARRAY_OF_FLOATS");
      db.command("sql", "CREATE PROPERTY Item.doubles ARRAY_OF_DOUBLES");
      db.command("sql", "CREATE PROPERTY Item.ints ARRAY_OF_INTEGERS");
      db.command("sql", "CREATE PROPERTY Item.longs ARRAY_OF_LONGS");
      db.command("sql", "CREATE PROPERTY Item.shorts ARRAY_OF_SHORTS");
      db.command("sql",
          "INSERT INTO Item SET floats = [1.5, 2.5], doubles = [3.5, 4.5], ints = [1, 2, 3], "
              + "longs = [10, 20], shorts = [5, 6]");

      try (final ResultSet rs = db.query("sql", "SELECT floats, doubles, ints, longs, shorts FROM Item")) {
        final var json = rs.next().toJSON();
        assertThat(json.getJSONArray("floats").length()).isEqualTo(2);
        assertThat(json.getJSONArray("doubles").length()).isEqualTo(2);
        assertThat(json.getJSONArray("ints").length()).isEqualTo(3);
        assertThat(json.getJSONArray("longs").length()).isEqualTo(2);
        assertThat(json.getJSONArray("shorts").length()).isEqualTo(2);
        // No "[F@" / "[D@" / "[I@" style Java-array toString anywhere in the output.
        assertThat(json.toString()).doesNotContain("@");
      }
    });
  }

  // ---- toJSON() / asJSON() on a list answered null for every number or boolean element

  // Regression: #12835
  @Test
  void aListOfNumbersKeepsItsNumbers() {
    for (final String method : new String[] { "toJSON", "asJSON" }) {
      final JSONArray json = array("SELECT [1, 2.5, 3000000000].%s() AS v".formatted(method));
      assertThat(json.length()).isEqualTo(3);
      assertThat(json.getInt(0)).isEqualTo(1);
      assertThat(json.getDouble(1)).isEqualTo(2.5);
      assertThat(json.getLong(2)).isEqualTo(3000000000L);
    }
  }

  // Regression: #12835
  @Test
  void aMixedListKeepsRecordsNumbersAndBooleans() {
    final JSONArray json = array("SELECT [{\"a\": 1}, 5, true].toJSON() AS v");
    assertThat(json.length()).isEqualTo(3);
    assertThat(json.getJSONObject(0).getInt("a")).isEqualTo(1);
    assertThat(json.getInt(1)).isEqualTo(5);
    assertThat(json.get(2)).isEqualTo(true);
  }

  // Regression: #12835
  @Test
  void aStoredListOfLongsKeepsEveryValue() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.ids LIST OF LONG");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET ids = [1234567890123456, 7]"));

    final JSONArray json = array("SELECT ids.toJSON() AS v FROM D");
    assertThat(json.getLong(0)).isEqualTo(1234567890123456L);
    assertThat(json.getLong(1)).isEqualTo(7L);
  }

  // Regression: #12835
  /** A nested list recurses, so its numbers were lost at every level ([[null,null],[null]]). */
  @Test
  void aNestedListKeepsItsNumbers() {
    final JSONArray nested = array("SELECT [[1, 2], [3]].toJSON() AS v");
    assertThat(nested.toString()).isEqualTo("[[1,2],[3]]");
  }

  // Regression: #12835
  /** JSON text inside a list is still parsed, as before. */
  @Test
  void aJsonTextElementIsStillParsed() {
    final JSONArray text = array("SELECT ['{\"a\": 1}'].toJSON() AS v");
    assertThat(text.getJSONObject(0).getInt("a")).isEqualTo(1);
  }

  // Regression: #12835
  /**
   * Every other element with no conversion of its own fell to null too: a link and a date are written as the same value is
   * written inside a map ({@code {"d": d}.toJSON()}), instead of being dropped.
   */
  @Test
  void aListOfLinksAndDatesKeepsEveryValue() {
    database.command("sql", "CREATE DOCUMENT TYPE L");
    database.command("sql", "CREATE PROPERTY L.d DATE");
    database.transaction(() -> database.command("sql", "INSERT INTO L SET d = date('2026-01-02', 'yyyy-MM-dd')"));

    final Document doc = database.iterateType("L", false).next().asDocument();

    try (final ResultSet rs = database.query("sql", "SELECT [@rid, d].toJSON() AS v, {\"d\": d}.toJSON() AS m FROM L")) {
      final Result row = rs.next();
      final JSONArray json = row.getProperty("v");
      final JSONObject map = row.getProperty("m");

      assertThat(json.length()).isEqualTo(2);
      assertThat(json.getString(0)).isEqualTo(doc.getIdentity().toString());
      assertThat(json.get(1)).isNotNull().isEqualTo(map.get("d"));
    }
  }

  private JSONArray array(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return (JSONArray) rs.next().getProperty("v");
    }
  }

  // ---- issue #13129: a DATE and a DATETIME of a projection row are written as a record row writes them

  private static final long DAYS = 20455L; // 2026-01-02
  private static final long MILLIS = 1767323045678L; // 2026-01-02T03:04:05.678Z

  private JSONObject json(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().toJSON();
    }
  }

  private JSONObject jsonWith(final String sql, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      return rs.next().toJSON();
    }
  }

  @Test
  void aProjectionRowWritesADateAndADateTimeAsTheRecordRowDoes() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129");
    database.command("sql", "CREATE PROPERTY T13129.n LONG");
    database.command("sql", "CREATE PROPERTY T13129.day DATE");
    database.command("sql", "CREATE PROPERTY T13129.ts DATETIME");
    database.command("sql", "CREATE PROPERTY T13129.sec DATETIME_SECOND");
    database.transaction(() -> database.newDocument("T13129").set("n", 0L).set("day", LocalDate.of(2026, 1, 2))
        .set("ts", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000)).set("sec", LocalDateTime.of(2026, 1, 2, 3, 4, 5)).save());

    final JSONObject record = json("SELECT FROM T13129");
    assertThat(record.getLong("day")).isEqualTo(DAYS);
    assertThat(record.getLong("ts")).isEqualTo(MILLIS);

    for (final String sql : List.of("SELECT n, day, ts, sec FROM T13129", "SELECT *, 1 AS one FROM T13129")) {
      final JSONObject projection = json(sql);
      assertThat(projection.getLong("day")).as(sql).isEqualTo(record.getLong("day"));
      assertThat(projection.getLong("ts")).as(sql).isEqualTo(record.getLong("ts"));
      assertThat(projection.getLong("sec")).as(sql).isEqualTo(record.getLong("sec"));
    }
  }

  @Test
  void aProjectionRowWritesADateAsTheRecordRowDoesForEveryDateImplementation() {
    final LocalDate[] days = { LocalDate.of(2026, 1, 2), LocalDate.of(1969, 12, 31) };
    int i = 0;
    for (final Class<?> impl : List.of(LocalDateTime.class, Date.class, Calendar.class)) {
      ((DatabaseInternal) database).getSerializer().setDateImplementation(impl);
      for (final LocalDate day : days) {
        final String type = "TImpl13129_" + (i++);
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".day DATE");
        database.command("sql", "CREATE PROPERTY " + type + ".ts DATETIME");
        database.transaction(() -> database.newDocument(type).set("day", day)
            .set("ts", LocalDateTime.of(day, LocalTime.of(3, 4, 5))).save());

        final JSONObject record = json("SELECT FROM " + type);
        assertThat(record.getLong("day")).as(impl + " record").isEqualTo(day.toEpochDay());
        for (final String sql : List.of("SELECT day, ts FROM " + type, "SELECT *, 1 AS one FROM " + type)) {
          final JSONObject projection = json(sql);
          assertThat(projection.get("day")).as(impl + " " + sql).isEqualTo(record.get("day"));
          assertThat(projection.get("ts")).as(impl + " " + sql).isEqualTo(record.get("ts"));
        }
      }
    }
  }

  @Test
  void anOuterProjectionKeepsAComputedAliasUntypedEvenWhenItSharesADateColumnName() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129n");
    database.command("sql", "CREATE PROPERTY T13129n.day DATE");
    database.transaction(() -> database.newDocument("T13129n").set("day", LocalDate.of(2026, 1, 2)).save());
    final LocalDateTime ts = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000);

    final JSONObject inner = jsonWith("SELECT *, :ts AS day FROM T13129n", Map.of("ts", ts));
    final JSONObject outer = jsonWith("SELECT day FROM (SELECT *, :ts AS day FROM T13129n)", Map.of("ts", ts));
    assertThat(inner.getLong("day")).isEqualTo(MILLIS);
    assertThat(outer.getLong("day")).isEqualTo(MILLIS);

    // a genuine DATE column read through an outer projection stays epoch days
    assertThat(json("SELECT day FROM (SELECT * FROM T13129n)").getLong("day")).isEqualTo(DAYS);
  }

  @Test
  void anOuterProjectionKeepsARenamedComputedAliasUntyped() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129r");
    database.command("sql", "CREATE PROPERTY T13129r.day DATE");
    database.transaction(() -> database.newDocument("T13129r").set("day", LocalDate.of(2026, 1, 2)).save());
    final LocalDateTime ts = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000);

    final JSONObject outer = jsonWith("SELECT x AS day FROM (SELECT *, :ts AS x FROM T13129r)", Map.of("ts", ts));
    assertThat(outer.getLong("day")).isEqualTo(MILLIS);
  }

  @Test
  void aDatetimeColumnIsEpochMillisInAProjectionRowWhateverClassHoldsIt() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129d");
    database.command("sql", "CREATE PROPERTY T13129d.ts DATETIME");
    database.transaction(() -> database.newDocument("T13129d").set("ts", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000)).save());

    for (final Class<?> held : List.of(Date.class, Calendar.class, LocalDateTime.class, ZonedDateTime.class, Instant.class)) {
      ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(held);
      final JSONObject record = json("SELECT FROM T13129d");
      assertThat(record.getLong("ts")).as(held.getSimpleName()).isEqualTo(MILLIS);
      assertThat(json("SELECT ts FROM T13129d").get("ts")).as(held.getSimpleName()).isEqualTo(record.get("ts"));
    }
  }

  @Test
  void projectionProvenanceIsComposedAcrossNestedProjections() {
    ((DatabaseInternal) database).getSerializer().setDateImplementation(LocalDateTime.class);
    database.command("sql", "CREATE DOCUMENT TYPE T13129c");
    database.command("sql", "CREATE PROPERTY T13129c.day DATE");
    database.command("sql", "CREATE PROPERTY T13129c.ts DATETIME");
    database.transaction(() -> database.newDocument("T13129c").set("day", LocalDate.of(2026, 1, 2))
        .set("ts", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000)).save());
    final Map<String, Object> params = Map.of("ts", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000));

    // a non-element input row keeps the declared DATE of its column
    assertThat(json("SELECT day FROM (SELECT day FROM T13129c)").getLong("day")).isEqualTo(DAYS);
    // columns copied by * keep the input row's computed marker
    assertThat(jsonWith("SELECT *, 1 AS one FROM (SELECT *, :ts AS day FROM T13129c)", params).getLong("day")).isEqualTo(MILLIS);
    // an alias that has a source column takes that column's type, not the declared type of its own name
    assertThat(json("SELECT day FROM (SELECT *, ts AS day FROM T13129c)").getLong("day")).isEqualTo(MILLIS);
  }

  @Test
  void aProjectionRowWritesMicrosAndNanosDatetimeAsEpochMillisWhileTheRecordRowWritesText() {
    // Pins today's behaviour (issue #13129): a projection row has no per-precision text form for these two types, so it writes the
    // epoch milliseconds a DATETIME gets, and the record row keeps JsonSerializer's text. A later change must be deliberate.
    database.command("sql", "CREATE DOCUMENT TYPE T13129p");
    database.command("sql", "CREATE PROPERTY T13129p.us DATETIME_MICROS");
    database.command("sql", "CREATE PROPERTY T13129p.ns DATETIME_NANOS");
    database.transaction(() -> database.newDocument("T13129p").set("us", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000))
        .set("ns", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000)).save());

    final JSONObject record = json("SELECT FROM T13129p");
    final JSONObject projection = json("SELECT us, ns FROM T13129p");
    assertThat(projection.get("us")).isNotEqualTo(record.get("us"));
    assertThat(projection.get("ns")).isNotEqualTo(record.get("ns"));
  }

  @Test
  void aProjectionRowWritesADateBeforeTheEpochAsNegativeDays() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129b");
    database.command("sql", "CREATE PROPERTY T13129b.day DATE");
    database.command("sql", "CREATE PROPERTY T13129b.ts DATETIME");
    database.transaction(() -> database.newDocument("T13129b").set("day", LocalDate.of(1969, 12, 31))
        .set("ts", LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_000_000)).save());

    final JSONObject record = json("SELECT FROM T13129b");
    final JSONObject projection = json("SELECT day, ts FROM T13129b");
    assertThat(record.getLong("day")).isEqualTo(-1L);
    assertThat(record.getLong("ts")).isEqualTo(-1L);
    assertThat(projection.getLong("day")).isEqualTo(-1L);
    assertThat(projection.getLong("ts")).isEqualTo(-1L);
  }

  @Test
  void aProjectionRowWritesADateAndADateTimeInAListOrAMapAsTheRecordRowDoes() {
    database.command("sql", "CREATE DOCUMENT TYPE T13129c");
    database.command("sql", "CREATE PROPERTY T13129c.days LIST");
    database.command("sql", "CREATE PROPERTY T13129c.m MAP");
    final LocalDate day = LocalDate.of(2026, 1, 2);
    final LocalDateTime ts = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000);
    database.transaction(() -> database.newDocument("T13129c").set("days", List.of(day, ts)).set("m", Map.of("d", day, "t", ts)).save());

    final JSONObject record = json("SELECT FROM T13129c");
    final JSONObject projection = json("SELECT days, m FROM T13129c");
    assertThat(projection.getJSONArray("days").toString()).isEqualTo(record.getJSONArray("days").toString());
    assertThat(projection.getJSONObject("m").toString()).isEqualTo(record.getJSONObject("m").toString());
    assertThat(projection.getJSONObject("m").getLong("d")).isEqualTo(record.getJSONObject("m").getLong("d"));
    assertThat(projection.getJSONObject("m").getLong("t")).isEqualTo(MILLIS);
  }
}
