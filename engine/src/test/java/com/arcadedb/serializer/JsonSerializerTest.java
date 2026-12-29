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
package com.arcadedb.serializer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.CountingImmutableDocument;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DetachedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JsonSerializerTest extends TestHelper {

  private JsonSerializer jsonSerializer;

  @BeforeEach
  void setUp() {
    // Issue #5812: the @props type hint is opt-in (see JsonSerializer#includeTypeHints). Most of the tests
    // below exercise the type-fidelity logic itself, so the flag is turned on here; propsHintOffByDefault()
    // below is what pins the off-by-default behavior a generic HTTP/JSON client relies on.
    jsonSerializer = JsonSerializer.createJsonSerializer().setIncludeTypeHints(true);
  }

  @Test
  void propsHintOffByDefault() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("PropsHintOffByDefaultType");
      database.newDocument("PropsHintOffByDefaultType").save();
    });

    final JsonSerializer defaultSerializer = JsonSerializer.createJsonSerializer();
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM PropsHintOffByDefaultType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = defaultSerializer.serializeResult(database, rs.next());
      // count(*) yields a Long (lossy through JSON), but a JsonSerializer created without
      // setIncludeTypeHints(true) must never emit the @props hint - a generic HTTP/JSON caller never asked
      // to rebuild the exact Java type of a projection column.
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
      assertThat(json.getLong("c")).isEqualTo(1L);
    }
  }

  /**
   * Issue #5863: {@code map2json} used to gate {@code @props} emission on {@code includeMetadata}, so any
   * {@code Document.toJSON(true)} caller - and, via {@code ChangeEvent}, every WebSocket subscriber - got the
   * hint for free on a schemaless property with a lossy-through-JSON type. {@code MutableDocument#toJSON}
   * always builds its own default {@link JsonSerializer}, so this pins the off-by-default behavior at the
   * Document API level, mirroring {@link #propsHintOffByDefault()} for {@code serializeResult}.
   */
  @Test
  void map2jsonPropsHintOffByDefaultForSchemalessLossyProperty() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Issue5863SchemalessType");
      final MutableDocument doc = database.newDocument("Issue5863SchemalessType").set("dynamicLong", 42L).save();

      final JSONObject json = doc.toJSON(true);
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
      assertThat(json.getLong("dynamicLong")).isEqualTo(42L);
      assertThat(json.getString("@type")).isEqualTo("Issue5863SchemalessType");
    });
  }

  @Test
  void serializeDocument() {
    database.transaction(() -> {
      DocumentType type = database.getSchema().createDocumentType("TestType");
      type.createProperty("key1", Type.STRING);
      type.createProperty("key2", Type.INTEGER);

      MutableDocument document = database.newDocument("TestType")
          .set("key1", "value1")
          .set("key2", 123)
          .save();

      String json = jsonSerializer.serializeDocument(document).toString();

      assertThat(JsonPath.<String>read(json, "$.@type")).isEqualTo("TestType");
      assertThat(JsonPath.<String>read(json, "$.key1")).isEqualTo("value1");
      assertThat(JsonPath.<Integer>read(json, "$.key2")).isEqualTo(123);
    });
  }

  @Test
  void serializeVertex() {
    database.transaction(() -> {
      DocumentType type = database.getSchema().createVertexType("TestVertexType");
      type.createProperty("key1", Type.STRING);
      type.createProperty("key2", Type.INTEGER);

      MutableVertex vertex = database.newVertex("TestVertexType")
          .set("key1", "value1")
          .set("key2", 123)
          .save();

      String json = jsonSerializer.serializeDocument(vertex).toString();

      assertThat(JsonPath.<String>read(json, "$.@type")).isEqualTo("TestVertexType");
      assertThat(JsonPath.<String>read(json, "$.key1")).isEqualTo("value1");
      assertThat(JsonPath.<Integer>read(json, "$.key2")).isEqualTo(123);
    });
  }

  @Test
  void serializeEdge() {
    database.transaction(() -> {
      DocumentType vertexType = database.getSchema().createVertexType("TestVertexType");
      DocumentType edgeType = database.getSchema().createEdgeType("TestEdgeType");

      MutableVertex vertex1 = database.newVertex("TestVertexType").save();
      MutableVertex vertex2 = database.newVertex("TestVertexType").save();

      MutableEdge edge = vertex1.newEdge("TestEdgeType", vertex2).save();

      String json = jsonSerializer.serializeDocument(edge).toString();

      assertThat(JsonPath.<String>read(json, "$.@type")).isEqualTo("TestEdgeType");
      assertThat(JsonPath.<String>read(json, "$.@in")).isEqualTo(vertex2.getIdentity().toString());
      assertThat(JsonPath.<String>read(json, "$.@out")).isEqualTo(vertex1.getIdentity().toString());
    });
  }

  @Test
  void expandScalarListDoesNotEmitPropsHint() {
    try (final ResultSet rs = database.query("sql", "SELECT expand([1,2,3,4]) AS test")) {
      int count = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        final JSONObject json = jsonSerializer.serializeResult(database, row);
        assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
        assertThat(json.has("test")).isTrue();
        count++;
      }
      assertThat(count).isEqualTo(4);
    }
  }

  @Test
  void stringExpandDoesNotEmitPropsHint() {
    try (final ResultSet rs = database.query("sql", "SELECT expand(['a','b','c']) AS tag")) {
      int count = 0;
      while (rs.hasNext()) {
        final Result row = rs.next();
        final JSONObject json = jsonSerializer.serializeResult(database, row);
        assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
        assertThat(json.has("tag")).isTrue();
        count++;
      }
      assertThat(count).isEqualTo(3);
    }
  }

  @Test
  void scalarProjectionDoesNotEmitPropsHintForJsonFaithfulTypes() {
    try (final ResultSet rs = database.query("sql", "SELECT 1 AS i, 'x' AS s, true AS b")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
      assertThat(json.getInt("i")).isEqualTo(1);
      assertThat(json.getString("s")).isEqualTo("x");
      assertThat(json.getBoolean("b")).isTrue();
    }
  }

  @Test
  void doublePropertyDoesNotEmitPropsHint() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("DoubleType");
      type.createProperty("d", Type.DOUBLE);
      database.newDocument("DoubleType").set("d", 2.5d).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT d FROM DoubleType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isFalse();
    }
  }

  @Test
  void floatProjectionStillEmitsPropsHint() {
    // 2.5F asks the SQL parser for a FLOAT (a suffix-less 2.5 is a DOUBLE since issue #7609); FLOAT is lossy through
    // JSON (deserializes to Double), so the hint must stay.
    try (final ResultSet rs = database.query("sql", "SELECT 2.5F AS f")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isTrue();
      assertThat(json.getString(Property.PROPERTY_TYPES_PROPERTY)).contains("f:" + Type.FLOAT.getId());
    }
  }

  @Test
  void floatSchemaPropertyStillEmitsPropsHint() {
    // Schema-backed FLOAT, independent of how the SQL parser types a decimal literal.
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("FloatType");
      type.createProperty("f", Type.FLOAT);
      database.newDocument("FloatType").set("f", 2.5f).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT f FROM FloatType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isTrue();
      assertThat(json.getString(Property.PROPERTY_TYPES_PROPERTY)).contains("f:" + Type.FLOAT.getId());
    }
  }

  @Test
  void mixedFaithfulAndLossyColumnsEmitHintOnlyForLossy() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("MixedType");
      for (int i = 0; i < 2; i++)
        database.newDocument("MixedType").save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT 1 AS i, count(*) AS c FROM MixedType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      // i is an Integer (JSON-faithful) so it is absent from the hint; c is a Long (lossy) so it stays.
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isTrue();
      final String hint = json.getString(Property.PROPERTY_TYPES_PROPERTY);
      assertThat(hint).contains("c:" + Type.LONG.getId());
      assertThat(hint).doesNotContain("i:");
    }
  }

  @Test
  void countStarStillEmitsPropsHintForLong() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("CountType");
      for (int i = 0; i < 3; i++)
        database.newDocument("CountType").save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM CountType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
      // count(*) yields a Long, which JSON cannot round-trip (collapses to Integer), so the hint stays.
      assertThat(json.has(Property.PROPERTY_TYPES_PROPERTY)).isTrue();
      assertThat(json.getString(Property.PROPERTY_TYPES_PROPERTY)).contains("c:" + Type.LONG.getId());
    }
  }

  /**
   * Issue #4601: a DATE property must be serialized to JSON as epoch DAYS (the encoding the server
   * decodes), not epoch milliseconds. Otherwise a java.util.Date written through the remote client is
   * read back by the server as a huge out-of-range day count and silently dropped to null.
   */
  @Test
  void dateTypeSerializedAsEpochDays() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("DateJsonType");
      type.createProperty("d", Type.DATE);
    });

    final LocalDate localDate = LocalDate.of(2026, 6, 12);
    final long expectedDays = localDate.toEpochDay();
    final Date javaDate = Date.from(localDate.atStartOfDay(ZoneOffset.UTC).toInstant());

    database.transaction(() -> {
      // A java.util.Date assigned to a DATE property (mirrors the remote client path).
      final MutableDocument doc = database.newDocument("DateJsonType").set("d", javaDate);
      assertThat(doc.toJSON(false).getLong("d")).isEqualTo(expectedDays);

      // A LocalDate assigned to a DATE property must encode the same way.
      final MutableDocument doc2 = database.newDocument("DateJsonType").set("d", localDate);
      assertThat(doc2.toJSON(false).getLong("d")).isEqualTo(expectedDays);
    });
  }

  /**
   * A DATETIME property must survive JSON serialization when the database is configured with
   * `arcadedb.dateTimeImplementation` = java.time.Instant. An Instant carries no date fields, so
   * formatting it with the schema-wide pattern (`yyyy-MM-dd HH:mm:ss`) fails unless the formatter
   * is anchored to a time zone. Without that anchor every HTTP/remote read of a DATETIME column
   * blows up with UnsupportedTemporalTypeException.
   */
  @Test
  void datetimeSerializedWithInstantImplementation() throws Exception {
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    final Object previous = serializer.getDateTimeImplementation();
    try {
      serializer.setDateTimeImplementation(Instant.class);

      database.transaction(() -> {
        final DocumentType type = database.getSchema().createDocumentType("InstantJsonType");
        type.createProperty("dtSecond", Type.DATETIME_SECOND);
        type.createProperty("dt", Type.DATETIME);
        type.createProperty("dtMicros", Type.DATETIME_MICROS);
      });

      final LocalDateTime when = LocalDateTime.of(2026, 7, 29, 12, 33, 44, 215_000_000);
      final Instant instant = when.toInstant(ZoneOffset.UTC);

      database.transaction(() -> {
        final MutableDocument doc = database.newDocument("InstantJsonType")
            .set("dtSecond", instant)
            .set("dt", instant)
            .set("dtMicros", instant)
            .save();

        doc.reload();
        // The reloaded values come back as Instant, the shape the JSON layer has to cope with.
        assertThat(doc.get("dt")).isInstanceOf(Instant.class);

        final JSONObject json = jsonSerializer.serializeDocument(doc);
        assertThat(json.getString("dtSecond")).isEqualTo("2026-07-29 12:33:44");
        assertThat(json.getString("dt")).isEqualTo("2026-07-29 12:33:44.215");
        assertThat(json.getString("dtMicros")).isEqualTo("2026-07-29 12:33:44.215000");
      });

      // The same values read back through a query must serialize identically.
      try (final ResultSet rs = database.query("sql", "select from InstantJsonType")) {
        final JSONObject json = jsonSerializer.serializeResult(database, rs.next());
        assertThat(json.getString("dt")).isEqualTo("2026-07-29 12:33:44.215");
      }
    } finally {
      serializer.setDateTimeImplementation(previous);
    }
  }

  /**
   * Issue #7610: {@code serializeResult()} formatted every {@code java.util.Date} value with the
   * schema's DATE-only pattern, because {@code JSONObject} dispatches on Java class alone and
   * {@code java.util.Date} backs both a genuine DATE column and a DATETIME column configured with
   * {@code arcadedb.dateTimeImplementation} = java.util.Date - a real, supported configuration, not a
   * hypothetical one. A DATETIME column in that configuration lost its time of day over HTTP query
   * results before this fix.
   */
  @Test
  void dateTimeImplementationAsJavaUtilDateKeepsTimeComponent() {
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    final Object previous = serializer.getDateTimeImplementation();
    try {
      serializer.setDateTimeImplementation(Date.class);

      database.transaction(() -> {
        final DocumentType type = database.getSchema().createDocumentType("DateTimeAsDateType");
        type.createProperty("dt", Type.DATETIME);
        // A non-zero millisecond component: Type.DATETIME's declared precision is MILLIS, and a
        // java.util.Date can carry exactly that - this must survive, not be truncated by a
        // seconds-only schema pattern (issue #7610 code-review follow-up).
        database.newDocument("DateTimeAsDateType").set("dt", LocalDateTime.of(2026, 6, 12, 15, 30, 0, 250_000_000)).save();
      });

      // SELECT FROM (not a column list) keeps the result an element, so serializeResult() resolves
      // the property's schema type - the case the fix's DATE-vs-DATETIME distinction depends on.
      try (final ResultSet rs = database.query("sql", "SELECT FROM DateTimeAsDateType")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        final Object dt = row.getProperty("dt");
        assertThat(dt).isInstanceOf(Date.class);

        final JSONObject json = new JsonSerializer(database).serializeResult(database, row);
        assertThat(json.getString("dt")).isEqualTo("2026-06-12 15:30:00.250");
      }
    } finally {
      serializer.setDateTimeImplementation(previous);
    }
  }

  /**
   * Companion to {@link #dateTimeImplementationAsJavaUtilDateKeepsTimeComponent()}: a genuine DATE
   * column (default {@code arcadedb.dateImplementation} = java.time.LocalDate) must keep its
   * date-only formatting through {@code serializeResult()} - only a {@code java.util.Date} that does
   * NOT back a DATE-typed property gained the time component in the fix above.
   */
  @Test
  void plainDateColumnStaysDateOnlyInSerializeResult() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("PlainDateType");
      type.createProperty("d", Type.DATE);
      database.newDocument("PlainDateType").set("d", LocalDate.of(2026, 6, 12)).save();
    });

    try (final ResultSet rs = database.query("sql", "SELECT FROM PlainDateType")) {
      assertThat(rs.hasNext()).isTrue();
      final JSONObject json = new JsonSerializer(database).serializeResult(database, rs.next());
      assertThat(json.getString("d")).isEqualTo("2026-06-12");
    }
  }

  /**
   * Issue #11738: a row backed by a stored record was serialized one property at a time, and every
   * {@code ImmutableDocument.get(name)} walks the record header from its first byte until it meets the name, so a record
   * of P properties cost P walks: 3.5 ms per row at 1600 properties over HTTP. The guarantee is the number of passes:
   * serializing the whole row reads the record twice (the names, then the values), whatever its size, and every property still
   * comes out with its value.
   */
  @Test
  void aRowBackedByARecordIsSerializedWithoutReadingTheRecordOncePerProperty() {
    final int properties = 40;
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      database.getSchema().createDocumentType("WideRow");
      final MutableDocument doc = database.newDocument("WideRow");
      for (int i = 0; i < properties; i++)
        doc.set("p" + i, "value-" + i);
      doc.set("n", 7).set("list", List.of(1, 2, 3)).set("nothing", null);
      rid[0] = doc.save().getIdentity();
    });

    database.transaction(() -> {
      final CountingImmutableDocument document = new CountingImmutableDocument(database, database.getSchema().getType("WideRow"), rid[0]);

      final JSONObject json = jsonSerializer.serializeResult(database, new ResultInternal(document));

      assertThat(document.propertyReads()).as("reads by name, each a walk over the record header").isZero();
      assertThat(document.headerWalks()).as("one pass over the record header: the values of an undamaged record are its names too (issue #12979)")
          .isEqualTo(1);
      for (int i = 0; i < properties; i++)
        assertThat(json.getString("p" + i)).isEqualTo("value-" + i);
      assertThat(json.getInt("n")).isEqualTo(7);
      assertThat(json.getJSONArray("list").length()).isEqualTo(3);
      assertThat(json.has("nothing")).isTrue();
      assertThat(json.getString("@rid")).isEqualTo(rid[0].toString());
    });
  }

  /*
   * Issue #11958: {@link JsonSerializer#serializeValue(com.arcadedb.database.Database, Object)} renders a record or a map as the HTTP
   * API renders the same row, and the HTTP rendering itself is pinned here so that the shared serializer's output stays as it was.
   */
  private static final String SELECT = "SELECT @this AS rec, {'da': da, 'dt': dt, 'dtn': dtn, 'zdt': zdt} AS m, "
      + "da, dt, dtn, zdt FROM T11958";

  private void createTemporalRecord() {
    database.command("sql", "CREATE VERTEX TYPE T11958");
    database.command("sql", "CREATE PROPERTY T11958.da DATE");
    database.command("sql", "CREATE PROPERTY T11958.dt DATETIME");
    database.command("sql", "CREATE PROPERTY T11958.dtn DATETIME_NANOS");
    database.command("sql", "CREATE PROPERTY T11958.zdt ZONED_DATETIME");
    database.transaction(() -> database.command("sql", "INSERT INTO T11958 SET da = '2024-02-29', dt = '2024-02-29 13:14:15.123', "
        + "dtn = '2024-02-29 13:14:15.123456789', zdt = '2024-03-10T03:30-04:00[America/New_York]'"));
  }

  // Regression: #11958
  @Test
  void httpRowRenderingIsUnchanged() {
    createTemporalRecord();
    final JSONObject row = httpRow();
    assertTemporals(row);
    assertTemporals(row.getJSONObject("rec"));
    assertTemporals(row.getJSONObject("m"));
  }

  // Regression: #11958
  @Test
  void serializeValueMatchesTheHttpRow() {
    createTemporalRecord();
    final JSONObject row = httpRow();
    try (final ResultSet rs = database.query("sql", SELECT)) {
      final Result result = rs.next();
      final JsonSerializer serializer = JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false)
          .setUseCollectionSize(false).setUseCollectionSizeForEdges(false);
      final Object map = result.getProperty("m");
      assertThat(serializer.serializeValue(database, map).toString()).isEqualTo(row.getJSONObject("m").toString());
      // a map no database owns falls back to the default patterns, which this database keeps
      assertThat(serializer.serializeValue(null, map).toString()).isEqualTo(row.getJSONObject("m").toString());
      assertTemporals((JSONObject) serializer.serializeValue(database, result.getProperty("rec")));
      assertTemporals((JSONObject) serializer.serializeValue(null, Map.of("nested", map)));
    }
  }

  // Regression: #11958
  /**
   * A detached copy has no database (a record the engine hands out of a transaction, such as the before-image of a DELETE on a type
   * with EXTERNAL properties). Rendering it alone, in a list or in a map must not dereference that missing database: the type it
   * carries still tells each property's precision, and the configured default patterns stand in for the schema's.
   */
  @Test
  void aDetachedRecordHasNoDatabaseAndIsStillRendered() {
    createTemporalRecord();
    final DetachedDocument detached;
    try (final ResultSet rs = database.query("sql", "SELECT FROM T11958")) {
      detached = rs.next().getElement().orElseThrow().detach();
    }
    assertThat(detached.getDatabase()).isNull();

    final JsonSerializer serializer = JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false).setUseCollectionSize(false)
        .setUseCollectionSizeForEdges(false);
    final JSONObject alone = (JSONObject) serializer.serializeValue(null, detached);
    assertTemporals(alone);
    assertThat(alone.getString("@type")).isEqualTo("T11958");
    assertThat(alone.getString("@cat")).isEqualTo("v");

    assertTemporals(((JSONArray) serializer.serializeValue(database, List.of(detached))).getJSONObject(0));
    assertTemporals(((JSONObject) serializer.serializeValue(database, Map.of("nested", detached))).getJSONObject("nested"));
  }

  private JSONObject httpRow() {
    try (final ResultSet rs = database.query("sql", SELECT)) {
      return JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false).setUseCollectionSize(false)
          .setUseCollectionSizeForEdges(false).serializeResult(database, rs.next());
    }
  }

  private static void assertTemporals(final JSONObject json) {
    final JSONObject values = json.has("nested") ? json.getJSONObject("nested") : json;
    assertThat(values.get("da")).isEqualTo("2024-02-29");
    assertThat(values.get("dt")).isEqualTo("2024-02-29 13:14:15.123");
    assertThat(values.get("dtn")).isEqualTo("2024-02-29 13:14:15.123456789");
    assertThat(values.get("zdt")).isEqualTo("2024-03-10T03:30-04:00[America/New_York]");
  }
}
