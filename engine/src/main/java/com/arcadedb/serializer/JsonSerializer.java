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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DetachedDocument;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.IterableGraph;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.facet.FacetBucket;
import com.arcadedb.query.facet.FacetResult;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.facet.FacetStats;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.utility.DateUtils;
import com.google.gson.JsonElement;

import java.lang.reflect.Array;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Calendar;
import java.util.Date;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.IN_PROPERTY;
import static com.arcadedb.schema.Property.OUT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

public class JsonSerializer {
  // Types JSON round-trips to the same Java type (decimals -> Double, 32-bit-signed-range integers -> Integer), so
  // the per-column @props hint is omitted for them; lossy types (LONG, FLOAT, SHORT, BYTE, DECIMAL, temporals, ...) keep it.
  private static final Set<Type> JSON_ROUND_TRIP_FAITHFUL_TYPES = EnumSet.of(Type.BOOLEAN, Type.INTEGER, Type.DOUBLE,
      Type.STRING);
  // The compiled default, not the runtime value of the setting: only this exact shape is read back with a fraction it does not
  // spell, by the built-in SQL-timestamp fallback of DateUtils (issue #14883)
  private static final String    DEFAULT_DATE_TIME_FORMAT = (String) GlobalConfiguration.DATE_TIME_FORMAT.getDefValue();

  private boolean  useCollectionSize         = false;
  private boolean  includeVertexEdges        = true;
  private boolean  useVertexEdgeSize         = true;
  private boolean  useCollectionSizeForEdges = true;
  // Issue #5812: off by default. The @props type hint only matters to a consumer that must rebuild the exact
  // Java type of a non-element (projection/aggregate) column - today that is the RemoteDatabase Java driver,
  // which turns this on explicitly for its own requests. A generic HTTP/JSON client (curl, Postman, another
  // language) never asked for it and should get plain JSON back.
  private boolean  includeTypeHints          = false;
  private Database database;

  /**
   * The documents whose JSON is being written on this thread, outermost first (issue #11850). A property can hold the record
   * object it belongs to ({@code SET x = @this}, openCypher {@code SET n.z = n}): what is stored is a link, but until the record
   * is read back the value is the object itself, and expanding it inside itself never ends. A document met again inside its
   * own JSON is written as its RID instead, which is what a stored link reads back as. Shared by every serializer instance,
   * because a nested document's {@code toJSON()} builds a serializer of its own.
   */
  private static final ThreadLocal<ArrayList<Document>> DOCUMENTS_BEING_WRITTEN = ThreadLocal.withInitial(() -> new ArrayList<>(4));

  JsonSerializer() {
  }

  /**
   * True if the document (the same object, or another object of the same record) is already being written further up on this
   * thread: its JSON would contain itself.
   */
  static boolean isBeingWritten(final Document document) {
    final ArrayList<Document> stack = DOCUMENTS_BEING_WRITTEN.get();
    if (stack.isEmpty())
      return false;
    final RID rid = document.getIdentity();
    for (int i = stack.size() - 1; i > -1; --i) {
      final Document written = stack.get(i);
      if (written == document || (rid != null && rid.equals(written.getIdentity()) && sameDatabase(written, document)))
        return true;
    }
    return false;
  }

  /** RID equality ignores the database: two records are the same one only if they also belong to the same database. */
  private static boolean sameDatabase(final Document a, final Document b) {
    final Database dbA = a.getDatabase();
    final Database dbB = b.getDatabase();
    if (dbA == dbB)
      return true;
    return dbA != null && dbB != null && dbA.getDatabasePath().equals(dbB.getDatabasePath());
  }

  /** Marks the document as being written; every call is paired with {@link #endWriting()} in a finally. */
  static void beginWriting(final Document document) {
    DOCUMENTS_BEING_WRITTEN.get().add(document);
  }

  static void endWriting() {
    final ArrayList<Document> stack = DOCUMENTS_BEING_WRITTEN.get();
    stack.removeLast();
  }

  /**
   * The JSON of a document met inside another value, through {@link Document#toJSON(boolean)}: its RID text instead (null for a
   * record with no identity yet) when the document is already being written further up on this thread (issue #11850). For the
   * writers that expand a nested document on their own, as {@link JSONObject} does.
   */
  public static Object nestedDocumentToJSON(final Document document, final boolean includeMetadata) {
    if (isBeingWritten(document))
      return referenceTo(document);
    beginWriting(document);
    try {
      return document.toJSON(includeMetadata);
    } finally {
      endWriting();
    }
  }

  /** What a document met again inside its own JSON is written as: its RID, or null for a record with no identity yet. */
  static String referenceTo(final Document document) {
    final RID rid = document.getIdentity();
    return rid != null ? rid.toString() : null;
  }

  public JsonSerializer(final Database database) {
    this.database = database;
  }

  public static JsonSerializer createJsonSerializer() {
    return new JsonSerializer();
  }

  public JSONObject serializeDocument(final Document document) {
    return writeDocument(document, null);
  }

  /** {@link #serializeDocument(Document)}, counted against {@code budget} while it is built, which may stop it. */
  public JSONObject serializeDocument(final Document document, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.beginRow();
    final JSONObject json = writeDocument(document, budget);
    if (budget != null)
      budget.end();
    return json;
  }

  private JSONObject writeDocument(final Document document, final JsonEncodingBudget budget) {
    beginWriting(document);
    try {
      return serializeDocumentContent(document, budget);
    } finally {
      endWriting();
    }
  }

  /** A document inside another value: its JSON, or its RID when it is already being written further up (issue #11850). */
  private Object serializeNestedDocument(final Document document, final JsonEncodingBudget budget) {
    if (isBeingWritten(document)) {
      final String reference = referenceTo(document);
      return reference != null ? reference : JSONObject.NULL;
    }
    return writeDocument(document, budget);
  }

  private JSONObject serializeDocumentContent(final Document document, final JsonEncodingBudget budget) {
    // null for a detached copy: its type still says each property's precision, and the configured patterns stand in for the schema's
    final Database database = document.getDatabase();
    final String schemaDateTimeFormat = dateTimeFormatOf(database);
    final String schemaDateFormat = dateFormatOf(database);
    // THE DATE SLOT CARRIES THE DATE PATTERN, as it does in serializeResult below. It used to carry the DATE-TIME
    // one, so the same column rendered differently through GET /document/{db}/{rid} than through a query - a
    // genuine DATE reaching this dispatch picked up a spurious 00:00:00 (issue #7638). What makes the change safe
    // is the loop below now routing EVERY value through formatTemporalForPrecision, declared property or not, so a
    // java.util.Date that is not on a DATE column is formatted there with the date-time pattern and never reaches
    // this slot at all - the distinction #7610 established, which the unconditional date-time slot was standing in
    // for here.
    final JSONObject object = new JSONObject().setDateFormat(schemaDateFormat)
        .setDateTimeFormat(schemaDateTimeFormat);

    if (document.getIdentity() != null)
      object.put(RID_PROPERTY, document.getIdentity().toString());
    final String typeName = document.getTypeName();
    if (typeName != null)
      object.put(TYPE_PROPERTY, typeName);

    if (budget != null) {
      // the object itself, then what a record carries besides its properties
      budget.value(document);
      budget.openRecord();
      countRecordMembers(document, budget);
    }

    final DocumentType type = document.getType();
    final Map<String, Object> documentAsMap = document.toMap();
    final StringBuilder linkedTypes = includeTypeHints && isLinked(document) ? new StringBuilder() : null;
    for (final Map.Entry<String, Object> documentEntry : documentAsMap.entrySet()) {
      final String p = documentEntry.getKey();
      if (budget != null)
        budget.member(p);
      // Issue #7778: same dispatch as serializeResult(), so both paths render a property identically
      Object value = serializeObject(database, documentEntry.getValue(), budget);

      // Issue #4149: format temporals with the column's declared precision so DATETIME_MICROS /
      // DATETIME_NANOS / DATETIME_SECOND don't all collapse onto the schema-wide format string. Called for an
      // undeclared property too (with a null type, exactly as serializeResult does), so a java.util.Date always
      // gets the explicit DATE-vs-DATETIME decision rather than JSONObject's class-only dispatch (issue #7638).
      //
      // THE UNDECLARED CASE IS A DELIBERATE WIDENING, not a side effect. A java.util.Date on a schemaless property
      // used to skip this call and reach JSONObject's Date branch, which renders in the JVM's DEFAULT zone; it is
      // now formatted UTC-anchored like every other Date in the engine. That is what serializeResult() has done
      // for the same value since #7610, and what the write side does - Type#convertToDate anchors its
      // LocalDateTime-to-Date conversion to UTC - so the old answer was the outlier: the same document read back
      // through GET /document/{db}/{rid} and through a query disagreed, and the document one moved with the
      // machine's time zone. Pinned by JsonTemporalSerializationTest.DateColumnPrecision#anUndeclaredDatePropertyIsAlsoUtcAnchored.
      final Type propertyType = declaredType(type, p);
      value = formatTemporalForPrecision(value, propertyType, schemaDateTimeFormat, schemaDateFormat);
      if (linkedTypes != null)
        appendLinkedTypeHint(linkedTypes, p, propertyType, declaredElementType(type, p), documentEntry.getValue());

      object.put(p, value);
    }

    setMetadata(document, object, budget);
    if (linkedTypes != null && !linkedTypes.isEmpty())
      object.put(Property.PROPERTY_TYPES_PROPERTY, linkedTypes.toString());

    if (budget != null)
      budget.closeRecord();

    return object;
  }

  /** Whether the record is of a linked database (issue #15819), whose schema the client does not have: its values need a hint each. */
  private static boolean isLinked(final Document document) {
    final RID identity = document.getIdentity();
    return identity != null && RID.linkOf(identity.getBucketId()) > 0;
  }

  /** The hint of a property of such a record: its declared type, or the one of the value, unless JSON gives the value back as it is. */
  private static void appendLinkedTypeHint(final StringBuilder hints, final String propertyName, final Type declared,
      final Type declaredElement, final Object value) {
    if (value == null)
      return;
    // a Set or any other Collection goes out as a JSON array, and getTypeByClass answers null for it
    final Type type = declared != null ? declared : value instanceof Collection<?> ? Type.LIST : Type.getTypeByClass(value.getClass());
    if (type == Type.LINK && value instanceof Document)
      // WRITTEN AS AN OBJECT, NOT AS A RID: SEE carriesLinks()
      return;
    if (type != null && (!JSON_ROUND_TRIP_FAITHFUL_TYPES.contains(type) || isNonFiniteDouble(value)))
      appendTypeHint(hints, propertyName, type, declaredElement, value);
  }

  /** The type the schema declares for the items of a LIST or MAP property, null when it says nothing of them or names an embedded type. */
  private static Type declaredElementType(final DocumentType type, final String propertyName) {
    final Property property = type != null ? type.getPolymorphicPropertyIfExists(propertyName) : null;
    return property != null && property.getOfType() != null ? Type.getTypeByName(property.getOfType()) : null;
  }

  public JSONObject serializeResult(final Database database, final Result result) {
    return writeResult(database, result, null);
  }

  /**
   * {@link #serializeResult(Database, Result)}, counted against {@code budget} while it is built, which may stop it.
   */
  public JSONObject serializeResult(final Database database, final Result result, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.beginRow();
    final JSONObject json = writeResult(database, result, budget);
    if (budget != null)
      budget.end();
    return json;
  }

  private JSONObject writeResult(final Database database, final Result result, final JsonEncodingBudget budget) {
    final String schemaDateTimeFormat = dateTimeFormatOf(database);
    final String schemaDateFormat = dateFormatOf(database);
    final JSONObject object = new JSONObject().setDateFormat(schemaDateFormat)
        .setDateTimeFormat(schemaDateTimeFormat);

    if (budget != null) {
      // the row object itself: a row of a record with no properties takes heap too
      budget.value(result);
      budget.openRecord();
    }

    DocumentType type = null;
    boolean linked = false;
    if (result.isElement()) {
      final Document document = result.toElement();
      if (document.getIdentity() != null)
        object.put(RID_PROPERTY, document.getIdentity().toString());
      final String typeName = document.getTypeName();
      if (typeName != null)
        object.put(TYPE_PROPERTY, typeName);

      setMetadata(document, object, budget);
      if (budget != null)
        countRecordMembers(document, budget);

      type = document.getType();
      linked = includeTypeHints && isLinked(document);

      if (result.getMetadata("_projectionName") != null) {
        final StringBuilder projectionTypes = includeTypeHints ? new StringBuilder() : null;
        for (final Map.Entry<String, Object> entry : document.toMap().entrySet()) {
          if (budget != null)
            budget.member(entry.getKey());
          // Issue #4149: keep precision-aware formatting on the projection branch too.
          Object projValue = serializeObject(database, entry.getValue(), budget);
          // Undeclared properties go through it too (null type = the value's own precision), as in serializeDocument (#9005).
          final Type propertyType = declaredType(type, entry.getKey());
          // Issue #11016: same rule as an element row below - a property the schema does not declare and whose value is
          // non-finite needs a hint, or the client reads the marker string back as a String. Issue #12195: so does a link, or a
          // list or map of links, which the client reads back as its "#12:0" text. Issue #12598: and so does a LIST or MAP
          // declared with no element type
          if (linked)
            appendLinkedTypeHint(projectionTypes, entry.getKey(), propertyType, declaredElementType(type, entry.getKey()), entry.getValue());
          else if (projectionTypes != null && schemaSaysNothingOfTheItems(type, entry.getKey(), propertyType)
              && (carriesNonFinite(entry.getValue()) || carriesLinks(entry.getValue()))) {
            // a Set or any other Collection goes out as a JSON array, and getTypeByClass answers null for it
            final Type hintType = entry.getValue() instanceof Collection<?> ? Type.LIST : Type.getTypeByClass(entry.getValue().getClass());
            if (hintType != null)
              appendTypeHint(projectionTypes, entry.getKey(), hintType, entry.getValue());
          }
          projValue = formatTemporalForPrecision(projValue, propertyType, schemaDateTimeFormat, schemaDateFormat);
          object.put(entry.getKey(), projValue);
        }
        if (projectionTypes != null && !projectionTypes.isEmpty())
          object.put(Property.PROPERTY_TYPES_PROPERTY, projectionTypes.toString());
        if (budget != null)
          budget.closeRecord();
        return object;
      }
    }

    final StringBuilder propertyTypes = includeTypeHints ? new StringBuilder() : null;

    // ONE PASS OVER THE RECORD BEHIND THE ROW, NOT ONE PER PROPERTY (issue #11738)
    for (final Map.Entry<String, Object> property : ResultInternal.propertiesOf(result).entrySet()) {
      final String propertyName = property.getKey();
      Object value = property.getValue();

      // Property type from the document's schema only - issue #4149: getTypeByClass(LocalDateTime)
      // collapses every datetime variant onto DATETIME (millis), so the schema lookup is the
      // only reliable source for column-precision-aware formatting.
      //
      // Issue #7638: a column-list projection (SELECT d FROM T) produces a NON-element result, so `type` is null
      // here and every property used to be formatted with no schema type at all - which is only harmless while
      // the value's Java class says what the column was. A java.util.Date does not: it backs a DATE column under
      // arcadedb.dateImplementation=java.util.Date and a DATETIME one just as well, so a genuine DATE came out
      // with a spurious 00:00:00. Result.getPropertyType() answers for exactly that case, from the type the
      // projection recorded for the column it read.
      // THE ROW IS THE ONLY SOURCE ASKED. getPropertyType() already falls back to the backing record's schema
      // when the projection has nothing to say about the name, so adding a second fallback here would undo the
      // one case the first exists for: SELECT *, <expression> AS d keeps the element AND publishes a computed
      // value under a name the element also has, and the row answers null ON PURPOSE for it. Falling back to
      // type.getProperty(d) on that null handed the computed value the COLUMN's type back - a DATE verdict that
      // strips the time component off a computed timestamp, and a wrong @props hint (issue #7638).
      final Type schemaPropertyType = result.getPropertyType(propertyName);

      if (linked)
        appendLinkedTypeHint(propertyTypes, propertyName, schemaPropertyType,
            schemaPropertyType != null ? declaredElementType(type, propertyName) : null, value);
      else if (includeTypeHints) {
        final Type propertyType;
        if (schemaPropertyType != null)
          propertyType = schemaPropertyType;
        else if (value != null)
          propertyType = Type.getTypeByClass(value.getClass());
        else
          propertyType = null;

        // Issue #10899: a non-finite DOUBLE is NOT faithful - it goes out as a NonFiniteNumbers marker string, which a
        // client with no hint for the column would hand back as that String instead of the number.
        // Issue #10905: an ELEMENT row takes its types from the schema on the client, so it carries a hint only for a
        // property the schema does not declare AND whose value (or collection elements) is non-finite: nothing else
        // tells the client the marker string stands for a number. Issue #12195: the same holds for a LINK, or a list or
        // map of links, which goes out as its "#12:0" text and was read back by the remote client as a String. Issue #12598:
        // a LIST or MAP the schema declares with no element type says no more about its items than no declaration does.
        // Every other element row keeps its shape.
        final boolean hintElementRow = type != null && schemaSaysNothingOfTheItems(type, propertyName, schemaPropertyType)
            && (carriesNonFinite(value) || carriesLinks(value));
        final boolean hint = propertyType != null && (type == null ?
            (!JSON_ROUND_TRIP_FAITHFUL_TYPES.contains(propertyType) || isNonFiniteDouble(value)) :
            hintElementRow);
        if (hint)
          appendTypeHint(propertyTypes, propertyName, propertyType, value);
      }

      if (budget != null)
        budget.member(propertyName);
      value = serializeObject(database, value, budget);

      // Issue #4149: format temporals with the column's declared precision so DATETIME_MICROS /
      // DATETIME_NANOS / DATETIME_SECOND keep their fractional digits even when the schema-wide
      // dateTimeFormat would truncate them. Falls back to data-driven precision (the value's
      // nanos field) when no schema type is available, e.g. for SELECT projection results.
      value = formatTemporalForPrecision(value, schemaPropertyType, schemaDateTimeFormat, schemaDateFormat);

      object.put(propertyName, value);
    }

    // Issue #4267: emit per-column type hints for synthetic (non-element) result rows so HTTP
    // clients can restore the original Java type (e.g. count(*) is a long; JSON would otherwise
    // collapse it to Integer when it fits). Element rows already carry their type via @type and
    // the schema, so they get @props only for a property the schema does not declare whose value is non-finite
    // (issue #10905); every other element row keeps its shape.
    // Issue #5812: gated behind includeTypeHints (off by default) - see the field javadoc.
    if (propertyTypes != null && !propertyTypes.isEmpty())
      object.put(Property.PROPERTY_TYPES_PROPERTY, propertyTypes.toString());

    if (budget != null)
      budget.closeRecord();

    return object;
  }

  /** The members written for a record besides its properties: {@code @rid}, {@code @type}, {@code @cat} and, for an edge or a vertex, {@code @in} and {@code @out}. */
  private static void countRecordMembers(final Document document, final JsonEncodingBudget budget) {
    budget.member(RID_PROPERTY);
    budget.value(document.getIdentity());
    budget.member(TYPE_PROPERTY);
    budget.value(document.getTypeName());
    budget.member(CAT_PROPERTY);
    budget.value(CAT_PROPERTY);
    if (document instanceof Vertex || document instanceof Edge) {
      budget.member(IN_PROPERTY);
      budget.value(null);
      budget.member(OUT_PROPERTY);
      budget.value(null);
    }
  }

  private static void appendTypeHint(final StringBuilder propertyTypes, final String propertyName, final Type propertyType,
      final Object value) {
    appendTypeHint(propertyTypes, propertyName, propertyType, null, value);
  }

  private static void appendTypeHint(final StringBuilder propertyTypes, final String propertyName, final Type propertyType,
      final Type declaredElementType, final Object value) {
    if (!propertyTypes.isEmpty())
      propertyTypes.append(",");
    propertyTypes.append(propertyName).append(":").append(propertyType.getId());

    // Issue #4849: a LIST/MAP column only carries a container hint, so temporal items would reach
    // the remote client as raw epoch-millis Numbers with no metadata to coerce them back to the
    // configured Java temporal type (the client returned List<Long>/Map<String,Long> instead of
    // List<LocalDateTime>/Map<String,LocalDateTime>). When the items share a temporal type, append
    // the element-type id in parentheses (e.g. "dates:9(6)") so the client can rebuild each item
    // as the configured temporal implementation.
    final Collection<?> elements;
    if (propertyType == Type.LIST && value instanceof Collection<?> collection)
      elements = collection;
    else if (propertyType == Type.MAP && value instanceof Map<?, ?> map)
      elements = map.values();
    else
      elements = null;
    if (elements != null) {
      Type elementType = declaredElementType;
      if (elementType == null)
        elementType = detectHomogeneousTemporalElementType(elements);
      if (elementType == null)
        elementType = detectNonFiniteFloatingElementType(elements);
      if (elementType == null)
        elementType = detectHomogeneousLinkElementType(elements);
      if (elementType != null)
        propertyTypes.append('(').append(elementType.getId()).append(')');
    }
  }

  /**
   * Converts a map to a JSON object with optional type information and property filtering.
   * This method was moved from the deprecated JSONSerializer class.
   */
  public JSONObject map2json(final Map<String, Object> map, final DocumentType type, final boolean includeMetadata,
                             final String... includeProperties) {
    final JSONObject json = new JSONObject();

    final Set<String> includePropertiesSet;
    if (includeProperties.length > 0)
      includePropertiesSet = new HashSet<>(Arrays.asList(includeProperties));
    else
      includePropertiesSet = null;

    final StringBuilder propertyTypes = includeTypeHints ? new StringBuilder() : null;

    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final String propertyName = entry.getKey();

      if (includePropertiesSet != null && !includePropertiesSet.contains(propertyName))
        continue;

      Object value = entry.getValue();

      // The declaration may sit on a supertype (issue #10865): a java.util.Date for an inherited DATE fell through to
      // getTypeByClass, which answers DATETIME, and was sent as epoch milliseconds the server reads as epoch days
      Type propertyType = declaredType(type, propertyName);
      if (propertyType == null && value != null)
        propertyType = Type.getTypeByClass(value.getClass());

      // Issue #5863: @props emission is gated by includeTypeHints (off by default), decoupled from
      // includeMetadata - which keeps meaning "include @rid/@type/@cat/@in/@out" only. Unlike serializeResult
      // (which omits JSON-faithful types), this opt-in path is exhaustive by design when enabled.
      if (includeTypeHints && propertyType != null) {
        if (!propertyTypes.isEmpty())
          propertyTypes.append(",");
        propertyTypes.append(propertyName).append(":").append(propertyType.getId());
      }

      value = convertToJSONType(value, propertyType);

      if (value instanceof Number number && !Double.isFinite(number.doubleValue())) {
        LogManager.instance()
            .log(this, Level.SEVERE, """
                    Found non finite number in map with key '%s', ignore this entry in the \
                    conversion""",
                propertyName);
        continue;
      }

      json.put(propertyName, value);
    }

    if (propertyTypes != null && !propertyTypes.isEmpty())
      json.put(Property.PROPERTY_TYPES_PROPERTY, propertyTypes);

    return json;
  }

  /**
   * Converts a JSON object to a map.
   * This method was moved from the deprecated JSONSerializer class.
   */
  public Map<String, Object> json2map(final JSONObject json) {
    // Optimized: initial capacity from JSON size
    final Map<String, Object> map = new HashMap<>(json.length());
    for (final String k : json.keySet()) {
      final Object value = convertFromJSONType(json.get(k));
      map.put(k, value);
    }

    return map;
  }

  private Object serializeCollection(final Database database, final Collection<?> value,
                                     final Class<? extends Document> entryType, final JsonEncodingBudget budget) {
    Object result = value;
    if (useCollectionSize) {
      result = value.size();
    } else {
      if (useCollectionSizeForEdges && //
          ((entryType != null && entryType.isAssignableFrom(Edge.class)) || //
              (!value.isEmpty() && value.iterator().next() instanceof Edge)))
        result = value.size();
      else {
        final JSONArray list = new JSONArray();
        final TemporalFormats formats = new TemporalFormats(database);
        for (final Object o : value)
          list.put(formatNestedTemporal(serializeObject(database, o, budget), formats));

        result = list;
      }
    }
    return result;
  }

  /** The schema patterns, read once per container and only when it holds a temporal. */
  private static final class TemporalFormats {
    private final Database database;
    private       String   dateTimeFormat;
    private       String   dateFormat;

    private TemporalFormats(final Database database) {
      this.database = database;
    }

    private String dateTimeFormat() {
      if (dateTimeFormat == null)
        dateTimeFormat = dateTimeFormatOf(database);
      return dateTimeFormat;
    }

    private String dateFormat() {
      if (dateFormat == null)
        dateFormat = dateFormatOf(database);
      return dateFormat;
    }
  }

  /** The schema's date-time pattern, or the configured default for a value no database owns (a map literal of a query). */
  private static String dateTimeFormatOf(final Database database) {
    return database != null ? database.getSchema().getDateTimeFormat() : GlobalConfiguration.DATE_TIME_FORMAT.getValueAsString();
  }

  /** The schema's date pattern, or the configured default for a value no database owns. */
  private static String dateFormatOf(final Database database) {
    return database != null ? database.getSchema().getDateFormat() : GlobalConfiguration.DATE_FORMAT.getValueAsString();
  }

  /**
   * Issue #9011: a temporal inside a LIST or a MAP is rendered as a string with the precision it carries, exactly as a scalar
   * column is. It used to reach {@link JSONArray} as an epoch-millis number (two instants a microsecond apart became the same
   * value) and {@link JSONObject} with the schema pattern only (the fractional seconds were cut). The client rebuilds the
   * configured temporal type from the string through the element-type hint, the same conversion it applies to a scalar.
   */
  private static Object formatNestedTemporal(final Object value, final TemporalFormats formats) {
    if (value instanceof Calendar calendar)
      return formatNestedTemporal(calendar.getTime(), formats);
    if (!(value instanceof Temporal || value instanceof Date))
      return value;
    if (value instanceof LocalDate)
      return DateUtils.format(value, formats.dateFormat());
    final Object formatted = formatTemporalForPrecision(value, null, formats.dateTimeFormat(), formats.dateFormat());
    // A whole-second value is handed back untouched by formatTemporalForPrecision, for the JSONObject that owns the schema pattern
    // to format. A container has no such owner, so it is formatted here.
    if (formatted instanceof Temporal || formatted instanceof Date) {
      final String text = DateUtils.format(formatted, formats.dateTimeFormat());
      return text != null ? text : formatted;
    }
    return formatted;
  }

  private Object serializeIterator(final Database database, final Iterator<?> value,
                                   final Class<? extends Document> entryType, final JsonEncodingBudget budget) {
    final List<Object> list = new ArrayList<>();
    while (value.hasNext()) {
      list.add(value.next());
      if (budget != null)
        // the slot of the list, before what it holds is written
        budget.value(null);
    }

    return serializeCollection(database, list, entryType, budget);
  }

  private Object serializeResultSet(final Database database, final ResultSet resultSet, final JsonEncodingBudget budget) {
    final JSONArray array = new JSONArray();
    while (resultSet.hasNext()) {
      final Result row = resultSet.next();
      if (budget != null)
        budget.value(row);
      array.put(writeResult(database, row, budget));
    }
    return array;
  }

  /**
   * A path as its {@code {_type, nodes, relationships, length}} object rather than its toString() (issue #9913). The nodes
   * and relationships are written whole whatever {@link #setUseCollectionSizeForEdges} says: that setting keeps a
   * vertex's edge lists from being dumped, while the relationships of a path are part of the value itself.
   */
  private JSONObject serializePath(final TraversalPath path, final JsonEncodingBudget budget) {
    final JSONArray nodes = new JSONArray();
    for (final Vertex vertex : path.getVertices()) {
      if (budget != null)
        budget.value(vertex);
      nodes.put(serializeNestedDocument(vertex, budget));
    }
    final JSONArray relationships = new JSONArray();
    for (final Edge edge : path.getEdges()) {
      if (budget != null)
        budget.value(edge);
      relationships.put(serializeNestedDocument(edge, budget));
    }

    final JSONObject json = new JSONObject();
    json.put(TraversalPath.TYPE_KEY, TraversalPath.PATH_TYPE);
    json.put(TraversalPath.NODES_KEY, nodes);
    json.put(TraversalPath.RELATIONSHIPS_KEY, relationships);
    json.put(TraversalPath.LENGTH_KEY, path.length());
    return json;
  }

  private Object serializeMap(final Database database, final Map<Object, Object> value, final JsonEncodingBudget budget) {
    final Object result;
    if (useCollectionSize) {
      result = value.size();
    } else {
      final JSONObject map = new JSONObject().setDateFormat(dateFormatOf(database)).setDateTimeFormat(dateTimeFormatOf(database));
      final TemporalFormats formats = new TemporalFormats(database);
      for (final Map.Entry<Object, Object> entry : value.entrySet()) {
        final String name = String.valueOf(entry.getKey());
        if (budget != null)
          budget.entry(name);
        map.put(name, formatNestedTemporal(serializeObject(database, entry.getValue(), budget), formats));
      }
      result = map;
    }
    return result;
  }

  public boolean isUseVertexEdgeSize() {
    return useVertexEdgeSize;
  }

  public JsonSerializer setUseVertexEdgeSize(final boolean useVertexEdgeSize) {
    this.useVertexEdgeSize = useVertexEdgeSize;
    return this;
  }

  public boolean isUseCollectionSize() {
    return useCollectionSize;
  }

  public JsonSerializer setUseCollectionSize(final boolean useCollectionSize) {
    this.useCollectionSize = useCollectionSize;
    return this;
  }

  public boolean isIncludeVertexEdges() {
    return includeVertexEdges;
  }

  public JsonSerializer setIncludeVertexEdges(final boolean includeVertexEdges) {
    this.includeVertexEdges = includeVertexEdges;
    return this;
  }

  public boolean isUseCollectionSizeForEdges() {
    return useCollectionSizeForEdges;
  }

  public JsonSerializer setUseCollectionSizeForEdges(final boolean useCollectionSizeForEdges) {
    this.useCollectionSizeForEdges = useCollectionSizeForEdges;
    return this;
  }

  public boolean isIncludeTypeHints() {
    return includeTypeHints;
  }

  /**
   * Enables the per-column {@code @props} type hint on non-element (projection/aggregate) result rows -
   * see the {@link #includeTypeHints} field javadoc for who needs this and why it is off by default.
   */
  public JsonSerializer setIncludeTypeHints(final boolean includeTypeHints) {
    this.includeTypeHints = includeTypeHints;
    return this;
  }

  /**
   * The {@code facets} member of a query response: {@link FacetResults#toJSON} with every value of the data (a term, a bound, a
   * cursor) written exactly as {@link #serializeResult} writes a row's value of the same property (final review C-I8): a date in the
   * schema's date format, a date-time in its date-time format at the column's precision, a non-finite number by its name (the engine
   * already gives every value the Java type a row of its property holds); a STATS facet's sum and average likewise, as values of their
   * own type. With type hints a facet carries the {@code @props} hint a row would, one entry per member whose type JSON does not
   * round-trip: {@code value:<type id>} for the values of the property, {@code sum:<type id>} and {@code avg:<type id>} for a STATS
   * facet's, so the client decodes them as it decodes rows.
   */
  public JSONObject serializeFacets(final Database database, final FacetResults facets) {
    // the engine hands the values over as a row of the property holds them: encoded here exactly as such a row's
    final JSONObject json = facets.toJSON((value, type) -> writeValue(database, value, type, null));
    if (includeTypeHints)
      for (final String alias : facets.aliases()) {
        final FacetResult result = facets.get(alias);
        final StringBuilder hint = new StringBuilder();
        // Issue #10899, as a row's: a non-finite DOUBLE goes out as its marker string, which only the hint turns back into the number
        appendFacetHint(hint, "value", result.valueType(), result.valueType() == Type.DOUBLE && carriesNonFiniteValue(result));
        final FacetStats stats = result.stats();
        if (stats != null && !FacetResult.UNAVAILABLE.equals(result.source())) {
          // the sum and the average have the type SELECT sum() and avg() give them (a FLOAT's sum is a Float, an INTEGER's may widen)
          appendFacetHint(hint, "sum", stats.sum() != null ? Type.getTypeByClass(stats.sum().getClass()) : null, false);
          appendFacetHint(hint, "avg", stats.avg() != null ? Type.getTypeByClass(stats.avg().getClass()) : null, false);
        }
        if (!hint.isEmpty())
          json.getJSONObject(alias).put(FacetResult.VALUE_TYPE_HINT, hint.toString());
      }
    return json;
  }

  /**
   * Adds {@code member:<type id>} to a facet's hint, as a row's hint names a column, for a type JSON does not round-trip, or for any type
   * when {@code force} (a value JSON cannot hold, such as a non-finite DOUBLE).
   */
  private static void appendFacetHint(final StringBuilder hint, final String member, final Type type, final boolean force) {
    if (type == null || (!force && JSON_ROUND_TRIP_FAITHFUL_TYPES.contains(type)))
      return;
    if (!hint.isEmpty())
      hint.append(',');
    hint.append(member).append(':').append(type.getId());
  }

  /**
   * One value as {@link #serializeResult} writes a column whose type is unknown: the JSON-ready form, with every temporal, nested
   * ones included, formatted as the HTTP API sends it. A protocol that carries a record or a map as JSON text (the Postgres wire's
   * json columns, issue #11958) renders it through here, so its dates do not become epoch numbers. {@code database} may be null for
   * a value no database owns; the configured default patterns are used then.
   */
  public Object serializeValue(final Database database, final Object value) {
    return writeValue(database, value, null, null);
  }

  /**
   * {@link #serializeValue(Database, Object, JsonEncodingBudget)} for a value that is a part of the one {@code budget} is counting:
   * it adds to what was counted since {@link JsonEncodingBudget#beginValue()} instead of starting over.
   */
  public Object serializeNestedValue(final Database database, final Object value, final JsonEncodingBudget budget) {
    return writeValue(database, value, null, budget);
  }

  /** {@link #serializeValue(Database, Object)}, counted against {@code budget} while it is built, which may stop it. */
  public Object serializeValue(final Database database, final Object value, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.beginValue();
    final Object json = writeValue(database, value, null, budget);
    if (budget != null)
      budget.end();
    return json;
  }

  /**
   * One value as {@link #serializeResult} writes a column of {@code propertyType} (null when unknown): the JSON-ready form, a temporal
   * already formatted.
   */
  private Object writeValue(final Database database, final Object value, final Type propertyType,
      final JsonEncodingBudget budget) {
    final Object serialized = formatTemporalForPrecision(serializeObject(database, value, budget), propertyType,
        dateTimeFormatOf(database), dateFormatOf(database));
    if (!(serialized instanceof Date || serialized instanceof Calendar || serialized instanceof Temporal))
      return serialized;
    // left for the date formats of the row's JSONObject: formatted by the same one here
    final JSONObject row = new JSONObject().setDateFormat(dateFormatOf(database)).setDateTimeFormat(dateTimeFormatOf(database))
        .put("v", serialized);
    return row.get("v");
  }

  private void setMetadata(final Document document, final JSONObject object, final JsonEncodingBudget budget) {
    switch (document) {
      case DetachedDocument doc -> {
        final DocumentType docType = doc.getType();
        if (docType instanceof VertexType)
          object.put(CAT_PROPERTY, "v");
        else if (docType instanceof EdgeType)
          object.put(CAT_PROPERTY, "e");
        else
          object.put(CAT_PROPERTY, "d");
      }
      case Vertex vertex -> {
        object.put(CAT_PROPERTY, "v");
        if (includeVertexEdges) {
          if (useVertexEdgeSize) {
            object.put(OUT_PROPERTY, vertex.countEdges(Vertex.DIRECTION.OUT));
            object.put(IN_PROPERTY, vertex.countEdges(Vertex.DIRECTION.IN));

          } else {
            final JSONArray outEdges = new JSONArray();
            for (final Edge e : vertex.getEdges(Vertex.DIRECTION.OUT))
              outEdges.put(countedText(e.getIdentity().toString(), budget));
            object.put(OUT_PROPERTY, outEdges);

            final JSONArray inEdges = new JSONArray();
            for (final Edge e : vertex.getEdges(Vertex.DIRECTION.IN))
              inEdges.put(countedText(e.getIdentity().toString(), budget));
            object.put(IN_PROPERTY, inEdges);
          }
        }
      }
      case Edge edge -> {
        object.put(CAT_PROPERTY, "e");
        object.put(IN_PROPERTY, edge.getIn());
        object.put(OUT_PROPERTY, edge.getOut());
      }
      case null, default -> object.put(CAT_PROPERTY, "d");
    }

  }

  static String countedText(final String text, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.text(text.length());
    return text;
  }

  /**
   * True when the schema tells a client reading an element row nothing about the items of a property: the property is not
   * declared, or it is a LIST or MAP declared with no element type (issue #12598). The remote client takes the types of an
   * element row from the schema, so only then can a link or a non-finite number among the items need an {@code @props} hint.
   * The declared property is looked up only for a LIST or MAP, so a row of declared scalars pays nothing.
   */
  private static boolean schemaSaysNothingOfTheItems(final DocumentType type, final String propertyName, final Type schemaPropertyType) {
    if (schemaPropertyType == null)
      return true;
    if (type == null || (schemaPropertyType != Type.LIST && schemaPropertyType != Type.MAP))
      return false;
    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    return property == null || property.getOfType() == null;
  }

  /**
   * The type a property is declared with on {@code type} or on any of its supertypes, {@code null} when it is not declared (or
   * there is no type). The declaration of an inherited property lives on the supertype only, so asking the record's own type
   * missed it, and the value was rendered as if the property were undeclared (issue #10865).
   */
  static Type declaredType(final DocumentType type, final String propertyName) {
    if (type == null)
      return null;
    if (type.existsProperty(propertyName))
      return type.getProperty(propertyName).getType();
    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    return property != null ? property.getType() : null;
  }

  /**
   * True for the values of the types that keep more than an instant: a time of day, a zoned datetime and a duration. A
   * {@code ZonedDateTime} under a DATETIME declaration is still an instant (issue #8572). Public so that
   * {@code Result#valueToJSON} asks the same question and the two renderings of one row cannot drift (issue #9810).
   *
   * @param value the value to classify
   * @param type  the declared property type, or {@code null} when the value comes from a projection with no declaration
   */
  public static boolean isNativeCypherTemporal(final Object value, final Type type) {
    if (value instanceof OffsetTime || value instanceof LocalTime || value instanceof CypherDuration)
      return true;
    return value instanceof ZonedDateTime && (type == null || type == Type.ZONED_DATETIME);
  }

  /**
   * Converts a value to JSON-compatible type, handling Documents, Collections, Dates, etc.
   * This method was moved from the deprecated JSONSerializer class.
   */
  private Object convertToJSONType(Object value, final Type type) {
    if (value instanceof Document document) {
      value = nestedDocumentToJSON(document, true);
    } else if (value instanceof Collection c) {
      final JSONArray array = new JSONArray();
      for (final Iterator it = c.iterator(); it.hasNext(); )
        array.put(convertToJSONType(it.next(), null));
      value = array;
    } else if (isNativeCypherTemporal(value, type))
      // A time of day, a zoned datetime and a duration have no epoch form: the text keeps what they hold (issue #8572)
      value = value.toString();
    else if (type == Type.DATE && (value instanceof Date || value instanceof Calendar || value instanceof Temporal))
      // Issue #4601: a DATE value is encoded as epoch DAYS on the wire (the server decodes a DATE number
      // as days). A plain Date.getTime() would emit milliseconds, which the server reads as days and the
      // resulting out-of-range value is silently dropped to null.
      value = DateUtils.dateToEpochDays(value);
    else if (value instanceof Date date)
      value = date.getTime();
    else if (value instanceof Temporal)
      value = temporalToJSON(value, type);
    else if (value instanceof Map<?, ?> m) {
      // a member name is derived from the key, whatever its class (#9805)
      final JSONObject map = new JSONObject();
      for (final Map.Entry<?, ?> entry : m.entrySet())
        map.put(String.valueOf(entry.getKey()), convertToJSONType(entry.getValue(), null));
      value = map;
    }

    return value;
  }

  /**
   * A temporal of a record as JSON, in a form {@code fromJSON()} reads back as the same value (issue #10486). A number is epoch
   * MILLISECONDS for every DATETIME precision, on the way in as on the way out - that is how SQL, the HTTP API and the remote client
   * read it - so a count in the column's own unit (seconds, microseconds, nanoseconds) came back in 1970, in the year 51972 or in
   * the year 50004715. A column that milliseconds hold without losing a digit, DATETIME and DATETIME_SECOND, is therefore written
   * as milliseconds. A DATETIME_MICROS or DATETIME_NANOS column, which milliseconds would truncate, is written as the text the HTTP
   * API answers for it, with all its digits, which reading it back truncates to the column's precision. That text has no offset and is
   * read in the schema zone, so a {@code ZonedDateTime} is rendered in that zone, at the same instant.
   */
  private Object temporalToJSON(final Object value, final Type type) {
    if (type == Type.DATETIME_MICROS || type == Type.DATETIME_NANOS) {
      final String dateTimeFormat = database != null ? database.getSchema().getDateTimeFormat() :
          GlobalConfiguration.DATE_TIME_FORMAT.getValueAsString();
      final Object inSchemaZone = database != null && value instanceof ZonedDateTime zoned ?
          zoned.withZoneSameInstant(database.getSchema().getZoneId()) :
          value;
      return formatTemporalForPrecision(inSchemaZone, type, dateTimeFormat, null);
    }
    return DateUtils.dateTimeToTimestamp(value, ChronoUnit.MILLIS);
  }

  /**
   * Converts from JSON type back to Java objects, handling embedded documents and collections.
   * This method was moved from the deprecated JSONSerializer class.
   */
  private Object convertFromJSONType(Object value) {
    if (database == null) {
      // If no database is available, return the value as-is
      return value;
    }

    if (value instanceof JSONObject json) {
      final String embeddedTypeName = json.has(Property.TYPE_PROPERTY) ? json.getString(Property.TYPE_PROPERTY) : null;

      if (embeddedTypeName != null) {
        final DocumentType type = database.getSchema().getType(embeddedTypeName);

        if (type instanceof LocalVertexType) {
          final MutableVertex v = database.newVertex(embeddedTypeName);
          v.fromJSON((JSONObject) value);
          value = v;
        } else if (type != null) {
          final MutableEmbeddedDocument embeddedDocument = ((DatabaseInternal) database).newEmbeddedDocument(null,
              embeddedTypeName);
          embeddedDocument.fromJSON((JSONObject) value);
          value = embeddedDocument;
        }
      }
    } else if (value instanceof JSONArray array) {
      final List<Object> list = new ArrayList<>();
      for (int i = 0; i < array.length(); ++i)
        list.add(convertFromJSONType(array.get(i)));
      value = list;
    }

    return value;
  }

  /**
   * JSON has no NaN and no infinity: a non-finite {@link Double} or {@link Float} is rendered as its name. Tested by type
   * rather than through {@code value.equals(Double.NaN)} and its five siblings, which boxed a fresh {@code Double} or
   * {@code Float} for each of the six comparisons on every value serialized (issue #8624).
   */
  private static Object convertNonNumbers(final Object value) {
    if (value instanceof Double d) {
      final double v = d;
      if (!Double.isFinite(v))
        return nonFiniteName(v);
    } else if (value instanceof Float f) {
      final float v = f;
      if (!Float.isFinite(v))
        return nonFiniteName(v);
    }
    return value;
  }

  private static String nonFiniteName(final double value) {
    return Double.isNaN(value) ? NonFiniteNumbers.NAN : value > 0 ? NonFiniteNumbers.POSITIVE_INFINITY : NonFiniteNumbers.NEGATIVE_INFINITY;
  }

  /**
   * True when a value of the property the facet writes with its {@code value} hint (a term, a STATS facet's min or max, the cursor) is a
   * non-finite {@code Double}. Range and histogram bounds are written and read back without that hint, so they do not count.
   */
  private static boolean carriesNonFiniteValue(final FacetResult result) {
    if (result.hasAfter() && isNonFiniteDouble(result.after()))
      return true;
    final FacetStats stats = result.stats();
    if (stats != null)
      return isNonFiniteDouble(stats.min()) || isNonFiniteDouble(stats.max());
    final List<FacetBucket> buckets = result.buckets();
    if (buckets != null)
      for (int i = 0; i < buckets.size(); i++) {
        final FacetBucket bucket = buckets.get(i);
        if (bucket.key() == null && !bucket.isMissing() && isNonFiniteDouble(bucket.value()))
          return true;
      }
    return false;
  }

  private static boolean isNonFiniteDouble(final Object value) {
    return value instanceof Double d && !Double.isFinite(d);
  }

  /**
   * Issue #10905: true when {@code value} is a non-finite {@code Float}/{@code Double}, or a LIST/MAP one of whose
   * elements is - the values that go out as a {@code NonFiniteNumbers} marker string.
   */
  private static boolean carriesNonFinite(final Object value) {
    if (value instanceof Double d)
      return !Double.isFinite(d);
    if (value instanceof Float f)
      return !Float.isFinite(f);
    if (value instanceof Collection<?> collection)
      return detectNonFiniteFloatingElementType(collection) != null;
    if (value instanceof Map<?, ?> map)
      return detectNonFiniteFloatingElementType(map.values()) != null;
    return false;
  }

  /**
   * Issue #8624: a primitive array is written straight into the JSON array. A vector embedding is a {@code float[]} of a
   * thousand elements or more, serialized once per search hit, and it used to be boxed into an intermediate list first,
   * each element then going back through the whole {@link #serializeObject} dispatch and {@link #convertNonNumbers}.
   * <p>
   * The output is byte-identical to that path, which is what a {@link Collection} of the same values still takes: every
   * element becomes the same boxed type ({@code Float} stays {@code Float}, so {@code 0.1F} does not widen into
   * {@code 0.10000000149011612}), a non-finite float or double the same name, and {@code useCollectionSize} the length.
   * An array of objects has no primitive to take a shortcut on and keeps the collection path.
   */
  private Object serializeArray(final Database database, final Object array, final JsonEncodingBudget budget) {
    if (!array.getClass().getComponentType().isPrimitive())
      return serializeCollection(database, Arrays.asList((Object[]) array), null, budget);

    if (useCollectionSize)
      return Array.getLength(array);

    if (budget != null)
      // before the array of that many elements is allocated
      budget.numbers(Array.getLength(array));

    final JSONArray json = new JSONArray(Array.getLength(array));
    switch (array) {
    case float[] floats -> {
      for (final float v : floats)
        if (Float.isFinite(v))
          json.put(v);
        else
          json.put(nonFiniteName(v));
    }
    case double[] doubles -> {
      for (final double v : doubles)
        if (Double.isFinite(v))
          json.put(v);
        else
          json.put(nonFiniteName(v));
    }
    case int[] ints -> {
      for (final int v : ints)
        json.put(v);
    }
    case long[] longs -> {
      for (final long v : longs)
        json.put(v);
    }
    case short[] shorts -> {
      for (final short v : shorts)
        json.put(v);
    }
    case byte[] bytes -> {
      for (final byte v : bytes)
        json.put(v);
    }
    case boolean[] booleans -> {
      for (final boolean v : booleans)
        json.put(v);
    }
    case char[] chars -> {
      for (final char v : chars)
        json.put(v);
    }
    default -> throw new IllegalArgumentException("Unsupported primitive array " + array.getClass().getName());
    }
    return json;
  }

  private Object serializeObject(final Database database, Object value, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.value(value);

    if (value == null)
      value = JSONObject.NULL;
    else if (value instanceof Document document)
      value = serializeNestedDocument(document, budget);
    else if (value instanceof Result res)
      value = writeResult(database, res, budget);
    else if (value instanceof ResultSet res)
      value = serializeResultSet(database, res, budget);
    else if (value instanceof Collection<?> coll)
      value = serializeCollection(database, coll, null, budget);
    else if (value instanceof IterableGraph<?> iter)
      value = serializeIterator(database, iter.iterator(), iter.getEntryType(), budget);
    else if (value instanceof Iterable<?> iter)
      value = serializeIterator(database, iter.iterator(), null, budget);
    else if (value instanceof Iterator<?> iter)
      value = serializeIterator(database, iter, null, budget);
    else if (value instanceof Map)
      value = serializeMap(database, (Map<Object, Object>) value, budget);
    else if (value instanceof TraversalPath path)
      value = serializePath(path, budget);
    else if (value.getClass().isArray())
      value = serializeArray(database, value, budget);
    else if (budget != null && isWrittenAsItsText(value))
      // converted here, as the JSON object or array that receives it would do, so that its length is known
      value = countedText(value.toString(), budget);

    value = convertNonNumbers(value);

    return value;
  }

  /** The values {@link JSONObject} has no form for, which it writes as their {@code toString()}. */
  private static boolean isWrittenAsItsText(final Object value) {
    return !(value instanceof String || value instanceof Number || value instanceof Boolean || value instanceof Character
        || value instanceof Identifiable || value instanceof Enum<?> || value instanceof Class<?> || value instanceof Date
        || value instanceof Calendar || value instanceof TemporalAccessor || value instanceof Duration
        || value instanceof CypherDuration || value instanceof JsonElement);
  }

  /**
   * Counts against {@code budget} the JSON of a value that is about to be expanded by code that takes no budget
   * ({@link JSONObject#put(String, Object)}, {@code Result.toJSON()}), following the same nesting: nothing is built, so a value that
   * does not fit is refused before any of its JSON is.
   *
   * @param recordsAsLinks true when that code writes a record as its RID, false when it expands it
   */
  public static void countValue(final Object value, final boolean recordsAsLinks, final JsonEncodingBudget budget) {
    budget.beginValue();
    countNested(value, recordsAsLinks, budget);
    budget.end();
  }

  static void countNested(final Object value, final boolean recordsAsLinks, final JsonEncodingBudget budget) {
    budget.value(value);
    if (value instanceof Document document) {
      if ((!recordsAsLinks || document instanceof EmbeddedDocument) && !isBeingWritten(document)) {
        beginWriting(document);
        try {
          countMembers(document.toMap(false), recordsAsLinks, budget);
        } finally {
          endWriting();
        }
      }
    } else if (value instanceof Result result)
      for (final String name : result.getPropertyNames()) {
        budget.entry(name);
        countNested(result.getProperty(name), recordsAsLinks, budget);
      }
    else if (value instanceof Map<?, ?> map)
      countMembers(map, recordsAsLinks, budget);
    else if (value instanceof Iterable<?> iterable)
      for (final Object item : iterable)
        countNested(item, recordsAsLinks, budget);
    else if (value instanceof Object[] items)
      for (final Object item : items)
        countNested(item, recordsAsLinks, budget);
    else if (value instanceof TraversalPath path)
      countMembers(path.toMap(), recordsAsLinks, budget);
    else if (value != null && value.getClass().isArray())
      budget.numbers(Array.getLength(value));
    // an iterator can be read only once, by the code that writes it
    else if (value != null && !(value instanceof Iterator<?>) && isWrittenAsItsText(value))
      budget.text(value.toString().length());
  }

  private static void countMembers(final Map<?, ?> members, final boolean recordsAsLinks, final JsonEncodingBudget budget) {
    for (final Map.Entry<?, ?> entry : members.entrySet()) {
      budget.entry(String.valueOf(entry.getKey()));
      countNested(entry.getValue(), recordsAsLinks, budget);
    }
  }

  /**
   * Issue #10899: returns FLOAT (DOUBLE) when every non-null element of {@code collection} is a {@link Float}
   * ({@link Double}) and at least one of them is non-finite, or {@code null} otherwise. Such an element goes out as a
   * {@code NonFiniteNumbers} marker string, and without the element-type hint the remote client would hand that string
   * back instead of the number. A collection of finite numbers is left alone: JSON already carries it faithfully enough
   * for the client, as it did before.
   * <p>
   * Issue #10905: a collection that mixes {@code Float} and {@code Double} (and integers a double holds exactly)
   * reports DOUBLE: the hint is one type for the whole collection, and widening each of those to a double loses
   * nothing. A collection holding any other kind of element (a {@code Long} a double cannot hold exactly, a
   * {@code BigDecimal}, a string, ...) has no single type to name and still reports {@code null}.
   */
  private static Type detectNonFiniteFloatingElementType(final Collection<?> collection) {
    boolean floats = false;
    boolean doubles = false;
    boolean others = false;
    boolean nonFinite = false;
    for (final Object element : collection) {
      if (element == null)
        continue;
      if (element instanceof Float f) {
        floats = true;
        nonFinite |= !Float.isFinite(f);
      } else if (element instanceof Double d) {
        doubles = true;
        nonFinite |= !Double.isFinite(d);
      } else if (element instanceof Integer || element instanceof Short || element instanceof Byte)
        others = true;
      // (double) Long.MAX_VALUE is 2^63, which the cast back saturates to Long.MAX_VALUE: the round trip only looks exact
      else if (element instanceof Long l && l != Long.MAX_VALUE && (long) (double) l == l)
        others = true;
      else
        return null;
    }
    if (!nonFinite)
      return null;
    if (floats && !doubles && !others)
      return Type.FLOAT;
    return Type.DOUBLE;
  }

  /**
   * Issue #4849: returns the temporal {@link Type} shared by every non-null element of {@code
   * collection} (the items of a LIST column or the values of a MAP column), or {@code null} when the
   * collection is empty, contains a non-temporal element, or mixes temporal types. Only the {@code
   * DATETIME} family is reported, plus {@code DATE} for {@link LocalDate} items (issue #10909).
   * {@link Type#getTypeByClass(Class)} collapses every datetime variant onto {@code DATETIME}, which matches
   * the millisecond encoding that {@link com.arcadedb.serializer.json.JSONObject#objectToElement} uses
   * for array items, so the remote client can safely rebuild each item from the epoch-millis Number.
   */
  private static Type detectHomogeneousTemporalElementType(final Collection<?> collection) {
    Type elementType = null;
    for (final Object element : collection) {
      if (element == null)
        continue;
      if (!(element instanceof Temporal || element instanceof Date || element instanceof Calendar))
        return null;
      final Type t = Type.getTypeByClass(element.getClass());
      // Issue #10909: a LocalDate item is a DATE, and goes out as its text, so it needs its hint as much as a DATETIME one
      if (t != Type.DATETIME && !(t == Type.DATE && element instanceof LocalDate))
        return null;
      if (elementType == null)
        elementType = t;
      else if (elementType != t)
        return null;
    }
    return elementType;
  }

  /**
   * Whether an undeclared property's value is a link, or a list or map of links only (issue #12195): JSON carries a link as
   * its "#12:0" text, so without a hint the remote client cannot tell it from a string.
   * <p>
   * A link is a {@link RID} and nothing wider. A {@link Document} (an embedded document, a vertex, an edge) is an
   * {@code Identifiable} too, but {@link #serializeObject} writes it as a nested JSON object: a LINK hint on it would make the
   * client convert that object to a RID, which empties it.
   */
  private static boolean carriesLinks(final Object value) {
    if (value instanceof RID)
      return true;
    if (value instanceof Collection<?> collection)
      return detectHomogeneousLinkElementType(collection) != null;
    if (value instanceof Map<?, ?> map)
      return detectHomogeneousLinkElementType(map.values()) != null;
    return false;
  }

  /**
   * {@link Type#LINK} when every non-null element is a {@link RID} (and there is at least one), null otherwise: the element
   * type a LIST/MAP hint carries in parentheses ("friends:9(11)") so the client rebuilds each item as a RID (issue #12195).
   * Stops at the first element that is not one, so a collection of anything else costs a single test.
   */
  private static Type detectHomogeneousLinkElementType(final Collection<?> collection) {
    boolean found = false;
    for (final Object element : collection) {
      if (element == null)
        continue;
      if (!(element instanceof RID))
        return null;
      found = true;
    }
    return found ? Type.LINK : null;
  }

  /**
   * Issue #4149: pre-format a temporal value with a format string wide enough for the column's
   * declared precision. Without this, every datetime variant collapses onto whatever fractional
   * digits the schema-wide {@code arcadedb.dateTimeFormat} provides, dropping micro/nano data
   * that storage already preserved correctly.
   * <p>
   * Resolution order for the precision:
   * <ol>
   *   <li>if {@code propertyType} is one of the {@code DATETIME_*} variants, use its declared
   *   precision (so {@code SELECT *} on a typed document gets exact column precision, with
   *   trailing zeros when the data is less precise than the column);</li>
   *   <li>otherwise (projection, computed expression, missing schema type), derive the precision
   *   from the value's nanoseconds field. Storage already truncated to the column's precision
   *   when reading from disk, so the nanos field reliably reports the kept precision.</li>
   * </ol>
   * Returns {@code value} unchanged when it is not a temporal we can handle, so {@link
   * JSONObject#put(String, Object)}'s existing temporal branch covers any leftover cases.
   * <p>
   * Issue #7610: a {@code java.util.Date} backs both a genuine DATE column and any computed or
   * aggregate expression that yields an instant (e.g. {@code ts.timeBucket()}), or a DATETIME column
   * configured with {@code arcadedb.dateTimeImplementation} = java.util.Date. {@link
   * JSONObject#put(String, Object)} dispatches on Java class alone and can't tell those apart, so it
   * would format every one of them with the schema's date-only pattern and silently drop the time of
   * day. Only a value actually backed by a DATE-typed property is left for that dispatch (unchanged
   * below); everything else is formatted here with the full date-time pattern, anchored to UTC to
   * match {@code Type#convertToDate}'s own UTC-anchored LocalDateTime-to-Date conversion (the write
   * side of the same round trip), and precision-expanded the same way the {@code Temporal} branch
   * below is, so a {@code Date} with a non-zero millisecond component doesn't get silently truncated
   * by a seconds-only schema pattern. {@code Date} can never hold finer than millisecond precision, so
   * the data-driven fallback below caps at {@link ChronoUnit#MILLIS}, not the nanos field.
   * <p>
   * Issue #7638: a value on a DATE-typed column is now formatted HERE, with {@code baseDateFormat} anchored to
   * UTC, rather than left for {@link JSONObject#put(String, Object)} to dispatch on. Deferring was wrong twice
   * over, and both were invisible while {@code arcadedb.dateImplementation=java.util.Date} was broken on the
   * write side (see {@code BinaryTypes.getTypeFromValue}) and no DATE column could hold a {@code Date} at all:
   * <ul>
   *   <li>{@code JSONObject}'s {@code Date} branch renders in the JVM's DEFAULT zone, while a DATE is stored as
   *   a count of days and read back as UTC midnight - so west of Greenwich every date came out one day
   *   early;</li>
   *   <li>the slot that dispatch reads is the caller's, and {@code serializeDocument} sets it to the DATE-TIME
   *   pattern while {@code serializeResult} sets it to the date one, so the same column rendered differently
   *   through {@code GET /document/{db}/{rid}} than through a query. Formatting here makes the two agree by
   *   construction rather than by both remembering to set the same slot.</li>
   * </ul>
   */
  private static Object formatTemporalForPrecision(final Object value, final Type propertyType,
      final String baseDateTimeFormat, final String baseDateFormat) {
    if (isNativeCypherTemporal(value, propertyType))
      return value.toString();
    if (propertyType == Type.DATE && (value instanceof Date || value instanceof Calendar || value instanceof Temporal))
      // UTC, because that is the anchor the whole DATE round trip uses: DateUtils.date() materialises a stored day
      // count as UTC midnight and Type#convertToDate converts back the same way
      return DateUtils.format(value, baseDateFormat, "UTC");

    if (value instanceof Date date) {
      final long millisOfSecond = Math.floorMod(date.getTime(), 1000L);
      final ChronoUnit precision = propertyType != null
          ? DateUtils.getPrecisionFromType(propertyType)
          : DateUtils.getPrecision((int) (millisOfSecond * 1_000_000L));
      return DateUtils.format(date, expandFormatToPrecision(baseDateTimeFormat, precision, millisOfSecond != 0), "UTC");
    }
    if (!(value instanceof Temporal temporal))
      return value;
    final ChronoUnit precision;
    if (propertyType != null && (propertyType == Type.DATETIME_SECOND || propertyType == Type.DATETIME
        || propertyType == Type.DATETIME_MICROS || propertyType == Type.DATETIME_NANOS)) {
      precision = DateUtils.getPrecisionFromType(propertyType);
    } else {
      try {
        precision = DateUtils.getPrecision(DateUtils.getNanos(value));
      } catch (final IllegalArgumentException e) {
        return value;
      }
    }
    final boolean hasFraction = temporal.isSupported(ChronoField.NANO_OF_SECOND) && temporal.get(ChronoField.NANO_OF_SECOND) != 0;
    final String format = expandFormatToPrecision(baseDateTimeFormat, precision, hasFraction);
    if (format.equals(baseDateTimeFormat) && precision == ChronoUnit.SECONDS)
      // No expansion needed and no fractional digits to render: let JSONObject's existing
      // temporal path apply the schema-wide format. Avoids unnecessary string allocation.
      return value;
    return DateUtils.format(value, format);
  }

  /**
   * Returns a format string with at least the number of fractional second digits required by {@code precision}. Issue #4149.
   * <p>
   * The digits go where the pattern can take them (issue #14883): an existing fraction field ({@code S}, outside quotes) is widened
   * in place, wherever it is; otherwise a {@code .SSS...} fraction follows the seconds field. Appended blindly at the end of the
   * pattern it came after an era or a quoted literal ({@code "... BC.000"}, {@code "...000Z.000"}), text no pattern reads back.
   * The schema pattern reads the fraction back where it is put here (issue #15444, {@link DateUtils#getFractionTolerantFormatter}).
   * <ul>
   *   <li>the default pattern: the fraction is appended for the column's precision, trailing zeros included, as before. The
   *   built-in SQL-timestamp shape reads that text back;</li>
   *   <li>any other pattern with a seconds field: the fraction follows the seconds only when the value has one
   *   ({@code valueHasFraction}), so a whole second renders exactly in that pattern, as it does inside a list;</li>
   *   <li>no seconds field, or a sub-second field spelled with {@code n} (nano-of-second) or {@code N} (nano-of-day) rather than
   *   {@code S}: the pattern is the user's and is left alone. A {@code .SSS} after the seconds would print the fraction twice.</li>
   * </ul>
   */
  private static String expandFormatToPrecision(final String baseFormat, final ChronoUnit precision, final boolean valueHasFraction) {
    final int needed;
    if (precision == ChronoUnit.MILLIS)
      needed = 3;
    else if (precision == ChronoUnit.MICROS)
      needed = 6;
    else if (precision == ChronoUnit.NANOS)
      needed = 9;
    else
      needed = 0;
    if (needed == 0)
      return baseFormat;

    // the same scan the schema pattern is read back with (DateUtils.getFractionTolerantFormatter, issue #15444), so the fraction
    // goes exactly where the reader looks for it
    final DateUtils.SecondFields fields = DateUtils.scanSecondFields(baseFormat);
    final int insertAt;
    final String insert;
    if (fields.hasFractionField()) {
      if (fields.fractionLength() >= needed)
        return baseFormat;
      insertAt = fields.fractionEnd();
      insert = "S".repeat(needed - fields.fractionLength());
    } else if (fields.fractionInsertionPoint() > 0 && (valueHasFraction || DEFAULT_DATE_TIME_FORMAT.equals(baseFormat))) {
      insertAt = fields.fractionInsertionPoint();
      insert = "." + "S".repeat(needed);
    } else
      return baseFormat;

    return baseFormat.substring(0, insertAt) + insert + baseFormat.substring(insertAt);
  }

}
