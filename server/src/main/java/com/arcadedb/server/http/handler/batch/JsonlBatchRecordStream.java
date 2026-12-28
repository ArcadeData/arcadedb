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
package com.arcadedb.server.http.handler.batch;

import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONHeapEstimator;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.JsonHeapReservation;
import com.arcadedb.server.http.handler.AbstractQueryHandler;
import com.arcadedb.serializer.json.NonFiniteNumbers;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Parses JSONL (newline-delimited JSON) into BatchRecord instances.
 * <p>
 * Expected format per line:
 * <pre>
 * {"@type":"vertex","@class":"Person","@id":"t1","name":"Alice","age":30}
 * {"@type":"edge","@class":"KNOWS","@from":"t1","@to":"t2","since":2020}
 * </pre>
 * Blank lines are skipped. The record object is reused across calls.
 * <p>
 * Properties sit FLAT beside the control keys; they are not nested under a {@code properties} object. Control and
 * data therefore share one namespace, and the {@code @} prefix is what separates them: a key outside
 * {@link #META_KEYS} that begins with {@code @} is refused rather than stored as a property with that name, and so is
 * a {@code properties} key carrying an object, which is the nested-form misreading the gRPC sibling's
 * {@code GraphBatchRecord.properties} map invites. Both used to be accepted and turned into a property, so a payload
 * built on the obvious guess loaded with the right counters and the wrong data (issue #7570).
 * <p>
 * JSON has no number for {@code NaN} and the infinities, and a bare {@code NaN} token would be read by the lenient reader as the
 * STRING "NaN". A non-finite DOUBLE or FLOAT is therefore a typed marker, the one the command route reads for a parameter:
 * {@code {"$double":"NaN"}}, {@code {"$float":"PosInfinity"}} (the spelling of {@link NonFiniteNumbers}), alone or as an item of a
 * list or a map, and it becomes the non-finite {@link Double} or {@link Float} (issue #15232).
 * <p>
 * Parsing errors are surfaced as {@link IllegalArgumentException} so the HTTP layer maps them
 * to a 400 Bad Request with a clear message instead of a generic 500. A line that did not form a well-formed JSON
 * object at all uses the {@link MalformedBatchRecordException} subclass, because a truncated upload produces exactly
 * that and the client must not be sent hunting for a bad line in a file that is fine - see that class.
 */
public class JsonlBatchRecordStream implements BatchRecordStream {

  private static final Set<String> META_KEYS = BatchControlKeys.ALL;

  /** Named in the refusal messages so the client is told what the five understood control keys are. */
  private static final String META_KEY_LIST = BatchControlKeys.LIST;

  /**
   * The one non-{@code @} key that cannot be taken at face value: {@code GraphBatchRecord} carries a
   * {@code properties} map, so a reader of the gRPC contract nests the properties under this name. Only refused when
   * its value is an object - {@code {"properties":"public"}} is ordinary data and a domain is allowed a field with
   * this name.
   */
  private static final String NESTED_PROPERTIES_KEY = "properties";

  /** The typed markers of a non-finite DOUBLE and FLOAT, as the command route's parameters spell them (issue #15232). */
  private static final String DOUBLE_MARKER = "$double";
  private static final String FLOAT_MARKER  = "$float";

  private final BufferedReader reader;
  private final BatchRecord    record;
  private       int            lineNumber;
  private       long           linesSkipped;
  private       boolean        ready;
  // The heap reserved for the large lines, created at the first one. The charge of the current line is kept apart, because the
  // record of it can still be held when the earlier ones are written
  private       QueryHeapTracker heap;
  private       long             currentCharge;
  private       long             earlierCharge;

  public JsonlBatchRecordStream(final InputStream input) {
    this.reader = BatchInput.strictUtf8Reader(input);
    this.record = new BatchRecord();
  }

  @Override
  public boolean hasNext() throws IOException {
    if (ready)
      return true;

    while (true) {
      final String line = reader.readLine();
      if (line == null)
        return false;

      lineNumber++;
      BatchInput.requireValidUtf8(line, lineNumber);

      // Skip blank lines
      if (line.isBlank()) {
        linesSkipped++;
        continue;
      }

      parseLine(line);
      ready = true;
      return true;
    }
  }

  @Override
  public BatchRecord next() {
    ready = false;
    return record;
  }

  @Override
  public int getLineNumber() {
    return lineNumber;
  }

  @Override
  public long getLinesRead() {
    return lineNumber;
  }

  @Override
  public long getLinesSkipped() {
    return linesSkipped;
  }

  @Override
  public void releaseEarlierRecords() {
    if (earlierCharge > 0) {
      heap.release(earlierCharge);
      earlierCharge = 0;
    }
  }

  @Override
  public void close() throws IOException {
    if (heap != null)
      heap.close();
    reader.close();
  }

  private void parseLine(final String line) {
    record.reset();
    // The record of the previous line is no longer the current one
    earlierCharge += currentCharge;
    currentCharge = 0;

    // A JSON array is a common mistake (the format used by INSERT INTO ... CONTENT [...]).
    // Detect it early and surface the JSONL requirement instead of a confusing parse error.
    final int start = firstNonWhitespace(line);
    final char first = line.charAt(start);
    if (first == '[')
      throw new MalformedBatchRecordException("Malformed JSONL at line " + lineNumber
          + ": expected one JSON object per line but got a JSON array. "
          + "The /api/v1/batch endpoint requires the JSONL format (newline-delimited JSON objects)");
    if (first != '{')
      throw new MalformedBatchRecordException("Malformed JSONL at line " + lineNumber
          + ": expected a JSON object starting with '{'");

    if (line.length() > JsonHeapReservation.UNCOUNTED_CHARS)
      reserveHeap(line);

    final JSONObject json;
    try {
      json = new JSONObject(line);
    } catch (final RuntimeException e) {
      throw new MalformedBatchRecordException("Malformed JSON at line " + lineNumber + ": " + e.getMessage(), e);
    }

    final String type = json.getString("@type", null);
    if (type == null)
      throw new IllegalArgumentException("Missing @type at line " + lineNumber + ". Expected 'vertex' or 'edge'");

    if ("vertex".equals(type) || "v".equals(type)) {
      record.kind = BatchRecord.Kind.VERTEX;
    } else if ("edge".equals(type) || "e".equals(type)) {
      record.kind = BatchRecord.Kind.EDGE;
    } else
      throw new IllegalArgumentException("Unknown @type '" + type + "' at line " + lineNumber + ". Expected 'vertex' or 'edge'");

    record.typeName = json.getString("@class", null);
    if (record.typeName == null || record.typeName.isEmpty())
      throw new IllegalArgumentException("Missing @class at line " + lineNumber);

    if (record.kind == BatchRecord.Kind.VERTEX) {
      rejectMisplacedControlKey(json, BatchControlKeys.FROM, BatchRecord.Kind.VERTEX);
      rejectMisplacedControlKey(json, BatchControlKeys.TO, BatchRecord.Kind.VERTEX);
      record.tempId = json.getString(BatchControlKeys.ID, null);
    } else {
      rejectMisplacedControlKey(json, BatchControlKeys.ID, BatchRecord.Kind.EDGE);
      record.fromRef = json.getString(BatchControlKeys.FROM, null);
      record.toRef = json.getString(BatchControlKeys.TO, null);
      if (record.fromRef == null || record.toRef == null)
        throw new IllegalArgumentException("Edge missing @from or @to at line " + lineNumber);
    }

    // Extract all non-meta keys as properties.
    // JSON arrays/objects are unwrapped to java.util.List / java.util.Map so downstream
    // schema validation and Type.convert (which only recognise Collection/Map) accept
    // them - issue #4069. A typed marker ({"$datetime": 1709212455123}) is decoded into the Java value it stands for, as it is in a
    // query parameter - issue #13936.
    for (final String key : json.keySet()) {
      if (META_KEYS.contains(key))
        continue;
      final Object value = decodeTypedMarkers(key, decodeNonFiniteMarkers(unwrap(json.get(key))));
      rejectReservedKey(key, value);
      record.addProperty(key, value);
    }
  }

  private void reserveHeap(final String line) {
    if (!QueryHeapBudget.isEnabled())
      return;
    final long bytes = JSONHeapEstimator.estimateBytes(line);
    if (heap == null)
      heap = new QueryHeapTracker();
    JsonHeapReservation.charge(heap, bytes);
    currentCharge = bytes;
  }

  /**
   * Refuses the two keys that cannot be what they look like. Both used to fall through into the property list, where
   * they produced a successful load holding data the client never meant to send (issue #7570).
   */
  private void rejectReservedKey(final String key, final Object value) {
    if (!key.isEmpty() && key.charAt(0) == '@')
      throw new IllegalArgumentException("Unknown control key '" + key + "' at line " + lineNumber
          + ": the '@' prefix is reserved by the batch encoding and only " + META_KEY_LIST + " are understood. "
          + "A property name cannot start with '@': rename the key, or drop it");

    if (NESTED_PROPERTIES_KEY.equals(key) && value instanceof Map)
      throw new IllegalArgumentException("Reserved key 'properties' at line " + lineNumber
          + ": a batch line carries its properties flat, beside the '@' control keys, not nested under a "
          + "'properties' object. Send {\"@type\":\"vertex\",\"@class\":\"Person\",\"name\":\"Alice\"} rather than "
          + "{\"@type\":\"vertex\",\"@class\":\"Person\",\"properties\":{\"name\":\"Alice\"}}. Nested here, the object "
          + "would be stored as a single property literally named 'properties' and nothing would fail until "
          + "something queried for a field that was never written");
  }

  /**
   * Refuses a control key the parser understands, sent on the kind of line that cannot use it (issue #7574).
   * <p>
   * A JSON null and an empty string both count as absent, which is what keeps the two encodings agreeing about the
   * same payload model: CSV cannot tell an empty field from an unset one, so refusing the JSONL spellings of
   * "carries nothing" would make the two disagree about a client that emits one struct for both line shapes - the
   * shape the gRPC sibling {@code GraphBatchRecord} invites. Only a value the client actually filled in is refused,
   * because only that one is a value the load would have dropped.
   */
  private void rejectMisplacedControlKey(final JSONObject json, final String key, final BatchRecord.Kind kind) {
    if (json.isNull(key))
      return;
    if (json.get(key) instanceof final String text && text.isEmpty())
      return;
    throw BatchControlKeys.misplaced(key, kind, lineNumber);
  }

  /**
   * The typed markers the Java remote client writes for the values JSON cannot carry with their type (a date-time, a time of day, a
   * decimal, a link) are decoded by the decoder the query parameters use, so a batch stores the value with the type the embedded API
   * gives it. Before it, a {@code java.util.Date} sent as its text was refused by a DATETIME property and failed the whole load, and a
   * {@code LocalDateTime} on an undeclared property was stored as a STRING (issue #13936). A marker that does not decode is refused
   * with the line it is on, like any other malformed line.
   */
  private Object decodeTypedMarkers(final String key, final Object value) {
    try {
      return AbstractQueryHandler.decodeTypedJsonValue(value);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException("Property '" + key + "' at line " + lineNumber + ": " + e.getMessage(), e);
    }
  }

  /**
   * Replaces every {@code {"$double": ...}} and {@code {"$float": ...}} marker of an unwrapped value with the non-finite number it
   * stands for. Only an object that is nothing but the marker is one: a map holding a {@code $double} key among others is data.
   * <p>
   * The value comes out of {@code toMap()} / {@code toList()}, which build a fresh {@link java.util.LinkedHashMap} and
   * {@link java.util.ArrayList} per call, so the replacement is made in place and a line without a marker allocates nothing.
   * The recursion is as deep as the document, which the JSON reader bounds (255 levels), and as the unwrapping before it.
   */
  @SuppressWarnings("unchecked")
  private Object decodeNonFiniteMarkers(final Object value) {
    if (value instanceof Map<?, ?> map) {
      if (map.size() == 1) {
        final Map.Entry<?, ?> only = map.entrySet().iterator().next();
        if (DOUBLE_MARKER.equals(only.getKey()))
          return decodeNonFinite(DOUBLE_MARKER, only.getValue());
        if (FLOAT_MARKER.equals(only.getKey()))
          return decodeNonFinite(FLOAT_MARKER, only.getValue()).floatValue();
      }
      for (final Map.Entry<Object, Object> entry : ((Map<Object, Object>) map).entrySet()) {
        final Object item = entry.getValue();
        // set() on an existing entry or index is not a structural change, and what comes back is the item itself unless it was a marker
        if (item instanceof Map || item instanceof List)
          entry.setValue(decodeNonFiniteMarkers(item));
      }
    } else if (value instanceof List<?> list) {
      final List<Object> items = (List<Object>) list;
      for (int i = 0; i < items.size(); i++) {
        final Object item = items.get(i);
        if (item instanceof Map || item instanceof List)
          items.set(i, decodeNonFiniteMarkers(item));
      }
    }
    return value;
  }

  private Double decodeNonFinite(final String marker, final Object payload) {
    final Double decoded = payload instanceof String text ? NonFiniteNumbers.decode(text) : null;
    if (decoded == null)
      throw new IllegalArgumentException("Invalid '" + marker + "' marker at line " + lineNumber
          + ": the value must be one of " + NonFiniteNumbers.NAN + ", " + NonFiniteNumbers.POSITIVE_INFINITY + ", "
          + NonFiniteNumbers.NEGATIVE_INFINITY + ", found " + describePayload(payload));
    return decoded;
  }

  /** A marker payload as it goes into an error message: the request is bounded, but the answer need not repeat all of it. */
  private static String describePayload(final Object payload) {
    if (payload == null)
      return "null";
    if (!(payload instanceof String text))
      return payload.getClass().getSimpleName();
    return text.length() <= 64 ? "'" + text + "'" : "'" + text.substring(0, 64) + "...' (" + text.length() + " characters)";
  }

  private static Object unwrap(final Object value) {
    if (value instanceof JSONArray array)
      return array.toList();
    if (value instanceof JSONObject object)
      return object.toMap();
    return value;
  }

  private static int firstNonWhitespace(final String s) {
    final int len = s.length();
    int i = 0;
    while (i < len && Character.isWhitespace(s.charAt(i)))
      i++;
    return i < len ? i : 0;
  }
}
