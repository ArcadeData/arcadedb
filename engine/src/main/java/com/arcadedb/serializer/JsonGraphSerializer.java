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

import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.utility.DateUtils;

import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;

public class JsonGraphSerializer extends JsonSerializer {

  private boolean    expandVertexEdges       = false;
  /**
   * Whether a vertex line carries its edge metadata at all. The RID lists {@link #expandVertexEdges} produces are
   * a diagnostic view, not part of a graph's definition: every importer rebuilds the edges from the edge records
   * themselves, and a RID does not survive a re-import into a differently laid-out database anyway - so a consumer
   * that writes them for a machine to read back is paying 2 x average-degree RIDs per vertex for something nothing
   * reads, and implying a guarantee the format cannot make (issue #7032).
   */
  private boolean    includeVertexEdgeMetadata = true;
  private JSONObject sharedJson              = null;
  private boolean    includeMetadata         = true;
  private boolean    precisionAwareTemporals = false;

  private JsonGraphSerializer() {
  }

  public static JsonGraphSerializer createJsonGraphSerializer() {
    return new JsonGraphSerializer();
  }

  public JSONObject serializeGraphElement(final Document document) {
    if (sharedJson != null)
      return serializeGraphElement(document, sharedJson);
    return serializeGraphElement(document, new JSONObject());
  }

  /** {@link #serializeGraphElement(Document)}, counted against {@code budget} while it is built, which may stop it. */
  public JSONObject serializeGraphElement(final Document document, final JsonEncodingBudget budget) {
    if (budget != null)
      budget.beginRow();
    final JSONObject json = writeGraphElement(document, sharedJson != null ? sharedJson : new JSONObject(), budget);
    if (budget != null)
      budget.end();
    return json;
  }

  public JSONObject serializeGraphElement(final Document document, final JSONObject object) {
    return writeGraphElement(document, object, null);
  }

  private JSONObject writeGraphElement(final Document document, final JSONObject object, final JsonEncodingBudget budget) {
    beginWriting(document);
    try {
      return serializeGraphElementContent(document, object, budget);
    } finally {
      endWriting();
    }
  }

  private JSONObject serializeGraphElementContent(final Document document, final JSONObject object,
      final JsonEncodingBudget budget) {
    final JSONObject properties;

    if (object.has("p")) {
      // REUSE PROPERTY OBJECT
      properties = object.getJSONObject("p");
      properties.clear();
    } else
      properties = new JSONObject();

    object.clear();
    object.put("p", properties);

    final RID rid = document.getIdentity();
    if (rid != null)
      object.put("r", rid.toString());
    final String typeName = document.getTypeName();
    if (typeName != null)
      object.put("t", typeName);

    if (budget != null) {
      // the element and its properties object
      budget.value(document);
      budget.value(properties);
      budget.openRecord();
    }

    final DocumentType type = precisionAwareTemporals ? document.getType() : null;

    for (final Map.Entry<String, Object> prop : document.toMap(includeMetadata).entrySet()) {
      Object value = prop.getValue();
      if (budget != null) {
        budget.member(prop.getKey());
        if (value instanceof Collection<?>)
          budget.value(value);
        else if (!(value instanceof Document))
          // a map is expanded by the JSON object below, which takes no budget
          countNested(value, false, budget);
      }

      if (value != null) {
        if (value instanceof Document document1)
          // a record holding itself is written as its RID inside its own element (issue #11850)
          value = isBeingWritten(document1) ? referenceTo(document1) : writeGraphElement(document1, new JSONObject(), budget);
        else if (value instanceof Collection collection) {
          final List<Object> list = new ArrayList<>();
          for (Object o : collection) {
            if (o instanceof Document document1)
              o = isBeingWritten(document1) ? referenceTo(document1) : writeGraphElement(document1, new JSONObject(), budget);
            else {
              if (budget != null)
                // a nested list or map is expanded by the JSON object below, which takes no budget
                countNested(o, false, budget);
              // same as the scalar case below: a non-finite item would otherwise be rewritten to 0 by JSONArray.put(Number)
              o = NonFiniteNumbers.encode(o);
            }
            list.add(o);
          }
          value = list;
        } else if (value instanceof Double || value instanceof Float)
          // JSON supports none of NaN / +Infinity / -Infinity: they travel as the marker strings of
          // NonFiniteNumbers, which is also what every reader of this output substitutes back.
          value = NonFiniteNumbers.encode(value);
        else if (type != null && isEncodableTemporal(value)) {
          // the declaration may sit on a supertype (issue #10865)
          final Type declared = JsonSerializer.declaredType(type, prop.getKey());
          if (declared != null)
            value = encodeTemporalForWriteBack(value, declared);
        }
      }
      properties.put(prop.getKey(), value);
    }

    setMetadata(document, object, budget);

    if (budget != null)
      budget.closeRecord();

    return object;
  }

  private void setMetadata(final Document document, final JSONObject object, final JsonEncodingBudget budget) {
    if (document instanceof Vertex vertex1) {
      final Vertex vertex = vertex1;

      if (!includeVertexEdgeMetadata)
        return;

      if (expandVertexEdges) {
        final JSONArray outEdges = new JSONArray();
        for (final Edge e : vertex.getEdges(Vertex.DIRECTION.OUT))
          outEdges.put(countedText(e.getIdentity().toString(), budget));
        object.put("o", outEdges);

        final JSONArray inEdges = new JSONArray();
        for (final Edge e : vertex.getEdges(Vertex.DIRECTION.IN))
          inEdges.put(countedText(e.getIdentity().toString(), budget));
        object.put("i", inEdges);
      } else {
        object.put("i", vertex.countEdges(Vertex.DIRECTION.IN));
        object.put("o", vertex.countEdges(Vertex.DIRECTION.OUT));
      }

    } else if (document instanceof Edge edge1) {
      final Edge edge = edge1;
      object.put("i", edge.getIn().toString());
      object.put("o", edge.getOut().toString());
    }
  }

  public boolean isIncludeVertexEdgeMetadata() {
    return includeVertexEdgeMetadata;
  }

  /**
   * See {@link #includeVertexEdgeMetadata}. Edges keep their endpoint RIDs either way - those ARE the edge.
   */
  public JsonGraphSerializer setIncludeVertexEdgeMetadata(final boolean includeVertexEdgeMetadata) {
    this.includeVertexEdgeMetadata = includeVertexEdgeMetadata;
    return this;
  }

  public boolean isExpandVertexEdges() {
    return expandVertexEdges;
  }

  public JsonGraphSerializer setExpandVertexEdges(final boolean expandVertexEdges) {
    this.expandVertexEdges = expandVertexEdges;
    return this;
  }

  public JsonGraphSerializer setSharedJson(final JSONObject json) {
    sharedJson = json;
    return this;
  }

  public JsonGraphSerializer setIncludeMetadata(final boolean includeMetadata) {
    this.includeMetadata = includeMetadata;
    return this;
  }

  /**
   * Issue #6455: when enabled, a schema-typed DATE or DATETIME_MICROS/DATETIME_NANOS property is
   * pre-converted to the encoding a schema-typed write-back path (such as {@code MutableDocument.fromMap})
   * actually decodes, instead of the epoch-millisecond number {@link JSONObject#put(String, Object)}'s
   * default temporal branch writes for every temporal:
   * <ul>
   *   <li>DATE becomes epoch DAYS ({@link DateUtils#dateToEpochDays}) - the encoding {@code Type.convert}'s
   *   {@code Number} branch reads back for a DATE property, matching the remote-wire fix of issue #4601.
   *   A DATE written as epoch millis is read back as epoch days: any date from ~August 1981 onward
   *   overflows {@code LocalDate.ofEpochDay}'s range, and the resulting exception is swallowed by
   *   {@code Type.convert}'s broad catch, silently nulling the property.</li>
   *   <li>DATETIME_MICROS/DATETIME_NANOS become an ISO-8601 string, because a raw epoch number is always
   *   decoded as MILLIS on the way back in, regardless of the column's declared precision (the {@code
   *   Number} branch of {@code Type.convert} hardcodes it) - only a parsed string carries enough digits
   *   to restore the sub-millisecond component.</li>
   * </ul>
   * Off by default: existing callers - the HTTP graph-mode query response in particular, which does not
   * write these values back through the schema-typed path this class assumes - keep writing every
   * temporal as an epoch-millis number. {@code JsonlExporterFormat} opts in because its counterpart
   * importer feeds the JSON straight back through {@code MutableDocument.fromMap}.
   */
  public JsonGraphSerializer setPrecisionAwareTemporals(final boolean precisionAwareTemporals) {
    this.precisionAwareTemporals = precisionAwareTemporals;
    return this;
  }

  /**
   * Issue #6795 (follow-up on #6455): {@code arcadedb.dateImplementation=java.util.Date} (or {@code Calendar})
   * makes the binary serializer hand back a DATE property as a {@link Date}/{@link Calendar} rather than a
   * {@link Temporal}, so the write-back encoding must recognize those too - {@link DateUtils#dateToEpochDays}
   * already handles both.
   */
  private static boolean isEncodableTemporal(final Object value) {
    return value instanceof Temporal || value instanceof Date || value instanceof Calendar;
  }

  private static Object encodeTemporalForWriteBack(final Object value, final Type propertyType) {
    if (propertyType == Type.DATE)
      return DateUtils.dateToEpochDays(value);
    if (propertyType == Type.DATETIME_MICROS || propertyType == Type.DATETIME_NANOS)
      return value.toString();
    return value;
  }
}
