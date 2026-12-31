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

import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

public class RemoteImmutableDocument extends ImmutableDocument {
  protected final RemoteDatabase      remoteDatabase;
  protected final Map<String, Object> map;
  /** Snapshot handed out by {@link #getPropertyNames()}; see there for why it is computed once. */
  private final   Set<String>         propertyNames;

  public RemoteImmutableDocument(final RemoteDatabase remoteDatabase, final Map<String, Object> attributes) {
    super(null, typeOf(remoteDatabase, attributes), null, null);
    this.remoteDatabase = remoteDatabase;

    // LinkedHashMap, not HashMap: Document.getPropertyNames() promises the order the properties were set in, and
    // the JSON the server sends preserves it (JSONObject.toMap() is itself a LinkedHashMap). Re-hashing it here is
    // the only place the order was lost, so the same record read remotely and embedded disagreed (issue #7140).
    this.map = new LinkedHashMap<>(attributes.size());

    // The same parser the projection rows use: the private one this class had put() into a null map, so every hint
    // threw, was logged as SEVERE and was lost, and it could not read an element-type suffix such as "9(6)" (#8332).
    final Map<String, RemoteDatabase.ColumnTypeHint> propTypes = RemoteDatabase.parsePropertyTypes(
        (String) attributes.get(Property.PROPERTY_TYPES_PROPERTY));

    for (Map.Entry<String, Object> entry : attributes.entrySet()) {
      final String fieldName = entry.getKey();
      if (!Property.METADATA_PROPERTIES.contains(fieldName)) {
        Object value = entry.getValue();

        final Property property = type.getPolymorphicPropertyIfExists(fieldName);
        final Type propType;
        final Type elementType;
        if (property != null) {
          propType = property.getType();
          if (property.getOfType() != null)
            elementType = Type.getTypeByName(property.getOfType());
          else if (propType == Type.LIST || propType == Type.MAP) {
            // Issue #12598: a LIST or MAP declared with no element type says nothing of its items, so the @props hint
            // names them, as it does for a schemaless field (links, non-finite numbers)
            final RemoteDatabase.ColumnTypeHint hint = propTypes.get(fieldName);
            elementType = hint != null ? hint.elementType() : null;
          } else
            elementType = null;
        } else {
          // Schemaless field: the @props hint is all there is, element type included (e.g. "dates:9(6)").
          final RemoteDatabase.ColumnTypeHint hint = propTypes.get(fieldName);
          propType = hint != null ? hint.type() : null;
          elementType = hint != null ? hint.elementType() : null;
        }

        Class javaImplementation = value != null ? value.getClass() : null;
        if (propType == Type.DATE)
          javaImplementation = remoteDatabase.getSerializer().getDateImplementation();
        else if (propType == Type.DATETIME)
          javaImplementation = remoteDatabase.getSerializer().getDateTimeImplementation();
        else if (propType != null)
          javaImplementation = propType.getDefaultJavaType();

        // convertOrKeep: this READS what the server sent, with no Database in scope and therefore no access to the
        // schema's date patterns, so a value the server formatted with a custom one cannot be typed here. Keeping it
        // hands the caller the value intact; refusing would fail the whole read over a single column (issue #8090).
        // ISSUE #4735: for LIST/MAP properties with a declared primitive ofType (e.g. `MAP OF LONG`), the JSON parser
        // hydrates nested numbers using the smallest fitting type (Integer), losing the declared schema type, so the nested
        // entries are converted to the declared ofType; the same holds for a schemaless collection whose @props hint names
        // its element type.
        // Issue #10909: a collection with a known element type is converted item by item to the client's configured
        // implementation. Converting it as a whole first, with the declared property, rebuilt a LIST OF DATE as
        // java.util.Date items (the zone-dependent midnight), which the item pass below then read as the previous day
        // wherever the zone is ahead of UTC.
        // Issue #12603: a link is bound to the remote database, as the embedded API answers it, so rid.asDocument() follows it on
        // a thread with no embedded database active
        if ((propType == Type.MAP || propType == Type.LIST) && elementType != null && (value instanceof List || value instanceof Map))
          value = convertNestedOfType(value, elementType);
        else
          value = RemoteDatabase.bindLink(remoteDatabase, Type.convertOrKeep(null, value, javaImplementation, property));

        map.put(fieldName, value);
      }
    }

    this.propertyNames = Collections.unmodifiableSet(new LinkedHashSet<>(map.keySet()));

    // The rid text over HTTP; a RID when a gRPC row carries @rid as a property, since gRPC decodes a link as one (#12195)
    final Object ridValue = attributes.get(RID_PROPERTY);
    if (ridValue instanceof RID ridObject)
      this.rid = RemoteDatabase.bindRID(remoteDatabase, ridObject);
    else if (ridValue != null)
      this.rid = remoteDatabase.newRID((String) ridValue);
    else
      this.rid = null;
  }

  /**
   * The type of the record. One of a linked database (issue #15819) is not looked up in the schema of this database, which does not have
   * it or has another type of the same name: its type has the name only, so its values are converted by the {@code @props} hints alone.
   */
  private static DocumentType typeOf(final RemoteDatabase remoteDatabase, final Map<String, Object> attributes) {
    final String typeName = (String) attributes.get(TYPE_PROPERTY);
    if (!isLinked(attributes.get(RID_PROPERTY)))
      return remoteDatabase.getSchema().getType(typeName);

    final ResultInternal record = new ResultInternal(
        Map.of("name", typeName, "buckets", List.of(), "parentTypes", List.of(), "properties", List.of(), "indexes", List.of()));
    return "v".equals(attributes.get(CAT_PROPERTY)) ?
        new RemoteVertexType(remoteDatabase, record) :
        new RemoteDocumentType(remoteDatabase, record);
  }

  /** Whether the {@code @rid} of a record, a RID or its text, belongs to a linked database. */
  public static boolean isLinked(final Object rid) {
    final RID identity = rid instanceof RID r ? r : rid instanceof String text && RID.is(text) ? new RID(text) : null;
    return identity != null && RID.linkOf(identity.getBucketId()) > 0;
  }

  @Override
  public String getTypeName() {
    return type.getName();
  }

  /**
   * A document the server sent with no {@code @rid} is an embedded document of the result: it has no identity and is equal by
   * content to another embedded document, as it is in the embedded API (issue #15280). A vertex or an edge is never embedded.
   */
  @Override
  protected boolean isEmbeddedContent() {
    return rid == null && !(this instanceof Vertex) && !(this instanceof Edge);
  }

  @Override
  public synchronized Set<String> getPropertyNames() {
    // A snapshot in insertion order, exactly as MutableDocument.getPropertyNames() returns: the contract on
    // Document.getPropertyNames() asks for both, and a keySet() view is neither (issue #7140).
    //
    // Built once in the constructor rather than copied per call: `map` is populated there and never written again -
    // this class is the IMMUTABLE record - so one unmodifiable set is already a valid snapshot for every caller and
    // repeating the copy would only be garbage. RemoteMutableDocument, which can change, inherits MutableDocument's
    // per-call copy instead.
    return propertyNames;
  }

  @Override
  public synchronized boolean has(final String propertyName) {
    return map.containsKey(propertyName);
  }

  /**
   * The inherited {@link com.arcadedb.database.ImmutableDocument#propertiesAsMap()} deserializes from a binary buffer
   * and answers an empty map when there is no database to load one from - which is always the case here. Reading the
   * properties this record already holds, in the order the server sent them, keeps the same answer as
   * {@link #toMap(boolean)} and {@link #getPropertyNames()} (issue #7140).
   */
  @Override
  public synchronized Map<String, Object> propertiesAsMap() {
    // A copy, like RemoteImmutableVertex's override: `map` is not written after construction today, so a view would
    // be correct, but two siblings answering the same call with a view and with a copy is the kind of difference
    // that only shows up once one of them starts mutating.
    return new LinkedHashMap<>(map);
  }

  public synchronized Object get(final String propertyName) {

    return map.get(propertyName);
  }

  @Override
  public synchronized Object getIfPresent(final String propertyName, final Object absentValue) {
    final Object value = map.get(propertyName);
    return value != null || map.containsKey(propertyName) ? value : absentValue;
  }

  @Override
  public synchronized MutableDocument modify() {
    return new RemoteMutableDocument(this);
  }

  @Override
  public synchronized Map<String, Object> toMap(final boolean includeMetadata) {
    final Map<String, Object> result = new LinkedHashMap<>(map);
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      result.put(TYPE_PROPERTY, getTypeName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  @Override
  public synchronized JSONObject toJSON(final boolean includeMetadata) {
    final JSONObject result = new JsonSerializer(database).map2json(map, type, includeMetadata);
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      result.put(TYPE_PROPERTY, getTypeName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  @Override
  public DocumentType getType() {
    return type;
  }

  @Override
  public Database getDatabase() {
    throw new UnsupportedOperationException("Embedded Database API not supported in remote database");
  }

  @Override
  public Binary getBuffer() {
    throw new UnsupportedOperationException("Raw buffer API not supported in remote database");
  }

  @Override
  public void reload() {
    throw new UnsupportedOperationException("Unable to reload an immutable document");
  }

  /**
   * Through the driver: the inherited {@code delete()} calls the embedded {@code database}, which a remote record does not have,
   * and failed with a {@link NullPointerException} for every record (issue #10230).
   */
  @Override
  public void delete() {
    remoteDatabase.deleteRecord(this);
  }

  @Override
  protected boolean checkForLazyLoading() {
    return false;
  }

  /**
   * Converts the entries of a LIST/MAP value to the declared primitive {@code ofType}. If {@code ofType} is null or not a
   * primitive type (e.g. it references a document type), the value is returned unchanged.
   */
  private Object convertNestedOfType(final Object value, final Type ofType) {
    if (value == null || ofType == null)
      // NOT A PRIMITIVE TYPE (E.G. AN EMBEDDED DOCUMENT TYPE): NOTHING TO CONVERT
      return value;

    Class<?> javaType = ofType.getDefaultJavaType();
    if (ofType == Type.DATE)
      javaType = remoteDatabase.getSerializer().getDateImplementation();
    else if (ofType == Type.DATETIME)
      javaType = remoteDatabase.getSerializer().getDateTimeImplementation();

    if (value instanceof Map<?, ?> mapValue) {
      final Map<Object, Object> converted = new LinkedHashMap<>(mapValue.size());
      for (final Map.Entry<?, ?> entry : mapValue.entrySet())
        converted.put(entry.getKey(), RemoteDatabase.bindLink(remoteDatabase, Type.convertOrKeep(null, entry.getValue(), javaType)));
      return converted;
    } else if (value instanceof List<?> listValue) {
      final List<Object> converted = new ArrayList<>(listValue.size());
      for (final Object item : listValue)
        converted.add(RemoteDatabase.bindLink(remoteDatabase, Type.convertOrKeep(null, item, javaType)));
      return converted;
    }

    return value;
  }
}
