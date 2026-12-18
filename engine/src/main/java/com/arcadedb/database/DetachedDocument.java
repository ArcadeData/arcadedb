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
package com.arcadedb.database;

import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.arcadedb.schema.Property.RID_PROPERTY;

/**
 * Detached document instances are generated from a document and can be accessed outside a transaction.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class DetachedDocument extends BaseDocument {
  protected     Map<String, Object> map;
  /** Whether the source is an embedded document or a copy of one: such a copy has no identity and is equal by content (#15280). */
  private final boolean             embeddedContent;

  protected DetachedDocument(final Document source) {
    super(null, source.getType(), source.getIdentity(), null);
    this.embeddedContent = isEmbeddedContent(source);
    init(source);
  }

  /**
   * Internal partial detach: wraps an already-built property map WITHOUT copying the whole source document.
   * Used by {@link DocumentIndexer} to snapshot only the indexed property values of a record updated inside a
   * transaction (issue #4935), avoiding the full-document copy of {@link Document#detach()} on every update.
   */
  protected DetachedDocument(final Document source, final Map<String, Object> properties) {
    super(null, source.getType(), source.getIdentity(), null);
    this.embeddedContent = isEmbeddedContent(source);
    this.map = properties;
  }

  private static boolean isEmbeddedContent(final Document source) {
    return source.getIdentity() == null && source instanceof BaseRecord record && record.isEmbeddedContent();
  }

  @Override
  protected boolean isEmbeddedContent() {
    return embeddedContent;
  }

  private void init(final Document sourceDocument) {
    this.map = new LinkedHashMap<>();
    final Map<String, Object> sourceMap = sourceDocument.propertiesAsMap();
    for (final Map.Entry<String, Object> entry : sourceMap.entrySet()) {

      Object value = entry.getValue();

      if (value instanceof List<?> list)
        value = detachEmbeddedItems(list);
      else if (value instanceof Map<?, ?> subMap)
        value = detachEmbeddedValues(subMap);
      else if (value instanceof EmbeddedDocument document)
        value = document.detach();

      this.map.put(entry.getKey(), value);
    }
  }

  /**
   * The list with its embedded documents detached, in a copy: the list may be the source's own (a {@link MutableDocument} hands out its
   * values), which used to be left holding the detached copies instead of its embedded documents (found with issue #15280). A list
   * with no embedded document is kept as it is, as before.
   */
  private static List<?> detachEmbeddedItems(final List<?> list) {
    List<Object> copy = null;
    for (int i = 0; i < list.size(); i++) {
      final Object item = list.get(i);
      if (item instanceof EmbeddedDocument document) {
        if (copy == null)
          copy = new ArrayList<>(list);
        copy.set(i, document.detach());
      }
    }
    return copy != null ? copy : list;
  }

  /** The map counterpart of {@link #detachEmbeddedItems(List)}. */
  private static Map<?, ?> detachEmbeddedValues(final Map<?, ?> map) {
    Map<Object, Object> copy = null;
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      if (entry.getValue() instanceof EmbeddedDocument document) {
        if (copy == null)
          copy = new LinkedHashMap<>(map);
        copy.put(entry.getKey(), document.detach());
      }
    }
    return copy != null ? copy : map;
  }

  @Override
  public synchronized MutableDocument modify() {
    throw new UnsupportedOperationException(
        "Detached document cannot be modified. Get a new regular object from the database by its id to modify it");
  }

  /**
   * The category this record belongs to, read from its SCHEMA TYPE rather than hardcoded to {@code "d"}.
   * {@link BaseDocument#detach()} is what produces this class, and it produces one for a vertex and an edge as
   * much as for a document - so answering {@code "d"} for all three said a detached vertex was a document, which
   * is the one thing {@code @cat} exists to say. {@link com.arcadedb.serializer.JsonSerializer} has always read
   * the schema type for a detached record, so the two serializations of the same object disagreed (found in the
   * review of issue #7895).
   * <p>
   * {@code @in} / {@code @out} are deliberately NOT added for a detached edge: a detached record holds the
   * property map it was built from and no endpoints, so there is nothing truthful to put there.
   */
  private String category() {
    if (type instanceof VertexType)
      return "v";
    if (type instanceof EdgeType)
      return "e";
    return "d";
  }

  @Override
  public synchronized Map<String, Object> toMap(final boolean includeMetadata) {
    // LinkedHashMap (not HashMap) so iteration order matches getPropertyNames() (this same
    // LinkedHashMap-backed map's keySet()) — see MutableDocument.toMap() for the same fix (#6472).
    final Map<String, Object> result = new LinkedHashMap<>(map);
    if (includeMetadata) {
      result.put(Property.CAT_PROPERTY, category());
      result.put(Property.TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  /**
   * The properties this copy holds, as {@link #toMap(boolean)} without the metadata. It used to answer an empty map, so a detached copy
   * of a detached document had no property at all (found with issue #15280).
   */
  @Override
  public synchronized Map<String, Object> propertiesAsMap() {
    return map != null ? Collections.unmodifiableMap(map) : Map.of();
  }

  @Override
  public synchronized JSONObject toJSON(final boolean includeMetadata) {
    final JSONObject result = new JsonSerializer(database).map2json(map, type, includeMetadata);
    if (includeMetadata) {
      result.put(Property.CAT_PROPERTY, category());
      result.put(Property.TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  @Override
  public synchronized boolean has(final String propertyName) {
    return map.containsKey(propertyName);
  }

  public synchronized Object get(final String propertyName) {
    return map.get(propertyName);
  }

  @Override
  public void setBuffer(final Binary buffer) {
    throw new UnsupportedOperationException("setBuffer");
  }

  @Override
  public synchronized String toString() {
    final StringBuilder result = new StringBuilder(256);
    if (rid != null)
      result.append(rid);
    if (type != null) {
      result.append('@');
      result.append(type.getName());
    }
    result.append('[');
    if (map == null) {
      result.append('?');
    } else {
      int i = 0;
      for (final Map.Entry<String, Object> entry : map.entrySet()) {
        if (i > 0)
          result.append(',');

        result.append(entry.getKey());
        result.append('=');
        result.append(entry.getValue());
        i++;
      }
    }
    result.append(']');
    return result.toString();
  }

  /**
   * {@inheritDoc}
   * <p>
   * A copy, for the same reason as {@link MutableDocument#getPropertyNames()}: this is the one {@link Document}
   * accessor whose two implementations disagreed on whether the caller was holding a snapshot or a live view of the
   * record's own key set (issue #6818).
   */
  @Override
  public synchronized Set<String> getPropertyNames() {
    return Collections.unmodifiableSet(new LinkedHashSet<>(map.keySet()));
  }

  @Override
  public void reload() {
    map = null;
    buffer = null;
    super.reload();
    init(this);
  }
}
