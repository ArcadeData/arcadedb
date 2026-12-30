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

import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.JavaBinarySerializer;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;

import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;

public abstract class BaseDocument extends BaseRecord implements Document, DocumentInternal, Serializable, Externalizable {
  // replaced by useCurrentType() alone
  protected       DocumentType type;
  protected       int          propertiesStartingPosition = 1;

  protected BaseDocument(final Database database, final DocumentType type, final RID rid, final Binary buffer) {
    super(database, rid, buffer);
    this.type = type;
  }

  @Override
  public Document asDocument() {
    return this;
  }

  @Override
  public Document asDocument(final boolean loadContent) {
    return this;
  }

  @Override
  public DetachedDocument detach() {
    return new DetachedDocument(this);
  }

  @Override
  public String getString(final String propertyName) {
    return (String) Type.convert(database, get(propertyName), String.class);
  }

  @Override
  public Boolean getBoolean(final String propertyName) {
    return (Boolean) Type.convert(database, get(propertyName), Boolean.class);
  }

  @Override
  public Byte getByte(final String propertyName) {
    return (Byte) Type.convert(database, get(propertyName), Byte.class);
  }

  @Override
  public Short getShort(final String propertyName) {
    return (Short) Type.convert(database, get(propertyName), Short.class);
  }

  @Override
  public Integer getInteger(final String propertyName) {
    return (Integer) Type.convert(database, get(propertyName), Integer.class);
  }

  @Override
  public Long getLong(final String propertyName) {
    return (Long) Type.convert(database, get(propertyName), Long.class);
  }

  @Override
  public Float getFloat(final String propertyName) {
    return (Float) Type.convert(database, get(propertyName), Float.class);
  }

  @Override
  public Double getDouble(final String propertyName) {
    return (Double) Type.convert(database, get(propertyName), Double.class);
  }

  @Override
  public BigDecimal getDecimal(final String propertyName) {
    return (BigDecimal) Type.convert(database, get(propertyName), BigDecimal.class);
  }

  // convertOrNull(), not convert(), for the date/time accessors below: these READ a value the record already holds,
  // so a stored value this accessor cannot express keeps answering null rather than throwing, exactly as it did
  // before issue #8090 made convert() strict. That change is aimed at the WRITE path, where answering null silently
  // empties a column the caller meant to fill; a reader asking for one shape and finding another loses nothing,
  // since the value is still there under get(). The numeric accessors are deliberately left on convert(): they have
  // always raised NumberFormatException for an unreadable value, and this is not the change to flip that.

  @Override
  public Date getDate(final String propertyName) {
    return (Date) Type.convertOrNull(database, get(propertyName), Date.class);
  }

  public Calendar getCalendar(final String propertyName) {
    return (Calendar) Type.convertOrNull(database, get(propertyName), Calendar.class);
  }

  public LocalDate getLocalDate(final String propertyName) {
    return (LocalDate) Type.convertOrNull(database, get(propertyName), LocalDate.class, declaredProperty(propertyName));
  }

  public LocalDateTime getLocalDateTime(final String propertyName) {
    return (LocalDateTime) Type.convertOrNull(database, get(propertyName), LocalDateTime.class, declaredProperty(propertyName));
  }

  public ZonedDateTime getZonedDateTime(final String propertyName) {
    return (ZonedDateTime) Type.convertOrNull(database, get(propertyName), ZonedDateTime.class, declaredProperty(propertyName));
  }

  public Instant getInstant(final String propertyName) {
    return (Instant) Type.convertOrNull(database, get(propertyName), Instant.class, declaredProperty(propertyName));
  }

  /** The schema property behind {@code propertyName}, or null when it declares none or this record has no type (issue #11335). */
  private Property declaredProperty(final String propertyName) {
    return type != null ? type.getPropertyIfExists(propertyName) : null;
  }

  @Override
  public byte[] getBinary(final String propertyName) {
    return (byte[]) Type.convert(database, get(propertyName), byte[].class);
  }

  @Override
  public Map<String, Object> getMap(final String propertyName) {
    return (Map<String, Object>) Type.convert(database, get(propertyName), Map.class);
  }

  @Override
  public <T> List<T> getList(final String propertyName) {
    return (List<T>) Type.convert(database, get(propertyName), List.class);
  }

  @Override
  public EmbeddedDocument getEmbedded(final String propertyName) {
    return (EmbeddedDocument) Type.convert(database, get(propertyName), EmbeddedDocument.class);
  }

  public DocumentType getType() {
    return type;
  }

  /**
   * Called before a write asks the type anything. A schema load, which is how a follower gets the changes of its leader, publishes new
   * type instances, and a record loaded or created before keeps the one it has: its constraints, triggers and defaults would be the ones
   * of then (issue #16329). One volatile read when the type was not replaced. For the engine: an application has no need to call it.
   */
  public void useCurrentType() {
    if (type instanceof LocalDocumentType local) {
      final LocalDocumentType current = local.getCurrent(rid);
      // written only when it changes: an immutable record can be shared between threads
      if (current != local)
        type = current;
    }
  }

  @Override
  public int getPropertiesStartingPosition() {
    return propertiesStartingPosition;
  }

  /**
   * The name of this record's type, or {@code null} for a record read from a bucket no type owns any more
   * ({@code ALTER TYPE ... BUCKET -x} leaves the records in place, issue #11335).
   */
  public String getTypeName() {
    return type != null ? type.getName() : null;
  }

  @Override
  public byte getRecordType() {
    return RECORD_TYPE;
  }

  /**
   * Re-derives the fixed prefix of a <b>freshly installed</b> buffer and leaves the buffer on the first byte of the
   * properties section, updating {@link #propertiesStartingPosition} to match. {@link #reload()} is its only caller,
   * deliberately: the already-materialised read path only has to move a cursor, and re-deriving the prefix there would
   * charge every property read of every vertex and edge for a prefix parse and two RID allocations.
   * <p>
   * A plain document has no prefix beyond the record-type byte, so the inherited {@code propertiesStartingPosition} of
   * 1 already describes any buffer of this shape and seeking to it is enough. The shapes that do carry a prefix - a
   * vertex with its two edge-list head pointers, an edge with its out/in RIDs - override this to read the prefix out of
   * the <i>current</i> buffer instead of trusting a field that described the previous one. Without that, a
   * {@link #reload()} left the parsed prefix pointing at the pre-reload content: the vertex kept answering with the
   * edges it had before the reload (issue #5771), and an edge whose replacement buffer had shorter compressed RIDs kept
   * a {@code propertiesStartingPosition} pointing past its own properties.
   */
  protected void parseRecordPrefix(final Binary content) {
    content.position(propertiesStartingPosition);
  }

  @Override
  public void reload() {
    super.reload();
    // READ THE FIELD ONCE AND HAND THE PREFIX PARSER THE SAME BUFFER THE CHECK SAW: A CONCURRENT reload() ON A SHARED
    // RECORD INSTANCE COULD OTHERWISE NULL IT IN BETWEEN
    final Binary content = buffer;
    if (content != null)
      parseRecordPrefix(content);
  }

  /** Writes the identity, the properties and, for a vertex or an edge, its graph pointers. See {@link JavaBinarySerializer} for the contract. */
  @Override
  public void writeExternal(final ObjectOutput out) throws IOException {
    JavaBinarySerializer.writeExternal(this, out);
  }

  /**
   * Reads what {@link #writeExternal} wrote into THIS record, which the caller has to have created for the type, bound to the
   * database ({@code database.newDocument("Type")}). {@code ObjectInputStream.readObject} cannot build a record from scratch, so
   * it is not a way in; see {@link JavaBinarySerializer} (issue #9842).
   */
  @Override
  public void readExternal(final ObjectInput in) throws IOException {
    JavaBinarySerializer.readExternal(this, in);
  }

  @Override
  public JSONObject toJSON(final String... includeProperties) {
    return new JsonSerializer(database).map2json(propertiesAsMap(), type, false, includeProperties);
  }
}
