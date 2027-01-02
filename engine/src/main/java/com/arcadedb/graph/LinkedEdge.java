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
package com.arcadedb.graph;

import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.schema.Property;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.json.JSONObject;

import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * An edge of a linked database (issue #15819). It is bound to that database, so its properties are read there, while its identity and its
 * endpoints are the ones seen from the source database. Its record is read when something asks for its content, as for a local edge.
 * Read-only.
 */
public class LinkedEdge extends ImmutableDocument implements Edge {
  private final DatabaseInternal   source;
  /** The edge as the linked database reads it */
  private       Edge               origin;
  private final UnaryOperator<RID> linked;

  /** @param linked gives a RID of the linked database as seen from the source one */
  public LinkedEdge(final DatabaseInternal source, final DatabaseInternal target, final UnaryOperator<RID> linked, final Edge origin) {
    super(target, origin.getType(), identity(source, linked.apply(origin.getIdentity())), null);
    this.source = source;
    this.origin = origin;
    this.linked = linked;
  }

  /** {@code edge}, read from an edge list of the linked database, as seen from the source one. */
  static Edge of(final DatabaseInternal source, final DatabaseInternal target, final UnaryOperator<RID> linked, final Edge edge) {
    if (RID.linkOf(edge.getIdentity().getBucketId()) > 0)
      // STORED IN A THIRD DATABASE, OR IN THE SOURCE ONE, AND KNOWN TO THE TARGET BY THE VERTEX IT ENDS IN: READ WHERE IT IS
      return (Edge) source.lookupByRID(linked.apply(edge.getIdentity()), true);
    return edge instanceof LightEdge ?
        new LinkedLightEdge(source, target, linked, edge) :
        new LinkedEdge(source, target, linked, edge);
  }

  /** The database the record is seen from: its RIDs, and the ones it gives, are of that one. */
  @Override
  public Database getDatabase() {
    return source;
  }

  private static RID identity(final DatabaseInternal source, final RID rid) {
    return new DatabaseRID(source, rid.getBucketId(), rid.getPosition());
  }

  @Override
  protected synchronized boolean checkForLazyLoading() {
    final boolean load = buffer == null;
    if (load) {
      final Binary content = DatabaseLinks.contentOf(source, (DatabaseInternal) database, rid, origin);
      content.position(Binary.BYTE_SERIALIZED_SIZE);
      BinarySerializer.readGraphPointer(database, content);
      BinarySerializer.readGraphPointer(database, content);
      propertiesStartingPosition = content.position();
      buffer = content;
    }
    buffer.position(propertiesStartingPosition);
    return load;
  }

  @Override
  public byte getRecordType() {
    return Edge.RECORD_TYPE;
  }

  @Override
  public RID getOut() {
    return linked.apply(DatabaseLinks.readAsCaller(source, (DatabaseInternal) database, origin::getOut));
  }

  @Override
  public RID getIn() {
    return linked.apply(DatabaseLinks.readAsCaller(source, (DatabaseInternal) database, origin::getIn));
  }

  @Override
  public Vertex getOutVertex() {
    return (Vertex) source.lookupByRID(getOut(), true);
  }

  @Override
  public Vertex getInVertex() {
    return (Vertex) source.lookupByRID(getIn(), true);
  }

  @Override
  public Vertex getVertex(final Vertex.DIRECTION direction) {
    return direction == Vertex.DIRECTION.OUT ? getOutVertex() : getInVertex();
  }

  @Override
  public Object get(final String propertyName) {
    if (Property.IN_PROPERTY.equals(propertyName))
      return getIn();
    if (Property.OUT_PROPERTY.equals(propertyName))
      return getOut();
    return super.get(propertyName);
  }

  @Override
  public Edge asEdge() {
    return this;
  }

  @Override
  public Edge asEdge(final boolean loadContent) {
    if (loadContent)
      checkForLazyLoading();
    return this;
  }

  @Override
  public Map<String, Object> toMap(final boolean includeMetadata) {
    final Map<String, Object> map = super.toMap(includeMetadata);
    if (includeMetadata) {
      map.put(Property.CAT_PROPERTY, "e");
      map.put(Property.IN_PROPERTY, getIn());
      map.put(Property.OUT_PROPERTY, getOut());
    }
    return map;
  }

  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    final JSONObject json = super.toJSON(includeMetadata);
    if (includeMetadata)
      json.put(Property.CAT_PROPERTY, "e").put(Property.IN_PROPERTY, getIn()).put(Property.OUT_PROPERTY, getOut());
    return json;
  }

  @Override
  public synchronized void reload() {
    if (rid.getPosition() >= 0 && DatabaseLinks.lookupOrNull(source, rid) instanceof LinkedEdge current) {
      origin = current.origin;
      // LOADED AGAIN BY THE NEXT READ OF A PROPERTY
      buffer = null;
    }
  }

  @Override
  public MutableEdge modify() {
    throw DatabaseLinks.readOnly("Modifying", rid);
  }

  @Override
  public void delete() {
    throw DatabaseLinks.readOnly("Deleting", rid);
  }
}
