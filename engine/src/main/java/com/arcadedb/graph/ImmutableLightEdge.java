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
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.serializer.json.JSONObject;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

public class ImmutableLightEdge extends ImmutableDocument implements LightEdge {
  private final RID out;
  private final RID in;

  /**
   * Builds a lightweight edge over the endpoints it connects. The identity is derived here rather than supplied by the
   * caller so that every construction site gets a {@link LightEdgeRID} - a caller-supplied {@code #bucket:-1} marker
   * would be shared by every lightweight edge of the type and would collapse them all into one in any dedup set.
   *
   * @param edgeTypeBucketId first bucket of the edge type, the tag the edge-list chunk stores to name the type
   */
  public ImmutableLightEdge(final Database graph, final DocumentType type, final int edgeTypeBucketId, final RID out,
                            final RID in) {
    this(graph, type, new LightEdgeRID(graph, edgeTypeBucketId, out, in));
  }

  /** Builds the edge {@code identity} names, for a subclass that has its own kind of identity. */
  protected ImmutableLightEdge(final Database graph, final DocumentType type, final LightEdgeRID identity) {
    super(graph, type, identity, null);
    this.out = identity.getOutRID();
    this.in = identity.getInRID();
  }

  /**
   * Builds the edge as it is read off the edge list of {@code direction} at {@code position} of {@code segment}, so
   * that its identity can tell it from a twin of the same triple (see {@link LightEdgeRID#getOccurrence()}).
   */
  public ImmutableLightEdge(final Database graph, final DocumentType type, final int edgeTypeBucketId, final RID out,
                            final RID in, final RID segment, final int position, final Vertex.DIRECTION direction) {
    this(graph, type, edgeTypeBucketId, out, in, segment, position, direction, -1, null);
  }

  /**
   * Same as above, for an iteration that offers the census of the list it reads (see {@link LightEdgeCensus}), so that
   * resolving the occurrence of many of its edges walks the list once rather than once per edge.
   */
  ImmutableLightEdge(final Database graph, final DocumentType type, final int edgeTypeBucketId, final RID out,
      final RID in, final RID segment, final int position, final Vertex.DIRECTION direction, final int chunkUsed,
      final LightEdgeCensus census) {
    this(graph, type, edgeTypeBucketId, out, in);
    // THE PRIMARY CONSTRUCTOR ALWAYS BUILDS A LightEdgeRID
    ((LightEdgeRID) getIdentity()).readFrom(segment, position, direction, chunkUsed, census);
  }

  @Override
  public Object get(final String propertyName) {
    return null;
  }

  /**
   * A lightweight edge has no record content, so it has no properties either. Without this the inherited
   * implementation handed the {@code null} buffer to the serializer, which swallowed the resulting NPE and logged
   * "Possible corrupted record" at SEVERE for a record that is not corrupted and has nothing to read.
   */
  @Override
  public boolean has(final String propertyName) {
    return false;
  }

  @Override
  public Object getIfPresent(final String propertyName, final Object absentValue) {
    return absentValue;
  }

  @Override
  public Binary locateProperties(final int[] slotByNameId, final int[] positions, final int wanted) {
    // NO CONTENT TO LOCATE IN: THE CALLER ASKS getIfPresent(), WHICH ANSWERS EVERY PROPERTY ABSENT
    return null;
  }

  /**
   * A lightweight edge has no record, so there is nothing to make mutable. A caller of {@code modify()} on an edge is about to
   * change a property (SET, REMOVE, UPDATE, onMatchProps), and {@code modify()} cannot know that the change turns out to be empty,
   * so it is refused like any property write on a lightweight edge (issue #12871).
   */
  public MutableEdge modify() {
    throw GraphEngine.lightweightEdgeCannotHaveProperties(getTypeName());
  }


  /**
   * The mark the endpoints of this edge are looked up with: the walk's that reached this edge, whose references they are, or one
   * taken now for an edge the caller looked up itself (issue #11713, see {@link DatabaseInternal#lookupThroughGraph(RID, char)}).
   */
  private char endpointMark() {
    final char walkMark = getReachedAtCommit();
    return walkMark != 0 ? walkMark : database.graphWalkMark();
  }
  @Override
  public RID getOut() {
    checkForLazyLoading();
    return out;
  }

  @Override
  public Vertex getOutVertex() {
    checkForLazyLoading();
    return (Vertex) database.lookupThroughGraph(out, endpointMark());
  }

  @Override
  public RID getIn() {
    checkForLazyLoading();
    return in;
  }

  @Override
  public Vertex getInVertex() {
    checkForLazyLoading();
    return (Vertex) database.lookupThroughGraph(in, endpointMark());
  }

  @Override
  public Vertex getVertex(final Vertex.DIRECTION iDirection) {
    checkForLazyLoading();
    if (iDirection == Vertex.DIRECTION.OUT)
      return (Vertex) database.lookupThroughGraph(out, endpointMark());
    else
      return (Vertex) database.lookupThroughGraph(in, endpointMark());
  }

  @Override
  public Set<String> getPropertyNames() {
    return Collections.emptySet();
  }

  @Override
  public byte getRecordType() {
    return Edge.RECORD_TYPE;
  }

  @Override
  protected boolean checkForLazyLoading() {
    return false;
  }

  @Override
  public Map<String, Object> toMap(final boolean includeMetadata) {
    return includeMetadata ? lightEdgeMetadata() : new LinkedHashMap<>();
  }

  @Override
  public Map<String, Object> toMapReportingDamage(final String[] damage) {
    return new LinkedHashMap<>();
  }

  @Override
  public Edge asEdge() {
    return this;
  }

  @Override
  public Edge asEdge(final boolean loadContent) {
    return this;
  }

  /**
   * Built without going through the inherited implementation for the same reason as {@link #has}: there is no buffer
   * to deserialize the properties from, and there are no properties to deserialize.
   */
  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    return includeMetadata ? new JSONObject(lightEdgeMetadata()) : new JSONObject();
  }

  @Override
  public String toString() {
    final StringBuilder buffer = new StringBuilder();
    buffer.append(out.toString());
    buffer.append("<->");
    buffer.append(in.toString());
    return buffer.toString();
  }
}
