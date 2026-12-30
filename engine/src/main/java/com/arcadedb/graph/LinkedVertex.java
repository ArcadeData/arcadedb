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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.LinkedBinary;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;

/**
 * A vertex of a linked database (issue #15819). It is bound to that database, so its properties and edge lists are read there, while its
 * identity and the ones of its edges and neighbours are the ones seen from the source database. Read-only.
 * <p>
 * It is deliberately not a {@link VertexInternal}: the graph engine of the source database would look its edge lists up among its own
 * records, and answer with the wrong edges or none. Code that wants the edge lists of a {@link VertexInternal} falls back to the vertex API
 * for this one, as it does for the vertices of an analytical view.
 */
public class LinkedVertex extends ImmutableDocument implements Vertex {
  private final DatabaseInternal source;
  /** The vertex as the linked database reads it */
  private       Vertex           origin;

  public LinkedVertex(final DatabaseInternal source, final DatabaseInternal target, final RID rid, final Vertex origin,
      final LinkedBinary content) {
    super(target, origin.getType(), new DatabaseRID(source, rid.getBucketId(), rid.getPosition()), content);
    this.source = source;
    this.origin = origin;
    ImmutableVertex.checkEdgePointersPrefix(content, rid);
    this.propertiesStartingPosition = ImmutableVertex.PROPERTIES_OFFSET;
  }

  @Override
  public byte getRecordType() {
    return Vertex.RECORD_TYPE;
  }

  @Override
  public IterableGraph<Edge> getEdges() {
    return getEdges(DIRECTION.BOTH);
  }

  @Override
  public IterableGraph<Edge> getEdges(final DIRECTION direction, final String... edgeTypes) {
    final String[] types = typesOfTheTarget(direction, edgeTypes);
    return iterable(direction, edgeTypes, Edge.class, () -> withPending(getEdges(edgesOfOrigin(direction, types)), direction, edgeTypes));
  }

  /** The edges {@code walk} reads from this vertex in the linked database, as seen from the source one. */
  Iterator<Edge> getEdges(final Function<Vertex, Iterator<Edge>> walk) {
    return new LinkedIterator<>(source, (DatabaseInternal) database, () -> walk.apply(origin), edge -> LinkedEdge.of(source, (DatabaseInternal) database, this::linked, edge));
  }

  /** What {@code count} counts on this vertex in the linked database, read as the caller. */
  long count(final ToLongFunction<Vertex> count) {
    return read(() -> count.applyAsLong(origin));
  }

  /**
   * {@code edges}, read from this vertex in {@code direction}, with the ones the open transaction of the source database added to it and without
   * the ones it deleted: the commit writes them in the linked database.
   */
  Iterator<Edge> withPending(final Iterator<Edge> edges, final DIRECTION direction, final String... edgeTypes) {
    final Pair<Collection<LinkedCommit.Change>, Collection<RID>> pending = direction == DIRECTION.OUT ? null : LinkedCommit.pendingOf(source, rid);
    if (pending == null)
      return edges;
    final Collection<RID> removed = pending.getSecond();
    final MultiIterator<Edge> result = new MultiIterator<>();
    if (removed.isEmpty())
      result.addIterator(edges);
    else
      // ENTRY BY ENTRY: ONE WHOSE RID WAS GIVEN TO A NEWER EDGE STILL RESOLVES
      result.addIterator(new Iterator<Edge>() {
        private Edge next;

        @Override
        public boolean hasNext() {
          while (next == null && edges.hasNext()) {
            final Edge edge = edges.next();
            if (!removed.contains(edge.getIdentity()))
              next = edge;
          }
          return next != null;
        }

        @Override
        public Edge next() {
          if (!hasNext())
            throw new NoSuchElementException();
          final Edge edge = next;
          next = null;
          return edge;
        }
      });
    result.addIterator(added(pending.getFirst(), edgeTypes).iterator());
    return result;
  }

  private List<Edge> added(final Collection<LinkedCommit.Change> changes, final String[] edgeTypes) {
    final List<Edge> added = new ArrayList<>(changes.size());
    for (final LinkedCommit.Change change : changes) {
      final Edge edge = (Edge) source.lookupByRID(change.edge(), true);
      if (isOfTypes(edge, edgeTypes))
        added.add(edge);
    }
    return added;
  }

  /**
   * The source vertices the incoming list names, as the linked database knows them, without the entries of the edges in {@code removed}. The
   * entries are followed and no edge is read, as the count and the neighbours of any vertex do.
   */
  private Iterator<RID> incomingEntries(final Collection<RID> removed, final String[] types) {
    final EdgeEntryRIDIterator entries = ((DatabaseInternal) database).getGraphEngine()
        .getConnectedVertexEntries((VertexInternal) origin, DIRECTION.IN, types);
    if (removed.isEmpty())
      return entries;
    return new Iterator<>() {
      private RID next;

      @Override
      public boolean hasNext() {
        while (next == null && entries.hasNext()) {
          final RID vertex = entries.next();
          if (!removed.contains(linked(entries.getEdgeRID())))
            next = vertex;
        }
        return next != null;
      }

      @Override
      public RID next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final RID vertex = next;
        next = null;
        return vertex;
      }
    };
  }

  private static boolean isOfTypes(final Edge edge, final String[] edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return true;
    for (final String edgeType : edgeTypes)
      if (edgeType != null && edge.getType().instanceOf(edgeType))
        return true;
    return false;
  }

  boolean hasPending(final DIRECTION direction) {
    return direction != DIRECTION.OUT && LinkedCommit.pendingOf(source, rid) != null;
  }

  @Override
  public IterableGraph<Vertex> getVertices() {
    return getVertices(DIRECTION.BOTH);
  }

  @Override
  public IterableGraph<Vertex> getVertices(final DIRECTION direction, final String... edgeTypes) {
    return iterable(direction, edgeTypes, Vertex.class, () -> {
      final Iterator<RID> neighbours = getConnectedVertexRIDs(direction, edgeTypes).iterator();
      return new Iterator<>() {
        private Vertex next;

        @Override
        public boolean hasNext() {
          while (next == null && neighbours.hasNext())
            try {
              next = (Vertex) source.lookupByRID(neighbours.next(), true);
            } catch (final RecordNotFoundException e) {
              // SKIP, AS A LOCAL TRAVERSAL DOES
            }
          return next != null;
        }

        @Override
        public Vertex next() {
          if (!hasNext())
            throw new NoSuchElementException();
          final Vertex vertex = next;
          next = null;
          return vertex;
        }
      };
    });
  }

  @Override
  public Iterable<RID> getConnectedVertexRIDs(final DIRECTION direction, final String... edgeTypes) {
    final String[] types = typesOfTheTarget(direction, edgeTypes);
    if (hasPending(direction))
      return () -> {
        final MultiIterator<RID> neighbours = new MultiIterator<>();
        if (direction == DIRECTION.BOTH)
          neighbours.addIterator(getConnectedVertexRIDs(DIRECTION.OUT, edgeTypes).iterator());
        final Pair<Collection<LinkedCommit.Change>, Collection<RID>> pending = LinkedCommit.pendingOf(source, rid);
        if (types != null)
          neighbours.addIterator(new LinkedIterator<>(source, (DatabaseInternal) database,
              () -> incomingEntries(pending != null ? pending.getSecond() : List.of(), types), this::linked));
        if (pending != null)
          neighbours.addIterator(added(pending.getFirst(), edgeTypes).stream().map(Edge::getOut).iterator());
        return neighbours;
      };
    if (types == null)
      return Collections.emptyList();
    return () -> new LinkedIterator<>(source, (DatabaseInternal) database, () -> origin.getConnectedVertexRIDs(direction, types).iterator(), this::linked);
  }

  @Override
  public long countEdges(final DIRECTION direction, final String... edgeTypes) {
    final String[] types = typesOfTheTarget(direction, edgeTypes);
    if (hasPending(direction)) {
      long count = direction == DIRECTION.BOTH ? countEdges(DIRECTION.OUT, edgeTypes) : 0L;
      final Pair<Collection<LinkedCommit.Change>, Collection<RID>> pending = LinkedCommit.pendingOf(source, rid);
      if (types != null)
        count += read(() -> {
          if (pending.getSecond().isEmpty())
            return origin.countEdges(DIRECTION.IN, types);
          long entries = 0L;
          for (final Iterator<RID> incoming = incomingEntries(pending.getSecond(), types); incoming.hasNext(); incoming.next())
            ++entries;
          return entries;
        });
      return count + added(pending.getFirst(), edgeTypes).size();
    }
    return types == null ? 0L : read(() -> origin.countEdges(direction, types));
  }

  @Override
  public boolean isConnectedTo(final Identifiable toVertex) {
    return isConnectedTo(toVertex, DIRECTION.BOTH);
  }

  @Override
  public boolean isConnectedTo(final Identifiable toVertex, final DIRECTION direction) {
    return isConnectedTo(toVertex, direction, null);
  }

  @Override
  public boolean isConnectedTo(final Identifiable toVertex, final DIRECTION direction, final String edgeType) {
    final RID other = toVertex.getIdentity();
    for (final RID neighbour : getConnectedVertexRIDs(direction, edgeType == null ? new String[0] : new String[] { edgeType }))
      if (neighbour.equals(other))
        return true;
    return false;
  }

  /** The database the record is seen from: its RIDs, and the ones it gives, are of that one. */
  @Override
  public Database getDatabase() {
    return source;
  }

  /**
   * The names among {@code edgeTypes} the linked database has: a pattern may name types of either database. Null when it has none of them,
   * so no edge can match.
   */
  String[] typesOfTheTarget(final DIRECTION direction, final String... edgeTypes) {
    if (direction == null)
      throw new IllegalArgumentException("Direction is null");
    // ITS INCOMING LISTS CAN HOLD EDGES OF THE TYPES OF ANOTHER DATABASE
    return direction != DIRECTION.OUT && edgeTypes != null && DatabaseLinks.hasLinks(database) ? edgeTypes : typesOf(database, edgeTypes);
  }

  /** The names among {@code edgeTypes} that are edge types of {@code database}. Null when there is none, empty when no type was asked for. */
  static String[] typesOf(final Database database, final String... edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return new String[0];
    int found = 0;
    final String[] types = new String[edgeTypes.length];
    for (final String edgeType : edgeTypes)
      if (edgeType != null && database.getSchema().getTypeOrNull(edgeType) instanceof EdgeType)
        types[found++] = edgeType;
    return found == 0 ? null : found == types.length ? types : Arrays.copyOf(types, found);
  }

  /** The database that stores the vertex. */
  DatabaseInternal getLinkedDatabase() {
    return (DatabaseInternal) database;
  }

  private static Function<Vertex, Iterator<Edge>> edgesOfOrigin(final DIRECTION direction, final String[] types) {
    return vertex -> types == null ? Collections.emptyIterator() : vertex.getEdges(direction, types).iterator();
  }

  private <T> IterableGraph<T> iterable(final DIRECTION direction, final String[] edgeTypes, final Class<? extends Document> entryType,
      final Supplier<Iterator<T>> iterator) {
    return new IterableGraph<>() {
      @Override
      public Iterator<T> iterator() {
        return iterator.get();
      }

      @Override
      public int size() {
        return (int) countEdges(direction, edgeTypes);
      }

      @Override
      public Class<? extends Document> getEntryType() {
        return entryType;
      }
    };
  }

  private RID linked(final RID rid) {
    return ((LinkedBinary) buffer).rid(rid.getBucketId(), rid.getPosition());
  }

  /** The edges {@code walk} reads in {@code holder}, a linked database of {@code source}, as seen from {@code source}. */
  static Iterator<Edge> edgesHeldBy(final DatabaseInternal source, final DatabaseLinks.EdgeHolder holder, final Supplier<Iterator<Edge>> walk) {
    final UnaryOperator<RID> linked = rid -> DatabaseLinks.seenFrom(source, holder.database(), holder.link(), rid);
    return new LinkedIterator<>(source, holder.database(), walk, edge -> LinkedEdge.of(source, holder.database(), linked, edge));
  }

  private <T> T read(final Supplier<T> read) {
    return DatabaseLinks.readAsCaller(source, (DatabaseInternal) database, read);
  }

  /** Steps an iterator of the linked database as the caller, one entry at a time: a super-node is not copied, nor read past a LIMIT. */
  private static final class LinkedIterator<F, T> implements Iterator<T> {
    private final DatabaseInternal source;
    private final DatabaseInternal target;
    private final Iterator<F>      iterator;
    private final Function<F, T>   converter;
    private       T                next;

    private LinkedIterator(final DatabaseInternal source, final DatabaseInternal target, final Supplier<Iterator<F>> iterator,
        final Function<F, T> converter) {
      this.source = source;
      this.target = target;
      this.iterator = DatabaseLinks.readAsCaller(source, target, iterator);
      this.converter = converter;
    }

    @Override
    public boolean hasNext() {
      while (next == null && DatabaseLinks.readAsCaller(source, target, iterator::hasNext)) {
        final F entry = DatabaseLinks.readAsCaller(source, target, iterator::next);
        try {
          next = converter.apply(entry);
        } catch (final RecordNotFoundException e) {
          // AN EDGE THE TRANSACTION OF THE SOURCE DATABASE DELETED: ITS COMMIT TAKES THE ENTRY OUT OF THE LIST
        }
      }
      return next != null;
    }

    @Override
    public T next() {
      if (!hasNext())
        throw new NoSuchElementException();
      final T result = next;
      next = null;
      return result;
    }
  }

  @Override
  public Vertex asVertex() {
    return this;
  }

  @Override
  public Vertex asVertex(final boolean loadContent) {
    return this;
  }

  @Override
  public Map<String, Object> toMap(final boolean includeMetadata) {
    final Map<String, Object> map = super.toMap(includeMetadata);
    if (includeMetadata)
      map.put(Property.CAT_PROPERTY, "v");
    return map;
  }

  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    final JSONObject json = super.toJSON(includeMetadata);
    if (includeMetadata)
      json.put(Property.CAT_PROPERTY, "v");
    return json;
  }

  @Override
  public void reload() {
    if (DatabaseLinks.lookupOrNull(source, rid) instanceof LinkedVertex current) {
      buffer = current.buffer;
      origin = current.origin;
    }
  }

  @Override
  public MutableVertex modify() {
    throw DatabaseLinks.readOnly("Modifying", rid);
  }

  @Override
  public void delete() {
    throw DatabaseLinks.readOnly("Deleting", rid);
  }

  @Override
  public MutableEdge newEdge(final String edgeType, final Identifiable toVertex, final Object... properties) {
    throw DatabaseLinks.readOnly("Creating an edge from", rid);
  }

  @Override
  @Deprecated
  public MutableEdge newEdge(final String edgeType, final Identifiable toVertex, final boolean bidirectional,
      final Object... properties) {
    throw DatabaseLinks.readOnly("Creating an edge from", rid);
  }

  @Override
  @Deprecated
  public ImmutableLightEdge newLightEdge(final String edgeType, final Identifiable toVertex) {
    throw DatabaseLinks.readOnly("Creating an edge from", rid);
  }

  @Override
  @Deprecated
  public ImmutableLightEdge newLightEdge(final String edgeType, final Identifiable toVertex, final boolean bidirectional) {
    throw DatabaseLinks.readOnly("Creating an edge from", rid);
  }

  @Override
  public RID moveToType(final String targetType) {
    throw DatabaseLinks.readOnly("Moving", rid);
  }

  @Override
  public RID moveToBucket(final String targetBucket) {
    throw DatabaseLinks.readOnly("Moving", rid);
  }
}
