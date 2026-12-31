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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.LinkedCommit.BrokenSide;
import com.arcadedb.database.LinkedCommit.CrossEdge;
import com.arcadedb.database.RID;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/**
 * The part of {@code CHECK DATABASE} on the edges between the database and its linked ones (issue #15819): the edges stored here that end in
 * a linked database, and the pointers the incoming lists hold to the edges a linked database stores.
 * <p>
 * The scans of {@link GraphDatabaseChecker} hand over what they meet, and what does not match is only written down: the other database is
 * not locked, so the two sides of an edge being committed look broken for a moment. {@link #finish()} looks at each of those again once the
 * scans are over, and repairs it under the lock the commits over linked databases take.
 * <p>
 * A linked database that is not open, or that the caller may not access, is never read as one that lost its records: its edges are counted
 * as not checked, and left alone. The same holds for one that fails while it is read: the scans take an exception for a damage of the local
 * record, and a fix would delete it.
 */
final class LinkedEdgesCheck {
  /**
   * @param cache    answers whether the vertices of {@code other} have a pointer, reading each list once
   * @param readable the buckets of {@code other} the caller may read: whether a record of another one exists is not told
   */
  private record Side(DatabaseInternal other, AdjacencyProbeCache cache, IntPredicate readable) {
  }

  private final DatabaseInternal     database;
  private final boolean              fix;
  private final long                 maxSuspects;
  private final Consumer<String>     warnings;
  private final Map<Integer, Side>   sides       = new HashMap<>();
  private final Map<Integer, Long>   unchecked   = new HashMap<>();
  private final Set<CrossEdge>       suspects    = new LinkedHashSet<>();
  private final Set<RID>             rebuiltVertices = new HashSet<>();
  private       long                 checked;
  private       long                 left;
  private       long                 broken;
  private       long                 repaired;

  /** @param warnings gets the findings, one line each */
  LinkedEdgesCheck(final DatabaseInternal database, final boolean fix, final Consumer<String> warnings) {
    this.database = database;
    this.fix = fix;
    // ONE TAKES ABOUT THREE TIMES THE MEMORY OF AN ORPHAN EDGE OF THAT BUDGET
    this.maxSuspects = GraphDatabaseChecker.orphanRelinkBudget() / 3;
    this.warnings = warnings;
    final int cacheEntries = database.getConfiguration().getValueAsInteger(GlobalConfiguration.CHECK_DATABASE_ADJACENCY_CACHE_ENTRIES);
    for (final DatabaseLinks.DatabaseLink link : DatabaseLinks.listEver(database)) {
      final DatabaseInternal other = DatabaseLinks.openForCheck(database, link);
      if (other != null)
        sides.put(link.id(), new Side(other, new AdjacencyProbeCache(other.getGraphEngine(), cacheEntries),
            DatabaseLinks.bucketsReadableByCaller(database, other)));
    }
  }

  /** An edge stored here, whose destination is in a linked database. */
  void edge(final Edge edge) {
    final RID destination = edge.getIn();
    final Side side = sideOf(destination);
    if (side == null)
      return;
    final boolean bidirectional = edge.getType() instanceof EdgeType type && type.isBidirectional();
    final CrossEdge crossEdge = new CrossEdge(database, side.other, edge.getIdentity(), localOf(destination), bidirectional);
    final Boolean intact = orUnknown(
        () -> LinkedCommit.isPointedBack(crossEdge, (vertex, pointer) -> side.cache.containsEdge(vertex, Vertex.DIRECTION.IN, pointer)));
    if (intact == null)
      uncheckedOf(destination);
    else {
      ++checked;
      if (!intact)
        suspect(crossEdge);
    }
  }

  /** An entry of the incoming list of {@code vertex} that names an edge of a linked database. */
  void pointer(final RID edge, final RID vertex) {
    final Side side = sideOf(edge);
    if (side == null)
      return;
    final CrossEdge crossEdge = new CrossEdge(side.other, database, localOf(edge), vertex, true);
    final Boolean exists = orUnknown(() -> LinkedCommit.canPointBack(crossEdge) ? LinkedCommit.existsEdge(crossEdge) : null);
    if (exists == null)
      uncheckedOf(edge);
    else {
      ++checked;
      if (!exists)
        suspect(crossEdge);
    }
  }

  /** Whether the vertex of a linked database a lightweight edge of this one ends in is gone. The edge has no record to check. */
  boolean isLightEdgeDestinationMissing(final RID destination) {
    final Side side = sideOf(destination);
    if (side == null)
      return false;
    final Boolean exists = orUnknown(() -> LinkedCommit.existsVertex(side.other, localOf(destination)));
    if (exists == null) {
      uncheckedOf(destination);
      return false;
    }
    ++checked;
    if (exists)
      return false;
    ++broken;
    if (fix)
      // THE SCAN REMOVES THE ENTRY
      ++repaired;
    return true;
  }

  /** The incoming list of {@code vertex} was dropped to be rebuilt, and part of it could not be read: it can have held linked edges. */
  void incomingListLost(final RID vertex) {
    rebuiltVertices.add(vertex);
  }

  /** To be called once the scans, and their repairs, are over. */
  void finish() {
    for (final Side side : sides.values())
      // THE LISTS ARE READ AGAIN BELOW, AS THEY ARE NOW
      side.cache.clear();

    if (!rebuiltVertices.isEmpty())
      for (final Side side : sides.values())
        try {
          findEdgesInto(side);
        } catch (final RuntimeException e) {
          warnings.accept("the edges of the linked database '" + side.other.getName() + "' could not be read in full (error: "
              + GraphDatabaseChecker.describe(e) + "): the ones into the vertices whose incoming edges were rebuilt can be missing, run the check again");
        }

    for (final CrossEdge edge : suspects)
      check(edge);

    for (final Map.Entry<Integer, Long> entry : unchecked.entrySet())
      warnings.accept(entry.getValue() + " edges through the database link " + entry.getKey() + " were not checked: "
          + DatabaseLinks.whyNotChecked(database, entry.getKey()));
    if (left > 0)
      warnings.accept(left + " more edges between linked databases do not match, and were left for the next run to bound the memory of this one");
  }

  private void check(final CrossEdge edge) {
    final BrokenSide found;
    try {
      found = LinkedCommit.brokenSideOf(edge);
    } catch (final RuntimeException e) {
      warnings.accept("edge " + edge.edge() + " of database '" + edge.holder().getName() + "' could not be compared with the vertex " + edge.vertex()
          + " of database '" + edge.other().getName() + "' (error: " + GraphDatabaseChecker.describe(e) + ")");
      return;
    }
    if (found == null)
      return;
    ++broken;
    String outcome = "";
    if (fix)
      try {
        if (LinkedCommit.repair(edge, this::checkCanRepair)) {
          ++repaired;
          outcome = ", repaired";
        } else
          outcome = ", not repaired";
      } catch (final RuntimeException e) {
        outcome = ", not repaired (error: " + GraphDatabaseChecker.describe(e) + ")";
      }
    warnings.accept(switch (found) {
      case DESTINATION -> "edge " + edge.edge() + " of database '" + edge.holder().getName() + "' ends in the vertex " + edge.vertex()
          + " of the linked database '" + edge.other().getName() + "', that does not exist";
      case POINTER -> "edge " + edge.edge() + " of database '" + edge.holder().getName() + "' is missing from the incoming edges of the vertex "
          + edge.vertex() + " of the linked database '" + edge.other().getName() + "'";
      case EDGE -> "vertex " + edge.vertex() + " of database '" + edge.other().getName() + "' lists the edge " + edge.edge()
          + " of the linked database '" + edge.holder().getName() + "', that does not exist or does not end in it";
    } + outcome);
  }

  /** The right to fix this database was asked by the command. */
  private void checkCanRepair(final DatabaseInternal written) {
    if (written != database)
      DatabaseLinks.readAsCaller(database, written, () -> {
        written.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
        return null;
      });
  }

  /** The edges of {@code holder} are the only other place that knows what the lost part of the lists had: they are all read. */
  private void findEdgesInto(final Side side) {
    final DatabaseInternal holder = side.other;
    boolean hidden = false;
    for (final DocumentType type : holder.getSchema().getTypes())
      if (type instanceof EdgeType edgeType && edgeType.isBidirectional() && !edgeType.isLightweight())
        if (!type.getBuckets(false).stream().allMatch(bucket -> side.readable.test(bucket.getFileId())))
          hidden = true;
        else
          LinkedCommit.forEachEdgeInto(holder, database, type.getName(), (edge, vertex) -> {
            if (rebuiltVertices.contains(vertex))
              suspect(new CrossEdge(holder, database, edge, vertex, true));
          });
    if (hidden)
      warnings.accept("the user may not read all the edges of the linked database '" + holder.getName()
          + "': the ones into the vertices whose incoming edges were rebuilt can be missing, run the check again as a user who may");
  }

  private static Boolean orUnknown(final Supplier<Boolean> question) {
    try {
      return question.get();
    } catch (final RuntimeException e) {
      return null;
    }
  }

  private void suspect(final CrossEdge edge) {
    if (suspects.size() < maxSuspects)
      suspects.add(edge);
    else if (!suspects.contains(edge))
      ++left;
  }

  /** The database {@code linked} is in, null when the record cannot be looked at. */
  private Side sideOf(final RID linked) {
    final Side side = sides.get(RID.linkOf(linked.getBucketId()));
    if (side != null && side.readable.test(RID.localBucketOf(linked.getBucketId())))
      return side;
    uncheckedOf(linked);
    return null;
  }

  private void uncheckedOf(final RID linked) {
    unchecked.merge(RID.linkOf(linked.getBucketId()), 1L, Long::sum);
  }

  private static RID localOf(final RID linked) {
    return new RID(RID.localBucketOf(linked.getBucketId()), linked.getPosition());
  }

  /** The edges, and the pointers to edges, that were looked at from both sides. */
  long getChecked() {
    return checked;
  }

  /** The ones whose other side could not be read. */
  long getUnchecked() {
    long total = 0;
    for (final long count : unchecked.values())
      total += count;
    return total;
  }

  long getBroken() {
    return broken + left;
  }

  long getRepaired() {
    return repaired;
  }
}
