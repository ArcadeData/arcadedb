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
package com.arcadedb.function.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.VirtualElement;
import com.arcadedb.query.opencypher.executor.DeletedEntityMarker;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * id() function - returns the internal ID of a node or relationship as a numeric (Long) value, to match Neo4j semantics where id() returns INTEGER. The two
 * components of an ArcadeDB {@link RID} (bucketId, offset) are packed into a single Long so it can participate in numeric predicates like
 * {@code WHERE id(n) >= 0}. For a stable string identifier use {@code elementId()} instead. A lightweight edge has no record to name, so its id() is
 * {@code null}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class IdFunction implements StatelessFunction {
  /** The link number of a negative id takes the 8 bits after the sign, out of the ones a local id leaves to the position */
  private static final int LINK_SHIFT = 55;

  @Override
  public String getName() {
    return "id";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;
    // A virtual node or relationship (create.vNode, meta.graph) is not stored: its id is its own negative number, as APOC's
    if (args[0] instanceof VirtualElement virtual)
      return virtual.getVirtualId();
    // A node or relationship the statement deleted keeps the id it had, as in Neo4j (issue #13582)
    final RID identity = args[0] instanceof Identifiable identifiable ? identifiable.getIdentity()
        : args[0] instanceof DeletedEntityMarker deleted ? deleted.getIdentity() : null;
    if (identity != null) {
      // A lightweight edge has no record, hence no position to pack: its RID is the type marker #bucket:-1 that every
      // lightweight edge of the type shares. Nothing could resolve an id() built from it back to the edge, so there is
      // no id to give (issue #9573); elementId() and the edge itself still identify it.
      if (identity instanceof LightEdgeRID)
        return null;
      return encodeRidAsLong(identity);
    }
    return null;
  }

  /**
   * Packs an ArcadeDB {@link RID} (bucketId, offset) into a single non-negative {@code long} so it can be used in numeric predicates. Out of the 63 usable bits
   * (bit 63 is always kept clear so the result is non-negative, preserving the Neo4j {@code id(n) >= 0} semantics), the upper bits hold the bucketId and the
   * lower bits the offset. The split is governed by {@link GlobalConfiguration#OPENCYPHER_ID_BUCKET_BITS} (default 16 bits for the bucketId, leaving 47 for the
   * offset). Throws if either component does not fit the reserved width, so an out-of-range value fails loudly instead of silently colliding with another RID.
   * The encoding is reversible via {@link #decodeLongToRidString(long)} as long as both use the same configuration.
   * <p>
   * The record of a linked database (issue #15819) is the exception: its id is negative, with the number of the link in the 8 bits after
   * the sign and 8 bits less for the offset (39 by default), so the ids of the local records do not change. The small negative ids of the
   * virtual elements ({@link VirtualElement#getVirtualId()}) read as link 255 and the last bucket and positions, which no record takes.
   */
  public static long encodeRidAsLong(final RID rid) {
    final int bucketBits = GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getValueAsInteger();
    final int link = RID.linkOf(rid.getBucketId());
    final int positionBits = (link == 0 ? 63 : LINK_SHIFT) - bucketBits;
    final int bucketId = RID.localBucketOf(rid.getBucketId());
    final long position = rid.getPosition();

    if (bucketId < 0 || bucketId >= (1L << bucketBits))
      throw new CommandExecutionException(
          "Cannot encode RID " + rid + " as a numeric id(): bucketId " + bucketId + " does not fit the " + bucketBits
              + " bits reserved for buckets (max " + ((1L << bucketBits) - 1) + "). Increase `"
              + GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getKey() + "`.");

    final long positionMask = (1L << positionBits) - 1;
    if (position < 0 || position > positionMask)
      throw new CommandExecutionException(
          "Cannot encode RID " + rid + " as a numeric id(): position " + position + " does not fit the " + positionBits
              + " bits reserved for positions (max " + positionMask + "). Decrease `"
              + GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getKey() + "`.");

    final long local = ((long) bucketId << positionBits) | position;
    return link == 0 ? local : Long.MIN_VALUE | (long) link << LINK_SHIFT | local;
  }

  /**
   * The {@code id()} the text of a RID ({@code '#0:1'}) stands for, or null when it stands for none: the text is not
   * {@code #bucket:position}, nor {@code #link:bucket:position}, or a component is negative or does not fit the bits {@link #encodeRidAsLong(RID)} reserves for it. No
   * record a query compares with can have such an id, so the text is like any other text there, not an error (issue #15795). Unlike
   * {@link #encodeRidAsLong(RID)}, which must refuse a record it cannot give an id to, this never throws, and it allocates nothing
   * but the result: a filter asks it once per row.
   */
  public static Long encodeRidTextAsLong(final String text) {
    if (text.isEmpty() || text.charAt(0) != '#')
      return null;
    final int colon = text.indexOf(':');
    if (colon < 0)
      return null;

    final int bucketBits = GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getValueAsInteger();
    // A HIGHER BUCKET ID IS THE ONE OF A LINKED RECORD, WHICH IS NOT WRITTEN SO
    final long maxBucket = Math.min(RID.MAX_LINK_BUCKET, (1L << bucketBits) - 1);
    final int secondColon = text.indexOf(':', colon + 1);
    if (secondColon > 0) {
      // THE RECORD OF A LINKED DATABASE, #link:bucket:position (issue #15819)
      final long link = ridComponent(text, 1, colon, RID.MAX_LINK);
      final long linkedBucket = ridComponent(text, colon + 1, secondColon, maxBucket);
      final long linkedPosition = ridComponent(text, secondColon + 1, text.length(), (1L << (LINK_SHIFT - bucketBits)) - 1);
      return link <= 0 || linkedBucket < 0 || linkedPosition < 0 ? null :
          (Long) (Long.MIN_VALUE | link << LINK_SHIFT | linkedBucket << (LINK_SHIFT - bucketBits) | linkedPosition);
    }

    final int positionBits = 63 - bucketBits;
    final long bucketId = ridComponent(text, 1, colon, maxBucket);
    if (bucketId < 0)
      return null;
    final long position = ridComponent(text, colon + 1, text.length(), (1L << positionBits) - 1);
    return position < 0 ? null : (bucketId << positionBits) | position;
  }

  /**
   * The integer {@code text[from, to)} spells, read as {@link RID#RID(String)} reads it (an optional sign, any decimal digits), or -1
   * when it is no integer or is out of {@code [0, max]}.
   */
  private static long ridComponent(final String text, final int from, final int to, final long max) {
    int i = from;
    final boolean negative = i < to && text.charAt(i) == '-';
    if (negative || i < to && text.charAt(i) == '+')
      i++;
    if (i >= to)
      return -1;
    long value = 0;
    for (; i < to; i++) {
      final int digit = Character.digit(text.charAt(i), 10);
      // compared before the multiplication, which could overflow; the first test keeps the subtraction from going below zero
      if (digit < 0 || digit > max || value > (max - digit) / 10)
        return -1;
      value = value * 10 + digit;
    }
    return negative && value != 0 ? -1 : value;
  }

  /**
   * Reverses {@link #encodeRidAsLong(RID)} into a native {@link RID}, using the same bit split configured by {@link GlobalConfiguration#OPENCYPHER_ID_BUCKET_BITS}.
   * Lets a Cypher-style numeric id be resolved back to a record in O(1) via {@code lookupByRID} (e.g. the SQL {@code cypherRID()} function or
   * {@code MATCH (n) WHERE id(n) = $longId}). Callers that accept untrusted input should ask {@link #isRecordId} first.
   */
  public static RID decodeLongToRid(final BasicDatabase database, final long encoded) {
    final int bucketBits = GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getValueAsInteger();
    final int positionBits = (encoded < 0 ? LINK_SHIFT : 63) - bucketBits;
    final int bucketId = (int) (encoded >>> positionBits & (1L << bucketBits) - 1);
    return RID.create(database, encoded < 0 ? RID.linkedBucketId(linkOf(encoded), bucketId) : bucketId,
        encoded & ((1L << positionBits) - 1));
  }

  /**
   * Whether {@code encoded} can be the id of a record of {@code database}: any non-negative number, or a negative one that carries the
   * number of a database link {@code database} has (issue #15819).
   */
  public static boolean isRecordId(final Database database, final long encoded) {
    if (encoded >= 0)
      return true;
    final int bucketBits = GlobalConfiguration.OPENCYPHER_ID_BUCKET_BITS.getValueAsInteger();
    return (encoded >>> LINK_SHIFT - bucketBits & (1L << bucketBits) - 1) <= RID.MAX_LINK_BUCKET
        && DatabaseLinks.exists(database, linkOf(encoded));
  }

  private static int linkOf(final long encoded) {
    return (int) (encoded >>> LINK_SHIFT) & RID.MAX_LINK;
  }

  /**
   * Reverses {@link #encodeRidAsLong(RID)} into the canonical {@code #bucketId:offset} string form. Used by lookup paths that resolve a Long-encoded RID back to
   * a record (e.g. {@code MATCH (n) WHERE id(n) = $longId}).
   */
  public static String decodeLongToRidString(final long encoded) {
    return decodeLongToRid(null, encoded).toString();
  }
}
