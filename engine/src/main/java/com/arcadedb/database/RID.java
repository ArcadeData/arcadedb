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

import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.utility.NumberUtils;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

/**
 * It represents the logical address of a record in the database. The record id is composed by the bucket id (the bucket containing the record) and the offset
 * as the absolute position of the record in the bucket.
 * <br>
 * Immutable class. The database is resolved from the thread-local context on demand, keeping this object lightweight (only bucketId + offset).
 */
public class RID implements Identifiable, Comparable<Object>, Serializable {
  protected final int  bucketId;
  protected final long offset;

  private static final int MAX_BUCKET_DIGITS   = 9;
  private static final int MAX_POSITION_DIGITS = 18;

  /**
   * A bucket id of another database carries the number of the database link in its high bits, so a local RID (link 0) keeps the value
   * it always had. File ids of the target database must fit the low {@value #LINK_SHIFT} bits.
   */
  public static final int LINK_SHIFT      = 23;
  public static final int MAX_LINK        = 255;
  public static final int MAX_LINK_BUCKET = (1 << LINK_SHIFT) - 1;

  /** Number of the database link of a bucket id, 0 for a local one (and for the negative ids of null and virtual RIDs). */
  public static int linkOf(final int bucketId) {
    return bucketId > MAX_LINK_BUCKET ? bucketId >>> LINK_SHIFT : 0;
  }

  public static int localBucketOf(final int bucketId) {
    return bucketId > MAX_LINK_BUCKET ? bucketId & MAX_LINK_BUCKET : bucketId;
  }

  /** Takes longs, so a number that comes from a text is refused when it does not fit instead of being cut. */
  public static int linkedBucketId(final long link, final long bucketId) {
    if (link < 0 || link > MAX_LINK)
      throw new IllegalArgumentException("Database link " + link + " is out of range (0-" + MAX_LINK + ")");
    if (link > 0 && (bucketId < 0 || bucketId > MAX_LINK_BUCKET) || bucketId > Integer.MAX_VALUE)
      throw new IllegalArgumentException("Bucket " + bucketId + " cannot be addressed through a database link");
    return (int) link << LINK_SHIFT | (int) bucketId;
  }

  /**
   * The number a compressed RID writes for its bucket. A local bucket id is written as it is. A linked one, whose high bits would cost
   * 4-5 bytes, is written as the small negative {@code -((bucket << 8 | link) + 1)}: 2-3 bytes, and never -1, the null RID.
   */
  public static long toStoredBucketId(final int bucketId) {
    return bucketId <= MAX_LINK_BUCKET ? bucketId : -(((long) (bucketId & MAX_LINK_BUCKET) << 8 | bucketId >>> LINK_SHIFT) + 1);
  }

  public static int fromStoredBucketId(final long stored) {
    if (stored >= -1)
      return (int) stored;
    final long value = -stored - 1;
    return (int) ((value & MAX_LINK) << LINK_SHIFT | value >>> 8);
  }

  public RID(final int bucketId, final long offset) {
    this.bucketId = bucketId;
    this.offset = offset;
  }

  public RID(final String value) {
    // THE CANONICAL FORM, #<bucket>:<position> WITH PLAIN ASCII DIGITS, IS READ IN PLACE: NO SUBSTRING, NO LIST, NO BOXED PARTS (A FILTER OF
    // THOUSANDS OF RID STRINGS PAID ABOUT 370 BYTES PER RID FOR THE GENERAL PATH BELOW, TWICE). ANYTHING ELSE TAKES THE GENERAL PATH, SO
    // THE SIGNS, THE NON-ASCII DIGITS, THE EXTRA PARTS AND EVERY WAY A STRING CAN BE MALFORMED KEEP THEIR RESULT AND THEIR EXCEPTION, WHICH IS
    // ALWAYS AN IllegalArgumentException (NumberFormatException IS ONE)
    final int colon = value.indexOf(':');
    final long bucket = colon > 1 && colon <= 1 + MAX_BUCKET_DIGITS && value.charAt(0) == '#' ? plainDigits(value, 1, colon) : -1;
    final long position = bucket >= 0 ? plainDigits(value, colon + 1, value.length()) : -1;
    if (position >= 0) {
      this.bucketId = (int) bucket;
      this.offset = position;
      return;
    }

    if (!value.startsWith("#"))
      throw new IllegalArgumentException("The RID '" + value + "' is not valid");

    final String stripped = value.substring(1);
    final List<String> parts = CodeUtils.split(stripped, ':', 3);
    if (parts.size() == 3) {
      this.bucketId = parseLinkedBucketId(value, parts);
      this.offset = Long.parseLong(parts.get(2));
      return;
    }
    // A TEXT WITH NO SEPARATOR OR WITH NOTHING AFTER IT ("#", "#1", "#1:") IS REFUSED AS THE MALFORMED RID IT IS. IT USED TO ESCAPE AS THE
    // LIST'S OWN NoSuchElementException OR IndexOutOfBoundsException, WHICH NO CALLER READS AS A BAD ARGUMENT (ISSUE #14048)
    if (parts.size() != 2)
      throw new IllegalArgumentException("The RID '" + value + "' is not valid");
    this.bucketId = Integer.parseInt(parts.getFirst());
    this.offset = Long.parseLong(parts.get(1));
  }

  /** Numbers out of range are a NumberFormatException, as the ones of the two-part form are: the callers read it as "no such record". */
  private static int parseLinkedBucketId(final String value, final List<String> parts) {
    final int link = Integer.parseInt(parts.getFirst());
    final int bucket = Integer.parseInt(parts.get(1));
    if (link < 0 || link > MAX_LINK || link > 0 && (bucket < 0 || bucket > MAX_LINK_BUCKET))
      throw new NumberFormatException("The RID '" + value + "' is out of range");
    return linkedBucketId(link, bucket);
  }

  /**
   * The value of {@code text[from, to)} when it is one to 18 plain ASCII digits (so it fits a long, and 9 of them fit an int), else -1.
   */
  private static long plainDigits(final String text, final int from, final int to) {
    if (to <= from || to - from > MAX_POSITION_DIGITS)
      return -1;
    long value = 0;
    for (int i = from; i < to; i++) {
      final int digit = text.charAt(i) - '0';
      if (digit < 0 || digit > 9)
        return -1;
      value = value * 10 + digit;
    }
    return value;
  }

  /**
   * Factory that returns a {@link DatabaseRID} when {@code database} is non-null, otherwise a bare {@link RID}. Use this at boundaries where the database
   * reference is optional (e.g. deserialization paths, SQL conversions with nullable {@link com.arcadedb.query.sql.executor.CommandContext}) to avoid
   * repeating the null-check at every call site.
   */
  public static RID create(final BasicDatabase database, final int bucketId, final long offset) {
    return database != null ? database.newRID(bucketId, offset) : new RID(bucketId, offset);
  }

  /**
   * String-form counterpart of {@link #create(BasicDatabase, int, long)}.
   */
  public static RID create(final BasicDatabase database, final String value) {
    return database != null ? database.newRID(value) : new RID(value);
  }

  public static boolean is(final Object value) {
    if (value instanceof RID)
      return true;
    else if (value instanceof String string)
      return is(string);
    return false;
  }

  public static boolean is(final String valueAsString) {
    if (valueAsString.length() > 3 && valueAsString.charAt(0) == '#') {
      final int colon = valueAsString.indexOf(':');
      if (colon > 1 && colon <= 1 + MAX_BUCKET_DIGITS && plainDigits(valueAsString, 1, colon) >= 0
          && plainDigits(valueAsString, colon + 1, valueAsString.length()) >= 0)
        return true;
      final List<String> parts = CodeUtils.split(valueAsString.substring(1), ':', 4);
      if (parts.size() < 2 || parts.size() > 3)
        return false;
      for (int i = 0; i < parts.size(); i++)
        if (parts.size() == 3 && parts.get(i).isEmpty() || !NumberUtils.isIntegerNumber(parts.get(i)))
          return false;
      return true;
    }
    return false;
  }

  public int getBucketId() {
    return bucketId;
  }

  public long getPosition() {
    return offset;
  }

  @Override
  public String toString() {
    final StringBuilder buffer = new StringBuilder(12);
    buffer.append('#');
    final int link = linkOf(bucketId);
    if (link > 0) {
      buffer.append(link);
      buffer.append(':');
    }
    buffer.append(localBucketOf(bucketId));
    buffer.append(':');
    buffer.append(offset);
    return buffer.toString();
  }

  @Override
  public RID getIdentity() {
    return this;
  }

  @Override
  public Record getRecord() {
    return getRecord(true);
  }

  @Override
  public Record getRecord(final boolean loadContent) {
    return resolveActiveDatabase("getRecord").lookupByRID(this, loadContent);
  }

  public Document asDocument() {
    return asDocument(true);
  }

  public Document asDocument(final boolean loadContent) {
    return (Document) resolveActiveDatabase("asDocument").lookupByRID(this, loadContent);
  }

  public Vertex asVertex() {
    return asVertex(true);
  }

  public Vertex asVertex(final boolean loadContent) {
    try {
      return (Vertex) resolveActiveDatabase("asVertex").lookupByRID(this, loadContent);
    } catch (final RecordNotFoundException e) {
      throw e;
    } catch (final ClassCastException e) {
      throw new RecordNotFoundException("Record " + this + " not found", this, e);
    }
  }

  public Edge asEdge() {
    return asEdge(false);
  }

  public Edge asEdge(final boolean loadContent) {
    return (Edge) resolveActiveDatabase("asEdge").lookupByRID(this, loadContent);
  }

  /**
   * Out-going endpoint of the edge this RID identifies, or {@code null} when the RID addresses a record. Only a
   * record-less RID (a lightweight edge, see {@link com.arcadedb.graph.LightEdgeRID}) carries endpoints: its
   * bucket/offset pair is a type marker shared by every lightweight edge of the type, so identity has to come from
   * somewhere else. Returning {@code null} here is what makes a plain {@code #bucket:-1} distinguishable from a real
   * lightweight edge in {@link #equals}.
   */
  public RID getOutRID() {
    return null;
  }

  /**
   * Incoming endpoint of the edge this RID identifies. See {@link #getOutRID()}.
   */
  public RID getInRID() {
    return null;
  }

  @Override
  public boolean equals(final Object obj) {
    if (this == obj)
      return true;

    if (!(obj instanceof Identifiable))
      return false;

    final RID o = ((Identifiable) obj).getIdentity();
    // A RECORD THAT WAS NOT SAVED YET IS AN Identifiable WITH NO RID
    if (o == null || bucketId != o.bucketId || offset != o.offset)
      return false;

    // A negative offset means "no record": the bucket/offset pair is then a type marker rather than an address, so
    // equality has to fall through to the endpoints. Real records short-circuit here without a virtual call, keeping
    // the hot path exactly as cheap as it was.
    return offset >= 0 || sameEndpoints(o);
  }

  private boolean sameEndpoints(final RID o) {
    return Objects.equals(getOutRID(), o.getOutRID()) && Objects.equals(getInRID(), o.getInRID());
  }

  @Override
  public int hashCode() {
    // Fibonacci hashing of the (bucket, offset) pair. The offsets of a bucket are page * 2048 + slot with a few dozen slots in use, and
    // a HashMap picks its bin from the low bits of the hash: "bucketId * 31 + offset" left only (page mod 32) * 2048 + slot of them, so a
    // map of one bucket's RIDs (what a full-text search builds per bucket and term) used about 3 % of its bins, most of them trees.
    // The high half of the product depends on every bit of the offset.
    final int base = (int) (((offset + ((long) bucketId << 40)) * 0x9E3779B97F4A7C15L) >>> 32);
    if (offset >= 0)
      return base;
    // Record-less RID: mirror equals() and fold the endpoints in, otherwise every lightweight edge of a type would
    // land in the same hash bucket AND compare equal.
    final RID out = getOutRID();
    final RID in = getInRID();
    return base * 31 + (out != null ? out.hashCode() : 0) * 31 + (in != null ? in.hashCode() : 0);
  }

  @Override
  public int compareTo(final Object o) {
    RID otherRID;
    if (o instanceof RID iD)
      otherRID = iD;
    else if (o instanceof String string)
      otherRID = new RID(string);
    else
      return -1;

    if (bucketId > otherRID.bucketId)
      return 1;
    else if (bucketId < otherRID.bucketId)
      return -1;

    if (offset > otherRID.offset)
      return 1;
    else if (offset < otherRID.offset)
      return -1;

    if (offset >= 0)
      return 0;

    // Record-less RIDs: keep compareTo consistent with equals so a sorted set does not collapse distinct lightweight
    // edges. The order itself is arbitrary but stable: by out endpoint, then by in endpoint.
    final int byOut = compareEndpoint(getOutRID(), otherRID.getOutRID());
    return byOut != 0 ? byOut : compareEndpoint(getInRID(), otherRID.getInRID());
  }

  private static int compareEndpoint(final RID a, final RID b) {
    if (a == null)
      return b == null ? 0 : -1;
    return b == null ? 1 : a.compareTo(b);
  }

  public boolean isValid() {
    return bucketId > -1 && offset > -1;
  }

  public PageId getPageId(final BasicDatabase db) {
    return new PageId(db, bucketId,
        (int) (getPosition() / ((LocalBucket) db.getSchema().getBucketById(bucketId)).getMaxRecordsInPage()));
  }

  /**
   * Resolves the database to use for record loading. Returns the single active database on the current thread if exactly one is in scope (the common single-DB
   * case, matching pre-26.4.1 behaviour); throws otherwise - either because no database context is active, or because multiple databases are open with
   * ambiguous active transactions. In multi-DB scenarios callers should hold a {@link DatabaseRID} (produced by {@code database.newRID(...)}) which resolves
   * directly against the owning database and does not enter this path.
   */
  private BasicDatabase resolveActiveDatabase(final String op) {
    final BasicDatabase db = DatabaseContext.INSTANCE.getActiveDatabase();
    if (db == null)
      throw unboundRid(op);
    return db;
  }

  private DatabaseOperationException unboundRid(final String op) {
    return new DatabaseOperationException(
        "Cannot call " + op + "() on bare RID " + this
            + ": no unambiguous active database on this thread. Either open a transaction on the owning database before calling, or use a DatabaseRID (e.g. database.newRID(...)) / database.lookupByRID(rid)");
  }
}
