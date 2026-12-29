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
package com.arcadedb.schema;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.SchemaException;

import java.io.File;
import java.util.function.LongSupplier;

/**
 * Follows the size of the schema document and asks a database that limits it (see
 * {@link DatabaseInternal#limitsSchemaDocumentSize()}) whether a schema change fits, BEFORE the change is applied: there is no
 * schema rollback, so a change found too large afterwards stays on the node that made it.
 * <p>
 * The size is the one of the schema file plus what the changes since its last save declared. What they declare is an estimate, on
 * the high side: when it is what makes a change not fit, the document is measured and the change is judged again.
 * <p>
 * Used from inside a schema frame, under the database write lock. Only {@link #saved()} comes from elsewhere.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class SchemaDocumentSize {
  /** What the attributes of a type, of a property, or of the index of one bucket take beside their names, on the high side. */
  static final long TYPE_SIZE     = 512L;
  static final long PROPERTY_SIZE = 128L;
  static final long INDEX_SIZE    = 1024L;

  private final    LocalSchema schema;
  private final    File        file;
  /** The size read off the document instead of the file, negative when there is none. */
  private volatile long        measured = -1L;
  /** What the changes since the last save or measure declared. */
  private volatile long        unsaved  = 0L;
  /** Whether an admitted change failed: what it declared is not what it did, so the next one measures the document. */
  private volatile boolean     stale    = false;
  /** The size when the outermost frame started. A change of several steps that is taken back ends where it started. */
  private          long        atFrameStart;
  /** Whether a change is admitted: the frames nested in it are its steps, and are never refused half way. */
  private          boolean     admitted = false;

  SchemaDocumentSize(final LocalSchema schema, final File file) {
    this.schema = schema;
    this.file = file;
  }

  /** The size of the document in bytes, as far as it is known without rendering it. */
  long current() {
    final long base = measured;
    return Math.max(0L, (base >= 0 ? base : file.length()) + unsaved);
  }

  /** The schema file holds the whole document again. */
  void saved() {
    measured = -1L;
    unsaved = 0L;
    stale = false;
  }

  private void measure() {
    measured = SchemaValueSize.rawLength(schema.toJSON().toString());
    unsaved = 0L;
    stale = false;
  }

  /**
   * Refuses a schema change the database could not publish.
   *
   * @param outermost       whether the frame of the change is the one that publishes it
   * @param severalChanges  whether the frame groups changes that are admitted one by one
   * @param declaredGrowth  the bytes the change adds to the document (negative when it removes some), {@code null} for a change
   *                        that leaves its size about as it is
   *
   * @return whether the change was admitted here: the caller passes the answer to {@link #end(boolean)}
   */
  boolean admit(final boolean outermost, final boolean severalChanges, final LongSupplier declaredGrowth) {
    if (admitted)
      return false;
    final DatabaseInternal database = ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance();
    if (!database.limitsSchemaDocumentSize())
      return false;

    if (stale)
      measure();
    if (outermost)
      atFrameStart = current();
    final long growth = declaredGrowth != null ? declaredGrowth.getAsLong() : 0L;

    String refusal = database.refuseSchemaDocumentSize(current(), growth, atFrameStart, outermost);
    if (refusal != null && unsaved != 0L) {
      measure();
      if (outermost)
        atFrameStart = measured;
      refusal = database.refuseSchemaDocumentSize(measured, growth, atFrameStart, outermost);
    }
    if (refusal != null)
      throw new SchemaException(refusal);

    if (severalChanges)
      return false;
    unsaved += growth;
    admitted = true;
    return true;
  }

  /**
   * Ends the change {@link #admit} answered {@code admittedHere} for.
   *
   * @param applied whether the change completed: one that failed may have applied none of what it declared, or a part of it
   */
  void end(final boolean admittedHere, final boolean applied) {
    if (!admittedHere)
      return;
    admitted = false;
    if (!applied)
      stale = true;
  }

  /**
   * Refuses, as {@link #admit} would, a change of several frames before the first of them, which the others could not take back.
   *
   * @param growth the most the change adds to the document at any of its steps
   */
  void requireRoom(final long growth) {
    final DatabaseInternal database = ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance();
    if (admitted || !database.limitsSchemaDocumentSize())
      return;
    if (stale)
      measure();
    final long size = current();
    final String refusal = database.refuseSchemaDocumentSize(size, growth, size, true);
    if (refusal != null)
      throw new SchemaException(refusal);
  }

  /** What a new type of {@code buckets} buckets adds, zero for the default number, each with an index on {@code indexedProperty}. */
  static long ofNewType(final DatabaseInternal database, final String typeName, final int buckets, final String indexedProperty) {
    final int bucketCount = buckets > 0 ? buckets : database.getConfiguration().getValueAsInteger(GlobalConfiguration.TYPE_DEFAULT_BUCKETS);
    return TYPE_SIZE + 2L * SchemaValueSize.of(typeName) + bucketCount * (PROPERTY_SIZE + INDEX_SIZE + 8L * SchemaValueSize.of(typeName)
        + 4L * SchemaValueSize.of(indexedProperty));
  }

  /** What an index adds: one definition per bucket, each with the names of the type, of its bucket and of its file. */
  static long ofIndex(final IndexMetadata metadata, final int buckets) {
    if (metadata == null)
      return INDEX_SIZE * buckets;
    long size = INDEX_SIZE + 4L * SchemaValueSize.of(metadata.typeName) + SchemaValueSize.of(metadata.typeIndexName);
    if (metadata.propertyNames != null)
      for (final String propertyName : metadata.propertyNames)
        size += 4L * SchemaValueSize.of(propertyName);
    for (final String key : metadata.getUserSettingKeys())
      size += SchemaValueSize.ofEntry(key, metadata.getUserMetadataValue(key));
    return size * buckets;
  }
}
