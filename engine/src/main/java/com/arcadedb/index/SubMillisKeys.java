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
package com.arcadedb.index;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.hash.HashIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.serializer.json.JSONObject;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.logging.Level;

/**
 * Whether the DATETIME_MICROS and DATETIME_NANOS keys of a bucket index keep every digit of the record (issue #16039). With
 * {@code arcadedb.dateTimeImplementation} set to {@link java.util.Date} or {@link java.util.Calendar} an older build cut them to
 * milliseconds, and a file it wrote holds them so. Its schema entry has no {@link #MARKER}: under those settings the index keeps cutting
 * its keys as that build did, so its lookups, removals and uniqueness check agree with what it holds, until a {@code REBUILD INDEX}
 * writes every key again. An index this build creates keeps every digit, but for one a node of an older build is going to write to as
 * well (see {@link #choose}), and no other setting ever cut a key.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class SubMillisKeys {
  /** The schema entry key of an index whose keys keep every digit; written for the key types it matters to only. */
  public static final String MARKER = "subMillisKeys";

  private volatile boolean complete = true;
  private volatile boolean warned;

  /**
   * Issue #16367.
   * <p>
   * Decides, before its first key is written, whether a bucket index just created keeps every digit. Under a setting that cut the keys it
   * does as the bucket indexes its type index already has, because the uniqueness check looks a key of one up in the others. The first one
   * cuts its keys while a node of the cluster runs a build that would cut them, or one index would hold both forms.
   *
   * @param siblings the type index the new one is going to join, or {@code null}
   */
  public static void choose(final IndexInternal created, final TypeIndex siblings, final DatabaseInternal database) {
    final SubMillisKeys keys = of(created);
    if (keys == null || !hasSubMillisType(created.getBinaryKeyTypes()) || !isCutByOlderBuilds())
      return;

    if (siblings != null)
      for (final IndexInternal sibling : siblings.getIndexesOnBuckets()) {
        final SubMillisKeys siblingKeys = of(sibling);
        if (siblingKeys != null) {
          keys.complete = siblingKeys.complete;
          keys.warned = siblingKeys.warned;
          return;
        }
      }
    keys.complete = database.getWrappedDatabaseInstance().canKeepSubMillisKeys();
  }

  /** The keys of an index of a kind that stores them by value, {@code null} for any other. */
  private static SubMillisKeys of(final IndexInternal index) {
    if (index instanceof LSMTreeIndex lsmTree)
      return lsmTree.getSubMillisKeys();
    return index instanceof HashIndex hash ? hash.getSubMillisKeys() : null;
  }

  /** Reads the schema entry of the index. */
  public void load(final JSONObject indexJSON) {
    complete = indexJSON.getBoolean(MARKER, false);
  }

  /** Writes the marker into the schema entry of the index. */
  public void save(final JSONObject indexJSON, final byte[] keyTypes) {
    if (complete && hasSubMillisType(keyTypes))
      indexJSON.put(MARKER, true);
  }

  /** Records that every key was written with all its digits: the next schema save persists it. */
  public void markComplete() {
    complete = true;
  }

  /** Whether the schema entry of an index with such keys lacks the marker. */
  public boolean isUnmarked(final byte[] keyTypes) {
    return !complete && hasSubMillisType(keyTypes);
  }

  /** Whether the index cuts its keys to milliseconds: only a new file can hold them complete then. */
  public boolean isCutting(final byte[] keyTypes) {
    return isUnmarked(keyTypes) && isCutByOlderBuilds();
  }

  /** The key {@code index} stores for a converted key: the same one, or cut to milliseconds as the build that wrote the index did. */
  public Object toStoredKey(final Object convertedKey, final byte keyType, final IndexInternal index) {
    if (complete || !isSubMillisType(keyType) || !(convertedKey instanceof LocalDateTime dateTime) || !isCutByOlderBuilds())
      return convertedKey;
    final LocalDateTime cut = dateTime.truncatedTo(ChronoUnit.MILLIS);
    if (!warned && !cut.equals(dateTime))
      warn(index);
    return cut;
  }

  /** One warning for the type index, not one per bucket index: the siblings are told it was logged. */
  private void warn(final IndexInternal index) {
    warned = true;
    final TypeIndex owner = index.getTypeIndex();
    if (owner != null)
      for (final IndexInternal sibling : owner.getIndexesOnBuckets()) {
        final SubMillisKeys siblingKeys = of(sibling);
        if (siblingKeys != null)
          siblingKeys.warned = true;
      }
    LogManager.instance().log(this, Level.WARNING,
        "Index '%s' was written by an older version, or created while a server of the cluster ran one, which cuts its DATETIME_MICROS and "
            + "DATETIME_NANOS keys to milliseconds because '%s' is %s: a range can miss rows and a UNIQUE index refuses two values of one "
            + "millisecond. Once every server is upgraded, run REBUILD INDEX `%s` to key them with all their digits",
        owner != null ? owner.getName() : index.getName(),
        GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getKey(),
        ((Class<?>) GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue()).getName(), owner != null ? owner.getName() : index.getName());
  }

  /** The key class comes from the global setting ({@link BinaryTypes#getClassFromType}), as it did in the build that cut the keys. */
  private static boolean isCutByOlderBuilds() {
    final Class<?> dateTimeImplementation = GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue();
    return BinarySerializer.subMillisDateTimeImplementation(dateTimeImplementation) != dateTimeImplementation;
  }

  private static boolean hasSubMillisType(final byte[] keyTypes) {
    if (keyTypes != null)
      for (final byte keyType : keyTypes)
        if (isSubMillisType(keyType))
          return true;
    return false;
  }

  private static boolean isSubMillisType(final byte keyType) {
    return keyType == BinaryTypes.TYPE_DATETIME_MICROS || keyType == BinaryTypes.TYPE_DATETIME_NANOS;
  }
}
