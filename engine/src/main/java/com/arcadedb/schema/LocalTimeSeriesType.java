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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.DownsamplingTier;
import com.arcadedb.engine.timeseries.TimeSeriesBucket;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesMaintenanceScheduler;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesTagDictionary;
import com.arcadedb.engine.timeseries.codec.TimeSeriesCodec;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Level;

/**
 * Schema type for TimeSeries data. Extends LocalDocumentType and
 * owns a TimeSeriesEngine for managing sharded time-series storage.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LocalTimeSeriesType extends LocalDocumentType implements TimeSeriesType {

  public static final String KIND_CODE = "t";

  // Volatile, like every mutable member of the LocalDocumentType family (issues #7299, #7866): the setters and
  // fromJSON() write them under the schema lock, while queries and the maintenance scheduler read them lock-free.
  private volatile String                 timestampColumn;
  private volatile String                 precision;
  private volatile int                    shardCount;
  private volatile long                   retentionMs;
  private volatile long                   compactionBucketIntervalMs;
  private volatile int                    sealedFormatVersion  = TimeSeriesSealedStore.CURRENT_VERSION;
  // The id every sealed file of the type records and is checked against at open (issue #11274): drawn when the type is created, kept
  // across a rename, NO_OWNER for a type of a database written before it, whose files record none
  private volatile long                   sealedOwner          = TimeSeriesSealedStore.NO_OWNER;
  // A type created by this build writes the current mutable row format; one restored from JSON keeps
  // whatever version wrote its pages, which is what lets a pre-#5519 database open unchanged.
  private volatile int                    mutableFormatVersion = TimeSeriesBucket.CURRENT_VERSION;
  private final    AtomicBoolean          legacyPrecisionWarned = new AtomicBoolean();
  // filled before the type is reachable and handed to the engine and to every query as it is: copy-on-write, so the
  // sweep of PolymorphicBucketCacheTest.SchemaCopyOnWritePublication does not have to take that ordering on trust (#9989)
  private final    List<ColumnDefinition> tsColumns            = new CopyOnWriteArrayList<>();
  // Replaced, never mutated in place: TimeSeriesMaintenanceScheduler iterates the list it read with no lock held.
  // Always an immutable copy, so no caller of getDownsamplingTiers() can mutate the published list either.
  private volatile List<DownsamplingTier> downsamplingTiers    = List.of();
  private volatile TimeSeriesEngine    engine;
  /**
   * Set when schema load registered this type despite {@link #initEngine()} failing (issue #6356), so the type
   * stays visible in the schema and to {@code CHECK DATABASE} instead of silently disappearing. {@code null} means
   * the engine is available; a non-null reason means every read/write must fail loudly instead of acting on an
   * absent engine.
   */
  private volatile String engineUnavailableReason;
  /**
   * The lock that stands in for the shard compaction locks while there is no engine to own them (issue #7475). A
   * shard's {@code compactionLock} is what {@code TimeSeriesCompactionPause} (read side) and
   * {@code TimeSeriesSealedInstallLock} (write side) exclude each other through, but it lives on
   * {@code TimeSeriesShard} and there is no shard until {@link #initEngine()} has succeeded - which is exactly the
   * state the HA sealed-store repair runs in. This lock belongs to the TYPE, so it outlives every engine the type
   * ever has: the pause and the install lock take it BEFORE they look at the engine, and the repair that replaces
   * a missing engine holds its write half across the file move and {@link #initEngine()}. Not a general engine guard: schema
   * reload and snapshot install create and close engines without it.
   */
  private final ReadWriteLock engineLifecycleLock = new ReentrantReadWriteLock();

  public LocalTimeSeriesType(final LocalSchema schema, final String name) {
    super(schema, name);
  }

  /**
   * The name of a TIMESERIES type is not encoded the way the name of a document type is: it is the first part of the names of the files of
   * its engine ({@code <name>_shard_<n>}, the sealed file beside each, {@code <name>_tags}), written as given into the database directory.
   * It has to address files of that directory and nothing else, so a path separator and the control characters, which no file name holds,
   * are refused. Every other character keeps working, as it always did.
   *
   * @throws SchemaException when {@code typeName} is not a valid name for the files of the type
   */
  public static void checkValidName(final String typeName) {
    final String refusal = nameRefusal(typeName);
    if (refusal != null)
      throw new SchemaException(refusal);
  }

  /** Why {@code typeName} cannot name the files of a TIMESERIES type, or {@code null} when it can. See {@link #checkValidName}. */
  public static String nameRefusal(final String typeName) {
    if (typeName == null || typeName.isEmpty())
      return "Invalid TIMESERIES type name '" + typeName + "'";

    for (int i = 0; i < typeName.length(); ++i) {
      final char c = typeName.charAt(i);
      if (c == '/' || c == '\\')
        return "Invalid TIMESERIES type name '" + typeName + "': it cannot contain the character '" + c + "'";
      if (c < 0x20)
        return String.format("Invalid TIMESERIES type name: it cannot contain the control character \\u%04x", (int) c);
    }
    return null;
  }

  /**
   * Initializes the TimeSeriesEngine. Called after all column definitions are set.
   * Thread-safe: double-checked locking on the volatile {@code engine} field.
   */
  public synchronized void initEngine() throws IOException {
    if (engine != null)
      return;
    try {
      engine = new TimeSeriesEngine((DatabaseInternal) schema.getDatabase(), name, tsColumns,
          shardCount > 0 ? shardCount : 1, compactionBucketIntervalMs, mutableFormatVersion, sealedOwner);
    } catch (final IOException | RuntimeException e) {
      // Record why THIS attempt failed, so a retry that fails for a new reason does not keep reporting the old
      // one. Since #6839 this method is retried outside schema load - the HA sealed-blob repair path drives it -
      // and markEngineUnavailable() is deliberately restricted to the single-threaded load path, so without this
      // a second failure left CHECK DATABASE and requireEngine()'s message describing the FIRST one. Set here,
      // inside the same synchronized block that clears it on success, so the two can never interleave.
      engineUnavailableReason = e.getMessage() != null ? e.getMessage() : e.toString();
      throw e;
    }
    // A retry that succeeds after a prior markEngineUnavailable() must not leave the stale reason behind: nothing
    // else clears it, and getEngineUnavailableReason() otherwise keeps reporting why the engine failed even after
    // isEngineAvailable() has correctly flipped to true.
    engineUnavailableReason = null;
  }

  /**
   * Unchecked accessor, for engine-internal callers only (schema load/save, {@code CHECK DATABASE}, the
   * maintenance scheduler): it performs NO authorization. Every path that reaches the samples on behalf of a
   * user must go through {@link #getEngine(SecurityDatabaseUser.ACCESS)} or
   * {@link #requireEngine(SecurityDatabaseUser.ACCESS)} instead - a TimeSeries type owns no record bucket, so
   * the per-file check {@code LocalBucket} applies to a normal record never runs for it and the type-name check
   * these overloads perform is the only thing standing between a denied user and the data.
   */
  public TimeSeriesEngine getEngine() {
    return engine;
  }

  /**
   * Same as {@link #getEngine()} after verifying that the current user (if any) is entitled to {@code access} on
   * this type, throwing {@code SecurityException} otherwise. The check runs BEFORE the engine is looked at, so a
   * denied caller cannot tell an unavailable engine from an available one.
   */
  public TimeSeriesEngine getEngine(final SecurityDatabaseUser.ACCESS access) {
    checkAccess(access);
    return engine;
  }

  /**
   * Same as {@link #requireEngine()} after verifying that the current user (if any) is entitled to {@code access}
   * on this type, throwing {@code SecurityException} otherwise.
   */
  public TimeSeriesEngine requireEngine(final SecurityDatabaseUser.ACCESS access) {
    checkAccess(access);
    return requireEngine();
  }

  /**
   * Applies the per-type ACL for {@code access} on this type, throwing {@code SecurityException} when the current
   * user is not entitled to it. A no-op when no user is bound to the current context (embedded usage, internal
   * replication/import).
   */
  public void checkAccess(final SecurityDatabaseUser.ACCESS access) {
    SecurityHelper.checkAccessOnType((DatabaseInternal) schema.getDatabase(), this, access);
  }

  /**
   * The refusal of a statement that would rewrite stored samples ({@code UPDATE}), which no storage layer of a TIMESERIES type supports:
   * the statement used to report 0 rows, and kept every sample (issue #10336). Names what does change the samples of a type: a sample
   * is deleted - by time range and tags, or all of them - and written again (issue #10342).
   */
  public String immutableSamplesRefusal(final String statement) {
    return "Cannot " + statement + " the samples of the TIMESERIES type '" + getName() + "': a sample cannot be updated once written. To "
        + "change one, delete it with DELETE FROM " + getName() + " WHERE " + getTimestampColumn() + " = <timestamp> [AND <tag> = <value>"
        + " ...] and insert it again; DELETE with a time range and TRUNCATE TYPE remove more, and the RETENTION of the type removes the "
        + "samples older than it";
  }

  /**
   * Marks this type as registered but without a usable storage engine (issue #6356): {@link #initEngine()} failed
   * during schema load, most commonly because one derived file (a {@code .ts.sealed} sealed store) could not be
   * opened. Package-private: only {@code LocalSchema.readConfiguration()} calls this, on the same path that would
   * otherwise have thrown and left the type out of the schema entirely, and always from the single-threaded
   * schema-load path - never concurrently with {@link #initEngine()}. {@code synchronized} to match
   * {@link #initEngine()}, so a future caller cannot reintroduce a stale-reason race between the two.
   */
  synchronized void markEngineUnavailable(final String reason) {
    this.engineUnavailableReason = reason != null ? reason : "unknown error";
  }

  /**
   * The lock that excludes a copy of the database from the creation of this type's engine, see the field. Locking
   * protocol: always acquired BEFORE any of the type's shard compaction locks, never while holding one, and in
   * type-name order across types ({@code TimeSeriesShardOrder}).
   */
  public ReadWriteLock getEngineLifecycleLock() {
    return engineLifecycleLock;
  }

  public boolean isEngineAvailable() {
    return engine != null;
  }

  /**
   * The id every sealed file of this type records, shard by shard, and is checked against when the engine opens it (issue #11274), or
   * {@code TimeSeriesSealedStore.NO_OWNER} for a type of a database written before it.
   */
  public long getSealedOwner() {
    return sealedOwner;
  }

  /** Set by {@link TimeSeriesTypeBuilder} on the type it creates, before its engine exists; read back from the schema afterwards. */
  void setSealedOwner(final long sealedOwner) {
    this.sealedOwner = sealedOwner;
  }

  /**
   * Why {@link #getEngine()} returns {@code null}, or {@code null} if the engine is available. Surfaced by
   * {@code CHECK DATABASE} and by {@link #requireEngine()}'s message.
   */
  public String getEngineUnavailableReason() {
    return engineUnavailableReason;
  }

  /**
   * Non-null accessor for read/write call sites that cannot do anything useful with a missing engine: throws
   * naming the type and, when known, why the engine never started, instead of letting a {@code null} reach a
   * {@code NullPointerException} with no context (issue #6356).
   */
  public TimeSeriesEngine requireEngine() {
    final TimeSeriesEngine current = engine;
    if (current == null)
      throw new DatabaseOperationException(
          "TimeSeries type '" + name + "' has no storage engine available" + (engineUnavailableReason != null ?
              ": " + engineUnavailableReason :
              " (it may still be initializing)"));
    return current;
  }

  public void close() {
    if (engine != null) {
      try {
        engine.close();
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Error closing TimeSeriesEngine for type '%s': %s", e, name, e.getMessage());
      }
      engine = null;
    }
  }

  /**
   * Retires the engine of a type instance that a schema reload has replaced (issue #9886): unlike {@link #close()}, it
   * leaves open the files registered with the schema, which the replacement engine is built on. See
   * {@link TimeSeriesEngine#closeSuperseded()}.
   */
  void closeSuperseded() {
    final TimeSeriesEngine current = engine;
    if (current != null) {
      current.closeSuperseded();
      engine = null;
    }
  }

  /**
   * Drops this timeseries type: deletes all shard data files (mutable bucket and sealed store)
   * from disk and shuts down the engine.
   * <p>
   * The files go whether or not the engine started (issue #10866): a type whose engine could not open (issue #6356) still owns its
   * buckets, its sealed files and its tag dictionary - {@link #collectOwnedComponentFiles} already names them to the drop - and left
   * behind they came back registered at every open, and a type created later under the same name adopted the samples of the dropped
   * one. The maintenance of the type stops with it, so no pass of it is scheduled on a name another type may take.
   */
  public void drop() {
    schema.cancelTimeSeriesMaintenance(name);

    final TimeSeriesEngine current = engine;
    if (current != null) {
      try {
        current.drop();
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Error dropping TimeSeriesEngine for type '%s': %s", e, name, e.getMessage());
      }
      engine = null;
    } else
      dropFilesWithoutEngine();
  }

  /**
   * The files of a type whose engine could not start (issue #6356), dropped the way the engine drops them: each component found by
   * the name the engine would look it up by, then the sealed file of every shard, which no component holds.
   */
  private void dropFilesWithoutEngine() {
    final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
    for (final String componentName : engineComponentNames(name))
      if (schema.getFileByName(componentName) instanceof PaginatedComponent component) {
        final int fileId = component.getFileId();
        try {
          database.getPageManager().deleteFile(database, fileId);
          database.getFileManager().dropFile(fileId);
          // unregistered only once the file is gone, as the engine's own drop does: a file that could not be deleted stays a
          // component of the schema, which the drop then reports as left behind rather than hiding it
          schema.removeFile(fileId);
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.WARNING, "Error dropping the file '%s' of TIMESERIES type '%s': %s", e, componentName,
              name, e.getMessage());
        }
      }

    // the type's own name names the files exactly as the engine names them (TimeSeriesSealedStore.sealedFileNameFor), which holds for a
    // name checkValidName accepts: a type read from a schema that stored another one never had an engine, and has no file to delete
    if (nameRefusal(name) != null)
      return;

    final String directory = database.getDatabasePath() + File.separator;
    for (int i = 0; i < engineShardCount(); i++)
      try {
        TimeSeriesSealedStore.deleteFiles(database.getFileManager(), directory + name + "_shard_" + i);
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Error dropping the sealed file of shard %d of TIMESERIES type '%s': %s", e, i,
            name, e.getMessage());
      }
  }

  /**
   * A TIMESERIES type is created under the rules of {@link #checkValidName}, not under those of a document type (a ',' is a name it
   * can be created with), so those are the rules its rename asks of the new name (issue #14465).
   */
  @Override
  protected void checkRenameTargetName(final String oldName, final String newName) {
    checkValidName(newName);
  }

  /**
   * The rename moves the files inside the session that publishes it, under the database write lock (issue #15037), and a shard's
   * files move under that shard's rewrite mutex ({@link TimeSeriesEngine#renameFiles}). A compaction, a merge or a downsample holds
   * that mutex while it takes a database lock, so a rename that took the mutex under the write lock would wait for a compaction
   * that waits for it. The mutex of every shard is therefore owned first, before the session, the order every rewrite of the sealed
   * files already follows (issue #13344); the moves inside the session then take it again at no cost.
   */
  @Override
  protected void runRenameHoldingFileRewrites(final Runnable rename) {
    final TimeSeriesEngine current = engine;
    if (current == null)
      rename.run();
    else
      current.runOwningEveryShardRewrite(rename);
  }

  /**
   * The rename steps of a TIMESERIES type (issue #10749): the document part, then the files of the engine, which hold every sample
   * and are named after the type - per shard a mutable bucket and the sealed file beside it, and one tag dictionary. The rename used
   * to move the document part only: the session kept reading the engine still open on the old files, and the next open built an
   * empty engine under the new name, stranding every sample. Refused before anything moves when a file the engine would move to is
   * already there; a failure moves back what was moved. Runs with {@link #renameLock} held, forward and to roll back.
   */
  @Override
  protected void renameFiles(final String newName) {
    final String oldName = name;
    // both names go into the names of the files the engine moves: judged before any of them is looked at
    checkValidName(newName);
    checkValidName(oldName);
    // a target name taken by a type is refused by the document part, as a collision of names, before any file is looked at
    if (!schema.existsType(newName))
      checkEngineFilesCanMove(oldName, newName);

    // the old name stays this type's until the engine's files, which still carry it, have moved: a type created under it meanwhile
    // would find them and take them
    renameDocumentPartKeepingOldName(newName);
    try {
      final TimeSeriesEngine current = engine;
      if (current != null)
        current.renameFiles(oldName, newName);
      else
        renameFilesWithoutEngine(oldName, newName);
    } catch (final IOException | RuntimeException e) {
      try {
        restoreReservedName(oldName);
      } catch (final RuntimeException rollback) {
        e.addSuppressed(rollback);
      }
      throw new SchemaException("Error on renaming the files of the TIMESERIES type '" + oldName + "' to '" + newName + "'", e);
    }
    releaseReservedName(oldName);
  }

  /**
   * The rename is published: the engine names the type by its new name in what it ships to the followers from now on, and its
   * maintenance follows the name, or a type created later under the old one would cancel it (issue #10749).
   */
  @Override
  protected void renamePublished(final String oldName) {
    final TimeSeriesEngine current = engine;
    if (current != null)
      current.setTypeName(name);

    final TimeSeriesMaintenanceScheduler scheduler = schema.getTimeSeriesMaintenanceScheduler();
    if (scheduler.isScheduled(oldName)) {
      scheduler.cancel(oldName);
      scheduler.schedule(schema.getDatabase(), this);
    }
  }

  /** The engine's components: the mutable bucket of each shard and the tag dictionary (issue #10749). */
  @Override
  protected void collectOwnedComponentFiles(final Collection<Integer> fileIds) {
    final TimeSeriesEngine current = engine;
    if (current != null) {
      for (int i = 0; i < current.getShardCount(); i++)
        fileIds.add(current.getShard(i).getMutableBucket().getFileId());
      if (current.getTagDictionary() != null)
        fileIds.add(current.getTagDictionary().getFileId());
      return;
    }
    // no engine (issue #6356): the components the engine would be built on, found by the names it would look them up by
    for (final String componentName : engineComponentNames(name))
      if (schema.getFileByName(componentName) instanceof PaginatedComponent component)
        fileIds.add(component.getFileId());
  }

  /**
   * Refuses a rename whose target names a file already there: a component or a sealed file left under that name by another type
   * would be adopted by this type's engine at the next open, or overwritten.
   * <p>
   * A component is a schema object of its own, whose name the caller's choice of type name collides with (a bucket created as
   * {@code <newName>_shard_0}, the bucket of a document type named {@code <newName>_shard}), so it is refused as a taken name, which
   * every wire answers as a conflict (issue #10796). A sealed file is not one: no schema object holds it.
   * <p>
   * The files of a type of that name dropped in the same schema change are no reason to refuse: they go first (issue #14339).
   */
  private void checkEngineFilesCanMove(final String oldName, final String newName) {
    publishDropsInTheWayOf(newName);
    for (final String componentName : engineComponentNames(newName)) {
      final Component holder = schema.getFileByName(componentName);
      if (holder != null)
        throw new AlreadyExistsException(kindHolding(holder, componentName),
            "Cannot rename the TIMESERIES type '" + oldName + "' to '" + newName + "': the component '" + componentName
                + "' its samples would move to already exists. Nothing was changed");
    }
    final File sealed = findSealedFile(newName);
    if (sealed != null)
      throw new SchemaException("Cannot rename the TIMESERIES type '" + oldName + "' to '" + newName + "': the sealed file '"
          + sealed.getName() + "' its samples would move to already exists. Nothing was changed");
  }

  /**
   * Refuses the creation of this type when a sealed file is already sitting at a name its engine would open (issue #10925). No
   * schema object holds a sealed file, so nothing else stops the engine from adopting it: a file restored by hand, copied with the
   * directory, left by a delete that failed, or by a type dropped before, would answer the samples of that type as this one's, and
   * keep answering them after a reopen. The same rule as the rename, which refuses it for the target name.
   */
  void checkNoSealedFileInTheWay() {
    final File sealed = findSealedFile(name);
    // One of a dropped type is left to publishDropsInTheWay(), which deletes it first or refuses as long as it cannot
    if (sealed != null && !schema.isDroppedFile(sealed.toPath()))
      throw new SchemaException("Cannot create the TIMESERIES type '" + name + "': the sealed file '" + sealed.getName()
          + "' already exists and its samples would be adopted by the new type. Remove or move the file and retry");
  }

  /**
   * Publishes the drop of a former type of this name that is not published yet, before the store of this one takes the names of its
   * files (issue #14339). The sealed files carry no file id, so one that is still on disk after that refuses the creation.
   *
   * @throws NeedRetryException when a file of the former type could not be deleted yet
   */
  void publishDropsInTheWay() {
    publishDropsInTheWayOf(name);
    // The sealed files are named after the components, so the names of those cover them
    for (final String componentName : engineComponentNames(name))
      schema.publishRenamesThatLeft(componentName);
    checkNoSealedFileInTheWay();
  }

  /** Publishes, and so deletes, the queued files that carry a name the engine of a type named {@code typeName} would use. */
  private void publishDropsInTheWayOf(final String typeName) {
    for (final String componentName : engineComponentNames(typeName))
      schema.publishDropsInTheWayOf(componentName);

    for (int i = 0; i < engineShardCount(); i++)
      schema.publishDropsInTheWayOf(sealedFilePath(typeName, i));
  }

  /**
   * For a type a schema load brings: the creation that a follower applies did not go through {@link #publishDropsInTheWay()} here, so
   * a sealed file of a former type of this name that this node dropped can still be listed, or on disk (issue #14339).
   *
   * @throws IOException when one could not be deleted: the engine must not open it
   */
  void releaseDroppedSealedFiles() throws IOException {
    for (int i = 0; i < engineShardCount(); i++)
      schema.releaseDroppedSealedFile(sealedFilePath(name, i), true);
  }

  private Path sealedFilePath(final String typeName, final int shardIndex) {
    return Path.of(schema.getDatabase().getDatabasePath(), TimeSeriesSealedStore.sealedFileNameFor(typeName, shardIndex));
  }

  /** The first sealed file of a type named {@code typeName} already on disk, or {@code null} when there is none. */
  private File findSealedFile(final String typeName) {
    final String directory = schema.getDatabase().getDatabasePath() + File.separator;
    for (int i = 0; i < engineShardCount(); i++) {
      final File sealed = new File(directory + TimeSeriesSealedStore.sealedFileNameFor(typeName, i));
      if (sealed.exists())
        return sealed;
    }
    return null;
  }

  /**
   * The kind of schema object that holds the name of {@code holder}: a bucket, an index, or {@code null} for another component (a
   * component left by a type that no longer exists), which {@link AlreadyExistsException} words as a schema object.
   */
  private AlreadyExistsException.Kind kindHolding(final Component holder, final String componentName) {
    if (holder instanceof Bucket)
      return AlreadyExistsException.Kind.BUCKET;
    if (schema.existsIndex(componentName))
      return AlreadyExistsException.Kind.INDEX;
    return null;
  }

  /**
   * The files of a type whose engine could not start (issue #6356) are moved through their components all the same: nothing rewrites
   * them, and a retry of the engine, or the next open, looks them up by the type's name.
   */
  private void renameFilesWithoutEngine(final String oldName, final String newName) throws IOException {
    final String directory = schema.getDatabase().getDatabasePath() + File.separator;
    final List<String> oldNames = engineComponentNames(oldName);
    final List<String> newNames = engineComponentNames(newName);
    // the index of each name moved, in order: a component (a shard's bucket carries its sealed file), or a bare sealed file
    final List<Integer> moved = new ArrayList<>();
    try {
      for (int i = 0; i < oldNames.size(); i++) {
        if (schema.getFileByName(oldNames.get(i)) instanceof PaginatedComponent paginated) {
          paginated.rename(newNames.get(i));
          moved.add(i);
        } else if (i < engineShardCount()) {
          // a shard with no bucket component left can still have a sealed file; the last name, the tag dictionary, has none
          final File sealedFile = new File(directory + oldNames.get(i) + TimeSeriesSealedStore.FILE_EXTENSION);
          // listed before it moves, as a component is by its own rename (issue #15775)
          if (sealedFile.exists())
            schema.journalFileRename(sealedFile.toPath(), Path.of(directory + newNames.get(i) + TimeSeriesSealedStore.FILE_EXTENSION));
          TimeSeriesSealedStore.renameFile(directory + oldNames.get(i), directory + newNames.get(i));
          moved.add(i);
        }
      }
    } catch (final IOException | RuntimeException e) {
      for (int m = moved.size() - 1; m >= 0; m--) {
        final int i = moved.get(m);
        try {
          if (schema.getFileByName(newNames.get(i)) instanceof PaginatedComponent paginated)
            paginated.rename(oldNames.get(i));
          else
            TimeSeriesSealedStore.renameFile(directory + newNames.get(i), directory + oldNames.get(i));
        } catch (final IOException | RuntimeException rollback) {
          e.addSuppressed(rollback);
        }
      }
      throw e;
    }
  }

  /** The component names of the engine of a type named {@code typeName}: one bucket per shard, then the tag dictionary. */
  private List<String> engineComponentNames(final String typeName) {
    final int shards = engineShardCount();
    final List<String> names = new ArrayList<>(shards + 1);
    for (int i = 0; i < shards; i++)
      names.add(typeName + "_shard_" + i);
    names.add(typeName + TimeSeriesTagDictionary.NAME_SUFFIX);
    return names;
  }

  private int engineShardCount() {
    return shardCount > 0 ? shardCount : 1;
  }

  @Override
  public String getTimestampColumn() {
    return timestampColumn;
  }

  public void setTimestampColumn(final String timestampColumn) {
    checkForSchemaMutation();
    this.timestampColumn = timestampColumn;
  }

  @Override
  public String getPrecision() {
    return precision;
  }

  /**
   * Inside a schema recording session, like {@link #setDownsamplingTiers}: {@code ALTER TIMESERIES TYPE ... PRECISION}
   * changes it on a live type, and under HA only the session ships the schema to the followers (issues #9747, #9800).
   */
  public void setPrecision(final String precision) {
    checkForSchemaMutation();
    getSchema().getEmbedded().recordChange(() -> this.precision = precision);
  }

  /**
   * True the first time it is called on this instance only: the maintenance scheduler logs the suspension of a
   * legacy-precision type once (issue #9800). Kept on the instance because the type's equality is by name, so a set of
   * types would mistake the same-named type of another database for this one.
   */
  public boolean firstLegacyPrecisionWarning() {
    return !legacyPrecisionWarned.getAndSet(true);
  }

  @Override
  public int getShardCount() {
    return shardCount;
  }

  public void setShardCount(final int shardCount) {
    checkForSchemaMutation();
    this.shardCount = shardCount;
  }

  @Override
  public long getRetentionMs() {
    return retentionMs;
  }

  public void setRetentionMs(final long retentionMs) {
    checkForSchemaMutation();
    this.retentionMs = retentionMs;
  }

  @Override
  public long getCompactionBucketIntervalMs() {
    return compactionBucketIntervalMs;
  }

  public void setCompactionBucketIntervalMs(final long compactionBucketIntervalMs) {
    checkForSchemaMutation();
    this.compactionBucketIntervalMs = compactionBucketIntervalMs;
  }

  @Override
  public List<ColumnDefinition> getTsColumns() {
    return tsColumns;
  }

  public void addTsColumn(final ColumnDefinition column) {
    checkForSchemaMutation();
    tsColumns.add(column);
  }

  /**
   * The declared time-series column named {@code columnName} - the TIMESTAMP, a TAG or a FIELD named in
   * {@code CREATE TIMESERIES TYPE} - or {@code null} when the type declares no such column.
   * <p>
   * This list is the only thing the write path consults: {@code SaveElementStep#saveToTimeSeries} walks
   * {@link #getTsColumns()} and reads the document under each column's name, so a value arriving under any other
   * name is discarded without a word (issue #7567). The list is filled once, by {@link TimeSeriesTypeBuilder#create()}
   * or by {@link #fromJSON(JSONObject)}, and there is no supported way to extend it afterwards.
   */
  @Override
  public ColumnDefinition getTsColumn(final String columnName) {
    // Indexed over the ArrayList rather than an enhanced for: this runs on the DDL path for every property
    // validation and a column list is a handful of entries, so the iterator allocation buys nothing.
    for (int i = 0; i < tsColumns.size(); i++) {
      final ColumnDefinition col = tsColumns.get(i);
      if (col.getName().equals(columnName))
        return col;
    }
    return null;
  }

  /**
   * Whether {@code columnName} is one of this type's declared time-series columns. See {@link #getTsColumn(String)}
   * for why a schema property outside that set can never hold a value.
   */
  @Override
  public boolean isDeclaredColumn(final String columnName) {
    return getTsColumn(columnName) != null;
  }

  /**
   * Whether a value set on a document of this type under {@code propertyName} must reach the append UNCONVERTED, because
   * the SQL time series step converts it once, where it can refuse it naming the column (issue #10137). That holds for every TAG
   * and FIELD column: the document layer's {@code Type.convert} would otherwise coerce the value first - a number into a BOOLEAN
   * column to {@code true}, a number into a STRING column to its text - and {@link ColumnDefinition#storableValue}, which refuses
   * both on the line protocol, gRPC and Prometheus remote write, would only ever see a value of the right class.
   * <p>
   * A DATE/DATETIME column is no exception (issue #10233): the step applies the document conversion itself, because a number
   * written by SQL into a datetime is epoch MILLIS whatever the column's precision, the contract issues #9643 and #9724 pinned,
   * where the other surfaces read it as a count in the column's own unit. Done there, a value the column refuses is refused like
   * any other, instead of by a bare {@code IllegalArgumentException} out of the document layer. Only the TIMESTAMP column keeps
   * the document conversion.
   */
  public boolean skipsDocumentConversion(final String propertyName) {
    final ColumnDefinition col = getTsColumn(propertyName);
    return col != null && col.getRole() != ColumnDefinition.ColumnRole.TIMESTAMP;
  }

  /**
   * The declared column names, in declaration order, for error messages that have to tell the user what the type
   * actually accepts.
   */
  @Override
  public List<String> getTsColumnNames() {
    final List<String> names = new ArrayList<>(tsColumns.size());
    for (int i = 0; i < tsColumns.size(); i++)
      names.add(tsColumns.get(i).getName());
    return names;
  }

  @Override
  public List<DownsamplingTier> getDownsamplingTiers() {
    return downsamplingTiers;
  }

  /**
   * Inside a schema recording session, which saves {@code schema.json} and, under HA, ships it to the followers: the
   * bare save {@code ALTER TIMESERIES TYPE} used to follow this with rewrote the leader's file only (issue #9747).
   */
  public void setDownsamplingTiers(final List<DownsamplingTier> tiers) {
    checkForSchemaMutation();
    final List<DownsamplingTier> newTiers = tiers != null ? List.copyOf(tiers) : List.of();
    getSchema().getEmbedded().recordChange(() -> this.downsamplingTiers = newTiers,
        () -> SchemaDocumentSize.PROPERTY_SIZE * (newTiers.size() - this.downsamplingTiers.size()));
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = super.toJSON();
    // Override kind to "t"
    json.put("type", KIND_CODE);

    // TimeSeries-specific fields
    json.put("timestampColumn", timestampColumn);
    if (precision != null)
      json.put("precision", precision);
    json.put("shardCount", shardCount);
    json.put("retentionMs", retentionMs);
    if (compactionBucketIntervalMs > 0)
      json.put("compactionBucketIntervalMs", compactionBucketIntervalMs);
    json.put("sealedFormatVersion", sealedFormatVersion);
    if (sealedOwner != TimeSeriesSealedStore.NO_OWNER)
      json.put("sealedOwner", sealedOwner);
    // The version that wrote this type's pages, NOT the current constant: rewriting an existing v0
    // type as v1 would tell the next open to read inline tag bytes as dictionary ids.
    json.put("mutableFormatVersion", mutableFormatVersion);

    final JSONArray colArray = new JSONArray();
    for (final ColumnDefinition col : tsColumns) {
      final JSONObject colJson = new JSONObject();
      colJson.put("name", col.getName());
      colJson.put("dataType", col.getDataType().name());
      colJson.put("role", col.getRole().name());
      // The codec is not recorded inside a sealed block: it is resolved from the schema when the store
      // is opened, so it must be persisted or a future change to the default table would silently
      // decode existing blocks with the wrong codec (issue #5475).
      colJson.put("compression", col.getCompressionHint().name());
      colArray.put(colJson);
    }
    json.put("tsColumns", colArray);

    if (!downsamplingTiers.isEmpty()) {
      final JSONArray tierArray = new JSONArray();
      for (final DownsamplingTier tier : downsamplingTiers) {
        final JSONObject tierJson = new JSONObject();
        tierJson.put("afterMs", tier.afterMs());
        tierJson.put("granularityMs", tier.granularityMs());
        if (tier.offsetMs() != 0)
          tierJson.put("offsetMs", tier.offsetMs());
        tierArray.put(tierJson);
      }
      json.put("downsamplingTiers", tierArray);
    }

    return json;
  }

  /**
   * Restores TimeSeries-specific fields from schema JSON.
   */
  public void fromJSON(final JSONObject json) {
    timestampColumn = json.getString("timestampColumn", null);
    precision = json.getString("precision", null);
    shardCount = json.getInt("shardCount", 1);
    retentionMs = json.getLong("retentionMs", 0L);
    compactionBucketIntervalMs = json.getLong("compactionBucketIntervalMs", 0L);
    sealedFormatVersion = json.getInt("sealedFormatVersion", 0);
    // Older sealed formats are read as they stand (issue #7089 added a statistic without dropping the previous
    // layout); only a NEWER one, which this build cannot know how to read, is refused - as the mutable check below.
    if (sealedFormatVersion > TimeSeriesSealedStore.CURRENT_VERSION)
      throw new IllegalStateException(
          "Unsupported sealed store format version " + sealedFormatVersion + " (this build supports up to " +
              TimeSeriesSealedStore.CURRENT_VERSION + ") for TimeSeries type '" + name + "'");
    sealedOwner = json.getLong("sealedOwner", TimeSeriesSealedStore.NO_OWNER);
    // Older mutable formats stay readable: the version selects the row layout rather than gating the
    // open, so a type written before the tag dictionary (issue #5519) keeps its inline tag columns.
    // Only a version this build does not know about is refused.
    mutableFormatVersion = json.getInt("mutableFormatVersion", 0);
    if (mutableFormatVersion > TimeSeriesBucket.CURRENT_VERSION)
      throw new IllegalStateException(
          "Unsupported mutable bucket format version " + mutableFormatVersion + " (this build supports up to " +
              TimeSeriesBucket.CURRENT_VERSION + ") for TimeSeries type '" + name + "'");

    // Refilled in place, unlike downsamplingTiers: fromJSON only runs on the fresh instance LocalSchema builds at
    // schema load, before the type is registered and reachable by any reader.
    tsColumns.clear();
    final JSONArray colArray = json.getJSONArray("tsColumns", null);
    if (colArray != null) {
      for (int i = 0; i < colArray.length(); i++) {
        final JSONObject colJson = colArray.getJSONObject(i);
        final Type dataType = Type.getTypeByName(colJson.getString("dataType"));
        final ColumnDefinition.ColumnRole role = ColumnDefinition.ColumnRole.valueOf(colJson.getString("role"));
        // A schema written before issue #5475 has no codec recorded; its blocks were encoded with the
        // codec table of that build, so that table is what must decode them.
        final String compression = colJson.getString("compression", null);
        final TimeSeriesCodec codec = compression != null ?
            TimeSeriesCodec.valueOf(compression) :
            ColumnDefinition.legacyCodecFor(dataType, role);
        tsColumns.add(new ColumnDefinition(colJson.getString("name"), dataType, role, codec));
      }
    }

    // Built aside and published with one volatile write, so a reader holding the previous list never sees it change.
    final List<DownsamplingTier> tiers = new ArrayList<>();
    final JSONArray tierArray = json.getJSONArray("downsamplingTiers", null);
    if (tierArray != null) {
      for (int i = 0; i < tierArray.length(); i++) {
        final JSONObject tierJson = tierArray.getJSONObject(i);
        tiers.add(new DownsamplingTier(
            tierJson.getLong("afterMs"),
            tierJson.getLong("granularityMs"),
            tierJson.getLong("offsetMs", 0L)
        ));
      }
    }
    downsamplingTiers = List.copyOf(tiers);
  }
}
