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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.ExistingRecordsCheck;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.ThreadBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.util.*;
import java.util.function.Predicate;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.LongSupplier;
import java.util.logging.Level;

public class LocalDocumentType implements DocumentType {
  /** Suffix of the default name of a COLUMNAR index, see {@link #defaultIndexName}. */
  public static final String COLUMNAR_NAME_SUFFIX = "_columnar";

  /**
   * Serialises renames of THIS type against each other (issue #7937). Deliberately a lock of the type instance and
   * not the database write lock: every bucket rename waits for the whole database's page flush queue to drain, and
   * holding the schema write lock across N such drains is the stall the engine keeps outside every lock. Two
   * renames of DIFFERENT types do not contend. Reentrant because {@code LocalVertexType.renameFiles()} calls
   * {@link #renameDocumentPart} - and again to roll back - inside its own critical section.
   * <p>
   * Which call publishes is said by the entry point, not read off this lock (issues #9762, #9891): {@link #rename} is the
   * public, publishing one and refuses to run on a thread that already holds this lock, and {@link #renameDocumentPart}
   * is the nested one that only moves files and refuses to run on a thread that does not. A hold count would have taken
   * a future caller that locks this and then calls {@code rename()} for a nested call, and never published its rename.
   * <p>
   * Lock hierarchy: this lock is taken BEFORE the database write lock, never after. No path may hold the database
   * write lock and then call {@code rename()} (today only {@code ALTER TYPE} does, without holding it). {@link LocalSchema#dropType}
   * takes it the same way, so a drop never runs in the middle of the moves of the files of a rename (#14340): from inside a schema
   * frame, which already owns the write lock, it only tries the lock and refuses the drop when a rename holds it.
   */
  final ReentrantLock renameLock = new ReentrantLock();

  // Reassigned by rename() under the schema write lock (with a rollback assignment on failure) and read lock-free by
  // getName() and by instanceOf(String), which openCypher's Labels calls during query planning while holding no
  // database lock. Volatile for the same reason as the copy-on-write members below: without it a planning thread has
  // no happens-before edge against a concurrent ALTER TYPE ... NAME and can match on either spelling indefinitely
  // (issues #6678, #7033, #7119, #7299).
  protected volatile String                         name;
  protected final LocalSchema                       schema;
  // Mutated in place by linkSuperType/unlinkSuperType under the schema lock and walked lock-free by instanceOf() from query
  // planning: copy-on-write, so a reader walks a consistent snapshot of a list that changes only on DDL (#9989)
  protected final List<LocalDocumentType>           superTypes                   = new CopyOnWriteArrayList<>();
  protected final List<LocalDocumentType>           subTypes                     = new CopyOnWriteArrayList<>();
  // Sixth member of the copy-on-write family: reassigned by setAliases under the schema mutation lock and read
  // lock-free by instanceOf(String) from openCypher label resolution during query planning. Volatile for the
  // publication edge, and always assigned an unmodifiable COPY: setAliases used to store the caller's set by
  // reference, so a caller that kept its set and mutated it afterwards was editing live schema state that a
  // lock-free reader is walking (issue #7299).
  private volatile Set<String>                      aliases                      = Set.of();
  // Mutated by CREATE/DROP PROPERTY under the schema write lock. Record creation reads it under the read lock and is
  // therefore excluded, but two readers are not: query planning, and toJSON() - which LocalSchema.recordFileChanges
  // calls to save schema.json AFTER the write lock is released, so a save running alongside another thread's DDL threw
  // ConcurrentModificationException straight out of a plain HashMap. Concurrent, so a reader crossing an in-flight
  // mutation sees a weakly consistent view of it rather than a corrupt one (#6799).
  protected final Map<String, Property>             properties                   = new ConcurrentHashMap<>();
  // The definitions, by property name, of the properties the last load could not create (issue #11301): not served, written back
  // to schema.json as read until CREATE PROPERTY or DROP PROPERTY of the name. Replaced whole, never mutated in place
  private volatile Map<String, JSONObject>          unrestorableProperties       = Map.of();
  // Read on every write of a record (getPolymorphicBucketIndexByBucketId) with no lock held, mutated in place by CREATE and
  // DROP INDEX: concurrent, and so is each list it holds (#9989)
  protected final Map<Integer, List<IndexInternal>> bucketIndexesByBucket        = new ConcurrentHashMap<>();
  protected final Map<List<String>, TypeIndex>      indexesByProperties          = new ConcurrentHashMap<>();
  // The same lists without the bucket indexes no write maintains (COLUMNAR), so the indexer reads them without filtering on every
  // write. Mutated together with bucketIndexesByBucket, at the same two sites
  private final   Map<Integer, List<IndexInternal>> maintainedIndexesByBucket    = new ConcurrentHashMap<>();
  /**
   * The COLUMNAR indexes, kept apart from {@link #indexesByProperties}: a COLUMNAR index answers facets and no lookup, so it
   * coexists with a key index on the same property (one index per property set and FAMILY). Keyed like the other map, by the
   * index property list ({@code [brand]}, {@code [tags by item]}).
   */
  private final   Map<List<String>, TypeIndex>      columnarIndexesByProperties  = new ConcurrentHashMap<>();
  /**
   * The FULL_TEXT indexes a key index already holds the properties of (issue #13472): a FULL_TEXT index answers token searches
   * and no ordered lookup, so it coexists with a key index on the same property, as a Neo4j TEXT or FULLTEXT index does with a
   * RANGE one. A FULL_TEXT index on properties no key index holds stays in {@link #indexesByProperties}, where it always was, so
   * every reader that finds it there still does; the second family is the latecomer of the two, see {@link #indexMapOf}.
   */
  private final   Map<List<String>, TypeIndex>      fullTextIndexesByProperties  = new ConcurrentHashMap<>();
  /**
   * Final review C-M3: {@link #getAllIndexes(boolean) getAllIndexes(false)} once the type has a COLUMNAR index (or a FULL_TEXT one
   * next to a key index), every map in one unmodifiable list, so the per-commit and per-query callers allocate nothing; rebuilt by
   * {@link #refreshOwnIndexes()} after every change of any map, null while there is none (the key map's own view is answered then,
   * as always).
   */
  private volatile Collection<TypeIndex>            ownIndexesWithColumnar;
  /**
   * The property lists of the indexes {@link TypeIndexBuilder} is populating right now (issue #9331). The index is registered
   * bucket by bucket, each bucket index before its entries are committed, so for the whole build it covers only part of
   * the records: a query that picked it answered with the rows of the buckets built so far, empty ones included.
   * <p>
   * A count per property list and not a flag: ArcadeDB keeps one index per property set, so two builds on the same properties
   * are two attempts at the same index, and the marker has to outlive the first to finish. The index belongs to the type the
   * builder runs on, which is also the type the readiness check asks (the TypeIndex is minted on it), subtypes included.
   */
  private final Map<ConstructionKey, AtomicInteger> indexesUnderConstruction     = new ConcurrentHashMap<>();

  /** The index a build populates: its properties and whether it is the COLUMNAR one or the key one on them. */
  private record ConstructionKey(List<String> propertyNames, Schema.INDEX_TYPE family) {
  }

  /**
   * The property lists of the UNIQUE indexes whose build leaves the uniqueness check to one pass over the finished index (issue
   * #10349): a commit of that build does not look each key up in the index it is filling, which is what made the build quadratic.
   * Set by {@link TypeIndexBuilder} once it holds the database write lock and has decided over any existing index, and given back
   * under that lock as soon as its final pass has run: for that span nobody else commits to the index, and no other index on these
   * properties is live. It is a set and not a count because two builds of the same properties cannot overlap under that lock.
   * <p>
   * Keyed by the property list of THIS type, which names exactly one UNIQUE index: there is one key index per property set on a type
   * (a COLUMNAR index on the same properties is never unique, so the commit never asks for it), the bucket indexes of a type (its
   * sub-types' buckets included) all carry that type's name, and an index of a super type on the same properties belongs to the super
   * type's own registry, which is never asked for these buckets.
   */
  private final Set<List<String>>                   indexesWithDeferredUniqueCheck = ConcurrentHashMap.newKeySet();
  // Counted in the database's BEFORE READ listener total, so a read of a database nobody listens to skips finding the
  // registry of every record's type (issue #9997)
  // Not final for replace() alone
  protected volatile RecordEventsRegistry           events;
  // The triggers declared ON this type (issue #10207). Kept apart from the exact-type registry above because a trigger is
  // polymorphic and a Java type listener is not: a record fires the triggers of its own type and of every super type,
  // through the lineage below. Counted in the same BEFORE READ total as the registry above
  protected final RecordEventsRegistry              triggerEvents;
  // The trigger registries a record of this type fires, stamped with the schema's types serial they were computed at
  private volatile TriggerLineage                   triggerLineage;
  // What computes the derived properties of the records of this type, stamped with the schema's types serial it was answered at
  private volatile DerivedPropertiesOfType          derivedProperties;
  // #16316: whether a schema load replaced this instance. Read by every save, never set where the type is changed in place
  private volatile boolean                          superseded;
  // Shared with the instances that replaced this one and the ones it replaced, not final for replace() alone (issue #16329)
  private volatile Incarnation                      incarnation         = new Incarnation(this);
  // This type and every type above it, each once, stamped with the schema's types serial it was computed at: see getLineage()
  private volatile Lineage                          lineage;
  // The declarations the records of this type are validated against, stamped with the schema's types serial: see
  // getPolymorphicProperties()
  private volatile PolymorphicProperties            polymorphicProperties;
  // changed by ALTER TYPE ... CUSTOM and read by toJSON() after the schema lock is released: copy-on-write, an unmodifiable
  // map replaced as a whole, so neither a reader nor a schema reload ever sees it half changed (#9989)
  protected volatile Map<String, Object>            custom                       = Collections.emptyMap();
  // The four bucket lists are copy-on-write: reassigned under the schema mutation lock and read lock-free by query
  // planning through getBuckets(polymorphic)/getBucketIds(polymorphic), both branches of the ternary - the
  // non-polymorphic pair feeds SelectExecutionPlanner's partition pruning and FetchFromSchemaTypesStep exactly as the
  // polymorphic pair does. All four are volatile so a planning thread has a happens-before edge against a concurrent
  // ALTER TYPE ... BUCKET, matching the LocalSchema.bucketId2TypeMap publication pattern (issues #6678 and #7033).
  protected volatile List<Bucket>                   buckets                      = new ArrayList<>();
  protected volatile List<Bucket>                   cachedPolymorphicBuckets     = new ArrayList<>(); // PRE COMPILED LIST TO SPEED UP RUN-TIME OPERATIONS
  protected volatile List<Integer>                  bucketIds                    = new ArrayList<>();
  // PRE COMPILED LIST TO SPEED UP RUN-TIME OPERATIONS. ALWAYS REPLACED, NEVER CHANGED IN PLACE: LocalEdgeType KEEPS A BUCKET MASK
  // BUILT FROM IT AND TELLS IT IS STALE BY THE IDENTITY OF THE LIST (#11007)
  protected volatile List<Integer>                  cachedPolymorphicBucketIds   = Collections.emptyList();
  // Fifth member of the same copy-on-write family: reassigned by setBucketSelectionStrategy, read lock-free by
  // getBucketIdByRecord/getBucketIndexByKeys on the record-write path and by the planner's partition pruning through
  // getBucketSelectionStrategy(), so it is volatile for the same reason as the four lists above (issue #7119).
  protected volatile BucketSelectionStrategy        bucketSelectionStrategy      = new RoundRobinBucketSelectionStrategy();
  // Names of the OWN properties that declare a DEFAULT. A cache: the authority is the per-property default value, but
  // record creation would otherwise pay an O(properties) scan to find the (usually empty) subset that has one.
  // Copy-on-write, and read through getPolymorphicPropertiesWithDefaultDefined() by ApplyDefaultsStep (the SQL insert
  // and UPDATE ... APPLY DEFAULTS plans), which holds no database lock - LocalDatabase.createRecord does take the read
  // lock, so that path is already excluded against DDL. The replacement therefore has to be published atomically or a
  // lock-free reader could observe a half-built set, the same publication requirement documented on
  // cachedPolymorphicBuckets above.
  // An AtomicReference rather than a plain volatile field, unlike those siblings, because the update is a
  // read-copy-write and it must stay correct where its writers are NOT serialized: setDefaultValue publishes inside
  // recordFileChanges, but that bypasses the write lock entirely while the schema is being read from file, and the
  // CAS is what makes setPropertyHasDefault safe on its own terms rather than only as long as every future caller
  // remembers to hold the lock. Without it, two writers copying the same snapshot would lose one of the two names.
  // Maintained in exactly one place, {@link #setPropertyHasDefault}, so it cannot drift from the properties map
  // again (issue #6799).
  private final AtomicReference<Set<String>>        propertiesWithDefaultDefined = new AtomicReference<>(
      Collections.emptySet());
  // Map: primary bucket id -> external bucket id. Populated lazily when the first EXTERNAL property is
  // set on the type, and persisted in schema.json under the per-type "externalBuckets" key.
  protected final Map<Integer, Integer>             externalBucketIdByPrimaryBucketId = new ConcurrentHashMap<>();
  /**
   * PRIMARY BUCKET ID -> NAME OF THE EXTERNAL BUCKET THE SCHEMA DECLARES FOR IT AND THE LOAD DID NOT FIND (issue #16270): kept, and saved
   * again, so the bucket is paired once its file is back. Until then no other bucket is created in its place.
   */
  private final   Map<Integer, String>              missingExternalBucketByPrimaryBucketId = new ConcurrentHashMap<>();
  // Cached count of OWN properties (not inherited) currently flagged EXTERNAL. Avoids O(N) scans of
  // getPolymorphicProperties() on hot paths (cascadeDeleteExternalValues, addBucketInternal, addSuperType).
  // Maintained by LocalProperty.setExternal, dropProperty, and the schema-load path.
  final AtomicInteger                               ownExternalPropertyCount          = new AtomicInteger(0);
  // Tracks whether the partition mapping is currently trustworthy. Set to {@code true} when a
  // schema mutation (bucket add / drop, or strategy change between two partition shapes on a
  // populated type) invalidates the {@code hash(propertyValue) % bucketCount} mapping for some
  // existing records. While {@code true}, the partition-pruning planner rule must NOT fire -
  // queries fall back to scanning every bucket and stay correct, just lose the optimization.
  // Cleared by a successful {@code REBUILD TYPE <name> WITH repartition = true}. Persisted in
  // {@code schema.json} only when {@code true} so the default case writes nothing extra.
  // Private so subclasses (LocalVertexType, LocalEdgeType, LocalTimeSeriesType) cannot bypass
  // {@link #setNeedsRepartition(boolean)} and skip the schema.saveConfiguration() that the
  // setter triggers on every transition. Read via {@link #isNeedsRepartition()}.
  // {@link AtomicBoolean} (rather than {@code volatile boolean}) so the transition guard in
  // {@link #setNeedsRepartition} is atomic: under concurrent DDL (two parallel
  // {@code ALTER TYPE ... BUCKET +x} commands) the volatile-field read-check-write let both
  // threads pass the guard and call {@code schema.saveConfiguration()} twice. CAS guarantees
  // exactly one transition fires the save.
  private final AtomicBoolean                       needsRepartition                  = new AtomicBoolean(false);
  // The sequence TransactionManager#partitioningChanged gave the last change of the way this type maps its records to its buckets
  // (issue #16118), 0 when there was none since the type was loaded. Written under the schema's write lock
  private volatile long                             partitioningChangeSequence;
  // The repartitions running on this type, which lower needsRepartition when they end (issue #16118)
  private final AtomicInteger                       repartitionsRunning               = new AtomicInteger();
  // The commits in progress that were let through with a misplaced record because needsRepartition is raised (issue #16118)
  private final AtomicInteger                       misplacedCommits                  = new AtomicInteger();
  // Throttle for the per-type query-time WARNING emitted when a query plan touches a type whose
  // {@code needsRepartition} is {@code true}. Same shape as the saturation throttles on
  // {@link com.arcadedb.query.QueryEngineManager} and
  // {@link com.arcadedb.index.sparsevector.SparseVectorScoringPool}: at most one entry per
  // 60-second window per type, initialised to 0L (not {@code Long.MIN_VALUE}) so the
  // {@code now - last} subtraction does not overflow on the first call.
  private static final long                         REPARTITION_WARN_INTERVAL_MS      = 60_000L;
  /** How long a repartition waits for the commits it has to scan after, see {@link #beginRepartition()}. */
  private static final long                         MISPLACED_COMMITS_TIMEOUT_MS      = 60_000L;
  private final AtomicLong                          lastRepartitionWarnMs             = new AtomicLong(0L);
  // Whether this type or a super type declares a property of a type that converts a stored String when read (issue
  // #8572), stamped with the schema's types serial it was computed at and answered only under it (issue #9997)
  private volatile StoredStringConversions          storedStringConversions;

  public LocalDocumentType(final LocalSchema schema, final String name) {
    this.schema = schema;
    this.name = name;
    // NO SCHEMA ONLY FOR A TYPE BUILT DETACHED FROM ANY DATABASE (A TEST FIXTURE): NO READ OF A DATABASE REACHES IT
    this.events = schema != null ? schema.newTypeEventsRegistry() : new RecordEventsRegistry();
    this.triggerEvents = schema != null ? schema.newTypeEventsRegistry() : new RecordEventsRegistry();
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public MutableDocument newRecord() {
    return schema.getDatabase().newDocument(getCurrent(null).name);
  }

  @Override
  public RecordEvents getEvents() {
    return events;
  }

  /**
   * Whether a String read from a record of this type can be converted because its property is declared as a native
   * temporal type (issue #8572): false when neither this type nor a super type declares a property of a type that
   * converts a stored String, which lets the read of every String skip the polymorphic property lookup that finding out
   * would cost (issue #9997). Exact rather than sticky: the answer is computed from the properties and served only under
   * the schema's types serial it was computed at, which moves on every property and super type change.
   * <p>
   * The serial is schema-wide, so a change to any type retires the answer of every type, which each recomputes on its
   * next read: one walk of its polymorphic properties per DDL statement, cheap next to the DDL itself.
   */
  public boolean mayConvertStoredStrings() {
    if (schema == null)
      return true;
    // THE SERIAL IS READ BEFORE THE PROPERTIES: AN ANSWER COMPUTED WHILE A PROPERTY CHANGE IS LANDING CARRIES THE SERIAL
    // BEFORE THE CHANGE, WHICH THE CHANGE MOVES, SO IT IS NEVER SERVED AGAIN
    final long serial = schema.getTypesChangeSerial();
    final StoredStringConversions cached = storedStringConversions;
    if (cached != null && cached.serial() == serial)
      return cached.value();

    boolean value = false;
    for (final Property property : getPolymorphicProperties())
      if (property.getType().isConvertedFromStoredString()) {
        value = true;
        break;
      }
    storedStringConversions = new StoredStringConversions(serial, value);
    return value;
  }

  private record StoredStringConversions(long serial, boolean value) {
  }

  /**
   * The registry the triggers declared on this type are registered on. Internal: {@link #getEvents()} is the one listeners
   * registered from Java go to, and it keeps firing for records of this exact type only.
   */
  public RecordEventsRegistry getTriggerEvents() {
    return triggerEvents;
  }

  /** Whether a BEFORE CREATE listener of this type or of a trigger in its lineage could fire: see {@link #fireBeforeCreate(Record)}. */
  public boolean hasBeforeCreateListeners() {
    return hasListenersInLineage(RecordEventsRegistry::hasBeforeCreateListeners);
  }

  /** See {@link #hasBeforeCreateListeners()}. */
  public boolean hasAfterCreateListeners() {
    return hasListenersInLineage(RecordEventsRegistry::hasAfterCreateListeners);
  }

  /** See {@link #hasBeforeCreateListeners()}. */
  public boolean hasBeforeUpdateListeners() {
    return hasListenersInLineage(RecordEventsRegistry::hasBeforeUpdateListeners);
  }

  /**
   * Whether a BEFORE UPDATE listener of this type or of a trigger in its lineage may write the record it is handed: see
   * {@link RecordEventsRegistry#hasRecordWritingBeforeUpdateListeners()}.
   */
  public boolean hasRecordWritingBeforeUpdateListeners() {
    return hasListenersInLineage(RecordEventsRegistry::hasRecordWritingBeforeUpdateListeners);
  }

  /** See {@link #hasBeforeCreateListeners()}. */
  public boolean hasAfterUpdateListeners() {
    return hasListenersInLineage(RecordEventsRegistry::hasAfterUpdateListeners);
  }

  /**
   * Whether an AFTER UPDATE listener of a trigger registry of this type's lineage could fire: the listeners that are handed the
   * content the update replaced. Unlike {@link #hasAfterUpdateListeners()} it leaves the listeners registered from Java on the type
   * out, which are given the record alone.
   */
  public boolean hasAfterUpdateTriggerListeners() {
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (registry.hasAfterUpdateListeners())
          return true;
    return false;
  }

  private boolean hasListenersInLineage(final Predicate<RecordEventsRegistry> listening) {
    if (listening.test(events))
      return true;
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (listening.test(registry))
          return true;
    return false;
  }

  /**
   * Fires the BEFORE CREATE listeners of this type and the triggers a record of this type is subject to: see
   * {@link #getTriggerLineage()}. False as soon as one vetoes the write.
   */
  public boolean fireBeforeCreate(final Record record) {
    if (!events.onBeforeCreate(record))
      return false;
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (!registry.onBeforeCreate(record))
          return false;
    return true;
  }

  public void fireAfterCreate(final Record record) {
    checkOwnsBucketOf(record);
    events.onAfterCreate(record);
    if (hasWriteListenersInLineage())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        registry.onAfterCreate(record);
  }

  public boolean fireBeforeUpdate(final Record record) {
    checkOwnsBucketOf(record);
    if (!events.onBeforeUpdate(record))
      return false;
    if (hasWriteListenersInLineage())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (!registry.onBeforeUpdate(record))
          return false;
    return true;
  }

  public void fireAfterUpdate(final Record record) {
    checkOwnsBucketOf(record);
    events.onAfterUpdate(record);
    if (hasWriteListenersInLineage())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        registry.onAfterUpdate(record);
  }

  public boolean fireBeforeDelete(final Record record) {
    checkOwnsBucketOf(record);
    if (!events.onBeforeDelete(record))
      return false;
    if (hasWriteListenersInLineage())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (!registry.onBeforeDelete(record))
          return false;
    return true;
  }

  public void fireAfterDelete(final Record record) {
    checkOwnsBucketOf(record);
    events.onAfterDelete(record);
    if (hasWriteListenersInLineage())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        registry.onAfterDelete(record);
  }

  /**
   * A record reaches this type's write listeners only when this type owns the record's bucket (issue #11206). The type a
   * record carries is whatever the code that built the record gave it, and a walk that hoisted one type over the buckets
   * of a whole hierarchy built subtype records as the supertype (#11043): their delete then consulted the supertype's
   * listeners and skipped the subtype's veto, silently. The dispatch sites read the type off the record, so this is the
   * one place the answer can be checked for every walk, present or future, rather than for the walks someone checked.
   * <p>
   * The owner is compared by name as well as by instance, because a record loaded before a schema reload holds the
   * previous instance of the same type. A bucket no type owns says nothing about the record and is let through. A record
   * with no identity yet (a BEFORE CREATE) has no bucket to check.
   * <p>
   * On every write dispatch, so the answer of the common case - the record is in one of this type's own buckets - is read
   * off this type's bucket ids by index, with no allocation and no lock: the schema's bucket-to-type map, keyed by a boxed
   * id, is asked only when the bucket is not one of them.
   */
  private void checkOwnsBucketOf(final Record record) {
    final RID rid = record.getIdentity();
    if (rid == null)
      return;
    final int bucketId = rid.getBucketId();
    final List<Integer> ownBucketIds = bucketIds;
    for (int i = 0; i < ownBucketIds.size(); i++)
      if (ownBucketIds.get(i) == bucketId)
        return;
    final DocumentType owner = schema.getTypeByBucketId(bucketId);
    if (owner != null && owner != this && !owner.getName().equals(name))
      throw new IllegalStateException(
          "Record " + rid + " was built as a '" + name + "' but its bucket belongs to type '" + owner.getName()
              + "': refusing to dispatch it to the listeners of the wrong type");
  }

  public boolean hasBeforeReadListeners() {
    if (events.hasBeforeReadListeners())
      return true;
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (registry.hasBeforeReadListeners())
          return true;
    return false;
  }

  public boolean fireBeforeRead(final RID rid) {
    if (!events.onBeforeRead(rid))
      return false;
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (!registry.onBeforeRead(rid))
          return false;
    return true;
  }

  public boolean hasAfterReadListeners() {
    if (events.hasAfterReadListeners())
      return true;
    if (hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage())
        if (registry.hasAfterReadListeners())
          return true;
    return false;
  }

  /** As the registry's own {@code onAfterRead}: null as soon as a listener filters the record out. */
  public Record fireAfterRead(Record record) {
    record = events.onAfterRead(record);
    if (record != null && hasTriggers())
      for (final RecordEventsRegistry registry : getTriggerLineage()) {
        record = registry.onAfterRead(record);
        if (record == null)
          break;
      }
    return record;
  }

  /** One volatile read on a database without triggers, which is what keeps the walk below off every write path. */
  private boolean hasTriggers() {
    return schema != null && schema.hasTriggerListeners();
  }

  /**
   * As {@link #hasTriggers()}, for the write events an INCREMENTAL materialized view listens to on the same registries: AFTER CREATE
   * / UPDATE / DELETE (issue #10205), and BEFORE UPDATE / DELETE, for the state a record had before, which a grouped view maintained
   * by delta takes (issue #11937). Kept apart so that a view adds nothing to the read path. While any such view exists, a write on
   * any type walks its lineage (an array cached per type graph, each registry a list that is empty unless something listens), not
   * only a write on a source type of the view.
   */
  private boolean hasWriteListenersInLineage() {
    return schema != null && (schema.hasTriggerListeners() || schema.hasPolymorphicViewListeners());
  }

  /**
   * The trigger registries a record of this type fires (issue #10207): its own type's first, then every super type's,
   * nearest first, so {@code ON TYPE P} covers a record of {@code S EXTENDS P} the way {@code SELECT FROM P} returns it, and
   * an openCypher node labelled {@code :P:X} (type {@code P~X}) fires the triggers of both labels. A type reached through two
   * paths - the labels of a composite type sharing a parent - is listed once, so its triggers fire once.
   * <p>
   * Computed once per change of the type graph, not per record: served only under the schema's types serial it was computed
   * at, which every super type link and unlink moves. Read before the walk, so an answer computed while a link is landing
   * carries the serial the link then moves, and is never served again.
   */
  private RecordEventsRegistry[] getTriggerLineage() {
    final long serial = schema.getTypesChangeSerial();
    final TriggerLineage cached = triggerLineage;
    if (cached != null && cached.serial() == serial)
      return cached.registries();

    // By identity: equals() compares two types' definitions, and two distinct types can be defined alike
    final Set<LocalDocumentType> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    final List<LocalDocumentType> lineage = new ArrayList<>();
    lineage.add(this);
    seen.add(this);
    for (int i = 0; i < lineage.size(); i++)
      for (final LocalDocumentType superType : lineage.get(i).superTypes)
        if (seen.add(superType))
          lineage.add(superType);

    final RecordEventsRegistry[] registries = new RecordEventsRegistry[lineage.size()];
    for (int i = 0; i < registries.length; i++)
      registries[i] = lineage.get(i).triggerEvents;
    triggerLineage = new TriggerLineage(serial, registries);
    return registries;
  }

  /**
   * One type from its creation to its drop, whatever the number of schema loads and its names. An instance an application holds reaches
   * the current one through it without keeping the ones in between.
   */
  private static final class Incarnation {
    private static final Integer NO_BUCKET = -1;

    // null once the type was dropped
    private volatile LocalDocumentType current;
    // Set when a load could not tell which of several types this one became: by bucket, the one a record is of since, and under
    // NO_BUCKET the one a record is of that has none, or whose bucket no type got. Each has an incarnation of its own, so what it goes through later is followed
    private volatile Map<Integer, Incarnation> split;

    private Incarnation(final LocalDocumentType current) {
      this.current = current;
    }

    private LocalDocumentType resolve(final RID rid) {
      Incarnation type = this;
      for (Map<Integer, Incarnation> next = type.split; next != null; next = type.split) {
        type = rid != null ? next.get(rid.getBucketId()) : null;
        if (type == null)
          type = next.get(NO_BUCKET);
        if (type == null)
          return null;
      }
      return type.current;
    }
  }

  private record TriggerLineage(long serial, RecordEventsRegistry[] registries) {
  }

  /**
   * Called by a schema load that published another instance in the place of this one. A record loaded before keeps this instance for as
   * long as the application holds it, in this transaction or in a later one, and a save must not maintain the indexes this instance knows
   * (issue #16316).
   */
  void markSuperseded() {
    // No other instance took the place of this one: the type was dropped
    if (incarnation.current == this)
      incarnation.current = null;
    superseded = true;
  }

  /** Called by a schema load once it published this instance, and before it marks the one it replaces as superseded. */
  void markCurrent() {
    if (incarnation.current != this)
      incarnation.current = this;
  }

  /**
   * The instance that answers for this type now, for a record of it with that identity, {@code null} for one that has none: this one, at
   * the cost of a volatile read, until a schema load replaced it (issue #16329). As long as the type exists, under any name, a record is
   * of it, also when its bucket was given to another type: a write of such a record is refused, see {@link #checkOwnsBucketOf}, as it is
   * where the DDL ran (issue #16348). Of a type that is gone, a record is of the one that has its bucket, else of the one that has the
   * name. Still this one when there is none, or when the other is of another kind, which the record cannot be.
   */
  public LocalDocumentType getCurrent(final RID rid) {
    if (!superseded)
      return this;
    LocalDocumentType current = incarnation.resolve(rid);
    if (current == null)
      current = getSuccessor(rid);
    if (current == null)
      current = schema.getTypeOrNull(name);
    return current != null && current.getClass() == getClass() ? current : this;
  }

  /** Whether this instance took the place of {@code replaced}. */
  boolean isPairedWith(final LocalDocumentType replaced) {
    return incarnation == replaced.incarnation;
  }

  /** Called by a schema load on a type it is about to publish, when it cannot tell whether that is the one it replaces: see {@link #markSplit}. */
  void startIncarnation() {
    incarnation = new Incarnation(this);
  }

  /**
   * Called by a schema load, once it published them, on a type it replaced and cannot tell which of several ones it became (issue #16348).
   * What a record of it is of from now on is the type that got its bucket in this load, whatever happens to the bucket later.
   *
   * @param byBucket the types that have the buckets of this one
   * @param paired   the type a record is of that has no bucket yet, or whose bucket no type has, {@code null} when there is none
   */
  void markSplit(final Map<Integer, LocalDocumentType> byBucket, final LocalDocumentType paired) {
    final Map<Integer, Incarnation> split = new HashMap<>();
    for (final Map.Entry<Integer, LocalDocumentType> entry : byBucket.entrySet())
      split.put(entry.getKey(), entry.getValue().incarnation);
    if (paired != null)
      split.put(Incarnation.NO_BUCKET, paired.incarnation);
    incarnation.split = split;
  }

  /**
   * Called by a schema load on a type it is about to publish in the place of {@code replaced}. The listeners registered from Java are not
   * in the schema document, so the load cannot restore them, and the type kept them where the DDL ran (issue #16329). The registry itself
   * is taken over: the application unregisters through whichever instance it holds, and until the publication both have it. The replaced
   * instance is left as it is, see {@link #markCurrent()}.
   */
  void replace(final LocalDocumentType replaced) {
    events = replaced.events;
    incarnation = replaced.incarnation;
  }

  /**
   * The type that has the bucket of a record that kept this instance, {@code null} when there is none: its indexes are the ones a write
   * feeds, see {@link #getPolymorphicBucketIndexMaintainedInTransaction}, whatever type the record is of, see {@link #getCurrent}. A record
   * that has none yet is of the type that replaced this one, whatever the number of loads since.
   */
  private LocalDocumentType getSuccessor(final RID rid) {
    if (rid != null)
      return schema.getTypeByBucketId(rid.getBucketId()) instanceof LocalDocumentType current ? current : null;
    return incarnation.resolve(null);
  }

  /**
   * Sets the properties of a record of this type that a module computes from the others (issue #12592), see {@link DerivedProperties}.
   * One volatile read when no module does. The provider is asked once per change of the types or of their indexes, not per record: its
   * answer is served only under the schema's types serial it was given at, read before asking as in {@link #getTriggerLineage()}.
   */
  public void applyDerivedProperties(final MutableDocument record) {
    final DerivedProperties derived = getDerivedProperties(record.getIdentity());
    if (derived != null)
      derived.apply(record);
  }

  /** Whether the records of this type hold derived properties, for a writer that does not go through a {@link MutableDocument}. */
  public boolean hasDerivedProperties() {
    return getDerivedProperties(null) != null;
  }

  /** Whether {@code record}, which can have kept this type from before a schema load, holds derived properties. */
  public boolean hasDerivedProperties(final Document record) {
    return getDerivedProperties(record.getIdentity()) != null;
  }

  /** Whether one of {@code properties} is derived in the records of this type, see {@link DerivedProperties#derives}. */
  boolean derivesAnyOf(final List<String> properties) {
    final DerivedProperties derived = getDerivedProperties(null);
    if (derived != null)
      for (int i = 0; i < properties.size(); i++)
        if (derived.derives(properties.get(i)))
          return true;
    return false;
  }

  private DerivedProperties getDerivedProperties(final RID rid) {
    if (superseded) {
      // They are computed for the indexes the write feeds, see getPolymorphicBucketIndexMaintainedInTransaction
      final LocalDocumentType current = getSuccessor(rid);
      if (current != this)
        return current != null ? current.getDerivedProperties(rid) : null;
    }

    final DerivedProperties.Provider provider = schema != null ? schema.getDerivedPropertiesProvider() : null;
    if (provider == null)
      return null;

    final long serial = schema.getTypesChangeSerial();
    DerivedPropertiesOfType cached = derivedProperties;
    if (cached == null || cached.serial() != serial || cached.provider() != provider) {
      cached = new DerivedPropertiesOfType(serial, provider, provider.of(this));
      derivedProperties = cached;
    }
    return cached.value();
  }

  private record DerivedPropertiesOfType(long serial, DerivedProperties.Provider provider, DerivedProperties value) {
  }

  /**
   * This type followed by every type above it, each once, in the order a depth-first walk of the super type lists meets them first
   * (the order a recursion over those lists lists a type for the first time), so a lookup that takes the first match answers what
   * the recursion answered. What every polymorphic walk up the hierarchy iterates: a type is visited once, where a recursion over
   * {@link #superTypes} visits it once per path that leads to it.
   * <p>
   * Computed once per change of the type graph, not per call: served only under the schema's types serial it was computed at, which
   * every super type link and unlink moves. Read before the walk, so an answer computed while a link is landing carries the serial
   * the link then moves, and is never served again. A lock-free read allocates nothing: the array is published whole through a
   * volatile field and never changed in place. A type with no super type answers a one-element array it builds on the spot, which
   * the callers avoid by testing {@link #superTypes} first.
   */
  private LocalDocumentType[] getLineage() {
    if (schema == null)
      // A TYPE BUILT DETACHED FROM ANY DATABASE (A TEST FIXTURE) HAS NO SERIAL TO STAMP AN ANSWER WITH
      return collectLineage(this, false);

    final long serial = schema.getTypesChangeSerial();
    final Lineage cached = lineage;
    if (cached != null && cached.serial() == serial)
      return cached.types();

    final LocalDocumentType[] types = collectLineage(this, false);
    lineage = new Lineage(serial, types);
    return types;
  }

  private record Lineage(long serial, LocalDocumentType[] types) {
  }

  /**
   * {@code start} followed by every type above it, each once, never from a cached answer: for the schema changes that mutate the
   * links themselves, which cannot trust an answer stamped before the mutation they are making.
   *
   * @param subTypesFirst {@code false} for the order a depth-first walk meets the types first; {@code true} for the reverse of the
   *                      order it leaves them last, in which every type comes before each of its super types, so that a value derived
   *                      from the sub types of a type is final by the time the type is reached
   */
  private static LocalDocumentType[] collectLineage(final LocalDocumentType start, final boolean subTypesFirst) {
    if (start.superTypes.isEmpty())
      return new LocalDocumentType[] { start };

    // By identity: equals() compares two types' definitions, and two distinct types can be defined alike
    final Set<LocalDocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final List<LocalDocumentType> entered = new ArrayList<>();
    final List<LocalDocumentType> left = subTypesFirst ? new ArrayList<>() : null;
    // The super type lists are copy-on-write: each iterator walks the snapshot it was taken from, whatever changes meanwhile
    final ArrayDeque<LocalDocumentType> path = new ArrayDeque<>();
    final ArrayDeque<Iterator<LocalDocumentType>> pending = new ArrayDeque<>();
    visited.add(start);
    entered.add(start);
    path.push(start);
    pending.push(start.superTypes.iterator());
    while (!pending.isEmpty()) {
      final Iterator<LocalDocumentType> level = pending.peek();
      if (!level.hasNext()) {
        pending.pop();
        final LocalDocumentType done = path.pop();
        if (left != null)
          left.add(done);
        continue;
      }
      final LocalDocumentType next = level.next();
      if (visited.add(next)) {
        entered.add(next);
        path.push(next);
        pending.push(next.superTypes.iterator());
      }
    }

    if (left != null)
      Collections.reverse(left);
    return (subTypesFirst ? left : entered).toArray(new LocalDocumentType[0]);
  }

  @Override
  public Set<String> getPolymorphicPropertiesWithDefaultDefined() {
    final Set<String> own = propertiesWithDefaultDefined.get();
    if (superTypes.isEmpty())
      return own;

    final HashSet<String> set = new HashSet<>(own);
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      set.addAll(lineage[i].propertiesWithDefaultDefined.get());
    return set;
  }

  /**
   * Enforces the UPDATE_SCHEMA permission for any schema-mutating operation. No-op in embedded mode or when no
   * current user is bound to the thread (e.g. schema load at startup, replication apply).
   */
  protected void checkForSchemaMutation() {
    // A type kept past the close of its database has no dictionary any more (issue #14391): refused as the rest of the API does
    if (!schema.getDatabase().isOpen())
      throw schema.closedDatabaseException();
    ((DatabaseInternal) schema.getDatabase()).checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
  }

  @Override
  public DocumentType addSuperType(final String superName) {
    return addSuperType(schema.getType(superName));
  }

  @Override
  public DocumentType addSuperType(final DocumentType superType) {
    return addSuperType(superType, true);
  }

  /**
   * Removes a super type (by its name) from the current type.
   *
   * @see #removeSuperType(DocumentType)
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public DocumentType removeSuperType(final String superTypeName) {
    removeSuperType(schema.getType(superTypeName));
    return this;
  }

  /**
   * Removes a super type from the current type. A {@link SchemaException} is thrown and nothing changes if an index of this type or
   * of a type below it stands on a property that type would stop inheriting (issue #12038), as {@link #dropProperty} does for the
   * declaration of that property.
   *
   * @see #removeSuperType(String)
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public DocumentType removeSuperType(final DocumentType superType) {
    removeSuperType(superType, null);
    return this;
  }

  /**
   * @param undo receives what takes the removal back, for a change made of several steps, or {@code null}. Nothing when the link was
   *             already gone, which only the lock this runs under can tell: it is then the change of another caller. Pushed before the
   *             link is severed, because a step after that can fail (an index file that cannot be dropped)
   */
  private void removeSuperType(final DocumentType superType, final Deque<Runnable> undo) {
    checkForSchemaMutation();
    recordFileChanges(() -> {
      if (!superTypes.contains(superType))
        // ALREADY REMOVED SUPER TYPE
        return null;

      final LocalDocumentType former = (LocalDocumentType) superType;
      // issue #12038: decided before the link is touched, as a refusal of a type left alone: a lock-free reader never finds the type
      // out of its super type for a removal that is refused, and the caches derived from the type graph are not retired for it.
      // Skipped during DROP TYPE, which detaches the dropped type from its parents and drops its indexes anyway
      if (!schema.isTypeBeingDropped()) {
        final List<LocalDocumentType> remaining = new ArrayList<>(superTypes);
        remaining.remove(former);
        final String refusal = findIndexOnPropertyNoLongerInherited(former, remaining);
        if (refusal != null)
          throw new SchemaException(refusal);
        // No check of the stored records (issue #13177): a record is held to every declaration a walk up from its type reaches first
        // on some path (#14766), and removing a link only removes paths, so it never makes a declaration the first one reached
      }

      final int position = superTypes.indexOf(former);
      final int subPosition = former.subTypes.indexOf(this);
      if (undo != null)
        undo.push(() -> restoreSuperType(former, position, subPosition));
      unlinkSuperType(former);
      // issue #10421: a refusal before the first sub-index is dropped puts the link back, so the statement either completes or
      // leaves the type as it found it. Nothing irreversible has happened until then: the link is the in-memory part
      final boolean[] dropping = new boolean[1];
      try {
        dropSubIndexesNoLongerCovered(former, dropping);
      } catch (final RuntimeException e) {
        if (!dropping[0])
          relinkSuperType(former, position, subPosition);
        throw e;
      }
      // issue #12031: the views reading the former super type lost this subtree's records
      MaterializedViewRefresher.refreshViewsOverHierarchyChange(schema, this, former);
      return null;
    });
  }

  /** Puts back the link {@link #unlinkSuperType} severed, where it was (issue #10421). */
  private void relinkSuperType(final LocalDocumentType superType, final int position, final int subPosition) {
    superTypes.add(Math.min(position, superTypes.size()), superType);
    superType.subTypes.add(Math.min(subPosition, superType.subTypes.size()), this);
    superType.rebuildPolymorphicBucketsCache();
    // the inherited properties changed back
    schema.typesChanged();
  }

  /**
   * The refusal of {@link #removeSuperType(DocumentType)} when an index of this type or of a type below it stands on a property
   * that type would stop inheriting with the link severed (issue #12038), the rule {@link #dropProperty} applies to the same
   * declaration: the index would be left keyed on a property its type no longer declares. A property the type still has, declared by
   * itself or reached through another super type, does not count, unless it would then resolve to a declaration of another type: the
   * index is keyed on the type it was built for, and the property would convert every later write to the other one.
   * <p>
   * Answered from the super types this type is left with, without touching the link: only this type's list is replaced,
   * everything below it resolves through this type. {@code null} when nothing is lost.
   *
   * @param superTypesAfter this type's super types once the link is severed
   */
  private String findIndexOnPropertyNoLongerInherited(final LocalDocumentType formerSuperType,
      final List<LocalDocumentType> superTypesAfter) {
    final Set<LocalDocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final List<LocalDocumentType> toVisit = new ArrayList<>();
    toVisit.add(this);
    while (!toVisit.isEmpty()) {
      final LocalDocumentType type = toVisit.removeLast();
      // a diamond reaches the same sub type through more than one path
      if (!visited.add(type))
        continue;
      toVisit.addAll(type.subTypes);

      for (final TypeIndex index : type.getAllIndexes(false))
        for (final String indexProperty : index.getPropertyNames()) {
          final String property = Index.basePropertyName(indexProperty);
          final Property before = type.getPolymorphicPropertyIfExists(property);
          if (before == null)
            continue;

          final Property after = resolvePropertyAfter(type, property, superTypesAfter, Collections.newSetFromMap(new IdentityHashMap<>()));
          final String consequence;
          if (after == null)
            consequence = "would no longer inherit";
          else if (after != before && (after.getType() != before.getType() || !Objects.equals(after.getOfType(), before.getOfType())))
            consequence = "would inherit as " + describeDeclaration(after) + " instead of " + describeDeclaration(before)
                + " from another super type";
          else
            continue;

          return "Cannot remove the super type '" + formerSuperType.getName() + "' from the type '" + name + "' because the property '"
              + property + "' that type '" + type.getName() + "' " + consequence + " is used by index '" + index.getName()
              + "'. Drop the index first, declare the property on '" + type.getName()
              + "', or add a super type that provides it before removing '" + formerSuperType.getName() + "'";
        }
    }
    return null;
  }

  /**
   * What {@code type} resolves {@code property} to, the way {@link DocumentType#getPolymorphicPropertyIfExists} does (its own
   * declaration, then its super types in order, depth first), with this type's super types replaced by {@code superTypesAfter}.
   * {@code visited} keeps a type reached through two paths from being searched twice.
   */
  private Property resolvePropertyAfter(final LocalDocumentType type, final String property, final List<LocalDocumentType> superTypesAfter,
      final Set<LocalDocumentType> visited) {
    final Property own = type.getPropertyIfExists(property);
    if (own != null)
      return own;
    if (!visited.add(type))
      return null;

    for (final LocalDocumentType superType : type == this ? superTypesAfter : type.superTypes) {
      final Property inherited = resolvePropertyAfter(superType, property, superTypesAfter, visited);
      if (inherited != null)
        return inherited;
    }
    return null;
  }

  private static String describeDeclaration(final Property property) {
    return property.getOfType() == null ? property.getType().name() : property.getType().name() + " OF " + property.getOfType();
  }

  /**
   * Drops every sub-index that the linkage created over a bucket the former super type - or an ancestor of it - no
   * longer reaches, which is the INDEX half of what {@link #removeSuperType(DocumentType)} has to undo.
   * <p>
   * Linking propagates the super type's indexes (its own AND the ones it inherits, {@code getAllIndexes(true)}) over
   * this type's buckets, and every one of those components is attached to the ANCESTOR's {@link TypeIndex} by
   * {@link #addIndexInternal}. Unlinking used to undo only the polymorphic BUCKET side (issue #6935), so the
   * ancestor's wrapper kept fanning out over the detached subtree: {@code lookupByKey} handed back records of a
   * foreign type, {@code countEntries()} counted them, and the ancestor's UNIQUE constraint stayed enforced across
   * them, refusing a key that was genuinely free. {@code SELECT} was spared only because the planner filters index
   * results by type downstream (issue #7892).
   * <p>
   * Dropped rather than merely detached, which is what makes it the exact mirror of {@link #addSuperType}: the
   * components exist BECAUSE of the linkage, they index a property the subtype no longer even has, and a detachment
   * alone would leave them on disk, invisible to the schema and resurrected by the next reload - which re-reads the
   * attachment from {@code schema.json} and would put the ancestor's wrapper straight back over them.
   * <p>
   * Which buckets are "no longer reached" is read from the polymorphic caches {@link #unlinkSuperType} has just
   * recomputed, never subtracted from the detached subtree. That is the same rule and the same reason as there: in a
   * diamond, a bucket the former super type still reaches through another surviving path must keep its sub-index.
   */
  private void dropSubIndexesNoLongerCovered(final LocalDocumentType formerSuperType, final boolean[] dropping) {
    if (schema.isTypeBeingDropped())
      // A dropType cascade severs this link only to re-parent the surviving sub types onto the same super type a
      // few lines later, re-linking them with createIndexes=false because their components are still attached. The
      // relationship is mid-rewrite, so "no longer reached" is not yet true of anything; see LocalSchema
      // #isTypeBeingDropped. The doomed type's own components are dropped by that cascade itself.
      return;

    final List<String> orphans = new ArrayList<>();
    // BY IDENTITY: TypeIndex.equals() is content-based and asks an empty wrapper for its property names, which is
    // exactly the state the wrappers in here are about to be left in.
    final Set<TypeIndex> affectedWrappers = Collections.newSetFromMap(new IdentityHashMap<>());
    collectSubIndexesNoLongerCovered(formerSuperType, new HashSet<>(), orphans, affectedWrappers);

    // issue #10421: the files of the sub-indexes to drop are probed and locked before the first of them is dropped, so a refusal
    // leaves every one of them in place (the caller puts the link back). `dropping` says the first drop has started
    final List<Integer> fileIds = new ArrayList<>();
    final List<IndexInternal> orphanIndexes = new ArrayList<>(orphans.size());
    for (final String indexName : orphans) {
      final IndexInternal orphan = schema.lookupIndex(indexName);
      if (orphan != null) {
        fileIds.addAll(orphan.getFileIds());
        orphanIndexes.add(orphan);
      }
    }
    schema.executeDroppingFiles("remove the super type '" + formerSuperType.getName() + "' from the type '" + name + "'", fileIds, fileIds,
        orphanIndexes, () -> {
          dropping[0] = true;
          schema.dropIndexes(orphans);
          return null;
        });

    // A wrapper whose LAST sub-index was one of the orphans has to leave its owner's index list too, or the next
    // schema serialization asks an empty TypeIndex for its property names and fails. LocalSchema's own leaf-drop
    // cleanup cannot do it here: it looks the wrapper up from the SUB-type the component belonged to and walks that
    // type's super types, and the link that would have led it to the owner is exactly the one just severed.
    for (final TypeIndex wrapper : affectedWrappers)
      if (wrapper.countIndexesOnBuckets() == 0) {
        final LocalDocumentType owner = schema.getType(wrapper.getTypeName());
        owner.removeTypeIndexInternal(wrapper);
        schema.removeIndexDuringLoad(wrapper.getName());
      }
  }

  /** Walks {@code type} and its super types, collecting the sub-indexes sitting on buckets the type no longer reaches. */
  private static void collectSubIndexesNoLongerCovered(final LocalDocumentType type, final Set<String> visited,
      final List<String> orphans, final Set<TypeIndex> affectedWrappers) {
    if (!visited.add(type.getName()))
      // A DIAMOND REACHES THE SAME ANCESTOR THROUGH MORE THAN ONE PATH
      return;

    final Set<Integer> stillCovered = new HashSet<>(type.getBucketIds(true));
    for (final TypeIndex typeIndex : type.getAllIndexes(false))
      for (final IndexInternal subIndex : typeIndex.getIndexesOnBuckets())
        if (!stillCovered.contains(subIndex.getAssociatedBucketId())) {
          orphans.add(subIndex.getName());
          affectedWrappers.add(typeIndex);
        }

    for (final LocalDocumentType superType : type.superTypes)
      collectSubIndexesNoLongerCovered(superType, visited, orphans, affectedWrappers);
  }

  /**
   * Renames the type, its buckets and its indexes.
   * <p>
   * The name-uniqueness check below is a fast, friendly refusal only, and it earns its place by running BEFORE
   * the bucket renames: the common "that name is taken" case is answered without moving a single file. The
   * AUTHORITATIVE check is the atomic {@code putIfAbsent} further down, next to the mutation it guards. A check up here on its own is a
   * time-of-check to time-of-use hole - two concurrent renames onto the same target both pass it and the second
   * silently overwrites the first's map entry (issue #7918). The reservation is the atomic {@code putIfAbsent}, taken under
   * the database write lock, which the whole rename holds since it runs inside the schema recording session (issue #15037,
   * see {@link #moveFilesAndPublish}, which drains the page flush queue once before it takes the lock so the wait of each
   * file move inside it stays short).
   * <p>
   * Two renames of the SAME type are serialised by {@link #renameLock}, a per-type lock taken before the session, so the
   * name capture, the bucket renames and their rollback are never run by two threads at once (issue #7937).
   */
  public void rename(final String newName) {
    checkForSchemaMutation();
    LinkedCommit.checkNotPendingTypeInUse(schema.getDatabase(), name);
    LinkedCommit.checkNotPendingType(schema.getDatabase(), newName);

    // BEFORE A FILE MOVES: THE FILES ARE RENAMED FIRST AND THE FRAME THAT REFUSES A READ-ONLY DATABASE IS OPENED AFTER THEM, WHICH WOULD
    // HAVE MOVED THEM UNDER THE NEW NAME AND BACK IN A DIRECTORY THE HANDLE DOES NOT OWN (issue #14360)
    schema.requireReadWriteMode("rename the type '" + name + "'");

    // Refused rather than nested (issue #9891): this thread is already inside a rename of this type, which publishes once
    // with what it moved, so a rename() from in there would either publish a second time from inside the first one's
    // session or - had it been taken for a nested call - never publish at all. A subclass moves the document part
    // through renameDocumentPart() instead.
    if (renameLock.isHeldByCurrentThread())
      throw new IllegalStateException("Type '" + name + "' is already being renamed by this thread: rename() publishes the "
          + "rename and cannot be called from inside one");

    // A second rename of this same type waits here and then starts from whatever name the first one left, instead of
    // capturing a name the first is in the middle of replacing and racing it over the same bucket files (#7937).
    renameLock.lock();
    try {
      // A DROP OF THE TYPE THAT RAN WHILE THIS RENAME WAITED FOR THE LOCK (OR BEFORE IT WAS CALLED, ON A TYPE RESOLVED EARLIER) LEFT THIS
      // OBJECT OUT OF THE SCHEMA, WITH NO BUCKET: PUBLISHED UNDER THE NEW NAME IT WOULD BRING BACK A TYPE THAT CANNOT HOLD A RECORD (#14340).
      // A drop cannot start from here to the end of the rename: it takes this lock first
      if (schema.typeMap().get(name) != this)
        throw new SchemaException("Type with name '" + name + "' was not found");
      renameAndPublish(newName);
    } finally {
      renameLock.unlock();
    }
  }

  /**
   * Moves every file of the type under the new name. The document type's own steps; {@link LocalVertexType} adds its edge
   * buckets and super-node stripe pool, calling {@link #renameDocumentPart} for this part. Runs with {@link #renameLock}
   * held.
   */
  protected void renameFiles(final String newName) {
    renameInternal(newName);
  }

  /**
   * The document part of a rename that is already running on this thread (issue #9891): moves the type's own buckets and
   * index files and publishes nothing, the enclosing {@link #rename} publishing everything once. For a subclass's
   * {@link #renameFiles}, both forward and to roll back. Refused on a thread that does not hold {@link #renameLock}: there
   * is no enclosing rename there, so the files would move and nothing would ever publish them.
   */
  protected final void renameDocumentPart(final String newName) {
    checkInsideRename();
    renameInternal(newName);
  }

  /**
   * As {@link #renameDocumentPart}, keeping the old name reserved for this type (issue #10749): for a subclass that moves files of its
   * own afterwards, still under the old name, which a type created under that name would otherwise find and take. The subclass
   * releases it with {@link #releaseReservedName} once its files moved, or goes back to it with {@link #restoreReservedName}.
   */
  protected final void renameDocumentPartKeepingOldName(final String newName) {
    checkInsideRename();
    renameInternal(newName, false, false);
  }

  /** The rollback of {@link #renameDocumentPartKeepingOldName}: back to the old name, which this type still holds. */
  protected final void restoreReservedName(final String oldName) {
    checkInsideRename();
    renameInternal(oldName, true, true);
  }

  /** Gives up a name this type no longer answers to, if it still holds it (the two-argument remove never evicts another type). */
  protected final void releaseReservedName(final String oldName) {
    if (oldName.equals(name))
      return;
    ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance()
        .executeInWriteLock(() -> schema.typeMap().remove(oldName, this));
  }

  /**
   * Refused before a file moves (issue #12715): a bucket renamed onto the name of one that exists - a free bucket, one a dropped type
   * left behind, one of another type - would share its name with it, the file manager and the schema could no longer tell the two
   * apart, and the next open of the database fails with "Component 'X' was built on file id N but the file registered under that
   * name has id M". {@code moved} are the buckets the rename gives a name derived from the type name; a bucket attached under a name
   * of its own is not renamed and so cannot collide.
   */
  protected final void checkBucketRenameTargets(final String oldName, final String newName, final Collection<Bucket> moved) {
    for (final Bucket bucket : moved) {
      final String target = LocalSchema.rebaseComponentName(bucket.getName(), oldName, newName, schema.getEncoding());
      if (target == null)
        continue;
      final Bucket holder = schema.getBucketByNameIfExists(target);
      if (holder != null && holder != bucket)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.BUCKET,
            "Cannot rename type '" + oldName + "' to '" + newName + "': its bucket '" + bucket.getName() + "' would be named '" + target
                + "', which is the name of an existing bucket");
    }
  }

  /**
   * The rules the creation of a type of this kind applies to its name, asked of the new name of a rename before a file moves (issue
   * #14465): the name itself ({@link LocalSchema#checkValidTypeName}) and the name each bucket would carry
   * ({@link LocalSchema#checkValidBucketName}), which is where a character no file name can hold is refused. A bucket attached under
   * a name of its own is not renamed, so it has no new name to judge. A kind whose creation follows other rules overrides this with
   * them.
   */
  protected void checkRenameTargetName(final String oldName, final String newName) {
    LocalSchema.checkValidTypeName(newName);
    for (final Bucket bucket : getInvolvedBuckets()) {
      final String target = LocalSchema.rebaseComponentName(bucket.getName(), oldName, newName, schema.getEncoding());
      if (target != null)
        LocalSchema.checkValidBucketName(target);
    }
  }

  private void checkInsideRename() {
    if (!renameLock.isHeldByCurrentThread())
      throw new IllegalStateException("The document part of type '" + name + "' can only be renamed from inside a rename "
          + "of the type: call rename(), which publishes it");
  }

  /**
   * The outermost rename of this type (issue #9762). The files move and the result is published INSIDE one schema recording
   * session: the schema, and which file now carries which component name. Under HA that session is what ships the rename to
   * the followers - a bare schema save renamed the type and its buckets on the leader alone, so a follower kept answering to
   * the old name, and the next schema entry named bucket files it did not have and made it drop the type's buckets on its
   * next reload. A {@code SCHEMA_ENTRY} carries files to create and to remove, not renames, so the session records them
   * explicitly and the follower moves the same files before it loads a schema naming them.
   * <p>
   * Inside the session, not before it: a rename that moved its files first and opened the session only to
   * publish them left a window in which the type and its buckets already carried their new names while the session of
   * ANOTHER schema change, running on this node, shipped the whole schema with those names and no renames, so the followers
   * loaded a schema naming bucket files they did not have yet and dropped the buckets for good. The same window let a leader
   * that was still applying the entries of its predecessors move files under a schema those entries then reloaded.
   * <p>
   * Refused before a single file moves when the change could not be published (a replica, or a peer that cannot decode
   * the renames), and by the session itself when leadership is lost before it opens. A failure after the session ran its
   * callback is the replication layer's to handle, the schema having been saved locally with the new names.
   */
  private void renameAndPublish(final String newName) {
    final String oldName = name;
    // BEFORE ANYTHING MOVES, AND UNDER THE RENAME LOCK SO THAT THE OLD NAME AND THE BUCKETS ARE THE ONES THIS RENAME MOVES: A NAME THE
    // CREATION OF A TYPE OF THIS KIND REFUSES IS REFUSED HERE TOO (#14465)
    checkRenameTargetName(oldName, newName);
    // A VIEW OR AN AGGREGATE THAT THE RENAME WOULD LEAVE NAMING A TYPE THAT NO LONGER EXISTS REFUSES IT (#10096)
    schema.checkTypeRenameKeepsDependants(this, newName);
    // PER-TYPE PERMISSIONS ARE KEYED BY NAME: A RENAME MUST NOT MOVE THE TYPE'S RECORDS UNDER A DIFFERENT GRANT
    schema.checkTypeRenameKeepsAccess(oldName, newName);

    final DatabaseInternal database = ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance();
    // Best effort: leadership or the peer set can still change before the session opens. A refusal from the session itself
    // finds nothing moved, because the files move inside it; this check only keeps the common refusal from claiming the session.
    database.checkFileRenamesCanBePublished();
    runRenameHoldingFileRewrites(() -> database.runFileRenames(() -> moveFilesAndPublish(database, oldName, newName)));
  }

  /**
   * Moves the files and publishes the rename in one schema recording session (issue #15037), so under the database write lock from
   * the first file move to the save of the schema that names the files by their new names.
   * <p>
   * Each file move waits for the database's page flush queue to drain ({@link com.arcadedb.engine.PaginatedComponent#rename}). The
   * backlog is drained once here, before the session and so before the write lock: no commit can land while the session holds the
   * lock, so the waits inside it only cover the pages committed between this drain and the lock, instead of keeping every reader
   * and writer out for a whole backlog. A drain that gives up is not refused here: the wait of the first file move refuses it,
   * inside the session and before anything moved.
   * <p>
   * A failure of the move itself puts back what it moved ({@link #renameInternal} rolls the buckets back). A failure after the files
   * moved (a dependant that refuses to follow the new name) leaves them moved, with the schema in memory naming them by their new
   * names: the same outcome a failure inside the publishing session had when the files moved before it.
   */
  private void moveFilesAndPublish(final DatabaseInternal database, final String oldName, final String newName) {
    PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database);
    FailPoints.hit(FailPoints.TYPE_RENAME_BEFORE_FRAME);

    schema.recordFileChanges(() -> {
      // AGAIN UNDER THE WRITE LOCK, BEFORE A FILE MOVES: A TRUNCATE MAY HAVE CLAIMED AND DROPPED SINCE THE CHECK BEFORE THE FRAME (#14339)
      schema.checkNoTruncateRunningOn(this, newName);
      final FileManager fileManager = database.getFileManager();
      final Map<Integer, String> componentNamesBefore = componentNamesOfFiles(fileManager);
      publishDropsInTheWayOfRename(oldName, newName, componentNamesBefore.values());
      // the files move under the new name, the stripe pool with them, found by name: the bucket maps are rebuilt (issue #10247)
      schema.bucketMembershipChanged();
      // THE MOVES ARE LISTED ON DISK BEFORE THE FIRST OF THEM, AND NO SCHEMA IS SAVED BEFORE THE LAST (ISSUE #15775): A CRASH IN BETWEEN
      // LEFT THE SCHEMA NAMING FILES THAT HAD MOVED, OR, SAVED ONCE THE DOCUMENT PART HAD MOVED, FILES THAT HAD NOT MOVED YET
      announceFileMoves(oldName, newName, componentNamesBefore);
      try {
        schema.runPostponingSaves(() -> renameFiles(newName));
      } finally {
        schema.endAnnouncedRenames();
      }
      FailPoints.hit(FailPoints.TYPE_RENAME_BEFORE_SAVE);
      // THE SAVE THE DOCUMENT PART ASKED FOR, NOW THAT EVERY FILE CARRIES ITS NEW NAME
      schema.saveConfiguration();
      publishRename(fileManager, oldName, newName, componentNamesBefore);
      return null;
    }, () -> schema.growthOfTypeRename(oldName, newName) + sizeOfFormerFileNames(database));
  }

  /**
   * Publishes the drop of a type of the new name made earlier in the same schema change, before a file takes the name of one of its
   * files (issue #14339): the schema on disk still describes the dropped type, and a crash would open it on the files of this one, or
   * find two files for one component and not open at all. {@link LocalTimeSeriesType} does it for the files of its engine.
   */
  private void publishDropsInTheWayOfRename(final String oldName, final String newName, final Collection<String> componentNames) {
    for (final String componentName : componentNames) {
      final String target = renamedComponentName(componentName, oldName, newName);
      if (target != null)
        schema.publishDropsInTheWayOf(target);
    }
  }

  /** The name a rename of the type gives one of its files, or {@code null} for a file that is not named after the type. */
  protected String renamedComponentName(final String componentName, final String oldName, final String newName) {
    return LocalSchema.rebaseComponentName(componentName, oldName, newName, schema.getEncoding());
  }

  /**
   * Lists the moves the rename is about to make in the manifest of renamed files, in one write (issue #15775): every file whose
   * component name is built from the name of the type. A file the rename moves that is not among them is listed by its own move.
   */
  private void announceFileMoves(final String oldName, final String newName, final Map<Integer, String> componentNames) {
    final Map<Integer, String> newComponentNames = new LinkedHashMap<>();
    for (final Map.Entry<Integer, String> component : componentNames.entrySet()) {
      final String target = renamedComponentName(component.getValue(), oldName, newName);
      if (target != null)
        newComponentNames.put(component.getKey(), target);
    }
    try {
      schema.announceComponentRenames(newComponentNames);
    } catch (final IOException e) {
      throw new SchemaException("Cannot rename type '" + oldName + "' to '" + newName
          + "': the manifest of the files to move could not be written. Nothing was changed", e);
    }
  }

  /**
   * Runs the whole rename of this type, its recording session included, holding what a kind of type has to take BEFORE the database
   * lock to move its files (issue #15037). The files move under the database write lock, so a lock their move needs and that its
   * holder keeps while it takes a database lock has to be taken here first, or the two wait for each other. Nothing for a document
   * type.
   */
  protected void runRenameHoldingFileRewrites(final Runnable rename) {
    rename.run();
  }

  /** The part of a rename that runs inside the session, after the files moved: the dependants, the recorded renames, the dictionary. */
  private void publishRename(final FileManager fileManager, final String oldName, final String newName,
      final Map<Integer, String> componentNamesBefore) {
    schema.bucketMembershipChanged();
    // THE DEPENDANTS FOLLOW THE NEW NAME HERE, UNDER THE WRITE LOCK AND BEFORE THE SESSION SAVES THE SCHEMA (#10096)
    schema.carryTypeRenameToDependants(oldName, newName);
    // The type's files as they are NOW, not only the ones listed before the move: a component attached to the type
    // in between (an index built concurrently) was moved with the others but has no "before" name. Recording a file
    // under the name it already has costs a follower nothing - it skips a file already carrying the name.
    for (final Map.Entry<Integer, String> entry : componentNamesOfFiles(fileManager).entrySet())
      if (!entry.getValue().equals(componentNamesBefore.get(entry.getKey())))
        fileManager.recordRename(entry.getKey(), entry.getValue());
    renamePublished(oldName);
    // AN EMBEDDED DOCUMENT STORES ITS TYPE AS THE DICTIONARY ID OF THE TYPE'S NAME, WHICH THE CREATION OF A DOCUMENT TYPE
    // REGISTERS: WITHOUT THE NEW NAME IN THE DICTIONARY NO EMBEDDED DOCUMENT OF THE RENAMED TYPE COULD BE WRITTEN AGAIN
    // ("Cannot find type ... declared in embedded document", issue #11305). The LAST step of the callback: the registration
    // commits into the dictionary on its own, and a step after it that refused would leave that page unpublished (#13092)
    if (!(this instanceof LocalVertexType) && !(this instanceof LocalEdgeType))
      schema.getDictionary().getIdByName(newName, true);
  }

  /**
   * The last step of a rename, inside the session that publishes it and after the files moved (issue #10749): what a subclass
   * keeps under the type's name besides the schema and the files. Nothing for a document type.
   */
  protected void renamePublished(final String oldName) {
  }

  /**
   * The ids of the files this type keeps its data in that are neither a bucket nor a file of an index (issue #10749): the storage a
   * kind of type owns beyond them, the components of a TIMESERIES type's engine. The one list the rename moves and records for the
   * followers and the drop probes before it deletes anything, so the two cannot disagree on which files are the type's. None for a
   * document type.
   */
  protected void collectOwnedComponentFiles(final Collection<Integer> fileIds) {
  }

  /** The schema document keeps the name each file had before a rename, with the suffixes of the component. */
  private long sizeOfFormerFileNames(final DatabaseInternal database) {
    long size = 0L;
    for (final String componentName : componentNamesOfFiles(database.getFileManager()).values())
      size += SchemaValueSize.of(componentName) + 64L;
    return size;
  }

  /**
   * File id to component name of every file a rename of this type can move: its buckets with the ones a subclass involves
   * (edge buckets, stripe pool), the components it owns besides them ({@link #collectOwnedComponentFiles}) and the components of
   * its indexes. Only this type's files, so a concurrent rename of another type is never published early by this one. A file
   * dropped concurrently is simply absent from the map.
   */
  private Map<Integer, String> componentNamesOfFiles(final FileManager fileManager) {
    final Map<Integer, String> names = new LinkedHashMap<>();
    for (final Bucket bucket : getInvolvedBuckets())
      putComponentName(fileManager, bucket.getFileId(), names);
    final List<Integer> ownedFiles = new ArrayList<>();
    collectOwnedComponentFiles(ownedFiles);
    for (final Integer fileId : ownedFiles)
      putComponentName(fileManager, fileId, names);
    final List<Integer> ownBucketIds = getBucketIds(false);
    // The sub-indexes on this type's own buckets, of the indexes it declares and of the ones it inherits: those are the ones a
    // rename moves, and the ones on the buckets of a sub type are that sub type's files (issue #10317)
    for (final TypeIndex index : getAllIndexes(true))
      for (final IndexInternal subIndex : index.getIndexesOnBuckets())
        if (ownBucketIds.contains(subIndex.getAssociatedBucketId()))
          for (final Integer fileId : subIndex.getFileIds())
            putComponentName(fileManager, fileId, names);
    return names;
  }

  private static void putComponentName(final FileManager fileManager, final int fileId, final Map<Integer, String> names) {
    final ComponentFile file = fileManager.getFileIfExists(fileId);
    if (file != null)
      names.put(fileId, file.getComponentName());
  }

  private void renameInternal(final String newName) {
    renameInternal(newName, true, false);
  }

  /**
   * @param releaseOldName         whether the old name is released once the document part is renamed. A subclass with files of
   *                               its own to move after it keeps the name reserved until they moved (issue #10749), so that no type
   *                               can be created under it and take those files while they still carry it
   * @param targetIsOwnReservation the rollback of such a rename: the target is the old name this type still holds, which is not a
   *                               collision, and is not given up if the rollback fails
   */
  private void renameInternal(final String newName, final boolean releaseOldName, final boolean targetIsOwnReservation) {
    if (schema.existsType(newName) && !(targetIsOwnReservation && schema.typeMap().get(newName) == this))
      throw new AlreadyExistsException(AlreadyExistsException.Kind.TYPE, "Type with name '" + newName + "' already exists");

    final String oldName = name;

    // A default-named index takes the name derived from the new type name, which a manually named index of another type may hold
    // already: refused here, before anything changes, rather than taking the name over and leaving that index unreachable by it
    // (issue #10751)
    for (final TypeIndex idx : getAllIndexes(false)) {
      final String indexName = idx.nameUnderType(newName);
      final IndexInternal holder = schema.lookupIndex(indexName);
      if (holder != null && holder != idx)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.INDEX,
            "Cannot rename type '" + oldName + "' to '" + newName + "': its index '" + idx.getName() + "' would be named '" + indexName
                + "', which is the name of an index of type '" + holder.getTypeName() + "'");
    }

    if (!targetIsOwnReservation)
      checkBucketRenameTargets(oldName, newName, buckets);

    final List<Bucket> removedBuckets = new ArrayList<>();
    final List<TypeIndex> renamedIndexes = new ArrayList<>();
    final List<TypeIndex> renamedInheritedIndexes = new ArrayList<>();

    try {
      for (Bucket bucket : buckets) {
        final String oldBucketName = bucket.getName();

        final String newBucketName = LocalSchema.rebaseComponentName(oldBucketName, oldName, newName, schema.getEncoding());
        if (newBucketName == null)
          // Bucket attached with addBucket() under a name of its own: it does not follow the type name.
          continue;

        moveBucketTo(bucket, newBucketName);

        removedBuckets.add(bucket);

        rekeyBucket(bucket, oldBucketName);
      }

      // ATOMIC, and the only check that decides (#7918). Two things make it so: putIfAbsent on the
      // ConcurrentHashMap, so the reservation cannot silently evict whoever already holds the name - a plain
      // put() would leave two types answering to one - and the database WRITE LOCK around it, which is the lock
      // TypeBuilder.createInternal does its own check-then-put under, so a concurrent CREATE TYPE either loses
      // the name to us or is refused by it. A rename runs inside the recording session that publishes it, so it
      // already holds that lock and takes it again here at no cost (issue #15037). Refusing here unwinds through
      // the catch below, which puts the buckets renamed above back under their old names.
      ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance().executeInWriteLock(() -> {
        final DocumentType holder = schema.typeMap().putIfAbsent(newName, this);
        if (holder != null && !(targetIsOwnReservation && holder == this))
          throw new AlreadyExistsException(AlreadyExistsException.Kind.TYPE, "Type with name '" + newName + "' already exists");

        name = newName;
        return null;
      });

      // Registered before the call, not after: updateTypeName() walks the index's own per-bucket sub-indexes, so a
      // failure part way through leaves that index half renamed and it has to be rolled back too.
      final Collection<TypeIndex> ownIndexes = getAllIndexes(false);
      for (TypeIndex idx : ownIndexes) {
        renamedIndexes.add(idx);
        idx.updateTypeName(newName);
      }

      // THE INDEXES A SUPER TYPE DECLARES HAVE A SUB-INDEX ON EACH BUCKET OF THIS TYPE TOO, NAMING THIS TYPE AND NAMED AFTER IT. They
      // belong to the index of the super type, not to one of this type's own, so the loop above never reached them: a DROP TYPE of
      // the super type then could not find the type they named (issue #10317). Registered before the call, as above
      for (final TypeIndex idx : getAllIndexes(true))
        if (!ownIndexes.contains(idx)) {
          renamedInheritedIndexes.add(idx);
          idx.updateTypeNameOfSubIndexesOn(this, newName);
        }

      schema.saveConfiguration();

      // OLD NAME RELEASED ONLY HERE, once nothing left can fail and send us to the catch below (found by
      // CodeRabbit on PR #7935). Releasing it at the reservation instead opened a window in which the name was
      // free while this rename could still roll back: a concurrent CREATE TYPE could take it - legitimately, and
      // under the very write lock the reservation uses - and the rollback's restore would then have evicted that
      // type and left it answering to no name at all. Held across the index renames and the save, the window
      // cannot open, so the rollback has nothing to restore and nothing to overwrite.
      //
      // The cost is that the type answers to BOTH names in between, which is the conservative direction: a
      // concurrent CREATE TYPE on the old name is refused while the rename may still come back, and a reader
      // resolving the old name gets this type rather than nothing. schema.json is unaffected either way -
      // saveConfiguration() keys each entry by t.getName(), so two keys onto one type collapse into one entry.
      if (releaseOldName)
        releaseReservedName(oldName);

      // SchemaException too: it is a RuntimeException, and letting it past this catch would leave the buckets
      // already renamed on disk with a schema.json that still names the old files.
    } catch (IOException | SchemaException e) {
      name = oldName;
      // ONLY OUR RESERVATION GOES, and nothing is restored: the old name was never released above, so it still
      // maps to this type. The two-argument remove() is what keeps a refusal - the putIfAbsent losing to whoever
      // already holds the new name - from evicting that winner's entry (#7918). A target this type held already, the old name a
      // rollback goes back to, stays held.
      if (!targetIsOwnReservation)
        schema.typeMap().remove(newName, this);

      boolean corrupted = false;

      // Unwound in reverse: indexes were renamed last, so they are restored first. TypeIndex.updateTypeName() re-keys the schema's
      // index map back under the old name as it goes (issue #10751).
      for (TypeIndex idx : renamedInheritedIndexes) {
        try {
          idx.updateTypeNameOfSubIndexesOn(this, oldName);
        } catch (Exception ex) {
          corrupted = true;
        }
      }

      for (TypeIndex idx : renamedIndexes) {
        try {
          idx.updateTypeName(oldName);
        } catch (Exception ex) {
          corrupted = true;
        }
      }

      for (Bucket bucket : removedBuckets) {
        final String renamedBucketName = bucket.getName();
        try {
          final String restoredName = LocalSchema.rebaseComponentName(renamedBucketName, newName, oldName,
              schema.getEncoding());
          if (restoredName == null)
            corrupted = true;
          else
            moveBucketTo(bucket, restoredName);
        } catch (IOException | RuntimeException ex) {
          // RuntimeException too: the old name taken by another bucket meanwhile is refused by the claim, and one bucket left
          // under the new name must not keep the others from going back
          corrupted = true;
        } finally {
          rekeyBucket(bucket, renamedBucketName);
        }
      }

      if (corrupted)
        throw new SchemaException("Error on renaming type '" + oldName + "' in '" + newName
            + "'. The database schema is corrupted, check single file names for buckets " + removedBuckets, e);

      // A late collision - another change took the name after the check at the top - is unwound cleanly, so it is reported as
      // the conflict it is rather than as a generic schema failure, which no wire answers as one (issue #10153)
      if (e instanceof AlreadyExistsException taken)
        throw taken;
      throw new SchemaException("Error on renaming type '" + oldName + "' in '" + newName + "'", e);
    }
  }

  /**
   * Moves the schema's bucket-map entry from {@code previousKey} to the name the bucket now reports.
   * <p>
   * The map is keyed by name and the key is not derived from the component on lookup, so renaming a bucket without
   * re-keying leaves the bucket unreachable under its own name while the stale key resolves to a component that
   * answers to a different one. Everything name-based then disagrees with the schema: {@code existsBucket()},
   * {@code getBucketByName()} (hence {@code SELECT FROM BUCKET:x}), the duplicate-name guard in
   * {@code LocalSchema.createBucket()}, and the keys of the statistics file.
   * <p>
   * Called from both the forward rename loop and its rollback: a rollback that restores the file but not the key is
   * the same inconsistency in the opposite direction. In the rollback it runs even when the restore failed, so the
   * map always agrees with whatever name the component ended up with; that case is reported separately through the
   * {@code corrupted} flag.
   * <p>
   * The component agrees with the disk in turn: {@link com.arcadedb.engine.PaginatedComponent#rename} takes the file back
   * when it fails after the move, and a component whose file could not go back takes the name the file has (issue #15871).
   */
  protected void rekeyBucket(final Bucket bucket, final String previousKey) {
    final String currentName = bucket.getName();
    if (previousKey.equals(currentName))
      return;

    schema.bucketMap.remove(previousKey, bucket);
    schema.bucketMap.put(currentName, (LocalBucket) bucket);
  }

  /**
   * Moves a bucket of this type under {@code newBucketName}, claiming the name first (issue #12715). The check a rename makes
   * before anything moves ({@link #checkBucketRenameTargets}) runs outside every lock, and a {@code CREATE BUCKET} of the same name
   * can land after it: renamed anyway, the bucket would share its name with that one in the file manager and in the schema, and the
   * next open of the database would fail. The claim is a {@code putIfAbsent} on the schema's bucket map under the database write
   * lock, the lock {@link LocalSchema#createBucket} registers a new bucket under after checking its name again, so exactly one of
   * the two gets the name. A type rename calls it inside the recording session that publishes it, so under that lock already (issue
   * #15037), and the move waits for the pages of the database still pending a flush. The claim is given back if the rename fails,
   * and once it succeeded {@link #rekeyBucket} retires the previous key.
   *
   * @throws AlreadyExistsException if another bucket holds the name, with nothing moved
   */
  protected final void moveBucketTo(final Bucket bucket, final String newBucketName) throws IOException {
    final LocalBucket localBucket = (LocalBucket) bucket;
    ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance().executeInWriteLock(() -> {
      final LocalBucket holder = schema.bucketMap.putIfAbsent(newBucketName, localBucket);
      if (holder != null && holder != localBucket)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.BUCKET,
            "Cannot rename bucket '" + bucket.getName() + "' to '" + newBucketName + "': a bucket with that name already exists");
      return null;
    });

    final String formerBucketName = bucket.getName();
    try {
      localBucket.rename(newBucketName);
    } catch (final IOException | RuntimeException e) {
      if (!newBucketName.equals(bucket.getName()))
        schema.bucketMap.remove(newBucketName, localBucket);
      else
        // The file moved and could not go back: the key follows the bucket (issue #15871)
        rekeyBucket(bucket, formerBucketName);
      throw e;
    }
  }

  /**
   * Returns true if the current type is the same or a subtype of `type` parameter.
   *
   * @param type the type name to check
   *
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public boolean instanceOf(final String type) {
    if (name.equals(type))
      return true;

    if (aliases.contains(type))
      return true;

    if (superTypes.isEmpty())
      return false;

    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++) {
      final LocalDocumentType t = lineage[i];
      if (t.name.equals(type) || t.aliases.contains(type))
        return true;
    }

    return false;
  }

  /**
   * Returns the list of super types if any, otherwise an empty collection.
   *
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public List<DocumentType> getSuperTypes() {
    return new ArrayList<>(superTypes);
  }

  /**
   * Set the type super types. Any previous configuration about supertypes will be replaced with this new list.
   *
   * @param newSuperTypes List of super types to assign
   *
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public DocumentType setSuperTypes(List<DocumentType> newSuperTypes) {
    checkForSchemaMutation();
    if (newSuperTypes == null)
      newSuperTypes = Collections.emptyList();

    final List<DocumentType> commonSuperTypes = new ArrayList<>(superTypes);
    commonSuperTypes.retainAll(newSuperTypes);

    final List<DocumentType> toRemove = new ArrayList<>(superTypes);
    toRemove.removeAll(commonSuperTypes);

    final List<DocumentType> toAdd = new ArrayList<>(newSuperTypes);
    toAdd.removeAll(commonSuperTypes);

    // All or nothing (issue #15980): the removals run before the additions, so a refused addition - a property declared with another
    // kind, stored records that do not meet what the new super type declares - used to leave the type without the super types it had.
    // What this call changed is taken back before the refusal reaches the caller, the last change first, as ALTER TYPE does (#15441)
    final Deque<Runnable> undo = new ArrayDeque<>();
    try {
      for (final DocumentType superType : toRemove)
        removeSuperType(superType, undo);
      for (final DocumentType superType : toAdd)
        addSuperType(superType, true, false, undo);
      // Last, when every link is accepted: a strategy a refused call had to take back would have placed the records other threads
      // created meanwhile in buckets the strategy of the type does not look for them in
      inheritBucketSelectionStrategyFrom(toAdd);
    } catch (final RuntimeException refusal) {
      while (!undo.isEmpty())
        try {
          undo.pop().run();
        } catch (final RuntimeException e) {
          LogManager.instance().log(this, Level.SEVERE,
              "The new super types of type '%s' were refused (%s) and one of the changes already applied could not be taken back: check "
                  + "the super types of the type", e, name, refusal.getMessage());
          refusal.addSuppressed(e);
        }
      throw refusal;
    }

    return this;
  }

  /**
   * Gives this type the bucket selection strategy that linking {@code added} one by one would have left it with, assigned once: the
   * last super type with a strategy of another name wins. A strategy in front of it, which the type would not keep, is not judged.
   */
  private void inheritBucketSelectionStrategyFrom(final List<DocumentType> added) {
    final BucketSelectionStrategy current = bucketSelectionStrategy;
    BucketSelectionStrategy inherited = current;
    for (final DocumentType superType : added)
      if (superTypes.contains(superType) && !superType.getBucketSelectionStrategy().getName().equalsIgnoreCase(inherited.getName()))
        inherited = superType.getBucketSelectionStrategy();
    if (inherited != current)
      setBucketSelectionStrategy(inherited.copy());
  }

  /**
   * Returns the list of subtypes, in any, or an empty list in case the type has not subtypes defined.
   *
   * @see #addSuperType(DocumentType)
   * @see #addSuperType(String)
   * @see #addSuperType(DocumentType, boolean)
   */
  @Override
  public List<DocumentType> getSubTypes() {
    return new ArrayList<>(subTypes);
  }

  /** Allocation-free variant of {@code !getSubTypes().isEmpty()}, for the record write path. */
  public boolean hasSubTypes() {
    return !subTypes.isEmpty();
  }

  /**
   * Returns the list of aliases defined for the type.
   */
  public Set<String> getAliases() {
    return this.aliases;
  }

  /**
   * Sets the list of aliases for the type. Any previous configuration will be lost.
   * <p>
   * Every check and both map passes run inside the single {@link #recordFileChanges} callback, i.e. under the
   * database write lock, for the same two reasons {@link #createProperty} and {@link #dropProperty} spell out and
   * this method used to violate (issue #8064). {@code checkForSchemaMutation()} is a precondition check, not a
   * lock, and it was the only thing here:
   * <ul>
   *   <li><b>Check-then-put.</b> The refusal consulted {@code schema.existsType(alias)} and the install happened
   *   several statements later, so two concurrent {@code ALTER TYPE ... ALIASES} on different types could both
   *   pass the check and the second {@code put} silently won, leaving two types believing they owned one name.
   *   The reservation is now an atomic {@code putIfAbsent} under the write lock, the same shape {@link #rename}
   *   uses, so the check and the install are one step.</li>
   *   <li><b>Unconditional deregistration.</b> EVERY previous alias was removed from the type map before the new
   *   set was installed, so a concurrent reader resolving a name the new set still carries saw it disappear. Only
   *   the aliases the new set drops are removed now, and the install runs first, so a surviving name never leaves
   *   the map at all.</li>
   * </ul>
   * A refusal part way through unwinds what this call had already reserved: the aliases are all-or-nothing, never
   * a half-installed set left behind by a rejected {@code ALTER TYPE}.
   * <p>
   * {@code recordFileChanges} saves {@code schema.json} itself, which is why the explicit
   * {@code schema.saveConfiguration()} this method used to end with is gone.
   */
  public LocalDocumentType setAliases(final Set<String> aliases) {
    checkForSchemaMutation();
    LinkedCommit.checkNotPendingType(schema.getDatabase(), name);
    for (final String alias : aliases)
      LinkedCommit.checkNotPendingType(schema.getDatabase(), alias);

    return recordFileChanges(() -> {
      final Set<String> previousAliases = this.aliases;

      // ONLY THE GENUINELY NEW NAMES ARE RESERVED: AN ALIAS THIS TYPE ALREADY ANSWERS TO IS ALREADY IN THE MAP
      // POINTING AT US, AND putIfAbsent WOULD REPORT IT AS TAKEN - BY OURSELVES
      final Set<String> addedAliases = new HashSet<>(aliases);
      addedAliases.removeAll(previousAliases);

      final List<String> reserved = new ArrayList<>(addedAliases.size());
      try {
        for (final String alias : addedAliases) {
          final LocalDocumentType owner = schema.typeMap().putIfAbsent(alias, this);
          if (owner != null)
            // OWNED BY US MEANS IT IS THIS TYPE'S OWN NAME: EVERY ALIAS IT ALREADY CARRIES WAS FILTERED OUT ABOVE.
            // SAYING "ALREADY USED BY TYPE 'X'" WITH X NAMED TWICE READS AS AN ENGINE BUG RATHER THAN AS THE
            // REFUSAL IT IS, SO SAY WHICH OF THE TWO REFUSALS THIS IS
            throw new SchemaException(owner == this ?
                "Cannot set alias '" + alias + "' for type '" + name + "' because it is the name of the type itself" :
                "Cannot set alias '" + alias + "' for type '" + name + "' because it is already used by type '"
                    + owner.getName() + "'");
          reserved.add(alias);
        }
      } catch (final RuntimeException e) {
        // UNWIND ONLY WHAT THIS CALL RESERVED, AND ONLY WHILE IT STILL POINTS AT US
        for (final String alias : reserved)
          schema.typeMap().remove(alias, this);
        throw e;
      }

      // DEREGISTER ONLY THE PREVIOUS ALIASES THE NEW SET NO LONGER CARRIES, AFTER THE NEW ONES ARE IN
      for (final String alias : previousAliases)
        if (!aliases.contains(alias))
          schema.typeMap().remove(alias, this);

      // A copy, and an unmodifiable one: the parameter belongs to the caller. Published last so a lock-free
      // instanceOf() either sees the whole previous set or the whole new one.
      this.aliases = Set.copyOf(aliases);
      return this;
    }, () -> sizeOfNames(aliases) - sizeOfNames(this.aliases));
  }

  /**
   * Returns all the properties defined in the type, not considering the ones inherited from subtypes.
   *
   * @return Set containing all the names
   *
   * @see #getPolymorphicPropertyNames()
   */
  @Override
  public Set<String> getPropertyNames() {
    return properties.keySet();
  }

  @Override
  public Collection<? extends Property> getProperties() {
    return properties.values();
  }

  /**
   * Returns the declarations the records of this type are validated against: its own, and every declaration of a super type that a
   * walk up the super types reaches before any other declaration of the same name (#14766). A declaration that a type below it
   * redeclares on every path up from this type stays shadowed by that redeclaration (#12030, #13177). Two super types on separate
   * branches that both declare a name each hold the records of this type to their own declaration, because a record of this type is a
   * record of both: until #14766 the two were one entry of a set by {@code equals()} (same name and kind), and only the first one in the
   * lineage was enforced. Listed in lineage order, each declaration once by identity, so one name can appear more than once.
   *
   * @see {@link #getPolymorphicPropertyNames()}, {@link #getProperties()}
   */
  @Override
  public Collection<? extends Property> getPolymorphicProperties() {
    if (superTypes.isEmpty())
      return getProperties();
    if (schema == null)
      return collectPolymorphicProperties();

    // Asked on every write by the validator: computed once per change of the types, as the lineage is
    final long serial = schema.getTypesChangeSerial();
    final PolymorphicProperties cached = polymorphicProperties;
    if (cached != null && cached.serial() == serial)
      return cached.properties();
    final List<Property> computed = collectPolymorphicProperties();
    polymorphicProperties = new PolymorphicProperties(serial, computed);
    return computed;
  }

  private record PolymorphicProperties(long serial, List<Property> properties) {
  }

  private List<Property> collectPolymorphicProperties() {
    return collectPolymorphicProperties(getLineage(), null);
  }

  /**
   * The declarations a record of {@code lineage[0]} is validated against, by the rule {@link #getPolymorphicProperties()} states. The
   * single definition of that rule: {@link #getPolymorphicProperties()} applies it to the schema as it is, and
   * {@link #findDeclarationsNewlyHeld} to the schema a DROP PROPERTY or a rename is about to leave, without making the change (issue
   * #13177).
   *
   * @param lineage  {@code lineage[0]} and every type above it
   * @param excluded a declaration the change takes away, by identity, as if it were gone; {@code null} for none
   */
  private static List<Property> collectPolymorphicProperties(final LocalDocumentType[] lineage, final Property excluded) {
    // the names more than one type of the lineage declares: only those can be shadowed
    final Set<String> declared = new HashSet<>();
    Set<String> redeclared = null;
    for (final LocalDocumentType type : lineage)
      for (final Property property : type.properties.values())
        if (property != excluded && !declared.add(property.getName())) {
          if (redeclared == null)
            redeclared = new HashSet<>();
          redeclared.add(property.getName());
        }

    final List<Property> result = new ArrayList<>();
    Map<String, Set<LocalDocumentType>> governing = null;
    for (final LocalDocumentType type : lineage)
      for (final Property property : type.properties.values()) {
        if (property == excluded)
          continue;
        if (redeclared != null && redeclared.contains(property.getName())) {
          if (governing == null)
            governing = new HashMap<>();
          if (!governing.computeIfAbsent(property.getName(), name -> typesDeclaringFirst(lineage[0], name, excluded)).contains(type))
            continue;
        }
        result.add(property);
      }
    return Collections.unmodifiableList(result);
  }

  /**
   * The types whose declaration of {@code propertyName} a walk up from {@code start} reaches before any other declaration of it: the
   * walk does not go past a type that declares the name. Iterative and each type visited once, like {@link #collectLineage}, so a deep
   * lattice costs its size.
   *
   * @param excluded a declaration taken as gone, by identity, so the walk goes past its type; {@code null} for none
   */
  private static Set<LocalDocumentType> typesDeclaringFirst(final LocalDocumentType start, final String propertyName,
      final Property excluded) {
    final Set<LocalDocumentType> result = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<LocalDocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<LocalDocumentType> pending = new ArrayDeque<>();
    pending.push(start);
    visited.add(start);
    while (!pending.isEmpty()) {
      final LocalDocumentType type = pending.pop();
      final Property declaration = type.properties.get(propertyName);
      if (declaration != null && declaration != excluded) {
        result.add(type);
        continue;
      }
      for (final LocalDocumentType superType : type.superTypes)
        if (visited.add(superType))
          pending.push(superType);
    }
    return result;
  }

  /**
   * Returns all the properties defined in the type and subtypes.
   *
   * @return Set containing all the names
   *
   * @see #getPropertyNames()
   */
  @Override
  public Set<String> getPolymorphicPropertyNames() {
    if (superTypes.isEmpty())
      return getPropertyNames();

    final Set<String> allProperties = new HashSet<>(getPropertyNames());
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      allProperties.addAll(lineage[i].getPropertyNames());
    return allProperties;
  }

  /** The first declaration of the property along {@link #getLineage()}, which is the one the recursion over the super types found. */
  @Override
  public Property getPolymorphicPropertyIfExists(final String propertyName) {
    final Property own = getPropertyIfExists(propertyName);
    if (own != null || superTypes.isEmpty())
      return own;

    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++) {
      final Property inherited = lineage[i].getPropertyIfExists(propertyName);
      if (inherited != null)
        return inherited;
    }
    return null;
  }

  /**
   * Creates a new property with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type by type name @{@link String}
   */
  @Override
  public LocalProperty createProperty(final String propertyName, final String propertyType) {
    return createProperty(propertyName, propertyTypeByName(propertyName, propertyType));
  }

  /**
   * Creates a new property with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type as Java @{@link Class}
   */
  @Override
  public Property createProperty(final String propertyName, final Class<?> propertyType) {
    return createProperty(propertyName, propertyTypeByClass(propertyName, propertyType));
  }

  /**
   * Resolves the type of a property about to be created from its name, refusing a name that names no {@link Type}.
   * {@link Type#getTypeByName} answers null for it, and a null type used to reach the {@link #properties} map and break
   * every later schema save of the database (issue #9042).
   */
  private Type propertyTypeByName(final String propertyName, final String propertyType) {
    final Type type = propertyType != null ? Type.getTypeByName(propertyType) : null;
    if (type == null)
      throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name + "' because '" + propertyType
          + "' is not a known property type");
    return type;
  }

  /** The {@link Class} counterpart of {@link #propertyTypeByName}: a class no {@link Type} maps to is refused. */
  private Type propertyTypeByClass(final String propertyName, final Class<?> propertyType) {
    final Type type = Type.getTypeByClass(propertyType);
    if (type == null)
      throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name + "' because the class '"
          + (propertyType != null ? propertyType.getName() : null) + "' maps to no property type");
    return type;
  }

  /**
   * Creates a new property with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type as @{@link Type}
   */
  @Override
  public LocalProperty createProperty(final String propertyName, final Type propertyType) {
    return createProperty(propertyName, propertyType, null);
  }

  /**
   * Refuses a property that a TIMESERIES type could never store.
   * <p>
   * A TIMESERIES type keeps its columns in {@code LocalTimeSeriesType.tsColumns}, filled once by
   * {@code CREATE TIMESERIES TYPE}, and the write path reads the document under those names and no others. A
   * property created afterwards lands in {@link #properties} instead, which is what the schema listing renders: the
   * column looks declared, every write drops its value and nothing reports it (issue #7567). The declared columns
   * themselves reach this method too - {@code TimeSeriesTypeBuilder.create()} registers each one as a property right
   * after filling {@code tsColumns} - and pass, because by then the name is declared.
   * <p>
   * A database written before this rule may already carry such a property. Refusing it at schema load would make
   * that database unopenable, so the load path only warns; {@code DROP PROPERTY} on the stray name is the remedy and
   * stays allowed.
   *
   * @param propertyName the property about to be created
   */
  private void checkTimeSeriesColumnDeclared(final String propertyName) {
    if (!(this instanceof LocalTimeSeriesType tsType) || tsType.isDeclaredColumn(propertyName))
      return;

    if (schema.isReadingFromFile()) {
      LogManager.instance().log(this, Level.WARNING,
          "Property '%s.%s' is not a declared TIMESERIES column (declared: %s): it was added to this database before "
              + "issue #7567 was fixed and no write will ever populate it. Remove it with DROP PROPERTY `%s`.`%s`",
          name, propertyName, tsType.getTsColumnNames(), name, propertyName);
      return;
    }

    throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name
        + "' because the type is a TIMESERIES type and '" + propertyName + "' is not one of its declared columns "
        + tsType.getTsColumnNames()
        + ". A TIMESERIES type stores only the TIMESTAMP, TAGS and FIELDS named in CREATE TIMESERIES TYPE, so a "
        + "property added afterwards would be silently ignored by every write");
  }

  /**
   * Refuses a super type relationship that would let a TIMESERIES type - {@code this}, {@code superType}, or a
   * TIMESERIES type sitting anywhere in {@code this}'s existing descendant subtree - inherit a polymorphic
   * property it cannot store.
   * <p>
   * The same shape {@link #checkTimeSeriesColumnDeclared} refuses for a property created directly on the type, one
   * hop further: {@code LocalTimeSeriesType.tsColumns} is filled once by {@code TimeSeriesTypeBuilder.create()} and
   * {@code addTsColumn} has no other caller, so a super type linked afterwards cannot extend it. A polymorphic
   * property inherited across the hierarchy - whichever end declares it - lands in {@link #properties} and is
   * listed as part of the type, but the time-series write path ({@code SaveElementStep#saveToTimeSeries}) reads the
   * document under the declared column names only and silently drops everything else (issue #7581).
   * <p>
   * The descendant walk closes a gap the direct {@code this}/{@code superType} check alone leaves open: a legacy
   * database can already have an ordinary type with a TIMESERIES type somewhere below it in the subtree (loaded
   * tolerantly, warning-only, by the branch below). Linking a new, entirely ordinary super type onto {@code this}
   * does not touch either end of THAT link, but the new super type's properties still flow down through {@code
   * this} to every one of its subtypes, TIMESERIES ones included.
   * <p>
   * A database written before this rule may already carry such a hierarchy. Refusing it at schema load would make
   * that database unopenable, so the load path only warns and leaves the hierarchy standing.
   *
   * @param superType the super type about to be linked
   */
  private void checkTimeSeriesHierarchy(final DocumentType superType) {
    final LocalTimeSeriesType affected = findTimeSeriesInSubtree(this);
    if (affected == null && !(superType instanceof LocalTimeSeriesType))
      return;

    if (schema.isReadingFromFile()) {
      LogManager.instance().log(this, Level.WARNING,
          "Type '%s' has super type '%s': a TIMESERIES type (%s) is involved in the hierarchy and this link was "
              + "created before issue #7581 was fixed. A polymorphic property inherited across it is silently "
              + "dropped by the time-series write path. Remove the SUPERTYPE relationship with ALTER TYPE to fix this",
          name, superType.getName(), affected != null ? affected.getName() : superType.getName());
      return;
    }

    throw timeSeriesHierarchyRefusal(name, superType.getName(), affected != null ? affected.getName() : superType.getName());
  }

  private static SchemaException timeSeriesHierarchyRefusal(final String typeName, final String superTypeName,
      final String timeSeriesTypeName) {
    return new SchemaException("Cannot add super type '" + superTypeName + "' to type '" + typeName
        + "' because a TIMESERIES type (" + timeSeriesTypeName
        + ") only stores the TIMESTAMP, TAGS and FIELDS columns declared in CREATE TIMESERIES TYPE, whether it is "
        + "an end of this link or sits below it in the hierarchy: a polymorphic property inherited across it would "
        + "be silently dropped by every write");
  }

  /**
   * The TIMESERIES type at or below {@code type} in its subtype tree, or {@code null} if there is none. {@code
   * type} itself is checked first, so a direct TIMESERIES/TIMESERIES link is reported the same way a transitive
   * one is.
   */
  private static LocalTimeSeriesType findTimeSeriesInSubtree(final LocalDocumentType type) {
    if (type instanceof LocalTimeSeriesType tsType)
      return tsType;

    // Each type once, whatever the number of paths that lead down to it
    return TypeHierarchy.findInSubTypes(type, subType -> subType instanceof LocalTimeSeriesType tsType ? tsType : null);
  }

  /**
   * Refuses a property name no record could ever hold a value under: none at all, or one of the record's metadata names
   * ({@code @rid}, {@code @type}, {@code @cat}, {@code @in}, {@code @out}, {@code @props}, {@code @this}), which every setter refuses
   * to store and every reader answers with the metadata instead (see {@link MutableDocument#isReservedName}), except the {@code @in} and
   * {@code @out} of an edge type, which an edge assigns. Any other name,
   * {@code @}-prefixed or not, is an ordinary property. The load of {@code schema.json} is not refused: a database an earlier release
   * let declare such a property still opens with it.
   *
   * @param propertyName the name asked for
   * @param renamedFrom  the current name of the property a rename moves to {@code propertyName}, null for a creation. Only used to
   *                     build the message, which is built only on a refusal
   */
  private void checkPropertyNameDeclarable(final String propertyName, final String renamedFrom) {
    if (schema.isReadingFromFile())
      return;
    if (propertyName == null || propertyName.isEmpty())
      throw new SchemaException(describeDeclaration(propertyName, renamedFrom) + " because a property needs a name");
    if (isReservedPropertyName(propertyName))
      throw new SchemaException(describeDeclaration(propertyName, renamedFrom) + " because '" + propertyName
          + "' is a name of the record metadata: no record can hold a property under it");
  }

  /**
   * Whether no record of this type can hold a value under {@code propertyName}: a record metadata name, except the {@code @in} and
   * {@code @out} of an edge type, which an edge re-points itself on and the UNIQUE declaration of an edge type indexes as properties.
   */
  private boolean isReservedPropertyName(final String propertyName) {
    return MutableDocument.isReservedName(propertyName) && !(this instanceof LocalEdgeType && (Property.IN_PROPERTY.equals(propertyName)
        || Property.OUT_PROPERTY.equals(propertyName)));
  }

  private String describeDeclaration(final String propertyName, final String renamedFrom) {
    return renamedFrom == null ?
        "Cannot create the property '" + propertyName + "' in type '" + name + "'" :
        "Cannot rename the property '" + renamedFrom + "' in type '" + name + "' to '" + propertyName + "'";
  }

  /**
   * Creates a new property with type `propertyType`.
   * <p>
   * Every check below, and the mutation itself, run inside the single {@link #recordFileChanges} callback, for the
   * two reasons {@link #dropProperty} and {@link #renameProperty} spell out and this method used to violate (issue
   * #7918) - the mirror image of #7672, walking UP the hierarchy instead of down. First,
   * {@link #getPolymorphicPropertyNames()} recurses over the {@link #superTypes} list of this type and of every
   * type above it, and those lists are plain {@link ArrayList}s structurally modified by {@code linkSuperType}/
   * {@code unlinkSuperType} - which run inside {@code recordFileChanges} themselves, so only a walk that runs
   * there too is serialised against them rather than racing a concurrent {@code CREATE TYPE ... EXTENDS} into a
   * {@link java.util.ConcurrentModificationException}. Second, validating outside and mutating inside would let a
   * concurrent {@code CREATE TYPE ... EXTENDS}, {@code ALTER TYPE ... SUPERTYPE} or {@code CREATE PROPERTY} on a
   * super type land between the two, so both would validate against the pre-link picture and both apply, leaving
   * the subtype shadowing a super type's property - exactly what the upward walk exists to prevent.
   * <p>
   * {@code checkForSchemaMutation()} stays outside: it refuses the mutation in the wrong context and takes no
   * lock, so it is not part of what has to be serialised.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type as @{@link Type}
   * @param ofType       Linked type. For List the type contained in the list. For RID the schema type name.
   */
  @Override
  public LocalProperty createProperty(final String propertyName, final Type propertyType, final String ofType) {
    checkForSchemaMutation();
    checkPropertyNameDeclarable(propertyName, null);

    if (propertyType == null)
      // Refused before anything changes: a property with a null type cannot be serialized, so once in the map it made
      // every later schema save of the database fail until a reopen (issue #9042)
      throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name + "' because its type is not known");

    return recordFileChanges(() -> {
      if (this instanceof LocalEdgeType edgeType && edgeType.isLightweight())
        // A lightweight edge is a pair of pointers inside the two vertices: there is no record to hold a value, so a
        // declared property could never be written. Rejecting it here keeps the contract structural rather than a
        // convention nobody reads, and stops mandatory/default-valued properties from being declared on a type whose
        // creation path can never satisfy them.
        throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name
            + "' because the type is declared LIGHTWEIGHT and its edges cannot have properties");

      checkTimeSeriesColumnDeclared(propertyName);

      if (properties.containsKey(propertyName))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot create the property '" + propertyName + "' in type '" + name + "' because it already exists");

      // a name a super type holds is the same conflict as one this type holds (issue #10153)
      if (getPolymorphicPropertyNames().contains(propertyName))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot create the property '" + propertyName + "' in type '" + name + "' because it was already defined in a super type");

      // The OF type is refused BEFORE the property is built, for the same reason the construction below stays after the checks: the
      // constructor registers the name in the dictionary, a commit of its own that a refusal after it leaves behind. On a Raft leader
      // that commit is a page version no other node has, and the refused statement was quarantining the leader (issue #12958)
      final String resolvedOfType = ofType != null ? LocalProperty.resolveOfType(schema, name, propertyName, propertyType, ofType) : null;

      // ...and the other direction: a type below that declares the name with another type (issue #12732)
      final Property otherKind = findDeclarationOfAnotherKind(propertyName, propertyType, resolvedOfType, null);
      if (otherKind != null)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot create the property '" + propertyName + "' in type '" + name + "' as " + describeKind(propertyType, resolvedOfType)
                + otherKindReason(otherKind));

      // The construction stays HERE, after the checks and inside the callback, although the constructor reaches
      // Dictionary.getIdByName(name, true) - which, for a name the dictionary has not seen, opens and commits a
      // transaction of its own, so the write lock is held across that commit and the schema save it triggers.
      // Hoisting it out to shorten the hold would allocate a dictionary id for a create that is then REFUSED, and
      // the dictionary is append-only: a loop of failing CREATE PROPERTY would grow it for names no type declares.
      // A transaction inside recordFileChanges is established here anyway - TimeSeriesTypeBuilder opens one, and
      // addSuperTypeInternal's index propagation commits several - and CREATE PROPERTY is rare DDL, so the longer
      // hold is the cheaper of the two.
      final LocalProperty property = new LocalProperty(this, propertyName, propertyType);

      if (ofType != null)
        property.setOfType(ofType);

      properties.put(propertyName, property);
      // the property now declared replaces the definition the load could not create under its name (#11301)
      forgetUnrestorableProperty(propertyName);
      // AFTER THE PROPERTY IS VISIBLE: AN ANSWER DERIVED FROM THE PROPERTIES BEFORE IT IS NEVER SERVED AGAIN (#9997)
      schema.typesChanged();
      property.declared();
      return property;
    }, () -> sizeOfNewProperty(propertyName, ofType));
  }

  /**
   * Returns a property by its name. If the property does not exist, it is created with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type, by type name @{@link String}, to use in case the property does not exist and will be created
   */
  @Override
  public Property getOrCreateProperty(final String propertyName, final String propertyType) {
    return getOrCreateProperty(propertyName, propertyTypeByName(propertyName, propertyType), null);
  }

  /**
   * Returns a property by its name. If the property does not exist, it is created with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type, by type name @{@link String}, to use in case the property does not exist and will be created
   * @param ofType       Linked type. For List the type contained in the list. For RID the schema type name.
   */
  @Override
  public Property getOrCreateProperty(final String propertyName, final String propertyType, final String ofType) {
    return getOrCreateProperty(propertyName, propertyTypeByName(propertyName, propertyType), ofType);
  }

  /**
   * Returns a property by its name. If the property does not exist, it is created with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type, as Java @{@link Class}, to use in case the property does not exist and will be created
   */
  @Override
  public Property getOrCreateProperty(final String propertyName, final Class<?> propertyType) {
    return getOrCreateProperty(propertyName, propertyTypeByClass(propertyName, propertyType), null);
  }

  /**
   * Returns a property by its name. If the property does not exist, it is created with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type, as @{@link Type}, to use in case the property does not exist and will be created
   */
  @Override
  public Property getOrCreateProperty(final String propertyName, final Type propertyType) {
    return getOrCreateProperty(propertyName, propertyType, null);
  }

  /**
   * Returns a property by its name. If the property does not exist, it is created with type `propertyType`.
   *
   * @param propertyName Property name to remove
   * @param propertyType Property type, as @{@link Type}, to use in case the property does not exist and will be created
   * @param ofType       Linked type. For List the type contained in the list. For RID the schema type name.
   */
  @Override
  public Property getOrCreateProperty(final String propertyName, final Type propertyType, final String ofType) {
    if (propertyType == null)
      // checked before the drop below, which would otherwise remove the existing property and then fail to recreate it
      throw new SchemaException("Cannot create the property '" + propertyName + "' in type '" + name + "' because its type is not known");

    final Property p = getPolymorphicPropertyIfExists(propertyName);
    if (p != null) {
      if (p.getType().equals(propertyType) && Objects.equals(p.getOfType(), ofType))
        return p;

      // DIFFERENT TYPE: DROP THE PROPERTY AND CREATE A NEW ONE, in one frame. The replacement is checked against the rest of the
      // hierarchy BEFORE the drop (issue #12732): refused after it, the call left the type without the property it had
      checkForSchemaMutation();
      return recordFileChanges(() -> {
        // read again under the lock: a concurrent call may have replaced it since
        final Property current = getPolymorphicPropertyIfExists(propertyName);
        if (current == null)
          return createProperty(propertyName, propertyType, ofType);
        if (current.getType().equals(propertyType) && Objects.equals(current.getOfType(), ofType))
          return current;

        final String resolvedOfType = ofType != null ? LocalProperty.resolveOfType(schema, name, propertyName, propertyType, ofType) : null;
        final Property otherKind = findDeclarationOfAnotherKind(propertyName, propertyType, resolvedOfType, current);
        if (otherKind != null)
          throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
              "Cannot replace the property '" + propertyName + "' in type '" + name + "' with one of type " + describeKind(propertyType,
                  resolvedOfType) + otherKindReason(otherKind));

        dropProperty(propertyName);
        return createProperty(propertyName, propertyType, ofType);
      }, () -> sizeOfNewProperty(propertyName, ofType) - sizeOfProperty(propertyName));
    }
    return createProperty(propertyName, propertyType, ofType);
  }

  /**
   * The index, if any, anywhere in the type hierarchy that names {@code propertyName} - this type's own indexes,
   * a super type's (both via {@link #getAllIndexes(boolean)}, which only ever walks up), and a SUBTYPE's own index
   * on the inherited property, which {@code getAllIndexes} alone misses. {@link #dropProperty} and {@link
   * #renameProperty} both need the full picture: an index a subtype declared on a property this type owns would
   * otherwise survive a rename or a drop, left pointing at a name the type no longer has under that meaning.
   */
  private TypeIndex findIndexOnProperty(final String propertyName) {
    return findIndexOnProperty(propertyName, List.of());
  }

  /** As {@link #findIndexOnProperty(String)}, passing over the indexes in {@code ignored}. */
  private TypeIndex findIndexOnProperty(final String propertyName, final Collection<TypeIndex> ignored) {
    for (final TypeIndex index : getAllIndexes(true))
      if (index.getPropertyNames().contains(propertyName) && !ignored.contains(index))
        return index;
    for (final TypeIndex index : getSubTypeIndexesOnProperty(propertyName))
      if (!ignored.contains(index))
        return index;
    return null;
  }

  /**
   * Every index a SUBTYPE declared on the property {@code propertyName} this type owns, at any depth: the indexes {@link
   * #getIndexesByProperties} does not list (they belong to the sub types) but {@link #dropProperty} and {@link #renameProperty} refuse
   * for. {@code DROP PROPERTY ... FORCE} drops them with the type's own (issue #12034). Walks the {@link #subTypes} lists, so it runs
   * inside a {@link #recordFileChanges} frame (issue #7672).
   */
  private List<TypeIndex> getSubTypeIndexesOnProperty(final String propertyName) {
    final List<TypeIndex> result = new ArrayList<>();
    collectSubTypeIndexesOnProperty(propertyName, result);
    return result;
  }

  private void collectSubTypeIndexesOnProperty(final String propertyName, final List<TypeIndex> result) {
    collectSubTypeIndexesOnProperty(this, properties.get(propertyName), propertyName, result, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private void collectSubTypeIndexesOnProperty(final LocalDocumentType changed, final Property changedDeclaration, final String propertyName,
      final List<TypeIndex> result, final Set<LocalDocumentType> visited) {
    for (final LocalDocumentType subType : subTypes) {
      if (subType.getPropertyIfExists(propertyName) != null || subType.keepsDeclarationOfTheSameKind(propertyName, changed, changedDeclaration,
          new HashSet<>()))
        // addSuperType lets a subtype declare its own property under a name a super type already uses - with the
        // same type, an overlap it only warns about (another type is refused, issue #12732). From here down, propertyName resolves to THIS subtype's
        // own, independently-declared property, not the one above being renamed or dropped: an index in this
        // branch belongs to that shadowing property, so it is not a reason to refuse the change higher up. The same
        // for a declaration OF THE SAME KIND the subtype reaches through another super type (issue #12732): it keeps
        // it whatever happens to the one above, and its index keys stay what they are, so a refused CREATE PROPERTY
        // could not even be undone. A declaration of another kind (a database written before #12732) does not count:
        // the index would be left keyed by the type of the declaration that went.
        continue;

      // A type below two of the types walked is walked once
      if (!visited.add(subType))
        continue;

      for (final TypeIndex index : subType.getAllIndexes(false))
        if (index.getPropertyNames().contains(propertyName) && !result.contains(index))
          result.add(index);

      subType.collectSubTypeIndexesOnProperty(changed, changedDeclaration, propertyName, result, visited);
    }
  }

  private static final int KEPT_SAME_KIND  = 1;
  private static final int KEPT_OTHER_KIND = 2;

  /**
   * Whether this type keeps a declaration of {@code propertyName} once {@code declaration}, the one {@code excluded} is changing, is
   * gone, and every declaration it keeps has its type and OF type ({@code false} when there is no declaration to compare with). Every
   * kept declaration has to agree, not only one: which of them the type resolves the name to depends on the order of its super types,
   * and a database written before #12732 can hold some of another kind. Each type is visited once, so a lattice of diamonds costs its
   * size.
   */
  private boolean keepsDeclarationOfTheSameKind(final String propertyName, final LocalDocumentType excluded, final Property declaration,
      final Set<LocalDocumentType> visited) {
    return declaration != null && keptDeclarationKinds(propertyName, excluded, declaration, visited) == KEPT_SAME_KIND;
  }

  /** The kinds of the declarations of {@code propertyName} the super types of this type keep without {@code excluded}, as flags. */
  private int keptDeclarationKinds(final String propertyName, final LocalDocumentType excluded, final Property declaration,
      final Set<LocalDocumentType> visited) {
    if (!visited.add(this))
      return 0;
    int kinds = 0;
    for (final LocalDocumentType superType : superTypes) {
      // the declaration that goes is passed over, not the types above its owner: what they declare is what the name resolves to
      // through that path once it is gone
      final Property declared = superType == excluded ? null : superType.properties.get(propertyName);
      if (declared != null)
        kinds |= isOfKind(declared, declaration.getType(), declaration.getOfType()) ? KEPT_SAME_KIND : KEPT_OTHER_KIND;
      else
        kinds |= superType.keptDeclarationKinds(propertyName, excluded, declaration, visited);
    }
    return kinds;
  }

  /**
   * A declaration of {@code propertyName} that a record of this type, or of a type below it, sees and that does not mean what a
   * declaration of {@code type} and {@code ofType} means, or {@code null} (issue #12732). One name with two types in a hierarchy
   * has two meanings: an index on the upper declaration is keyed by its type, and the rows of the type below are written into it
   * under keys of the other one, so lookups miss them, and two encodings that cannot be read as one another corrupt the index file.
   * <p>
   * The declarations seen are the ones of this type and of every type below it, and of every type above any of them: a super type
   * a sub type has besides this one counts too. {@code self}, the declaration being changed, is passed over. Walks the {@link
   * #subTypes} and {@link #superTypes} lists, so it runs inside a {@link #recordFileChanges} frame (issue #7672). Each type is
   * visited once per direction, so a lattice of diamonds costs its size and not its number of paths.
   */
  Property findDeclarationOfAnotherKind(final String propertyName, final Type type, final String ofType, final Property self) {
    return findDeclarationOfAnotherKindBelow(propertyName, type, ofType, self, new HashSet<>(), new HashSet<>());
  }

  private Property findDeclarationOfAnotherKindBelow(final String propertyName, final Type type, final String ofType,
      final Property self, final Set<LocalDocumentType> visitedBelow, final Set<LocalDocumentType> visitedAbove) {
    if (!visitedBelow.add(this))
      return null;

    Property found = findDeclarationOfAnotherKindAbove(propertyName, type, ofType, self, visitedAbove);
    if (found != null)
      return found;

    for (final LocalDocumentType subType : subTypes) {
      found = subType.findDeclarationOfAnotherKindBelow(propertyName, type, ofType, self, visitedBelow, visitedAbove);
      if (found != null)
        return found;
    }
    return null;
  }

  private Property findDeclarationOfAnotherKindAbove(final String propertyName, final Type type, final String ofType,
      final Property self, final Set<LocalDocumentType> visitedAbove) {
    if (!visitedAbove.add(this))
      return null;

    final Property declared = properties.get(propertyName);
    if (declared != null && declared != self && !isOfKind(declared, type, ofType))
      return declared;

    for (final LocalDocumentType superType : superTypes) {
      final Property found = superType.findDeclarationOfAnotherKindAbove(propertyName, type, ofType, self, visitedAbove);
      if (found != null)
        return found;
    }
    return null;
  }

  /**
   * Whether {@code declared} has the type {@code type} and the OF type {@code ofType}. Two OF names that are both names of a type of the
   * schema are compared by the type they resolve to, so an alias and the type's own name are one kind; the scalar OF of a LIST or a MAP
   * ({@code LIST OF STRING}) by its name.
   */
  private boolean isOfKind(final Property declared, final Type type, final String ofType) {
    if (declared.getType() != type)
      return false;
    final String declaredOfType = declared.getOfType();
    if (Objects.equals(declaredOfType, ofType))
      return true;
    if (declaredOfType == null || ofType == null)
      return false;
    // a LIST or a MAP gives a scalar name precedence over a type of that name, as LocalProperty.resolveOfType does
    if ((type == Type.LIST || type == Type.MAP) && (Type.getTypeByName(declaredOfType) != null || Type.getTypeByName(ofType) != null))
      return false;
    final LocalDocumentType declaredOf = schema.getTypeOrNull(declaredOfType);
    return declaredOf != null && declaredOf == schema.getTypeOrNull(ofType);
  }

  private static String describeKind(final Type type, final String ofType) {
    return ofType != null ? type + " OF " + ofType : type.toString();
  }

  /** The end of a refusal for {@link #findDeclarationOfAnotherKind}'s answer {@code other}. */
  static String otherKindReason(final Property other) {
    return " because type '" + ((AbstractProperty) other).owner.getName() + "' declares it as " + describeKind(other.getType(), other.getOfType())
        + " in the same type hierarchy, and one name cannot have two types there: an index on one declaration would key the records"
        + " of the other with the wrong type";
  }

  /**
   * The refusals of {@link #dropProperty}, asked by {@link #dropPropertyAndItsIndexes} before it drops anything (issue #12034): a
   * refusal of the property after the indexes were gone left the property in place and its UNIQUE index dropped. The indexes in
   * {@code droppedWithIt} are the ones dropped with the property, so they are not reasons to refuse.
   */
  private void checkPropertyCanBeDropped(final String propertyName, final Collection<TypeIndex> droppedWithIt) {
    if (this instanceof LocalTimeSeriesType tsType && tsType.isDeclaredColumn(propertyName))
      // The column stays in the type's tsColumns list whatever happens to the schema property - nothing removes an
      // entry from it - so the engine would keep storing and returning the column while the type stopped declaring
      // it. Refusing here keeps the two descriptions of a TIMESERIES type from drifting apart (issue #7567). A
      // property that is NOT a declared column is still droppable, which is how a database written before that
      // issue gets rid of the stray one it may already carry.
      throw new SchemaException("Cannot drop the property '" + propertyName + "' from type '" + name
          + "' because it is a declared TIMESERIES column: the storage engine keeps reading and writing it. Drop the "
          + "whole type to remove the column");

    final TypeIndex indexOnProperty = findIndexOnProperty(propertyName, droppedWithIt);
    if (indexOnProperty != null)
      throw new SchemaException(
          "Error on dropping property '" + propertyName + "' because used by index '" + indexOnProperty.getName() + "'");

    // Last, being the one that reads the records: the declaration shadowed by the one dropped, of a super type, is the one the records
    // of this type and of the types below it meet from now on, and they must meet it (issue #13177)
    final Property declaration = getPropertyIfExists(propertyName);
    if (declaration != null)
      requireStoredRecordsMeetDeclarationsNewlyHeld("Cannot drop the property '" + name + "." + propertyName + "'",
          findDeclarationsNewlyHeld(declaration));
  }

  /**
   * Drops a property from the type. If there is any index on the property, anywhere in the hierarchy, a
   * {@link SchemaException} is thrown and nothing changes. So is a {@code ValidationException} naming the first violating record when
   * the property shadows a property of the same name of a super type and a stored record of this type or of a type below it violates
   * the one it would be held to without it (issue #13177): every later write to that record would fail.
   * <p>
   * Every check below, and the mutation itself, runs inside the single {@link #recordFileChanges} callback, for the
   * two reasons {@link #renameProperty} spells out and this method used to violate (issue #7672). First,
   * {@link #findIndexOnProperty} walks the {@link #subTypes} list of this type and of every type below it, and those
   * lists are plain {@link ArrayList}s structurally modified by {@code linkSuperType}/{@code unlinkSuperType} - which
   * run inside {@code recordFileChanges} themselves, so only a walk that runs there too is serialised against them
   * rather than racing into a {@link java.util.ConcurrentModificationException}. Second, validating outside and
   * mutating inside would let a concurrent {@code CREATE INDEX}/{@code CREATE TYPE ... EXTENDS} land between the two,
   * so the drop would commit against a pre-create picture and leave an index naming a property the type no longer
   * declares - exactly what the descendant walk exists to prevent.
   *
   * @param propertyName Property name to remove
   *
   * @return the property dropped if found, {@code null} if the type does not declare it
   */
  @Override
  public Property dropProperty(final String propertyName) {
    checkForSchemaMutation();

    return recordFileChanges(() -> {
      checkPropertyCanBeDropped(propertyName, List.of());
      return removeProperty(propertyName);
    }, () -> -sizeOfProperty(propertyName));
  }

  /**
   * {@code DROP PROPERTY}, with the indexes on the property, as ONE schema change (issue #12034). The indexes on the property are the
   * type's own and the ones a SUBTYPE declared on the inherited property (a sub type that declares a property of the same name
   * shadows it, and its indexes are left alone): {@link #dropProperty} refuses for both.
   * <p>
   * Without {@code force} an index on the property refuses the drop with an {@link ObjectInUseException} naming every one of them.
   * With {@code force} every refusal of the property drop is asked BEFORE the first index goes, then the indexes are dropped and the
   * property removed. The collection, the checks and the drops run in a single {@link #recordFileChanges} frame, under the database
   * write lock: the walk of the {@link #subTypes} lists is serialised against {@code linkSuperType}/{@code unlinkSuperType} (issue
   * #7672), and no concurrent {@code CREATE INDEX} or {@code ALTER TYPE ... SUPERTYPE} can land between the check and the drops. A
   * refusal found after the indexes were dropped used to leave the property in place and its UNIQUE index gone, so duplicates got in.
   *
   * @param propertyName the property to drop
   * @param force        whether the indexes on the property are dropped with it instead of refusing the drop
   *
   * @return the names of the indexes dropped with the property, empty if there were none
   */
  public List<String> dropPropertyAndItsIndexes(final String propertyName, final boolean force) {
    checkForSchemaMutation();

    return recordFileChanges(() -> {
      final List<TypeIndex> indexes = new ArrayList<>(getIndexesByProperties(propertyName));
      for (final TypeIndex index : getSubTypeIndexesOnProperty(propertyName))
        if (!indexes.contains(index))
          indexes.add(index);

      final List<String> indexNames = new ArrayList<>(indexes.size());
      for (final TypeIndex index : indexes)
        indexNames.add(index.getName());

      if (!indexNames.isEmpty()) {
        if (!force)
          throw new ObjectInUseException("Property used in indexes (" + String.join(", ", indexNames)
              + "). Please drop these indexes before removing property or use FORCE parameter.");

        // everything the property drop can refuse for is asked before the first index goes
        checkPropertyCanBeDropped(propertyName, indexes);

        // One drop: the indexes go together or not at all (issue #10589). A nested frame: the save is left to this one
        schema.dropIndexes(indexNames);
      } else
        checkPropertyCanBeDropped(propertyName, List.of());

      removeProperty(propertyName);
      return indexNames;
    }, () -> -sizeOfProperty(propertyName));
  }

  /** Removes the property, once {@link #checkPropertyCanBeDropped} let it go. Runs inside a {@link #recordFileChanges} frame. */
  private Property removeProperty(final String propertyName) {
    final Property removed = properties.remove(propertyName);
    if (removed != null) {
      schema.typesChanged();
      // Keep the EXTERNAL counter consistent so hasExternalProperties() stays O(1).
      if (removed.isExternal())
        ownExternalPropertyCount.decrementAndGet();
      // Issue #6799: and the same for the default-property cache. A dropped property must stop participating in
      // default-value processing at once, or the next record create looks the name up with getPolymorphicProperty()
      // and fails with "Cannot find property '<name>' in type '<type>'". Only the in-memory view was ever wrong -
      // schema.json holds the default on the property itself, so a reload rebuilt the set correctly - which is why
      // the failure looked like it healed on restart.
      setPropertyHasDefault(propertyName, false);
    } else
      // the one way to remove a definition the load could not create (#11301)
      forgetUnrestorableProperty(propertyName);
    return removed;
  }

  /**
   * Keeps the definition of a property the schema load could not create (issue #11301), in the JSON form of
   * {@link Property#toJSON()}, so the next save writes it back instead of losing it.
   */
  void keepUnrestorableProperty(final String propertyName, final JSONObject definition) {
    final Map<String, JSONObject> updated = new HashMap<>(unrestorableProperties);
    updated.put(propertyName, definition);
    unrestorableProperties = Collections.unmodifiableMap(updated);
  }

  /**
   * Whether the schema file declares {@code propertyName} in this type although the last load could not create it, so the type
   * does not serve it: DROP PROPERTY removes the definition.
   */
  public boolean isUnrestorableProperty(final String propertyName) {
    return unrestorableProperties.containsKey(propertyName);
  }

  private void forgetUnrestorableProperty(final String propertyName) {
    if (!unrestorableProperties.containsKey(propertyName))
      return;
    final Map<String, JSONObject> updated = new HashMap<>(unrestorableProperties);
    updated.remove(propertyName);
    unrestorableProperties = updated.isEmpty() ? Map.of() : Collections.unmodifiableMap(updated);
  }

  /**
   * Renames a property in place: only this type's own record of the property's name changes ({@link #properties}
   * and, through {@link #recordFileChanges}, {@code schema.json}). See {@link Property#rename(String)} for the
   * full contract - in particular, existing documents are not touched or revisited: a value already written under
   * {@code propertyName} keeps reading back under that name, and only a write made after this call lands under
   * {@code newPropertyName} (issue #7589).
   * <p>
   * {@code name} is one of {@link AbstractProperty}'s final fields, so the rename is a swap: a new {@link
   * LocalProperty} is built under the new name with every other attribute copied across, and it replaces the old
   * one in {@link #properties}. The old {@code Property} handle is stale from this point on, the same way a
   * dropped property's handle already is.
   * <p>
   * Refused, mirroring {@link #dropProperty}, when an index stands on the property anywhere in the type hierarchy
   * - a super type's own index, or one a SUBTYPE declared on this (inherited) property, which {@link
   * #getAllIndexes(boolean)} alone would miss (it only ever walks up): the index's own definition names the
   * property by the old name, and propagating the rename into every index type/file naming scheme is out of scope
   * here - drop the index, rename, then recreate it on the new name. Also refused when the property is a declared
   * TIMESERIES column, for the same reason {@link #dropProperty} refuses one: the write path resolves those by
   * the fixed name in {@code LocalTimeSeriesType.tsColumns}, which this method does not touch. And refused when a
   * record of the type, polymorphically, would violate the constraints that move to the new name while its values
   * stay under the old one (issue #12930): a MANDATORY property of a type with records, or a NOTNULL, MIN, MAX,
   * REGEXP or declared type that a value already stored under the new name breaks, or when the property shadows a property of the
   * same name of a super type and a stored record violates the one it would be held to under the old name without it (issue #13177).
   * <p>
   * Every check above, and the mutation itself, runs inside the single {@link #recordFileChanges} callback below:
   * validating outside it and mutating inside would let two concurrent renames both validate against the
   * pre-rename state and then both apply, since only the mutation - not the read that preceded it - is serialised
   * by the database write lock {@code recordFileChanges} takes.
   *
   * @param propertyName    the property's current name
   * @param newPropertyName the name it should have from now on
   *
   * @return the renamed property, under its new name
   */
  @Override
  public Property renameProperty(final String propertyName, final String newPropertyName) {
    checkForSchemaMutation();

    return recordFileChanges(() -> {
      final LocalProperty property = (LocalProperty) properties.get(propertyName);
      if (property == null)
        throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name + "' because it does not exist");

      if (propertyName.equals(newPropertyName))
        return property;

      // only the new name: a property an earlier release let declare under a metadata name can still be renamed away (issue #14467)
      checkPropertyNameDeclarable(newPropertyName, propertyName);

      if (this instanceof LocalTimeSeriesType tsType && tsType.isDeclaredColumn(propertyName))
        throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name
            + "' because it is a declared TIMESERIES column: the storage engine keeps reading and writing it under its "
            + "declared name. Drop the whole type to change the column");

      if (properties.containsKey(newPropertyName))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName
                + "' because a property with that name already exists");

      if (getPolymorphicPropertyNames().contains(newPropertyName))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName
                + "' because it is already defined in a super type");

      // a type below that declares the new name with another type (issue #12732)
      final Property otherKind = findDeclarationOfAnotherKind(newPropertyName, property.getType(), property.getOfType(), null);
      if (otherKind != null)
        throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
            "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName + "'" + otherKindReason(
                otherKind));

      final TypeIndex indexOnProperty = findIndexOnProperty(propertyName);
      if (indexOnProperty != null)
        throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name
            + "' because it is used by index '" + indexOnProperty.getName()
            + "'. Drop the index first, rename the property, then recreate the index on the new name");

      // The values stay under the old name (#7589) while the constraints move to the new one: refused when that would leave a stored
      // record violating them, as declaring the same constraints over those records is (issue #12930). Asked of a copy whose name is
      // NOT registered in the dictionary, so a refusal here leaves nothing behind
      ExistingRecordsCheck.requireRename(schema.getDatabase(), this, propertyName, property.unregisteredCopyWithName(newPropertyName));

      // and what the declaration shadowed under the old name is the declaration the records meet from now on (issue #13177)
      requireStoredRecordsMeetDeclarationsNewlyHeld(
          "Cannot rename the property '" + name + "." + propertyName + "' to '" + newPropertyName + "'", findDeclarationsNewlyHeld(property));

      // Every refusal is asked above: the copy registers the new name in the dictionary, a commit of its own that a refusal after it
      // would leave behind, and on a Raft leader that page change quarantined the leader (issues #12958, #13092). Nothing below refuses
      final LocalProperty renamed = property.copyWithName(newPropertyName);

      properties.remove(propertyName);
      properties.put(newPropertyName, renamed);
      schema.typesChanged();
      // a declaration the values under the new name were not held to
      renamed.declared();
      if (propertiesWithDefaultDefined.get().contains(propertyName)) {
        setPropertyHasDefault(propertyName, false);
        setPropertyHasDefault(newPropertyName, true);
      }
      return renamed;
    }, () -> SchemaValueSize.of(newPropertyName) - SchemaValueSize.of(propertyName));
  }

  static final int DEFAULT_EAGER_REWRITE_BATCH_SIZE = 10_000;
  // Copies redone because a record was written between its copy and the swap of the schema
  private static final int MAX_EAGER_COPY_ATTEMPTS = 10;

  /**
   * Outcome of an eager {@code DROP PROPERTY ... SYNC [FORCE]} execution (issue #7648).
   */
  public record EagerDropResult(List<String> droppedIndexes, long recordsUpdated) {
  }

  /**
   * Outcome of an eager {@code ALTER PROPERTY ... NAME <new> SYNC} execution (issue #7648).
   *
   * @param recordsUpdated    the records whose value was moved to the new name
   * @param recordsInConflict the records another client wrote during the cleanup that hold two different values: both are kept
   */
  public record EagerRenameResult(long recordsUpdated, long recordsInConflict) {
  }

  private record EagerPropertyScope(List<LocalDocumentType> rewriteTypes, List<LocalDocumentType> excludedTypes) {
  }

  /**
   * Returns this type and every transitive subtype whose records inherit {@code propertyName} from this type without
   * declaring their own property of the same name (issue #7648). Subtypes that redeclare {@code propertyName}
   * independently (and their descendants) are skipped so eager rewrites never clobber an independent property.
   */
  public List<LocalDocumentType> collectEagerPropertyRewriteTypes(final String propertyName) {
    return collectEagerPropertyScope(propertyName).rewriteTypes();
  }

  private EagerPropertyScope collectEagerPropertyScope(final String propertyName) {
    final List<LocalDocumentType> rewriteTypes = new ArrayList<>();
    final Set<LocalDocumentType> rewriteSet = Collections.newSetFromMap(new IdentityHashMap<>());
    final Deque<LocalDocumentType> toVisit = new ArrayDeque<>();
    toVisit.add(this);
    while (!toVisit.isEmpty()) {
      final LocalDocumentType current = toVisit.removeFirst();
      if (!rewriteSet.add(current))
        continue;
      if (current != this && current.existsProperty(propertyName)) {
        rewriteSet.remove(current);
        continue;
      }
      rewriteTypes.add(current);
      toVisit.addAll(current.subTypes);
    }

    final List<LocalDocumentType> excludedTypes = new ArrayList<>();
    final Set<LocalDocumentType> seenAll = Collections.newSetFromMap(new IdentityHashMap<>());
    toVisit.add(this);
    seenAll.add(this);
    while (!toVisit.isEmpty()) {
      final LocalDocumentType current = toVisit.removeFirst();
      if (!rewriteSet.contains(current))
        excludedTypes.add(current);
      for (final LocalDocumentType sub : current.subTypes)
        if (seenAll.add(sub))
          toVisit.add(sub);
    }
    return new EagerPropertyScope(rewriteTypes, excludedTypes);
  }

  private LocalProperty validateRenamePreconditions(final String propertyName, final String newPropertyName) {
    final LocalProperty property = (LocalProperty) properties.get(propertyName);
    if (property == null)
      throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name + "' because it does not exist");

    checkPropertyNameDeclarable(newPropertyName, propertyName);

    if (this instanceof LocalTimeSeriesType tsType && tsType.isDeclaredColumn(propertyName))
      throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name
          + "' because it is a declared TIMESERIES column: the storage engine keeps reading and writing it under its "
          + "declared name. Drop the whole type to change the column");

    if (properties.containsKey(newPropertyName))
      throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
          "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName
              + "' because a property with that name already exists");

    if (getPolymorphicPropertyNames().contains(newPropertyName))
      throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
          "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName
              + "' because it is already defined in a super type");

    final Property otherKind = findDeclarationOfAnotherKind(newPropertyName, property.getType(), property.getOfType(), null);
    if (otherKind != null)
      throw new AlreadyExistsException(AlreadyExistsException.Kind.PROPERTY,
          "Cannot rename the property '" + propertyName + "' in type '" + name + "' to '" + newPropertyName + "'" + otherKindReason(
              otherKind));

    final TypeIndex indexOnProperty = findIndexOnProperty(propertyName);
    if (indexOnProperty != null)
      throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name
          + "' because it is used by index '" + indexOnProperty.getName()
          + "'. Drop the index first, rename the property, then recreate the index on the new name");

    return property;
  }

  private static void requireNoActiveTransaction(final Database db, final String operation) {
    if (db.isTransactionActive())
      throw new CommandExecutionException("Cannot execute " + operation
          + " inside an active transaction: commit or roll back the current transaction first");
  }

  /**
   * Eagerly renames {@code propertyName} to {@code newPropertyName} in the schema AND rewrites every existing record
   * of this type (and inheriting subtypes) so stored fields move from {@code propertyName} to {@code newPropertyName}
   * (issue #7648).
   * <ol>
   *   <li>Pre-flight: refuses active caller transactions, checks schema/index preconditions, validates every target and
   *       excluded subtype against the post-rename constraints, and refuses a record that already holds a different value under
   *       the new name. Nothing is changed.</li>
   *   <li>Copy: copies the value to the new name in batches, leaving the old one. A failure or a listener veto leaves the
   *       schema untouched, and the same statement can be run again.</li>
   *   <li>Schema swap, under the schema write lock, where no transaction commits: the records are read once more, and the property
   *       is renamed only if each of them holds the value under both names. A record written since its copy sends the operation back to
   *       the copy.</li>
   *   <li>Cleanup: removes the old field in batches, from a record whose two values are equal. A value written under the old name only
   *       (by a transaction open during the swap) is moved. Two different values mean another client wrote one of them after
   *       the swap: both are kept, and the record is counted in {@link EagerRenameResult#recordsInConflict()}. After a failure here the
   *       schema is already renamed: the same statement finishes the cleanup, see {@link #resumePropertyRename}.</li>
   * </ol>
   * The cost is up to five reads of the records (two in the pre-flight, one each for the copy, the swap and the cleanup) and two writes of
   * each record holding the property. The commits of other transactions wait during the read of the swap.
   *
   * @param db the database handle through which data rewrites commit
   */
  public EagerRenameResult renamePropertyEager(final Database db, final String propertyName, final String newPropertyName) {
    return renamePropertyEager(db, propertyName, newPropertyName, DEFAULT_EAGER_REWRITE_BATCH_SIZE);
  }

  EagerRenameResult renamePropertyEager(final Database db, final String propertyName, final String newPropertyName,
      final int batchSize) {
    checkForSchemaMutation();
    final String operation = eagerRenameOperation(propertyName, newPropertyName);
    requireNoActiveTransaction(db, operation);

    if (propertyName.equals(newPropertyName)) {
      if (properties.get(propertyName) == null)
        throw new SchemaException("Cannot rename the property '" + propertyName + "' in type '" + name + "' because it does not exist");
      return new EagerRenameResult(0L, 0L);
    }

    final LocalProperty preflightProperty = validateRenamePreconditions(propertyName, newPropertyName);
    final EagerPropertyScope scope = collectEagerPropertyScope(propertyName);
    final Property renamed = preflightProperty.unregisteredCopyWithName(newPropertyName);
    ExistingRecordsCheck.requireEagerRename(db, this, scope.rewriteTypes(), scope.excludedTypes(), propertyName, renamed);
    final Document taken = findRecord(db, scope.rewriteTypes(),
        doc -> doc.has(propertyName) && doc.has(newPropertyName) && !holdsCopy(doc, propertyName, newPropertyName));
    if (taken != null)
      throw new SchemaException("Cannot execute " + operation + ": record " + taken.getIdentity() + " already holds a different value under '"
          + newPropertyName + "', which the rename would overwrite. Remove one of the two values first");

    final Set<String> bothNames = Set.of(propertyName, newPropertyName);
    final Predicate<Document> notCopied = doc -> doc.has(propertyName) && !holdsCopy(doc, propertyName, newPropertyName);
    final Predicate<Document> copied = doc -> holdsCopy(doc, propertyName, newPropertyName);

    for (int attempt = 1; ; attempt++) {
      rewriteRecordsInBatches(db, scope.rewriteTypes(), operation, batchSize, notCopied, doc -> {
        final MutableDocument mutable = doc.modify();
        mutable.set(newPropertyName, doc.get(propertyName));
        return mutable;
      }, copied, Set.of(), bothNames);

      if (swapPropertyName(db, propertyName, newPropertyName, notCopied))
        break;
      if (attempt == MAX_EAGER_COPY_ATTEMPTS)
        throw new CommandExecutionException("Cannot complete " + operation + ": other clients kept writing the property during " + attempt
            + " attempts. Nothing was renamed: run the statement again when the type is written less");
    }

    return cleanUpRenamedProperty(db, scope.rewriteTypes(), propertyName, newPropertyName, operation, batchSize, true);
  }

  /**
   * Finishes the cleanup of an eager rename that failed after its schema swap: removes {@code propertyName} from the records holding the
   * same value under {@code newPropertyName}, and from no other. Does nothing when this type does not look like one renamed that way.
   */
  public EagerRenameResult resumePropertyRename(final Database db, final String propertyName, final String newPropertyName) {
    checkForSchemaMutation();
    final String operation = eagerRenameOperation(propertyName, newPropertyName);
    requireNoActiveTransaction(db, operation);
    if (existsProperty(propertyName) || !properties.containsKey(newPropertyName))
      return new EagerRenameResult(0L, 0L);
    final List<LocalDocumentType> types = collectEagerPropertyRewriteTypes(propertyName);
    for (final LocalDocumentType type : types)
      if (type.getPolymorphicPropertyNames().contains(propertyName))
        // a declaration elsewhere in the hierarchy owns the values under the old name
        return new EagerRenameResult(0L, 0L);
    return cleanUpRenamedProperty(db, types, propertyName, newPropertyName, operation,
        DEFAULT_EAGER_REWRITE_BATCH_SIZE, false);
  }

  private String eagerRenameOperation(final String propertyName, final String newPropertyName) {
    return "ALTER PROPERTY " + name + "." + propertyName + " NAME " + newPropertyName + " SYNC";
  }

  /** Renames the property in the schema, unless a record is {@code notCopied}: then it changes nothing and returns false. */
  private boolean swapPropertyName(final Database db, final String propertyName, final String newPropertyName,
      final Predicate<Document> notCopied) {
    return recordFileChanges(() -> {
      // asked again under the schema write lock: what the pre-flight saw can have changed since
      final LocalProperty property = validateRenamePreconditions(propertyName, newPropertyName);
      final EagerPropertyScope scope = collectEagerPropertyScope(propertyName);
      if (findRecord(db, scope.rewriteTypes(), notCopied) != null)
        return false;
      ExistingRecordsCheck.requireEagerRename(db, this, scope.rewriteTypes(), scope.excludedTypes(), propertyName,
          property.unregisteredCopyWithName(newPropertyName));

      final LocalProperty copy = property.copyWithName(newPropertyName);
      properties.remove(propertyName);
      properties.put(newPropertyName, copy);
      schema.typesChanged();
      copy.declared();
      if (propertiesWithDefaultDefined.get().contains(propertyName)) {
        setPropertyHasDefault(propertyName, false);
        setPropertyHasDefault(newPropertyName, true);
      }
      return true;
    }, () -> SchemaValueSize.of(newPropertyName) - SchemaValueSize.of(propertyName));
  }

  private EagerRenameResult cleanUpRenamedProperty(final Database db, final List<LocalDocumentType> types, final String propertyName,
      final String newPropertyName, final String operation, final int batchSize, final boolean moveUncopied) {
    final RewriteResult result = rewriteRecordsInBatches(db, types, operation, batchSize, doc -> doc.has(propertyName), doc -> {
      final boolean uncopied = moveUncopied && !doc.has(newPropertyName);
      if (!uncopied && !holdsCopy(doc, propertyName, newPropertyName))
        return null;
      final MutableDocument mutable = doc.modify();
      if (uncopied)
        mutable.set(newPropertyName, doc.get(propertyName));
      mutable.remove(propertyName);
      return mutable;
    }, doc -> !doc.has(propertyName) && doc.has(newPropertyName), Set.of(), Set.of(propertyName, newPropertyName));
    return new EagerRenameResult(result.updated(), result.skipped());
  }

  private static boolean holdsCopy(final Document doc, final String propertyName, final String newPropertyName) {
    return doc.has(propertyName) && doc.has(newPropertyName) && DocumentValidator.sameReadonlyValue(doc.get(propertyName),
        doc.get(newPropertyName));
  }

  private static Document findRecord(final Database db, final List<LocalDocumentType> types, final Predicate<Document> filter) {
    for (final LocalDocumentType type : types)
      for (final Bucket bucket : type.getBuckets(false)) {
        final Iterator<Record> it = db.iterateBucket(bucket.getName());
        while (it.hasNext())
          if (it.next() instanceof Document doc && filter.test(doc))
            return doc;
      }
    return null;
  }

  /**
   * Eagerly removes stored values of {@code propertyName} from existing records of this type (and inheriting
   * subtypes) before atomically dropping its indexes (when {@code force} is true) and schema definition
   * (issue #7648).
   * <p>
   * Rewriting records before dropping the schema ensures that any failure or listener veto mid-rewrite leaves the
   * schema property and its indexes intact, so re-running the same {@code DROP PROPERTY ... SYNC [FORCE]} statement
   * safely finishes the remaining records and then drops the property.
   * <p>
   * The cost is one read of the records and one write of each record holding the property. A record another client writes the property to
   * behind the rewrite keeps the value, as every record does after a {@code DROP PROPERTY} without {@code SYNC}.
   */
  public EagerDropResult dropPropertyEager(final Database db, final String propertyName, final boolean force) {
    return dropPropertyEager(db, propertyName, force, DEFAULT_EAGER_REWRITE_BATCH_SIZE);
  }

  EagerDropResult dropPropertyEager(final Database db, final String propertyName, final boolean force, final int batchSize) {
    checkForSchemaMutation();
    final String operation = "DROP PROPERTY " + name + "." + propertyName + " SYNC";
    requireNoActiveTransaction(db, operation);

    if (this instanceof LocalTimeSeriesType tsType && tsType.isDeclaredColumn(propertyName))
      throw new SchemaException("Cannot drop the property '" + propertyName + "' from type '" + name
          + "' because it is a declared TIMESERIES column: the storage engine keeps reading and writing it. Drop the "
          + "whole type to remove the column");

    final List<TypeIndex> indexes = new ArrayList<>(getIndexesByProperties(propertyName));
    for (final TypeIndex index : getSubTypeIndexesOnProperty(propertyName))
      if (!indexes.contains(index))
        indexes.add(index);

    if (!indexes.isEmpty() && !force) {
      final List<String> indexNames = new ArrayList<>(indexes.size());
      for (final TypeIndex index : indexes)
        indexNames.add(index.getName());
      throw new ObjectInUseException("Property used in indexes (" + String.join(", ", indexNames)
          + "). Please drop these indexes before removing property or use FORCE parameter.");
    }

    final TypeIndex remainingIndex = findIndexOnProperty(propertyName, force ? indexes : List.of());
    if (remainingIndex != null)
      throw new SchemaException(
          "Error on dropping property '" + propertyName + "' because used by index '" + remainingIndex.getName() + "'");

    final List<LocalDocumentType> rewriteTypes = collectEagerPropertyRewriteTypes(propertyName);
    ExistingRecordsCheck.requireEagerDrop(this, rewriteTypes, propertyName);

    // Rewrite records FIRST so any mid-rewrite failure leaves schema + indexes intact and re-runnable.
    final Set<String> dropped = Set.of(propertyName);
    final long updated = rewriteRecordsInBatches(db, rewriteTypes, operation, batchSize, doc -> doc.has(propertyName), doc -> {
      final MutableDocument mutable = doc.modify();
      mutable.remove(propertyName);
      return mutable;
    }, doc -> !doc.has(propertyName), dropped, dropped).updated();

    final List<String> droppedIndexes = dropPropertyAndItsIndexes(propertyName, force);
    return new EagerDropResult(droppedIndexes, updated);
  }

  private record RewriteResult(long updated, long skipped) {
  }

  /**
   * Rewrites the records {@code filter} selects, each batch in a transaction of its own that reads them again, so that it is retried when
   * another client wrote one of them.
   *
   * @param mutator  the record to save, or null to leave it as it is (counted as skipped)
   * @param expected what the saved record has to satisfy, asked after the event listeners ran: they can change it
   */
  private RewriteResult rewriteRecordsInBatches(final Database db, final List<LocalDocumentType> types, final String operation,
      final int batchSize, final Predicate<Document> filter, final Function<Document, MutableDocument> mutator,
      final Predicate<Document> expected, final Set<String> deferExistenceOf, final Set<String> deferReadonlyOf) {
    final long[] totals = new long[2];
    final List<RID> batch = new ArrayList<>();
    for (final LocalDocumentType type : types)
      for (final Bucket bucket : type.getBuckets(false)) {
        final Iterator<Record> it = db.iterateBucket(bucket.getName());
        while (it.hasNext())
          if (it.next() instanceof Document doc && filter.test(doc)) {
            batch.add(doc.getIdentity());
            if (batch.size() == batchSize)
              rewriteBatch(db, batch, operation, filter, mutator, expected, deferExistenceOf, deferReadonlyOf, totals);
          }
      }
    rewriteBatch(db, batch, operation, filter, mutator, expected, deferExistenceOf, deferReadonlyOf, totals);
    return new RewriteResult(totals[0], totals[1]);
  }

  private static void rewriteBatch(final Database db, final List<RID> batch, final String operation, final Predicate<Document> filter,
      final Function<Document, MutableDocument> mutator, final Predicate<Document> expected, final Set<String> deferExistenceOf,
      final Set<String> deferReadonlyOf, final long[] totals) {
    if (batch.isEmpty())
      return;
    final long[] counts = new long[2];
    db.transaction(() -> {
      // a retry counts again
      Arrays.fill(counts, 0L);
      for (final RID rid : batch) {
        final Document doc;
        try {
          doc = db.lookupByRID(rid, true).asDocument();
        } catch (final RecordNotFoundException e) {
          // deleted by another client since the scan
          continue;
        }
        if (!filter.test(doc))
          continue;
        final MutableDocument mutable = mutator.apply(doc);
        if (mutable == null) {
          ++counts[1];
          continue;
        }
        try (final DocumentValidator.ExistenceDeferral ignoredExistence = DocumentValidator.deferExistenceChecks(mutable,
            deferExistenceOf);
            final DocumentValidator.ReadonlyDeferral ignoredReadonly = DocumentValidator.deferReadonlyChecks(mutable, deferReadonlyOf)) {
          if (!mutable.saveReportingVeto())
            throw new CommandExecutionException(
                "Cannot complete " + operation + ": record update for " + rid + " was vetoed by a record event listener");
        }
        if (!expected.test(mutable))
          throw new CommandExecutionException(
              "Cannot complete " + operation + ": a record event listener changed the property back on record " + rid);
        ++counts[0];
      }
    }, false);
    totals[0] += counts[0];
    totals[1] += counts[1];
    batch.clear();
  }

  /**
   * The single point of maintenance for {@link #propertiesWithDefaultDefined}. Every mutation that can change whether
   * an own property declares a DEFAULT routes here: {@link LocalProperty#setDefaultValue} when one is set, changed or
   * cleared, and {@link #dropProperty} when the property itself goes away.
   * <p>
   * Copy-on-write: the set is published as an immutable snapshot, never mutated in place, so the lock-free readers on
   * the record-create path always see one consistent version of it. The membership check up front keeps the common
   * case (a type with no defaults at all, or a re-set that does not change membership) allocation-free.
   */
  void setPropertyHasDefault(final String propertyName, final boolean hasDefault) {
    // The common case - a re-set that does not change membership, or a type with no defaults at all - reads the
    // reference once and neither allocates nor writes. Deliberately a duplicate of the check inside updateAndGet
    // below, not a substitute for it: this one skips the closure and the copy, that one re-decides against whatever
    // the CAS actually saw. Removing either is a regression - one in allocation, the other in correctness.
    if (hasDefault == propertiesWithDefaultDefined.get().contains(propertyName))
      return;

    propertiesWithDefaultDefined.updateAndGet(current -> {
      if (hasDefault == current.contains(propertyName))
        return current;

      final Set<String> updated = new HashSet<>(current);
      if (hasDefault)
        updated.add(propertyName);
      else
        updated.remove(propertyName);

      return updated.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(updated);
    });
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String... propertyNames) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).create();
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize).create();
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final Index.BuildIndexCallback callback) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withCallback(callback).create();
  }

  @Override
  public TypeIndex createTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, final Index.BuildIndexCallback callback) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withNullStrategy(nullStrategy).withCallback(callback).create();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String... propertyNames) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withIgnoreIfExists(true).create();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withIgnoreIfExists(true).create();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final Index.BuildIndexCallback callback) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withCallback(callback).withIgnoreIfExists(true).create();
  }

  @Override
  public TypeIndex getOrCreateTypeIndex(final Schema.INDEX_TYPE indexType, final boolean unique, final String[] propertyNames,
      final int pageSize, final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy, final Index.BuildIndexCallback callback) {
    return schema.buildTypeIndex(name, propertyNames).withType(indexType).withUnique(unique).withPageSize(pageSize)
        .withNullStrategy(nullStrategy).withCallback(callback).withIgnoreIfExists(true).create();
  }

  /**
   * The type's own buckets plus the paired {@code <bucket>_ext} buckets holding the values of its EXTERNAL properties
   * (issue #9637). Both the per-file permission map ({@link LocalSchema#getInvolvedTypeByBucketId(int)}) and the explicit
   * type lock are built from this list: leaving the paired buckets out made every access to them default-allow and every
   * explicitly-locked write of an EXTERNAL value fail the commit-time lock coverage check.
   */
  @Override
  public List<Bucket> getInvolvedBuckets() {
    if (externalBucketIdByPrimaryBucketId.isEmpty())
      return getBuckets(false);

    final List<Bucket> result = new ArrayList<>(buckets.size() + externalBucketIdByPrimaryBucketId.size());
    result.addAll(buckets);
    for (final Integer externalBucketId : externalBucketIdByPrimaryBucketId.values()) {
      final Bucket external = schema.getBucketByIdIfExists(externalBucketId);
      if (external != null)
        result.add(external);
    }
    return result;
  }

  /**
   * {@link #getInvolvedBuckets()} under the bucket ownership {@code ownedByAType} answers, for the rebuild of the per-file maps
   * that is computing it: a bucket a type involves by naming convention is involved only while no type owns it.
   */
  List<Bucket> getInvolvedBuckets(final IntPredicate ownedByAType) {
    // A plain type involves no bucket by naming convention, so the ownership changes nothing here: LocalVertexType's stripe pool
    // is what reads it
    return getInvolvedBuckets();
  }

  @Override
  public List<Bucket> getBuckets(final boolean polymorphic) {
    return polymorphic ? cachedPolymorphicBuckets : buckets;
  }

  @Override
  public List<Integer> getBucketIds(final boolean polymorphic) {
    return polymorphic ? cachedPolymorphicBucketIds : bucketIds;
  }

  @Override
  public DocumentType addBucket(final Bucket bucket) {
    checkForSchemaMutation();
    LinkedCommit.checkNotPendingType(schema.getDatabase(), name);
    recordFileChanges(() -> {
      addBucketInternal(bucket);
      return null;
    }, () -> SchemaDocumentSize.PROPERTY_SIZE + 3L * SchemaValueSize.of(bucket.getName()) + sizeOfIndexesOn(this, 1));
    return this;
  }

  @Override
  public DocumentType removeBucket(final Bucket bucket) {
    checkForSchemaMutation();
    LinkedCommit.checkNotPendingTypeInUse(schema.getDatabase(), name);
    // A BUCKET OF NO TYPE IS GOVERNED BY NO TYPE'S PERMISSIONS: DETACHING ONE THAT HOLDS RECORDS MUST NOT OPEN THEM. A DROP OF
    // THE TYPE DETACHES ITS BUCKETS TO DROP THEM, RECORDS AND ALL, SO IT OPENS NOTHING
    recordFileChanges(() -> {
      // DECIDED UNDER THE WRITE LOCK, WITH THE DETACHMENT, AND ONLY THE DROP OF THIS VERY TYPE IS EXEMPT: asked before the lock, the
      // drop of an unrelated type on another thread exempted the check, and a view could be registered in between
      if (buckets.contains(bucket) && !schema.isTypeBeingDropped(name)) {
        // THE ROWS OF A BACKING TYPE'S BUCKET WOULD LEAVE THE VIEW OR THE AGGREGATE AS A TRUNCATE TAKES THEM (issue #11020)
        schema.checkBackingTypeWrite(name, "remove a bucket from");
        schema.checkBucketDetachKeepsAccess(bucket, name);
      }
      removeBucketInternal(bucket);
      return null;
    });
    return this;
  }

  @Override
  public Bucket getBucketIdByRecord(final Document record, final boolean async) {
    if (buckets.isEmpty())
      // #8187: SAY HOW TO GET OUT OF IT - A TYPE LEFT BEHIND BY #8169 IS REMOVED WITH DROP TYPE
      throw new SchemaException("Cannot retrieve a bucket for type '" + name
          + "' because there are no buckets associated. Add one with ALTER TYPE `" + name
          + "` BUCKET +<bucket>, or remove the type with DROP TYPE `" + name + "` if it should not exist");
    return buckets.get(bucketSelectionStrategy.getBucketIdByRecord(record, async));
  }

  @Override
  public int getBucketIndexByKeys(final List<String> propertyNames, final Object[] keys, final boolean async) {
    // No bucket holds no record, so there is no bucket to prune to: -1 lets the caller read all of them, that is none. A refusal
    // here failed every polymorphic lookup through a parent (an insert into the parent, its partition pruned query) as soon as
    // one sub type had no bucket left (#14177).
    if (buckets.isEmpty())
      return -1;
    // A stale partition mapping cannot tell: some records sit outside the bucket their keys hash to now. The type's own
    // callers check the flag first, but a SUB type reached by the polymorphic lookup of its parent (the parent's index, the
    // planner's partition pruning) is only asked here, and pruning it to the hashed bucket missed its stale records (#14177).
    if (needsRepartition.get()) {
      warnIfNeedsRepartition();
      return -1;
    }
    return bucketSelectionStrategy.getBucketIdByKeys(propertyNames, keys, async);
  }

  @Override
  public BucketSelectionStrategy getBucketSelectionStrategy() {
    return bucketSelectionStrategy;
  }

  /**
   * Returns {@code true} when this type's partition mapping is stale - i.e. some existing records
   * may not be in the bucket their current partition strategy would route them to. Set by schema
   * mutations that change the partitioning surface (bucket add/drop on a partitioned type, or a
   * strategy change between partitioned shapes on a populated type) and cleared by a successful
   * {@code REBUILD TYPE &lt;name&gt; WITH repartition = true}. The query planner reads this flag
   * before applying the partition-pruning rule: when {@code true} the rule does not fire and the
   * query fans out across every bucket, staying correct at the cost of losing the optimisation
   * until a rebuild runs.
   */
  @Override
  public boolean isNeedsRepartition() {
    return needsRepartition.get();
  }

  /**
   * Sets the {@code needsRepartition} flag. Intended to be called from schema-mutation paths and
   * from the rebuild command. Public so tests and the rebuild executor can manipulate it; not part
   * of the public {@link com.arcadedb.schema.DocumentType} interface so user-level SQL can't reach
   * it directly. Persisted to {@code schema.json} only when {@code true}.
   * <p>
   * When the value transitions it is flipped inside a schema recording session, which saves {@code schema.json} so the
   * change survives a restart and, under HA, ships it to the followers (issue #9747). During schema load the session is
   * a plain call, so this is safe to call regardless of the load state.
   *
   * @return {@code true} when this call flipped the value
   */
  public boolean setNeedsRepartition(final boolean needsRepartition) {
    // A value already at the target is not a schema change and opens no session. Two callers racing past this check
    // both open one; the CAS inside lets only one of them flip the flag.
    if (this.needsRepartition.get() == needsRepartition)
      return false;
    // Flipped inside a schema recording session rather than followed by a bare saveConfiguration(): under HA only the
    // session ships the schema, so a REBUILD TYPE that cleared the flag on the leader left every follower declining to
    // prune the type's queries (issue #9747). Nested in the frame of a bucket add or drop, the outermost frame saves.
    return schema.<Boolean>recordFileChanges(() -> this.needsRepartition.compareAndSet(!needsRepartition, needsRepartition));
  }

  /**
   * Called where the mapping of the records to the buckets changes, under the schema's write lock. The transactions still open that
   * created records of this type cannot be seen from here: each of them compares this at its commit (issue #16118).
   */
  private void partitioningChanged() {
    partitioningChangeSequence = ((DatabaseInternal) schema.getDatabase()).getTransactionManager().partitioningChanged();
  }

  /** The sequence of the last change of the partitioning of this type, see {@code TransactionManager#partitioningChanged()}. */
  public long getPartitioningChangeSequence() {
    return partitioningChangeSequence;
  }

  /**
   * Whether the record {@code rid}, created by the transaction of the calling thread, is where the partitioning of this type puts it
   * now: always for a type that is not partitioned.
   *
   * @param queued the update of the record the commit is going to write, null when there is none: the record is then read from the pages
   *               of the transaction, as the commit leaves it, and not from an object that can hold values never saved. No permission is
   *               asked, because the record is given to nobody: who creates a record may not read it
   */
  public boolean isInItsBucket(final RID rid, final Document queued) {
    if (!(bucketSelectionStrategy instanceof PartitionedBucketSelectionStrategy))
      return true;
    if (!bucketIds.contains(rid.getBucketId()))
      return false;

    final boolean[] inItsBucket = new boolean[1];
    final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
    IndexMaintenanceReads.runWithoutPermissions(database, () -> {
      final Document record = queued != null ? queued : IndexBuildCallerChanges.readDocument(database, null, rid);
      // The bucket can have moved here from another type, whose record this strategy knows nothing of
      inItsBucket[0] = record == null || equals(record.getType()) && getBucketIdByRecord(record, false).getFileId() == rid.getBucketId();
    });
    return inItsBucket[0];
  }

  /**
   * Asked by a commit that has a misplaced record, under the database read lock: it can go on while {@code needsRepartition} is raised,
   * because no lookup is pruned, but not while a repartition runs, which lowers the flag at its end and can have passed the bucket
   * already (issue #16118). One that is let through calls {@link #misplacedCommitEnded()} when its transaction ends.
   */
  public boolean admitMisplacedCommit() {
    if (!needsRepartition.get() || repartitionsRunning.get() > 0)
      return false;
    misplacedCommits.incrementAndGet();
    return true;
  }

  public void misplacedCommitEnded() {
    misplacedCommits.decrementAndGet();
  }

  /**
   * Starts a repartition of the records of this type. From here to {@link #endRepartition} no transaction commits a misplaced record,
   * and the commits {@link #admitMisplacedCommit() let through} before are over when this returns: the scan that follows finds their
   * records (issue #16118). To call outside a transaction.
   *
   * @return what {@link #completeRepartition} takes
   */
  public long beginRepartition() {
    // Under the write lock, so a commit is either let through before, and counted, or finds the repartition running
    final long sequence = ((DatabaseInternal) schema.getDatabase()).executeInWriteLock(() -> {
      repartitionsRunning.incrementAndGet();
      return partitioningChangeSequence;
    });
    try {
      // Not under the lock: the commit of an HA leader goes on without it, and takes it again to end
      final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MISPLACED_COMMITS_TIMEOUT_MS);
      while (misplacedCommits.get() > 0) {
        if (System.nanoTime() - deadline >= 0)
          throw new NeedRetryException("Cannot repartition type '" + name + "': " + misplacedCommits.get()
              + " transaction(s) that wrote to it are still being committed. Please retry");
        Thread.sleep(1);
      }
      return sequence;
    } catch (final InterruptedException e) {
      repartitionsRunning.decrementAndGet();
      Thread.currentThread().interrupt();
      throw new SchemaException("Interrupted while starting the repartition of type '" + name + "'", e);
    } catch (final RuntimeException | Error e) {
      repartitionsRunning.decrementAndGet();
      throw e;
    }
  }

  /**
   * Lowers {@code needsRepartition} once the repartition moved every record it found to its bucket, unless the partitioning changed
   * again since {@link #beginRepartition()} returned {@code sequence}: the records moved before that change are misplaced again.
   */
  public void completeRepartition(final long sequence) {
    if (needsRepartition.get())
      schema.<Boolean>recordFileChanges(
          () -> partitioningChangeSequence == sequence && needsRepartition.compareAndSet(true, false));
  }

  /** Ends what {@link #beginRepartition()} started, whatever its outcome. */
  public void endRepartition() {
    repartitionsRunning.decrementAndGet();
  }

  /**
   * Throttled because the planner calls this on every prunable query against a stale type;
   * without throttling a single workload can produce thousands of duplicate WARNING lines/sec.
   */
  public void warnIfNeedsRepartition() {
    if (!needsRepartition.get())
      return;
    final long now = System.currentTimeMillis();
    final long last = lastRepartitionWarnMs.get();
    if (now - last <= REPARTITION_WARN_INTERVAL_MS)
      return;
    if (!lastRepartitionWarnMs.compareAndSet(last, now))
      return;
    LogManager.instance().log(this, Level.WARNING,
        """
        Type '%s' has needsRepartition=true; partition-aware bucket pruning is disabled until \
        `REBUILD TYPE %s WITH repartition = true` runs. Queries continue to return correct \
        results but fan out across all %d buckets.""",
        null, name, name, buckets.size());
  }

  // Package-private accessors for the throttle timestamp used by the schema tests to pin the
  // throttle-window contract without sleeping or scraping log output.
  long lastRepartitionWarnMsForTesting() {
    return lastRepartitionWarnMs.get();
  }

  void setLastRepartitionWarnMsForTesting(final long value) {
    lastRepartitionWarnMs.set(value);
  }

  /**
   * Persists the strategy (issue #5637) by assigning it inside one schema recording session, which saves
   * {@code schema.json} and, under HA, ships it to the followers. The bare save this method used to end with rewrote the
   * leader's file only, so a partitioned type stayed round-robin on every follower, and on the node that became leader
   * after a failover (issue #9747). While the schema is read back the value assigned is the one just read, and nothing
   * is saved.
   * <p>
   * The session saves even when the strategy is unchanged, on purpose: re-issuing the same
   * {@code ALTER TYPE ... BucketSelectionStrategy} is the operator's way of forcing the in-memory strategy back onto
   * disk after a save that failed (saveConfiguration() logs an IOException and returns), and a skip-if-unchanged guard
   * would turn that repair into a silent no-op.
   */
  @Override
  public DocumentType setBucketSelectionStrategy(final BucketSelectionStrategy selectionStrategy) {
    checkForSchemaMutation();
    if (schema.isReadingFromFile())
      return applyBucketSelectionStrategy(selectionStrategy);
    return recordFileChanges(() -> applyBucketSelectionStrategy(selectionStrategy));
  }

  /**
   * Assigns the strategy without saving: the caller is either inside a {@link LocalSchema#recordFileChanges} block, which
   * saves the schema when it completes, or the schema load.
   */
  private DocumentType applyBucketSelectionStrategy(final BucketSelectionStrategy selectionStrategy) {
    // Bind and vet the strategy BEFORE publishing it (issue #7119). The field is read lock-free by
    // getBucketIdByRecord/getBucketIndexByKeys, so assigning first would let a concurrent insert reach a strategy
    // whose bucket count is still 0 (ThreadBucketSelectionStrategy divides by it) or whose type is still null
    // (PartitionedBucketSelectionStrategy dereferences it). Binding only reads the bucket lists, never this field,
    // so nothing here needs the assignment to have happened - and a refusal from the suitability check now leaves
    // the field untouched instead of needing a rollback. Binding itself no longer validates anything (see
    // PartitionedBucketSelectionStrategy.setType); every refusal comes out of the suitability check, which is also
    // what makes the reaction depend on how we got here.
    selectionStrategy.setType(this);
    if (selectionStrategy instanceof PartitionedBucketSelectionStrategy partitioned)
      reportPartitionSuitability(partitioned,
          schema.isReadingFromFile() ? PartitionReport.RELOAD : PartitionReport.ASSIGNMENT);
    final BucketSelectionStrategy previous = this.bucketSelectionStrategy;
    this.bucketSelectionStrategy = selectionStrategy;
    // Strategy-change flag flip (issue #4087). Switching the bucket-selection strategy on a
    // populated type can leave existing records in buckets that no longer match the new
    // strategy's hash. Two cases set the flag:
    //   - non-partitioned -> partitioned: every existing record was placed by the old strategy
    //     (round-robin / thread) without regard for the partition hash.
    //   - partitioned -> partitioned with a different property set: the modulus is the same but
    //     the hashed input differs, so most records will be in the wrong bucket.
    // Skipped when the type has zero records (the partition mapping is trivially correct over
    // an empty set). Also skipped when the new strategy is non-partitioned: round-robin and
    // thread don't have a modulus invariant the planner can prune by, so no rebuild is needed.
    // <p>
    // Skipped during schema load: the persisted needsRepartition value gets re-applied by
    // LocalSchema right after this call, and {@code hasAnyRecord()} would walk every bucket
    // and call {@code count()} (per-bucket I/O) producing a value that's about to be
    // overwritten anyway.
    if (selectionStrategy instanceof PartitionedBucketSelectionStrategy newPartitioned
        && partitionShapeChanged(previous, newPartitioned)) {
      // Also on a load: a schema read again replaces the types under the transactions still open
      partitioningChanged();
      if (!schema.isReadingFromFile() && hasAnyRecord())
        // The typed setter, so the flag moves the same way at every site that mutates it. Nested in the enclosing
        // recording session, which saves it with the strategy.
        setNeedsRepartition(true);
    }

    return this;
  }

  /**
   * How the caller wants a partition diagnosis reacted to. The diagnosis itself is identical in all three cases -
   * {@link PartitionedBucketSelectionStrategy#checkSuitability()} is the single source - and only the reaction moves.
   */
  private enum PartitionReport {
    /**
     * The user is choosing the strategy right now. A blocker is refused outright and warnings are advice worth one
     * line at the moment the shape is chosen.
     */
    ASSIGNMENT,
    /**
     * The strategy is being read back out of {@code schema.json}. A refusal here would turn a slow database into an
     * unopenable one, so a blocker is only logged; warnings are suppressed, because they describe a schema that was
     * accepted and is working as designed and would otherwise put a WARNING on every startup, forever - the kind of
     * line operators learn to filter out, taking the blockers with it.
     */
    RELOAD,
    /**
     * A later schema change (an index created on an already-partitioned type) has just re-decided the answer
     * (issue #5637). Everything is reported and nothing is refused: the index is what the user asked for and it is
     * useful, whereas at assignment time the strategy was what was asked for and a blocked one is pure cost.
     * <p>
     * <b>The whole current picture is reported, not the delta.</b> A type already carrying a fan-out advisory for an
     * index on {@code code} draws it again when a third index is created, even though that DDL did not cause it. The
     * alternative - work out which lines the new index is responsible for - would mean either matching on message
     * text or teaching {@code checkSuitability()} to attribute each finding to an index, and it would report a state
     * as partly acceptable while the enclosing paragraph says it is not. This says the same thing every time it is
     * asked, which is what makes the answer worth reading; a {@code CREATE INDEX} is rare, deliberate DDL, and the
     * line count is bounded by the number of indexes on the type.
     */
    SCHEMA_CHANGE
  }

  /**
   * Reports what the partition configuration will actually do, at the moment it is decided rather than at the first
   * query that comes up short (issue #5603).
   * <p>
   * Both #5589 and #5595 were the same story from the user's side: the strategy attached without complaint and the
   * damage - missing rows, duplicates in a UNIQUE index, an unexplained slowdown - surfaced much later at read time,
   * with nothing tying it back to the {@code ALTER TYPE}. The read side is fixed; this is the other half, saying so
   * up front.
   * <p>
   * <b>The moment is not only the assignment.</b> A partition's suitability is a fact about the type AND its indexes,
   * so a {@code CREATE INDEX} that lands afterwards can flip the answer - recollating the partition index {@code
   * COLLATE CI} makes it unprunable, and an index on other properties adds a lookup that fans out. That reordering
   * of the same DDL walked straight past the assignment-time check, which is why {@link TypeIndexBuilder} calls this
   * too (issue #5637).
   * <p>
   * Blockers repeat on every open, deliberately: those describe a database that is still paying for a strategy it
   * cannot use, and that stays worth saying until somebody acts on it. Warnings never refuse anywhere - a second
   * index on non-partition properties is a perfectly reasonable schema, it just does not benefit from the
   * partitioning - and they are reported last, so a configuration that is about to be refused outright does not
   * first draw advice on how to speed it up.
   *
   * @param mode what to do with the diagnosis; see {@link PartitionReport}
   */
  private void reportPartitionSuitability(final PartitionedBucketSelectionStrategy partitioned,
      final PartitionReport mode) {
    final PartitionedBucketSelectionStrategy.Suitability suitability = partitioned.checkSuitability();

    if (!suitability.isUsable()) {
      final String reasons = String.join("; ", suitability.blockers());

      if (mode == PartitionReport.ASSIGNMENT)
        throw new SchemaException(
            "Cannot use the partitioned bucket selection strategy on " + partitioned.getProperties() + " for type '"
                + name + "': " + reasons
                + ". No lookup would ever be pruned to one bucket, so the partitioning would cost the placement "
                + "constraints and return nothing. Use `round-robin` instead, or fix the partition key or its index.");

      LogManager.instance().log(this, Level.WARNING, """
          Type '%s' is configured with the partitioned bucket selection strategy on %s, but no lookup can be pruned \
          to one bucket because %s. Queries stay correct - every lookup fans out across all %d buckets - but the \
          partitioning buys nothing. Switch the type back to `round-robin`, or fix the configuration and run \
          `REBUILD TYPE %s WITH repartition = true`.""", null, name, partitioned.getProperties(), reasons,
          buckets.size(), name);
    }

    if (mode == PartitionReport.RELOAD)
      return;

    for (final String warning : suitability.warnings())
      LogManager.instance().log(this, Level.WARNING,
          "Type '%s' uses the partitioned bucket selection strategy on %s, but %s", null, name,
          partitioned.getProperties(), warning);
  }

  /**
   * Re-runs the partition diagnosis after a schema change that can have altered it, reporting everything and
   * refusing nothing (issue #5637). A no-op on a type that is not partitioned.
   * <p>
   * Called from {@link TypeIndexBuilder} once per {@code CREATE INDEX}, and from {@link LocalSchema#dropIndexInternal}
   * once per {@code DROP INDEX} (issue #5646). The obvious hook, {@link #addIndexInternal}, runs once per BUCKET, so
   * it would multiply every line by the bucket count and fire during schema reload as well.
   * <p>
   * <b>Deferred to the end of the enclosing transaction, when one is active.</b> Recollating an index is a
   * {@code DROP INDEX} followed by a {@code CREATE INDEX}, usually in one transaction; reporting synchronously on the
   * drop would announce "there is no unique automatic index on the partition properties" in the middle of a sequence
   * that is about to put one back - a line that is true for the instant it is printed, misleading by the time it is
   * read, and printed ahead of the accurate one the create emits. Deferring the diagnosis to commit, keyed per type
   * name via {@link TransactionContext#addAfterCommitCallbackIfAbsent}, means a {@code DROP}-then-{@code CREATE} (or
   * any other run of index-surface edits on the same type within one transaction) is diagnosed once against the
   * state the transaction settled on, whichever statement caused it.
   * <p>
   * Outside a transaction - the auto-commit / single-statement path - there is no commit to defer to, so the
   * diagnosis runs immediately, which is also what kept the pre-#5646 {@code CREATE INDEX} behaviour for that case.
   * <p>
   * <b>Skipped entirely for a type that is itself being dropped.</b> {@link LocalSchema#dropType} drops every one of
   * a type's indexes (via {@link LocalSchema#dropIndexInternal}) before removing the type from the schema, so without
   * this check a {@code DROP TYPE} on a partitioned type would report a spurious "no unique automatic index" blocker
   * for a type that no longer exists by the time the report is read - immediately if outside a transaction, or via
   * the deferred callback otherwise, since {@code dropType} itself runs inside one transaction.
   */
  void reportPartitionSuitabilityAfterSchemaChange() {
    if (!(bucketSelectionStrategy instanceof PartitionedBucketSelectionStrategy) || !schema.existsType(name))
      return;

    final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
    if (database.isTransactionActive())
      database.getTransaction().addAfterCommitCallbackIfAbsent("partition-suitability:" + name,
          this::reportPartitionSuitabilityNow);
    else
      reportPartitionSuitabilityNow();
  }

  /**
   * The actual diagnosis, run either immediately or from the deferred callback {@link #reportPartitionSuitabilityAfterSchemaChange}
   * registers. The callback is a method reference bound to {@code this} at scheduling time, so if a
   * {@code DROP TYPE}-then-{@code CREATE TYPE} of the same name happened before it fires, {@code this} is a stale,
   * no-longer-registered instance - {@code schema.existsType(name)} alone would come back {@code true} off the
   * *new* type sharing the name, while every field read through {@code this} would still be the dropped instance's.
   * Re-resolving the live type by name and reading/reporting through it instead of {@code this} sidesteps that: a
   * type reverted to round-robin, dropped outright, or dropped-and-recreated between scheduling and commit is
   * correctly diagnosed against whatever is actually registered under the name now, or not diagnosed at all if
   * nothing is (issue #5646 review follow-up on PR #5946).
   */
  private void reportPartitionSuitabilityNow() {
    if (!schema.existsType(name))
      return;
    final LocalDocumentType live = schema.getType(name);
    if (live.bucketSelectionStrategy instanceof PartitionedBucketSelectionStrategy partitioned)
      live.reportPartitionSuitability(partitioned, PartitionReport.SCHEMA_CHANGE);
  }

  /**
   * True if the type has at least one record across any of its (non-polymorphic) buckets.
   * <p>
   * <b>Performance.</b> Two-phase lookup. Phase 1 reads {@link LocalBucket#getCachedRecordCount}
   * (a plain {@link AtomicLong} read, no I/O) on each bucket and short-circuits on the first
   * positive count. The cache is populated by {@link Bucket#count}, transaction commits, and
   * WAL replay - hot in steady state, so a populated type returns {@code true} in O(buckets)
   * memory ops with no page-cache access. Phase 2 falls back to {@link Bucket#count} only when
   * no cached value yielded a positive answer (every cache is {@code -1}, every cache is
   * {@code 0}, or a mix of the two). That handles the cold-cache case AND the in-transaction
   * delta case (e.g. a single TX that inserts records and then alters the schema), since
   * {@link Bucket#count} folds the active transaction's delta into the returned value. The
   * fallback also warms the cache, so subsequent DDL calls on the same type stay on Phase 1.
   * <p>
   * Called from {@link #setBucketSelectionStrategy(BucketSelectionStrategy)},
   * {@link #addBucketInternal}, and {@link #removeBucketInternal} to gate the
   * {@code needsRepartition} flag flip; a per-type record counter (along the lines of
   * {@link #ownExternalPropertyCount}) would make this strictly O(1) but requires hooks on
   * every record save / delete - tracked as a follow-up if the DDL hot path becomes a bottleneck
   * on types with many buckets where Phase 1 routinely misses.
   */
  private boolean hasAnyRecord() {
    // Phase 1: cheap cache-only check.
    for (final Bucket b : buckets) {
      if (b instanceof LocalBucket lb && lb.getCachedRecordCount() > 0L)
        return true;
    }
    // Phase 2: cache miss or all-zero. Delegate to count() to cover cold caches and
    // in-transaction deltas; the call warms the cache for next time.
    for (final Bucket b : buckets) {
      if (b.count() > 0L)
        return true;
    }
    return false;
  }

  /**
   * Returns {@code true} when transitioning from {@code previous} to {@code newPartitioned}
   * changes the partition shape - i.e. either the previous strategy was not partitioned at
   * all, or it was partitioned on a different property set. Same property set on both sides
   * means the hash inputs are identical and existing records are still correctly placed.
   */
  private static boolean partitionShapeChanged(final BucketSelectionStrategy previous,
      final PartitionedBucketSelectionStrategy newPartitioned) {
    if (!(previous instanceof PartitionedBucketSelectionStrategy oldPartitioned))
      return true;
    return !Objects.equals(oldPartitioned.getProperties(), newPartitioned.getProperties());
  }

  @Override
  public DocumentType setBucketSelectionStrategy(final String selectionStrategyName, final Object... args) {
    BucketSelectionStrategy selectionStrategy;
    if ("thread".equalsIgnoreCase(selectionStrategyName))
      selectionStrategy = new ThreadBucketSelectionStrategy();
    else if ("round-robin".equalsIgnoreCase(selectionStrategyName))
      selectionStrategy = new RoundRobinBucketSelectionStrategy();
    else if ("partitioned".equalsIgnoreCase(selectionStrategyName)) {
      final List<String> convertedParams = new ArrayList<>(args.length);
      for (int i = 0; i < args.length; i++)
        convertedParams.add(FileUtils.getStringContent(args[i]));

      selectionStrategy = new PartitionedBucketSelectionStrategy(convertedParams);
    } else if (selectionStrategyName.startsWith("partitioned(") && selectionStrategyName.endsWith(")")) {
      final String[] params = selectionStrategyName.substring("partitioned(".length(), selectionStrategyName.length() - 1)
          .split(",");
      final List<String> convertedParams = new ArrayList<>(params.length);
      for (int i = 0; i < params.length; i++)
        convertedParams.add(FileUtils.getStringContent(params[i]));

      selectionStrategy = new PartitionedBucketSelectionStrategy(convertedParams);
    } else {
      // GET THE VALUE AS FULL-CLASS-NAME. Loaded without initializing it: only a strategy is instantiated
      try {
        final Class<?> strategyClass = Class.forName(selectionStrategyName, false, LocalDocumentType.class.getClassLoader());
        if (!BucketSelectionStrategy.class.isAssignableFrom(strategyClass))
          throw new SchemaException("Class '" + selectionStrategyName + "' is not a bucket selection strategy");
        selectionStrategy = (BucketSelectionStrategy) strategyClass.getConstructor().newInstance();
      } catch (final SchemaException e) {
        throw e;
      } catch (final Exception e) {
        throw new SchemaException("Cannot find bucket selection strategy class '" + selectionStrategyName + "'", e);
      } catch (final LinkageError e) {
        throw new SchemaException("Cannot load bucket selection strategy class '" + selectionStrategyName + "'");
      }
    }

    // Delegate to the typed setter so the needsRepartition flag-flip hook fires uniformly.
    return setBucketSelectionStrategy(selectionStrategy);
  }

  @Override
  public boolean existsProperty(final String propertyName) {
    return properties.containsKey(propertyName);
  }

  @Override
  public boolean existsPolymorphicProperty(final String propertyName) {
    return getPolymorphicPropertyIfExists(propertyName) != null;
  }

  @Override
  public Property getPropertyIfExists(final String propertyName) {
    return properties.get(propertyName);
  }

  @Override
  public Collection<TypeIndex> getAllIndexes(final boolean polymorphic) {
    if (!polymorphic || superTypes.isEmpty()) {
      if (columnarIndexesByProperties.isEmpty() && fullTextIndexesByProperties.isEmpty())
        return Collections.unmodifiableCollection(indexesByProperties.values());
      final Collection<TypeIndex> own = ownIndexesWithColumnar;
      return own != null ? own : combinedOwnIndexes();
    }

    final Set<TypeIndex> set = new HashSet<>(indexesByProperties.values());
    set.addAll(columnarIndexesByProperties.values());
    set.addAll(fullTextIndexesByProperties.values());

    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++) {
      set.addAll(lineage[i].indexesByProperties.values());
      set.addAll(lineage[i].columnarIndexesByProperties.values());
      set.addAll(lineage[i].fullTextIndexesByProperties.values());
    }

    return Collections.unmodifiableSet(set);
  }

  private Collection<TypeIndex> combinedOwnIndexes() {
    final List<TypeIndex> own = new ArrayList<>(
        indexesByProperties.size() + columnarIndexesByProperties.size() + fullTextIndexesByProperties.size());
    own.addAll(indexesByProperties.values());
    own.addAll(columnarIndexesByProperties.values());
    own.addAll(fullTextIndexesByProperties.values());
    return Collections.unmodifiableList(own);
  }

  /** After a change of any of the per-properties maps; serialized, so the last change wins. */
  private synchronized void refreshOwnIndexes() {
    ownIndexesWithColumnar =
        columnarIndexesByProperties.isEmpty() && fullTextIndexesByProperties.isEmpty() ? null : combinedOwnIndexes();
    schema.typesChanged();
  }

  @Override
  public List<IndexInternal> getPolymorphicBucketIndexByBucketId(final int bucketId, final List<String> filterByProperties) {
    List<IndexInternal> r = bucketIndexesByBucket.get(bucketId);

    if (r != null && filterByProperties != null) {
      // FILTER BY PROPERTY NAMES
      r = new ArrayList<>(r);
      r.removeIf(idx -> !idx.getPropertyNames().equals(filterByProperties));
    }

    if (superTypes.isEmpty()) {
      // MOST COMMON CASES, OPTIMIZATION AVOIDING CREATING NEW LISTS
      if (r == null)
        return Collections.emptyList();
      else
        // MOST COMMON CASE, SAVE CREATING AND COPYING TO A NEW ARRAY
        return Collections.unmodifiableList(r);
    }

    final List<IndexInternal> result = r != null ? new ArrayList<>(r) : new ArrayList<>();
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++) {
      final List<IndexInternal> inherited = lineage[i].bucketIndexesByBucket.get(bucketId);
      if (inherited == null)
        continue;
      if (filterByProperties == null)
        result.addAll(inherited);
      else
        for (final IndexInternal idx : inherited)
          if (idx.getPropertyNames().equals(filterByProperties))
            result.add(idx);
    }

    return result;
  }

  /**
   * Same lists as {@link #getPolymorphicBucketIndexByBucketId} with no filter, kept without the COLUMNAR indexes. The indexes a write has
   * to feed are the ones of the schema as it is, so a type a schema load replaced answers with the ones of its successor (issue #16316).
   */
  @Override
  public List<IndexInternal> getPolymorphicBucketIndexMaintainedInTransaction(final int bucketId) {
    if (superseded) {
      final DocumentType current = schema.getTypeByBucketId(bucketId);
      if (current != this)
        // null when no type has the bucket any more: the indexes of the type it left dropped their part of it
        return current != null ? current.getPolymorphicBucketIndexMaintainedInTransaction(bucketId) : Collections.emptyList();
    }

    final List<IndexInternal> r = maintainedIndexesByBucket.get(bucketId);
    if (superTypes.isEmpty())
      return r == null ? Collections.emptyList() : Collections.unmodifiableList(r);

    final List<IndexInternal> result = r != null ? new ArrayList<>(r) : new ArrayList<>();
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++) {
      final List<IndexInternal> inherited = lineage[i].maintainedIndexesByBucket.get(bucketId);
      if (inherited != null)
        result.addAll(inherited);
    }
    return result;
  }

  @Override
  public List<TypeIndex> getIndexesByProperties(final String property1, final String... propertiesN) {
    final Set<String> properties = new HashSet<>(propertiesN.length + 1);
    properties.add(property1);
    Collections.addAll(properties, propertiesN);
    return getIndexesByProperties(properties);
  }

  @Override
  public List<TypeIndex> getIndexesByProperties(final Collection<String> properties) {
    final List<TypeIndex> result = new ArrayList<>();

    collectIndexesByProperties(indexesByProperties, properties, result);
    // the COLUMNAR ones too: DROP PROPERTY and the other guards that ask this must see every index on the property
    collectIndexesByProperties(columnarIndexesByProperties, properties, result);
    collectIndexesByProperties(fullTextIndexesByProperties, properties, result);
    return result;
  }

  private static void collectIndexesByProperties(final Map<List<String>, TypeIndex> indexes, final Collection<String> properties,
      final List<TypeIndex> result) {
    for (final Map.Entry<List<String>, TypeIndex> entry : indexes.entrySet()) {
      for (final String prop : entry.getKey()) {
        if (properties.contains(prop)) {
          result.add(entry.getValue());
          break;
        }
      }
    }
  }

  /**
   * The index of {@code family} on exactly {@code properties} declared by this type: the COLUMNAR one for COLUMNAR, the
   * FULL_TEXT one for FULL_TEXT, the key index for any other type. A null family is any index, as
   * {@link #getIndexByProperties(List)}.
   */
  public TypeIndex getIndexByProperties(final List<String> properties, final Schema.INDEX_TYPE family) {
    if (family == null)
      return getIndexByProperties(properties);
    if (family == Schema.INDEX_TYPE.COLUMNAR)
      return columnarIndexesByProperties.get(properties);
    return ownIndexOfFamily(properties, family);
  }

  /** As {@link #getIndexByProperties(List, Schema.INDEX_TYPE)}, walking up the super types. */
  public TypeIndex getPolymorphicIndexByProperties(final List<String> properties, final Schema.INDEX_TYPE family) {
    if (family == null)
      return getPolymorphicIndexByProperties(properties);
    TypeIndex idx = getIndexByProperties(properties, family);
    if (idx == null && !superTypes.isEmpty()) {
      final LocalDocumentType[] lineage = getLineage();
      for (int i = 1; i < lineage.length && idx == null; i++)
        idx = lineage[i].getIndexByProperties(properties, family);
    }
    return idx;
  }

  /**
   * The key index or the FULL_TEXT index of this type on {@code properties}. A FULL_TEXT index is in the key map when it was there
   * first, in its own map when a key index was (issue #13472), so both are asked, and the answer is the one of the family asked for.
   */
  private TypeIndex ownIndexOfFamily(final List<String> properties, final Schema.INDEX_TYPE family) {
    final boolean fullText = family == Schema.INDEX_TYPE.FULL_TEXT;
    // No lock is held: a drop can take what was just read, and it moves a FULL_TEXT index from its own map back to the key map, so
    // both are read again when that happened. Bounded, so a wrapper a failed drop left behind cannot hold the caller
    for (int attempt = 0; attempt < 3; attempt++) {
      final TypeIndex inKeyMap = indexesByProperties.get(properties);
      boolean goingAway = false;
      if (inKeyMap != null)
        try {
          // read once: a drop can take the last bucket index away between two reads
          final Schema.INDEX_TYPE type = inKeyMap.getType();
          if (type == null && inKeyMap.isDropping())
            goingAway = true;
          else if ((type == Schema.INDEX_TYPE.FULL_TEXT) == fullText)
            return inKeyMap;
        } catch (final StaleIndexException e) {
          goingAway = true;
        }
      final TypeIndex inFullTextMap = fullText ? fullTextIndexesByProperties.get(properties) : null;
      if (inFullTextMap != null && !isGoingAway(inFullTextMap))
        return inFullTextMap;
      if (!goingAway && indexesByProperties.get(properties) == inKeyMap)
        break;
    }
    return null;
  }

  /**
   * Whether {@code index} is dropped, or is being dropped and has no bucket index left, so that it cannot say what it is. A new index
   * has no bucket index either until the first one is added: it is not dropping, and is there.
   */
  private static boolean isGoingAway(final TypeIndex index) {
    try {
      return index.getType() == null && index.isDropping();
    } catch (final StaleIndexException e) {
      return true;
    }
  }

  @Override
  public TypeIndex getColumnarIndex(final String property) {
    final TypeIndex index = columnarIndexesByProperties.get(List.of(property));
    return index != null ? index : columnarIndexesByProperties.get(List.of(property + ColumnarIndex.BY_ITEM_SUFFIX));
  }

  @Override
  public TypeIndex getPolymorphicColumnarIndex(final String property) {
    TypeIndex index = getColumnarIndex(property);
    if (index == null && !superTypes.isEmpty()) {
      final LocalDocumentType[] lineage = getLineage();
      for (int i = 1; i < lineage.length && index == null; i++)
        index = lineage[i].getColumnarIndex(property);
    }
    return index;
  }

  /**
   * The map an index of {@code family} on {@code properties} is registered in: the COLUMNAR map for COLUMNAR, the key map for any
   * other, unless it already holds an index of the other family of the two (a key index and a FULL_TEXT one, issue #13472): then a
   * FULL_TEXT index goes in its own map, and a key index takes the key map back, moving the FULL_TEXT index there to its own map.
   */
  private Map<List<String>, TypeIndex> indexMapOf(final Schema.INDEX_TYPE family, final List<String> properties) {
    if (family == Schema.INDEX_TYPE.COLUMNAR)
      return columnarIndexesByProperties;
    final TypeIndex inKeyMap = indexesByProperties.get(properties);
    if (inKeyMap == null || inKeyMap.isDropped() || (inKeyMap.getType() == Schema.INDEX_TYPE.FULL_TEXT) == (family
        == Schema.INDEX_TYPE.FULL_TEXT))
      return indexesByProperties;
    if (family == Schema.INDEX_TYPE.FULL_TEXT)
      return fullTextIndexesByProperties;
    // a key index next to a FULL_TEXT index that came first: the key index is the one every reader of the key map expects
    // in its new map before it leaves the old one: a lookup takes no lock and must find it in one of the two
    fullTextIndexesByProperties.put(properties, inKeyMap);
    indexesByProperties.remove(properties, inKeyMap);
    refreshOwnIndexes();
    return indexesByProperties;
  }

  /**
   * The name a type index gets when the user gave it none: {@code Type[p1,p2]} for a key index, {@code Type[p]_columnar} for a
   * COLUMNAR one, so the two can sit on the same property under distinct, globally unique names.
   */
  public static String defaultIndexName(final String typeName, final List<String> propertyNames, final Schema.INDEX_TYPE family) {
    final String base = typeName + propertyNames.toString().replace(" ", "");
    return family == Schema.INDEX_TYPE.COLUMNAR ? base + COLUMNAR_NAME_SUFFIX : base;
  }

  /**
   * The name an unnamed index of {@code family} gets in {@code schema}: {@link #defaultIndexName(String, List, Schema.INDEX_TYPE)},
   * unless the index of the other family on the same properties already has it, a key index next to a FULL_TEXT one or a FULL_TEXT
   * index next to a key one (issue #13472). The latecomer is then {@code Type[p]_fulltext} or {@code Type[p]_<type>}, created as a
   * manual name so it is the one it has after a reopen too. An index of the same family under the derived name keeps it: the
   * request is decided over that index.
   */
  public static String defaultIndexName(final Schema schema, final String typeName, final List<String> propertyNames,
      final Schema.INDEX_TYPE family) {
    final String derived = defaultIndexName(typeName, propertyNames, family);
    if (family == Schema.INDEX_TYPE.COLUMNAR)
      return derived;
    final Schema.INDEX_TYPE takenBy;
    try {
      if (!schema.existsIndex(derived))
        return derived;
      takenBy = schema.getIndexByName(derived).getType();
    } catch (final SchemaException | StaleIndexException e) {
      // dropped by another session while it was looked up, which no lock prevents: the name is free
      return derived;
    }
    if (takenBy == Schema.INDEX_TYPE.COLUMNAR || (takenBy == Schema.INDEX_TYPE.FULL_TEXT) == (family == Schema.INDEX_TYPE.FULL_TEXT))
      return derived;
    return derived + "_" + (family == Schema.INDEX_TYPE.FULL_TEXT ? "fulltext" : family.name().toLowerCase(Locale.ROOT));
  }

  /**
   * The user-supplied name an index of {@code typeName} on {@code propertyNames} is created under: {@code name} when it differs from
   * the name {@link #defaultIndexName} derives, {@code null} otherwise. A name that IS the derived one (a REBUILD hands it back, and
   * a user may spell it out) is no manual name and must not travel in the index metadata: the metadata outlives a rename of the type,
   * and a copy of it made afterwards (TRUNCATE TYPE re-creating the index) would then compare the stale name with the derived one of
   * the NEW type name and take it for a manual name (issue #12774).
   */
  public static String manualIndexName(final String typeName, final List<String> propertyNames, final Schema.INDEX_TYPE family,
      final String name) {
    if (name == null || name.isEmpty() || name.equals(defaultIndexName(typeName, propertyNames, family)))
      return null;
    return name;
  }

  @Override
  public TypeIndex getPolymorphicIndexByProperties(final String... properties) {
    return getPolymorphicIndexByProperties(Arrays.asList(properties));
  }

  @Override
  public TypeIndex getPolymorphicIndexByProperties(final List<String> properties) {
    TypeIndex idx = indexesByProperties.get(properties);

    if (idx == null && !superTypes.isEmpty()) {
      final LocalDocumentType[] lineage = getLineage();
      for (int i = 1; i < lineage.length && idx == null; i++)
        idx = lineage[i].indexesByProperties.get(properties);
    }

    return idx;
  }

  @Override
  public TypeIndex getIndexByProperties(final String... properties) {
    return getIndexByProperties(Arrays.asList(properties));
  }

  @Override
  public TypeIndex getIndexByProperties(final List<String> properties) {
    return indexesByProperties.get(properties);
  }

  @Override
  public Schema getSchema() {
    return schema;
  }

  @Override
  public String toString() {
    return name;
  }

  @Override
  public boolean isTheSameAs(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;

    final LocalDocumentType that = (LocalDocumentType) o;
    if (!Objects.equals(name, that.name))
      return false;

    if (superTypes.size() != that.superTypes.size())
      return false;

    final Set<String> set = new HashSet<>();
    for (final LocalDocumentType t : superTypes)
      set.add(t.name);

    for (final LocalDocumentType t : that.superTypes)
      set.remove(t.name);

    if (!set.isEmpty())
      return false;

    if (subTypes.size() != that.subTypes.size())
      return false;

    for (final LocalDocumentType t : subTypes)
      set.add(t.name);

    for (final LocalDocumentType t : that.subTypes)
      set.remove(t.name);

    if (!set.isEmpty())
      return false;

    if (buckets.size() != that.buckets.size())
      return false;

    for (final Bucket t : buckets)
      set.add(t.getName());

    for (final Bucket t : that.buckets)
      set.remove(t.getName());

    if (!set.isEmpty())
      return false;

    if (properties.size() != that.properties.size())
      return false;

    for (final Property p : properties.values())
      set.add(p.getName());

    for (final Property p : that.properties.values())
      set.remove(p.getName());

    if (!set.isEmpty())
      return false;

    for (final Property p1 : properties.values()) {
      final Property p2 = that.properties.get(p1.getName());
      if (!p1.equals(p2))
        return false;
    }

    if (bucketIndexesByBucket.size() != that.bucketIndexesByBucket.size())
      return false;

    for (final Map.Entry<Integer, List<IndexInternal>> entry1 : bucketIndexesByBucket.entrySet()) {
      final List<IndexInternal> value2 = that.bucketIndexesByBucket.get(entry1.getKey());
      if (value2 == null)
        return false;
      if (entry1.getValue().size() != value2.size())
        return false;

      for (int i = 0; i < value2.size(); ++i) {
        final Index m1 = entry1.getValue().get(i);
        final Index m2 = value2.get(i);

        if (m1.getAssociatedBucketId() != m2.getAssociatedBucketId())
          return false;
        // Index names contain timestamps that differ across HA nodes, so compare structurally
        if (m1.getPropertyNames().size() != m2.getPropertyNames().size())
          return false;

        for (int p = 0; p < m1.getPropertyNames().size(); ++p) {
          if (!m1.getPropertyNames().get(p).equals(m2.getPropertyNames().get(p)))
            return false;
        }
      }
    }

    if (indexesByProperties.size() != that.indexesByProperties.size()
        || !columnarIndexesByProperties.keySet().equals(that.columnarIndexesByProperties.keySet())
        || !fullTextIndexesByProperties.keySet().equals(that.fullTextIndexesByProperties.keySet()))
      return false;

    for (final Map.Entry<List<String>, TypeIndex> entry1 : indexesByProperties.entrySet()) {
      final TypeIndex index2 = that.indexesByProperties.get(entry1.getKey());
      if (index2 == null)
        return false;

      final TypeIndex index1 = entry1.getValue();

      if (!index1.equals(index2))
        return false;
    }

    return true;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final LocalDocumentType that = (LocalDocumentType) o;
    return name.equals(that.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name);
  }

  /** Marks the index on {@code propertyNames} as being populated, see {@link #indexesUnderConstruction}. */
  void beginIndexConstruction(final List<String> propertyNames, final Schema.INDEX_TYPE family) {
    // One map operation: a computeIfAbsent() then an increment could take the counter an end is just removing, and the build
    // would count on a detached one
    indexesUnderConstruction.compute(constructionKey(propertyNames, family), (key, count) -> {
      if (count == null)
        return new AtomicInteger(1);
      count.incrementAndGet();
      return count;
    });
  }

  void endIndexConstruction(final List<String> propertyNames, final Schema.INDEX_TYPE family) {
    indexesUnderConstruction.computeIfPresent(constructionKey(propertyNames, family),
        (k, count) -> count.decrementAndGet() <= 0 ? null : count);
  }

  private static ConstructionKey constructionKey(final List<String> propertyNames, final Schema.INDEX_TYPE family) {
    // COLUMNAR, FULL_TEXT or the key index: three indexes that can be built on the same properties at once
    return new ConstructionKey(propertyNames,
        family == Schema.INDEX_TYPE.COLUMNAR || family == Schema.INDEX_TYPE.FULL_TEXT ? family : Schema.INDEX_TYPE.LSM_TREE);
  }

  /** Leaves the uniqueness check of the index on {@code propertyNames} to the build populating it, see {@link #indexesWithDeferredUniqueCheck}. */
  void deferUniqueCheck(final List<String> propertyNames) {
    indexesWithDeferredUniqueCheck.add(propertyNames);
  }

  /** Gives the uniqueness check of the index on {@code propertyNames} back to every commit. */
  void resumeUniqueCheck(final List<String> propertyNames) {
    indexesWithDeferredUniqueCheck.remove(propertyNames);
  }

  /**
   * Whether a commit must skip the uniqueness check of the index on {@code propertyNames}, because the build populating it checks
   * the finished index once instead (issue #10349).
   */
  public boolean isUniqueCheckDeferred(final List<String> propertyNames) {
    // The emptiness test is the fast path: this runs once per unique index of every commit, and nothing is being built nearly always
    return !indexesWithDeferredUniqueCheck.isEmpty() && indexesWithDeferredUniqueCheck.contains(propertyNames);
  }

  /**
   * Whether the index of {@code family} (COLUMNAR, or the key index) on {@code propertyNames} is still being populated, and so
   * cannot answer a query yet.
   */
  public boolean isIndexUnderConstruction(final List<String> propertyNames, final Schema.INDEX_TYPE family) {
    // The emptiness test is the fast path: this runs for every index of every query planned, and nothing is being built nearly
    // always
    return !indexesUnderConstruction.isEmpty() && indexesUnderConstruction.containsKey(constructionKey(propertyNames, family));
  }

  protected void addIndexInternal(final IndexInternal index, final int bucketId, final String[] propertyNames,
      TypeIndex propIndex) {
    index.getMetadata().typeName = name;
    index.getMetadata().propertyNames = List.of(propertyNames);
    index.getMetadata().associatedBucketId = bucketId;

    final List<IndexInternal> list = bucketIndexesByBucket.computeIfAbsent(bucketId, k -> new CopyOnWriteArrayList<>());
    list.add(index);
    if (index.getType().isMaintainedInTransaction())
      maintainedIndexesByBucket.computeIfAbsent(bucketId, k -> new CopyOnWriteArrayList<>()).add(index);

    if (propIndex == null)
      propIndex = typeIndexFor(index, propertyNames);

    // ADD AS SUB-INDEX
    propIndex.addIndexOnBucket(index);
    this.bucketSelectionStrategy.setType(this);
    // AFTER THE INDEX IS VISIBLE, WITH THE SUB-INDEX THAT TELLS WHETHER IT IS UNIQUE: AN ANSWER DERIVED FROM THE INDEXES BEFORE IT IS
    // NEVER SERVED AGAIN (#12592)
    schema.typesChanged();
  }

  /**
   * The wrapper of this type for the index on {@code propertyNames}, minted the first time (issue #10093 needs it from
   * outside {@link #addIndexInternal}: the schema load binds a sub-index to the type that owns its bucket under the wrapper of
   * the type that declares the index, which may not have minted it yet).
   */
  TypeIndex typeIndexFor(final IndexInternal index, final String[] propertyNames) {
    final List<String> propertyList = Arrays.asList(propertyNames);
    // Routed by the type of the BUCKET index: the TypeIndex has none until its first sub-index is added
    final Map<List<String>, TypeIndex> indexes = indexMapOf(index.getType(), propertyList);
    TypeIndex propIndex = indexes.get(propertyList);
    // A wrapper found here can be "invalidated" if a prior {@link TypeIndex#drop()} (e.g.
    // existingTypeIndex.drop() in {@link TypeIndexBuilder#create()}) ran on it but the schema's
    // own auto-removal hook (LocalSchema#dropIndex, #4179) failed to dislodge it - this is the
    // observable symptom of the "is not valid" failures during REBUILD INDEX / index recreation.
    // Treat a stale entry as if it weren't there: mint a fresh wrapper so the new bucket index
    // can attach.
    // isDropped(), not isValid(): an index this call is completing bucket by bucket lacks the bucket indexes not attached yet,
    // which isValid() reports, and must not be thrown away for it. A wrapper a failed drop left with no bucket index is not found by
    // the lookups, so it must not take the new bucket indexes: its dropping flag would keep them from answering queries
    if (propIndex != null && (propIndex.isDropped() || propIndex.isDropping() && propIndex.getIndexesOnBuckets().length == 0)) {
      indexes.remove(propertyList);
      refreshOwnIndexes();
      schema.removeIndexDuringLoad(propIndex.getName());
      propIndex = null;
    }
    if (propIndex == null) {
      // CREATE THE TYPE-INDEX FOR THE 1ST TIME. Honour any user-supplied name carried on the
      // bucket-level index metadata (issue #4139): {@code CREATE INDEX <manual_name> ON ...}
      // sets metadata.typeIndexName via TypeIndexBuilder, the schema reload re-attaches it via
      // LSMTreeIndex.setMetadata, and we use it here so the TypeIndex (and therefore the
      // schema-level indexMap entry / Studio's "Indexes" view) is keyed by the manual name.
      // Falling back to the auto-derived form keeps the public default name unchanged for all
      // callers that did not supply a manual name.
      final String customName = index.getMetadata().typeIndexName;
      final String derivedName = defaultIndexName(name, propertyList, index.getType());
      // A REBUILD hands the derived name back as the custom one, and it is no manual name: a rename of the type has to move it. A
      // user who spelled out the derived name (CREATE INDEX `Foo[a]` ON Foo (a)) gets the same, which is the name it already had
      final boolean manualName = customName != null && !customName.isEmpty() && !customName.equals(derivedName);
      propIndex = new TypeIndex(manualName ? customName : derivedName, this, manualName);
      // Staged while a schema load is in flight (issue #7213): this wrapper is the name a query resolves, and
      // publishing it here would hand a reader a TypeIndex over a bucket-level index that has not run its
      // onAfterSchemaLoad() yet - for a vector index, one with no vectors loaded.
      schema.publishIndexDuringLoad(propIndex.getName(), propIndex);
      indexes.put(propertyList, propIndex);
      refreshOwnIndexes();
    }
    return propIndex;
  }

  public void removeTypeIndexInternal(final TypeIndex index) {
    // This type and every type above it, once each, from the links as they are now
    for (final LocalDocumentType type : collectLineage(this, false))
      type.removeOwnTypeIndexInternal(index);
  }

  private void removeOwnTypeIndexInternal(final TypeIndex index) {
    // by identity: TypeIndex.equals() reads the sub-indexes, which a dropped index no longer answers for
    final List<String> keyOfRemoved = removeByIdentityFromKeyMap(index);
    if (keyOfRemoved != null) {
      // the FULL_TEXT index that sat next to the dropped key index takes the key map back, where it is found when it is alone
      // in its new map before it leaves the old one: a lookup takes no lock and must find it in one of the two
      final TypeIndex fullText = fullTextIndexesByProperties.get(keyOfRemoved);
      if (fullText != null) {
        indexesByProperties.putIfAbsent(keyOfRemoved, fullText);
        fullTextIndexesByProperties.remove(keyOfRemoved, fullText);
      }
      refreshOwnIndexes();
    } else if (removeByIdentity(columnarIndexesByProperties, index) || removeByIdentity(fullTextIndexesByProperties, index))
      refreshOwnIndexes();

    for (final IndexInternal idx : index.getIndexesOnBuckets())
      removeBucketIndexInternal(idx);
  }

  /** As {@link #removeByIdentity} on the key map, answering the properties the index was registered under, or null. */
  private List<String> removeByIdentityFromKeyMap(final TypeIndex index) {
    // the key of the entry, not index.getPropertyNames(): a dropped index no longer answers for its sub-indexes
    for (final Iterator<Map.Entry<List<String>, TypeIndex>> it = indexesByProperties.entrySet().iterator(); it.hasNext(); ) {
      final Map.Entry<List<String>, TypeIndex> entry = it.next();
      if (entry.getValue() == index) {
        it.remove();
        return entry.getKey();
      }
    }
    return null;
  }

  private static boolean removeByIdentity(final Map<List<String>, TypeIndex> indexes, final TypeIndex index) {
    for (final Iterator<TypeIndex> it = indexes.values().iterator(); it.hasNext(); )
      if (it.next() == index) {
        it.remove();
        return true;
      }
    return false;
  }

  public void removeBucketIndexInternal(final Index index) {
    final List<IndexInternal> list = bucketIndexesByBucket.get(index.getAssociatedBucketId());
    if (list != null) {
      list.remove(index);
      if (list.isEmpty())
        bucketIndexesByBucket.remove(index.getAssociatedBucketId());
    }
    final List<IndexInternal> maintained = maintainedIndexesByBucket.get(index.getAssociatedBucketId());
    if (maintained != null) {
      maintained.remove(index);
      if (maintained.isEmpty())
        maintainedIndexesByBucket.remove(index.getAssociatedBucketId());
    }
  }

  /**
   * Refuses, before the bucket is attached, a bucket this type would take together with others it finds by name when another
   * type owns one of them. Nothing for a plain document type: its paired bucket is checked when it is adopted.
   */
  protected void checkBucketCompanionsAreFree(final Bucket bucket) {
  }

  protected void addBucketInternal(final Bucket bucket) {
    // One lookup in the bucket-owner map rather than a walk of every type, which made each bucket attached cost O(N) and
    // the open of a schema of N types O(N^2) (issue #10247)
    schema.checkBucketIsFree(name, bucket);
    checkBucketCompanionsAreFree(bucket);
    // The paired bucket is created after the attach below: a page size it cannot have is refused before anything changes, or the
    // type would keep a primary bucket with no pair (issue #10876)
    if (hasExternalProperties() && !externalBucketIdByPrimaryBucketId.containsKey(bucket.getFileId()))
      schema.checkPairedExternalBucketPageSize(bucket.getName());

    // If we already have a partitioned strategy in place, growing the bucket count changes the
    // {@code hash(value) % bucketCount} modulus and invalidates the partition mapping for any
    // existing record. Mark the type as needing a repartition so the planner-side pruning rule
    // suppresses itself until {@code REBUILD TYPE} clears the flag. Skip when the strategy is
    // not partitioned (round-robin / thread don't care about bucket count for correctness),
    // skip on the very first bucket of a type (CREATE TYPE adds buckets one by one before any
    // record can exist), and skip when the type is established but empty (no records means
    // there's nothing to repartition - flagging would prompt a no-op rebuild).
    // What a refused attach puts back, below: the detach that undoes it flags the type as an attach does
    final boolean needsRepartitionBefore = needsRepartition.get();
    final boolean partitioned = bucketSelectionStrategy instanceof PartitionedBucketSelectionStrategy && !buckets.isEmpty();
    final boolean partitionedAndPopulated = partitioned && hasAnyRecord();

    buckets = CollectionUtils.addToUnmodifiableList(buckets, bucket);
    cachedPolymorphicBuckets = CollectionUtils.addToUnmodifiableList(cachedPolymorphicBuckets, bucket);

    bucketIds = CollectionUtils.addToUnmodifiableList(bucketIds, bucket.getFileId());
    cachedPolymorphicBucketIds = CollectionUtils.addToUnmodifiableList(cachedPolymorphicBucketIds, bucket.getFileId());
    schema.bucketAttached(this, bucket);

    // PROPAGATE THE NEW BUCKET UP THE INHERITANCE TREE. THE SUPER TYPES ARE OFTEN LINKED BEFORE THE BUCKET EXISTS
    // (`ALTER TYPE x BUCKET +y`, GROWING AN EXISTING TYPE THROUGH THE TYPE BUILDER), AND THEIR POLYMORPHIC CACHES
    // ARE OTHERWISE ONLY REBUILT ON SCHEMA RELOAD, LEAVING EVERY POLYMORPHIC READ ON THE SUPER TYPE BLIND TO THIS
    // BUCKET UNTIL THE NEXT RESTART (ISSUE #5297).
    if (!superTypes.isEmpty()) {
      final List<Bucket>  addedBuckets   = List.of(bucket);
      final List<Integer> addedBucketIds = List.of(bucket.getFileId());
      updateSuperTypesPolymorphicBucketsCache(true, addedBuckets, addedBucketIds);
    }

    bucketSelectionStrategy.setType(this);

    if (partitioned)
      partitioningChanged();
    if (partitionedAndPopulated)
      // Use the typed setter so the schema-save-on-transition contract fires consistently with
      // every other site that mutates this flag (see setNeedsRepartition Javadoc).
      setNeedsRepartition(true);

    // AUTOMATICALLY CREATES THE INDEX ON THE NEW BUCKET (INCLUDING INHERITED INDEXES FROM PARENT TYPES)
    final Collection<TypeIndex> existentIndexes = getAllIndexes(true);

    if (!existentIndexes.isEmpty()) {
      // ONE TRANSACTION OF ITS OWN, and unlike the sibling propagation in addSuperType() this one does NOT have to
      // join the caller's - do not "fix" it by symmetry (issue #6359, item 1). A bucket attached here is either just
      // created or one no type owns (`ALTER TYPE x BUCKET +y`, checked free above), so no transaction can be holding
      // uncommitted writes into it through a type and the scan has nothing to miss; joining would only cost the build
      // its chunked commit.
      //
      // OWN, not joined, whatever transaction the statement runs in: an `ALTER TYPE x BUCKET +y` is a statement of a client,
      // which runs inside one. The header page of the sub-index written into it is published by the commit of that transaction,
      // which a rollback takes back, and which an HA leader ships AFTER the schema entry that creates the file: a follower
      // then loads an index file with no header page, and the bucket's index is unavailable there (a UNIQUE one makes it
      // re-install the whole database from the leader). In its own transaction the page is committed here, and the leader's
      // schema session ships it inside the entry that creates the file.
      //
      // A bucket that is not new can hold records, and so a key a UNIQUE index of this type already holds: the attach is
      // then refused and handed back whole, exactly as addSuperType hands back a link (issue #11302). Every component an
      // attempt created is dropped when it fails, before the retry: they outlive the rollback, and a retry that created
      // its own beside them left the bucket with two sub-indexes of the same index.
      final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
      final List<Index> created = new ArrayList<>();
      try {
        database.transaction(() -> {
          created.clear();
          for (final TypeIndex idx : existentIndexes)
            created.add(createBucketIndexFor(idx, bucket));
        }, false, txRetries(database), null, failure -> dropFailedAttempt(created));
      } catch (final RuntimeException e) {
        // The refusal is what the caller has to see: a step of the clean-up that fails too travels with it rather than in its
        // place, and does not skip the steps after it (the detach drops the bucket's sub-indexes on its own too)
        final RuntimeException refusal = asDuplicatedKeyIfOne(e);
        // The failure callback of the transaction already dropped what each attempt created and emptied the list: nothing is left
        // to drop here but what a failure raised outside an attempt left behind
        runCleanupStep(refusal, () -> dropFailedAttempt(created));
        runCleanupStep(refusal, () -> removeBucketInternal(bucket));
        if (!needsRepartitionBefore)
          runCleanupStep(refusal, () -> setNeedsRepartition(false));
        throw refusal;
      }
    }

    // IF THE TYPE ALREADY HAS EXTERNAL PROPERTIES, ENSURE A PAIRED EXTERNAL BUCKET FOR THIS NEW PRIMARY BUCKET
    if (hasExternalProperties())
      ensureExternalBucketFor((LocalBucket) bucket);
  }

  /** The sub-index of {@code idx} over {@code bucket}, created and built in the caller's (own) transaction. */
  private Index createBucketIndexFor(final TypeIndex idx, final Bucket bucket) {
    // getPageSizeForNewFile(), not getPageSize(): this creates a NEW index file, so the page size carried over has
    // to be one the creation path accepts. A HASH index predating #5713 can hold an unaddressable one, and
    // adding a bucket to its type must not fail because of it (#5713).
    //
    // getMetadataForNewFile(), not getMetadata(), for the same reason applied to the configuration: on a WRAPPER
    // index type the latter answers with the underlying LSM-Tree's plain metadata, so the sub-index minted here
    // for the new bucket came up with the DEFAULT analyzer, the DEFAULT geohash resolution or - for a sparse
    // vector index, which refuses a plain IndexMetadata outright - not at all (issue #5742). The instance is
    // handed over as-is rather than copied: this is one more bucket of the SAME logical index, which is exactly
    // what index creation does when it passes one metadata instance to every bucket sub-index, and what keeps
    // the full-text corpus counters type-wide instead of restarting them at zero for the new bucket.
    return schema.createBucketIndex(this, idx.getKeyTypes(), bucket, name, idx.getType(), idx.isUnique(), idx.getPageSizeForNewFile(),
        idx.getNullStrategy(), null, idx.getPropertyNames().toArray(new String[idx.getPropertyNames().size()]), idx,
        IndexBuilder.BUILD_BATCH_SIZE, idx.getMetadataForNewFile());
  }

  /** Polymorphic: counts inherited EXTERNAL properties too. O(1) on own count + O(depth) on supertype walk. */
  public boolean hasExternalProperties() {
    if (ownExternalPropertyCount.get() > 0)
      return true;
    if (superTypes.isEmpty())
      return false;
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      if (lineage[i].ownExternalPropertyCount.get() > 0)
        return true;
    return false;
  }

  public Integer getExternalBucketIdFor(final int primaryBucketId) {
    return externalBucketIdByPrimaryBucketId.get(primaryBucketId);
  }

  /** True when {@code bucketId} is one of the paired external-property buckets this type owns. O(own buckets). */
  public boolean isExternalBucket(final int bucketId) {
    return externalBucketIdByPrimaryBucketId.containsValue(bucketId);
  }

  /** True when this type still owns at least one paired external-property bucket. */
  public boolean hasExternalBuckets() {
    return !externalBucketIdByPrimaryBucketId.isEmpty();
  }

  /** The external buckets the schema declares for this type and the load did not find, by name. A copy, empty in a healthy database. */
  public Collection<String> getMissingExternalBuckets() {
    return missingExternalBucketByPrimaryBucketId.isEmpty() ?
        Collections.emptySet() :
        new TreeSet<>(missingExternalBucketByPrimaryBucketId.values());
  }

  /** The name of the external bucket declared for the bucket {@code primaryBucketId} and not found by the load, or null. */
  public String getMissingExternalBucketFor(final int primaryBucketId) {
    return missingExternalBucketByPrimaryBucketId.get(primaryBucketId);
  }

  /** The external buckets paired with the buckets of this type. A copy. */
  public List<LocalBucket> getExternalBuckets() {
    if (externalBucketIdByPrimaryBucketId.isEmpty())
      return Collections.emptyList();
    final List<LocalBucket> result = new ArrayList<>(externalBucketIdByPrimaryBucketId.size());
    for (final Integer externalBucketId : externalBucketIdByPrimaryBucketId.values()) {
      final LocalBucket external = schema.getBucketById(externalBucketId, false);
      if (external != null)
        result.add(external);
    }
    return result;
  }

  public void ensureExternalBuckets() {
    for (final Bucket b : buckets)
      ensureExternalBucketFor((LocalBucket) b);
  }

  /** Recurses into subtypes: records of a subtype live in subtype primary buckets, so each needs its own paired ext. */
  public void ensureExternalBucketsRecursive() {
    ensureExternalBuckets();
    // Each type once, whatever the number of paths that lead down to it
    for (final DocumentType sub : TypeHierarchy.allSubTypes(this))
      ((LocalDocumentType) sub).ensureExternalBuckets();
  }

  private void ensureExternalBucketFor(final LocalBucket primary) {
    // THE DECLARED BUCKET EXISTS, ITS FILE WAS NOT FOUND: AN EMPTY ONE IN ITS PLACE WOULD READ EVERY VALUE AS null, AND WOULD TAKE THE NAME
    // AND POSSIBLY THE FILE ID FROM IT, SO THE DATABASE WOULD NOT OPEN ONCE THE FILE IS BACK (issue #16270)
    if (missingExternalBucketByPrimaryBucketId.containsKey(primary.getFileId()))
      return;
    if (schema.getDatabase().getMode() == ComponentFile.MODE.READ_ONLY
        && !externalBucketIdByPrimaryBucketId.containsKey(primary.getFileId())
        && schema.lookupBucket(InternalBucketNaming.externalPropertyBucketName(primary.getName())) == null) {
      // A READ-ONLY OPEN CREATES NO FILE
      externalBucketNotFound(primary, InternalBucketNaming.externalPropertyBucketName(primary.getName()));
      return;
    }

    // Atomic check-and-create: two threads racing through ensureExternalBuckets()/addBucketInternal() must not
    // both attempt to allocate the paired _ext bucket and trip schema.createBucket's "already exists" guard.
    final Integer externalBucketId = externalBucketIdByPrimaryBucketId.computeIfAbsent(primary.getFileId(), pid -> {
      final String extName = InternalBucketNaming.externalPropertyBucketName(primary.getName());
      final LocalBucket external;
      final LocalBucket registered = schema.lookupBucket(extName);
      if (registered != null) {
        external = registered;
        // Refuse to adopt a bucket that is already registered as the primary bucket of some user type.
        // {@code bucketId2TypeMap} is the authoritative source of "this bucket is a user type's primary
        // bucket": it is rebuilt from each type's {@code getBuckets(false)} list (primary buckets only;
        // adopted external buckets are NOT in this map, they live in per-type externalBucketIdByPrimaryBucketId).
        // We therefore do NOT consult {@link LocalBucket#getPurpose}: purpose is transient and reset to PRIMARY
        // on load, and depending on it would create a fragile ordering requirement against
        // restoreExternalBuckets() running first. {@code computeIfAbsent} above already short-circuits when
        // this type's own ext bucket is already adopted, so any hit here means the candidate name belongs to
        // a different type's primary bucket, full stop.
        if (schema.getTypeByBucketId(external.getFileId()) != null)
          throw new SchemaException(
              "Cannot adopt bucket '" + extName + "' as the external-property bucket for type '" + name
                  + "': it is already a primary bucket of another user type. The paired external bucket is named"
                  + " <primaryBucketName>_ext, so a primary bucket called '" + extName + "' (or one whose name"
                  + " ends in '_ext' that matches another type's primary bucket) collides with this convention."
                  + " A bucket cannot be renamed (issue #11796): resolve by moving the records of bucket '" + extName
                  + "' to a bucket with another name (CREATE BUCKET, ALTER TYPE ... BUCKET +<new>, MOVE VERTEX or"
                  + " INSERT ... SELECT, ALTER TYPE ... BUCKET -" + extName + ", DROP BUCKET " + extName
                  + "; a copied record gets a new RID, so rewrite the links to the old RIDs before the DROP), then retry the"
                  + " EXTERNAL property change.");
      } else {
        // External buckets get larger pages (256KB vs 64KB primary), a smaller slot table (256 vs 2048: file-format
        // version EXTERNAL_BUCKET_VERSION), and optional placement on cheaper-storage tier via
        // resolveExternalBucketPath() which returns <override>/<dbName>.
        final int pageSize = schema.getDatabase().getConfiguration()
            .getValueAsInteger(GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_DEFAULT_PAGE_SIZE);
        // Unwrap to the embedded LocalDatabase: schema.getDatabase() can be the HA wrapper
        // (e.g. RaftReplicatedDatabase) when this method runs after HA is enabled. Issue #4144.
        final LocalDatabase localDb = (LocalDatabase) ((DatabaseInternal) schema.getDatabase()).getEmbedded();
        final String overridePath = localDb.resolveExternalBucketPath();
        external = schema.createBucket(extName, pageSize, overridePath, LocalBucket.EXTERNAL_BUCKET_VERSION);
      }
      external.setPurpose(LocalBucket.Purpose.EXTERNAL_PROPERTY);
      return external.getFileId();
    });
    final LocalBucket external = schema.getBucketById(externalBucketId, false);
    if (external != null)
      schema.involvedBucketAttached(this, external);
  }

  /**
   * Drops paired external-property buckets that no longer back any record (typical case: a REBUILD TYPE that
   * moved every value back inline because the EXTERNAL flag was just toggled off). Skips buckets that still
   * hold records so we never lose data; those point at persistent corruption and need investigation.
   * <p>
   * <b>Preconditions (caller-enforced).</b>
   * <ol>
   *   <li>{@code !hasExternalProperties()} - the type no longer has any EXTERNAL property to write into the
   *       bucket. Without this, a concurrent insert could legitimately write into the bucket between the
   *       {@code count() == 0} check and {@code dropBucket}.</li>
   *   <li>No transaction is active (or any active transaction has been committed before this call). The
   *       {@code count()} read consults pageManager state that has not yet flushed dirty pages from a still-open
   *       transaction, so an open tx can hide records from this method and lead to a data-losing drop.</li>
   * </ol>
   * The current production caller ({@code RebuildTypeStatement}) only invokes this on the
   * {@code implicitTx == true} path, after committing its own transaction, so both preconditions are met.
   * Any new caller MUST honour both, or restructure to take a schema-level write lock that blocks inserts
   * for the duration of the count-then-drop sequence.
   * <p>
   * With an external bucket that was not found when the database was opened, every record of its primary bucket is read, up to the first
   * that still points to it.
   */
  public void reclaimEmptyExternalBuckets() {
    // Fail-fast on precondition #1 from the javadoc. A no-op return would silently mask the bug; throwing
    // surfaces it during development AND production. The cost is one O(1) atomic read on a hot path that
    // only runs after schema mutations and REBUILD TYPE, so it is negligible.
    if (hasExternalProperties())
      throw new IllegalStateException(
          "reclaimEmptyExternalBuckets() requires !hasExternalProperties() but type '" + name + "' still has at"
              + " least one EXTERNAL property. Calling this with EXTERNAL properties present would race with"
              + " concurrent inserts that legitimately write into the bucket between the count() check and"
              + " dropBucket(). Drop the EXTERNAL flag on every property of the type before reclaiming.");
    // The TOCTOU window between count() == 0 and dropBucket() is closed when the caller honours the second
    // precondition (no active transaction). With the EXTERNAL flag off, no new code path will write into
    // these buckets; with no in-flight tx, no queued update can have a record waiting to flush either.
    // Use an explicit throw instead of `assert`: production JVMs run without -ea, and a violation here can
    // lose data (we'd drop a bucket that has a queued tx record about to flush into it). Same pattern as
    // the hasExternalProperties() guard two lines above.
    // isTransactionActive() is on the Database interface; calling it directly avoids the
    // unsafe (LocalDatabase) cast that fails when the database is HA-wrapped. Issue #4144.
    if (schema.getDatabase().isTransactionActive())
      throw new IllegalStateException(
          "reclaimEmptyExternalBuckets() requires no active transaction but one is open on database '"
              + schema.getDatabase().getName() + "'. Queued record updates have not flushed yet, so the"
              + " count() check could miss records about to land in the bucket and we'd drop it under them."
              + " Commit (or rollback) the active transaction before calling reclaimEmptyExternalBuckets().");
    // A BUCKET THAT WAS NOT FOUND IS GIVEN UP ONLY WHEN NO RECORD POINTS TO IT ANY MORE (ISSUE #16270). THE RECORDS ARE ASKED, NOT THE
    // REBUILD: IT DOES NOT REACH A DETACHED BUCKET, AND GOES ON PAST A RECORD IT COULD NOT WRITE
    for (final Integer primaryBucketId : missingExternalBucketByPrimaryBucketId.keySet())
      if (!hasUnreadableExternalValues(primaryBucketId))
        missingExternalBucketByPrimaryBucketId.remove(primaryBucketId);
    final List<Integer> toDrop = new ArrayList<>();
    for (final Map.Entry<Integer, Integer> entry : externalBucketIdByPrimaryBucketId.entrySet()) {
      final LocalBucket extBucket = schema.getBucketById(entry.getValue(), false);
      if (extBucket == null || extBucket.count() == 0L)
        toDrop.add(entry.getKey());
    }
    if (toDrop.isEmpty()) {
      schema.saveConfiguration();
      return;
    }
    // ONE FRAME FOR THE UNPAIRING AND THE DROPS: the unpairing changes which buckets this type involves, and outside a frame
    // it ran without the database write lock, while the frame of another thread could be rebuilding the bucket maps from the
    // types. That rebuild read the pair, this thread removed it and marked the maps stale, and the rebuild published the pair
    // and reset the mark: the dropped-to-be bucket went on answering to this type, and the next refresh of the other frame
    // found maps that differ from the types (issue #13736). Inside the frame this thread is the one that publishes the maps
    // (issue #13696), and the frame saves the schema once when it ends
    recordFileChanges(() -> {
      for (final Integer primaryBucketId : toDrop) {
        final Integer extBucketId = externalBucketIdByPrimaryBucketId.remove(primaryBucketId);
        if (extBucketId == null)
          continue;
        schema.bucketMembershipChanged();
        final LocalBucket extBucket = schema.getBucketById(extBucketId, false);
        if (extBucket != null)
          schema.dropBucket(extBucket.getName());
      }
      return null;
    });
  }

  /** Whether a record of the bucket cannot be read whole, as one with a value in an external bucket that was not found cannot. */
  private boolean hasUnreadableExternalValues(final int primaryBucketId) {
    final LocalBucket primary = schema.getBucketById(primaryBucketId, false);
    if (primary == null)
      return false;
    final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
    final AtomicBoolean unreadable = new AtomicBoolean();
    database.begin();
    try {
      primary.scan((rid, view) -> {
        // A DAMAGED RECORD IS READ WITHOUT AN ERROR, AND CAN STILL POINT TO THE BUCKET
        final String[] damage = new String[1];
        ((ImmutableDocument) database.getRecordFactory().newImmutableRecord(database, this, rid, view, null)).toMapReportingDamage(damage);
        if (damage[0] == null)
          return true;
        unreadable.set(true);
        return false;
      }, (rid, exception) -> {
        unreadable.set(true);
        return false;
      });
    } catch (final SecurityException e) {
      // NOT ALLOWED TO LOOK
      return true;
    } finally {
      database.rollback();
    }
    return unreadable.get();
  }

  /**
   * Keeps the declaration of an external bucket whose file was not found. Usually arcadedb.externalPropertyBucketPath is not set, or
   * names another directory than the one the bucket was created in: the mismatch is reported here, and by every read and write of a
   * value of the bucket.
   */
  private void externalBucketNotFound(final LocalBucket primary, final String externalName) {
    missingExternalBucketByPrimaryBucketId.put(primary.getFileId(), externalName);
    LogManager.instance().log(this, Level.SEVERE,
        """
        Cannot find external bucket '%s' for type '%s' primary bucket '%s'. If the bucket was tiered to a \
        secondary path, set 'arcadedb.externalPropertyBucketPath' to the same value used at creation \
        time before reopening the database. EXTERNAL property reads and writes on this type will fail until fixed.""",
        null, externalName, name, primary.getName());
  }

  /** True when a bucket holding EXTERNAL values is not in the directory of the database, or was not found: an open can miss it. */
  boolean keepsExternalBucketsElsewhere() {
    if (!missingExternalBucketByPrimaryBucketId.isEmpty())
      return true;
    if (externalBucketIdByPrimaryBucketId.isEmpty())
      return false;
    for (final LocalBucket external : getExternalBuckets())
      if (!ExternalBucketFiles.isInDirectory(external.getOSFile(), schema.getDatabase().getDatabasePath()))
        return true;
    return false;
  }

  /**
   * Re-applies EXTERNAL_PROPERTY purpose (transient on {@link LocalBucket}) and rebuilds the map from JSON at
   * load time. After processing the JSON-driven entries, runs a name-based heuristic sweep over this type's
   * primary buckets: for any primary bucket whose paired '<primary>_ext' sibling exists in the schema's
   * bucketMap but was missing from the JSON (corruption, partial migration, JSON edited by hand), adopt the
   * sibling as the external bucket and tag its purpose. Without this fallback the {@code purpose} field would
   * default to {@code PRIMARY}, the DML write guard ({@code LocalDatabase.createRecordNoLock}) would let users
   * target the bucket directly, and an INSERT could corrupt internal payload bytes. Adoption is refused for
   * any '_ext' bucket that bucketId2TypeMap already claims as another type's primary bucket.
   */
  void restoreExternalBuckets(final Map<String, String> primaryNameToExternalName) {
    externalBucketIdByPrimaryBucketId.clear();
    missingExternalBucketByPrimaryBucketId.clear();
    schema.bucketMembershipChanged();
    for (final Map.Entry<String, String> entry : primaryNameToExternalName.entrySet()) {
      final LocalBucket primary = schema.lookupBucket(entry.getKey());
      final LocalBucket external = schema.lookupBucket(entry.getValue());
      if (primary == null) {
        LogManager.instance()
            .log(this, Level.WARNING, "Cannot restore external bucket mapping for type '%s': primary bucket '%s' not found",
                null, name, entry.getKey());
        continue;
      }
      if (external == null) {
        externalBucketNotFound(primary, entry.getValue());
        continue;
      }
      external.setPurpose(LocalBucket.Purpose.EXTERNAL_PROPERTY);
      externalBucketIdByPrimaryBucketId.put(primary.getFileId(), external.getFileId());
    }

    // Heuristic recovery: for every primary bucket of this type that does NOT yet have a paired entry in
    // externalBucketIdByPrimaryBucketId, look for '<primaryName>_ext' in bucketMap and adopt it. Defends
    // against schema.json missing the externalBuckets key (corruption, migration from an older snapshot, or
    // a hand-edit). Refuses to adopt if the candidate is already registered as another type's primary
    // bucket (bucketId2TypeMap is authoritative; the field-level Purpose is transient and unreliable here).
    for (final Bucket primaryBucket : buckets) {
      if (externalBucketIdByPrimaryBucketId.containsKey(primaryBucket.getFileId()))
        continue;
      final String candidateName = InternalBucketNaming.externalPropertyBucketName(primaryBucket.getName());
      final LocalBucket candidate = schema.lookupBucket(candidateName);
      if (candidate == null)
        continue;
      if (schema.getTypeByBucketId(candidate.getFileId()) != null) {
        // candidate is some other type's primary bucket; refuse to repurpose, just log so the operator sees it.
        LogManager.instance().log(this, Level.WARNING,
            """
            Heuristic recovery for type '%s': bucket '%s' looks like a paired external bucket by name but is\
             already a primary bucket of another user type. Skipping adoption.""",
            null, name, candidateName);
        continue;
      }
      candidate.setPurpose(LocalBucket.Purpose.EXTERNAL_PROPERTY);
      externalBucketIdByPrimaryBucketId.put(primaryBucket.getFileId(), candidate.getFileId());
      LogManager.instance().log(this, Level.WARNING,
          """
          Heuristic recovery for type '%s': adopted bucket '%s' as the external-property bucket for primary\
           '%s'. The schema.json was missing the matching externalBuckets entry; it will be re-saved on\
           the next schema mutation.""",
          null, name, candidateName, primaryBucket.getName());
    }
  }

  protected void removeBucketInternal(final Bucket bucket) {
    if (!buckets.contains(bucket))
      throw new SchemaException("Cannot remove the bucket '" + bucket.getName() + "' to the type '" + name
          + "', because the bucket is not associated to the type '" + getName() + "'");

    // issue #10421: the sub-indexes on the bucket are dropped after it is detached, and a refusal from one of them left the
    // bucket detached with the sub-indexes before it gone and the ones after it pointing at a bucket the type no longer has.
    // Their files are probed, and their locks taken once, before anything changes; the drops below re-acquire what is held
    final List<Integer> subIndexFiles = new ArrayList<>();
    final List<IndexInternal> subIndexes = new ArrayList<>();
    for (final TypeIndex idx : getAllIndexes(true))
      for (final IndexInternal subIndex : idx.getIndexesOnBuckets())
        if (subIndex.getAssociatedBucketId() == bucket.getFileId()) {
          subIndexFiles.addAll(subIndex.getFileIds());
          subIndexes.add(subIndex);
        }
    schema.executeDroppingFiles("remove the bucket '" + bucket.getName() + "' from the type '" + name + "'", subIndexFiles, subIndexFiles,
        subIndexes, () -> {
          detachBucketAndDropItsSubIndexes(bucket);
          return null;
        });
  }

  private void detachBucketAndDropItsSubIndexes(final Bucket bucket) {
    // Symmetric to addBucketInternal: shrinking the bucket count under a partitioned strategy
    // also invalidates the modulus. Skip on an empty type so a no-op rebuild isn't requested
    // and a needless schema save isn't triggered. Use the typed setter so the
    // schema-save-on-transition contract fires consistently (see setNeedsRepartition Javadoc).
    if (bucketSelectionStrategy instanceof PartitionedBucketSelectionStrategy) {
      partitioningChanged();
      if (hasAnyRecord())
        setNeedsRepartition(true);
    }

    buckets = CollectionUtils.removeFromUnmodifiableList(buckets, bucket);
    cachedPolymorphicBuckets = CollectionUtils.removeFromUnmodifiableList(cachedPolymorphicBuckets, bucket);

    bucketIds = CollectionUtils.removeFromUnmodifiableList(bucketIds, bucket.getFileId());
    cachedPolymorphicBucketIds = CollectionUtils.removeFromUnmodifiableList(cachedPolymorphicBucketIds, bucket.getFileId());
    schema.bucketDetached(this, bucket);

    // SYMMETRIC TO addBucketInternal: A BUCKET BELONGS TO EXACTLY ONE TYPE, SO ONCE IT IS DETACHED FROM THIS TYPE NO
    // SUPER TYPE CAN REACH IT ANY LONGER AND EVERY POLYMORPHIC CACHE UP THE TREE MUST DROP IT (ISSUE #5297).
    if (!superTypes.isEmpty()) {
      final List<Bucket>  removedBuckets   = List.of(bucket);
      final List<Integer> removedBucketIds = List.of(bucket.getFileId());
      updateSuperTypesPolymorphicBucketsCache(false, removedBuckets, removedBucketIds);
    }

    // SYMMETRIC TO addBucketInternal: REBIND THE STRATEGY SO ITS CACHED BUCKET COUNT (E.G. RoundRobinBucketSelectionStrategy.total)
    // TRACKS THE SHRUNK LIST. WITHOUT THIS THE STRATEGY CAN STILL HAND OUT AN INDEX ONE PAST THE NEW LAST BUCKET (ISSUE #6380).
    bucketSelectionStrategy.setType(this);

    // AUTOMATICALLY DROP THE INDEX ON THE REMOVED BUCKET (INCLUDING INHERITED INDEXES FROM PARENT TYPES)
    final Collection<TypeIndex> existentIndexes = getAllIndexes(true);

    if (!existentIndexes.isEmpty()) {
      schema.getDatabase().transaction(() -> {
        for (TypeIndex idx : existentIndexes) {
          for (IndexInternal subIndex : idx.getIndexesOnBuckets())
            if (subIndex.getAssociatedBucketId() == bucket.getFileId())
              schema.dropIndex(subIndex.getName());
        }
      });
    }
  }

  @Override
  public boolean hasBucket(final String bucketName) {
    for (final Bucket b : buckets)
      if (b.getName().equals(bucketName))
        return true;
    return false;
  }

  @Override
  public int getFirstBucketId() {
    return buckets.getFirst().getFileId();
  }

  /**
   * Whether this type is {@code type} or one of its sub types, {@code type} being the name a statement used: the type's name or one
   * of its aliases, as {@link #instanceOf(String)} matches. The query filters ask this with the name of their target, and an alias
   * left out here made every record an index returned for {@code FROM <alias>} fail the filter (issue #12968).
   */
  @Override
  public boolean isSubTypeOf(final String type) {
    if (type == null)
      return false;

    if (isOrIsAliasedAs(type))
      return true;
    if (superTypes.isEmpty())
      return false;
    // each type above this one once, whatever the number of paths that lead up to it
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      if (lineage[i].isOrIsAliasedAs(type))
        return true;
    return false;
  }

  private boolean isOrIsAliasedAs(final String type) {
    if (type.equalsIgnoreCase(getName()))
      return true;
    // most types have no alias: no iterator for them, this runs once per record a type filter reads
    final Set<String> aliases = this.aliases;
    if (!aliases.isEmpty())
      for (final String alias : aliases)
        if (type.equalsIgnoreCase(alias))
          return true;
    return false;
  }

  /**
   * Whether this type is {@code type} or one of its sub types, by identity: no name is read, so a concurrent
   * {@code ALTER TYPE ... NAME}, which publishes the new name while the type still answers to the old one, cannot make the answer
   * depend on which of the two names a comparison read (issue #12758).
   */
  public boolean inheritsFrom(final DocumentType type) {
    if (type == this)
      return true;
    if (superTypes.isEmpty())
      return false;
    // each type above this one once, as isSubTypeOf walks it: a recursion over superTypes visits a shared ancestor once per path
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      if (lineage[i] == type)
        return true;
    return false;
  }

  @Override
  public boolean isSuperTypeOf(final String type) {
    if (type == null)
      return false;

    if (type.equalsIgnoreCase(getName()))
      return true;
    if (subTypes.isEmpty())
      return false;
    // each type below this one once, whatever the number of paths that lead down to it
    return TypeHierarchy.anySubType(this, subType -> type.equalsIgnoreCase(subType.getName()));
  }

  @Override
  public Set<String> getCustomKeys() {
    return Collections.unmodifiableSet(custom.keySet());
  }

  @Override
  public Object getCustomValue(final String key) {
    return custom.get(key);
  }

  @Override
  public Object setCustomValue(final String key, final Object value) {
    checkForSchemaMutation();
    if (SchemaValueNesting.isTooDeep(value))
      throw SchemaValueNesting.refusal("the custom value '" + key + "' of type '" + name + "'");
    requireCustomValueSize(key, value);
    return recordFileChanges(() -> {
      // Again under the lock: the value it replaces may be another one by now
      requireCustomValueSize(key, value);
      final Map<String, Object> copy = new HashMap<>(custom);
      final Object previous = value == null ? copy.remove(key) : copy.put(key, value);
      custom = Collections.unmodifiableMap(copy);
      return previous;
    }, () -> SchemaValueSize.ofEntry(key, value) - SchemaValueSize.ofEntry(key, custom.get(key)));
  }

  /** Not for the load: a value a schema file already holds is restored as it is, whatever its size. */
  private void requireCustomValueSize(final String key, final Object value) {
    if (!schema.isReadingFromFile())
      SchemaValueSize.requireWithinLimit("the custom value '" + key + "' of type '" + name + "'", key, value, custom.get(key));
  }

  /** What setting {@code values}, a null value removing its key, adds to the schema document, negative when it removes some. */
  long growthOfCustomValues(final Map<String, Object> values) {
    return AbstractProperty.growthOfCustomValues(custom, values);
  }

  /**
   * Sets every custom value of {@code values}, a null value removing its key, as {@link #setCustomValue} called on each entry
   * would, in one copy of the map and one schema frame: called per value, each call copies the whole map and opens a frame of its
   * own, so n values cost n^2 / 2 map insertions under the database write lock (issue #14831).
   * <p>
   * Every value is checked before the first one is set: a refusal leaves the custom values as they were.
   */
  public void setCustomValues(final Map<String, Object> values) {
    checkForSchemaMutation();
    for (final Map.Entry<String, Object> entry : values.entrySet())
      if (SchemaValueNesting.isTooDeep(entry.getValue()))
        throw SchemaValueNesting.refusal("the custom value '" + entry.getKey() + "' of type '" + name + "'");
    for (final Map.Entry<String, Object> entry : values.entrySet())
      requireCustomValueSize(entry.getKey(), entry.getValue());
    putCustomValues(values, true);
  }

  /**
   * As {@link #setCustomValues}, for values the type had before a statement that is taken back: they are not checked again, because
   * one a database already held can be larger or nested deeper than a new one may be.
   */
  public void restoreCustomValues(final Map<String, Object> values) {
    checkForSchemaMutation();
    putCustomValues(values, false);
  }

  private void putCustomValues(final Map<String, Object> values, final boolean checkSize) {
    if (values.isEmpty())
      return;
    recordFileChanges(() -> {
      if (checkSize)
        // Again under the lock: the values they replace may be others by now
        for (final Map.Entry<String, Object> entry : values.entrySet())
          requireCustomValueSize(entry.getKey(), entry.getValue());
      custom = AbstractProperty.withCustomValues(custom, values);
      return null;
    }, () -> growthOfCustomValues(values));
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject type = new JSONObject();

    final String kind;
    if (this instanceof LocalTimeSeriesType)
      kind = "t";
    else if (this instanceof LocalVertexType)
      kind = "v";
    else if (this instanceof LocalEdgeType edgeType) {
      kind = "e";
      if (!edgeType.isBidirectional())
        type.put("bidirectional", false);
      // Both default to false, so only write them when set: an older engine reading this schema simply ignores the
      // keys, and a schema written before the flags existed reads back with both off.
      if (edgeType.isLightweight())
        type.put("lightweight", true);
      if (edgeType.isUnique())
        type.put("unique", true);
    } else
      kind = "d";
    type.put("type", kind);

    final String[] parents = new String[getSuperTypes().size()];
    for (int i = 0; i < parents.length; ++i)
      parents[i] = getSuperTypes().get(i).getName();
    type.put("parents", parents);

    final List<Bucket> originalBuckets = getBuckets(false);
    final String[] buckets = new String[originalBuckets.size()];
    for (int i = 0; i < buckets.length; ++i)
      buckets[i] = originalBuckets.get(i).getName();

    type.put("buckets", buckets);

    if (!externalBucketIdByPrimaryBucketId.isEmpty() || !missingExternalBucketByPrimaryBucketId.isEmpty()) {
      // PRIMARY BUCKET NAME -> EXTERNAL BUCKET NAME. NAMES (NOT IDS) ARE PERSISTED FOR HUMAN READABILITY AND
      // BECAUSE FILE IDS CAN BE REMAPPED ON FILE MIGRATION (LocalSchema.migratedFileIds).
      // NAME DEPENDENCY: this serialised mapping is keyed by string. ArcadeDB does not currently expose a
      // user-level RENAME BUCKET command, so the names are stable in practice. If a future feature lets a
      // user rename a bucket, the rename code MUST update both sides of this mapping (or it will go stale on
      // restart, and restoreExternalBuckets() will log SEVERE for the missing entry). Same constraint applies
      // to the external bucket itself: its file name carries the primary's name + "_ext" suffix.
      // TODO(rename-bucket): when a user-level RENAME BUCKET is introduced (see LocalSchema), it MUST also
      // (a) re-key this map's primary entry, (b) rename the paired '<oldName>_ext' bucket file to
      // '<newName>_ext' to keep the naming convention consistent, and (c) re-save the schema so the JSON
      // mirrors the new state. A grep for "TODO(rename-bucket)" surfaces every site that needs updating.
      // Name order, like every map in the schema file: see LocalSchema.toJSON().
      final Map<String, String> extBucketNames = new TreeMap<>();
      for (final Map.Entry<Integer, Integer> e : externalBucketIdByPrimaryBucketId.entrySet()) {
        final LocalBucket primary = schema.getBucketById(e.getKey(), false);
        final LocalBucket external = schema.getBucketById(e.getValue(), false);
        if (primary != null && external != null)
          extBucketNames.put(primary.getName(), external.getName());
      }
      // The ones the load did not find stay declared, or the next save would drop them for good (issue #16270)
      for (final Map.Entry<Integer, String> e : missingExternalBucketByPrimaryBucketId.entrySet()) {
        final LocalBucket primary = schema.getBucketById(e.getKey(), false);
        if (primary != null)
          extBucketNames.put(primary.getName(), e.getValue());
      }
      type.put("externalBuckets", new JSONObject(extBucketNames));
    }

    // Sorted: the set is a Set.copyOf() whose iteration order is salted per JVM, so writing it as is would make schema.json
    // differ byte-wise between nodes holding the same aliases (issue #8924).
    final String[] aliasNames = aliases.toArray(new String[0]);
    Arrays.sort(aliasNames);
    type.put("aliases", aliasNames);

    final JSONObject propertiesJSON = new JSONObject();
    type.put("properties", propertiesJSON);

    // Properties, indexes and custom values in name order, like every map in the schema file: see LocalSchema.toJSON().
    final Map<String, JSONObject> propertiesByName = new TreeMap<>();
    // a property the last load could not create keeps its definition until one is declared under its name (#11301)
    for (final Map.Entry<String, JSONObject> entry : unrestorableProperties.entrySet())
      propertiesByName.put(entry.getKey(), entry.getValue().copy());
    for (final Map.Entry<String, Property> entry : properties.entrySet())
      propertiesByName.put(entry.getKey(), entry.getValue().toJSON());
    for (final Map.Entry<String, JSONObject> entry : propertiesByName.entrySet())
      propertiesJSON.put(entry.getKey(), entry.getValue());

    final JSONObject indexes = new JSONObject();
    type.put("indexes", indexes);

    final BucketSelectionStrategy strategy = getBucketSelectionStrategy();
    if (!RoundRobinBucketSelectionStrategy.NAME.equals(strategy.getName()))
      // WRITE ONLY IF NOT DEFAULT
      type.put("bucketSelectionStrategy", strategy.toJSON());

    // Persist the repartition flag only when set, so the default case adds nothing to schema.json.
    // Loaded back in LocalSchema after the strategy itself is restored.
    if (needsRepartition.get())
      type.put("needsRepartition", true);

    final Map<String, JSONObject> indexesByFileName = new TreeMap<>();
    for (final TypeIndex i : getAllIndexes(false)) {
      // Persist a user-supplied TypeIndex name once per bucket entry (issue #4139). Stored on the
      // bucket-level JSON because that is what {@link LocalSchema#load} iterates and feeds back to
      // {@link #addIndexInternal} via setMetadata. Kept on the TypeIndex itself so any non-LSM
      // implementation (HashIndex, FullText, Geo, Vector, ...) gets the manual name persisted without
      // needing each one's toJSON to know about it. Not detected by comparing the name with the derived
      // form: a type rename used to replace the manual name by the derived one, which that comparison
      // then took for no manual name at all, and the name was gone at the next load (issue #10751).
      final String custom = i.hasManualName() ? i.getName() : null;
      for (final IndexInternal entry : i.getIndexesOnBuckets()) {
        final JSONObject indexJSON = entry.toJSON();
        if (custom != null)
          indexJSON.put("typeIndexName", custom);
        LocalSchema.putLogicalIndexName(entry, indexJSON);
        if (entry.isAwaitingFill())
          indexJSON.put(LocalSchema.AWAITING_FILL, true);
        indexesByFileName.put(entry.getMostRecentFileName(), indexJSON);
      }
    }

    // An index the last load could not serve for a missing header page keeps its definition (issue #10046), until an index
    // on the same bucket and properties replaces it - which is what REBUILD INDEX or CREATE INDEX leaves behind.
    final Map<String, JSONObject> unavailable = schema.getUnavailableIndexDefinitions(name);
    if (!unavailable.isEmpty()) {
      final Set<String> served = new HashSet<>();
      for (final JSONObject indexJSON : indexesByFileName.values())
        served.add(bucketAndProperties(indexJSON));
      for (final Map.Entry<String, JSONObject> entry : unavailable.entrySet())
        if (!indexesByFileName.containsKey(entry.getKey()) && !served.contains(bucketAndProperties(entry.getValue())))
          indexesByFileName.put(entry.getKey(), entry.getValue());
    }

    for (final Map.Entry<String, JSONObject> entry : indexesByFileName.entrySet())
      indexes.put(entry.getKey(), entry.getValue());

    type.put("custom", new JSONObject(new TreeMap<>(custom)));
    return type;
  }

  /** The family is part of it: a type holds one index per family on the same properties, and neither replaces the other. */
  private static String bucketAndProperties(final JSONObject indexJSON) {
    final String kind = indexJSON.getString("type", "");
    final String family = kind.equalsIgnoreCase(Schema.INDEX_TYPE.COLUMNAR.name())
        || kind.equalsIgnoreCase(Schema.INDEX_TYPE.FULL_TEXT.name()) ? kind : "";
    return indexJSON.getString("bucket", "") + "|" + family + "|" + indexJSON.getJSONArray("properties", new JSONArray());
  }

  protected <RET> RET recordFileChanges(final Callable<Object> callback) {
    return schema.recordFileChanges(callback);
  }

  /** @param documentGrowth see {@link LocalSchema#recordFileChanges(Callable, LongSupplier)} */
  protected <RET> RET recordFileChanges(final Callable<Object> callback, final LongSupplier documentGrowth) {
    return schema.recordFileChanges(callback, documentGrowth);
  }

  /** The mappings {@link #ensureExternalBucketsRecursive} adds, for the buckets of this type and of the ones below it that have none. */
  long sizeOfMissingExternalBuckets() {
    long size = missingExternalBuckets();
    for (final DocumentType sub : TypeHierarchy.allSubTypes(this))
      size += ((LocalDocumentType) sub).missingExternalBuckets();
    return size;
  }

  private long missingExternalBuckets() {
    long size = 0L;
    for (final Bucket bucket : buckets)
      if (!externalBucketIdByPrimaryBucketId.containsKey(bucket.getFileId()))
        size += 2L * SchemaValueSize.of(bucket.getName()) + 32L;
    return size;
  }

  private static long sizeOfNames(final Set<String> names) {
    long size = 0L;
    for (final String name : names)
      size += SchemaValueSize.of(name) + 1L;
    return size;
  }

  private static long sizeOfNewProperty(final String propertyName, final String ofType) {
    return SchemaDocumentSize.PROPERTY_SIZE + SchemaValueSize.of(propertyName) + SchemaValueSize.of(ofType);
  }

  private long sizeOfProperty(final String propertyName) {
    final Property property = properties.get(propertyName);
    return property != null ? SchemaValueSize.ofEntry(propertyName, property.toJSON()) : 0L;
  }

  /** The definitions of the indexes of {@code type} and of its super types on {@code buckets} more buckets. */
  static long sizeOfIndexesOn(final LocalDocumentType type, final int buckets) {
    long size = 0L;
    for (final TypeIndex index : type.getAllIndexes(true))
      size += SchemaDocumentSize.ofIndex(index.getMetadata(), buckets);
    return size;
  }

  /**
   * Adds the buckets to, or removes them from, the polymorphic caches of this type and of every type above it, each once. Only the
   * incoming buckets are forwarded, symmetric with the removal: forwarding the whole cache would hand every ancestor the buckets it
   * already owns on every single update, which is O(tree) work per bucket and only stays correct because
   * {@code addAllToUnmodifiableList} deduplicates.
   */
  private void updatePolymorphicBucketsCache(final boolean add, final List<Bucket> buckets, final List<Integer> bucketIds) {
    for (final LocalDocumentType type : collectLineage(this, false))
      type.updateOwnPolymorphicBucketsCache(add, buckets, bucketIds);
  }

  /** As {@link #updatePolymorphicBucketsCache}, for the types above this one only: this type's own lists are already changed. */
  private void updateSuperTypesPolymorphicBucketsCache(final boolean add, final List<Bucket> buckets, final List<Integer> bucketIds) {
    final LocalDocumentType[] lineage = collectLineage(this, false);
    for (int i = 1; i < lineage.length; i++)
      lineage[i].updateOwnPolymorphicBucketsCache(add, buckets, bucketIds);
  }

  private void updateOwnPolymorphicBucketsCache(final boolean add, final List<Bucket> buckets, final List<Integer> bucketIds) {
    if (add) {
      cachedPolymorphicBuckets = CollectionUtils.addAllToUnmodifiableList(cachedPolymorphicBuckets, buckets);
      cachedPolymorphicBucketIds = CollectionUtils.addAllToUnmodifiableList(cachedPolymorphicBucketIds, bucketIds);
    } else {
      cachedPolymorphicBuckets = CollectionUtils.removeAllFromUnmodifiableList(cachedPolymorphicBuckets, buckets);
      cachedPolymorphicBucketIds = CollectionUtils.removeAllFromUnmodifiableList(cachedPolymorphicBucketIds, bucketIds);
    }
  }

  /**
   * The mirror image of {@link #linkSuperType}: severs the link in both directions, then has the former super type
   * rebuild its polymorphic bucket caches from what is still linked to it. Used by {@link #removeSuperType(DocumentType)}
   * and by {@link #addSuperTypeInternal} to hand a failed linkage back, so the two cannot drift apart.
   * <p>
   * The caches are REBUILT rather than subtracted from. Linking contributed this type's whole polymorphic subtree, so a
   * subtraction has to withdraw the same subtree, and withdrawing only the type's own buckets left every grandchild
   * visible in {@code SELECT FROM <ancestor>} after the link was gone (issue #6935). A subtraction of the subtree is not
   * right either: a bucket the former super type still reaches through another path (a diamond, where the subtree is
   * also linked to it directly or through a sibling) would be withdrawn although it still belongs there. Recomputing
   * from the surviving links is the only answer that is correct in both shapes, and a schema change is rare enough that
   * its O(tree) cost is not worth a cheaper rule that is wrong in one of them.
   */
  private void unlinkSuperType(final LocalDocumentType superType) {
    superTypes.remove(superType);
    superType.subTypes.remove(this);
    superType.rebuildPolymorphicBucketsCache();
    // THE INHERITED PROPERTIES CHANGED (#9997)
    schema.typesChanged();
  }

  /**
   * Recomputes {@link #cachedPolymorphicBuckets} and {@link #cachedPolymorphicBucketIds} from this type's own buckets and
   * the polymorphic caches of its sub types, in that order, then does the same up every super type, whose caches are
   * derived from this one. Each list is published as a fresh unmodifiable copy, the same copy-on-write contract the
   * lock-free readers of the two volatile fields rely on (issue #6678).
   * <p>
   * The order is load-bearing: a type's cache is read by its super types and never by its sub types, so a type is rebuilt
   * BEFORE every type above it, and the sub types' caches it reads are already final because the change that triggered the
   * rebuild happened above them, or, for a sub type that is itself on the way up, because it was rebuilt first. Rebuilding a
   * super type first would read a stale cache. Each type is rebuilt once, after every one of its sub types that is above this
   * type: a type reached through more than one of them is not rebuilt once per path.
   */
  private void rebuildPolymorphicBucketsCache() {
    // This type and every type above it, once each, every type before the types above it
    for (final LocalDocumentType type : collectLineage(this, true))
      type.rebuildOwnPolymorphicBucketsCache();
  }

  private void rebuildOwnPolymorphicBucketsCache() {
    final List<Bucket> polymorphicBuckets = new ArrayList<>(buckets);
    final List<Integer> polymorphicBucketIds = new ArrayList<>(bucketIds);
    // A DIAMOND HANDS THE SAME BUCKET OVER THROUGH MORE THAN ONE SUB TYPE: IT IS LISTED ONCE
    final Set<Bucket> seen = new HashSet<>(buckets);
    for (final LocalDocumentType subType : subTypes)
      for (final Bucket bucket : subType.cachedPolymorphicBuckets)
        if (seen.add(bucket)) {
          polymorphicBuckets.add(bucket);
          polymorphicBucketIds.add(bucket.getFileId());
        }

    cachedPolymorphicBuckets = Collections.unmodifiableList(polymorphicBuckets);
    cachedPolymorphicBucketIds = Collections.unmodifiableList(polymorphicBucketIds);
  }

  /**
   * Every refusal {@link #addSuperType(DocumentType, boolean)} can give before it changes anything, in one place so that the linkage
   * and the callers that must know BEFORE they change something ask the same questions: a caller that links several super types
   * asks them all before it links the first, so a refusal of the last leaves nothing linked (issue #10394).
   * <p>
   * Under the database write lock, as the linkage is: the checks walk the {@link #subTypes} lists {@code linkSuperType} mutates.
   *
   * @param newLinkage {@code false} for the callers that re-establish a linkage that already holds, which have nothing new to
   *                   validate and must still open a database written before a check existed (see
   *                   {@link #addSuperType(DocumentType, boolean)})
   */
  void checkCanAddSuperType(final LocalDocumentType superType, final boolean newLinkage) {
    checkSuperTypeFitsTheSchema(superType, newLinkage);

    // Last, being the one that reads the records: the stored records of this type and of its sub types must meet what they are about
    // to inherit, as CREATE PROPERTY and ALTER PROPERTY require of them (issue #12030). It stays after every structural refusal of
    // this method, a refusal of a link that closes a cycle included: it walks the polymorphic properties of the super type and the
    // polymorphic buckets of this type, which only an acyclic hierarchy can answer
    if (newLinkage)
      checkStoredRecordsMeetInheritedProperties(superType);
  }

  /**
   * The refusals of a new link to {@code superType} that are read off the schema alone, without reading a record, asked by a
   * statement that changes the type in several steps before it takes the first one (issue #15441): {@code ALTER TYPE T NAME Z,
   * SUPERTYPE +E} used to rename the type and then refuse the super type. The stored records are not read here: the linkage reads
   * them once, and a statement refused by them takes its earlier steps back.
   * <p>
   * Nothing for a type that is already linked, or for the type itself, which {@link #addSuperType(DocumentType)} accepts and ignores.
   * Public only because {@code ALTER TYPE}, in another package, asks; internal to the schema and the statements that change types,
   * not an API for applications.
   */
  public void checkSuperTypeFitsTheSchema(final DocumentType superType) {
    if (!(superType instanceof LocalDocumentType local) || equals(superType) || superTypes.contains(superType))
      return;
    // Under the database lock, as the linkage is: the checks walk the hierarchy a concurrent linkage changes
    ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance().executeInReadLock(() -> {
      checkSuperTypeFitsTheSchema(local, true);
      return null;
    });
  }

  /**
   * The refusals of {@link #addBucket} that are read off the schema before the bucket is attached, for the same caller and under the
   * same terms as {@link #checkSuperTypeFitsTheSchema(DocumentType)} (issue #15441): a bucket another type owns or keeps for its own
   * use.
   */
  public void checkBucketCanBeAttached(final Bucket bucket) {
    ((DatabaseInternal) schema.getDatabase()).getWrappedDatabaseInstance().executeInReadLock(() -> {
      schema.checkBucketIsFree(name, bucket);
      checkBucketCompanionsAreFree(bucket);
      return null;
    });
  }

  /**
   * Takes back the removal of a super type, for a change made of several steps that is refused after it (issues #15441, #15980): links
   * the super type again, with its indexes, and moves it back to the place it had among the super types, and this type back to the
   * place it had among the sub types of that super type. The order of the super types is the order their declarations are looked up in.
   * <p>
   * The link held until the caller removed it, so it is not validated as a new one: a link older than one of the checks
   * {@link #addSuperType(DocumentType)} makes would be refused and lost. For the same reason the bucket selection strategy of the
   * super type is not inherited again, over the one this type may have been given since.
   * <p>
   * Nothing for a link that stands where it was. Internal, as {@link #checkSuperTypeFitsTheSchema(DocumentType)}.
   */
  public void restoreSuperType(final DocumentType superType, final int position, final int subPosition) {
    checkForSchemaMutation();
    final LocalDocumentType former = (LocalDocumentType) superType;
    if (position == superTypes.indexOf(former) && subPosition == former.subTypes.indexOf(this))
      return;

    // Outside recordFileChanges, as addSuperType(DocumentType, boolean) explains
    try (final AsyncQuiesce asyncPaused = ((DatabaseInternal) schema.getDatabase()).quiesceAsync()) {
      recordFileChanges(() -> {
        if (!superTypes.contains(former))
          addSuperTypeInternal(former, true, true, false, null);

        final boolean moved = moveTo(superTypes, former, position);
        if (moveTo(former.subTypes, this, subPosition))
          // the polymorphic buckets of the super type follow the order of its sub types
          former.rebuildPolymorphicBucketsCache();
        else if (!moved)
          return null;
        // THE ORDER THE INHERITED PROPERTIES ARE FOUND IN CHANGED BACK
        schema.typesChanged();
        return null;
      });
    }
  }

  /** Whether {@code element} was not at {@code position} of {@code list} already. */
  private static <T> boolean moveTo(final List<T> list, final T element, final int position) {
    final List<T> order = new ArrayList<>(list);
    order.remove(element);
    order.add(Math.max(0, Math.min(position, order.size())), element);
    if (order.equals(list))
      return false;
    // One sort, one publication of the copy-on-write list: a lock-free reader never finds the element out of it
    list.sort(Comparator.comparingInt(order::indexOf));
    return true;
  }

  /**
   * Moves a bucket of this type back to the place it had among the type's buckets, for a statement that takes back the removal of
   * the bucket (issue #15441): attached again, it is the last one, and a partitioned strategy maps a key to a bucket by its place.
   * Internal, as {@link #checkSuperTypeFitsTheSchema(DocumentType)}.
   */
  public void restoreBucketPosition(final Bucket bucket, final int position) {
    checkForSchemaMutation();
    recordFileChanges(() -> {
      final int current = buckets.indexOf(bucket);
      if (current < 0 || current == position || position < 0 || position >= buckets.size())
        return null;
      final List<Bucket> reordered = new ArrayList<>(buckets);
      reordered.remove(current);
      reordered.add(position, bucket);
      final List<Integer> reorderedIds = new ArrayList<>(reordered.size());
      for (final Bucket b : reordered)
        reorderedIds.add(b.getFileId());

      buckets = Collections.unmodifiableList(reordered);
      bucketIds = Collections.unmodifiableList(reorderedIds);
      // the type's own buckets open its polymorphic list, and the lists of the types above are derived from it
      rebuildPolymorphicBucketsCache();
      bucketSelectionStrategy.setType(this);
      return null;
    });
  }

  /** Every refusal of {@link #checkCanAddSuperType} but the one that reads the stored records. */
  private void checkSuperTypeFitsTheSchema(final LocalDocumentType superType, final boolean newLinkage) {
    // FIRST, before anything below walks the hierarchy: a super type that is already this type or one of its sub types would close a
    // cycle, and every polymorphic walk over a cycle recurses until the stack overflows (issue #12028)
    checkNoCycle(superType);

    checkTimeSeriesHierarchy(superType);

    // A record of the sub type is a record of the super type, so both must store the same kind of record (issue #12029). Skipped for a
    // linkage that already holds, so a database written before the check still opens. After the time series check, which has a
    // message of its own for a TIMESERIES type (a document type) put under a vertex or an edge type
    if (newLinkage)
      checkSameRecordKind(name, getType(), superType);

    // final review C-I2: the super type's COLUMNAR indexes reach every bucket of this type and of its sub types, which must not hold
    // a COLUMNAR column on the same property already (a bucket projection keys its dictionaries by property). Skipped for a linkage
    // that already holds
    if (newLinkage)
      for (final TypeIndex incoming : superType.getAllIndexes(true))
        if (incoming.getType() == Schema.INDEX_TYPE.COLUMNAR) {
          final String property = Index.basePropertyName(incoming.getPropertyNames().getFirst());
          final TypeIndex existing = TypeColumnarIndexBuilder.findColumnarIndexReaching(this, property, incoming);
          if (existing != null)
            throw TypeColumnarIndexBuilder.columnarConflict("Cannot make type '" + name + "' a sub type of '" + superType.getName()
                + "', whose COLUMNAR index '" + incoming.getName() + "' would reach its buckets", existing, property);
        }

    // A lightweight edge type, this one or one below it, would inherit everything the super type carries, including a
    // MANDATORY or default-valued property that no lightweight edge can honour (#9846). Skipped for a linkage that already holds.
    if (newLinkage) {
      // Every row of this type would be answered by the view whose backing type it extends (issue #11204)
      schema.checkCanExtend(name, superType);

      final Property constraint = superType.findPropertyAppliedToEmptyRecord();
      if (constraint != null) {
        final LocalEdgeType lightweight = findLightweightEdgeTypeInSubtree();
        if (lightweight != null)
          LocalEdgeType.checkCanBeLightweight(lightweight.getName(), superType);
      }

      // A name the super type declares with another type than this type, or a type below it, does (issue #12732): the super type's
      // indexes would be propagated over buckets whose records hold the other kind of value. Before the stored records are read
      checkInheritedPropertiesKeepTheirKind(superType);
    }
  }

  /**
   * Refuses a super type that declares a property with another type (or another OF type) than a declaration this type, or a type below
   * it, already sees (issue #12732): the super type's indexes would be propagated over buckets whose records hold the other kind of
   * value, keyed by the super type's declaration, so lookups would miss them, an index kind the other declaration cannot hold (BY KEY,
   * BY ITEM, GEOSPATIAL) would fail to build or refuse every write, and two encodings that cannot be read as one another would corrupt
   * the index file. A property this type already sees through another path is nothing new: the re-attachment of a dropped type's sub
   * types links them to what they already inherit, and must not be refused for an overlap a database written before the check holds.
   * A same-kind overlap stays accepted, with the warning {@link #addSuperTypeInternal} logs.
   */
  private void checkInheritedPropertiesKeepTheirKind(final LocalDocumentType superType) {
    // By identity: getPolymorphicProperties() is a set by equals, where two declarations of one name and kind are one, and a separate
    // declaration of the same kind is a new overlap, which a declaration of another kind below this type can still refuse
    final Set<Property> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    collectDeclarationsAbove(seen, new HashSet<>());
    final Set<Property> inheritedDeclarations = Collections.newSetFromMap(new IdentityHashMap<>());
    superType.collectDeclarationsAbove(inheritedDeclarations, new HashSet<>());

    // A declaration already seen adds nothing, unless the link brings an index on its name this type does not reach yet: that index
    // is about to be propagated over the buckets of this type and of the types below it, which have to hold its kind
    final Set<String> newlyIndexedNames = new HashSet<>();
    final Collection<TypeIndex> reachedAlready = getAllIndexes(true);
    for (final TypeIndex index : superType.getAllIndexes(true))
      if (!reachedAlready.contains(index))
        for (final String indexedName : index.getPropertyNames())
          newlyIndexedNames.add(Index.basePropertyName(indexedName));

    for (final Property inherited : inheritedDeclarations) {
      if (seen.contains(inherited) && !newlyIndexedNames.contains(inherited.getName()))
        continue;
      final Property otherKind = findDeclarationOfAnotherKind(inherited.getName(), inherited.getType(), inherited.getOfType(), null);
      if (otherKind != null)
        throw new SchemaException("Cannot make type '" + name + "' a sub type of '" + superType.getName() + "', which declares the property '"
            + inherited.getName() + "' as " + describeKind(inherited.getType(), inherited.getOfType()) + otherKindReason(otherKind));
    }
  }

  /** Every declaration of this type and of the types above it, each type visited once. */
  private void collectDeclarationsAbove(final Set<Property> result, final Set<LocalDocumentType> visited) {
    if (!visited.add(this))
      return;
    result.addAll(properties.values());
    for (final LocalDocumentType superType : superTypes)
      superType.collectDeclarationsAbove(result, visited);
  }

  /**
   * Holds the stored records of this type, and of its sub types, against the properties {@code superType} would add to what they see
   * (issue #12030). A declaration this type already sees is not new to its records, and one whose name this type declares itself stays
   * shadowed by that declaration. Any other declaration is new, also when it is equal to one inherited from another super type (same
   * name and kind): the write path holds the records to both (#14766). A sub type that redeclares the name is passed over by
   * {@link ExistingRecordsCheck#requireInheritedDeclarations}.
   */
  private void checkStoredRecordsMeetInheritedProperties(final LocalDocumentType superType) {
    // By identity: a declaration of a sibling super type equal() to one this type already sees is a constraint of its own (#14766)
    final Set<Property> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    seen.addAll(getPolymorphicProperties());
    final List<Property> inherited = new ArrayList<>();
    for (final Property property : superType.getPolymorphicProperties())
      // a name this type declares itself stays governed by its own declaration
      if (!seen.contains(property) && !properties.containsKey(property.getName()))
        inherited.add(property);
    if (!inherited.isEmpty())
      ExistingRecordsCheck.requireInheritedDeclarations(schema.getDatabase(), this, superType.getName(), inherited);
  }

  /**
   * A type whose stored records are about to be held to declarations they are not held to now (issue #13177).
   *
   * @param type         the type, its own records only
   * @param declarations what its records start meeting, each declaration once
   */
  private record DeclarationsNewlyHeld(LocalDocumentType type, List<Property> declarations) {
  }

  /**
   * The declarations the stored records of this type, and of the types below it, would start being held to if {@code gone}, a
   * declaration of this type, were taken away by DROP PROPERTY or a rename, answered without making the change (issue #13177). A
   * declaration of a property shadows every declaration of the same name a walk up the super types meets only past it (#14766), so
   * taking it away leaves the records to meet the declaration it hid. The checks of the changes that ADD a declaration cannot see it,
   * and every later write to such a record fails, including updates that do not touch the property. DROP TYPE of an intermediate type
   * is held to the same by the linkage check of the reattachment of its sub types, and removing a super type link only removes paths
   * up the hierarchy, so it never makes a declaration newly held.
   * <p>
   * Each type is asked what it is validated against now ({@link #getPolymorphicProperties()}) and what it would be validated against
   * without {@code gone}, by the same rule ({@link #collectPolymorphicProperties(LocalDocumentType[], Property)}). A declaration of the
   * second that is not in the first, by identity, is new to its records: by identity because two declarations of one name are distinct
   * constraints.
   */
  private List<DeclarationsNewlyHeld> findDeclarationsNewlyHeld(final Property gone) {
    // Only a declaration a walk up meets past this type can be un-shadowed: when no type above declares the name, no record of the
    // hierarchy is held to anything new, and the walk of the sub types is skipped
    if (!isDeclaredAbove(gone.getName()))
      return List.of();

    final List<DeclarationsNewlyHeld> result = new ArrayList<>();
    // A diamond reaches the same sub type through more than one path
    final Set<LocalDocumentType> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    final Deque<LocalDocumentType> toVisit = new ArrayDeque<>();
    toVisit.add(this);
    while (!toVisit.isEmpty()) {
      final LocalDocumentType type = toVisit.removeLast();
      if (!visited.add(type))
        continue;
      toVisit.addAll(type.subTypes);

      final Set<Property> held = Collections.newSetFromMap(new IdentityHashMap<>());
      held.addAll(type.getPolymorphicProperties());
      List<Property> newlyHeld = null;
      for (final Property property : collectPolymorphicProperties(type.getLineage(), gone))
        if (!held.contains(property)) {
          if (newlyHeld == null)
            newlyHeld = new ArrayList<>();
          newlyHeld.add(property);
        }
      if (newlyHeld != null)
        result.add(new DeclarationsNewlyHeld(type, newlyHeld));
    }
    return result;
  }

  /** Whether a type above this one, not this one itself, declares {@code propertyName}. */
  private boolean isDeclaredAbove(final String propertyName) {
    if (superTypes.isEmpty())
      return false;
    final LocalDocumentType[] lineage = getLineage();
    for (int i = 1; i < lineage.length; i++)
      if (lineage[i].properties.containsKey(propertyName))
        return true;
    return false;
  }

  /**
   * Holds the stored records of every type in {@code newlyHeld} against the declarations they would start meeting, as {@code ALTER TYPE
   * ... SUPERTYPE +} does for the declarations it brings (issue #12030). Asked after every other refusal of the change, being the one
   * that reads the records, and before the change is made. The refusal is a {@code ValidationException} naming the first violating
   * record.
   *
   * @param refused what the change is, for the refusal: {@code "Cannot drop the property 'T.p'"}
   */
  private void requireStoredRecordsMeetDeclarationsNewlyHeld(final String refused, final List<DeclarationsNewlyHeld> newlyHeld) {
    for (final DeclarationsNewlyHeld held : newlyHeld)
      ExistingRecordsCheck.requireDeclarationsHeld(schema.getDatabase(), held.type(), held.declarations(),
          (document, violated, reason) -> refused + ": record " + document.getIdentity() + " violates the property '" + violated.getName()
              + "' of '" + ((AbstractProperty) violated).owner.getName() + "', which its type would be held to afterwards, " + reason
              + ". Fix or delete the non-conforming records first");
  }

  /**
   * Refuses a link that would close a cycle (issue #12028): {@code superType} is this type itself or already one of its sub types.
   */
  private void checkNoCycle(final LocalDocumentType superType) {
    if (superType.isSameOrSubTypeOf(this))
      throw new SchemaException("Cannot make type '" + name + "' a sub type of '" + superType.getName() + "': '" + superType.getName()
          + "' " + (superType == this ? "is the type itself" : "is already a sub type of '" + name + "'")
          + ", and a type hierarchy cannot have a cycle");
  }

  /**
   * Whether {@code ancestor} is this type itself or one of the types above it, answered by the identity of the type and not by its name:
   * {@link #isSubTypeOf(String)} compares names ignoring the case, and two types whose names differ only by case are two types. Each
   * type is visited once, so a lattice of diamonds costs its size and not its number of paths, and the walk ends even over a cycle.
   */
  boolean isSameOrSubTypeOf(final LocalDocumentType ancestor) {
    return isSameOrSubTypeOf(ancestor, new HashSet<>());
  }

  private boolean isSameOrSubTypeOf(final LocalDocumentType ancestor, final Set<LocalDocumentType> visited) {
    if (this == ancestor)
      return true;
    if (!visited.add(this))
      return false;
    for (final LocalDocumentType superType : superTypes)
      if (superType.isSameOrSubTypeOf(ancestor, visited))
        return true;
    return false;
  }

  /**
   * Refuses a super type that stores another kind of graph record, or a graph super type for a document type (issue #12029): a document
   * type under a vertex type is scanned as one of its vertices, an edge type under a vertex type the same, and openCypher fails on the
   * first such record it casts. A DOCUMENT super type stays legal for every kind: schemas use it to share properties (a vertex type
   * extending a document type), and a vertex or an edge is a document too, so a scan of the super type reads nothing it cannot hold.
   */
  private static void checkSameRecordKind(final String typeName, final byte recordKind, final DocumentType superType) {
    final byte superKind = superType.getType();
    if (superKind != recordKind && superKind != Document.RECORD_TYPE)
      throw new SchemaException("Cannot make the " + recordKindName(recordKind) + " type '" + typeName + "' a sub type of the "
          + recordKindName(superKind) + " type '" + superType.getName()
          + "': a type can only extend a document type or a type of its own kind");
  }

  private static String recordKindName(final byte recordKind) {
    return switch (recordKind) {
      case Vertex.RECORD_TYPE -> "vertex";
      case Edge.RECORD_TYPE -> "edge";
      default -> "document";
    };
  }

  /**
   * The refusals of {@link #checkCanAddSuperType} that a type NOT CREATED YET can already be told, so that {@link TypeBuilder} asks
   * them before it registers anything: a new type has no sub types and is no time series, so what is left is the super type being a
   * time series or a backing type (issue #11204), the super type storing another kind of record than the new type does (issue
   * #12029), and the new type being a LIGHTWEIGHT edge type that would inherit a property it cannot honour (issue #10394).
   * <p>
   * Public only because the {@code CREATE ... TYPE} statements, in another package, ask the same questions before they create the type;
   * internal to the schema and the statements that build types, not an API for applications.
   *
   * @param recordKind the kind of record the new type stores: {@link Document#RECORD_TYPE}, {@link Vertex#RECORD_TYPE} or
   *                   {@link Edge#RECORD_TYPE}
   */
  public static void checkSuperTypeOfNewType(final String typeName, final byte recordKind, final LocalDocumentType superType,
      final boolean lightweightEdge) {
    if (superType instanceof LocalTimeSeriesType)
      throw timeSeriesHierarchyRefusal(typeName, superType.getName(), superType.getName());
    checkSameRecordKind(typeName, recordKind, superType);
    superType.schema.checkCanExtend(typeName, superType);
    if (lightweightEdge)
      LocalEdgeType.checkCanBeLightweight(typeName, superType);
  }

  /**
   * Links {@code superType} above this type.
   *
   * @param createIndexes {@code true} for a NEW linkage, which is validated (time series hierarchy, a LIGHTWEIGHT edge type
   *                      below this one against the super type's MANDATORY or default-valued properties, issue #9846) and
   *                      propagates the super type's indexes. {@code false} marks the two callers that RE-ESTABLISH a linkage
   *                      that already holds - the schema load, which replays what was accepted when it was declared, and the
   *                      re-attachment of a dropped type's sub types to its parents, whose properties they already inherit
   *                      through it - so there is nothing new to validate or to build, and a database written before a check
   *                      existed must still open
   */
  DocumentType addSuperType(final DocumentType superType, final boolean createIndexes) {
    return addSuperType(superType, createIndexes, true, null);
  }

  /** {@code inheritStrategy} and {@code undo} as in {@link #addSuperTypeInternal}. */
  private DocumentType addSuperType(final DocumentType superType, final boolean createIndexes, final boolean inheritStrategy,
      final Deque<Runnable> undo) {
    checkForSchemaMutation();
    if (this.equals(superType))
      return this;

    if (superTypes.contains(superType))
      // ALREADY PARENT
      return this;

    // QUIESCED for the same reason TypeIndexBuilder and BucketIndexBuilder are (issue #6303, item 2), and taken HERE
    // rather than around the propagation itself: the barrier answers about the past, and a build needs the other half
    // too - that nothing WRITES during the scan - but recordFileChanges runs under the database WRITE LOCK, which is
    // the lock an async worker needs to commit its batch. Requested from inside it, the quiescence waits for workers
    // that cannot proceed until it returns, and gives up 60 seconds later.
    //
    // Only when there are indexes to propagate: the schema-load path passes createIndexes=false and scans nothing.
    // quiesceAsync() reads the executor field rather than calling async(), so a database that never touched the async
    // API does not grow a thread pool here, and it is reentrant, so a builder reached from below rides on this one.
    try (final AsyncQuiesce asyncPaused = createIndexes ?
        ((DatabaseInternal) schema.getDatabase()).quiesceAsync() : () -> {
    }) {
      addSuperTypeInternal(superType, createIndexes, false, inheritStrategy, undo);
    }

    return this;
  }

  /**
   * Applies the linkage, then the three steps that make being a subtype mean something - and hands the linkage back
   * if any of them refuses.
   * <p>
   * The ordering constraints below are load-bearing and are the checklist any change here has to keep:
   * <ul>
   *   <li>the async quiescence is taken by the CALLER, outside {@code recordFileChanges}: that runs under the
   *       database write lock, which is the lock an async worker needs to commit;</li>
   *   <li>{@link IndexBuilder#callerTransactionHasChangesIn} is asked BEFORE any transaction of ours opens, while the
   *       answer is still about the transaction that was already there;</li>
   *   <li>{@code created} is declared HERE, outside the propagation, because a step that refuses AFTER the indexes
   *       are committed still has to take them away;</li>
   *   <li>both lists are emptied on entry to the component transaction's lambda, which retries internally.</li>
   * </ul>
   *
   * @param restoring       {@code true} for {@link #restoreSuperType}, which puts back a link that held: only a cycle is refused
   * @param inheritStrategy {@code false} to leave the bucket selection strategy of this type alone
   * @param undo            receives what takes the link back, for a change made of several steps, or {@code null}
   */
  private void addSuperTypeInternal(final DocumentType superType, final boolean createIndexes, final boolean restoring,
      final boolean inheritStrategy, final Deque<Runnable> undo) {
    recordFileChanges(() -> {
      final LocalDocumentType embeddedSuperType = (LocalDocumentType) superType;
      if (superTypes.contains(embeddedSuperType))
        // LINKED BY ANOTHER THREAD WHILE THIS ONE WAITED FOR THE LOCK: not to be linked twice, nor a change of this call to take back
        return null;

      // Inside the callback, immediately before the mutation it guards: the checks walk the (mutable) subTypes list of this
      // type and every one below it, and linkSuperType is what mutates those same lists. Checked here, both are serialised by
      // the database write lock recordFileChanges takes; read any earlier and a concurrent addSuperType/removeSuperType
      // elsewhere in the hierarchy could structurally modify a list this walk is iterating, straight into a
      // ConcurrentModificationException.
      if (restoring)
        checkNoCycle(embeddedSuperType);
      else
        checkCanAddSuperType(embeddedSuperType, createIndexes);

      // CHECK FOR CONFLICT WITH PROPERTIES NAMES. Here for the same reason checkTimeSeriesHierarchy is, and the
      // reason it used to be outside the callback is that it only logs: getPolymorphicPropertyNames() recurses over
      // the super type's (mutable) superTypes lists, which linkSuperType/unlinkSuperType structurally modify, so a
      // walk outside the write lock can raise a ConcurrentModificationException out of an unrelated ALTER TYPE -
      // a spurious failure of a call that was going to succeed (issue #7918, the same exposure createProperty had).
      // A NEW linkage over a name declared with another type was refused by checkCanAddSuperType above (issue #12732): what is
      // left to warn about is a same-kind overlap, which is harmless.
      final Set<String> allProperties = getPropertyNames();
      for (final String p : superType.getPolymorphicPropertyNames())
        if (allProperties.contains(p))
          LogManager.instance()
              .log(this, Level.WARNING, "Property '" + p + "' is already defined in type '" + name + "' or one of the super types");

      if (undo != null)
        undo.push(() -> {
          if (superTypes.contains(embeddedSuperType))
            removeSuperType(embeddedSuperType);
        });
      linkSuperType(embeddedSuperType);

      // EVERYTHING THAT FOLLOWS THE LINKAGE IS GUARDED BY IT. Every step below can still refuse - a paired external
      // bucket that cannot be created, an index propagation that hits a duplicate, an inherited partition the
      // suitability check rejects for this subtype (#5637) - and a refusal that left the link standing would hand
      // back a type that IS a subtype, with none of what being one implies.
      //
      // Every sub-index the propagation attaches is recorded HERE, outside the propagation's own block, because the
      // steps that can refuse do not all come before it: a strategy the subtype cannot take (#5637) is raised AFTER
      // the indexes are committed and attached to the super type's wrapper, so a cleanup scoped to the propagation
      // would unlink the type and leave the super type's index pointing at buckets that are no longer its subtype's.
      final List<Index> created = new ArrayList<>();
      try {
        applyPostLinkageSteps(embeddedSuperType, createIndexes, inheritStrategy, created);
      } catch (final RuntimeException e) {
        // EVERY sub-index the propagation made goes, not only the ones that still had a build outstanding, and not
        // only when the propagation is what refused. It cannot hang off a transaction's error callback: inside a
        // JOINED transaction, LocalDatabase.transaction rethrows a NeedRetryException or a DuplicatedKeyException
        // immediately rather than calling it (#661), and a duplicate is exactly what this build can hit now that it
        // sees the caller's pending writes.
        for (final Index subIndex : created)
          IndexBuilder.dropPartiallyBuiltIndex(schema, subIndex);

        // THE LINK GOES BACK, which is what makes the refusal reach the caller at all: LocalDatabase.transaction
        // retries a DuplicatedKeyException once per key (#4959), and a retry that found the super type already linked would
        // return early, propagate nothing, and COMMIT - handing back a subtype whose index holds no entry for any of
        // its records.
        //
        // The paired external buckets ensureExternalBucketsRecursive may have created are deliberately left: they are
        // additive, idempotent, and reused by the next attempt.
        unlinkSuperType(embeddedSuperType);
        throw e;
      }
      // issue #12031: the views reading the super type gained this subtree's records
      MaterializedViewRefresher.refreshViewsOverHierarchyChange(schema, this, embeddedSuperType);

      return null;
    }, () -> SchemaValueSize.of(superType.getName()) + (createIndexes ?
        sizeOfIndexesOn((LocalDocumentType) superType, getBuckets(true).size()) :
        0L) + (((LocalDocumentType) superType).hasExternalProperties() ? sizeOfMissingExternalBuckets() : 0L));
  }

  /**
   * This type if it is a LIGHTWEIGHT edge type, otherwise the first type below it that is, or {@code null}. A lightweight
   * edge type inherits every property its super types carry, so a property that cannot live on one cannot live on any
   * type above it either (issue #9846). Walks the {@link #subTypes} lists that {@code linkSuperType}/{@code unlinkSuperType}
   * mutate under the database write lock, so it has to run under it too.
   */
  LocalEdgeType findLightweightEdgeTypeInSubtree() {
    return findLightweightEdgeTypeInSubtree(new HashSet<>());
  }

  /** A type reachable through more than one path (a diamond) is walked once, so a wide lattice costs its size, not its path count. */
  private LocalEdgeType findLightweightEdgeTypeInSubtree(final Set<LocalDocumentType> visited) {
    if (!visited.add(this))
      return null;

    if (this instanceof LocalEdgeType edgeType && edgeType.isLightweight())
      return edgeType;

    for (final LocalDocumentType subType : subTypes) {
      final LocalEdgeType found = subType.findLightweightEdgeTypeInSubtree(visited);
      if (found != null)
        return found;
    }
    return null;
  }

  /**
   * Refuses to make {@code property}, declared here, apply to a record that does not carry it - {@code MANDATORY} or
   * default-valued - while a LIGHTWEIGHT edge type below this one would inherit it: that edge has no record, so the
   * constraint would be declared and never applied (issue #9846). Called from the property setters inside the schema
   * session that publishes the change, so it is ordered against {@code addSuperType} and {@code CREATE EDGE TYPE ...
   * LIGHTWEIGHT} by the same lock.
   *
   * @param constraint {@code "MANDATORY"} or {@code "default-valued"}, for the message
   */
  void checkNoLightweightEdgeTypeBelow(final Property property, final String constraint) {
    // The schema load replays what was accepted when it was declared, and a database written before this check may hold the
    // combination: it must still open
    if (schema.getEmbedded().isReadingFromFile())
      return;

    final LocalEdgeType lightweight = findLightweightEdgeTypeInSubtree();
    if (lightweight != null)
      throw new SchemaException("Cannot make the property '" + name + "." + property.getName() + "' " + constraint
          + " because edge type '" + lightweight.getName() + "' is declared LIGHTWEIGHT and inherits it: a lightweight edge has no "
          + "record, so the constraint would never be applied to it. Declare the type without LIGHTWEIGHT, or keep the property "
          + ("MANDATORY".equals(constraint) ? "optional" : "without a default"));
  }

  /**
   * The in-memory linkage, and nothing else: the three lines {@link #unlinkSuperType} undoes, kept next to it so the
   * two stay symmetric. The super type receives this type's whole polymorphic subtree, which is what a polymorphic read
   * on it has to reach from now on.
   */
  private void linkSuperType(final LocalDocumentType superType) {
    superTypes.add(superType);
    superType.subTypes.add(this);
    superType.updatePolymorphicBucketsCache(true, cachedPolymorphicBuckets, cachedPolymorphicBucketIds);
    // THE INHERITED PROPERTIES CHANGED (#9997)
    schema.typesChanged();
  }

  /**
   * The three steps that follow the linkage, in the order they have to run. Each of them can refuse, and the caller's
   * guard is what turns a refusal into "as unlinked as it found it".
   *
   * @param inheritStrategy {@code false} to keep the bucket selection strategy of this type (step 3)
   * @param created accumulates every sub-index the propagation commits, so the caller can take them away whichever
   *                step refuses - including a step that comes after the propagation succeeded
   */
  private void applyPostLinkageSteps(final LocalDocumentType superType, final boolean createIndexes, final boolean inheritStrategy,
      final List<Index> created) {
    // 1. IF THE NEWLY-LINKED SUPERTYPE HAS ANY EXTERNAL PROPERTY (OWN OR INHERITED), THIS SUBTYPE MUST OWN PAIRED
    // EXTERNAL BUCKETS FOR ITS OWN PRIMARY BUCKETS, BECAUSE RECORDS OF THIS SUBTYPE LIVE IN THIS SUBTYPE'S BUCKETS.
    if (superType.hasExternalProperties())
      ensureExternalBucketsRecursive();

    // 2. CREATE INDEXES AUTOMATICALLY ON PROPERTIES DEFINED IN SUPER TYPES. The schema-load path passes
    // createIndexes=false: the sub-indexes are already on disk and are read back with the schema.
    if (createIndexes) {
      final Collection<TypeIndex> indexes = new ArrayList<>(getAllIndexes(true));
      indexes.removeAll(getAllIndexes(false));
      propagateSuperTypeIndexes(superType, indexes, created);
    }

    // 3. INHERIT THE BUCKET SELECTION STRATEGY FROM THE SUPER TYPE. The enclosing recordFileChanges saves the schema
    // when it completes, and that write carries this strategy, so the setter does not persist on its own.
    //
    // An inherited partition that is unsuitable for this subtype still refuses here, as it always has: what changed
    // with issue #5637 is that the refusal now arrives as the SchemaException the suitability check raises rather
    // than the IllegalArgumentException the binding used to throw. Checked against every caller of addSuperType -
    // CreateTypeAbstractStatement, AlterTypeStatement's SUPERTYPE branch, TypeBuilder, the Cypher Labels helper, and
    // LocalSchema's dropType re-attach - and none of them catches either type, so nothing distinguishes the two.
    // Neither is a CommandParsingException, so the HTTP status is unchanged too. (AlterTypeStatement's one catch
    // names both, but it guards the BucketSelectionStrategy branch, not this.)
    if (inheritStrategy
        && !superType.getBucketSelectionStrategy().getName().equalsIgnoreCase(getBucketSelectionStrategy().getName()))
      applyBucketSelectionStrategy(superType.getBucketSelectionStrategy().copy());
  }

  /**
   * Propagates the super type's indexes over THIS type's buckets, which already hold records - the whole difference
   * between this call site and the sibling in {@link #createBucket}, where the bucket has just been created and a scan
   * has nothing to miss. A caller that inserts and then links a super type in ONE transaction must get an index
   * covering those records; without the split below it gets one that is readable, reported healthy by
   * {@code CHECK DATABASE}, and answers the lookup it exists for with nothing (issues #6324 and #6359, item 1).
   *
   * @param created every component this commits, appended for the caller's cleanup: it owns them from the moment they
   *                exist, because the steps that can still refuse do not all come before this one
   */
  private void propagateSuperTypeIndexes(final LocalDocumentType superType, final Collection<TypeIndex> indexes,
      final List<Index> created) {
    // Decided BEFORE the transactions below, while the answer is still about the transaction that was already there -
    // see IndexBuilder#buildSharesCallerTransaction, which owns the predicate for every call site.
    //
    // Per index rather than once: a family that cannot share a caller's transaction keeps building in one go whatever
    // the caller holds, and does not see the caller's uncommitted writes. Every family can share it since issue #10438,
    // which made the vector ones join; the per-index test is kept so a family that cannot has the place to say so.
    final DatabaseInternal database = (DatabaseInternal) schema.getDatabase();
    // Asked about the buckets createSubIndexesFor builds over, this type's and its sub types': a caller that wrote only elsewhere
    // has nothing there for the build to see, so the build keeps a transaction of its own (issue #10450).
    final boolean callerTransactionHasChanges = IndexBuilder.callerTransactionHasChangesIn(database, cachedPolymorphicBuckets);

    // Two lists, because "has to be built later" and "has to be taken away if anything goes wrong" are not the same
    // set. An index family that cannot share the caller's transaction is built INLINE during component creation and
    // never reaches toBuild, so a cleanup keyed on toBuild alone would leave it behind, committed and attached to a
    // type relationship unlinkSuperType has just undone. Reachable whenever a super type carries both a vector index
    // and an ordinary one.
    final List<Index> toBuild = new ArrayList<>();

    try {
      // The COMPONENTS are created in a transaction of their OWN. The enclosing recordFileChanges writes the schema
      // entry that names each of them whatever the caller's transaction goes on to do, so the index FILES have to be
      // committed on the same terms: leaving a first page inside a caller's transaction that later rolls back would
      // leave the schema pointing at a file with no pages, which fails on the next write with "the file is invalid".
      database.transaction(() -> {
        // Emptied on entry, not on declaration: this transaction retries on its own (a NeedRetryException from a
        // concurrent schema mutation, and one retry per key of a DuplicatedKeyException, #4959), and a retry re-runs this
        // lambda from scratch. What a failed attempt created is already gone by then, see dropFailedAttempt below.
        created.clear();
        toBuild.clear();

        for (final TypeIndex index : indexes) {
          if (index.getType() == null)
            LogManager.instance().log(this, Level.WARNING,
                "Error on creating implicit indexes from super type '" + superType.getName() + "': key types is null");
          else
            createSubIndexesFor(index, callerTransactionHasChanges && index.getType().buildCanShareCallerTransaction(),
                created, toBuild);
        }
      }, false, txRetries(database), null, failure -> {
        dropFailedAttempt(created);
        toBuild.clear();
      });

      if (!toBuild.isEmpty())
        // The BUILD then joins the caller's transaction, because a scan reads the transaction it runs in: the pages
        // that transaction has modified first, the committed ones underneath. That is the only way it sees records
        // the caller has written and not yet committed, and it makes the entries commit, or roll back, with the
        // records they describe.
        database.transaction(() -> {
          for (final Index subIndex : toBuild)
            IndexBuilder.buildCreatedIndex(database, subIndex, IndexBuilder.BUILD_BATCH_SIZE, true, null);
        }, true);
    } catch (final RuntimeException e) {
      // The indexes and the LINK are both handed back by the caller's guard around the whole post-linkage region, not
      // from here: this is not the only step that can refuse after they exist. What is left here is naming which super
      // type's propagation the failure came out of - for every failure shape, not only IndexException. The build joins
      // the caller's transaction now, so it can fail with a DuplicatedKeyException raised on the caller's own pending
      // writes or with a NeedRetryException - neither of which is an IndexException, and both of which used to reach
      // the caller with no line saying which super type's propagation they came out of.
      LogManager.instance()
          .log(this, Level.WARNING, "Error on creating implicit indexes from super type '" + superType.getName() + "'", e);

      // A duplicate reaches the caller as the DuplicatedKeyException it is, whichever frame noticed it: the commit of the
      // component transaction raises it bare, an inline build that meets two records of this type holding one key raises it
      // from inside createBucketIndex, which wraps it in an IndexException
      throw asDuplicatedKeyIfOne(e);
    }
  }

  /**
   * Takes away what a failed attempt of the component transaction created, called after its rollback and before the
   * transaction retries or gives up (issue #11302). The components outlive the rollback - the schema registered them,
   * the transaction held only their pages - so a retry found the one it had built on every bucket, took it for a
   * component the bucket already carried, and committed nothing. A unique index propagated over a key the super type
   * already held was then attached EMPTY, with no page on disk, and the refusal {@link #addSuperTypeInternal} is written
   * for never came: the retry of a duplicate (#4959) succeeded by skipping the build it existed to repeat.
   */
  private void dropFailedAttempt(final List<Index> created) {
    for (final Index subIndex : created)
      IndexBuilder.dropPartiallyBuiltIndex(schema, subIndex);
    created.clear();
  }

  /** The {@link DuplicatedKeyException} in the cause chain of {@code failure}, or {@code failure} itself when there is none. */
  private static RuntimeException asDuplicatedKeyIfOne(final RuntimeException failure) {
    for (Throwable t = failure; t != null; t = t.getCause())
      if (t instanceof DuplicatedKeyException duplicate)
        return duplicate;
    return failure;
  }

  /** Runs one step of the clean-up of a refusal, attaching its failure to {@code refusal} instead of raising it. */
  private static void runCleanupStep(final RuntimeException refusal, final Runnable step) {
    try {
      step.run();
    } catch (final RuntimeException cleanupFailure) {
      refusal.addSuppressed(cleanupFailure);
    }
  }

  /** The number of attempts {@code database.transaction} makes by default, for the calls that also pass a callback. */
  private static int txRetries(final DatabaseInternal database) {
    return database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES);
  }

  /**
   * One super-type index, over every bucket of THIS type and of the types below it that does not already carry it: the whole
   * subtree joins the super type, so its records are the super type's records from now on (issue #12036). A sub type's
   * bucket is looked up on the type that owns it, which is the type its sub-indexes are bound to.
   *
   * @param sharesCallerTransaction when true the component is created without an inline build and is appended to
   *                                {@code toBuild}, so the build can join the caller's transaction later and see its
   *                                pending writes; when false the build runs inline, here and now
   */
  private void createSubIndexesFor(final TypeIndex index, final boolean sharesCallerTransaction, final List<Index> created,
      final List<Index> toBuild) {
    // THIS type's buckets and, deduplicated, the ones of every type below it: the list a polymorphic read of this type walks
    final List<Bucket> subtreeBuckets = cachedPolymorphicBuckets;
    for (int i = 0; i < subtreeBuckets.size(); i++) {
      final Bucket bucket = subtreeBuckets.get(i);
      final LocalDocumentType bucketOwner = schema.getBucketOwner(bucket.getFileId());
      // The sub-indexes of a sub type's bucket are bound to the sub type, not to this one, so it is the one to ask
      final LocalDocumentType carrier = bucketOwner != null ? bucketOwner : this;

      boolean alreadyCreated = false;
      for (final IndexInternal idx : carrier.getPolymorphicBucketIndexByBucketId(bucket.getFileId(), index.getPropertyNames())) {
        final TypeIndex typeIndex = idx.getTypeIndex();
        if (typeIndex != null && typeIndex.equals(index)) {
          alreadyCreated = true;
          break;
        }
      }

      if (alreadyCreated)
        continue;

      // Inherit the page size of the index being propagated, like the createBucket() path above does. Hardcoding the
      // LSM default here gave a HASH index a page size it cannot address (#5713), and getPageSizeForNewFile() is the
      // accessor that guarantees the value is legal to create with. getMetadataForNewFile() is its counterpart for
      // everything that is not the page size, and is handed over as-is, for the reasons spelled out in
      // addBucketInternal(): the sub-index created here belongs to the SAME logical index being propagated (#5742).
      final Index subIndex = schema.createBucketIndex(this, index.getKeyTypes(), bucket, name, index.getType(),
          index.isUnique(), index.getPageSizeForNewFile(), index.getNullStrategy(), null,
          index.getPropertyNames().toArray(new String[index.getPropertyNames().size()]), index,
          IndexBuilder.BUILD_BATCH_SIZE, index.getMetadataForNewFile(), !sharesCallerTransaction);

      created.add(subIndex);
      if (sharesCallerTransaction)
        toBuild.add(subIndex);
    }
  }
}
