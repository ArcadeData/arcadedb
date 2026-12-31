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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.MaterializedViewSources;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Resolves the per-type ACL check for a {@link DocumentType} regardless of whether it owns a bucket a
 * {@link SecurityDatabaseUser#requestAccessOnFile(int, SecurityDatabaseUser.ACCESS)} can be checked against
 * (a normal document/vertex/edge type) or not (a TimeSeries type, whose data lives in its own engine): every
 * bucket of one type carries the identical access array (it is resolved from the type name alone), so checking
 * the first bucket is equivalent to checking all of them.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class SecurityHelper {
  private static final String FINE_GRAINED_PLAN_KEY = "\u0000fine-grained-read";

  private SecurityHelper() {
  }

  /**
   * Throws a {@link SecurityException} if the current user (if any) is not entitled to {@code access} on
   * {@code type}. A {@code null} type is a no-op, consistent with the query executor steps that resolve a type
   * from a name and treat "not found" as "nothing to check".
   */
  public static void checkAccessOnType(final DatabaseInternal database, final DocumentType type, final SecurityDatabaseUser.ACCESS access) {
    if (type == null)
      return;

    final List<Integer> bucketIds = type.getBucketIds(false);
    if (!bucketIds.isEmpty())
      database.checkPermissionsOnFile(bucketIds.getFirst(), access);
    else
      database.checkPermissionsOnType(type.getName(), access);
  }

  /**
   * Throws a {@link SecurityException} if the current user (if any) may create the records of no vertex and no edge type of
   * {@code database}. Asked once when a graph load starts: the records are still checked one by one when they are written. A
   * database that has no such type yet is answered by the access the user has on a type nothing names.
   */
  public static void checkCreateOnAnyGraphType(final Database database) {
    final SecurityDatabaseUser user = currentUser(database);
    if (user == null)
      return;

    boolean found = false;
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof VertexType || type instanceof EdgeType) {
        if (canAccessType(user, type, SecurityDatabaseUser.ACCESS.CREATE_RECORD))
          return;
        found = true;
      }

    if (found || !user.requestAccessOnType(SecurityManager.ANY, SecurityDatabaseUser.ACCESS.CREATE_RECORD))
      throw new SecurityException(
          "User '" + user.getName() + "' is not allowed to create records on any vertex or edge type of database '" + database.getName()
              + "'");
  }

  /**
   * Throws a {@link SecurityException} if the current user (if any) may not read the records of {@code type}, or of one of the
   * types under it: the refusal a walk of {@code type} and its subtypes makes when it opens their buckets. A {@code null} type is
   * a no-op, as for {@link #checkAccessOnType}.
   * <p>
   * For a caller that reads the records of a type through an index instead of a walk. A bucket refuses the user who may not read it
   * when it is opened, whatever the key is, while an index read loads a record only when the index holds the key, so left to
   * itself it would refuse only for a key the type holds and tell the user whether it holds one (the per-type ACL is enforced in
   * the bucket, GHSA-2c8m). The index of a type holds the records of its subtypes too, which may carry an access of their own, so
   * every bucket of the hierarchy is asked: unlike the buckets of one type, those of a type and of its subtypes need not carry the
   * same access.
   */
  public static void checkReadOnTypeAndSubTypes(final DatabaseInternal database, final DocumentType type) {
    if (type == null)
      return;

    final List<Integer> bucketIds = type.getBucketIds(true);
    if (bucketIds.isEmpty())
      database.checkPermissionsOnType(type.getName(), SecurityDatabaseUser.ACCESS.READ_RECORD);
    else
      for (int i = 0; i < bucketIds.size(); i++)
        database.checkPermissionsOnFile(bucketIds.get(i), SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /**
   * Throws a {@link SecurityException} if the current user (if any) may not read the records of one of the buckets that
   * {@code bucketIndexes} cover: {@link #checkReadOnTypeAndSubTypes} for a caller that searches the indexes of some buckets
   * only, such as a vector search. To be called before the first of them is searched.
   */
  public static void checkReadOnIndexedBuckets(final DatabaseInternal database, final List<? extends Index> bucketIndexes) {
    for (int i = 0; i < bucketIndexes.size(); i++) {
      final Index index = bucketIndexes.get(i);
      final int bucketId = index.getAssociatedBucketId();
      // -1 is the index of no single bucket (a type index)
      if (bucketId != -1)
        database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD);
      else
        // an index that does not say which bucket it covers: every bucket of its type is asked
        checkReadOnTypeAndSubTypes(database, database.getSchema().getType(index.getTypeName()));
      // THE SEARCH RANKS THE RECORDS BY THE STORED VALUE OF THE PROPERTY: REFUSED WHEN A READ RULE MAY HIDE IT
      checkIndexKeysReadable(database, index);
    }
  }

  /**
   * Same as {@link #checkAccessOnType(DatabaseInternal, DocumentType, SecurityDatabaseUser.ACCESS)}, resolving the
   * type that owns {@code index} first. A manual index (bound to no type) is a no-op: there is no type to gate.
   * <p>
   * This asks about the declaring type only: for a caller that loads the record of each entry it reads, so that the bucket
   * of the record is asked too. A caller that returns, counts or removes the entries themselves uses
   * {@link #checkAccessOnIndexEntries}.
   */
  public static void checkAccessOnIndex(final DatabaseInternal database, final Index index, final SecurityDatabaseUser.ACCESS access) {
    final String typeName = index.getTypeName();
    if (typeName == null)
      return;

    final DocumentType type = database.getSchema().getType(typeName);
    checkAccessOnType(database, type, access);
    if (access == SecurityDatabaseUser.ACCESS.READ_RECORD)
      checkPropertiesReadable(database, type, index.getPropertyNames());
  }

  /**
   * Refuses an index read over a property the user cannot read on every record. An index answers a lookup from the stored keys, so
   * a key lookup (or a range, or a count) over a property a read rule may hide would tell the user the value of what the mask
   * hides: the records it returns carry the property as null, but the fact that they were returned is the answer. The query fails
   * instead of silently scanning; filtering on an unindexed hidden property scans and matches nothing, because the masked value
   * reads as null.
   *
   * @throws SecurityException when the property may be hidden on a record of the type or of a subtype
   */
  public static void checkIndexKeysReadable(final DatabaseInternal database, final Index index) {
    final String typeName = index.getTypeName();
    if (typeName != null)
      checkPropertiesReadable(database, database.getSchema().getTypeOrNull(typeName), index.getPropertyNames());
  }

  /** {@link #checkIndexKeysReadable} for a caller that knows the type and the properties but holds no index, such as a graph step. */
  public static void checkPropertiesReadable(final DatabaseInternal database, final DocumentType type,
      final Collection<String> properties) {
    if (type == null || properties == null || properties.isEmpty() || !hasFineGrainedReadRules(database))
      return;

    final SecurityDatabaseUser user = currentUser(database);
    final List<Integer> bucketIds = type.getBucketIds(true);
    for (int i = 0; i < bucketIds.size(); i++) {
      final TypeAccessPolicy policy = user.getAccessPolicy(bucketIds.get(i));
      if (policy == null)
        continue;
      for (final String property : properties)
        if (policy.mayHide(property))
          throw new SecurityException("User '" + user.getName() + "' may not read property '" + property + "' of type '"
              + type.getName() + "', so an index over it cannot be used");
    }
  }

  /**
   * {@link #checkAccessOnIndex}, plus {@code access} on every bucket {@code index} holds entries of: for a caller that works
   * on the entries without loading their records.
   */
  public static void checkAccessOnIndexEntries(final DatabaseInternal database, final Index index,
      final SecurityDatabaseUser.ACCESS access) {
    checkAccessOnIndex(database, index, access);

    if (index instanceof TypeIndex typeIndex) {
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
        database.checkPermissionsOnFile(bucketIndex.getAssociatedBucketId(), access);
    } else if (index.getAssociatedBucketId() != -1)
      database.checkPermissionsOnFile(index.getAssociatedBucketId(), access);
  }

  /**
   * Non-throwing check on ONE bucket, for a caller that opens the buckets of a type individually and wants to skip
   * the ones it may not read rather than fail on the first: {@link #canAccessType} answers yes as soon as a single
   * bucket of the type is readable, which is the right question for a listing and the wrong one for a scan.
   * <b>No bound user means allow</b>, as it does for {@link #canAccessType} and for
   * {@code LocalDatabase.checkPermissionsOnFile}: a missing context or current user is embedded usage or an
   * internal caller, never an anonymous request - the server binds the user before a query is planned. Stated here
   * because the default is only safe while that holds: a caller reusing this from somewhere a request CAN arrive
   * without a user would be reading "allow everything" as "allow this one".
   * <p>
   * Only while the database is open, as for {@code LocalDatabase.checkPermissionsOnFile}: closing a database removes the context
   * of every thread, the user a request bound included, so a closed database with no bound user answers no.
   */
  public static boolean canAccessFile(final DatabaseInternal database, final int fileId, final SecurityDatabaseUser.ACCESS access) {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser user = dbContext == null ? null : dbContext.getCurrentUser();
    return user != null ? user.requestAccessOnFile(fileId, access) : database.isOpen();
  }

  /**
   * Same as {@link #canAccessType(SecurityDatabaseUser, DocumentType, SecurityDatabaseUser.ACCESS)}, resolving the
   * user bound to {@code database}'s current context. For listings that must silently hide what the caller cannot
   * see rather than fail the whole request.
   */
  public static boolean canAccessType(final Database database, final DocumentType type, final SecurityDatabaseUser.ACCESS access) {
    return canAccessType(currentUser(database), type, access);
  }

  /**
   * The user bound to {@code database}'s current context, or {@code null} when none is (embedded usage or an internal
   * caller). Resolved once by a listing that then asks {@link #canAccessType(SecurityDatabaseUser, DocumentType,
   * SecurityDatabaseUser.ACCESS)} for each type it walks.
   */
  public static SecurityDatabaseUser currentUser(final Database database) {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return dbContext == null ? null : dbContext.getCurrentUser();
  }

  /**
   * Whether the user bound to {@code database}'s context holds any record or property read rule. A caller that answers without
   * loading the records (a precomputed count, an index-only aggregate) must not run for such a user.
   */
  public static boolean hasFineGrainedReadRules(final Database database) {
    // an unsecured database (embedded use) binds no user: no thread-local lookup
    if (database instanceof DatabaseInternal internal && internal.getSecurity() == null)
      return false;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null || context.isReadPolicyBypassed())
      return false;
    final SecurityDatabaseUser user = context.getCurrentUser();
    return user != null && user.hasRecordReadPolicies();
  }

  /**
   * Whether the user bound to {@code database}'s context holds a record read rule, that is whether some record can be hidden from
   * it. A property mask alone does not: {@link #hasFineGrainedReadRules} is the question for a caller that also serves property
   * values, this one for a caller that only has to know which records exist (adjacency pointers, index entries).
   */
  public static boolean hasFineGrainedRecordRules(final Database database) {
    if (database instanceof DatabaseInternal internal && internal.getSecurity() == null)
      return false;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null || context.isReadPolicyBypassed())
      return false;
    final SecurityDatabaseUser user = context.getCurrentUser();
    return user != null && user.hasRecordReadRules();
  }

  /**
   * Refuses an explicit build or rebuild of an index (CREATE INDEX, REBUILD INDEX, statistics recomputation, CHECK DATABASE FIX) for
   * a user with any record or property read rule. An index is shared by every user, and the build scans the records through the
   * caller's read rules: a record the rule hides would be missing from it for everyone, and a unique index would no longer see the
   * duplicate. A rule on an unrelated type refuses too, as a wildcard rebuild, a subtype and the endpoints of an edge cross types.
   * Asked before anything is changed, so a refusal never leaves a prior index dropped. Searches, and the refresh of an index they
   * trigger, are not affected.
   *
   * @throws SecurityException when the user bound to {@code database} has a fine-grained read rule
   */
  public static void requireUnfilteredIndexBuild(final Database database) {
    if (hasFineGrainedReadRules(database))
      throw new SecurityException("Cannot build or rebuild a shared index with fine-grained read rules");
  }

  /**
   * Whether a record of the bucket can be hidden from {@code user} by a record read rule: its type carries one, or it is an edge,
   * which is hidden when an endpoint is. A record that cannot be hidden needs no read to tell it is readable: a property mask alone,
   * or a rule on another type, hides no record of this one.
   */
  public static boolean mayBeHiddenByRecordRule(final DatabaseInternal database, final SecurityDatabaseUser user, final int bucketId) {
    final TypeAccessPolicy policy = user.getAccessPolicy(bucketId);
    if (policy != null && policy.hasRecordReadRules())
      return true;
    return database.getSchema().getTypeByBucketId(bucketId) instanceof EdgeType;
  }

  /** Filters RID-only candidates after the caller has checked access to the index and its buckets. */
  public static boolean isRecordReadable(final DatabaseInternal database, final RID rid) {
    if (!hasFineGrainedReadRules(database))
      return true;
    try {
      database.lookupByRID(rid, true);
      return true;
    } catch (final RecordNotFoundException ignored) {
      return false;
    }
  }

  /**
   * The key a query plan is cached under. A plan decides at planning time whether a shortcut that never reads the records (an index
   * count, a min/max off an index, a precomputed edge count) is taken, which a user with a read rule must not get: those users'
   * plans are cached apart from everyone else's, so a plan built for one kind of user is never run for the other.
   */
  public static String planCacheKey(final Database database, final String statement) {
    return hasFineGrainedReadRules(database) ? statement + FINE_GRAINED_PLAN_KEY : statement;
  }

  /**
   * The user whose fine-grained write rules apply to a write on {@code database}, or {@code null} when none does: an unsecured
   * database, no bound user, or the engine working on the stored graph for an operation the user may make
   * ({@link #suspendReadPolicy}).
   */
  public static SecurityDatabaseUser writePolicyUser(final Database database) {
    if (database instanceof DatabaseInternal internal && internal.getSecurity() == null)
      return null;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context == null || context.isReadPolicyBypassed() ? null : context.getCurrentUser();
  }

  /**
   * A new record may not carry a property the user may not set, nor one the user could not read on it: as on an update, a write of a
   * hidden property is refused whatever its value, so a collision with a unique index over it cannot answer a guess. The read rules
   * are evaluated on the new record's own values.
   * <p>
   * Asked by the save, and by every route that probes the stored data on behalf of the new record before it saves (the duplicate-key
   * probe of an {@code INSERT ... ON DUPLICATE KEY SKIP}), so that none of them answers before the write is authorized.
   *
   * @param bucketName the bucket the record is saved into, {@code null} for the one the type chooses
   * @throws SecurityException when the record carries a property the user may not set
   */
  public static void requireCreatable(final Database database, final MutableDocument record, final String bucketName) {
    final SecurityDatabaseUser user = writePolicyUser(database);
    if (user == null)
      return;
    final int fileId;
    if (bucketName != null) {
      final Bucket target = database.getSchema().getBucketByNameIfExists(bucketName);
      if (target == null)
        return;
      fileId = target.getFileId();
    } else {
      final List<Integer> bucketIds = record.getType().getBucketIds(false);
      if (bucketIds.isEmpty())
        return;
      fileId = bucketIds.getFirst();
    }
    final TypeAccessPolicy policy = user.getAccessPolicy(fileId);
    if (policy == null)
      return;
    final PropertyMask mask = policy.hasPropertyReadRules() ? policy.maskOf(record) : null;
    if (mask == null && !policy.hasPropertyUpdateRules())
      return;
    for (final String name : record.propertiesAsMapForStorage().keySet())
      if (mask != null && mask.hides(name) || !policy.canUpdateProperty(name))
        throw new SecurityException(
            "User '" + user.getName() + "' is not allowed to set property '" + record.getTypeName() + "." + name + "'");
  }

  /**
   * Refuses to copy a record into another one when a read rule hides some of its properties from the user: the copy would drop them
   * (or, made from the whole content, hand the user a record that holds what they may not read).
   *
   * @throws SecurityException when {@code record} is masked
   */
  public static void requireFullyReadable(final Document record, final String action) {
    if (isMasked(record))
      throw new SecurityException("Cannot " + action + ": record " + record.getIdentity()
          + " has properties the current user may not read");
  }

  /** Whether a read rule hides some of the properties of {@code record} from the user it was read for. */
  public static boolean isMasked(final Record record) {
    return record instanceof ImmutableDocument immutable && immutable.hasHiddenProperties()
        || record instanceof MutableDocument mutable && mutable.hasHiddenProperties();
  }

  /**
   * Suspends the fine-grained read privileges on the calling thread, for the structural work the engine performs on the stored graph
   * for an operation the user is allowed to make (a vertex delete disconnects all its edges, hidden ones included). Pair with
   * {@link #restoreReadPolicy} in a {@code finally}.
   *
   * @return the previous state, to hand to {@link #restoreReadPolicy}
   */
  public static boolean suspendReadPolicy(final Database database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null)
      return false;
    final boolean previous = context.isReadPolicyBypassed();
    context.setReadPolicyBypassed(true);
    return previous;
  }

  public static void restoreReadPolicy(final Database database, final boolean previous) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null)
      context.setReadPolicyBypassed(previous);
  }

  /**
   * The types of {@code database} the user bound to its current context may read, in the schema's own order: the walk
   * every route that PRESENTS the schema to a caller must take - a catalog listing, an introspection answer, a schema
   * document, a type or record census. A type the user may not read is left out rather than failing the request, the
   * rule {@code SELECT FROM schema:types} applies (issue #4238), so a route that renders the schema cannot hand a
   * per-type-denied user the name, properties, indexes or size of what it may not read.
   * <p>
   * {@link com.arcadedb.schema.Schema#getTypes()} stays the unchecked accessor for engine-internal callers (planning,
   * maintenance, replication), which must see every type. No bound user (embedded usage or an internal caller) sees
   * every type, as {@link #canAccessType(SecurityDatabaseUser, DocumentType, SecurityDatabaseUser.ACCESS)} answers.
   */
  public static Collection<? extends DocumentType> readableTypes(final Database database) {
    return readableTypes(database, currentUser(database));
  }

  /**
   * The types of {@code database} that {@code user} may read, in the schema's own order: {@link #readableTypes(Database)} for a
   * route that answers a principal it holds rather than one bound to the database's context, such as a server endpoint walking a
   * database through a server-side handle that no request is bound to. A {@code null} user sees every type.
   */
  public static Collection<? extends DocumentType> readableTypes(final Database database, final SecurityDatabaseUser user) {
    final Collection<? extends DocumentType> types = database.getSchema().getTypes();
    // no bound user (embedded usage or an internal caller) reads every type: the schema's own collection is answered as it is, not a copy
    // of it, so a walk over it stays lazy (a caller that stops the walk between two types, MCP get_schema, issue #10928, stops it there)
    if (user == null)
      return types;

    final List<DocumentType> readable = new ArrayList<>(types.size());
    for (final DocumentType type : types)
      if (canAccessType(user, type, SecurityDatabaseUser.ACCESS.READ_RECORD))
        readable.add(type);
    return readable;
  }

  /**
   * Whether the user bound to {@code database}'s context may read {@code type}, the per-type form of
   * {@link #readableTypes(Database)}: for a route answering one type by name, or naming a type another one
   * points at (a supertype, the type an index belongs to). A route answering by name must answer an unreadable type
   * exactly as it answers one that does not exist, or the difference tells the caller it exists.
   */
  public static boolean isReadable(final Database database, final DocumentType type) {
    return canAccessType(currentUser(database), type, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /** Whether the user bound to {@code database}'s context may read every vertex type in full, each of its buckets asked. */
  public static boolean canReadEveryVertexType(final DatabaseInternal database) {
    final SecurityDatabaseUser user = currentUser(database);
    if (user == null)
      return true;

    for (final DocumentType type : database.getSchema().getTypes()) {
      if (!(type instanceof VertexType))
        continue;
      final List<Integer> bucketIds = type.getBucketIds(false);
      if (bucketIds.isEmpty() && !user.requestAccessOnType(type.getName(), SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
      for (int i = 0; i < bucketIds.size(); i++)
        if (!user.requestAccessOnFile(bucketIds.get(i), SecurityDatabaseUser.ACCESS.READ_RECORD))
          return false;
    }
    return true;
  }

  /**
   * Whether the user bound to {@code database}'s context may see {@code index}: the question {@code SELECT FROM schema:indexes}
   * asks of each of its rows, whether the type the index belongs to is readable. An index bound to no type (a manual one) is
   * visible. For a route that names an index, or lists the indexes a caller can pick from: an index of a type the caller may not
   * read is answered exactly as one that does not exist.
   */
  public static boolean isReadable(final Database database, final Index index) {
    return canAccessIndex(database, currentUser(database), index);
  }

  /**
   * The rule of {@link #isReadable(Database, Index)} for a name that designates several per-type indexes, such as that of an index
   * over several types (issue #11137): whether the user bound to {@code database}'s context may see at least one of them. An empty
   * list designates no type, so nothing in it is hidden.
   */
  public static boolean isAnyReadable(final Database database, final List<? extends Index> indexes) {
    final SecurityDatabaseUser user = currentUser(database);
    if (user == null || indexes.isEmpty())
      return true;

    for (final Index index : indexes)
      if (canAccessIndex(database, user, index))
        return true;
    return false;
  }

  /**
   * Same as {@link #isReadable(Database, Index)} for a listing that resolved the user once with {@link #currentUser(Database)} and
   * asks it of each index it walks. A {@code null} user (embedded usage or an internal caller) sees every index.
   */
  public static boolean canAccessIndex(final Database database, final SecurityDatabaseUser user, final Index index) {
    final String typeName = index.getTypeName();
    return typeName == null || canAccessType(user, database.getSchema().getTypeOrNull(typeName), SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /**
   * Whether {@code user} may read every type of {@code database}: what a route asks before it presents something that belongs to
   * no one type and may name any of them, such as the dictionary. A {@code null} user may.
   */
  public static boolean canReadEveryType(final Database database, final SecurityDatabaseUser user) {
    for (final DocumentType type : database.getSchema().getTypes())
      if (!canAccessType(user, type, SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    return true;
  }

  /**
   * The names of the types {@code user} may read and of their properties, the inherited ones included: what of the names of a
   * database a user who may not read every type ({@link #canReadEveryType}) is shown.
   */
  public static Set<String> readableNames(final Database database, final SecurityDatabaseUser user) {
    final Set<String> names = new HashSet<>();
    for (final DocumentType type : readableTypes(database, user)) {
      names.add(type.getName());
      names.addAll(type.getPolymorphicPropertyNames());
    }
    return names;
  }

  /**
   * A copy of {@code typeNames} without the types {@code user} may not read, for a route that presents the names of types another
   * object refers to. A name no type has is kept.
   */
  public static List<String> readableTypeNames(final Database database, final SecurityDatabaseUser user,
      final Collection<String> typeNames) {
    final List<String> readable = new ArrayList<>(typeNames.size());
    for (final String typeName : typeNames)
      if (user == null || canAccessType(user, database.getSchema().getTypeOrNull(typeName), SecurityDatabaseUser.ACCESS.READ_RECORD))
        readable.add(typeName);
    return readable;
  }

  /**
   * Whether {@code user} may be shown {@code query}, the defining query of a materialized view or of a continuous aggregate. The
   * text names the types, properties and values of what it reads, so the user must be able to read every type it names, at any
   * depth, in a FROM or anywhere else. A query that also reads something no type name announces (a bucket, an index, a MATCH, a
   * TRAVERSE...), or that does not parse, is shown only to a user who may read every type. A {@code null} user is shown every
   * query.
   */
  public static boolean canReadQuery(final Database database, final SecurityDatabaseUser user, final String query) {
    // the common case, and the cheap one: a user who reads every type is answered without the query being parsed
    if (canReadEveryType(database, user))
      return true;

    final Set<String> typeNames;
    try {
      typeNames = MaterializedViewSources.everyTypeNamedBy(database, query);
    } catch (final RuntimeException e) {
      return false;
    }

    return typeNames != null && readableTypeNames(database, user, typeNames).size() == typeNames.size();
  }

  /**
   * The type {@code property} is declared of ({@link Property#getOfType()}) as a listing may show it to the user bound to
   * {@code database}'s current context: the declaration itself when it names a scalar type, no type or a type the user may read,
   * {@code null} when it names a type the user may not read. The declared type is a reference to another type, so a route that
   * PRESENTS a property leaves it out for a user who may not read that type, as it leaves out the type itself and its parents
   * ({@link #readableTypes(Database)}).
   */
  public static String readableOfType(final Database database, final Property property) {
    return readableOfType(database, currentUser(database), property);
  }

  /**
   * Same as {@link #readableOfType(Database, Property)} for a route that holds the user it answers: the user is resolved once
   * by a listing that then asks for each property it walks. A {@code null} user sees every declaration.
   */
  public static String readableOfType(final Database database, final SecurityDatabaseUser user, final Property property) {
    final String ofType = property.getOfType();
    if (ofType == null)
      return null;

    // the scalar wins for a collection, as it does when the declaration is set: LIST OF STRING names no schema type
    final Type propertyType = property.getType();
    if ((propertyType == Type.LIST || propertyType == Type.MAP) && Type.getTypeByName(ofType) != null)
      return ofType;

    final DocumentType declared = database.getSchema().getTypeOrNull(ofType);
    return declared == null || canAccessType(user, declared, SecurityDatabaseUser.ACCESS.READ_RECORD) ? ofType : null;
  }

  /**
   * Non-throwing form for catalog listings (e.g. {@code SELECT FROM schema:types}, {@code schema:indexes}): whether
   * {@code type} should be visible to {@code user} at all, i.e. it grants {@code access} on at least one of the
   * type's buckets (or, for a bucket-less type, by name). A {@code null} user (no security context: embedded usage
   * or root) or a {@code null} type sees everything.
   */
  public static boolean canAccessType(final SecurityDatabaseUser user, final DocumentType type, final SecurityDatabaseUser.ACCESS access) {
    if (user == null || type == null)
      return true;

    final List<Integer> bucketIds = type.getBucketIds(false);
    if (bucketIds.isEmpty())
      return user.requestAccessOnType(type.getName(), access);

    for (final int bucketId : bucketIds)
      if (user.requestAccessOnFile(bucketId, access))
        return true;
    return false;
  }
}
