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
package com.arcadedb.server.security;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.FileManager;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

public class ServerSecurityDatabaseUser implements SecurityDatabaseUser {
  private static final JSONObject  NO_ACCESS_GROUP   = new JSONObject().put("types",
      new JSONObject().put(SecurityManager.ANY, new JSONObject().put("access", new JSONArray())));
  private final        String      databaseName;
  private final        String      userName;
  private              String[]    groups;

  private static final AccessSnapshot NO_CONFIGURATION = new AccessSnapshot(
      new boolean[DATABASE_ACCESS.values().length], null, null, -1, -1, null, null, -1, null, false);
  // The whole permission state of this (user, database) pair, published as ONE immutable value. See
  // AccessSnapshot below for the invariant it carries.
  private volatile     AccessSnapshot access = NO_CONFIGURATION;
  private final        boolean     denyAll;
  private volatile     RecordRules  recordRules;
  // #5269: fileIds already reported as "not yet in security configuration", to log that line at most once per file
  // instead of on every access (which used to flood the logs at thousands of lines/sec under write load).
  private final        Set<Integer> warnedNotRegisteredFiles = ConcurrentHashMap.newKeySet();
  // the entries reported as carrying a malformed privilege, so the warning is not repeated for every file and refresh
  private final        Set<String>  warnedMalformedEntries   = ConcurrentHashMap.newKeySet();
  // the TimeSeries types reported as carrying read rules they cannot enforce
  private final        Set<String>  warnedTimeSeriesEntries  = ConcurrentHashMap.newKeySet();

  /**
   * The whole permission state of this (user, database) pair, published as ONE immutable value.
   * <p>
   * INVARIANT: never mutated in place. Every refresh builds a replacement and swaps it in, so a reader
   * racing with it sees either the previous configuration or the next one in full - never the
   * database-level grants of one crossed with the per-type grants of the other. The five parts used to be
   * five independently-swapped fields, which left exactly that window open during a grant or a revocation:
   * the authorization checks below are deliberately unsynchronized (they run on every record access), so
   * "each field is volatile" bought visibility but not a consistent view across fields.
   *
   * <p>
   * The per-type/per-bucket half is derived from the schema, so the snapshot remembers what it was derived from
   * ({@code schema}, {@code configuredGroups}) and the schema's types change serial at that moment, and every
   * per-type/per-bucket check first compares that serial with the schema's current one: a different value rebuilds the
   * half from the same group definitions before the check is answered (see {@link #accessForCurrentSchema}).
   *
   * @param databaseAccess   indexed by {@link DATABASE_ACCESS#ordinal()}
   * @param fileAccess       indexed by bucket file id; {@code null} means "not configured yet, allow"
   * @param typeAccess       keyed by type name, the only way to gate a type that owns no bucket (a TimeSeries
   *                         type); {@code null} means "not configured yet, allow"
   * @param schema           the schema the two maps were built from, weakly held so a cached principal does not keep a
   *                         closed database reachable; {@code null} when the maps were never built
   * @param configuredGroups the group definitions the two maps were built from
   * @param typesSerial      {@link LocalSchema#getTypesChangeSerial()} read before the two maps were built
   * @param policyByFile     indexed by bucket file id like {@code fileAccess}: the fine-grained privileges of the type that owns
   *                         the file, {@code null} for a file whose type carries none (every user without {@code privileges})
   * @param hasRecordReadPolicies true when any entry of {@code policyByFile} holds a record or property read rule
   */
  record AccessSnapshot(boolean[] databaseAccess, boolean[][] fileAccess, Map<String, boolean[]> typeAccess,
                        long resultSetLimit, long readTimeout, WeakReference<LocalSchema> schema,
                        JSONObject configuredGroups, long typesSerial, TypeAccessPolicy[] policyByFile,
                        boolean hasRecordReadPolicies) {
  }

  public ServerSecurityDatabaseUser(final String databaseName, final String userName, final String[] groups) {
    this(databaseName, userName, groups, false);
  }

  public ServerSecurityDatabaseUser(final String databaseName, final String userName, final String[] groups,
      final boolean denyAll) {
    this.databaseName = databaseName;
    this.userName = userName;
    this.groups = groups;
    this.denyAll = denyAll;
  }

  /**
   * The whole permission state in ONE volatile read - which is precisely the guarantee the snapshot exists
   * to provide, and the only way a test can assert it: two successive calls to the public checks are two
   * reads and may legitimately straddle a refresh. Package-private, for the tests that pin the invariant.
   */
  AccessSnapshot currentAccess() {
    return access;
  }

  public String[] getGroups() {
    return groups;
  }

  public void addGroup(final String group) {
    final Set<String> set = new HashSet<>(List.of(groups));
    if (set.add(group))
      this.groups = set.toArray(new String[set.size()]);
  }

  public String getName() {
    return userName;
  }

  @Override
  public boolean isServerAdministrator() {
    return !denyAll && ServerSecurityUser.isServerAdministrator(userName);
  }

  @Override
  public long getResultSetLimit() {
    return access.resultSetLimit();
  }

  @Override
  public long getReadTimeout() {
    return access.readTimeout();
  }

  public String getDatabaseName() {
    return databaseName;
  }

  @Override
  public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
    if (denyAll)
      return false;
    return this.access.databaseAccess()[access.ordinal()];
  }

  @Override
  public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
    if (denyAll)
      return false;

    final AccessSnapshot snapshot = accessForCurrentSchema();
    final boolean[][] currentMap = snapshot.fileAccess();
    if (currentMap == null)
      return true;

    final boolean[] permissions = fileId < currentMap.length ? currentMap[fileId] : fileNotInSnapshot(snapshot, fileId);
    // every access array has one slot per ACCESS: the snapshot is replaced whole, never resized in place
    if (permissions != null)
      return permissions[access.ordinal()];
    // A FILE NO TYPE OWNS OR INVOLVES (A BUCKET OF NO TYPE, AN INDEX FILE) IS RESTRICTED BY NO TYPE
    return true;
  }

  @Override
  public boolean requestAccessOnType(final String typeName, final ACCESS access) {
    if (denyAll)
      return false;

    final AccessSnapshot snapshot = accessForCurrentSchema();
    final Map<String, boolean[]> currentMap = snapshot.typeAccess();
    if (currentMap == null)
      return true;

    final boolean[] known = currentMap.get(typeName);
    final boolean[] permissions = known != null ? known : typeNotInSnapshot(snapshot, typeName);
    return permissions[access.ordinal()];
  }

  @Override
  public TypeAccessPolicy getAccessPolicy(final int fileId) {
    if (denyAll)
      return null;

    final AccessSnapshot snapshot = accessForCurrentSchema();
    final TypeAccessPolicy[] policies = snapshot.policyByFile();
    if (policies == null)
      return null;
    if (fileId < policies.length)
      return policies[fileId];

    // a file created after the snapshot was built: resolved from the live schema, as fileNotInSnapshot does
    final LocalSchema schema = snapshot.schema() != null ? snapshot.schema().get() : null;
    final DocumentType type = schema != null ? schema.getInvolvedTypeByBucketId(fileId) : null;
    return type == null ? null : resolveFileOfType(type, fileId, snapshot.configuredGroups()).policy();
  }

  @Override
  public boolean hasRecordReadPolicies() {
    return !denyAll && accessForCurrentSchema().hasRecordReadPolicies();
  }

  /** The answer of {@link #hasRecordReadRules()} for one snapshot: found once per snapshot, in one volatile field so the two never disagree. */
  private record RecordRules(AccessSnapshot snapshot, boolean any) {
  }

  @Override
  public boolean hasRecordReadRules() {
    if (denyAll)
      return false;
    final AccessSnapshot snapshot = accessForCurrentSchema();
    if (!snapshot.hasRecordReadPolicies())
      return false;
    RecordRules known = recordRules;
    if (known == null || known.snapshot() != snapshot) {
      boolean any = false;
      for (final TypeAccessPolicy policy : snapshot.policyByFile())
        if (policy != null && policy.hasRecordReadRules()) {
          any = true;
          break;
        }
      known = new RecordRules(snapshot, any);
      recordRules = known;
    }
    return known.any();
  }

  /**
   * The current permission state, rebuilt first when the schema's types changed since it was built. The common case is
   * one volatile read of the schema's serial and a comparison: no lock, no allocation. After a change, a principal pays
   * one rebuild over the files and types of the database, on its next check.
   */
  private AccessSnapshot accessForCurrentSchema() {
    final AccessSnapshot snapshot = this.access;
    final WeakReference<LocalSchema> schemaRef = snapshot.schema();
    if (schemaRef == null)
      return snapshot;
    final LocalSchema schema = schemaRef.get();
    if (schema == null || schema.getTypesChangeSerial() == snapshot.typesSerial())
      return snapshot;
    return rebuildForSchemaChange(schema);
  }

  /**
   * Rebuilds the per-type/per-bucket half for the current schema from the group definitions the published snapshot was
   * built from, and publishes it. Under this object's monitor, as {@link #refresh} is, so it cannot interleave with a
   * refresh: one that published in the meantime is the one rebuilt, and its newer group definitions are kept.
   */
  private synchronized AccessSnapshot rebuildForSchemaChange(final LocalSchema schema) {
    final AccessSnapshot current = this.access;
    if (current.typesSerial() == schema.getTypesChangeSerial() || current.configuredGroups() == null)
      return current;
    final AccessSnapshot rebuilt = withFileAccess(current, schema, current.configuredGroups());
    this.access = rebuilt;
    return rebuilt;
  }

  /**
   * The access to a file id the snapshot has no slot for: a file created after the snapshot was built and before the
   * schema change that made it was counted. Resolved from the type the live schema says involves the file, with the group
   * definitions of the snapshot; {@code null} when no type does.
   */
  private boolean[] fileNotInSnapshot(final AccessSnapshot snapshot, final int fileId) {
    final LocalSchema schema = snapshot.schema() != null ? snapshot.schema().get() : null;
    final DocumentType type = schema != null ? schema.getInvolvedTypeByBucketId(fileId) : null;
    if (type == null) {
      // #5269: log at most once per fileId and at FINE, otherwise under write load this branch emitted the same INFO line
      // on every access, rotating the container logs in seconds.
      if (warnedNotRegisteredFiles.add(fileId))
        LogManager.instance().log(this, Level.FINE,
            "Requesting access to fileId %d which is not yet in security configuration (registeredFiles=%d), allowing by default",
            fileId, snapshot.fileAccess().length);
      return null;
    }
    return fileAccessOfType(type, fileId, snapshot.configuredGroups());
  }

  /**
   * The access to a type name the snapshot has no entry for: a type created or renamed after the snapshot was built, an
   * alias, or a name no type has yet (a type about to be created under it). Resolved from the group definitions of the
   * snapshot, under the type's own name when the live schema knows the name, so the answer is the one the type will have
   * once it is in the snapshot.
   */
  private boolean[] typeNotInSnapshot(final AccessSnapshot snapshot, final String typeName) {
    final LocalSchema schema = snapshot.schema() != null ? snapshot.schema().get() : null;
    // an alias is answered under the name of its type
    final DocumentType type = schema != null ? schema.getTypeOrNull(typeName) : null;
    final String name = type != null ? type.getName() : typeName;
    // the type map exists only once built from a configuration, so the configuration is there too
    final JSONObject configuredGroups = snapshot.configuredGroups();
    final JSONObject defaultGroupTypes = defaultGroupTypes(configuredGroups);
    return resolveTypeAccess(name, type instanceof LocalTimeSeriesType, configuredGroups, defaultGroupTypes,
        defaultGroupTypes.getJSONObject(SecurityManager.ANY));
  }

  /**
   * Rebuilds BOTH halves of the permission state from {@code configuredGroups} and publishes them in a
   * single volatile write, so a concurrent authorization can never combine the database-level grants of one
   * configuration with the per-type grants of another. This is what a security refresh should call;
   * {@link #updateDatabaseConfiguration} and {@link #updateFileAccess} remain for the callers that genuinely
   * rebuild one half only, and each is atomic in itself.
   */
  public synchronized void refresh(final DatabaseInternal database, final JSONObject configuredGroups) {
    // a new configuration is reported again
    warnedMalformedEntries.clear();
    warnedTimeSeriesEntries.clear();
    final AccessSnapshot current = this.access;
    final AccessSnapshot withDatabase = withDatabaseConfiguration(current, configuredGroups);
    this.access = withFileAccess(withDatabase, database, configuredGroups);
  }

  public synchronized void updateDatabaseConfiguration(final JSONObject configuredGroups) {
    this.access = withDatabaseConfiguration(this.access, configuredGroups);
  }

  /**
   * Returns {@code current} with its database-level grants and its two quotas rebuilt from
   * {@code configuredGroups}, leaving the per-type/per-bucket half as it was. Pure: it publishes nothing, so
   * {@link #refresh} can compose it with {@link #withFileAccess} into a single write.
   */
  private AccessSnapshot withDatabaseConfiguration(final AccessSnapshot current, final JSONObject configuredGroups) {
    // The limits below keep the most restrictive value across the groups of ONE configuration, so they have
    // to start over on every call. Carrying them across calls would pin the user to the tightest value ever
    // configured and silently ignore a refresh that relaxes or drops a limit.
    long resultSetLimit = -1;
    long readTimeout = -1;

    // WORK ON A COPY AND SWAP IT AT THE END
    final boolean[] newDatabaseAccessMap = new boolean[DATABASE_ACCESS.values().length];

    if (configuredGroups == null)
      return new AccessSnapshot(newDatabaseAccessMap, current.fileAccess(), current.typeAccess(), -1, -1, current.schema(),
          current.configuredGroups(), current.typesSerial(), current.policyByFile(), current.hasRecordReadPolicies());

    JSONArray access = null;
    for (final String groupName : groups) {
      if (!configuredGroups.has(groupName))
        // GROUP NOT DEFINED
        continue;

      final JSONObject group = configuredGroups.getJSONObject(groupName);
      if (group.has("access"))
        access = group.getJSONArray("access");
      // THE MOST RESTRICTIVE LIMIT OF THE GROUPS
      resultSetLimit = tightest(resultSetLimit, group.getLong("resultSetLimit", -1));
      readTimeout = tightest(readTimeout, group.getLong("readTimeout", -1));
    }

    if (access == null && configuredGroups.has(SecurityManager.ANY)) {
      // NOT FOUND, GET DEFAULT GROUP ACCESS
      final JSONObject defaultGroup = configuredGroups.getJSONObject(SecurityManager.ANY);
      if (defaultGroup.has("access"))
        access = defaultGroup.getJSONArray("access");
      resultSetLimit = tightest(resultSetLimit, defaultGroup.getLong("resultSetLimit", -1));
      readTimeout = tightest(readTimeout, defaultGroup.getLong("readTimeout", -1));
    }

    if (access != null) {
      // UPDATE THE ARRAY WITH LATEST CONFIGURATION
      for (int i = 0; i < access.length(); i++) {
        // A NAME THE ENGINE DOES NOT KNOW GRANTS NOTHING: the group can also come from a hand-edited
        // server-groups.json, so the lookup here has no answer for a name that is not one of ours, and the
        // request that asked for the access used to die with a NullPointerException instead of being denied
        // (issue #14077). The same holds for an element that is not a string at all, which getString() refuses with
        // an exception. The route that creates a group refuses both before they are stored; here the safe direction
        // is to deny, and to say so in the log, because a group that silently grants nothing is hard to diagnose.
        final Object name = access.get(i);
        final DATABASE_ACCESS value = name instanceof final String string ? DATABASE_ACCESS.getByName(string) : null;
        if (value == null) {
          LogManager.instance().log(this, Level.WARNING,
              "Ignoring unknown database access '%s' in the groups of user '%s' on database '%s': it grants nothing", name,
              userName, databaseName);
          continue;
        }
        newDatabaseAccessMap[value.ordinal()] = true;
      }
    }

    return new AccessSnapshot(newDatabaseAccessMap, current.fileAccess(), current.typeAccess(), resultSetLimit,
        readTimeout, current.schema(), current.configuredGroups(), current.typesSerial(), current.policyByFile(),
        current.hasRecordReadPolicies());
  }

  /** The more restrictive of two limits, where a negative one means none. */
  private static long tightest(final long current, final long value) {
    if (value < 0)
      return current;
    return current < 0 ? value : Math.min(current, value);
  }

  public synchronized void updateFileAccess(final DatabaseInternal database, final JSONObject configuredGroups) {
    this.access = withFileAccess(this.access, database, configuredGroups);
  }

  private AccessSnapshot withFileAccess(final AccessSnapshot current, final DatabaseInternal database,
      final JSONObject configuredGroups) {
    if (configuredGroups == null)
      return current;
    final Schema schema = database.getSchema();
    return withFileAccess(current, schema, database.getFileManager(), schema.getEmbedded(), configuredGroups);
  }

  private AccessSnapshot withFileAccess(final AccessSnapshot current, final LocalSchema schema,
      final JSONObject configuredGroups) {
    return withFileAccess(current, schema, ((DatabaseInternal) schema.getDatabase()).getFileManager(), schema,
        configuredGroups);
  }

  /**
   * Returns {@code current} with its per-bucket and per-type maps rebuilt from {@code configuredGroups},
   * leaving the database-level half as it was. Pure, for the same reason as
   * {@link #withDatabaseConfiguration}.
   *
   * @param changes          the schema whose types change serial the result is checked against, {@code null} for none
   * @param configuredGroups not null: both callers return the current snapshot for a missing configuration
   */
  private AccessSnapshot withFileAccess(final AccessSnapshot current, final Schema schema, final FileManager fileManager,
      final LocalSchema changes, final JSONObject configuredGroups) {
    // READ BEFORE THE MAPS: A CHANGE MADE WHILE THEY ARE BUILT MOVES THE SERIAL PAST THIS VALUE AND THE NEXT CHECK REBUILDS
    final long typesSerial = changes != null ? changes.getTypesChangeSerial() : -1;

    final List<ComponentFile> files = fileManager.getFiles();

    // WORK ON A COPY AND SWAP IT AT THE END
    final boolean[][] newFileAccessMap = new boolean[files.size()][];
    final TypeAccessPolicy[] newPolicies = new TypeAccessPolicy[files.size()];
    boolean hasReadPolicies = false;

    final JSONObject defaultGroupTypes = defaultGroupTypes(configuredGroups);
    final JSONObject defaultType = defaultGroupTypes.getJSONObject(SecurityManager.ANY);

    for (int i = 0, fileCount = newFileAccessMap.length; i != fileCount; ++i) {
      final DocumentType type = schema.getInvolvedTypeByBucketId(i);
      if (type == null)
        continue;

      final TypeResolution resolution = resolveFile(type, i, configuredGroups, defaultGroupTypes, defaultType);
      newFileAccessMap[i] = resolution.access();
      newPolicies[i] = resolution.policy();
      if (resolution.policy() != null && (resolution.policy().hasRecordReadRules() || resolution.policy().hasPropertyReadRules()))
        hasReadPolicies = true;
    }

    // #5269: the refreshed map may now cover files previously reported as missing; reset the throttle so a genuinely
    // new file created later can still be reported once.
    warnedNotRegisteredFiles.clear();

    // A TimeSeries type owns no bucket (its data lives in its own engine, not a LocalBucket), so it never gets an
    // entry in newFileAccessMap above - requestAccessOnType() is the only way to gate it. Covers every type, not
    // just bucket-less ones, so requestAccessOnType() stays consistent with requestAccessOnFile() for a type that
    // does have buckets too.
    final Map<String, boolean[]> newTypeAccessMap = new HashMap<>();
    for (final DocumentType type : schema.getTypes())
      newTypeAccessMap.put(type.getName(),
          resolveTypeAccess(type.getName(), type instanceof LocalTimeSeriesType, configuredGroups, defaultGroupTypes, defaultType));

    return new AccessSnapshot(current.databaseAccess(), newFileAccessMap, newTypeAccessMap, current.resultSetLimit(),
        current.readTimeout(), changes != null ? new WeakReference<>(changes) : null, configuredGroups, typesSerial, newPolicies,
        hasReadPolicies);
  }

  /** The {@code "types"} of the configuration's default group, or of a group granting nothing when it has none. */
  private static JSONObject defaultGroupTypes(final JSONObject configuredGroups) {
    final JSONObject defaultGroup = configuredGroups.has(SecurityManager.ANY) ?
        configuredGroups.getJSONObject(SecurityManager.ANY) :
        NO_ACCESS_GROUP;
    return defaultGroup.getJSONObject("types");
  }

  private boolean[] fileAccessOfType(final DocumentType type, final int fileId, final JSONObject configuredGroups) {
    return resolveFileOfType(type, fileId, configuredGroups).access();
  }

  private TypeResolution resolveFileOfType(final DocumentType type, final int fileId, final JSONObject configuredGroups) {
    final JSONObject defaultGroupTypes = defaultGroupTypes(configuredGroups);
    return resolveFile(type, fileId, configuredGroups, defaultGroupTypes, defaultGroupTypes.getJSONObject(SecurityManager.ANY));
  }

  /**
   * The access array and the fine-grained policy of the file {@code fileId} that {@code type} owns or involves. The policy of a
   * paired external bucket is null: the bucket holds property values written on behalf of the primary record, not records of
   * their own.
   */
  private TypeResolution resolveFile(final DocumentType type, final int fileId, final JSONObject configuredGroups,
      final JSONObject defaultGroupTypes, final JSONObject defaultType) {
    final TypeResolution resolution = resolveTypeAccessAndPolicy(type.getName(), configuredGroups, defaultGroupTypes,
        defaultType);
    return type instanceof LocalDocumentType localType && localType.isExternalBucket(fileId) ?
        new TypeResolution(externalBucketAccess(resolution.access()), null) :
        resolution;
  }

  /** The permission bits of a type and its fine-grained policy, resolved from the same group entries so they always agree. */
  private record TypeResolution(boolean[] access, TypeAccessPolicy policy) {
  }

  /**
   * Resolves the {@code [createRecord, readRecord, updateRecord, deleteRecord]} access array a type is entitled to
   * under {@code configuredGroups}: the first group (in {@link #groups} order) that names the type, or failing
   * that the group's {@code "*"} default type, or failing that the configuration's default group/type.
   */
  private boolean[] resolveTypeAccess(final String typeName, final boolean timeSeries, final JSONObject configuredGroups,
      final JSONObject defaultGroupTypes, final JSONObject defaultType) {
    final TypeResolution resolution = resolveTypeAccessAndPolicy(typeName, configuredGroups, defaultGroupTypes, defaultType);
    final TypeAccessPolicy policy = resolution.policy();
    if (!timeSeries || policy == null)
      return resolution.access();
    final boolean readRules = policy.hasRecordReadRules() || policy.hasPropertyReadRules();
    final boolean writeRules = policy.hasPropertyUpdateRules();
    if (!readRules && !writeRules)
      return resolution.access();

    // A TimeSeries type owns no bucket, so there is no file the record and property rules could be attached to and they would be
    // silently ignored: the type is not readable at all rather than readable without a read rule, and no sample is appended rather
    // than appended without a property write rule
    if (warnedTimeSeriesEntries.add(typeName))
      LogManager.instance().log(this, Level.WARNING,
          "The TimeSeries type '%s' carries a %s rule for user '%s' on database '%s', which a TimeSeries type cannot enforce: it is "
              + "not %s by this user", typeName, readRules ? "record or property read" : "property write", userName, databaseName,
          readRules ? "readable" : "writable");
    final boolean[] access = resolution.access().clone();
    if (readRules)
      access[SecurityDatabaseUser.ACCESS.READ_RECORD.ordinal()] = false;
    if (writeRules)
      access[SecurityDatabaseUser.ACCESS.CREATE_RECORD.ordinal()] = false;
    return access;
  }

  private TypeResolution resolveTypeAccessAndPolicy(final String typeName, final JSONObject configuredGroups,
      final JSONObject defaultGroupTypes, final JSONObject defaultType) {
    boolean[] access = null;
    List<JSONObject> privileges = null;
    boolean readByAccess = false;

    for (final String groupName : groups) {
      if (!configuredGroups.has(groupName))
        // GROUP NOT DEFINED
        continue;

      final JSONObject group = configuredGroups.getJSONObject(groupName);

      if (!group.has("types"))
        continue;

      final JSONObject types = group.getJSONObject("types");

      JSONObject groupType = types.has(typeName) ? types.getJSONObject(typeName) : null;
      if (groupType == null)
        // GET DEFAULT TYPE FOR THE GROUP IF ANY
        groupType = types.has(SecurityManager.ANY) ? types.getJSONObject(SecurityManager.ANY) : null;

      if (groupType == null)
        continue;

      if (access == null)
        // FIRST DEFINITION ENCOUNTERED: START FROM ALL REVOKED
        access = new boolean[] { false, false, false, false };

      // APPLY THE FOUND TYPE FROM THE FOUND GROUP
      final List<JSONObject> entryPrivileges = privilegesOf(typeName, groupName, groupType);
      if (entryPrivileges == null)
        // A MALFORMED ENTRY GRANTS NOTHING
        continue;
      updateAccessArray(access, groupType.getJSONArray("access"));
      readByAccess |= access[1];
      if (!entryPrivileges.isEmpty()) {
        if (privileges == null)
          privileges = new ArrayList<>();
        privileges.addAll(entryPrivileges);
      }
    }

    if (access == null) {
      // NO GROUP+TYPE FOUND, APPLY SETTINGS FROM DEFAULT GROUP/TYPE
      access = new boolean[] { false, false, false, false };

      final JSONObject t;
      if (defaultGroupTypes.has(typeName)) {
        // APPLY THE FOUND TYPE FROM DEFAULT GROUP
        t = defaultGroupTypes.getJSONObject(typeName);
      } else
        // APPLY DEFAULT TYPE FROM DEFAULT GROUP
        t = defaultType;

      final List<JSONObject> entryPrivileges = privilegesOf(typeName, SecurityManager.ANY, t);
      if (entryPrivileges != null) {
        updateAccessArray(access, t.getJSONArray("access"));
        readByAccess = access[1];
        if (!entryPrivileges.isEmpty())
          privileges = new ArrayList<>(entryPrivileges);
      }
    }

    // every entry was validated above, so this cannot throw; no privilege at all compiles to a trivial policy that changes no bit
    final TypeAccessPolicy policy = TypeAccessPolicy.of(readByAccess, privileges);
    final boolean[] denies = policy.unconditionalDenies();
    access[0] &= !denies[0];
    // readByAccess is the read bit of the access arrays, which grantsRead includes
    access[1] = policy.grantsRead() && !denies[1];
    access[2] &= !denies[2];
    access[3] &= !denies[3];
    return new TypeResolution(access, policy.isTrivial() ? null : policy);
  }

  /**
   * The {@code privileges} of one {@code types.<T>} entry, empty when it has none, or {@code null} when one of them is malformed:
   * a hand-edited groups file can carry one, and the entry then grants nothing (the route that stores a group refuses it).
   */
  private List<JSONObject> privilegesOf(final String typeName, final String groupName, final JSONObject entry) {
    if (!entry.has("privileges") || entry.isNull("privileges"))
      return List.of();
    try {
      final JSONArray array = entry.getJSONArray("privileges");
      final List<JSONObject> list = new ArrayList<>(array.length());
      for (int i = 0; i < array.length(); i++) {
        if (!(array.get(i) instanceof JSONObject privilege))
          throw new IllegalArgumentException("a privilege must be an object but was " + array.get(i));
        list.add(privilege);
      }
      TypeAccessPolicy.of(true, list);
      return list;
    } catch (final RuntimeException e) {
      // ONCE PER ENTRY AND CONFIGURATION: THIS RUNS FOR EVERY FILE OF THE TYPE ON EVERY REFRESH, AND ON THE OUT-OF-SNAPSHOT PATHS
      if (warnedMalformedEntries.add(groupName + "/" + typeName))
        LogManager.instance().log(this, Level.WARNING,
            "Ignoring the entry of type '%s' in group '%s' for user '%s' on database '%s': it carries a malformed privilege and "
                + "grants nothing (%s)", typeName, groupName, userName, databaseName, e.getMessage());
      return null;
    }
  }

  /**
   * The access array of a type's paired {@code _ext} bucket, which holds the values of its EXTERNAL properties (issue #9637).
   * The engine writes that bucket on behalf of an operation on the type's primary record, and an UPDATE of the record is
   * one of them in all three write shapes: it updates an existing value in place, CREATES the external record of a value
   * that had none, and DELETES the one a value set to null or dropped leaves behind. Charging those two against the type's
   * own create/delete grants would refuse an update-only role the update it is entitled to, so each write on the paired
   * bucket is allowed by the grant of its own kind OR by updateRecord. That widens nothing: whoever may update a record may
   * already replace or remove any of its external values through it, and a direct create into the paired bucket is
   * refused for everyone ({@code LocalDatabase.createRecordNoLock} rejects a bucket whose purpose is not PRIMARY). The one
   * accepted side effect: an update-only role that addresses the paired bucket by RID can delete an external record
   * directly and leave its owner with a dangling pointer, a value of a record it is already allowed to overwrite.
   */
  private static boolean[] externalBucketAccess(final boolean[] typeAccess) {
    final boolean update = typeAccess[ACCESS.UPDATE_RECORD.ordinal()];
    final boolean[] access = typeAccess.clone();
    access[ACCESS.CREATE_RECORD.ordinal()] |= update;
    access[ACCESS.DELETE_RECORD.ordinal()] |= update;
    return access;
  }

  private static void updateAccessArray(final boolean[] array, final JSONArray access) {
    for (int i = 0; i < access.length(); i++) {
      switch (access.getString(i)) {
      case "createRecord":
        array[0] = true;
        break;
      case "readRecord":
        array[1] = true;
        break;
      case "updateRecord":
        array[2] = true;
        break;
      case "deleteRecord":
        array[3] = true;
        break;
      }
    }
  }
}
