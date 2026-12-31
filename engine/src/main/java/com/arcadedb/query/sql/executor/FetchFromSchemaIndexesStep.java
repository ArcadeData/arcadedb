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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;

/**
 * Returns an OResult containing metadata regarding the schema indexes.
 *
 * @author Luca Garulli
 */
public class FetchFromSchemaIndexesStep extends AbstractFetchFromSchemaListStep {

  public FetchFromSchemaIndexesStep(final CommandContext context) {
    super(context);
  }

  @Override
  protected void fetchListing(final CommandContext context) {
    final Schema schema = context.getDatabase().getSchema();
    final SecurityDatabaseUser currentUser = currentUser(context);
    // the per-type indexes of a vector or full-text index over several labels (issues #10914, #11137): one walk of the types
    final Map<String, String> logicalNames = MultiTypeIndexes.logicalNamesByMember(schema);

    for (final Index index : schema.getIndexes()) {
      // Hide, rather than throw on, an index the current user cannot read the owning type of - matching how
      // schema:types treats a restricted type (issue #4238).
      final DocumentType type = index.getTypeName() == null ? null : schema.getType(index.getTypeName());
      if (!SecurityHelper.canAccessType(currentUser, type, SecurityDatabaseUser.ACCESS.READ_RECORD))
        continue;

      final ResultInternal r = new ResultInternal(context.getDatabase());
      result.add(r);

      try {
        final int fileId = ((IndexInternal) index).getFileId();

        r.setProperty("name", index.getName());
        r.setProperty("indexType", index.getType());
        r.setProperty("typeName", index.getTypeName());
        if (!logicalNames.isEmpty()) {
          // the name the index is queried and dropped by when it belongs to a multi-label index; absent on any other
          final TypeIndex owner = index instanceof final TypeIndex typeIndex ? typeIndex : ((IndexInternal) index).getTypeIndex();
          final String logicalName = logicalNames.get(owner != null ? owner.getName() : index.getName());
          if (logicalName != null)
            r.setProperty("multiTypeIndex", logicalName);
        }
        // A manual index is bound to no type and no properties, and IndexMetadata coerces the missing list to an empty one, so
        // the key must be omitted on emptiness - a null check is never false (issue #6005).
        if (!index.getPropertyNames().isEmpty())
          r.setProperty("properties", Collections.singletonList(index.getPropertyNames()));

        // KEY TYPES
        final List<String> keyTypes = new ArrayList<>();
        if (((IndexInternal) index).getKeyTypes() != null)
          for (final Type k : ((IndexInternal) index).getKeyTypes())
            keyTypes.add(k.name());
        r.setProperty("keyTypes", keyTypes);

        r.setProperty("unique", index.isUnique());
        r.setProperty("automatic", index.isAutomatic());
        r.setProperty("compacting", ((IndexInternal) index).isCompacting());
        // Exposed here too (it was only on schema:index:<name>) so a listing can be rendered from this single query, without
        // one detail query per index (issue #5469).
        r.setProperty("valid", ((IndexInternal) index).isValid());
        // Advisory only, and absent on a healthy index: the reason this one should be rebuilt (see
        // IndexInternal#getUpgradeWarning). Studio flags the row on it.
        final String upgradeWarning = ((IndexInternal) index).getUpgradeWarning();
        if (upgradeWarning != null) {
          r.setProperty("upgradeWarning", upgradeWarning);
          // The listing shows one row per BUCKET sub-index; the name a user acts on (REBUILD INDEX, DROP INDEX)
          // is the type index that owns them all.
          final TypeIndex typeIndex = ((IndexInternal) index).getTypeIndex();
          r.setProperty("typeIndexName", typeIndex != null ? typeIndex.getName() : index.getName());
        }

        if (fileId > -1) {
          r.setProperty("fileId", fileId);
          try {
            r.setProperty("size", FileUtils.getSizeAsString(context.getDatabase().getFileManager().getFile(((IndexInternal) index).getFileId()).getSize()));
          } catch (final IOException e) {
            // IGNORE IT, NO SIZE AVAILABLE
          }
        }
        r.setProperty("supportsOrderedIterations", index.supportsOrderedIterations());
        if (index.getAssociatedBucketId() > -1)
          r.setProperty("associatedBucketId", index.getAssociatedBucketId());
        r.setProperty("nullStrategy", index.getNullStrategy());
        setIndexMetadata(r, (IndexInternal) index);
      } catch (Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Requested information for index, but the index '%s' is not valid", e, index.getName());
      }
    }

    // The indexes a truncate dropped and did not create again (issue #14339), a failed one with its cause: listed as not valid, so
    // they are found without reading the log, and hidden as the others from a user who cannot read their type. Marked pendingRebuild:
    // a client that reads a row as an index that is there (RemoteSchema.existsIndex) tells them apart by it
    for (final PendingIndexRebuild pending : schema.getEmbedded().getPendingIndexRebuilds()) {
      final DocumentType pendingType = schema.existsIndex(pending.name()) ? null : schema.getTypeOrNull(pending.typeName());
      if (pendingType == null || !SecurityHelper.canAccessType(currentUser, pendingType, SecurityDatabaseUser.ACCESS.READ_RECORD))
        continue;

      final ResultInternal r = new ResultInternal(context.getDatabase());
      r.setProperty("name", pending.name());
      r.setProperty("indexType", pending.indexType());
      r.setProperty("typeName", pending.typeName());
      r.setProperty("properties", Collections.singletonList(pending.propertyNames()));
      r.setProperty("unique", pending.unique());
      r.setProperty("automatic", true);
      r.setProperty("compacting", false);
      r.setProperty("valid", false);
      r.setProperty("pendingRebuild", true);
      r.setProperty("upgradeWarning", pending.failure() != null ?
          "Not created again after a TRUNCATE TYPE: " + (canReadEveryCoveredBucket(schema, currentUser, pending, pendingType) ?
              pending.failure() :
              "the build failed, the cause is in the server log")
              + ". Run REBUILD INDEX once the cause is removed, DROP INDEX to discard it, or CREATE INDEX of the same kind on the same "
              + "properties to replace it" :
          "Dropped by a TRUNCATE TYPE that creates it again when it ends, or by the next open");
      r.setProperty("typeIndexName", pending.name());
      result.add(r);
    }
  }

  /**
   * Sets {@code metadata}: the settings of the {@code METADATA} clause in force on the index, by key, the defaults included
   * (see {@link IndexMetadata#getUserSettings()}). Absent on an index type that has no setting, as on a plain LSM_TREE index.
   * Shared with {@code schema:index:<name>}, so the listing and the detail agree.
   */
  static void setIndexMetadata(final ResultInternal r, final IndexInternal index) {
    // getMetadataForNewFile(), not getMetadata(): a wrapper index type (full-text, geospatial, sparse vector, columnar) keeps
    // its settings outside the underlying LSM-Tree, whose plain definition has none
    final IndexMetadata metadata = index.getMetadataForNewFile();
    if (metadata == null)
      return;
    final Map<String, Object> settings = metadata.getUserSettings();
    if (!settings.isEmpty())
      r.setProperty("metadata", settings);
  }

  /**
   * Whether {@code user} can read the records of every bucket the index of {@code pending} covers: the ones the dropped index covered
   * that are still there, and the buckets of its type and subtypes now. The failure of a build can carry the key values and a record of
   * any of them (the duplicate of a UNIQUE build), and the row of the definition is listed to whoever reads the declaring type (issue
   * #14339). No bound user (embedded usage) reads every bucket.
   */
  private static boolean canReadEveryCoveredBucket(final Schema schema, final SecurityDatabaseUser user,
      final PendingIndexRebuild pending, final DocumentType type) {
    if (user == null)
      return true;
    for (final int bucketId : pending.typeBucketIds())
      if (schema.getBucketByIdIfExists(bucketId) != null && !user.requestAccessOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    for (final int bucketId : type.getBucketIds(true))
      if (!user.requestAccessOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    return true;
  }

  private static SecurityDatabaseUser currentUser(final CommandContext context) {
    return SecurityHelper.currentUser((DatabaseInternal) context.getDatabase());
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FETCH DATABASE METADATA INDEXES";
    if( context.isProfiling() ) {
      result += " (" + getCostFormatted() + ")";
    }
    return result;
  }

}
