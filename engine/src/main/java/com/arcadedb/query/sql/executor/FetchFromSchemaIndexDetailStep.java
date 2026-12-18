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

import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.schema.DocumentType;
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

/**
 * Returns a single result containing detailed information about a specific index, including
 * internal statistics from {@link IndexInternal#getStats()}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class FetchFromSchemaIndexDetailStep extends AbstractExecutionStep {

  private final String  indexName;
  private       boolean served = false;

  public FetchFromSchemaIndexDetailStep(final String indexName, final CommandContext context) {
    super(context);
    this.indexName = indexName;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    if (served)
      return new InternalResultSet();

    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      final Schema schema = context.getDatabase().getSchema();
      final Index index = schema.getIndexByName(indexName);
      final IndexInternal indexInternal = (IndexInternal) index;

      // An index of a type the user may not read is answered as one that does not exist, as schema:indexes leaves it out of its
      // listing
      final SecurityDatabaseUser user = SecurityHelper.currentUser(context.getDatabase());
      final DocumentType type = index.getTypeName() == null ? null : schema.getType(index.getTypeName());
      if (!SecurityHelper.canAccessType(user, type, SecurityDatabaseUser.ACCESS.READ_RECORD))
        throw new SchemaException("Index with name '" + indexName + "' was not found");

      final ResultInternal r = new ResultInternal(context.getDatabase());
      r.setProperty("name", index.getName());
      r.setProperty("indexType", index.getType());
      r.setProperty("typeName", index.getTypeName());

      // A manual index is bound to no type and no properties, and IndexMetadata coerces the missing list to an empty one, so the
      // key must be omitted on emptiness - a null check is never false (issue #6005).
      if (!index.getPropertyNames().isEmpty())
        r.setProperty("properties", Collections.singletonList(index.getPropertyNames()));

      final List<String> keyTypes = new ArrayList<>();
      if (indexInternal.getKeyTypes() != null)
        for (final Type k : indexInternal.getKeyTypes())
          keyTypes.add(k.name());
      r.setProperty("keyTypes", keyTypes);

      r.setProperty("unique", index.isUnique());
      r.setProperty("automatic", index.isAutomatic());
      r.setProperty("compacting", indexInternal.isCompacting());
      r.setProperty("valid", indexInternal.isValid());
      // Advisory only, and absent on a healthy index: the reason this one should be rebuilt (see
      // IndexInternal#getUpgradeWarning).
      final String upgradeWarning = indexInternal.getUpgradeWarning();
      if (upgradeWarning != null)
        r.setProperty("upgradeWarning", upgradeWarning);
      r.setProperty("supportsOrderedIterations", index.supportsOrderedIterations());
      r.setProperty("nullStrategy", index.getNullStrategy());

      if (index.getAssociatedBucketId() > -1)
        r.setProperty("associatedBucketId", index.getAssociatedBucketId());

      final int fileId = indexInternal.getFileId();
      if (fileId > -1) {
        r.setProperty("fileId", fileId);
        try {
          r.setProperty("size", FileUtils.getSizeAsString(context.getDatabase().getFileManager().getFile(fileId).getSize()));
        } catch (final IOException e) {
          // IGNORE IT, NO SIZE AVAILABLE
        }
      }

      FetchFromSchemaIndexesStep.setIndexMetadata(r, indexInternal);

      // Read-only: it never runs the drift check, so a drift can be looked at before a query repairs it
      // The counters and the figures count every record the index holds entries of, those a read rule hides included
      final boolean countsWithheld = SecurityHelper.hasFineGrainedReadRules(context.getDatabase());
      final Map<String, Object> bm25 = countsWithheld ? null : LSMTreeFullTextIndex.describeCorpusCounters(index);
      if (bm25 != null)
        r.setProperty("bm25", bm25);

      // The figures are counted over every record the index holds entries of
      final Map<String, Long> stats = !countsWithheld && canReadEveryBucketOf(user, index) ? indexInternal.getStats() : null;
      if (stats != null)
        for (final Map.Entry<String, Long> entry : stats.entrySet())
          r.setProperty(entry.getKey(), entry.getValue());

      served = true;

      return new InternalResultSet(r);
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * Whether {@code user} may read every bucket {@code index} holds entries of: the index of a type holds those of its sub types
   * too, which may carry grants of their own. A {@code null} user may.
   */
  private static boolean canReadEveryBucketOf(final SecurityDatabaseUser user, final Index index) {
    if (user == null)
      return true;

    if (index instanceof final TypeIndex typeIndex) {
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
        if (!user.requestAccessOnFile(bucketIndex.getAssociatedBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD))
          return false;
      return true;
    }

    return index.getAssociatedBucketId() < 0
        || user.requestAccessOnFile(index.getAssociatedBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FETCH INDEX DETAIL '" + indexName + "'";
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";
    return result;
  }
}
