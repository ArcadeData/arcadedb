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
/* JavaCCOptions:MULTI=true,NODE_USES_PARSER=false,VISITOR=true,TRACK_TOKENS=true,NODE_PREFIX=O,NODE_EXTENDS=,NODE_FACTORY=,SUPPORT_USERTYPE_VISIBILITY_PUBLIC=true */
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.InternalBucketNaming;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.IntHashSet;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Level;

/**
 * Explicit lock on a transaction to lock buckets and types in pessimistic way. This avoids the retry mechanism of default implicit locking.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class LocalTransactionExplicitLock implements TransactionExplicitLock {
  // Bounded internal retry budget for the snapshot-vs-lock race against compaction-induced
  // file migration. Safe to retry here because no transaction modifications exist when lock()
  // runs, so each attempt is cheap (no rollback, no page reload). Converges in microseconds
  // instead of burning user-level COMMIT RETRY attempts that incur full BEGIN+...+COMMIT cost.
  // Sized for the worst legitimate case (concurrent compactions across all indexes of a
  // multi-indexed type); persistent retry exhaustion past this signals a real concurrency bug.
  private static final int MAX_INTERNAL_RETRIES = 10;

  private final TransactionContext transactionContext;
  private final IntHashSet         filesToLock = new IntHashSet();
  private final List<String>       typeNames   = new ArrayList<>();
  private final List<String>       bucketNames = new ArrayList<>();

  public LocalTransactionExplicitLock(final TransactionContext transactionContext) {
    this.transactionContext = transactionContext;
  }

  @Override
  public LocalTransactionExplicitLock bucket(final String bucketName) {
    // Collected first: a bucket the user may not write leaves nothing behind in this request, so a caller that catches the refusal
    // can go on naming other buckets and types on it
    collectBucketFileIds(bucketName);
    bucketNames.add(bucketName);
    return this;
  }

  @Override
  public LocalTransactionExplicitLock type(final String typeName) {
    collectTypeFileIds(typeName);
    typeNames.add(typeName);
    return this;
  }

  @Override
  public void lock() {
    ConcurrentModificationException last = null;
    for (int attempt = 0; attempt < MAX_INTERNAL_RETRIES; attempt++) {
      try {
        transactionContext.explicitLock(filesToLock);
        return;
      } catch (final ConcurrentModificationException e) {
        // A compaction migrated one of the snapshotted file IDs between collection and lock check.
        // Re-resolve and try again; the new file ID is visible via mutable.getFileId() after splitIndex swap.
        last = e;
        LogManager.instance().log(this, Level.WARNING,
            "Retrying explicit lock acquisition after compaction-induced file migration (attempt %d/%d, threadId=%d): %s",
            attempt + 1, MAX_INTERNAL_RETRIES, Thread.currentThread().threadId(), e.getMessage());
        refreshFileIds();
      }
    }
    throw new ConcurrentModificationException(
        "Exhausted " + MAX_INTERNAL_RETRIES + " internal retries acquiring explicit lock after compaction-induced file migration. Last error: "
            + last.getMessage());
  }

  /** Whether {@link #lock()} would lock the file; for tests of what the collection takes. */
  boolean collectsFile(final int fileId) {
    return filesToLock.contains(fileId);
  }

  private void refreshFileIds() {
    filesToLock.clear();
    for (final String b : bucketNames)
      collectBucketFileIds(b);
    for (final String t : typeNames)
      collectTypeFileIds(t);
  }

  private void collectBucketFileIds(final String bucketName) {
    final Bucket bucket = transactionContext.getDatabase().getSchema().getBucketByName(bucketName);
    final DocumentType associatedType = transactionContext.getDatabase().getSchema().getInvolvedTypeByBucketId(bucket.getFileId());
    final SecurityDatabaseUser user = SecurityHelper.currentUser(transactionContext.getDatabase());
    if (user != null && !canWriteFile(user, bucket.getFileId()))
      throw refusal(user, associatedType != null ? "type '" + associatedType.getName() + "'" : "bucket '" + bucketName + "'");
    addNonNegative(bucket.getFileId());
    addExternalBucketOf(associatedType, bucket.getFileId());
    addVertexCompanionsOf(bucket);
    if (associatedType != null)
      for (final var typeIndex : associatedType.getAllIndexes(true))
        for (final IndexInternal idx : typeIndex.getIndexesOnBuckets())
          addIndexFileIds(idx);
  }

  private void collectTypeFileIds(final String typeName) {
    final DocumentType type = transactionContext.getDatabase().getSchema().getType(typeName);

    // Before anything is collected: the lock takes the files of the type and of every subtype
    final SecurityDatabaseUser user = SecurityHelper.currentUser(transactionContext.getDatabase());
    if (user != null)
      checkWriteGrantsPolymorphic(user, type, new HashSet<>());

    // Lock all indexes for this type
    for (final var typeIndex : type.getAllIndexes(true))
      for (final IndexInternal idx : typeIndex.getIndexesOnBuckets())
        addIndexFileIds(idx);

    // Lock all currently involved buckets for this type and for every subtype: locking a type locks its subtypes' records,
    // and with them every file a subtype writes on their behalf - its primary buckets, their paired external buckets, the
    // edge-list buckets of its vertices and the stripe pool of its promoted ones. Taking only the subtypes' primary buckets
    // failed the commit of any edge appended to a subtype vertex under the parent's lock (issue #9780). A pool that does not
    // exist yet is not here: the promotion that creates it, or finds it created since, takes it into the lock (issue #15542)
    collectInvolvedBucketsPolymorphic(type, new HashSet<>());

    LogManager.instance().log(this, Level.FINE,
      "Explicit lock for type '%s' will lock %d bucket files (threadId=%d)",
      typeName, filesToLock.size(), Thread.currentThread().threadId());
  }

  /**
   * The lock takes the files a write to the type touches, so it is for a user who may write them: a create, an update or a delete
   * grant on each primary bucket of the type and of its subtypes. The files that follow a primary bucket - its paired external
   * bucket, the edge-list buckets, the files of the indexes - carry the grants of the type, or none of their own.
   */
  private void checkWriteGrantsPolymorphic(final SecurityDatabaseUser user, final DocumentType type, final Set<String> visited) {
    if (!visited.add(type.getName()))
      return;

    final List<Integer> bucketIds = type.getBucketIds(false);
    if (bucketIds.isEmpty()) {
      // A type with no bucket of its own (a time series) is gated by name
      if (!canWriteType(user, type.getName()))
        throw refusal(user, "type '" + type.getName() + "'");
    } else
      for (int i = 0; i < bucketIds.size(); i++)
        if (!canWriteFile(user, bucketIds.get(i)))
          throw refusal(user, "type '" + type.getName() + "'");

    for (final DocumentType subType : type.getSubTypes())
      checkWriteGrantsPolymorphic(user, subType, visited);
  }

  private static boolean canWriteFile(final SecurityDatabaseUser user, final int fileId) {
    return user.requestAccessOnFile(fileId, SecurityDatabaseUser.ACCESS.CREATE_RECORD) || //
        user.requestAccessOnFile(fileId, SecurityDatabaseUser.ACCESS.UPDATE_RECORD) || //
        user.requestAccessOnFile(fileId, SecurityDatabaseUser.ACCESS.DELETE_RECORD);
  }

  private static boolean canWriteType(final SecurityDatabaseUser user, final String typeName) {
    return user.requestAccessOnType(typeName, SecurityDatabaseUser.ACCESS.CREATE_RECORD) || //
        user.requestAccessOnType(typeName, SecurityDatabaseUser.ACCESS.UPDATE_RECORD) || //
        user.requestAccessOnType(typeName, SecurityDatabaseUser.ACCESS.DELETE_RECORD);
  }

  private static SecurityException refusal(final SecurityDatabaseUser user, final String resource) {
    return new SecurityException("User '" + user.getName() + "' is not allowed to create, update or delete records on " + resource);
  }

  private void collectInvolvedBucketsPolymorphic(final DocumentType type, final Set<String> visited) {
    // A type reached through two supertypes (a diamond) is walked once, not once per path down to it
    if (!visited.add(type.getName()))
      return;
    for (final Bucket b : type.getInvolvedBuckets())
      addNonNegative(b.getFileId());
    for (final DocumentType subType : type.getSubTypes())
      collectInvolvedBucketsPolymorphic(subType, visited);
  }

  /**
   * A write into a primary bucket also writes the values of its EXTERNAL properties into the paired {@code _ext} bucket,
   * so locking the primary bucket without it fails the commit-time lock coverage check (issue #9637).
   */
  private void addExternalBucketOf(final DocumentType owner, final int primaryBucketId) {
    if (owner instanceof LocalDocumentType localType) {
      final Integer externalBucketId = localType.getExternalBucketIdFor(primaryBucketId);
      if (externalBucketId != null)
        addNonNegative(externalBucketId);
    }
  }

  /**
   * A write of a vertex of a primary vertex bucket writes its edge lists too: the edge-list buckets of that bucket and, for a
   * vertex promoted to a super-node, the stripe pool of its type, as a {@code LOCK TYPE} takes them for the whole type (issues
   * #9780, #15542). Without them an edge created from or to a vertex of the locked bucket failed the commit-time lock coverage
   * check. A pool that does not exist yet is taken by the promotion that creates it.
   */
  private void addVertexCompanionsOf(final Bucket bucket) {
    final Schema schema = transactionContext.getDatabase().getSchema();
    if (!(schema.getTypeByBucketId(bucket.getFileId()) instanceof VertexType vertexType))
      return;

    addBucketIfExists(schema, InternalBucketNaming.outEdgesBucketName(bucket.getName()));
    addBucketIfExists(schema, InternalBucketNaming.inEdgesBucketName(bucket.getName()));
    for (final Bucket stripe : StripedEdgeList.getStripePool(schema, vertexType.getName(),
        transactionContext.getDatabase().getConfiguration().getValueAsInteger(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES)))
      if (stripe != null)
        addNonNegative(stripe.getFileId());
  }

  private void addBucketIfExists(final Schema schema, final String bucketName) {
    final Bucket bucket = schema.getBucketByNameIfExists(bucketName);
    if (bucket != null)
      addNonNegative(bucket.getFileId());
  }

  private void addNonNegative(final int fileId) {
    if (fileId >= 0)
      filesToLock.add(fileId);
  }

  /**
   * Locks EVERY component file of an index (getFileIds, plural), not just the mutable one (getFileId). A
   * multi-file index - an LSM-Tree with a compacted sub-index, or a vector index with its companion graph
   * file - has its whole file set added to the commit-time lock-coverage check by
   * {@code TransactionIndexContext.addFilesToLock}. Locking only the mutable component leaves the sibling
   * files uncovered, so the coverage check rejects the transaction with a non-retryable
   * "not all the modified resources were locked" error. Keep this symmetric with addFilesToLock.
   */
  private void addIndexFileIds(final IndexInternal idx) {
    // no commit writes the file of an index the transaction does not maintain (COLUMNAR): nothing to lock
    if (idx.getType() != null && !idx.getType().isMaintainedInTransaction())
      return;
    for (final int fileId : idx.getFileIds())
      addNonNegative(fileId);
  }
}
