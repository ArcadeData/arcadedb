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
package com.arcadedb.database.async;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.Iterator;

/**
 * Asynchronous Task that looks two vertices up by key, creates the ones that are missing and connects them with an edge.
 * <p>
 * The lookup runs here, in the worker's transaction, and not on the submitting thread: it sees the vertices the earlier tasks of the
 * open batch created and have not committed yet. That is only enough because every task of this class runs on the same worker, see
 * {@link DatabaseAsyncExecutorImpl} (issue #14448).
 * <p>
 * One worker creating everything must not put everything in one bucket, which is what the thread bucket selection of the workers
 * would do: the records are placed by the type's own strategy, as for a synchronous create, the same placement
 * {@code async().createRecord()} asks for. Those buckets are also written by the other workers: concurrent inserts into one page
 * are merged at commit.
 */
public class CreateEdgeByKeysAsyncTask extends CreateEdgeAsyncTask {
  private final String   sourceVertexType;
  private final String[] sourceVertexKeyNames;
  private final Object[] sourceVertexKeyValues;

  private final String   destinationVertexType;
  private final String[] destinationVertexKeyNames;
  private final Object[] destinationVertexKeyValues;

  // Bound onto the worker for the task, so the lookup and the creations are checked against the permissions of the submitter
  private final SecurityDatabaseUser requestUser;

  public CreateEdgeByKeysAsyncTask(final String sourceVertexType, final String[] sourceVertexKeyNames,
      final Object[] sourceVertexKeyValues, final String destinationVertexType, final String[] destinationVertexKeyNames,
      final Object[] destinationVertexKeyValues, final String edgeType, final Object[] edgeAttributes, final boolean light,
      final NewEdgeCallback callback, final SecurityDatabaseUser requestUser) {
    super(null, null, edgeType, edgeAttributes, light, callback);

    this.sourceVertexType = sourceVertexType;
    this.sourceVertexKeyNames = sourceVertexKeyNames;
    this.sourceVertexKeyValues = sourceVertexKeyValues;

    this.destinationVertexType = destinationVertexType;
    this.destinationVertexKeyNames = destinationVertexKeyNames;
    this.destinationVertexKeyValues = destinationVertexKeyValues;

    this.requestUser = requestUser;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL dbContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser previousUser = dbContext != null ? dbContext.getCurrentUser() : null;
    if (dbContext != null)
      dbContext.setCurrentUser(requestUser);

    final boolean previousBucketSelection = dbContext != null && dbContext.perThreadBucketSelection;
    final boolean createdSource;
    final boolean createdDestination;
    final Edge edge;
    try {
      if (dbContext != null)
        dbContext.perThreadBucketSelection = false;

      Identifiable source = lookup(database, sourceVertexType, sourceVertexKeyNames, sourceVertexKeyValues, null);
      createdSource = source == null;
      if (createdSource)
        source = create(database, sourceVertexType, sourceVertexKeyNames, sourceVertexKeyValues);

      // AFTER THE SOURCE WAS CREATED, SO THE SAME KEY ON BOTH ENDS NAMES ONE VERTEX
      Identifiable destination = lookup(database, destinationVertexType, destinationVertexKeyNames, destinationVertexKeyValues,
          createdSource ? source.getIdentity() : null);
      createdDestination = destination == null;
      if (createdDestination)
        destination = create(database, destinationVertexType, destinationVertexKeyNames, destinationVertexKeyValues);

      edge = newEdge(database, source, destination);

      // THE CALLBACK IS USER CODE: IT FINDS THE WORKER AS EVERY OTHER TASK LEAVES IT, STILL AS THE SUBMITTER
      if (dbContext != null)
        dbContext.perThreadBucketSelection = previousBucketSelection;
      report(edge, createdSource, createdDestination);
    } finally {
      if (dbContext != null) {
        dbContext.perThreadBucketSelection = previousBucketSelection;
        dbContext.setCurrentUser(previousUser);
      }
    }
  }

  private static Identifiable lookup(final DatabaseInternal database, final String type, final String[] keyNames,
      final Object[] keyValues, final RID createdByThisTask) {
    final Iterator<Identifiable> result = database.lookupByKey(type, keyNames, keyValues);
    if (!result.hasNext())
      return null;

    // A vertex still pending in the worker's batch, possibly another submitter's, is served by the transaction cache, which asks no
    // grant: ask it here, so the answer does not depend on when the batch commits
    final RID rid = result.next().getIdentity();
    if (!rid.equals(createdByThisTask))
      database.checkPermissionsOnFile(rid.getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
    return rid;
  }

  private static Identifiable create(final DatabaseInternal database, final String type, final String[] keyNames,
      final Object[] keyValues) {
    final MutableVertex vertex = database.newVertex(type);
    for (int i = 0; i < keyNames.length; ++i)
      vertex.set(keyNames[i], keyValues[i]);
    vertex.save();
    return vertex;
  }

  @Override
  public String toString() {
    return "CreateEdgeByKeysAsyncTask(" + sourceVertexType + "->" + destinationVertexType + ")";
  }
}
