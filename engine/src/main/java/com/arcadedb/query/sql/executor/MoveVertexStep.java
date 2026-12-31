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
import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.Identifier;

/**
 * The second half of {@code MOVE VERTEX}, after {@link MoveVertexReplacementStep} and the {@code SET / REMOVE / MERGE / CONTENT} steps
 * that write to the record each vertex becomes (#14552): deletes the vertex and saves that record, where it is validated by the
 * target type with everything the statement gave it.
 * <p>
 * Created by luigidellaquila on 14/02/17.
 */
public class MoveVertexStep extends AbstractExecutionStep {
  private final String targetBucket;
  private final String targetType;

  public MoveVertexStep(final Identifier targetType, final Bucket targetBucket, final CommandContext ctx) {
    super(ctx);
    this.targetType = targetType == null ? null : targetType.getStringValue();
    this.targetBucket = bucketNameOf(targetBucket, ctx);
  }

  /** The name of the bucket the statement moves to, which it can name by its number; null when it moves to a type. */
  static String bucketNameOf(final Bucket bucket, final CommandContext ctx) {
    if (bucket == null)
      return null;
    final String name = bucket.getBucketName();
    return name != null ? name : ctx.getDatabase().getSchema().getBucketById(bucket.getBucketNumber()).getName();
  }

  @Override
  public ResultSet syncPull(final CommandContext ctx, final int records) throws TimeoutException {
    final ResultSet prevResult = getPrev().syncPull(ctx, records);

    // The moved vertices are re-created under the target type/bucket with a brand-new RID, from the record each one became under the
    // SET/REMOVE/MERGE/CONTENT operations of the statement (#14552), so the vertex is validated in the target type with them
    // applied. Replace each input result with an updatable result wrapping the new record, so that the final save acts on the moved
    // vertex and the new RID is returned to the caller.
    final DatabaseInternal database = ctx.getDatabase();
    final InternalResultSet result = new InternalResultSet();
    while (prevResult.hasNext()) {
      final Result item = prevResult.next();
      // MoveVertexReplacementStep refuses every row that is not a vertex before the update steps write to it (#14810), so every
      // row that reaches this step is a vertex being moved
      if (!(item instanceof MovingVertexResult moving))
        throw new IllegalStateException("MOVE VERTEX expected a vertex being moved, found " + item);
      final RID newIdentity = database.getGraphEngine().moveTo(moving.source(), moving.replacement(), targetBucket);
      final Vertex moved = database.lookupByRID(newIdentity, true).asVertex();
      result.add(new UpdatableResult(moved.modify()));
    }
    return result;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    String spaces = ExecutionStepInternal.getIndent(depth, indent);
    StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ MOVE VERTEX TO ");
    if (targetType != null) {
      result.append("TYPE ");
      result.append(targetType);
    }
    if (targetBucket != null) {
      result.append("BUCKET ");
      result.append(targetBucket);
    }
    return result.toString();
  }
}
