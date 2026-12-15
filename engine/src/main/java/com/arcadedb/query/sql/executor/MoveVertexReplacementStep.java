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
import com.arcadedb.database.Document;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.security.SecurityHelper;

/**
 * The first half of {@code MOVE VERTEX} (#14552): gives each vertex the statement moves the record it becomes, a vertex of the target
 * type that is not saved yet, holding the properties of the vertex. The {@code SET / REMOVE / MERGE / CONTENT} steps that follow
 * write to that record, so it is the target type that converts their values and validates the result, as it does for an
 * {@code INSERT INTO <type> SET ...}: a MANDATORY, NOTNULL or MIN/MAX constraint of the target type can be satisfied by the statement,
 * a READONLY property of it can be given, and a property the source type declares differently, or does not declare, takes the value
 * the target type reads. Applied to the vertex that goes, or to the one that was already moved, the values were read by the source
 * type, which refused them or changed them (a DATETIME cut to its date), or the target type refused the record before the statement
 * could complete it. The second half, {@link MoveVertexStep}, saves the record in place of the vertex.
 * <p>
 * A row that is not a vertex (an edge, a document) is refused with a {@link TypeMismatchException} before any operation writes to it
 * (#14810).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class MoveVertexReplacementStep extends AbstractExecutionStep {
  private final String targetType;
  private final String targetBucket;

  public MoveVertexReplacementStep(final Identifier targetType, final Bucket targetBucket, final CommandContext ctx) {
    super(ctx);
    this.targetType = targetType == null ? null : targetType.getStringValue();
    this.targetBucket = MoveVertexStep.bucketNameOf(targetBucket, ctx);
  }

  @Override
  public ResultSet syncPull(final CommandContext ctx, final int records) throws TimeoutException {
    final ResultSet upstream = getPrev().syncPull(ctx, records);
    final DatabaseInternal database = ctx.getDatabase();
    return new ResultSet() {
      @Override
      public boolean hasNext() {
        return upstream.hasNext();
      }

      @Override
      public Result next() {
        final Result item = upstream.next();
        final Vertex source = item.getVertex().orElse(null);
        // A ROW THAT IS NOT A VERTEX IS REFUSED HERE, BEFORE THE SET / REMOVE / MERGE / CONTENT STEPS THAT FOLLOW WRITE TO IT: PASSED
        // THROUGH, IT TOOK THE STATEMENT'S OPERATIONS WHERE IT WAS (A CONTENT WIPED A DOCUMENT) AND THE STATEMENT ANSWERED SUCCESS
        // WITHOUT MOVING ANYTHING (#14810). THE STATEMENT'S TRANSACTION ROLLS BACK THE VERTICES MOVED BEFORE IT
        if (source == null)
          throw new TypeMismatchException(notAVertexMessage(item));

        final String typeName = targetBucket != null ? database.getGraphEngine().typeOfMoveToBucket(source, targetBucket) : targetType;
        final MutableVertex replacement = database.newVertex(typeName);
        SecurityHelper.requireFullyReadable(source, "move a vertex");
        replacement.set(source.propertiesAsMap());
        return new MovingVertexResult(source, replacement);
      }

      @Override
      public void close() {
        upstream.close();
      }
    };
  }

  private static String notAVertexMessage(final Result item) {
    final Document record = item.getElement().orElse(null);
    if (record == null)
      return "MOVE VERTEX cannot move " + item + ": it is not a vertex";
    return "MOVE VERTEX cannot move the " + (record instanceof Edge ? "edge " : "document ") + record.getIdentity() + " of type '"
        + record.getTypeName() + "': it is not a vertex";
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    return spaces + "+ MOVE VERTEX: BUILD THE RECORD IN " + (targetBucket != null ? "BUCKET " + targetBucket : "TYPE " + targetType);
  }
}
