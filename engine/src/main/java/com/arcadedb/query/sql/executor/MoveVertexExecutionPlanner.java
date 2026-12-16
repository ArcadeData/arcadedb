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

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.sql.parser.Batch;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.MoveVertexStatement;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.UpdateOperations;

/**
 * Created by luigidellaquila on 08/08/16.
 */
public class MoveVertexExecutionPlanner {
  private final FromItem         source;
  private final Identifier       targetType;
  private final Bucket           targetBucket;
  private final UpdateOperations updateOperations;
  private final Batch            batch;

  public MoveVertexExecutionPlanner(MoveVertexStatement oStatement) {
    this.source = oStatement.getSource();
    this.targetType = oStatement.getTargetType();
    this.targetBucket = oStatement.getTargetBucket();
    this.updateOperations = oStatement.getUpdateOperations();
    this.batch = oStatement.getBatch();
  }

  public UpdateExecutionPlan createExecutionPlan(final CommandContext ctx, final int limit) {
    UpdateExecutionPlan result = new UpdateExecutionPlan(ctx, limit);

    handleSource(result, ctx, this.source);
    convertToModifiableResult(result, ctx);
    // EACH VERTEX GETS THE RECORD IT BECOMES, A VERTEX OF THE TARGET TYPE THAT IS NOT SAVED YET, AND THE SET / REMOVE / MERGE / CONTENT
    // OPERATIONS WRITE TO THAT RECORD BEFORE THE MOVE SAVES IT: THE TARGET TYPE CONVERTS THEIR VALUES AND VALIDATES THE RESULT AS
    // INSERT INTO <type> SET ... DOES. APPLIED AFTER THE MOVE, A MANDATORY, NOTNULL OR MIN/MAX CONSTRAINT OF THE TARGET TYPE COULD NOT
    // BE SATISFIED BY THE SAME STATEMENT, AND A READONLY PROPERTY OF IT COULD NOT BE GIVEN AT ALL, BEING AN UPDATE OF A RECORD ALREADY
    // SAVED. APPLIED TO THE VERTEX THAT GOES, THE SOURCE TYPE CONVERTED THEM (#14552)
    handleReplacement(result, targetType, targetBucket, ctx);
    handleOperations(result, ctx, this.updateOperations);
    handleTarget(result, targetType, targetBucket, ctx);
    handleBatch(result, ctx, this.batch);
    handleSave(result, ctx);
    return result;
  }

  private void handleReplacement(final UpdateExecutionPlan result, final Identifier targetType, final Bucket targetBucket,
      final CommandContext ctx) {
    result.chain(new MoveVertexReplacementStep(targetType, targetBucket, ctx));
  }

  private void handleTarget(final UpdateExecutionPlan result, final Identifier targetType,
      final Bucket targetBucket,
      final CommandContext ctx) {
    result.chain(new MoveVertexStep(targetType, targetBucket, ctx));
  }

  private void handleBatch(final UpdateExecutionPlan result, final CommandContext ctx, final Batch batch) {
    if (batch != null)
      result.chain(new BatchStep(batch, ctx));
  }

  /**
   * add a step that transforms a normal OResult in a specific object that under setProperty()
   * updates the actual OIdentifiable
   *
   * @param plan the execution plan
   * @param ctx  the executino context
   */
  private void convertToModifiableResult(final UpdateExecutionPlan plan, final CommandContext ctx) {
    plan.chain(new ConvertToUpdatableResultStep(ctx));
  }

  private void handleSave(final UpdateExecutionPlan result, final CommandContext ctx) {
    result.chain(new SaveElementStep(ctx, null, true));
  }

  private void handleOperations(final UpdateExecutionPlan plan, final CommandContext ctx, final UpdateOperations op) {
    if (op != null) {
      switch (op.getType()) {
      case UpdateOperations.TYPE_SET:
        plan.chain(UpdateSetStep.forExistingRecord(op.getUpdateItems(), ctx));
        break;
      case UpdateOperations.TYPE_REMOVE:
        plan.chain(new UpdateRemoveStep(op.getUpdateRemoveItems(), ctx));
        break;
      case UpdateOperations.TYPE_MERGE:
        if (op.getJson() != null)
          plan.chain(new UpdateMergeStep(op.getJson(), ctx));
        else if (op.getExpression() != null)
          plan.chain(new UpdateMergeStep(op.getExpression(), ctx));
        else
          throw new CommandExecutionException("Missing payload for MOVE VERTEX ... MERGE: " + op);
        break;
      case UpdateOperations.TYPE_CONTENT:
        plan.chain(UpdateContentStep.of(op, "MOVE VERTEX", ctx));
        break;
      case UpdateOperations.TYPE_PUT:
      case UpdateOperations.TYPE_INCREMENT:
      case UpdateOperations.TYPE_ADD:
        throw UpdateExecutionPlanner.unsupportedOperation(op, "MOVE VERTEX");
      }
    }
  }

  private void handleSource(final UpdateExecutionPlan result, final CommandContext ctx, final FromItem source) {
    final SelectStatement sourceStatement = new SelectStatement();
    sourceStatement.setTarget(new FromClause());
    sourceStatement.getTarget().setItem(source);
    final SelectExecutionPlanner planner = new SelectExecutionPlanner(sourceStatement);
    final InternalExecutionPlan sourcePlan = planner.createExecutionPlan(ctx, false);
    result.chain(new SubQueryStep(sourcePlan, ctx, ctx));
    // #15537 (HALLOWEEN PROBLEM): THE VERTICES TO MOVE ARE THE ONES THE SOURCE NAMES BEFORE THE FIRST MOVE. THE BARRIER IS NOT LIMITED TO
    // A SOURCE THAT READS A BUCKET OF THE TARGET, AS THE ONE OF INSERT IS: A MOVE ALSO DELETES THE VERTEX AND REWRITES ITS EDGES, SO ONE
    // THAT RETURNS A VERTEX TWICE, OR WALKS THE EDGES, IS DISTURBED WHATEVER THE TARGET. IT COSTS AN ADDRESS PER VERTEX
    result.chain(new MaterializeRecordsInOrderStep(sourcePlan, ctx));
  }
}
