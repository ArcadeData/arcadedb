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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.Batch;
import com.arcadedb.query.sql.parser.DeleteStatement;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.IndexIdentifier;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.Timeout;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.VertexType;

import java.util.List;

/**
 * Created by luigidellaquila on 08/08/16.
 */
public class DeleteExecutionPlanner {
  private final FromClause  fromClause;
  private final WhereClause whereClause;
  private final boolean     returnBefore;
  private final Projection  returnProjection;
  private final Limit       limit;
  private final Batch       batch;
  private final Timeout     timeout;
  private final boolean     unsafe;
  private final boolean     deleteVertex;
  private final DmlSourcePlanKey sourcePlanKey;
  private final boolean     answerCappedAtProfiledQuota;

  public DeleteExecutionPlanner(final DeleteStatement stm) {
    this.answerCappedAtProfiledQuota = stm.isAnswerCappedAtProfiledQuota();
    this.sourcePlanKey = stm.getSourcePlanKey();
    this.fromClause = stm.getFromClause() == null ? null : stm.getFromClause().copy();
    this.whereClause = stm.getWhereClause() == null ? null : stm.getWhereClause().copy();
    this.returnBefore = stm.isReturnBefore();
    this.returnProjection = stm.getReturnProjection() == null ? null : stm.getReturnProjection().copy();
    this.limit = stm.getLimit();
    this.batch = stm.getBatch();
    this.timeout = stm.getTimeout() == null ? null : stm.getTimeout().copy();
    this.unsafe = stm.isUnsafe();
    this.deleteVertex = stm.isDeleteVertex();
  }

  public DeleteExecutionPlan createExecutionPlan(final CommandContext context) {
    final DeleteExecutionPlan result = new DeleteExecutionPlan(context, 0);
    // A statement of a script: the quota of the user caps the rows it answers, not the records it deletes (issue #12888)
    if (answerCappedAtProfiledQuota)
      result.capAnswerAtQuota(context);

    if (deleteVertex)
      checkVertexTarget(context);

    // THE SAMPLES OF A TIMESERIES TYPE ARE NOT RECORDS: THEY ARE DELETED BY THE ENGINE OF THE TYPE, BY TIME RANGE AND TAGS (issue #10342)
    final LocalTimeSeriesType tsType = timeSeriesTarget(fromClause, context);
    if (tsType != null) {
      handleTimeSeriesTarget(result, tsType, context);
      return result;
    }

    if (handleIndexAsTarget(result, fromClause.getItem().getIndex(), whereClause, context)) {
      if (limit != null)
        throw new InvalidArgumentException("Cannot apply a LIMIT on a delete from index");

      if (unsafe)
        throw new InvalidArgumentException("Cannot apply a UNSAFE on a delete from index");

      if (returnBefore)
        throw new InvalidArgumentException("Cannot apply a RETURN BEFORE or a RETURNING on a delete from index");

      if (timeout != null)
        throw new InvalidArgumentException("Cannot apply a TIMEOUT on a delete from index");

      handleReturn(result, context, this.returnBefore);
    } else {
      // Taken from the statement as written, before the source plan is built from it (issue #12593)
      final SubquerySourceSelection sourceSelection = SubquerySourceSelection.of(fromClause, whereClause, context);
      handleTarget(result, context, this.fromClause, this.whereClause);
      handleTimeout(result, context);
      handleUnsafe(result, context, this.unsafe);
      handleLimit(result, context, this.limit);
      handleDelete(result, context, sourceSelection);
      handleBatch(result, context, this.batch);
      handleReturn(result, context, this.returnBefore);
    }
    return result;
  }

  /**
   * {@code DELETE VERTEX} names a vertex type, or a target whose records are each checked by the {@link DeleteStep} (issue #11620).
   * A type that is not a vertex type is refused before anything runs, so the answer does not depend on whether it holds records.
   */
  private void checkVertexTarget(final CommandContext context) {
    if (fromClause.getItem().getIndex() != null)
      throw new CommandSemanticException("Cannot apply VERTEX on a delete from index: it removes index entries, not vertices");
    final Identifier identifier = fromClause.getItem().getIdentifier();
    if (identifier == null)
      return;
    final DocumentType type = context.getDatabase().getSchema().getTypeOrNull(identifier.getStringValue());
    if (type != null && !(type instanceof VertexType))
      throw new CommandSemanticException(
          "DELETE VERTEX cannot delete from the type '" + type.getName() + "': it is not a vertex type. Use DELETE FROM to delete its records");
  }

  /** The TIMESERIES type the statement deletes from, or {@code null} when its target is anything else. */
  private static LocalTimeSeriesType timeSeriesTarget(final FromClause target, final CommandContext context) {
    final Identifier identifier = target != null && target.getItem() != null ? target.getItem().getIdentifier() : null;
    return identifier != null && context.getDatabase().getSchema()
        .getTypeOrNull(identifier.getStringValue()) instanceof LocalTimeSeriesType tsType ? tsType : null;
  }

  /**
   * {@code DELETE FROM <timeseries type> [WHERE <time range> AND <tag> = <value> ...]} (issue #10342): the whole statement is one
   * step, which hands the engine the time range and the tag filter. What cannot be deleted exactly is refused, since a DELETE that
   * took more than the WHERE says could not be put back: a predicate on a FIELD column, an OR, any other function of the
   * timestamp; and what a time series cannot honour - a LIMIT, a BATCH, the records BEFORE the delete - is refused rather than ignored.
   */
  private void handleTimeSeriesTarget(final DeleteExecutionPlan result, final LocalTimeSeriesType tsType, final CommandContext context) {
    if (limit != null)
      throw new InvalidArgumentException("Cannot apply a LIMIT to a DELETE on the TIMESERIES type '" + tsType.getName()
          + "': it removes every sample the time range and the tags name");
    if (batch != null)
      throw new InvalidArgumentException("Cannot apply a BATCH to a DELETE on the TIMESERIES type '" + tsType.getName() + "'");
    if (returnBefore)
      throw new InvalidArgumentException("Cannot apply a RETURN BEFORE or a RETURNING to a DELETE on the TIMESERIES type '" + tsType.getName()
          + "': a sample is not a record");
    if (timeout != null)
      throw new InvalidArgumentException("Cannot apply a TIMEOUT to a DELETE on the TIMESERIES type '" + tsType.getName() + "'");

    final SelectExecutionPlanner.TimeSeriesDeleteScope scope = SelectExecutionPlanner.timeSeriesDeleteScope(tsType, whereClause, context);
    if (scope == null)
      throw new InvalidArgumentException("Cannot DELETE from the TIMESERIES type '" + tsType.getName() + "' with this WHERE: it removes "
          + "the samples in a time range of the timestamp column '" + tsType.getTimestampColumn() + "' with the given values of the TAG "
          + "columns, joined by AND (for example WHERE " + tsType.getTimestampColumn() + " < '2024-01-01' AND <tag> = 'x'). A "
          + "predicate on a FIELD column, an OR, or any other expression is not supported: a sample is never updated, and the "
          + "samples to remove are named by their time and their series");
    result.chain(new DeleteFromTimeSeriesStep(tsType, scope.fromTs(), scope.toTs(), scope.tagFilter(), context));
  }

  private boolean handleIndexAsTarget(final DeleteExecutionPlan result, final IndexIdentifier indexIdentifier,
      final WhereClause whereClause,
      final CommandContext context) {
    if (indexIdentifier == null) {
      return false;
    }
    final String indexName = indexIdentifier.getIndexName();
    final RangeIndex index = SelectExecutionPlanner.indexTarget(indexName, context);
    final List<AndBlock> flattenedWhereClause = whereClause == null ? null : whereClause.flatten();

    switch (indexIdentifier.getType()) {
    case INDEX:
      final BooleanExpression keyCondition;
      BooleanExpression ridCondition = null;
      if (flattenedWhereClause == null || flattenedWhereClause.size() == 0) {
        //TODO
//        if (!index.supportsOrderedIterations()) {
        throw new CommandSemanticException("Index " + indexName + " does not allow iteration without a condition");
//        }
      } else if (flattenedWhereClause.size() > 1) {
        throw new CommandSemanticException("Index queries with this kind of condition are not supported yet: " + whereClause);
      } else {
        final AndBlock andBlock = flattenedWhereClause.getFirst();
        // the index does all the filtering and this branch returns: the WHERE clause is kept only to name it in a refusal
        if (andBlock.getSubBlocks().size() == 1) {
          keyCondition = getKeyCondition(andBlock);
          if (keyCondition == null) {
            throw new CommandSemanticException("Index queries with this kind of condition are not supported yet: " + whereClause);
          }
        } else if (andBlock.getSubBlocks().size() == 2) {
          keyCondition = getKeyCondition(andBlock);
          ridCondition = getRidCondition(andBlock);
          if (keyCondition == null || ridCondition == null) {
            throw new CommandSemanticException("Index queries with this kind of condition are not supported yet: " + whereClause);
          }
        } else {
          throw new CommandSemanticException("Index queries with this kind of condition are not supported yet: " + whereClause);
        }
      }
      // The rid condition is applied by the step itself, to the entries it removes: its rows carry no "rid", so a filter after it
      // would drop every one of them and the statement would answer a count of 0 for entries it removed
      result.chain(new DeleteFromIndexStep(index, keyCondition, null, ridCondition, context));
      return true;
    case VALUES:
    case VALUESASC:
    case VALUESDESC:
      // The records are deleted, not the index entries: the statement goes on as a delete of the records of a SELECT from the
      // same target, whose source plan walks the index and applies the WHERE. Nothing is chained here: a fetch of the index in
      // front of that plan would open a cursor nobody reads, since the SubQueryStep answers from its own plan (issue #15030).
      // The index is checked now, so an index that cannot be walked is refused the same way by every statement
      SelectExecutionPlanner.checkIteratesOnValues(index, indexName);
      break;
    }
    return false;
  }

  private void handleDelete(final DeleteExecutionPlan result, final CommandContext context,
      final SubquerySourceSelection sourceSelection) {
    result.chain(new DeleteStep(context, returnProjection, returnBefore, deleteVertex, sourceMayRepeatARecord(), sourceSelection));
  }

  /**
   * Whether two rows of the source plan can name one record (issue #12256). A scan of a type or of one bucket cannot: a record lives
   * in one bucket, and the select planner puts a distinct step behind any fetch that could meet one twice (an index lookup of an IN
   * or an OR). Every other source can: a subquery ({@code expand(out())} over parallel edges), a list of RIDs, a parameter, a
   * variable, a list of buckets. The {@link DeleteStep} then deletes each record once, which costs one entry per deleted record for
   * the whole statement, a cost a plain scan has no reason to pay - least of all under {@code BATCH n}, where the transaction forgets
   * its deletes at each commit and the step does not.
   */
  private boolean sourceMayRepeatARecord() {
    final FromItem item = fromClause.getItem();
    if (item.getBucket() != null)
      return false;
    final Identifier identifier = item.getIdentifier();
    return identifier == null || item.getModifier() != null || identifier.getStringValue().startsWith("$");
  }

  private void handleBatch(final DeleteExecutionPlan result, final CommandContext context, final Batch batch) {
    if (batch != null)
      result.chain(new BatchStep(batch, context));
  }

  private void handleUnsafe(final DeleteExecutionPlan result, final CommandContext context, final boolean unsafe) {
    if (!unsafe)
      result.chain(new CheckSafeDeleteStep(context));
  }

  private void handleReturn(final DeleteExecutionPlan result, final CommandContext context, final boolean returnBefore) {
    // A RETURNING projection (issue #11392) is computed by the DeleteStep itself, on each record before it is deleted
    if (!returnBefore)
      result.chain(new CountStep(context));
  }

  private void handleLimit(final UpdateExecutionPlan plan, final CommandContext context, final Limit limit) {
    if (limit != null)
      plan.chain(new LimitExecutionStep(limit, context));
  }

  private void handleTarget(final UpdateExecutionPlan result,
      final CommandContext context,
      final FromClause fromClause,
      final WhereClause whereClause) {
    result.chain(new SubQueryStep(SelectExecutionPlanner.createSourcePlan(fromClause, whereClause, timeout, sourcePlanKey, context), context, context));
    // #14870: a $parent sub-query of the WHERE reads the target: the records are chosen before the first one is deleted, or it
    // sees the deletes of the statement itself
    if (UpdateExecutionPlanner.holdsCorrelatedSubQuery(whereClause))
      result.chain(new MaterializeRecordsStep(context, limit != null ? limit.getPlanningValue(context) : 0));
  }

  /** The TIMEOUT clause bounds the whole statement, the scan of its source included, as it does for UPDATE (issue #14812). */
  private void handleTimeout(final DeleteExecutionPlan result, final CommandContext context) {
    final TimeoutStep step = StatementTimeouts.stepFor(timeout, context);
    if (step != null)
      result.chain(step);
  }

  private BooleanExpression getKeyCondition(final AndBlock andBlock) {
    for (final BooleanExpression exp : andBlock.getSubBlocks()) {
      final String str = exp.toString();
      if (str.length() < 5)
        continue;

      if ("key ".equalsIgnoreCase(str.substring(0, 4)))
        return exp;
    }
    return null;
  }

  private BooleanExpression getRidCondition(final AndBlock andBlock) {
    for (final BooleanExpression exp : andBlock.getSubBlocks()) {
      final String str = exp.toString();
      if (str.length() < 5)
        continue;

      if ("rid ".equalsIgnoreCase(str.substring(0, 4)))
        return exp;

    }
    return null;
  }
}
