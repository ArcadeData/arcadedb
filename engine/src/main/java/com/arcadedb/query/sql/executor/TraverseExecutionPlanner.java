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

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.query.sql.parser.*;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalDocumentType;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class TraverseExecutionPlanner {
  private final List<TraverseProjectionItem> projections;
  private final FromClause                   target;
  private final WhereClause                  whileClause;
  private final WhereClause                  postFilter;
  private final TraverseStatement.Strategy   strategy;
  private final PInteger                     maxDepth;
  private final Skip                         skip;
  private final Limit                        limit;
  private final Timeout                      timeout;

  public TraverseExecutionPlanner(final TraverseStatement statement) {
    //copying the content, so that it can be manipulated and optimized
    this.projections = statement.getProjections() == null ?
        null :
        statement.getProjections().stream().map(x -> x.copy()).collect(Collectors.toList());

    this.target = statement.getTarget();
    this.whileClause = statement.getWhileClause() == null ? null : statement.getWhileClause().copy();
    this.postFilter = statement.getPostFilter() == null ? null : statement.getPostFilter().copy();

    this.strategy = statement.getStrategy() == null ? TraverseStatement.Strategy.DEPTH_FIRST : statement.getStrategy();
    this.maxDepth = statement.getMaxDepth() == null ? null : statement.getMaxDepth().copy();

    this.skip = statement.getSkip();
    this.limit = statement.getLimit();
    this.timeout = statement.getTimeout() == null ? null : statement.getTimeout().copy();
  }

  public InternalExecutionPlan createExecutionPlan(final CommandContext context) {
    final SelectExecutionPlan result = new SelectExecutionPlan(context, limit != null ? limit.getPlanningValue(context) : 0);

    handleFetchFromTarget(result, context);

    handleTraversal(result, context);

    if (skip != null) {
      result.chain(new SkipExecutionStep(skip, context));
    }
    if (limit != null) {
      result.chain(new LimitExecutionStep(limit, context));
    }

    // Chained last so it wraps everything the statement does. TRAVERSE accepted no TIMEOUT clause until issue
    // #6304 - the grammar had one for SELECT and UPDATE only - so bounding one expensive traversal meant
    // changing arcadedb.command.timeout database-wide.
    final TimeoutStep timeoutStep = StatementTimeouts.stepFor(timeout, context);
    if (timeoutStep != null)
      result.chain(timeoutStep);

    return result;
  }

  private void handleTraversal(final SelectExecutionPlan result, final CommandContext context) {
    switch (strategy) {
      case BREADTH_FIRST:
        result.chain(new BreadthFirstTraverseStep(this.projections, this.whileClause, this.postFilter, maxDepth, context));
        break;
      case DEPTH_FIRST:
        result.chain(new DepthFirstTraverseStep(this.projections, this.whileClause, this.postFilter, maxDepth, context));
        break;
    }
    //TODO
  }

  private void handleFetchFromTarget(final SelectExecutionPlan result, final CommandContext context) {

    final FromItem target = this.target == null ? null : this.target.getItem();
    if (target == null) {
      handleNoTarget(result, context);
    } else if (target.getIdentifier() != null) {
      final Identifier identifier = target.getIdentifier();
      // A context variable ($x, $parent.$current, $parent.$current.children) is resolved when the traversal runs, as
      // SELECT does for a variable it cannot resolve while planning (issue #12084): a script LET is set after the
      // whole script is planned. A back-tick quoted `$x` stays a type name.
      if (!identifier.isQuoted() && identifier.getStringValue().startsWith("$"))
        result.chain(new FetchFromVariableStep(identifier.getStringValue(), target.getModifier(), context));
      else
        handleClassAsTarget(result, this.target, context);
    } else if (target.getBucket() != null) {
      handleClustersAsTarget(result, List.of(target.getBucket()), context);
    } else if (target.getBucketList() != null) {
      handleClustersAsTarget(result, target.getBucketList().toListOfClusters(), context);
    } else if (target.getStatement() != null) {
      handleSubqueryAsTarget(result, target.getStatement(), context);
    } else if (target.getFunctionCall() != null) {
      //        handleFunctionCallAsTarget(result, target.getFunctionCall(), context);//TODO
      throw new CommandExecutionException("function call as target is not supported yet");
    } else if (target.getInputParam() != null) {
      handleInputParamAsTarget(result, target.getInputParam(), context);
    } else if (target.getIndex() != null) {
      handleIndexAsTarget(result, target.getIndex(), context);
    } else if (target.getRids() != null) {
      // #12733: the literal empty list (FROM []) is an empty target, FetchFromRidsStep answers no rows for it
      handleRidsAsTarget(result, target.getRids(), context);
    } else if (target.getResultSet() != null) {
      result.chain(new FetchFromResultsetStep(target.getResultSet(), context));
    } else {
      throw new CommandSemanticException("Unsupported target '" + target + "'");
    }
  }

  private void handleInputParamAsTarget(final SelectExecutionPlan result, final InputParameter inputParam,
                                        final CommandContext context) {
    Object paramValue = inputParam.getValue(context.getInputParameters());

    if (paramValue instanceof String string && RID.is(paramValue))
      paramValue = context.getDatabase().newRID(string);

    if (paramValue == null) {
      result.chain(new EmptyStep(context));//nothing to return
    } else if (paramValue instanceof LocalDocumentType type) {
      final FromClause from = new FromClause();
      final FromItem item = new FromItem();
      from.setItem(item);
      item.setIdentifier(new Identifier(type.getName()));
      handleClassAsTarget(result, from, context);
    } else if (paramValue instanceof String string) {
      //strings are treated as classes
      final FromClause from = new FromClause();
      final FromItem item = new FromItem();
      from.setItem(item);
      item.setIdentifier(new Identifier(string));
      handleClassAsTarget(result, from, context);
    } else if (paramValue instanceof Identifiable identifiable) {
      final RID orid = SelectExecutionPlanner.savedIdentity(identifiable);
      final Rid rid = new Rid();
      final PInteger bucket = new PInteger();
      bucket.setValue(orid.getBucketId());
      final PInteger position = new PInteger();
      position.setValue(orid.getPosition());
      rid.setLegacy(true);
      rid.setBucket(bucket);
      rid.setPosition(position);

      handleRidsAsTarget(result, List.of(rid), context);
    } else if (paramValue instanceof Iterable iterable) {
      //try list of RIDs
      final List<Rid> rids = new ArrayList<>();
      for (final Object x : iterable) {
        final RID orid = SelectExecutionPlanner.savedIdentity(SelectExecutionPlanner.collectionTargetElement(x, paramValue, context));

        final Rid rid = new Rid();
        final PInteger bucket = new PInteger();
        bucket.setValue(orid.getBucketId());
        final PInteger position = new PInteger();
        position.setValue(orid.getPosition());
        rid.setLegacy(true);
        rid.setBucket(bucket);
        rid.setPosition(position);

        rids.add(rid);
      }
      handleRidsAsTarget(result, rids, context);
    } else
      throw SelectExecutionPlanner.invalidParameterTarget(inputParam, paramValue);
  }

  private void handleNoTarget(final SelectExecutionPlan result, final CommandContext context) {
    result.chain(new EmptyDataGeneratorStep(1, context));
  }

  private void handleIndexAsTarget(final SelectExecutionPlan result, final IndexIdentifier indexIdentifier,
                                   final CommandContext context) {
    final String indexName = indexIdentifier.getIndexName();
    final RangeIndex index = (RangeIndex) context.getDatabase().getSchema().getIndexByName(indexName);
    if (index == null) {
      throw new SchemaException("Index not found: " + indexName);
    }

    switch (indexIdentifier.getType()) {
      case INDEX:
        if (!index.supportsOrderedIterations()) {
          throw new CommandExecutionException("Index " + indexName + " does not allow iteration without a condition");
        }
        result.chain(new FetchFromIndexStep(index, null, null, context));
        result.chain(new GetValueFromIndexEntryStep(context, null));
        break;
      case VALUES:
      case VALUESASC:
        if (!index.supportsOrderedIterations()) {
          throw new CommandExecutionException("Index " + indexName + " does not allow iteration on values");
        }
        result.chain(new FetchFromIndexValuesStep(index, true, context));
        result.chain(new GetValueFromIndexEntryStep(context, null));
        break;
      case VALUESDESC:
        if (!index.supportsOrderedIterations()) {
          throw new CommandExecutionException("Index " + indexName + " does not allow iteration on values");
        }
        result.chain(new FetchFromIndexValuesStep(index, false, context));
        result.chain(new GetValueFromIndexEntryStep(context, null));
        break;
    }
  }

  private void handleRidsAsTarget(final SelectExecutionPlan plan, final List<Rid> rids, final CommandContext context) {
    final List<RID> actualRids = new ArrayList<>();
    for (final Rid rid : rids) {
      actualRids.add(rid.toRecordId((Result) null, context));
    }
    plan.chain(new FetchFromRidsStep(actualRids, context));
  }

  private void handleClassAsTarget(final SelectExecutionPlan plan, final FromClause queryTarget, final CommandContext context) {
    final Identifier identifier = queryTarget.getItem().getIdentifier();

    // A TRAVERSE rooted on a LIGHTWEIGHT edge type would read the type's bucket, which holds nothing by
    // construction, and report that as a clean empty traversal - the symptom issue #7477 fixes on the SELECT side.
    // Routed to the same vertex walk SELECT uses (issue #7477/#7478) now that AbstractTraverseStep's dedup no
    // longer collapses every lightweight edge of a type into one (issue #7480): it used to key on (bucketId,
    // position) through a plain RidHashSet, a pair every lightweight edge of a type shares, which is why routing
    // the planner alone used to hand TRAVERSE three edges and get one back.
    if (EdgeType.holdsLightweightEdges(context.getDatabase().getSchema().getType(identifier.getStringValue()))) {
      plan.chain(new FetchFromLightweightEdgeTypeStep(identifier.getStringValue(), context));
      return;
    }

    final Boolean orderByRidAsc = null;//null: no order. true: asc, false:desc
    final FetchFromTypeExecutionStep fetcher = new FetchFromTypeExecutionStep(identifier.getStringValue(), null, context,
        orderByRidAsc);
    plan.chain(fetcher);
  }

  private void handleClustersAsTarget(final SelectExecutionPlan plan, final List<Bucket> clusters, final CommandContext context) {
    if (clusters.size() == 1) {
      final FetchFromClusterExecutionStep step = new FetchFromClusterExecutionStep(bucketIdOf(clusters.getFirst(), context), context);
      plan.chain(step);
    } else {
      final int[] bucketIds = new int[clusters.size()];
      for (int i = 0; i < clusters.size(); i++)
        bucketIds[i] = bucketIdOf(clusters.get(i), context);
      final FetchFromClustersExecutionStep step = new FetchFromClustersExecutionStep(bucketIds, context, null);
      plan.chain(step);
    }
  }

  /** The id of the bucket a target names, by number, by name or by input parameter (FROM bucket::name, FROM bucket:?) (#12480). */
  private static int bucketIdOf(final Bucket bucket, final CommandContext context) {
    if (bucket.getBucketNumber() != null)
      return bucket.getBucketNumber();
    return context.getDatabase().getSchema().getBucketByName(bucket.resolveName(context.getInputParameters())).getFileId();
  }

  private void handleSubqueryAsTarget(final SelectExecutionPlan plan, final Statement subQuery, final CommandContext context) {
    final BasicCommandContext subCtx = new BasicCommandContext();
    subCtx.setDatabase(context.getDatabase());
    subCtx.setParent(context);
    final InternalExecutionPlan subExecutionPlan = subQuery.createExecutionPlan(subCtx);
    plan.chain(new SubQueryStep(subExecutionPlan, context, subCtx));
  }
}
