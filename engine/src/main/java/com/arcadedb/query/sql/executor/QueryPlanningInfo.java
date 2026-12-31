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

import com.arcadedb.query.facet.FacetSpec;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.GroupBy;
import com.arcadedb.query.sql.parser.LetClause;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.OrderBy;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.Skip;
import com.arcadedb.query.sql.parser.Timeout;
import com.arcadedb.query.sql.parser.Unwind;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.List;
import java.util.Set;

/**
 * Created by luigidellaquila on 19/06/17.
 */
public class QueryPlanningInfo {

  protected Timeout timeout;
  boolean distinct    = false;
  boolean distinctRewrittenAsGroupBy = false;
  boolean expand      = false;
  String  expandAlias = null;

  Projection preAggregateProjection;
  Projection aggregateProjection;
  int        nextAggregateAliasId   = 0;
  // TRUE WHEN addOrderByProjections() ADDED AN AGGREGATE ONLY NEEDED BY THE ORDER BY TO THE AGGREGATE PROJECTION
  boolean    orderByAggregateAdded  = false;
  Projection projection             = null;
  Projection projectionAfterOrderBy = null;
  Projection projectionAfterUnwind  = null;
  // PARALLEL TO THE UNWIND ITEMS: WHETHER AN OPERAND IS EVALUATED ON THE ROW LAID OVER ITS RECORD (ISSUE #11563)
  boolean[]   unwindOperandsOverRecord = null;
  Set<String> unwindHiddenNames        = null;

  LetClause globalLetClause  = null;
  boolean   globalLetPresent = false;

  LetClause perRecordLetClause = null;

  Set<String> buckets;

  SelectExecutionPlan fetchExecutionPlan;

  /**
   * set to true when the distributedFetchExecutionPlans are aggregated in the main execution plan
   */
  public boolean planCreated = false;

  FromClause     target;
  WhereClause    whereClause;

  /**
   * The part of the WHERE clause an index search left behind that has to be evaluated AFTER the per-record LET,
   * because it reads a variable the LET computes. {@code SelectExecutionPlanner.handleTypeAsTargetWithIndex()} moves
   * it back into {@link #whereClause} so that {@code handleWhere()} chains it downstream of {@code handleLet()};
   * every other residual is filtered inside the fetch plan instead. Issue #7153.
   */
  WhereClause    deferredLetWhereClause;
  List<AndBlock> flattenedWhereClause;
  GroupBy        groupBy;
  OrderBy        orderBy;
  Unwind         unwind;
  Skip           skip;
  Limit          limit;
  /**
   * The compiled FACETS clause, null without one. While the match source is planned, {@link #skip} and {@link #limit} are null (the
   * facets count every match, so no fetch may stop early) and the statement's own are held in {@link #deferredSkip} and
   * {@link #deferredLimit}, put back before the projections.
   */
  List<FacetSpec> facets;
  Skip            deferredSkip;
  Limit           deferredLimit;
  /**
   * Whether the statement has no WHERE (an always-true one dropped), and the GROUP BY as the statement wrote it: both read in
   * {@code SelectExecutionPlanner.init} for {@link ColumnarGroupByPlanner}, before an index search can consume {@link #whereClause} and
   * before the projection split swaps a GROUP BY key for a generated alias.
   */
  boolean        whereless;
  GroupBy        writtenGroupBy;
  boolean        orderApplied          = false;
  /**
   * Set while the index searches of several sub types are planned, whose rows are concatenated one sub type after the other: no
   * search may then claim the ORDER BY (issue #14910).
   */
  boolean        subTypesConcatenated  = false;
  boolean        projectionsCalculated = false;
  AndBlock       ridRangeConditions;

  public QueryPlanningInfo copy() {
    //TODO check what has to be copied and what can be just referenced as it is
    final QueryPlanningInfo result = new QueryPlanningInfo();
    result.distinct = this.distinct;
    result.expand = this.expand;
    result.expandAlias = this.expandAlias;
    result.preAggregateProjection = this.preAggregateProjection;
    result.aggregateProjection = this.aggregateProjection;
    result.projection = this.projection;
    result.projectionAfterOrderBy = this.projectionAfterOrderBy;
    result.nextAggregateAliasId = this.nextAggregateAliasId;
    result.orderByAggregateAdded = this.orderByAggregateAdded;
    result.projectionAfterUnwind = this.projectionAfterUnwind;
    result.unwindOperandsOverRecord = this.unwindOperandsOverRecord;
    result.unwindHiddenNames = this.unwindHiddenNames;
    result.globalLetClause = this.globalLetClause;
    result.globalLetPresent = this.globalLetPresent;
    result.perRecordLetClause = this.perRecordLetClause;
    result.buckets = this.buckets;
    result.planCreated = this.planCreated;
    result.target = this.target;
    result.whereClause = this.whereClause;
    result.flattenedWhereClause = this.flattenedWhereClause;
    result.groupBy = this.groupBy;
    result.orderBy = this.orderBy;
    result.unwind = this.unwind;
    result.skip = this.skip;
    result.limit = this.limit;
    result.facets = this.facets;
    result.deferredSkip = this.deferredSkip;
    result.deferredLimit = this.deferredLimit;
    result.whereless = this.whereless;
    result.writtenGroupBy = this.writtenGroupBy;
    result.orderApplied = this.orderApplied;
    result.projectionsCalculated = this.projectionsCalculated;
    result.ridRangeConditions = this.ridRangeConditions;

    return result;
  }
}
