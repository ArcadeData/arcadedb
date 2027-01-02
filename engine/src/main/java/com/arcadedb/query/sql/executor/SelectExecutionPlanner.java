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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.facet.FacetFilterEvaluator;
import com.arcadedb.query.facet.FacetSpec;
import com.arcadedb.query.facet.FacetSpecCompiler;
import com.arcadedb.query.sql.executor.ColumnarGroupByPlanner.ColumnarGroupByPlan;
import com.arcadedb.query.sql.parser.AggregateProjectionSplit;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.ArrayLiteralExpression;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.query.sql.parser.BinaryCompareOperator;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BetweenCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.ContainsAllCondition;
import com.arcadedb.query.sql.parser.ContainsAnyCondition;
import com.arcadedb.query.sql.parser.ContainsCondition;
import com.arcadedb.query.sql.parser.ContainsKeyOperator;
import com.arcadedb.query.sql.parser.ContainsTextCondition;
import com.arcadedb.query.sql.parser.ContainsValueCondition;
import com.arcadedb.query.sql.parser.EqualsCompareOperator;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.FacetItem;
import com.arcadedb.query.sql.parser.FacetRangeItem;
import com.arcadedb.query.sql.parser.FacetsClause;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GeneratedAlias;
import com.arcadedb.query.sql.parser.GroupBy;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.InCondition;
import com.arcadedb.query.sql.parser.IndexIdentifier;
import com.arcadedb.query.sql.parser.InputParameter;
import com.arcadedb.query.sql.parser.IsNotNullCondition;
import com.arcadedb.query.sql.parser.IsNullCondition;
import com.arcadedb.query.sql.parser.JsonItem;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LetClause;
import com.arcadedb.query.sql.parser.LetItem;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.LikeOperator;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.query.sql.parser.MathExpression;
import com.arcadedb.query.sql.parser.MethodCall;
import com.arcadedb.query.sql.parser.Modifier;
import com.arcadedb.query.sql.parser.NeOperator;
import com.arcadedb.query.sql.parser.NeqOperator;
import com.arcadedb.query.sql.parser.Node;
import com.arcadedb.query.sql.parser.NotBlock;
import com.arcadedb.query.sql.parser.OrBlock;
import com.arcadedb.query.sql.parser.OrderBy;
import com.arcadedb.query.sql.parser.OrderByItem;
import com.arcadedb.query.sql.parser.ParenthesisBlock;
import com.arcadedb.query.sql.parser.ParenthesisExpression;
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.ProjectionItem;
import com.arcadedb.query.sql.parser.RecordAttribute;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.SchemaIdentifier;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.SuffixIdentifier;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.Timeout;
import com.arcadedb.query.sql.parser.TraverseStatement;
import com.arcadedb.query.sql.parser.SubQueryCollector;
import com.arcadedb.query.sql.parser.ValueExpression;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.engine.timeseries.AggregationType;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.FieldFilter;
import com.arcadedb.engine.timeseries.MultiColumnAggregationRequest;
import com.arcadedb.engine.timeseries.TagFilter;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.codec.TimeSeriesCodec;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.math.SQLFunctionEval;
import com.arcadedb.function.sql.time.SQLFunctionTimeBucket;
import com.arcadedb.function.sql.time.SQLFunctionTsLast;
import com.arcadedb.function.sql.vector.RecordPredicateRidSet;
import com.arcadedb.query.sql.parser.BaseIdentifier;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.schema.TypeIndexBuilder;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.Pair;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Schema.INDEX_TYPE.FULL_TEXT;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class SelectExecutionPlanner {
  private static final BigDecimal        BIG_LONG_MIN    = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal        BIG_LONG_MAX    = BigDecimal.valueOf(Long.MAX_VALUE);
  private static final String            LOCAL_NODE_NAME = "local";
  /** The variable a scoring indexed function such as {@code SEARCH_INDEX} sets on every row it matches. */
  private static final String            SCORE_VARIABLE  = "$score";
  private final        SelectStatement   statement;
  private              QueryPlanningInfo info;
  /**
   * Whether the plan was shaped by the value of an input parameter (the bounds a {@code LIKE :p} contributes to an index
   * search are computed from it), and so must not be reused for another set of parameters.
   */
  private              boolean           planDependsOnInputParameters;
  // the types answered from their sub types alone because they had no record of their own when planned (issue #14905)
  private              List<String>      typesWithoutOwnRecords;
  /**
   * Set when {@link #rewriteRangeMinMaxAsOrderedFetch} turned {@code SELECT min(a) FROM T WHERE a > ?} into an ordered
   * fetch of {@code a} limited to one row: the column the fetch publishes, and the one the statement asked for.
   */
  private              String            rangeMinMaxSource;
  private              String            rangeMinMaxAlias;
  /** The statement's own LIMIT of a rewritten range min()/max(), applied to the one row the fetch gives back (issue #11871). */
  private              Limit             rangeMinMaxOuterLimit;
  /**
   * Set for the last attempt of a statement whose index kept going away while it was planned and read (issue #9615): the plan
   * then reads the types it targets without their key indexes, which a concurrent DDL cannot take away under it.
   */
  private              boolean           withoutKeyIndexes;
  /** The FACETS clause the plan computes (a copy of the statement's), null without one. */
  private              FacetsClause      facetsClause;
  /** Whether the FACETS statement has no WHERE (an always-true one dropped): every record of the target is a match. */
  private              boolean           facetsWithoutWhere;

  public SelectExecutionPlanner(final SelectStatement oSelectStatement) {
    this.statement = oSelectStatement;
  }

  /**
   * Plans the statement as if its types had no key index (LSM_TREE, HASH), see {@link #withoutKeyIndexes}: a scan filtered by
   * the condition answers exactly what such an index would. A FULL_TEXT, geospatial or vector index stays plannable, because
   * the predicates it answers ({@code CONTAINSTEXT} by analyzer tokens, a shape, a similarity) mean something else on a scan,
   * and so does an index the statement names ({@code FROM index:...}): there is no other way to answer either.
   */
  public SelectExecutionPlanner withoutKeyIndexes() {
    this.withoutKeyIndexes = true;
    return this;
  }

  private void init(final CommandContext context) {
    //copying the content, so that it can be manipulated and optimized
    info = new QueryPlanningInfo();
    rangeMinMaxSource = null;
    rangeMinMaxAlias = null;
    rangeMinMaxOuterLimit = null;
    info.projection = this.statement.getProjection() == null ? null : this.statement.getProjection().copy();
    info.projection = translateDistinct(info.projection);
    info.distinct = info.projection != null && info.projection.isDistinct();
    if (info.projection != null) {
      info.projection.setDistinct(false);
    }

    // Copied like every other clause below: calculateTargetBuckets() (unconditional) and
    // rewriteIndexChainsAsSubqueries() (only when a WHERE clause is present) can each rewrite a $var target's
    // identifier into the resolved type name in place (#6669). Without the copy that write lands on the shared
    // FromClause node StatementCache hands back for every execution of this SQL text, permanently pinning the
    // cached Statement to whichever type the first execution resolved $var to - and racing any concurrent first
    // execution on the same node.
    info.target = this.statement.getTarget() == null ? null : this.statement.getTarget().copy();
    if (info.target != null)
      rewriteInformationSchemaTarget(info.target.getItem(), context);
    info.whereClause = this.statement.getWhereClause() == null ? null : this.statement.getWhereClause().copy();
    info.perRecordLetClause = this.statement.getLetClause() == null ? null : this.statement.getLetClause().copy();
    info.groupBy = this.statement.getGroupBy() == null ? null : this.statement.getGroupBy().copy();
    info.orderBy = this.statement.getOrderBy() == null ? null : this.statement.getOrderBy().copy();
    info.unwind = this.statement.getUnwind() == null ? null : this.statement.getUnwind().copy();
    resolveSelectListPositions(info.projection, info.orderBy, info.groupBy, context);
    info.skip = this.statement.getSkip();
    info.limit = this.statement.getLimit();
    // Only the statement's own clause. SELECT used to synthesize a Timeout out of arcadedb.command.timeout when
    // the statement carried none, which was how the setting reached SELECT at all before #6266 - and it made
    // SELECT the odd one out in three ways: MATCH, TRAVERSE and UPDATE synthesize nothing, so EXPLAIN showed a
    // "+ TIMEOUT" step for one statement kind and not the others under the same setting; and when the bound
    // fired, the message named it a "TIMEOUT clause" on a statement whose author wrote no clause. The setting is
    // now carried by the command deadline, which every guard reads and no statement kind can miss (issue #6304).
    info.timeout = this.statement.getTimeout() == null ? null : this.statement.getTimeout().copy();

    rewriteDistinctAsGroupBy(context);

    // A filter that keeps every record (WHERE 1=1, WHERE true) says nothing the statement did not already say, so it
    // is dropped here rather than pushed into the fetch: everything downstream - the projected properties computed
    // just below, the choice between FetchFromTypeWithFilterStep and FetchFromTypeExecutionStep, the hardwired
    // count(*) plan - then sees the statement it would have seen without a WHERE at all. Decided off the clauses as
    // the statement wrote them, before optimizeQuery() rearranges them into index searches, and only for
    // literal-only comparisons, so the verdict holds for every execution that reuses the cached plan.
    if (info.whereClause != null && info.whereClause.isAlwaysTrue(context))
      info.whereClause = null;

    // decided before the WHERE is planned: an index search or an indexed function consumes info.whereClause, and a WHERE answered by an
    // index is still a WHERE (ColumnarGroupByPlanner)
    info.whereless = info.whereClause == null;
    info.writtenGroupBy = info.groupBy;

    initFacets(context);
  }

  /**
   * An integer literal in ORDER BY or GROUP BY is a position in the select list ({@code ORDER BY 2 DESC}, {@code GROUP BY 1}), as in
   * SQL-92. It was read as a constant key, so {@code ORDER BY 1} returned the rows unsorted and {@code GROUP BY 1} put every row in one
   * group; BI tools, ORMs and dbt models that talk the Postgres protocol write {@code GROUP BY 1 ORDER BY 1}. ORDER BY then sorts by the
   * column that item gives the row, as {@code ORDER BY <alias>} does, and GROUP BY groups by the item's expression. A position outside the
   * list, or one counted in a select list that is not explicit (no projection, {@code *}), is refused: there is no column to use.
   * Works on the planner's copies of the clauses, so the cached statement keeps what the user wrote. SELECT and the projection RETURN of
   * MATCH share it.
   * <p>
   * An ORDER BY position becomes the item the parser builds for the column's name written out: a record attribute ({@code @rid},
   * {@code @type}) is read as one, which reads the projected column of that name first, and any other name is a column alias.
   */
  static void resolveSelectListPositions(final Projection projection, final OrderBy orderBy, final GroupBy groupBy,
      final CommandContext context) {
    if (orderBy != null && orderBy.getItems() != null)
      for (final OrderByItem item : orderBy.getItems()) {
        final ProjectionItem column = selectListColumn(projection, item.expression, "ORDER BY");
        if (column == null)
          continue;
        final String alias = column.getProjectionAliasAsString();
        item.expression = null;
        if (alias.startsWith("@"))
          item.setRecordAttr(alias);
        else
          item.setAlias(alias);
      }

    if (groupBy != null && groupBy.getItems() != null) {
      final List<Expression> keys = groupBy.getItems();
      for (int i = 0; i < keys.size(); i++) {
        final Expression key = keys.get(i);
        final ProjectionItem column = selectListColumn(projection, key, "GROUP BY");
        if (column == null)
          continue;
        if (column.isAggregate(context))
          throw new CommandExecutionException("GROUP BY position " + key + " is an aggregate function of the select list");
        keys.set(i, column.getExpression().copy());
      }
    }
  }

  /**
   * The select-list item an ORDER BY or GROUP BY key names by its position, or null when the key is not a position (anything but a bare
   * integer literal: a parameter, a parenthesized or a computed number stay constant keys). Excluded items ({@code !name}) write no
   * column and are not counted. A select list with a {@code *}, or no projection at all, cannot be counted, and a position that names an
   * {@code expand()} item names no column of the expanded rows: both are refused, as is a position outside the list.
   */
  public static ProjectionItem selectListColumn(final Projection projection, final Expression key, final String clause) {
    final Long position = selectListPosition(key);
    if (position == null)
      return null;

    if (position < 1)
      throw new CommandExecutionException(clause + " position " + position + " is not in the select list: positions start at 1");

    final List<ProjectionItem> items = projection == null ? null : projection.getItems();
    ProjectionItem column = null;
    int columns = 0;
    if (items != null)
      for (final ProjectionItem item : items) {
        if (item.exclude)
          continue;
        // a * anywhere: the row's columns are the record's properties merged with the others, in no order a position can count
        if (item.isAll())
          throw new CommandExecutionException(
              clause + " position " + position + " needs an explicit select list: name the columns instead of *");
        if (++columns == position)
          column = item;
      }
    if (columns == 0)
      // no projection, or only exclusions (every property but those): there is no list to count
      throw new CommandExecutionException(clause + " position " + position + " needs an explicit select list: name the columns instead");
    if (column == null)
      throw new CommandExecutionException(clause + " position " + position + " is not in the select list (" + columns + " columns)");
    if (column.isExpand())
      throw new CommandExecutionException(clause + " position " + position + " is an expand() of the select list, which has no column");
    return column;
  }

  /** The value of {@code expression} when it is a bare integer literal, otherwise null. */
  private static Long selectListPosition(final Expression expression) {
    if (expression != null && expression.rid == null && expression.arrayConcatExpression == null && expression.json == null
        && expression.booleanValue == null && expression.whereCondition == null
        && expression.getMathExpression() instanceof final BaseExpression base && base.number != null && !base.parenthesized
        && base.identifier == null && base.modifier == null && base.inputParam == null && base.string == null && base.expression == null
        && (base.number.getValue() instanceof Integer || base.number.getValue() instanceof Long))
      return base.number.getValue().longValue();
    return null;
  }

  /**
   * Compiles the FACETS clause and takes SKIP and LIMIT away while the match source is planned: the facets count every match of the
   * WHERE, so no fetch may be cut short (D6). They are put back by {@link #chainFacetCollect}, before the projections. Runs after
   * {@link #rewriteDistinctAsGroupBy}, whose decision has to see the LIMIT.
   */
  private void initFacets(final CommandContext context) {
    facetsClause = null;
    facetsWithoutWhere = false;
    if (statement.getFacets() == null)
      return;

    final FromItem item = info.target == null ? null : info.target.getItem();
    if (item == null || !(item.getStatement() != null || item.getBucket() != null || item.getBucketList() != null || (
        item.getIdentifier() != null && item.getModifier() == null && !item.getIdentifier().getStringValue().startsWith("$"))))
      throw new CommandSQLParsingException("FACETS needs a type, a bucket or a subquery as target");

    // a copy: the statement's own nodes are shared by every execution of the cached statement. Compiled here to refuse an invalid
    // clause at planning and to plan by its FILTERs; the collect step compiles it again, against the context of each execution
    facetsClause = statement.getFacets().copy();
    info.facets = FacetSpecCompiler.compile(facetsClause, context);
    // a bucket or subquery target has no type to check against: the executor makes these checks per declaring type
    final String facetTypeName = item.getIdentifier() == null ? null : item.getIdentifier().getStringValue();
    final Schema schema = context.getDatabase().getSchema();
    FacetSpecCompiler.validateAgainstSchema(info.facets, facetTypeName != null && schema.existsType(facetTypeName) ? schema.getType(facetTypeName) : null);
    if (facetsDependOnInputParameters(facetsClause))
      planDependsOnInputParameters = true;
    // decided before the WHERE is planned: an index search or an indexed function consumes info.whereClause
    facetsWithoutWhere = info.whereClause == null;

    info.deferredSkip = info.skip;
    info.deferredLimit = info.limit;
    info.skip = null;
    info.limit = null;
  }

  /** Whether a bound, an interval or an INCLUDE value of the clause is an input parameter, resolved into the compiled facets. */
  private static boolean facetsDependOnInputParameters(final FacetsClause clause) {
    for (final FacetItem item : clause.items) {
      if (item.after != null && item.after.containsInputParameter())
        return true;
      if (item.interval instanceof InputParameter || item.boundsFrom instanceof InputParameter || item.boundsTo instanceof InputParameter)
        return true;
      if (item.ranges != null)
        for (final FacetRangeItem range : item.ranges)
          if (range.from instanceof InputParameter || range.to instanceof InputParameter)
            return true;
      if (item.include != null)
        for (final Expression value : item.include)
          if (value.containsInputParameter())
            return true;
    }
    return false;
  }

  /**
   * Chains the {@link FacetCollectStep} after the match source (fetch, LET, WHERE) and puts SKIP and LIMIT back for the rows. No-op
   * without FACETS.
   */
  private void chainFacetCollect(final SelectExecutionPlan plan, final CommandContext context) {
    if (info.facets == null)
      return;

    final DatabaseInternal db = context.getDatabase();
    final FromItem item = info.target.getItem();
    final int[] targetBuckets;
    String targetType = null;
    if (item.getIdentifier() != null) {
      targetType = item.getIdentifier().getStringValue();
      targetBuckets = db.getSchema().existsType(targetType) ? toBucketIds(db.getSchema().getType(targetType).getBuckets(true)) : null;
    } else if (item.getBucket() != null || item.getBucketList() != null) {
      final List<Bucket> buckets = item.getBucket() != null ? List.of(item.getBucket()) : item.getBucketList().toListOfClusters();
      targetBuckets = new int[buckets.size()];
      for (int i = 0; i < targetBuckets.length; i++) {
        final Bucket bucket = buckets.get(i);
        // a bucket named by an input parameter (FROM bucket:?) is resolved as the fetch resolves it, and the plan depends on it
        if (bucket.getInputParam() != null)
          planDependsOnInputParameters = true;
        final String bucketName = bucket.resolveName(context.getInputParameters());
        if (bucketName == null && bucket.getBucketNumber() == null)
          throw new CommandExecutionException("FACETS: the target bucket " + bucket + " cannot be resolved");
        targetBuckets[i] = bucketName != null ? db.getSchema().getBucketByName(bucketName).getFileId() : bucket.getBucketNumber();
        final DocumentType type = db.getSchema().getTypeByBucketId(targetBuckets[i]);
        final String typeName = type == null ? null : type.getName();
        targetType = i == 0 ? typeName : Objects.equals(targetType, typeName) ? targetType : null;
      }
    } else
      targetBuckets = null;

    // one evaluator per FILTER, in the order of the facets carrying one (D8)
    final DocumentType facetType = targetType != null && db.getSchema().existsType(targetType) ? db.getSchema().getType(targetType) : null;
    final List<FacetFilterEvaluator> evaluators = new ArrayList<>();
    for (final FacetSpec spec : info.facets)
      if (spec.filter() != null)
        evaluators.add(FacetFilterEvaluator.choose(spec.filter(), facetType, db));
    // no WHERE: every record of the target buckets is a match, which the projection holds without a record read; a FILTER the INDEX or
    // PROJECTION evaluator answers by RID gives each its fail mask without one either, one only the row answers needs the rows
    boolean byRid = true;
    for (final FacetFilterEvaluator evaluator : evaluators)
      byRid &= !(evaluator instanceof FacetFilterEvaluator.Record);
    final int[] projectionBuckets = facetsWithoutWhere && byRid ? targetBuckets : null;

    plan.chain(new FacetCollectStep(facetsClause, FacetCollectStep.filterIndexByFacet(info.facets), evaluators, targetType,
        projectionBuckets, context));
    info.skip = info.deferredSkip;
    info.limit = info.deferredLimit;
  }

  private static int[] toBucketIds(final List<com.arcadedb.engine.Bucket> buckets) {
    final int[] ids = new int[buckets.size()];
    for (int i = 0; i < ids.length; i++)
      ids[i] = buckets.get(i).getFileId();
    return ids;
  }

  /** The LIMIT a fetch sub-plan may stop at: none with FACETS, whose facets count every match. */
  private Limit fetchLimit() {
    return info.facets != null ? null : statement.getLimit();
  }

  /**
   * The LIMIT a fetch sub-plan may stop at, as a number: 0 (no limit) when there is none, or when its value is known only at run
   * time (see {@link Limit#getPlanningValue(CommandContext)}, issue #14675).
   */
  private int fetchLimitValue(final CommandContext context) {
    final Limit limit = fetchLimit();
    return limit != null ? limit.getPlanningValue(context) : 0;
  }

  /**
   * Plans the read side of an UPDATE or DELETE: {@code SELECT FROM <target> WHERE <where>}. The synthetic SELECT is its own
   * original statement, so the plan lands in the execution plan cache under its text and the next execution of the same
   * UPDATE/DELETE (or of the identical SELECT) takes a copy instead of planning again (issue #9207). Honors the cache
   * rules of a SELECT: no profiling, no input-parameter dependent plan, no non-cacheable clause.
   *
   * @param timeout may be null
   * @param keyHolder the key memoized on the UPDATE/DELETE statement, so a cache hit builds nothing
   */
  static InternalExecutionPlan createSourcePlan(final FromClause target, final WhereClause whereClause, final Timeout timeout,
      final DmlSourcePlanKey keyHolder, final CommandContext context) {
    final DatabaseInternal db = context.getDatabase();
    final long epoch = db.getExecutionPlanCache().getInvalidationEpoch();
    // bypassed: not asked, or the statement would count a plan that is not stored for this transaction as one that never is
    final String key = context.isProfiling() || db.getExecutionPlanCache().isBypassed() ? null :
        keyHolder.resolve(target, whereClause, timeout, epoch);
    if (key == null)
      return new SelectExecutionPlanner(DmlSourcePlanKey.newSource(target, whereClause, timeout, null)).createExecutionPlan(context,
          false);

    final ExecutionPlan cached = db.getExecutionPlanCache().get(key, context);
    if (cached != null)
      return (InternalExecutionPlan) cached;

    final InternalExecutionPlan plan = new SelectExecutionPlanner(DmlSourcePlanKey.newSource(target, whereClause, timeout, key))
        .createExecutionPlan(context, true);
    keyHolder.planned(db.getExecutionPlanCache().contains(key), epoch, db.getExecutionPlanCache().getInvalidationEpoch());
    return plan;
  }

  public InternalExecutionPlan createExecutionPlan(final CommandContext context, final boolean useCache) {
    final DatabaseInternal db = context.getDatabase();
    if (useCache && !context.isProfiling() && statement.executionPlanCanBeCached()) {
      final ExecutionPlan plan = db.getExecutionPlanCache().get(statement.getOriginalStatement(), context);
      if (plan != null)
        return (InternalExecutionPlan) plan;
    }

    final long planningEpoch = db.getExecutionPlanCache().getInvalidationEpoch();

    init(context);

    final Limit limit = statement.getLimit();
    final SelectExecutionPlan selectExecutionPlan = new SelectExecutionPlan(context, limit != null ? limit.getPlanningValue(context) : 0);

    // A statement whose own text proves that it cannot return a row is answered without touching the storage. This is
    // read off the clauses as the statement wrote them, before optimizeQuery() rearranges them into index searches.
    final String emptyReason = emptyByConstructionReason(context);

    if (emptyReason == null)
      rewriteRangeMinMaxAsOrderedFetch(context);

    optimizeQuery(info, context);

    if (emptyReason == null && handleHardwiredOptimizations(selectExecutionPlan, context)) {
      // the statement passed the cache gate above, so a hardwired count(*), max() or min() is cached too: otherwise each of its
      // executions pays a cache lookup that always misses on top of the planning (issue #13059)
      cachePlan(selectExecutionPlan, context, useCache, planningEpoch);
      return selectExecutionPlan;
    }

    handleGlobalLet(selectExecutionPlan, info, context);

    info.buckets = calculateTargetBuckets(info, context);

    info.fetchExecutionPlan = new SelectExecutionPlan(context, fetchLimitValue(context));

    handleFetchFromTarget(selectExecutionPlan, info, context);

    if (emptyReason != null)
      foldEmptyByConstruction(selectExecutionPlan, info, context, emptyReason);
    else {
      if (info.globalLetPresent)
        // do the raw fetch remotely, then do the rest on the coordinator
        buildExecutionPlan(selectExecutionPlan, info);

      handleLet(selectExecutionPlan, info, context);

      handleWhere(selectExecutionPlan, info, context);

      buildExecutionPlan(selectExecutionPlan, info);

      chainFacetCollect(selectExecutionPlan, context);

      tryColumnarGroupBy(selectExecutionPlan, context);

      handleProjectionsBlock(selectExecutionPlan, info, context);

      if (rangeMinMaxSource != null) {
        selectExecutionPlan.chain(new FirstRowValueStep(rangeMinMaxSource, rangeMinMaxAlias, context));
        if (rangeMinMaxOuterLimit != null)
          selectExecutionPlan.chain(new LimitExecutionStep(rangeMinMaxOuterLimit, context));
      }

      chainTimeout(selectExecutionPlan, info, context);
    }

    cachePlan(selectExecutionPlan, context, useCache, planningEpoch);
    return selectExecutionPlan;
  }

  private void cachePlan(final SelectExecutionPlan plan, final CommandContext context, final boolean useCache, final long planningEpoch) {
    if (useCache && !context.isProfiling() && statement.executionPlanCanBeCached() && !planDependsOnInputParameters
        && limitAndSkipAreFixedByTheText() && plan.canBeCached()) {
      // a copy of the plan answers a later execution only while those types still have no record of their own
      if (typesWithoutOwnRecords != null)
        plan.setTypesWithoutOwnRecords(typesWithoutOwnRecords.toArray(new String[0]));
      // The planningEpoch re-check happens atomically inside put(), under the same lock as invalidate(), so a DDL
      // racing this call can never be missed the way two separately-locked calls could (#6671).
      context.getDatabase().getExecutionPlanCache().put(statement.getOriginalStatement(), plan, planningEpoch);
    }
  }

  /**
   * Whether the plan's LIMIT and SKIP are the same for every execution of the statement text, which is the plan cache's key. A LIMIT
   * or SKIP read from a parameter or an expression is not: the plan sizes a sort or a scan on the value it saw, so another value
   * needs another plan. A literal SKIP offset is left out too: a paged read gives every page a text of its own, and a plan used
   * once only pushes the plans that are reused out of the cache.
   */
  private boolean limitAndSkipAreFixedByTheText() {
    if (info.limit != null && info.limit.num == null)
      return false;
    if (info.skip == null)
      return true;
    return info.skip.num != null && info.skip.num.getValue().longValue() == 0L;
  }

  /**
   * Tells whether the statement cannot return a row no matter what the database contains, and why - the reason is
   * what the plan prints in place of the fetch it does not do. {@code null} means "not decidable from the statement",
   * which is the answer for everything but the two shapes below.
   * <p>
   * Both are how a client asks for a query's columns without asking for its rows: Spark and several BI tools over the
   * Postgres wire send one such probe per pushed-down query, against the real target (issue #6174).
   * <p>
   * The two reasons are not decided the same way. A constant-false filter is folded only when the statement itself
   * says so, never through a function - see {@link Expression#isLiteral()}. A {@code LIMIT 0} truncates the result to
   * nothing whatever the filter would have done, so the filter is simply not evaluated: a predicate that raises at
   * runtime ({@code WHERE 1/0 = 1 LIMIT 0}) stops raising, which is the one way the difference can be observed.
   */
  private String emptyByConstructionReason(final CommandContext context) {
    if (info.whereClause != null && info.whereClause.isAlwaysFalse(context))
      return "the filter is false for every record";

    if (info.limit != null && info.limit.isAlwaysEmpty())
      return "LIMIT 0";

    return null;
  }

  /**
   * Replaces the target fetch with an {@link EmptySourceStep} and leaves the rest of the plan alone. The fetch has
   * already been planned when this runs, and is discarded rather than skipped, so a statement that names a type that
   * does not exist is still reported as such - only the scan goes.
   * <p>
   * Everything downstream of the fetch is kept and receives no row, which is exactly what it receives today from the
   * filter step this fold removes: {@code SELECT count(*) FROM T WHERE 1=0} still counts to zero and still returns
   * its one row, and the same clause with a GROUP BY still returns none. What the fold does skip is the per-record
   * {@code LET} and the per-record work the projections would do, neither of which can be observed by a statement
   * that returns no row. A {@code LET} evaluated once per statement is chained ahead of this step and still runs.
   */
  private void foldEmptyByConstruction(final SelectExecutionPlan plan, final QueryPlanningInfo info,
      final CommandContext context, final String reason) {
    // the fetch steps are dropped, not chained: close them so that a step which took something in its constructor
    // (a sub-plan, an index reference) does not outlive the plan that will never run it
    if (info.fetchExecutionPlan != null && !info.fetchExecutionPlan.getSteps().isEmpty())
      info.fetchExecutionPlan.close();

    info.fetchExecutionPlan = null;

    plan.chain(new EmptySourceStep(context, reason));

    // no match: the facets are empty, and exact
    chainFacetCollect(plan, context);

    handleProjectionsBlock(plan, info, context);

    chainTimeout(plan, info, context);
  }

  /**
   * Chains a {@link ColumnarGroupByStep} in place of the aggregation steps when the GROUP BY is one the COLUMNAR projection can answer
   * ({@link ColumnarGroupByPlanner#analyze}): the step carries those steps, built here exactly as {@link #handleProjectionsBlock} would
   * build them, as its fallback, and decides per execution which of the two answers. ORDER BY, SKIP and LIMIT are chained after it by
   * {@link #handleProjectionsBlock} as before. Any other statement is left untouched.
   */
  private void tryColumnarGroupBy(final SelectExecutionPlan plan, final CommandContext context) {
    // projections already calculated by a push-down leave no aggregation chain to carry
    if (info.groupBy == null || info.facets != null || info.projectionsCalculated)
      return;
    final ColumnarGroupByPlan columnar = ColumnarGroupByPlanner.analyze(statement.getProjection(), info, context);
    if (columnar == null)
      return;
    final SelectExecutionPlan fallback = new SelectExecutionPlan(context, 0);
    // chains the pre-aggregate projection, the aggregation and the post-aggregate projection, and marks them calculated
    handleProjections(fallback, info, context);
    plan.chain(new ColumnarGroupByStep(columnar, fallback, context));
  }

  /** Chains the statement's own {@code TIMEOUT} clause, last, so that it wraps everything the statement does. */
  private static void chainTimeout(final SelectExecutionPlan plan, final QueryPlanningInfo info,
      final CommandContext context) {
    final TimeoutStep step = StatementTimeouts.stepFor(info.timeout, context);
    if (step != null)
      plan.chain(step);
  }

  public static void handleProjectionsBlock(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    handleProjectionsBeforeOrderBy(result, info, context);

    if (info.expand || info.unwind != null || info.groupBy != null) {
      handleProjections(result, info, context);
      handleExpand(result, info, context);
      handleUnwind(result, info, context);
      // Apply final projection after UNWIND to remove temporarily added fields
      if (info.projectionAfterUnwind != null)
        result.chain(new ProjectionCalculationStep(info.projectionAfterUnwind, context));

      handleOrderBy(result, info, context);
      // DISTINCT has to be chained here as well, and after the ORDER BY exactly like the branch below does it:
      // info.distinct is read off the projection in init() and then cleared, so a statement that also has
      // expand(), UNWIND or GROUP BY used to have the keyword accepted, dropped and never re-applied (issue
      // #6925). Chaining it after handleOrderBy() is what makes the dedup see the final row shape - the
      // projection that strips the columns an ORDER BY on a non-selected alias added is chained by
      // handleOrderBy() itself - and it keeps SKIP/LIMIT counting the rows the statement returns.
      handleDistinct(result, info, context);
      if (info.skip != null)
        result.chain(new SkipExecutionStep(info.skip, context));

      if (info.limit != null)
        result.chain(new LimitExecutionStep(info.limit, context));

    } else {
      handleOrderBy(result, info, context);
      if (info.distinct || info.groupBy != null || info.aggregateProjection != null) {
        handleProjections(result, info, context);
        handleDistinct(result, info, context);
        if (info.skip != null)
          result.chain(new SkipExecutionStep(info.skip, context));

        if (info.limit != null)
          result.chain(new LimitExecutionStep(info.limit, context));
      } else {
        if (info.skip != null)
          result.chain(new SkipExecutionStep(info.skip, context));

        if (info.limit != null)
          result.chain(new LimitExecutionStep(info.limit, context));

        handleProjections(result, info, context);
      }
    }
  }

  private void buildExecutionPlan(final SelectExecutionPlan result, final QueryPlanningInfo info) {
    if (info.fetchExecutionPlan == null)
      return;

    for (final ExecutionStep step : info.fetchExecutionPlan.getSteps()) {
      result.chain((ExecutionStepInternal) step);
    }
    info.fetchExecutionPlan = null;
    info.planCreated = true;
  }

  /** Records of the target type below which a DISTINCT is not rewritten: the parallel scan would decline it anyway. */
  private static final long MIN_DISTINCT_REWRITE_RECORDS = 10_000L;

  /**
   * A plain {@code SELECT DISTINCT a, b FROM T} is the same set of rows as {@code SELECT a, b FROM T GROUP BY a, b}, and the GROUP BY is
   * the one that aggregates in the parallel workers of a scan (issue #8799). Rewritten here, so that the dedup runs per worker and the
   * partial results are merged at the end, instead of one {@code DistinctKey} per row on the consuming thread. The groups come out in
   * the order of their first row, as the rows of a DISTINCT do.
   * <p>
   * Left as a DISTINCT when it cannot be the same plan: an aggregate, a GROUP BY, an ORDER BY (the dedup sees the sorted rows), expand()
   * or UNWIND, a wildcard, excluded or nested items; and under a LIMIT, where DISTINCT stops reading as soon as it has enough rows while a
   * GROUP BY has to read them all. Also left alone where the GROUP BY brings nothing but its blocking: a target that is not a type
   * (subquery, index, RIDs), a transaction, or parallel scans disabled, so the streaming DISTINCT keeps its early exit and its
   * memory-lean RID dedup.
   */
  private void rewriteDistinctAsGroupBy(final CommandContext context) {
    if (!info.distinct || info.groupBy != null || info.orderBy != null || info.unwind != null || info.limit != null
        || info.projection.isExpand())
      return;
    // A per-record LET variable is not in the row the GROUP BY key and the aggregated row are evaluated on
    if (info.perRecordLetClause != null)
      return;
    if (info.target == null || info.target.getItem() == null || info.target.getItem().getIdentifier() == null)
      return;
    // What follows depends on the thread, the transaction and the size of the type at planning time, not on the statement alone: a plan
    // either way must not be reused by an execution for which the answer differs
    planDependsOnInputParameters = true;
    if (!ParallelTypeScan.isAllowed(context))
      return;
    // A small type is not scanned in parallel at run time, so the GROUP BY would only block where the DISTINCT streams
    final String typeName = info.target.getItem().getIdentifier().getStringValue();
    final Database database = context.getDatabase();
    if (!database.getSchema().existsType(typeName) || database.countType(typeName, true) < MIN_DISTINCT_REWRITE_RECORDS)
      return;

    final List<ProjectionItem> items = info.projection.getItems();
    if (items == null || items.isEmpty())
      return;

    final GroupBy groupBy = new GroupBy();
    for (final ProjectionItem item : items) {
      // Plain identifiers only: a computed expression would be evaluated for the key and again for the projected value, which for a
      // non-deterministic one (rand()) gives groups that project to the same value, and costs a second evaluation per row
      if (item.isAll() || item.exclude || item.nestedProjection != null || item.getExpression() == null || item.isAggregate(context)
          || !item.getExpression().isBaseIdentifier())
        return;
      groupBy.getItems().add(item.getExpression().copy());
    }

    info.groupBy = groupBy;
    info.distinctRewrittenAsGroupBy = true;
    info.distinct = false;
  }

  /**
   * for backward compatibility, translate "distinct(foo)" to "DISTINCT foo". This method modifies the projection itself.
   *
   * @param projection the projection
   */
  protected static Projection translateDistinct(Projection projection) {
    if (projection != null && projection.getItems().size() == 1) {
      if (isDistinct(projection.getItems().getFirst())) {
        projection = projection.copy();
        final ProjectionItem item = projection.getItems().getFirst();
        final FunctionCall function = ((BaseExpression) item.getExpression().getMathExpression()).getIdentifier().getLevelZero()
            .getFunctionCall();
        if (function.getParams() == null || function.getParams().isEmpty())
          throw new CommandSQLParsingException("distinct() requires one argument: distinct(<expression>)");
        final Expression exp = function.getParams().getFirst();
        final ProjectionItem resultItem = new ProjectionItem();
        resultItem.setAlias(item.getAlias());
        resultItem.setExpression(exp.copy());
        final Projection result = new Projection();
        result.setItems(new ArrayList<>());
        result.setDistinct(true);
        result.getItems().add(resultItem);
        return result;
      }
    }
    return projection;
  }

  /**
   * checks if a projection is a distinct(expr). In new executor the distinct() function is not supported, so "distinct(expr)" is
   * translated to "DISTINCT expr"
   *
   * @param item the projection
   *
   * @return
   */
  private static boolean isDistinct(final ProjectionItem item) {
    if (item.getExpression() == null) {
      return false;
    }
    if (item.getExpression().getMathExpression() == null) {
      return false;
    }
    if (!(item.getExpression().getMathExpression() instanceof final BaseExpression base)) {
      return false;
    }
    if (base.getIdentifier() == null) {
      return false;
    }
    if (base.getModifier() != null) {
      return false;
    }
    if (base.getIdentifier().getLevelZero() == null) {
      return false;
    }
    final FunctionCall function = base.getIdentifier().getLevelZero().getFunctionCall();
    if (function == null) {
      return false;
    }
    return "distinct".equalsIgnoreCase(function.getName().getStringValue());
  }

  private boolean handleHardwiredOptimizations(final SelectExecutionPlan result, final CommandContext context) {
    // a hardwired plan answers without the rows the facets are collected from
    if (info.facets != null)
      return false;
    return handleHardwiredCountOnIndex(result, info, context) || handleHardwiredCountOnType(result, info, context)
        || handleHardwiredMaxMinOnIndex(result, info, context);
  }

  private boolean handleHardwiredCountOnType(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    final Identifier targetClass = info.target == null ? null : info.target.getItem().getIdentifier();
    if (targetClass == null)
      return false;

    // a variable ($parent, a LET) is not a type name: the schema has nothing to count (#9049)
    if (targetClass.getStringValue().startsWith("$"))
      return false;

    if (info.distinct || info.expand)
      return false;

    if (info.preAggregateProjection != null)
      return false;

    if (!isCountStar(info))
      return false;

    if (!isMinimalQuery(info))
      return false;

    // The type name, not the rendered target: FromItem.toString() appends " AS <alias>" when the statement declared
    // one, and CountFromTypeStep looks its argument up in the schema (issue #7153).
    result.chain(new CountFromTypeStep(targetClass.getStringValue(), info.projection.getAllAliases().getFirst(), context));
    handleSkipAndLimitAfterHardwired(result, info, context);
    return true;
  }

  /**
   * A hardwired plan replaces the whole step chain, so the SKIP and LIMIT of the statement have to be chained here or
   * they are not chained at all - which is how {@code SELECT count(*) FROM T SKIP 1}, and equally
   * {@code SELECT max(indexedProperty) FROM T SKIP 1}, used to hand back the very row they were told to skip. The
   * single row these plans produce makes both steps cheap; {@code LIMIT 0} does not even reach this point,
   * {@link #emptyByConstructionReason} claims it first.
   */
  private static void handleSkipAndLimitAfterHardwired(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.skip != null)
      result.chain(new SkipExecutionStep(info.skip, context));

    if (info.limit != null)
      result.chain(new LimitExecutionStep(info.limit, context));
  }

  private boolean handleHardwiredCountOnIndex(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    final IndexIdentifier targetIndex = info.target == null ? null : info.target.getItem().getIndex();
    if (targetIndex == null) {
      return false;
    }
    if (info.distinct || info.expand) {
      return false;
    }
    if (info.preAggregateProjection != null) {
      return false;
    }
    if (!isCountStar(info)) {
      return false;
    }
    if (!isMinimalQuery(info)) {
      return false;
    }
    result.chain(new CountFromIndexStep(targetIndex, info.projection.getAllAliases().getFirst(), context));
    handleSkipAndLimitAfterHardwired(result, info, context);
    return true;
  }

  /**
   * returns true if the query is minimal, ie. no WHERE condition, no UNWIND, no GROUP/ORDER BY, no LET.
   * SKIP/LIMIT are allowed because all hardwired optimizations (count, max, min) return a single row, and because
   * the plan chains the two steps itself - see {@link #handleSkipAndLimitAfterHardwired}.
   */
  private boolean isMinimalQuery(final QueryPlanningInfo info) {
    return info.projectionAfterOrderBy == null && info.globalLetClause == null && info.perRecordLetClause == null
        && info.whereClause == null && info.flattenedWhereClause == null && info.groupBy == null && info.orderBy == null
        && info.unwind == null;
  }

  private boolean isCountStar(final QueryPlanningInfo info) {
    if (info.aggregateProjection == null || info.projection == null || info.aggregateProjection.getItems().size() != 1
        || info.projection.getItems().size() != 1) {
      return false;
    }
    // THE PROJECTION MUST BE THE AGGREGATE ITSELF: count(*) + 1 SPLITS INTO count(*) PLUS A "+ 1" PROJECTED AFTER IT (ISSUE #8976),
    // AND A CASE, A FUNCTION CALL OR A LIST OVER count(*) INTO count(*) PLUS THAT EXPRESSION READING ITS ALIAS (ISSUE #14846)
    final MathExpression projectionMath = info.projection.getItems().getFirst().getExpression().getMathExpression();
    if (!(projectionMath instanceof BaseExpression projectionBase) || projectionBase.getModifier() != null ||//
        !(projectionBase.isBaseIdentifier() || projectionBase.expression != null && projectionBase.expression.isBaseIdentifier()))
      return false;
    final ProjectionItem item = info.aggregateProjection.getItems().getFirst();
    return "count(*)".equalsIgnoreCase(item.getExpression().toString());
  }

  /**
   * Returns true if the aggregateProjection contains at least one true aggregate function (count(), sum(), avg(),
   * min(), max(), ...). Used, together with the absence of a GROUP BY, to decide whether a
   * {@link GuaranteeEmptyCountStep} is needed to guarantee the single row a scalar aggregation must produce even
   * over an empty input (issue #6680).
   */
  private static boolean hasAggregateItem(final Projection aggregateProjection, final CommandContext context) {
    if (aggregateProjection == null)
      return false;

    for (final ProjectionItem item : aggregateProjection.getItems()) {
      if (item.isAggregate(context))
        return true;
    }
    return false;
  }

  private boolean isCount(final Projection aggregateProjection, final Projection projection) {
    if (aggregateProjection == null || projection == null || aggregateProjection.getItems().size() != 1
        || projection.getItems().size() != 1) {
      return false;
    }
    final ProjectionItem item = aggregateProjection.getItems().getFirst();
    return item.getExpression().isCount();
  }

  /**
   * Handles optimization for MAX(indexed_field) or MIN(indexed_field) queries.
   * Instead of scanning all records, uses the index to directly get the max/min value.
   * <p>
   * For MAX: iterates index in descending order and returns first non-null key.
   * For MIN: iterates index in ascending order and returns first non-null key.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/3304">Issue #3304</a>
   */
  private boolean handleHardwiredMaxMinOnIndex(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    // Must have a type target
    Identifier targetClass = info.target == null ? null : info.target.getItem().getIdentifier();
    if (targetClass == null && info.target != null) {
      // Check if the target is specified via a positional/named parameter (e.g., SELECT max(p) FROM ?)
      final InputParameter inputParam = info.target.getItem().getInputParam();
      if (inputParam != null) {
        // the type comes from this execution's parameter: the plan must not answer an execution bound to another type
        planDependsOnInputParameters = true;
        final Object paramValue = inputParam.getValue(context.getInputParameters());
        if (paramValue instanceof String string)
          targetClass = new Identifier(string);
      }
    }
    if (targetClass == null)
      return false;

    if (info.distinct || info.expand)
      return false;

    // Must be a minimal query (no WHERE, GROUP BY, etc.)
    if (!isMinimalQuery(info))
      return false;

    // Every projected item is a MAX or a MIN of a property, or a count(*), at least one of them a MAX or a MIN (a lone count(*) is
    // handleHardwiredCountOnType's): each is read on its own and the row is assembled from them (issue #12284)
    final List<IndexAggregate> aggregates = indexAggregatesOf(statement.getProjection());
    if (aggregates == null)
      return false;

    // Get the document type
    final String typeName = targetClass.getStringValue();
    final DocumentType documentType = context.getDatabase().getSchema().getType(typeName);
    if (documentType == null)
      return false;

    // The aggregate is over the records of the target, its subtypes included, and nothing else: the index of a subtype is routinely
    // its ancestor's, which holds the entries of every sibling type too, so the step reads the target's buckets only. A bucket of the
    // target the index has no sub-index on holds values the index cannot give: the scan answers then (issue #10748)
    final List<Integer> polymorphicBuckets = documentType.getBucketIds(true);
    final int[] targetBuckets = new int[polymorphicBuckets.size()];
    for (int i = 0; i < targetBuckets.length; i++)
      targetBuckets[i] = polymorphicBuckets.get(i);

    final List<MaxMinFromIndexStep.Part> parts = new ArrayList<>(aggregates.size());
    for (final IndexAggregate aggregate : aggregates) {
      if (aggregate.property() == null) {
        parts.add(MaxMinFromIndexStep.Part.count(aggregate.alias()));
        continue;
      }
      // Find an index on the property
      final RangeIndex index = findIndexForProperty(documentType, aggregate.property());
      if (index == null || !coversBuckets(index, targetBuckets))
        return false;
      parts.add(new MaxMinFromIndexStep.Part(aggregate.alias(), index, aggregate.max()));
    }

    // Create the optimized execution step
    result.chain(new MaxMinFromIndexStep(parts, typeName, targetBuckets, context));
    handleSkipAndLimitAfterHardwired(result, info, context);
    return true;
  }

  /**
   * One aggregate of a statement {@link #handleHardwiredMaxMinOnIndex} can answer.
   *
   * @param property the property of a MAX or a MIN, null for a count(*)
   */
  private record IndexAggregate(String alias, String property, boolean max) {
  }

  /**
   * The aggregates of {@code projection} when every item is a bare {@code max(p)} or {@code min(p)} of a plain property, or
   * {@code count(*)}, and at least one is a MAX or a MIN; else null. A modifier ({@code max(p).toString()}), an expression around
   * the aggregate ({@code max(p) + 1}) or one inside it ({@code max(p.length())}) means the index key is not what is projected
   * (issue #8976), and any other item needs the records.
   */
  private static List<IndexAggregate> indexAggregatesOf(final Projection projection) {
    if (projection == null || projection.getItems() == null || projection.getItems().isEmpty())
      return null;
    final List<IndexAggregate> aggregates = new ArrayList<>(projection.getItems().size());
    boolean minOrMax = false;
    for (final ProjectionItem item : projection.getItems()) {
      if (item.isAll() || item.exclude || item.nestedProjection != null || item.getExpression() == null
          || !(item.getExpression().getMathExpression() instanceof BaseExpression base) || base.getModifier() != null
          || base.getIdentifier() == null || base.getIdentifier().getLevelZero() == null)
        return null;
      final FunctionCall functionCall = base.getIdentifier().getLevelZero().getFunctionCall();
      if (functionCall == null || functionCall.getParams() == null || functionCall.getParams().size() != 1)
        return null;

      final String alias = item.getProjectionAliasAsString();
      final String functionName = functionCall.getName().getStringValue().toLowerCase(Locale.ROOT);
      if ("count".equals(functionName) && "count(*)".equalsIgnoreCase(item.getExpression().toString())) {
        aggregates.add(new IndexAggregate(alias, null, false));
        continue;
      }
      if (!"max".equals(functionName) && !"min".equals(functionName))
        return null;
      // a plain property and nothing else: no modifier, no arithmetic, no record attribute
      if (!(functionCall.getParams().getFirst().getMathExpression() instanceof BaseExpression argument)
          || !argument.isBaseIdentifier())
        return null;
      aggregates.add(new IndexAggregate(alias, argument.getIdentifier().getSuffix().identifier.getStringValue(),
          "max".equals(functionName)));
      minOrMax = true;
    }
    return minOrMax ? aggregates : null;
  }

  /**
   * Answers {@code SELECT min(a) FROM T WHERE a > ?} (and {@code max}, and {@code <}, {@code >=}, {@code <=},
   * {@code BETWEEN}) from the first entry of the matching range of the index on {@code a}, the way
   * {@link #handleHardwiredMaxMinOnIndex} already does for the whole type (issue #8812). Left alone, the aggregate reads
   * every record of the range.
   * <p>
   * The statement is rewritten, before the planner looks at it, into {@code SELECT a FROM T WHERE ... ORDER BY a
   * ASC|DESC LIMIT 1}: the planner already knows how to seek an index range, to keep the index order instead of sorting
   * and to stop after one row, and doing it through the same path keeps every rule about the bounds (type narrowing,
   * incomparable bounds, case-insensitive keys) in one place. A {@link FirstRowValueStep} then gives back the one row
   * the aggregate has to produce, a null value when the range is empty.
   * <p>
   * Only the shape where the rewrite is the same query is taken: one {@code min}/{@code max} of a plain property that
   * has an ordered index, nothing but a conjunction of range comparisons of that very property against values that need
   * no record, and none of the clauses that would see the difference (GROUP BY, ORDER BY, SKIP, LET, UNWIND, DISTINCT).
   * A range excludes null by itself, which is why no null can come first, as it would for an unranged {@code ORDER BY}.
   * <p>
   * A LIMIT and a TIMEOUT are kept (issue #11871): the HTTP endpoints append a LIMIT to every SELECT, and clients stamp a
   * TIMEOUT on their reads, so refusing them left the rewrite unreachable over HTTP. The aggregate gives one row, so the
   * statement's LIMIT is applied to that row after the {@link FirstRowValueStep} (LIMIT 0 still answers nothing), and a
   * TIMEOUT only bounds a plan that now ends sooner.
   */
  private void rewriteRangeMinMaxAsOrderedFetch(final CommandContext context) {
    // the ordered fetch stops at the first row, the facets need every match
    if (info.facets != null || info.whereClause == null || info.projection == null || info.target == null || info.distinct || info.expand
        || info.groupBy != null || info.orderBy != null || info.skip != null || info.unwind != null
        || info.perRecordLetClause != null || statement.getLetClause() != null)
      return;

    final Identifier targetClass = info.target.getItem().getIdentifier();
    if (targetClass == null || info.target.getItem().getIndex() != null || info.target.getItem().getInputParam() != null)
      return;

    if (info.projection.getItems() == null || info.projection.getItems().size() != 1)
      return;
    final ProjectionItem item = info.projection.getItems().getFirst();
    if (item.isAll() || item.exclude || item.nestedProjection != null || item.getExpression() == null
        || !(item.getExpression().getMathExpression() instanceof BaseExpression base) || base.getModifier() != null
        || base.getIdentifier() == null || base.getIdentifier().getLevelZero() == null)
      return;
    final FunctionCall functionCall = base.getIdentifier().getLevelZero().getFunctionCall();
    if (functionCall == null || functionCall.getParams() == null || functionCall.getParams().size() != 1)
      return;

    final boolean max;
    final String functionName = functionCall.getName().getStringValue().toLowerCase(Locale.ROOT);
    if ("max".equals(functionName))
      max = true;
    else if ("min".equals(functionName))
      max = false;
    else
      return;

    final Expression argument = functionCall.getParams().getFirst();
    if (!argument.isBaseIdentifier())
      return;
    final String propertyName = argument.toString().trim();

    final DocumentType type = context.getDatabase().getSchema().existsType(targetClass.getStringValue()) ?
        context.getDatabase().getSchema().getType(targetClass.getStringValue()) :
        null;
    if (type == null || !type.existsProperty(propertyName) || findIndexForProperty(type, propertyName) == null)
      return;

    final List<AndBlock> flattened = info.whereClause.flatten();
    if (flattened == null || flattened.size() != 1)
      return;
    for (final BooleanExpression condition : flattened.getFirst().getSubBlocks())
      if (!isRangeConditionOn(condition, propertyName, context))
        return;

    final String alias = item.getProjectionAliasAsString();

    final OrderByItem orderByItem = new OrderByItem();
    orderByItem.setAlias(propertyName);
    orderByItem.setType(max ? OrderByItem.DESC : OrderByItem.ASC);
    final OrderBy orderBy = new OrderBy();
    orderBy.setItems(new ArrayList<>(List.of(orderByItem)));
    final PInteger one = new PInteger();
    one.setValue(1, "1");
    final Limit limit = new Limit();
    limit.num = one;

    // the property goes out under its own name, so that the ORDER BY resolves against it and keeps the index order; the
    // name the statement asked for is given back by the FirstRowValueStep
    final Projection projection = new Projection();
    projection.setItems(new ArrayList<>(List.of(projectionFromAlias(new Identifier(propertyName)))));

    info.projection = projection;
    info.orderBy = orderBy;
    rangeMinMaxOuterLimit = info.limit;
    info.limit = limit;
    rangeMinMaxSource = propertyName;
    rangeMinMaxAlias = alias;
  }

  /**
   * True for {@code prop > x}, {@code >=}, {@code <}, {@code <=} and {@code prop BETWEEN x AND y}, where {@code x} and
   * {@code y} need no record.
   */
  private static boolean isRangeConditionOn(final BooleanExpression condition, final String propertyName,
      final CommandContext context) {
    if (condition instanceof BinaryCondition binary) {
      final BinaryCompareOperator operator = binary.getOperator();
      return (operator instanceof GtOperator || operator instanceof GeOperator || operator instanceof LtOperator
          || operator instanceof LeOperator) && binary.getLeft() != null && binary.getLeft().isBaseIdentifier()
          && propertyName.equals(binary.getLeft().toString().trim()) && binary.getRight() != null
          && binary.getRight().isEarlyCalculated(context);
    }
    if (condition instanceof BetweenCondition between)
      return between.getFirst() != null && between.getFirst().isBaseIdentifier()
          && propertyName.equals(between.getFirst().toString().trim()) && between.getSecond() != null
          && between.getSecond().isEarlyCalculated(context) && between.getThird() != null
          && between.getThird().isEarlyCalculated(context);
    return false;
  }

  /** True when the index has a sub-index on every one of the buckets, so that it holds the entries of all their records. */
  private static boolean coversBuckets(final RangeIndex index, final int[] bucketIds) {
    if (!(index instanceof TypeIndex typeIndex))
      return false;
    final IndexInternal[] subIndexes = typeIndex.getIndexesOnBuckets();
    final int[] covered = new int[subIndexes.length];
    for (int i = 0; i < subIndexes.length; i++)
      covered[i] = subIndexes[i].getAssociatedBucketId();
    Arrays.sort(covered);
    for (final int bucketId : bucketIds)
      if (Arrays.binarySearch(covered, bucketId) < 0)
        return false;
    return true;
  }

  /**
   * Finds a RangeIndex (LSM_TREE) on the specified property.
   */
  private RangeIndex findIndexForProperty(final DocumentType type, final String propertyName) {
    for (final TypeIndex index : plannableIndexes(type.getAllIndexes(true))) {
      try {
        // Must be a single-property index on the exact property
        final List<String> propNames = index.getPropertyNames();
        if (propNames.size() == 1 && propNames.getFirst().equals(propertyName)) {
          // Must support ordered iterations (RangeIndex like LSM_TREE). A case-insensitive index holds its keys folded, so
          // its ends are not the ends of the values and its key is not a value any record holds (issue #8698). A DURATION
          // index orders its keys by component, not by length (issue #14253)
          if (index.supportsOrderedIterations() && !keysOrderOtherThanValues(index))
            return index;
        }
      } catch (final IndexException e) {
        // Dropped or rebuilt while reading it: not a candidate
        logSkippedIndex(index, e);
      }
    }
    return null;
  }

  public static void handleUnwind(final SelectExecutionPlan result, final QueryPlanningInfo info, final CommandContext context) {
    if (info.unwind != null) {
      result.chain(new UnwindStep(info.unwind, context, info.unwindOperandsOverRecord, info.unwindHiddenNames));
    }
  }

  private static void handleDistinct(final SelectExecutionPlan result, final QueryPlanningInfo info, final CommandContext context) {
    if (info.distinct)
      result.chain(new DistinctExecutionStep(context));
  }

  private static void handleProjectionsBeforeOrderBy(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.orderBy != null) {
      handleProjections(result, info, context);
    }
  }

  private static void handleProjections(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final CommandContext context) {
    if (!info.projectionsCalculated && info.projection != null) {
      if (info.preAggregateProjection != null) {
        result.chain(new ProjectionCalculationStep(info.preAggregateProjection, context));
      }
      if (info.aggregateProjection != null) {
        long aggregationLimit = -1;
        // The cap counts the groups the aggregation emits, so it is only equivalent to the statement's LIMIT
        // when nothing downstream can drop a row. A DISTINCT collapses groups that project to the same row,
        // so pushing SKIP+LIMIT into the aggregation would under-deliver rows (issue #6925).
        if (info.orderBy == null && info.limit != null && !info.distinct) {
          try {
            aggregationLimit = info.limit.getValue(context);
            if (info.skip != null && info.skip.getValue(context) > 0) {
              aggregationLimit += info.skip.getValue(context);
            }
          } catch (final Exception e) {
            // Limit/skip value depends on runtime context (e.g., LET variables), use -1 for now
            // The actual LIMIT/SKIP steps will handle it at execution time
            aggregationLimit = -1;
          }
        }

        final AggregateProjectionCalculationStep aggregation = new AggregateProjectionCalculationStep(info.aggregateProjection,
            info.groupBy, aggregationLimit, context, info.timeout != null ? info.timeout.getVal().longValue() : -1);
        // The groups a caller that reads only a window of them is given are the first ones met, as for the LIMIT above, and under the
        // same condition: the cap does not bound a statement that sorts or deduplicates its groups (issue #12016). The plan of an
        // aggregation is kept in the plan cache under the text of the statement, so the SKIP it is bounded by must be the one the text
        // says: a SKIP given as a parameter is another value for the next execution
        // An expand() or an UNWIND after it can drop a group, so the first groups would not be the rows the caller reads
        if (info.orderBy == null && !info.distinct && !info.expand && info.unwind == null && (info.skip == null || info.skip.num != null))
          aggregation.boundByRowCap(rowCapSkip(info, context));
        result.chain(aggregation);
        if (info.groupBy == null && hasAggregateItem(info.aggregateProjection, context)) {
          result.chain(new GuaranteeEmptyCountStep(info.aggregateProjection, info.preAggregateProjection, context));
        }
      }
      result.chain(new ProjectionCalculationStep(info.projection, context));

      info.projectionsCalculated = true;
    }
  }

  protected static void optimizeQuery(final QueryPlanningInfo info, final CommandContext context) {
    splitLet(info, context);
    rewriteIndexChainsAsSubqueries(info, context);
    extractSubQueries(info);
    if (info.projection != null && info.projection.isExpand()) {
      info.expand = true;
      final ProjectionItem expandItem = info.projection.getItems().getFirst();
      if (expandItem.getAlias() != null)
        info.expandAlias = expandItem.getAlias().getStringValue();
      info.projection = info.projection.getExpandContent();
    }
    if (info.whereClause != null) {
      info.flattenedWhereClause = info.whereClause.flatten();
      //this helps index optimization
      info.flattenedWhereClause = moveFlattenedEqualitiesLeft(info.flattenedWhereClause);
    }

    refuseStarWithAggregation(info, context);
    splitProjectionsForGroupBy(info, context);
    addOrderByProjections(info, context);
    addUnwindProjections(info, context);
  }

  /**
   * A {@code *} stands for the fields of one record, while a GROUP BY or an aggregate in the projection collapses records into one row:
   * there is no single record left to expand. The split carried the {@code *} forward as a column named "*" holding null, and the unsplit
   * GROUP BY failed with a NullPointerException (#14850). An aggregate only in ORDER BY does not collapse the rows (#8973).
   */
  private static void refuseStarWithAggregation(final QueryPlanningInfo info, final CommandContext context) {
    if (info.projection == null || info.projection.getItems() == null)
      return;

    boolean hasStar = false;
    boolean aggregates = info.groupBy != null;
    for (final ProjectionItem item : info.projection.getItems()) {
      hasStar |= item.isAll();
      aggregates |= item.isAggregate(context);
    }
    if (hasStar && aggregates)
      throw new CommandSemanticException(
          "'*' cannot be projected with GROUP BY or an aggregate function: project the GROUP BY keys and the aggregates");
  }

  private static void rewriteIndexChainsAsSubqueries(QueryPlanningInfo info, CommandContext context) {
    if (context == null ||
        context.getDatabase() == null) {
      return;
    }

    if (info.whereClause != null &&
        info.target != null &&
        info.target.getItem().getIdentifier() != null) {

      String typeName = info.target.getItem().getIdentifier().getStringValue();
      if (typeName.startsWith("$")) {
        // only a variable holding a type name can be resolved here: an unset one ($parent at the top level, a script
        // LET) is resolved at execution time, and one holding RIDs or records is not a type at all (#9049)
        if (!(context.getVariable(typeName) instanceof final String variableValue) || variableValue.startsWith("#"))
          return;
        typeName = variableValue;
        info.target.getItem().setIdentifier(new Identifier(typeName));
      }

      Schema schema = context.getDatabase().getSchema();
      DocumentType type = schema.getType(typeName);

      info.whereClause.getBaseExpression().rewriteIndexChainsAsSubqueries(context, type);
    }
  }

  /**
   * splits LET clauses in global (executed once) and local (executed once per record).
   * <p>
   * A variable moved to the global LET is declared on the context right away, as {@link #handleGlobalLet} declares it later: it
   * holds one value per execution, so the planning decisions that follow read it as early calculated. The aggregate split of the
   * projection is one of them: {@code sum(id) * $x} with a global {@code $x} is an aggregate times a constant, not an aggregate
   * mixed with a per-record value (issue #15401). An item of this LET that reads only global variables is global too.
   */
  private static void splitLet(final QueryPlanningInfo info, final CommandContext context) {
    if (info.perRecordLetClause != null && info.perRecordLetClause.getItems() != null) {
      final Iterator<LetItem> iterator = info.perRecordLetClause.getItems().iterator();
      while (iterator.hasNext()) {
        final LetItem item = iterator.next();
        if (item.getExpression() != null && item.getExpression().isEarlyCalculated(context)) {
          iterator.remove();
          addGlobalLet(info, item.getVarName(), item.getExpression());
          context.declareScriptVariable(item.getVarName().getStringValue());
        } else if (item.getQuery() != null && !isCorrelated(item.getQuery(), info)) {
          // A QUERY THAT READS A PER-RECORD LET ($a, NOT ONLY $parent) IS CORRELATED TOO (ISSUE #14722). THE ITEMS ALREADY MOVED
          // TO THE GLOBAL LET ARE OUT OF THE CLAUSE, SO A QUERY READING ONLY THOSE STAYS GLOBAL
          iterator.remove();
          addGlobalLet(info, item.getVarName(), item.getQuery(), -1);
          context.declareScriptVariable(item.getVarName().getStringValue());
        }
      }
    }
  }

  /**
   * re-writes a list of flat AND conditions, moving left all the equality operations
   *
   * @param flattenedWhereClause
   *
   * @return
   */
  private static List<AndBlock> moveFlattenedEqualitiesLeft(final List<AndBlock> flattenedWhereClause) {
    if (flattenedWhereClause == null) {
      return null;
    }

    final List<AndBlock> result = new ArrayList<>();
    for (final AndBlock block : flattenedWhereClause) {
      final List<BooleanExpression> equalityExpressions = new ArrayList<>();
      final List<BooleanExpression> nonEqualityExpressions = new ArrayList<>();
      AndBlock newBlock = block.copy();
      for (final BooleanExpression exp : newBlock.getSubBlocks()) {
        if (exp instanceof BinaryCondition condition) {
          if (condition.getOperator() instanceof EqualsCompareOperator) {
            equalityExpressions.add(exp);
          } else {
            nonEqualityExpressions.add(exp);
          }
        } else {
          nonEqualityExpressions.add(exp);
        }
      }
      final AndBlock newAnd = new AndBlock(equalityExpressions, nonEqualityExpressions);
      result.add(newAnd);
    }

    return result;
  }

  /**
   * Shared by {@link #splitProjectionsForGroupBy} and {@link #addOrderByProjections}: the ORDER BY can get extra projections only when
   * none of these early-exit conditions holds.
   */
  private static boolean canAddOrderByProjections(final QueryPlanningInfo info) {
    return !(info.orderApplied || info.expand || info.orderBy == null || info.orderBy.getItems().size() == 0
        || info.projection == null || info.projection.getItems() == null || (info.projection.getItems().size() == 1
        && info.projection.getItems().getFirst().isAll()));
  }

  /**
   * creates additional projections for ORDER BY
   */
  private static void addOrderByProjections(final QueryPlanningInfo info, final CommandContext context) {
    if (!canAddOrderByProjections(info))
      return;

    final OrderBy newOrderBy = info.orderBy.copy();
    // an excluded item (`!secret`) does not project its alias: sorting on it needs a generated alias like any other
    // non-projected key, or the sort reads the excluded column as null on every row (#12453)
    final List<String> projectedAliases = new ArrayList<>();
    for (final ProjectionItem item : info.projection.getItems())
      if (!item.exclude)
        projectedAliases.add(item.getProjectionAliasAsString());
    // With UNWIND the sort runs on the unwound rows, while a generated column is computed before the unwind: a key that reads the
    // unwound value or an alias only the projected row holds stays on the row, any other key is computed like without UNWIND, or
    // the sort read it as null on every row (#14720). An excluded field (`!v`) is the record's own field, so a key on it is
    // computed before the unwind too, as #12453 does without UNWIND
    final Set<String> rowOnlyNames = info.unwind != null ? namesReadOnlyAfterProjection(info, false) : null;
    final List<ProjectionItem> additionalOrderByProjections = calculateAdditionalOrderByProjections(projectedAliases, newOrderBy,
        rowOnlyNames, context);
    if (additionalOrderByProjections.size() > 0) {
      info.orderBy = newOrderBy;//the ORDER BY has changed
    }
    if (additionalOrderByProjections.size() > 0) {
      info.projectionAfterOrderBy = new Projection();
      info.projectionAfterOrderBy.setItems(new ArrayList<>());
      boolean keepsAll = false;
      for (final ProjectionItem item : info.projection.getItems()) {
        final ProjectionItem after = readBackColumn(new Identifier(item.getProjectionAliasAsString()));
        // an excluded column stays excluded, rather than coming back as a null column (#12453)
        after.exclude = item.exclude;
        keepsAll |= item.isAll();
        info.projectionAfterOrderBy.getItems().add(after);
      }
      if (keepsAll)
        // `*` copies every column of the row, so the columns generated for the ORDER BY are excluded by name (#12453)
        for (final ProjectionItem item : additionalOrderByProjections) {
          final ProjectionItem excluded = projectionFromAlias(item.getAlias());
          excluded.exclude = true;
          info.projectionAfterOrderBy.getItems().add(excluded);
        }
      if (info.unwind != null)
        // the alias of UNWIND <operand> AS <alias> is a column of the unwound rows the projection does not list (#14720)
        for (int i = 0; i < info.unwind.getItems().size(); i++) {
          final Identifier alias = info.unwind.getItems().get(i);
          if (info.unwind.getExpression(i) != null && !projectedAliases.contains(alias.getStringValue()))
            info.projectionAfterOrderBy.getItems().add(readBackColumn(alias));
        }

      for (final ProjectionItem item : additionalOrderByProjections) {
        if (info.aggregateProjection != null && isAggregate(item, context)) {
          // AN AGGREGATE IN ORDER BY (ORDER BY sum(v)) MUST BE SPLIT LIKE ANY AGGREGATE IN THE PROJECTION, OTHERWISE IT IS EVALUATED PER
          // RECORD AND THE GROUP TAKES THE VALUE OF ITS FIRST RECORD (#8973)
          final AggregateProjectionSplit split = new AggregateProjectionSplit();
          // CONTINUE THE GENERATED ALIAS NUMBERING OF THE PROJECTION SPLIT, OTHERWISE TWO AGGREGATES SHARE ONE ALIAS AND ACCUMULATE TWICE
          split.setNextAliasId(info.nextAggregateAliasId);
          final ProjectionItem post = item.splitForAggregation(split, context);
          info.nextAggregateAliasId = split.getNextAliasId();
          post.setAlias(new Identifier(item.getAlias(), true));
          if (info.preAggregateProjection == null) {
            info.preAggregateProjection = new Projection();
            info.preAggregateProjection.setItems(new ArrayList<>());
          }
          info.preAggregateProjection.getItems().addAll(split.getPreAggregate());
          info.aggregateProjection.getItems().addAll(split.getAggregate());
          info.orderByAggregateAdded = true;
          info.projection.getItems().add(post);
        } else if (info.preAggregateProjection != null) {
          info.preAggregateProjection.getItems().add(item);
          info.aggregateProjection.getItems().add(projectionFromAlias(item.getAlias()));
          info.projection.getItems().add(projectionFromAlias(item.getAlias()));
        } else if (info.groupBy != null && info.aggregateProjection != null) {
          // THE UNSPLIT GROUP BY: ITS AGGREGATED ROW HOLDS ONLY THE KEYS AND NO LET VARIABLE, SO THE SORT KEY IS COMPUTED ON THE RECORDS
          // TOO, OR IT IS THE SAME (NULL, OR THE LAST RECORD'S LET VALUE) FOR EVERY GROUP AND THE ROWS ARE NOT SORTED
          info.aggregateProjection.getItems().add(item);
          info.projection.getItems().add(projectionFromAlias(item.getAlias()));
        } else {
          info.projection.getItems().add(item);
        }
      }
    }
  }

  /**
   * The item by which a projection reads back the column {@code name} that an earlier projection of the same plan wrote. By its name,
   * except a {@code $} column: a {@code $} name resolves to the context variable before the column of the row, and a row that comes out
   * of an aggregation carries no LET value of its own, so a LET key answered the last record's value for every group. That one is taken
   * off the row as it is ({@link ProjectionItem#readsRowColumn}), which also keeps a column that shares its name with a LET variable.
   */
  private static ProjectionItem readBackColumn(final Identifier name) {
    final ProjectionItem result = projectionFromAlias(name);
    result.readsRowColumn = name.getStringValue().startsWith("$");
    return result;
  }

  /**
   * Adds UNWIND fields to projections if they are not already present.
   * This ensures the UNWIND step can access the field values even when projections would otherwise exclude them.
   * <p>
   * An operand ({@code UNWIND <operand> AS x}) that reads nothing the projection or an UNWIND item writes evaluates to
   * the same value against the record as against the projected row, so it is evaluated by the projection itself, against
   * the record, under a generated alias the UNWIND then reads (issue #11537). That is what lets it read what a narrowing
   * projection drops: a record attribute ({@code @rid}), a record-level function ({@code out()}), a field read only inside
   * a method or index argument ({@code a[b]}) or a {@code CASE}. Any other operand reads the projected row, and every
   * field it is seen to read is brought into the projection the way a bare field is; when the row is projected from a
   * record (no split aggregation), the projection also carries that record under {@link UnwindStep#RECORD_ALIAS}, and the
   * UNWIND evaluates the operand on the row laid over it, so a name the row lacks is read off the record (issue #11563).
   * In a GROUP BY without an aggregate the record is one of the group, the one its other values are taken from.
   */
  private static void addUnwindProjections(final QueryPlanningInfo info, final CommandContext context) {
    if (info.unwind == null || info.unwind.getItems() == null || info.unwind.getItems().isEmpty()
        || info.projection == null || info.projection.getItems() == null || (info.projection.getItems().size() == 1
        && info.projection.getItems().getFirst().isAll())) {
      return;
    }

    final List<String> allAliases = info.projection.getAllAliases();
    final List<ProjectionItem> additionalUnwindProjections = new ArrayList<>();
    final List<ProjectionItem> earlyOperandProjections = new ArrayList<>();
    final List<String> unwindAliases = new ArrayList<>();

    // the row a split aggregation answers is not a record, so no operand can be evaluated against the record there
    final Set<String> lateNames = info.preAggregateProjection == null ? namesReadOnlyAfterProjection(info, true) : null;
    boolean[] overRecord = null;

    final List<Identifier> unwindItems = info.unwind.getItems();
    final List<Identifier> readFields = new ArrayList<>();
    for (int i = 0; i < unwindItems.size(); i++) {
      final Identifier unwindItem = unwindItems.get(i);
      final Expression operand = info.unwind.getExpression(i);
      if (operand == null)
        readFields.add(unwindItem);
      else {
        // UNWIND <operand> AS <alias> reads the projected row like a bare field does, and keeps its alias in the rows it
        // returns (#11442)
        unwindAliases.add(unwindItem.getStringValue());
        if (lateNames != null && !mentionsAnyName(operand.toString(), lateNames) && !operand.isAggregate(context)) {
          if (earlyOperandProjections.isEmpty())
            // the planner's own copy is rewritten below: a planner asked for a second plan must not see the rewrite
            info.unwind = info.unwind.copy();
          final Identifier earlyAlias = new Identifier(GeneratedAlias.PREFIX + "UNWIND_OPERAND$$$_" + i);
          final ProjectionItem early = new ProjectionItem();
          early.setExpression(operand);
          early.setAlias(earlyAlias);
          earlyOperandProjections.add(early);
          info.unwind.expressions.set(i, new Expression(earlyAlias));
        } else {
          // Every field the operand reads (`a` in `a.b`, `(a.b)`, `a.size() + b`, `f(a)`) is brought into the projection
          // the same way a bare field is; an operand that reads no field (a parameter) brings nothing
          collectReadFields(operand, readFields);
          if (lateNames != null && !operand.isAggregate(context)) {
            // it also reads a name only the row holds, so it is evaluated by the UNWIND on the row laid over the record,
            // which the projection carries for it: what the row lacks (@rid, out(), a field read inside a modifier or a
            // CASE) is read off the record (issue #11563)
            if (overRecord == null)
              overRecord = new boolean[unwindItems.size()];
            overRecord[i] = true;
          }
        }
      }
    }

    if (overRecord != null) {
      final RecordAttribute self = new RecordAttribute();
      self.setName(Property.THIS_PROPERTY);
      final ProjectionItem carrier = new ProjectionItem();
      carrier.setExpression(new Expression(self, null));
      carrier.setAlias(new Identifier(UnwindStep.RECORD_ALIAS));
      earlyOperandProjections.add(carrier);

      Set<String> hidden = null;
      for (final ProjectionItem item : info.projection.getItems())
        if (item.exclude) {
          if (hidden == null)
            hidden = new HashSet<>();
          hidden.add(item.getProjectionAliasAsString());
        }
      info.unwindOperandsOverRecord = overRecord;
      info.unwindHiddenNames = hidden;
    }

    for (final Identifier readField : readFields) {
      final String unwindFieldName = readField.getStringValue();
      if (!allAliases.contains(unwindFieldName) && additionalUnwindProjections.stream()
          .noneMatch(p -> p.getAlias().getStringValue().equals(unwindFieldName))) {
        final ProjectionItem newProj = new ProjectionItem();
        newProj.setExpression(new Expression(readField));
        // Keep the original field name so UNWIND can find it
        newProj.setAlias(readField);
        additionalUnwindProjections.add(newProj);
      }
    }
    additionalUnwindProjections.addAll(earlyOperandProjections);

    if (!additionalUnwindProjections.isEmpty()) {
      // Save the original projection to restore after UNWIND
      info.projectionAfterUnwind = new Projection();
      info.projectionAfterUnwind.setItems(new ArrayList<>());
      boolean keepsAll = false;
      for (final ProjectionItem item : info.projection.getItems()) {
        final ProjectionItem after = readBackColumn(new Identifier(item.getProjectionAliasAsString()));
        // an excluded column stays excluded, rather than coming back as a null column
        after.exclude = item.exclude;
        keepsAll |= item.isAll();
        info.projectionAfterUnwind.getItems().add(after);
      }
      if (keepsAll)
        // `*` copies every column of the row, so the columns generated for the UNWIND are excluded by name
        for (final ProjectionItem item : additionalUnwindProjections)
          if (GeneratedAlias.is(item.getAlias().getStringValue())) {
            final ProjectionItem excluded = projectionFromAlias(item.getAlias());
            excluded.exclude = true;
            info.projectionAfterUnwind.getItems().add(excluded);
          }
      for (final String alias : unwindAliases)
        if (!allAliases.contains(alias))
          info.projectionAfterUnwind.getItems().add(readBackColumn(new Identifier(alias)));

      // Add the UNWIND fields to the current projection
      for (final ProjectionItem item : additionalUnwindProjections) {
        if (info.preAggregateProjection != null) {
          info.preAggregateProjection.getItems().add(item);
          // an unwound LET variable the projection does not list (UNWIND $x) is a $ column of the aggregated row too (#15990)
          info.aggregateProjection.getItems().add(readBackColumn(item.getAlias()));
          info.projection.getItems().add(readBackColumn(item.getAlias()));
        } else if (info.groupBy != null && info.aggregateProjection != null) {
          // the unsplit GROUP BY: its aggregated row holds only the keys, so the aggregation takes what the UNWIND reads from a record
          // of the group, as it does with an aggregate in the projection, or the UNWIND would read null (#15992)
          info.aggregateProjection.getItems().add(item);
          info.projection.getItems().add(readBackColumn(item.getAlias()));
        } else {
          info.projection.getItems().add(item);
        }
      }
    }
  }

  /**
   * The names an UNWIND operand cannot read off the record in their place: every alias the projection gives a value the
   * record's field of that name does not hold (a renamed, computed, excluded or nested item), and every UNWIND item,
   * whose value exists only once the UNWIND has written it. A plain item ({@code name}, {@code @rid}, {@code a.b}),
   * whose alias is its own expression, holds what the record holds and is not one of them.
   *
   * @param withExcluded whether an excluded item ({@code !v}) counts: an UNWIND operand evaluated on the row laid over the record
   *                     must not see it, while an ORDER BY key on it reads the record's field like any other unprojected key
   */
  private static Set<String> namesReadOnlyAfterProjection(final QueryPlanningInfo info, final boolean withExcluded) {
    final Set<String> names = new HashSet<>();
    for (final ProjectionItem item : info.projection.getItems()) {
      if (item.isAll() || (item.exclude && !withExcluded))
        continue;
      final String alias = item.getProjectionAliasAsString();
      if (item.exclude || item.nestedProjection != null || item.getExpression() == null || !alias.equals(
          item.getExpression().toString()))
        names.add(alias);
    }
    for (final Identifier item : info.unwind.getItems())
      names.add(item.getStringValue());
    return names;
  }

  /**
   * Whether the rendering of an operand mentions one of the names as a whole word. The rendering spells every
   * identifier the operand holds, wherever it sits (a path, a method or index argument, a {@code CASE}, a sub-query), so
   * a name it reads is never missed; a string literal or a property name after a dot that spells the same word answers
   * true as well, which only keeps the operand on the projected row, as it was before #11537.
   */
  static boolean mentionsAnyName(final String text, final Set<String> names) {
    for (final String name : names) {
      if (name.isEmpty())
        continue;
      int from = 0;
      int at;
      while ((at = text.indexOf(name, from)) >= 0) {
        final int end = at + name.length();
        if ((at == 0 || !isNamePart(text.charAt(at - 1))) && (end >= text.length() || !isNamePart(text.charAt(end))))
          return true;
        from = at + 1;
      }
    }
    return false;
  }

  private static boolean isNamePart(final char c) {
    return Character.isLetterOrDigit(c) || c == '_' || c == '$';
  }

  /**
   * Collects the top-level fields an UNWIND operand reads from the row: the root of every path, through parentheses,
   * arithmetic, array literals, {@code ||} operands and function arguments. What sits in a path's modifiers (method or
   * index arguments) is not followed.
   */
  private static void collectReadFields(final Expression operand, final List<Identifier> out) {
    if (operand == null)
      return;
    if (operand.getArrayConcatExpression() != null)
      for (final Expression element : operand.getArrayConcatExpression().getChildExpressions())
        collectReadFields(element, out);
    collectReadFields(operand.mathExpression, out);
  }

  private static void collectReadFields(final MathExpression math, final List<Identifier> out) {
    if (math == null)
      return;
    if (math instanceof final BaseExpression base) {
      collectReadFields(base.expression, out);
      if (base.identifier != null) {
        if (base.identifier.suffix != null && base.identifier.suffix.identifier != null) {
          // an unquoted $variable resolves from the context, not from the row; a back-tick quoted `$name` is a property
          final Identifier field = base.identifier.suffix.identifier;
          if (field.isQuoted() || !field.getStringValue().startsWith("$"))
            out.add(base.identifier.suffix.identifier);
        }
        else if (base.identifier.levelZero != null && base.identifier.levelZero.functionCall != null)
          for (final Expression param : base.identifier.levelZero.functionCall.params)
            collectReadFields(param, out);
      }
    } else if (math instanceof final ParenthesisExpression parenthesis)
      collectReadFields(parenthesis.expression, out);
    else if (math instanceof final ArrayLiteralExpression array)
      for (final Expression item : array.items)
        collectReadFields(item, out);
    for (final MathExpression child : math.getChildExpressions())
      collectReadFields(child, out);
  }

  /**
   * given a list of aliases (present in the existing projections) calculates a list of additional projections to add to the
   * existing projections to allow ORDER BY calculation. The sorting clause will be modified with new replaced aliases
   *
   * @param allAliases existing aliases in the projection
   * @param orderBy    sorting clause
   *
   * @return a list of additional projections to add to the existing projections to allow ORDER BY calculation (empty if nothing has
   * to be added).
   */
  private static List<ProjectionItem> calculateAdditionalOrderByProjections(final List<String> allAliases, final OrderBy orderBy,
      final Set<String> rowOnlyNames, final CommandContext context) {
    final List<ProjectionItem> result = new ArrayList<>();
    int nextAliasCount = 0;
    if (orderBy != null && orderBy.getItems() != null && !orderBy.getItems().isEmpty()) {
      for (final OrderByItem item : orderBy.getItems()) {
        // a record attribute (@rid) is not a name any of them writes, and the unwound row has no identity to read it from: it is
        // computed before the unwind like any other unprojected key (#14745)
        if (rowOnlyNames != null && item.getRecordAttr() == null && !(item.expression != null && item.expression.isAggregate(
            context))) {
          final StringBuilder text = new StringBuilder();
          item.toString(new HashMap<>(), text);
          if (mentionsAnyName(text.toString(), rowOnlyNames))
            continue;
        }
        if (!allAliases.contains(item.getName())) {
          final ProjectionItem newProj = new ProjectionItem();
          if (item.expression != null) {
            // Complex expression (e.g., CASE WHEN) - use the stored expression directly
            newProj.setExpression(item.expression);
          } else if (item.getAlias() != null) {
            newProj.setExpression(new Expression(new Identifier(item.getAlias()), item.getModifier()));
          } else if (item.getRecordAttr() != null) {
            final RecordAttribute attr = new RecordAttribute();
            attr.setName(item.getRecordAttr());
            newProj.setExpression(new Expression(attr, item.getModifier()));
          } else {
            continue;
          }
          final Identifier newAlias = new Identifier(GeneratedAlias.PREFIX + "ORDER_BY_ALIAS$$$_" + (nextAliasCount++));
          newProj.setAlias(newAlias);
          item.setAlias(newAlias.getStringValue());
          item.expression = null;
          item.setModifier(null);
          result.add(newProj);
        }
      }
    }
    return result;
  }

  /**
   * splits projections in three parts (pre-aggregate, aggregate and final) to efficiently manage aggregations
   */
  private static void splitProjectionsForGroupBy(final QueryPlanningInfo info, final CommandContext context) {
    if (info.projection == null)
      return;

    final Projection preAggregate = new Projection();
    preAggregate.setItems(new ArrayList<>());
    final Projection aggregate = new Projection();
    aggregate.setItems(new ArrayList<>());
    final Projection postAggregate = new Projection();
    postAggregate.setItems(new ArrayList<>());

    // A GROUP BY on a computed expression (GROUP BY a % 10) needs the split even with no aggregate in the projection: the unsplit path
    // evaluates the projected expression on the aggregated row, where it does not exist, and answered null for it
    boolean isSplitted = false;
    if (info.groupBy != null && info.groupBy.getItems() != null)
      for (final Expression exp : info.groupBy.getItems())
        if (!exp.isBaseIdentifier()) {
          isSplitted = true;
          break;
        }

    // The same holds for a projected item that is not a GROUP BY key (SELECT g, v GROUP BY g): the aggregated row of the unsplit path
    // holds only the keys, so the item answered null, where the split gives it a value of the group as an aggregate beside it does (#14843)
    if (!isSplitted && info.groupBy != null && info.groupBy.getItems() != null)
      for (final ProjectionItem item : info.projection.getItems())
        if (!item.isAll() && !item.exclude && !isGroupByKey(item, info.groupBy)) {
          isSplitted = true;
          break;
        }

    // AN AGGREGATE ONLY IN ORDER BY (SELECT k ... GROUP BY k ORDER BY count(*)) ALSO NEEDS THE SPLIT (WITHOUT A GROUP BY THE QUERY KEEPS ITS PER-RECORD SHAPE), addOrderByProjections() ADDS ITS PARTS (#8973)
    if (!isSplitted && info.groupBy != null && canAddOrderByProjections(info))
      for (final OrderByItem orderItem : info.orderBy.getItems())
        if (orderItem.expression != null && orderItem.expression.isAggregate(context)) {
          isSplitted = true;
          break;
        }

    //split for aggregate projections
    final AggregateProjectionSplit result = new AggregateProjectionSplit();
    // CARRIED $ COLUMNS (#14875) BY THEIR ORIGINAL ALIAS, SO A GROUP BY NAMING THAT ALIAS STILL GROUPS ON THE PROJECTED COLUMN, AND BY
    // THE TEXT OF THEIR EXPRESSION, SO A GROUP BY ON THE SAME $ VARIABLE GROUPS ON THE CARRIED COLUMN INSTEAD OF EVALUATING IT TWICE
    Map<String, Identifier> carriedAliases = null;
    Map<String, Identifier> carriedKeys = null;
    for (final ProjectionItem item : info.projection.getItems()) {
      result.reset();
      if (isAggregate(item, context)) {
        isSplitted = true;
        final ProjectionItem post = item.splitForAggregation(result, context);
        Identifier postAlias = item.getProjectionAlias();
        postAlias = new Identifier(postAlias, true);
        post.setAlias(postAlias);
        postAggregate.getItems().add(post);
        aggregate.getItems().addAll(result.getAggregate());
        preAggregate.getItems().addAll(result.getPreAggregate());
      } else {
        final Identifier alias = item.getProjectionAlias();
        if (info.groupBy != null && alias.getStringValue().startsWith("$")) {
          // A $ COLUMN READ BACK BY NAME AFTER THE AGGREGATION RESOLVES TO THE CONTEXT VARIABLE BEFORE THE ROW: A LET KEY ANSWERED THE
          // LAST RECORD'S VALUE FOR EVERY GROUP. CARRY IT UNDER A GENERATED ALIAS AND NAME IT BACK ONLY IN THE FINAL PROJECTION (#14875)
          isSplitted = true;
          final Identifier carried = new Identifier(GeneratedAlias.PREFIX + "LET_KEY$$$_" + preAggregate.getItems().size());
          final ProjectionItem preItem = item.copy();
          preItem.setAlias(carried);
          preAggregate.getItems().add(preItem);
          aggregate.getItems().add(projectionFromAlias(carried));
          postAggregate.getItems().add(new ProjectionItem(new Expression(carried), alias, null));
          if (carriedAliases == null)
            carriedAliases = new HashMap<>();
          carriedAliases.putIfAbsent(alias.getStringValue(), carried);
          if (item.nestedProjection == null && item.getExpression() != null && item.getExpression().isBaseIdentifier()) {
            if (carriedKeys == null)
              carriedKeys = new HashMap<>();
            carriedKeys.putIfAbsent(item.getExpression().toString(), carried);
          }
          continue;
        }
        preAggregate.getItems().add(item);
        // AN EXCLUDED ITEM (!secret) IS NEVER WRITTEN: FORWARDING ITS ALIAS WOULD READ IT BACK AS A NULL COLUMN OF THE OUTPUT
        if (item.exclude)
          continue;
        //also push the alias forward in the chain
        final ProjectionItem aggItem = new ProjectionItem();
        aggItem.setExpression(new Expression(alias));
        aggregate.getItems().add(aggItem);
        postAggregate.getItems().add(aggItem);
      }
    }

    //bind split projections to the execution planner
    info.nextAggregateAliasId = result.getNextAliasId();
    if (isSplitted) {
      info.preAggregateProjection = preAggregate;
      if (info.preAggregateProjection.getItems() == null || info.preAggregateProjection.getItems().size() == 0) {
        info.preAggregateProjection = null;
      }
      info.aggregateProjection = aggregate;
      if (info.aggregateProjection.getItems() == null || info.aggregateProjection.getItems().size() == 0) {
        info.aggregateProjection = null;
      }
      info.projection = postAggregate;

      addGroupByExpressionsToProjections(info, context, carriedAliases, carriedKeys);
    } else
      handleGroupByNoSplit(info, context);
  }

  private static void handleGroupByNoSplit(final QueryPlanningInfo info, final CommandContext context) {
    if (info.groupBy == null || info.groupBy.getItems() == null || info.groupBy.getItems().size() == 0)
      return;

    for (Expression exp : info.groupBy.getItems()) {
      if (exp.isAggregate(context))
        throw new CommandSemanticException("Cannot group by an aggregate function");

      final ProjectionItem newItem = new ProjectionItem();
      newItem.setExpression(exp);
      if (info.aggregateProjection == null)
        info.aggregateProjection = new Projection();

      if (info.aggregateProjection.getItems() == null)
        info.aggregateProjection.setItems(new ArrayList<>());

      info.aggregateProjection.getItems().add(newItem);
    }
  }

  private static boolean isGroupByKey(final ProjectionItem item, final GroupBy groupBy) {
    final Expression expression = item.getExpression();
    if (expression == null || !expression.isBaseIdentifier())
      return false;
    final String name = expression.getDefaultAlias().getStringValue();
    // A $ VARIABLE IS READ FROM THE CONTEXT BEFORE THE ROW: ON THE AGGREGATED ROW OF THE UNSPLIT PATH IT ANSWERS THE LAST RECORD'S VALUE
    // FOR EVERY GROUP, SO IT HAS TO BE COMPUTED PER RECORD BY THE SPLIT, WHATEVER NAME IT IS PROJECTED UNDER
    if (name.startsWith("$"))
      return false;
    for (final Expression key : groupBy.getItems())
      if (name.equals(key.getDefaultAlias().getStringValue()))
        return true;
    return false;
  }

  private static boolean isAggregate(final ProjectionItem item, final CommandContext context) {
    return item.isAggregate(context);
  }

  private static ProjectionItem projectionFromAlias(final Identifier oIdentifier) {
    final ProjectionItem result = new ProjectionItem();
    result.setExpression(new Expression(oIdentifier));
    return result;
  }

  /**
   * if GROUP BY is performed on an expression that is not explicitly in the pre-aggregate projections, then that expression has to
   * be put in the pre-aggregate (only here, in subsequent steps it's removed)
   */
  private static void addGroupByExpressionsToProjections(final QueryPlanningInfo info, final CommandContext context,
      final Map<String, Identifier> carriedAliases, final Map<String, Identifier> carriedKeys) {
    if (info.groupBy == null || info.groupBy.getItems() == null || info.groupBy.getItems().size() == 0) {
      return;
    }
    final GroupBy newGroupBy = new GroupBy();
    int nextAliasCount = 0;
    for (final Expression exp : info.groupBy.getItems()) {
      if (exp.isAggregate(context)) {
        throw new CommandSemanticException("Cannot group by an aggregate function");
      }
      boolean found = false;
      // A PROJECTION ALIAS WINS OVER THE EXPRESSION OF A CARRIED COLUMN, AS IT DID BEFORE THE $ COLUMNS WERE CARRIED (#14875): FIRST
      // THE ORIGINAL ALIAS OF A CARRIED COLUMN, THEN THE ALIASES STILL IN THE PRE-AGGREGATE PROJECTION, ONLY THEN THE CARRIED EXPRESSION
      if (carriedAliases != null && exp.isBaseIdentifier()) {
        final Identifier carried = carriedAliases.get(exp.getDefaultAlias().getStringValue());
        if (carried != null) {
          found = true;
          newGroupBy.getItems().add(new Expression(carried));
        }
      }
      if (!found && info.preAggregateProjection != null) {
        for (final String alias : info.preAggregateProjection.getAllAliases()) {
          //if it's a simple identifier and it's the same as one of the projections in the query,
          //then the projection itself is used for GROUP BY without recalculating; in all the other cases, it is evaluated separately
          if (alias.equals(exp.getDefaultAlias().getStringValue()) && exp.isBaseIdentifier()) {
            found = true;
            newGroupBy.getItems().add(exp);
            break;
          }
        }
      }
      if (!found && carriedKeys != null && exp.isBaseIdentifier()) {
        final Identifier carried = carriedKeys.get(exp.toString());
        if (carried != null) {
          found = true;
          newGroupBy.getItems().add(new Expression(carried));
        }
      }
      if (!found) {
        final ProjectionItem newItem = new ProjectionItem();
        newItem.setExpression(exp);
        final Identifier groupByAlias = new Identifier(GeneratedAlias.PREFIX + "GROUP_BY_ALIAS$$$_" + (nextAliasCount++));
        newItem.setAlias(groupByAlias);
        if (info.preAggregateProjection == null) {
          info.preAggregateProjection = new Projection();
        }
        if (info.preAggregateProjection.getItems() == null) {
          info.preAggregateProjection.setItems(new ArrayList<>());
        }
        info.preAggregateProjection.getItems().add(newItem);
        newGroupBy.getItems().add(new Expression(groupByAlias));
      }
    }

    info.groupBy = newGroupBy;
  }

  /**
   * translates subqueries to LET statements
   */
  private static void extractSubQueries(final QueryPlanningInfo info) {
    final SubQueryCollector collector = new SubQueryCollector();
    int i = 0;
    if (info.perRecordLetClause != null) {
      // ONE ITEM AT A TIME: A CORRELATED SUBQUERY LIFTED OUT OF AN ITEM GOES RIGHT BEFORE THAT ITEM, SO THE ITEMS ARE EVALUATED
      // ONCE PER ROW IN DECLARATION ORDER AND EACH SEES THE ONES BEFORE IT (ISSUE #14723)
      final List<LetItem> items = info.perRecordLetClause.getItems();
      for (int pos = 0; pos < items.size(); pos++) {
        items.get(pos).extractSubQueries(collector);
        for (final Map.Entry<Identifier, Statement> entry : collector.getSubQueries().entrySet())
          if (isCorrelated(entry.getValue(), info)) {
            SubQueryCollector.computedPerRecord(entry.getKey());
            addRecordLevelLet(info, entry.getKey(), entry.getValue(), pos++);
          } else
            addGlobalLet(info, entry.getKey(), entry.getValue(), i++);
        collector.reset();
      }
    }

    if (info.whereClause != null)
      info.whereClause.extractSubQueries(collector);

    if (info.projection != null)
      info.projection.extractSubQueries(collector);

    if (info.orderBy != null)
      info.orderBy.extractSubQueries(collector);

    if (info.groupBy != null)
      info.groupBy.extractSubQueries(collector);

    for (final Map.Entry<Identifier, Statement> entry : collector.getSubQueries().entrySet()) {
      final Identifier alias = entry.getKey();
      final Statement query = entry.getValue();
      if (isCorrelated(query, info)) {
        SubQueryCollector.computedPerRecord(alias);
        addRecordLevelLet(info, alias, query, -1);
      } else
        addGlobalLet(info, alias, query, -1);
    }
  }

  /**
   * Whether a subquery must be evaluated for every record rather than once: it reads {@code $parent}, or a variable this
   * statement's per-record LET computes. The alias of a correlated subquery is then marked as computed per record
   * ({@link SubQueryCollector#computedPerRecord}): the collector already does it for a {@code $parent} subquery, not for one
   * that reads a per-record LET, which it cannot see (issue #13378).
   */
  private static boolean isCorrelated(final Statement query, final QueryPlanningInfo info) {
    return query.refersToParent() || readsAPerRecordLet(query, info);
  }

  /**
   * Whether a subquery lifted out of the WHERE, the projection, the ORDER BY or the GROUP BY reads a variable this
   * statement's per-record LET computes ({@code SELECT FROM P LET $a = year WHERE year = (SELECT ... WHERE x = $a)}).
   * Such a subquery is correlated without naming {@code $parent}: evaluated in place it saw each row's value, and a
   * global LET would run it once, before any row set the variable (issue #13179). Read from the rendered statement, so
   * the answer can only be too generous, which costs the once-per-execution evaluation and never a row.
   */
  private static boolean readsAPerRecordLet(final Statement query, final QueryPlanningInfo info) {
    final LetClause letClause = info.perRecordLetClause;
    if (letClause == null || letClause.getItems() == null || letClause.getItems().isEmpty())
      return false;

    for (final String name : variableNamesIn(query.toString()))
      for (final LetItem item : letClause.getItems())
        if (name.equals(withoutSigil(item.getVarName().getStringValue())))
          return true;

    return false;
  }

  private static void addGlobalLet(final QueryPlanningInfo info, final Identifier alias, final Expression exp) {
    if (info.globalLetClause == null)
      info.globalLetClause = new LetClause();

    final LetItem item = new LetItem();
    item.setVarName(alias);
    item.setExpression(exp);
    info.globalLetClause.addItem(item);
  }

  private static void addGlobalLet(final QueryPlanningInfo info, final Identifier alias, final Statement stm, final int pos) {
    if (info.globalLetClause == null)
      info.globalLetClause = new LetClause();

    final LetItem item = new LetItem();
    item.setVarName(alias);
    item.setQuery(stm);
    if (pos > -1)
      info.globalLetClause.getItems().add(pos, item);
    else
      info.globalLetClause.getItems().add(item);
  }

  private static void addRecordLevelLet(final QueryPlanningInfo info, final Identifier alias, final Statement stm, final int pos) {
    if (info.perRecordLetClause == null)
      info.perRecordLetClause = new LetClause();

    final LetItem item = new LetItem();
    item.setVarName(alias);
    item.setQuery(stm);
    if (pos > -1)
      info.perRecordLetClause.getItems().add(pos, item);
    else
      info.perRecordLetClause.getItems().add(item);
  }

  private void handleFetchFromTarget(final SelectExecutionPlan result, final QueryPlanningInfo info, final CommandContext context) {

    final FromItem target = info.target == null ? null : info.target.getItem();

    if (target == null) {
      handleNoTarget(info.fetchExecutionPlan, context);
    } else if (target.getIdentifier() != null && target.getModifier() != null) {

      final List<RID> rids = new ArrayList<>();
      Object variableValue;
      final String identifierValue = target.getIdentifier().getStringValue();
      if (identifierValue.startsWith("$")) {
        // Resolve the variable first, then apply modifiers
        final Object variable = context.getVariable(identifierValue);
        variableValue = variable != null ? target.getModifier().execute((Result) null, variable, context) : null;

        // Variable not available at plan creation time (e.g., script LET variable): defer resolution to execution time. A
        // projection row ($parent.$current over a projection) has no record to load: the step reads it as it is (issue #14674)
        if (variable == null || FetchFromVariableStep.holdsProjectionRows(variableValue)) {
          info.fetchExecutionPlan.chain(new FetchFromVariableStep(identifierValue, target.getModifier(), true, context));
          return;
        }
      } else {
        // without the alias: this is resolved as a variable path, and " AS <alias>" is not part of one
        variableValue = context.getVariablePath(target.toStringWithoutAlias());
      }
      if (variableValue != null) {
        // Handle single Result object (e.g., from $parent.$current)
        if (variableValue instanceof Result resultVal) {
          if (resultVal.isElement()) {
            rids.add(savedIdentity(resultVal.toElement()));
          } else if (resultVal.getIdentity().isPresent()) {
            rids.add(resultVal.getIdentity().get());
          }
        }
        // Handle single Identifiable object
        else if (variableValue instanceof Identifiable identifiable) {
          rids.add(savedIdentity(identifiable));
        }
        // Handle single RID object
        else if (variableValue instanceof RID rid) {
          rids.add(rid);
        }
        // Handle collection of records
        else if (variableValue instanceof Collection<?> records) {
          for (Object o : records) {
            if (o instanceof Identifiable identifiable)
              rids.add(savedIdentity(identifiable));
            else if (o instanceof Result result1 && result1.isElement())
              rids.add(savedIdentity(result1.toElement()));
            else if (o instanceof RID rid)
              rids.add(rid);
          }
        }
      }
      if (!rids.isEmpty()) {
        info.fetchExecutionPlan.chain(new FetchFromRidsStep(rids, context));
      } else
        result.chain(new EmptyStep(context));//nothing to return
    } else if (target.getIdentifier() != null) {
      final String identifierValue = target.getIdentifier().getStringValue();

      // Check if identifier is a variable reference
      if (identifierValue.startsWith("$")) {
        final Object variableValue = context.getVariable(identifierValue);
        if (variableValue != null) {
          // Handle variable containing a RID string (e.g., '#1:143')
          if (variableValue instanceof String strValue && strValue.startsWith("#")) {
            final RID rid = context.getDatabase().newRID(strValue);
            info.fetchExecutionPlan.chain(new FetchFromRidsStep(List.of(rid), context));
            return;
          }
          // Handle variable containing a RID object directly
          else if (variableValue instanceof RID rid) {
            info.fetchExecutionPlan.chain(new FetchFromRidsStep(List.of(rid), context));
            return;
          }
          // Handle variable containing an Identifiable
          else if (variableValue instanceof Identifiable identifiable) {
            info.fetchExecutionPlan.chain(new FetchFromRidsStep(List.of(savedIdentity(identifiable)), context));
            return;
          }
          // A projection row has no record to load: the step reads it as it is (issue #14674)
          else if (FetchFromVariableStep.holdsProjectionRows(variableValue)) {
            info.fetchExecutionPlan.chain(new FetchFromVariableStep(identifierValue, null, true, context));
            return;
          }
          // Handle variable containing a collection of RIDs or Identifiables
          else if (variableValue instanceof Iterable<?> iterable) {
            final List<RID> rids = new ArrayList<>();
            for (final Object item : iterable) {
              if (item instanceof RID rid)
                rids.add(rid);
              else if (item instanceof Identifiable identifiable)
                rids.add(savedIdentity(identifiable));
              else if (item instanceof Result resultItem && resultItem.getIdentity().isPresent())
                rids.add(resultItem.getIdentity().get());
              else if (item instanceof String strItem && strItem.startsWith("#"))
                rids.add(context.getDatabase().newRID(strItem));
            }
            if (!rids.isEmpty()) {
              info.fetchExecutionPlan.chain(new FetchFromRidsStep(rids, context));
              return;
            }
          }
          // Handle variable containing a type name string (no '#' prefix)
          if (variableValue instanceof String typeName)
            target.setIdentifier(new Identifier(typeName));
          else {
            // Any other value (a single record row, as a FOREACH variable or `LET r = $t[0]` holds inside a block planned
            // when it runs, a Map, a collection without records) is resolved as a variable unset at plan time is, never
            // looked up as a type named "$..." (issue #14954)
            info.fetchExecutionPlan.chain(new FetchFromVariableStep(identifierValue, null, true, context));
            return;
          }
        } else {
          // Variable not available at plan creation time (e.g., script LET variable).
          // Defer resolution to execution time.
          info.fetchExecutionPlan.chain(new FetchFromVariableStep(identifierValue, null, true, context));
          return;
        }
      }

      Set<String> filterBuckets = info.buckets;

      final AndBlock ridRangeConditions = extractRidRanges(info.flattenedWhereClause, context);
      if (ridRangeConditions != null && !ridRangeConditions.isEmpty()) {
        info.ridRangeConditions = ridRangeConditions;
        final int bucketsBeforeRange = filterBuckets.size();
        if (filterBuckets instanceof BucketIdSet byId)
          // by id, as the set holds them (issue #12758)
          filterBuckets = byId.filter(bucketId -> bucketMatchesRidRange(bucketId, ridRangeConditions, context));
        else
          filterBuckets = filterBuckets.stream()
              .filter(x -> clusterMatchesRidRange(x, ridRangeConditions, context.getDatabase(), context)).collect(Collectors.toSet());
        // Buckets dropped by the value a parameter has in this execution: kept for the next one, the plan would miss the
        // buckets its own bound names. A plan that dropped none reads every bucket, so it stays good for any value
        if (filterBuckets.size() < bucketsBeforeRange && !isRidRangeFixed(ridRangeConditions))
          planDependsOnInputParameters = true;
      }
      handleTypeAsTarget(info.fetchExecutionPlan, filterBuckets, info, context);
    } else if (target.getBucket() != null) {
      handleBucketsAsTarget(info.fetchExecutionPlan, info, List.of(target.getBucket()), context);
    } else if (target.getBucketList() != null) {
      final List<Bucket> allBuckets = target.getBucketList().toListOfClusters();
      final List<Bucket> buckets = new ArrayList<>();
      for (final Bucket bucket : allBuckets) {
        String name = bucket.getBucketName();
        if (name == null)
          name = context.getDatabase().getSchema().getBucketById(bucket.getBucketNumber()).getName();

        if (name != null && info.buckets.contains(name))
          buckets.add(bucket);
      }
      handleBucketsAsTarget(info.fetchExecutionPlan, info, buckets, context);
    } else if (target.getStatement() != null) {
      handleSubqueryAsTarget(info.fetchExecutionPlan, maybePushWhereIntoTraverse(target.getStatement(), info), context);
    } else if (target.getFunctionCall() != null) {
      handleFunctionCallAsTarget(info.fetchExecutionPlan, target.getFunctionCall(), context);
    } else if (target.getInputParam() != null) {
      handleInputParamAsTarget(info.fetchExecutionPlan, info.buckets, info, target.getInputParam(), context);
    } else if (target.getInputParams() != null && !target.getInputParams().isEmpty()) {
      final List<InternalExecutionPlan> plans = new ArrayList<>();
      for (final InputParameter param : target.getInputParams()) {
        final SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
            fetchLimitValue(context));
        handleInputParamAsTarget(subPlan, info.buckets, info, param, context);
        plans.add(subPlan);
      }
      info.fetchExecutionPlan.chain(new ParallelExecStep(plans, context));
    } else if (target.getIndex() != null) {
      handleIndexAsTarget(info.fetchExecutionPlan, info, target.getIndex(), null, context);
    } else if (target.getSchema() != null) {
      handleSchemaAsTarget(info.fetchExecutionPlan, target.getSchema(), context);
    } else if (target.getRids() != null) {
      final Set<String> filterClusters = info.buckets;
      final List<Rid> rids = new ArrayList<>();
      for (final Rid rid : target.getRids()) {
        if (filterClusters == null || isFromClusters(rid, filterClusters, context))
          rids.add(rid);
      }

      if (!rids.isEmpty())
        handleRidsAsTarget(info.fetchExecutionPlan, rids, context);
      else
        result.chain(new EmptyStep(context));//nothing to return

    } else if (target.getResultSet() != null) {
      result.chain(new FetchFromResultsetStep(target.getResultSet(), context));
    } else if (target.jjtGetNumChildren() == 1) {
      // FIX TO HANDLE FROM VARIABLES AS TARGET
      final Node child = target.jjtGetChild(0);

      if (child instanceof Identifier identifier && identifier.getStringValue().startsWith("$")) {
        final Object variable = context.getVariable(identifier.getStringValue());

        if (variable instanceof Iterable)
          info.fetchExecutionPlan.chain(new FetchFromRidsStep((Iterable<RID>) variable, context));
        else if (variable instanceof ResultSet resultSet) {
          info.fetchExecutionPlan.chain(new FetchFromRidsStep(() -> new Iterator<>() {
            @Override
            public boolean hasNext() {
              return resultSet.hasNext();
            }

            @Override
            public RID next() {
              return resultSet.nextIfAvailable().getIdentity().get();
            }
          }, context));
        }

      } else
        throw new CommandSemanticException("Unsupported target '" + target + "'");
    } else {
      throw new CommandSemanticException("Unsupported target '" + target + "'");
    }
  }

  private boolean clusterMatchesRidRange(final String bucketName, final AndBlock ridRangeConditions, final Database database,
      final CommandContext context) {
    return bucketMatchesRidRange(database.getSchema().getBucketByName(bucketName).getFileId(), ridRangeConditions, context);
  }

  private boolean bucketMatchesRidRange(final int thisClusterId, final AndBlock ridRangeConditions, final CommandContext context) {
    for (final BooleanExpression ridRangeCondition : ridRangeConditions.getSubBlocks()) {
      if (ridRangeCondition instanceof BinaryCondition condition) {
        final BinaryCompareOperator operator = condition.getOperator();

        final Object obj;
        if (condition.getRight().getRid() != null)
          obj = condition.getRight().getRid().toRecordId((Result) null, context);
        else
          obj = condition.getRight().execute((Result) null, context);

        final RID conditionRid = ((Identifiable) obj).getIdentity();

        if (conditionRid != null) {
          final int conditionClusterId = conditionRid.getBucketId();
          if (operator instanceof GtOperator || operator instanceof GeOperator) {
            if (thisClusterId < conditionClusterId) {
              return false;
            }
          } else if (operator instanceof LtOperator || operator instanceof LeOperator) {
            if (thisClusterId > conditionClusterId) {
              return false;
            }
          }
        }
      }
    }
    return true;
  }

  private AndBlock extractRidRanges(final List<AndBlock> flattenedWhereClause, final CommandContext context) {
    final AndBlock result = new AndBlock();

    if (flattenedWhereClause == null || flattenedWhereClause.size() != 1)
      return result;

    //TODO optimization: merge multiple conditions
    for (final BooleanExpression booleanExpression : flattenedWhereClause.getFirst().getSubBlocks()) {
      if (isRidRange(booleanExpression, context)) {
        result.getSubBlocks().add(booleanExpression.copy());
      }
    }
    return result;
  }

  /** Whether every bound is written in the statement, so that it has the same value in all its executions. */
  private static boolean isRidRangeFixed(final AndBlock ridRangeConditions) {
    for (final BooleanExpression condition : ridRangeConditions.getSubBlocks())
      if (!((BinaryCondition) condition).getRight().isLiteral())
        return false;
    return true;
  }

  private boolean isRidRange(final BooleanExpression booleanExpression, final CommandContext context) {
    if (booleanExpression instanceof BinaryCondition condition) {
      final BinaryCondition cond = condition;
      final BinaryCompareOperator operator = cond.getOperator();
      if (isRangeOperator(operator) && RID_PROPERTY.equalsIgnoreCase(cond.getLeft().toString())) {
        final Object obj;
        if (cond.getRight().getRid() != null) {
          obj = cond.getRight().getRid().toRecordId((Result) null, context);
        } else {
          obj = cond.getRight().execute((Result) null, context);
        }
        return obj instanceof Identifiable;
      }
    }
    return false;
  }

  private boolean isRangeOperator(final BinaryCompareOperator operator) {
    return operator instanceof LtOperator || operator instanceof LeOperator || operator instanceof GtOperator
        || operator instanceof GeOperator;
  }

  /**
   * An element of a bound collection target as a record. A RID string, as a remote driver binds one, names its record here as a
   * single bound RID string does (issue #11767). Any other element, including a string that only looks like a RID and does not
   * parse (such as "#1:2-3"), refuses the collection as a target: the caller bound a value of the wrong kind, a client error
   * (issue #12795).
   */
  static Identifiable collectionTargetElement(final Object element, final Object collection, final CommandContext context) {
    if (element instanceof String string && RID.is(string)) {
      try {
        return context.getDatabase().newRID(string);
      } catch (final NumberFormatException e) {
        throw new TypeMismatchException("Cannot use collection as target: " + InvalidArgumentException.quote(collection), e);
      }
    }
    if (element instanceof Identifiable identifiable)
      return identifiable;
    throw new TypeMismatchException("Cannot use collection as target: " + InvalidArgumentException.quote(collection)
        + ", its elements must be records or RIDs");
  }

  /**
   * The RID of a record used as a target. A record that was never saved has none: it is the caller's mistake (a document built with
   * {@code newDocument()} and passed as a parameter or held in a variable, or {@code $record} of a BEFORE CREATE trigger, which runs
   * before the record is stored), a client error instead of a {@code NullPointerException} or a target silently skipped.
   */
  public static RID savedIdentity(final Identifiable record) {
    return savedIdentity(record.getIdentity());
  }

  /**
   * The RID of a target record, refused with the same client error as {@link #savedIdentity(Identifiable)} when the record was never
   * saved and so has none ({@code null}).
   */
  public static RID savedIdentity(final RID rid) {
    if (rid == null)
      throw new InvalidArgumentException("Invalid target: a record that is not saved yet (or is embedded in another record) has no RID and"
          + " cannot be the target of a statement. Save it first (for example, $record of a BEFORE CREATE trigger is not saved yet)");
    return rid;
  }

  /**
   * The refusal of a parameter bound as a target to a value no target can be: the caller's mistake, a client error (issue #12795,
   * where it answered 500).
   */
  static TypeMismatchException invalidParameterTarget(final InputParameter inputParam, final Object value) {
    return new TypeMismatchException(
        "Invalid target: the parameter " + inputParam + " is " + InvalidArgumentException.quote(value) + " (" + value.getClass()
            .getSimpleName() + "), a target parameter must be a type name, a RID, a record or a collection of RIDs or records");
  }

  private void handleInputParamAsTarget(final SelectExecutionPlan result, final Set<String> filterClusters,
      final QueryPlanningInfo info, final InputParameter inputParam, final CommandContext context) {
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
      handleTypeAsTarget(result, filterClusters, from, info, context);
    } else if (paramValue instanceof String string) {
      //strings are treated as classes
      final FromClause from = new FromClause();
      final FromItem item = new FromItem();
      from.setItem(item);
      item.setIdentifier(new Identifier(string));
      handleTypeAsTarget(result, filterClusters, from, info, context);
    } else if (paramValue instanceof Identifiable identifiable) {
      final RID orid = savedIdentity(identifiable);

      final Rid rid = new Rid();
      final PInteger bucket = new PInteger();
      bucket.setValue(orid.getBucketId());
      final PInteger position = new PInteger();
      position.setValue(orid.getPosition());
      rid.setLegacy(true);
      rid.setBucket(bucket);
      rid.setPosition(position);

      if (filterClusters == null || isFromClusters(rid, filterClusters, context)) {
        handleRidsAsTarget(result, List.of(rid), context);
      } else {
        result.chain(new EmptyStep(context));//nothing to return
      }

    } else if (paramValue instanceof Iterable iterable) {
      //try list of RIDs
      final List<Rid> rids = new ArrayList<>();
      for (final Object x : iterable) {
        final RID orid = savedIdentity(SelectExecutionPlanner.collectionTargetElement(x, paramValue, context));
        final Rid rid = new Rid();
        final PInteger bucket = new PInteger();
        bucket.setValue(orid.getBucketId());
        final PInteger position = new PInteger();
        position.setValue(orid.getPosition());
        rid.setLegacy(true);
        rid.setBucket(bucket);
        rid.setPosition(position);
        if (filterClusters == null || isFromClusters(rid, filterClusters, context)) {
          rids.add(rid);
        }
      }
      if (rids.size() > 0) {
        handleRidsAsTarget(result, rids, context);
      } else {
        result.chain(new EmptyStep(context));//nothing to return
      }
    } else {
      throw invalidParameterTarget(inputParam, paramValue);
    }
  }

  /**
   * checks if this RID is from one of these clusters
   *
   * @param rid
   * @param filterClusters
   * @param database
   *
   * @return
   */
  private boolean isFromClusters(final Rid rid, final Set<String> filterClusters, final CommandContext context) {
    if (filterClusters == null) {
      throw new IllegalArgumentException();
    }
    // Resolved with the statement's context, which the expression form {"@rid": <expr>} needs (issue #9802)
    final RID resolved = rid.toRecordId((Result) null, context);
    if (resolved == null)
      return false;
    if (filterClusters.contains("*"))
      return true;
    // A RID naming a bucket this schema does not know is in none of the filter's buckets
    // Fully qualified like the other lookups here: the SQL parser's Bucket node is the imported one
    final com.arcadedb.engine.Bucket bucket = context.getDatabase().getSchema().getBucketByIdIfExists(resolved.getBucketId());
    // by id when the filter holds the buckets of a type that way: a concurrent ALTER TYPE ... NAME renames them (issue #12758)
    return bucket != null && BucketIdSet.includes(filterClusters, bucket);
  }

  private void handleNoTarget(final SelectExecutionPlan result, final CommandContext context) {
    result.chain(new EmptyDataGeneratorStep(1, context));
  }

  private void handleIndexAsTarget(final SelectExecutionPlan result, final QueryPlanningInfo info,
      final IndexIdentifier indexIdentifier, final Set<String> filterClusters, final CommandContext context) {
    final String indexName = indexIdentifier.getIndexName();
    final RangeIndex index = indexTarget(indexName, context);

    List<Integer> filterClusterIds = null;
    if (filterClusters != null)
      filterClusterIds = filterClusters.stream().map(name -> context.getDatabase().getSchema().getBucketByName(name).getFileId())
          .mapToInt(i -> i).boxed().toList();

    switch (indexIdentifier.getType()) {
    case INDEX:
      BooleanExpression keyCondition = null;
      BooleanExpression ridCondition = null;
      // A condition an index target cannot answer is the statement's error, not the server's: refused as such (a 400 over HTTP)
      // and naming the condition, read here because the WHERE clause is cleared once it is handed to the index (issue #11850)
      final String unsupportedCondition = "Index queries with this kind of condition are not supported yet: " + info.whereClause
          + ". A query on the index " + indexName + " takes a condition on key (=, IN, BETWEEN, a range), optionally AND one on rid";
      if (info.flattenedWhereClause == null || info.flattenedWhereClause.size() == 0) {
        if (!index.supportsOrderedIterations())
          throw new CommandSemanticException("Index " + indexName + " does not allow iteration without a condition");
      } else if (info.flattenedWhereClause.size() > 1) {
        throw new CommandSemanticException(unsupportedCondition);
      } else {
        final AndBlock andBlock = info.flattenedWhereClause.getFirst();
        if (andBlock.getSubBlocks().size() == 1) {

          info.whereClause = null;//The WHERE clause won't be used anymore, the index does all the filtering
          info.flattenedWhereClause = null;
          keyCondition = getKeyCondition(andBlock);
          if (keyCondition == null)
            throw new CommandSemanticException(unsupportedCondition);
        } else if (andBlock.getSubBlocks().size() == 2) {
          info.whereClause = null;//The WHERE clause won't be used anymore, the index does all the filtering
          info.flattenedWhereClause = null;
          keyCondition = getKeyCondition(andBlock);
          ridCondition = getRidCondition(andBlock);
          if (keyCondition == null || ridCondition == null)
            throw new CommandSemanticException(unsupportedCondition);
        } else
          throw new CommandSemanticException(unsupportedCondition);
      }
      result.chain(FetchFromIndexStep.ofEntries(index, keyCondition, context));
      if (ridCondition != null) {
        final WhereClause where = new WhereClause();
        where.setBaseExpression(ridCondition);
        result.chain(new FilterStep(where, context));
      }
      break;
    case VALUES:
    case VALUESASC:
      checkIteratesOnValues(index, indexName);
      result.chain(new FetchFromIndexValuesStep(index, true, context));
      result.chain(new GetValueFromIndexEntryStep(context, filterClusterIds));
      break;
    case VALUESDESC:
      checkIteratesOnValues(index, indexName);
      result.chain(new FetchFromIndexValuesStep(index, false, context));
      result.chain(new GetValueFromIndexEntryStep(context, filterClusterIds));
      break;
    }
  }

  /**
   * The index an {@code index:}, {@code indexvalues:}, {@code indexvaluesasc:} or {@code indexvaluesdesc:} target names, for the
   * SELECT, DELETE and TRAVERSE planners. An index that cannot be read as a target at all (the index of one bucket of a hash,
   * full-text, geospatial or vector index, named directly) is the statement's error, refused as such instead of failing a cast
   * (issue #15030).
   */
  static RangeIndex indexTarget(final String indexName, final CommandContext context) {
    final Index index = context.getDatabase().getSchema().getIndexByName(indexName);
    if (index == null)
      throw new SchemaException("Index not found: " + indexName);
    // The statement reads the index itself: there is no scan to answer instead (issue #14689)
    TypeIndex.requireVisibleToTransaction(index);
    if (index instanceof RangeIndex rangeIndex)
      return rangeIndex;
    throw new CommandSemanticException("Index " + indexName + " cannot be used as a target: it does not allow iteration");
  }

  /**
   * The {@code indexvalues*:} targets walk the whole index in key order, which only an ordered index can do: any other is refused
   * as the statement's error (a 400 over HTTP), the same way by every planner (issue #15030).
   */
  static void checkIteratesOnValues(final RangeIndex index, final String indexName) {
    if (!index.supportsOrderedIterations())
      throw new CommandSemanticException("Index " + indexName + " does not allow iteration on values");
  }

  private BooleanExpression getKeyCondition(final AndBlock andBlock) {
    for (final BooleanExpression exp : andBlock.getSubBlocks()) {
      final String str = exp.toString();
      if (str.length() < 5) {
        continue;
      }
      if ("key ".equalsIgnoreCase(str.substring(0, 4))) {
        return exp;
      }
    }
    return null;
  }

  private BooleanExpression getRidCondition(final AndBlock andBlock) {
    for (final BooleanExpression exp : andBlock.getSubBlocks()) {
      final String str = exp.toString();
      if (str.length() < 5) {
        continue;
      }
      if ("rid ".equalsIgnoreCase(str.substring(0, 4))) {
        return exp;
      }
    }
    return null;
  }

  /**
   * Turns the target {@code information_schema.tables} (an identifier and a modifier, which every later step of the planning would
   * read as a type and a field of it) into the schema target of the relation, as {@code schema:types} is, so it is planned and
   * fetched like the other catalogs of the engine. Any other target is left as it is. A type of that name keeps its meaning, so a
   * database that has one reads as it did before.
   */
  private static void rewriteInformationSchemaTarget(final FromItem target, final CommandContext context) {
    final Identifier identifier = target.getIdentifier();
    final Modifier modifier = target.getModifier();
    if (identifier == null || modifier == null || modifier.next != null || modifier.suffix == null
        || modifier.suffix.identifier == null
        || !FetchFromInformationSchemaStep.INFORMATION_SCHEMA.equalsIgnoreCase(identifier.getStringValue()) || context == null
        || context.getDatabase() == null || context.getDatabase().getSchema().existsType(identifier.getStringValue()))
      return;

    final FetchFromInformationSchemaStep.Relation relation = informationSchemaRelation(modifier.suffix.identifier.getStringValue());

    final SchemaIdentifier schemaTarget = new SchemaIdentifier();
    schemaTarget.name = FetchFromInformationSchemaStep.INFORMATION_SCHEMA + "." + relation.getRelationName();
    target.setIdentifier(null);
    target.setModifier(null);
    target.setSchema(schemaTarget);
  }

  /** The information_schema relation named {@code name}, or a {@link SchemaException} when the engine does not serve it. */
  private static FetchFromInformationSchemaStep.Relation informationSchemaRelation(final String name) {
    final FetchFromInformationSchemaStep.Relation relation = FetchFromInformationSchemaStep.Relation.byName(name);
    if (relation == null)
      throw new SchemaException(
          "Invalid information_schema relation: " + name + " (the SQL engine serves tables, columns and schemata)");
    return relation;
  }

  private void handleSchemaAsTarget(final SelectExecutionPlan plan, final SchemaIdentifier metadata, final CommandContext context) {
    switch (metadata.getName().toLowerCase(Locale.ROOT)) {
    case "types" -> plan.chain(new FetchFromSchemaTypesStep(context));
    case "indexes" -> plan.chain(new FetchFromSchemaIndexesStep(context));
    case "database" -> plan.chain(new FetchFromSchemaDatabaseStep(context));
    case "buckets" -> plan.chain(new FetchFromSchemaBucketsStep(context));
    case "materializedviews" -> plan.chain(new FetchFromSchemaMaterializedViewsStep(context));
    case "graphanalyticalviews" -> plan.chain(new FetchFromSchemaGraphAnalyticalViewsStep(context));
    case "continuousaggregates" -> plan.chain(new FetchFromSchemaContinuousAggregatesStep(context));
    case "triggers" -> plan.chain(new FetchFromSchemaTriggersStep(context));
    case "databaselinks" -> plan.chain(new FetchFromSchemaDatabaseLinksStep(context));
    case "stats" -> plan.chain(new FetchFromSchemaStatsStep(context));
    case "dictionary" -> plan.chain(new FetchFromSchemaDictionaryStep(context));
    default -> {
      final String name = metadata.getName().toLowerCase(Locale.ROOT);
      if (name.startsWith(FetchFromInformationSchemaStep.INFORMATION_SCHEMA + "."))
        plan.chain(new FetchFromInformationSchemaStep(
            informationSchemaRelation(name.substring(FetchFromInformationSchemaStep.INFORMATION_SCHEMA.length() + 1)), context));
      else if (name.startsWith("bucket:"))
        plan.chain(new FetchFromSchemaBucketDetailStep(metadata.getName().substring("bucket:".length()), context));
      else if (name.startsWith("index:"))
        plan.chain(new FetchFromSchemaIndexDetailStep(metadata.getName().substring("index:".length()), context));
      else
        throw new SchemaException("Invalid metadata: " + metadata.getName());
    }
    }
  }

  private void handleRidsAsTarget(final SelectExecutionPlan plan, final List<Rid> rids, final CommandContext context) {
    final List<RID> actualRids = new ArrayList<>();
    for (final Rid rid : rids)
      actualRids.add(rid.toRecordId((Result) null, context));

    plan.chain(new FetchFromRidsStep(actualRids, context));
  }

  /**
   * Resolves a function call used as the FROM/UPDATE/DELETE target (e.g. {@code SELECT FROM cypherRID(:id)}). The function is evaluated once and its result -
   * a record, a RID, or a collection of them - is turned into the RID list to fetch in O(1). A function that does not return record(s) is rejected with a clear
   * error.
   */
  private void handleFunctionCallAsTarget(final SelectExecutionPlan plan, final FunctionCall functionCall,
      final CommandContext context) {
    final Object value = functionCall.execute(null, context);

    if (value == null) {
      plan.chain(new EmptyStep(context));
      return;
    }

    final List<RID> rids = new ArrayList<>();
    final Iterator<?> iterator = MultiValue.getMultiValueIterator(value);
    while (iterator.hasNext()) {
      final Object item = iterator.next();
      if (item == null)
        continue;
      if (item instanceof Identifiable identifiable && identifiable.getIdentity() != null)
        rids.add(identifiable.getIdentity());
      else
        // The caller's mistake, like every other target that names no record (issue #12904): not a server fault
        throw new CommandSemanticException(
            "Function '" + functionCall.getName().getStringValue() + "' used as target did not return a record or RID, but: " + item);
    }

    if (rids.isEmpty())
      plan.chain(new EmptyStep(context));
    else
      plan.chain(new FetchFromRidsStep(rids, context));
  }

  private static void handleExpand(final SelectExecutionPlan result, final QueryPlanningInfo info, final CommandContext context) {
    if (info.expand) {
      result.chain(new ExpandStep(context, info.expandAlias));
    }
  }

  private void handleGlobalLet(final SelectExecutionPlan result, final QueryPlanningInfo info, final CommandContext context) {
    if (info.globalLetClause != null) {
      List<LetItem> items = info.globalLetClause.getItems();
      items = sortLet(items, this.statement.getLetClause());
      List<String> scriptVars = new ArrayList<>();
      for (LetItem item : items) {
        context.declareScriptVariable(item.getVarName().getStringValue());
        if (item.getExpression() != null) {
          result.chain(new GlobalLetExpressionStep(item.getVarName(), item.getExpression(), context));
        } else {
          result.chain(new GlobalLetQueryStep(item.getVarName(), item.getQuery(), context, scriptVars));
        }
        scriptVars.add(item.getVarName().getStringValue());
        info.globalLetPresent = true;
      }
    }
  }

  /**
   * Chains the per-record LET items once each, in the order of the clause: declaration order, with every subquery lifted out of
   * an item right before it and those lifted out of the WHERE, the projection, the ORDER BY or the GROUP BY after them all
   * ({@link #extractSubQueries}). Each item therefore sees the value every item before it computed for the same row, and is
   * computed once (issue #14723).
   */
  private void handleLet(final SelectExecutionPlan plan, final QueryPlanningInfo info, final CommandContext context) {
    if (info.perRecordLetClause == null)
      return;

    final boolean inFetchPlan = plan.steps.isEmpty();
    final SelectExecutionPlan target = inFetchPlan ? info.fetchExecutionPlan : plan;
    final List<LetItem> items = info.perRecordLetClause.getItems();
    // A VARIABLE AN ITEM READS BEFORE A LATER ITEM ASSIGNS IT READS NULL ON EVERY ROW, NOT THE VALUE THE PREVIOUS ROW LEFT IN THE
    // CONTEXT SHARED BY THE ROWS (ISSUE #14724): ONE RESET PER SUCH VARIABLE, AT THE HEAD OF THE ROW'S CHAIN
    for (final Identifier forward : forwardReferences(items, info))
      target.chain(new LetExpressionStep(forward, nullExpression(), context));

    for (final LetItem item : items) {
      final Identifier varName = inFetchPlan ? item.getVarName().copy() : item.getVarName();
      if (item.getExpression() != null)
        target.chain(new LetExpressionStep(varName, inFetchPlan ? item.getExpression().copy() : item.getExpression(), context));
      else
        target.chain(new LetQueryStep(varName, inFetchPlan ? item.getQuery().copy() : item.getQuery(), statement, context));
    }
  }

  /**
   * The variables of the per-record LET that an item reads before a later item assigns them (forward references), each once,
   * but not one a global LET or an earlier item (or the reading item itself) also assigns: that one already holds this row's
   * value when it is read. Read from the rendered item, as {@link #readsAPerRecordLet} does, so the answer can only be too
   * generous, which costs one step per row setting to null a variable that is assigned later anyway. Plan time only.
   */
  private static List<Identifier> forwardReferences(final List<LetItem> items, final QueryPlanningInfo info) {
    List<Identifier> result = null;
    for (int index = 0; index < items.size() - 1; index++) {
      final LetItem item = items.get(index);
      final String rendered = String.valueOf(item.getExpression() != null ? item.getExpression() : item.getQuery());
      final List<String> names = variableNamesIn(rendered);
      if (names.isEmpty())
        continue;
      // A SUBQUERY CAN READ THE VARIABLE WITHOUT ITS SIGIL, AS $parent.a
      final boolean readsParent = names.contains("parent");

      for (int j = index + 1; j < items.size(); j++) {
        final Identifier later = items.get(j).getVarName();
        final String name = withoutSigil(later.getStringValue());
        if ((names.contains(name) || readsParent && mentionsWord(rendered, name)) && !declaresVariable(info.globalLetClause,
            later.getStringValue()) && !declaredUpTo(items, index, name)) {
          if (result == null)
            result = new ArrayList<>(2);
          if (!result.contains(later))
            result.add(later);
        }
      }
    }
    return result == null ? Collections.emptyList() : result;
  }

  private static boolean declaredUpTo(final List<LetItem> items, final int index, final String name) {
    for (int i = 0; i <= index; i++)
      if (name.equals(withoutSigil(items.get(i).getVarName().getStringValue())))
        return true;
    return false;
  }

  private static Expression nullExpression() {
    final Expression expression = new Expression();
    expression.isNull = true;
    return expression;
  }

  private List<LetItem> sortLet(final List<LetItem> items, final LetClause letClause) {
    if (letClause == null)
      return items;

    final List<LetItem> i = new ArrayList<>(items);
    final List<LetItem> result = new ArrayList<>();
    for (LetItem item : letClause.getItems()) {
      final String var = item.getVarName().getStringValue();
      final Iterator<LetItem> iterator = i.iterator();
      while (iterator.hasNext()) {
        final LetItem x = iterator.next();
        if (x.getVarName().getStringValue().equals(var)) {
          iterator.remove();
          result.add(x);
          break;
        }
      }
    }

    result.addAll(i);

    return result;
  }

  private void handleWhere(final SelectExecutionPlan plan, final QueryPlanningInfo info, final CommandContext context) {
    if (info.whereClause != null) {
      if (info.planCreated)
        plan.chain(new FilterStep(info.whereClause, context));
      else
        info.fetchExecutionPlan.chain(new FilterStep(info.whereClause.copy(), context));
    }
  }

  /**
   * The SKIP the rows of a caller's row cap are counted after (see {@link com.arcadedb.query.ResultRowCapScope}, issue #12016), which
   * is what a step marked for the cap adds to the cap itself; {@code -1} when no cap can bound the rows of the step asking, which
   * is when the statement has a LIMIT of its own (the cap never lowers one: it is what the caller asked to read) or when its SKIP is
   * not known at planning (a variable, an expression): the step then keeps every row, as it does for a caller with no cap.
   * <p>
   * Only a bound that cannot change the answer reads this. A decision that picks the shape of the plan - a DISTINCT as a GROUP BY, the
   * columnar projection of a GROUP BY, an index walk for an ORDER BY - must not: it takes {@code info.limit}, and the cap is not one.
   */
  static int rowCapSkip(final QueryPlanningInfo info, final CommandContext context) {
    if (info.limit != null)
      return -1;
    if (info.skip == null)
      return 0;
    try {
      final int skip = info.skip.getValue(context);
      return skip < 0 ? -1 : skip;
    } catch (final RuntimeException e) {
      // SKIP depends on runtime state: the bound is not known, so there is none
      return -1;
    }
  }

  public static void handleOrderBy(final SelectExecutionPlan plan, final QueryPlanningInfo info, final CommandContext context) {
    int skipSize = 0;
    int limitSize = -1;

    try {
      skipSize = info.skip == null ? 0 : info.skip.getValue(context);
      limitSize = info.limit == null ? -1 : info.limit.getValue(context);
    } catch (final Exception e) {
      // Limit/skip value depends on runtime context (e.g., LET variables)
      // Use default values for planning, actual values will be used at execution time
      skipSize = 0;
      limitSize = -1;
    }

    Integer maxResults = null;
    if (limitSize >= 0)
      maxResults = skipSize + limitSize;

    // The cap is on the rows the sort emits, so it is only the answer when nothing downstream can drop rows.
    // A DISTINCT chained after the ORDER BY collapses duplicates out of those SKIP+LIMIT rows and would then
    // return fewer rows than the LIMIT asked for, so the sort stays uncapped in that case (issue #6925).
    if (info.expand || info.unwind != null || info.distinct)
      maxResults = null;

    if (!info.orderApplied && info.orderBy != null && info.orderBy.getItems() != null && !info.orderBy.getItems().isEmpty()) {
      final OrderByStep sort = new OrderByStep(info.orderBy, maxResults, context,
          info.timeout != null ? info.timeout.getVal().longValue() : -1);
      // The same rows the sort keeps for a LIMIT, for the caller that reads only a window of them: nothing downstream may drop
      // one, as for the LIMIT above (issue #12016)
      if (maxResults == null && !info.expand && info.unwind == null && !info.distinct)
        sort.boundByRowCap(rowCapSkip(info, context));
      plan.chain(sort);
    }

    // The projection that drops the aliases generated for the ORDER BY keys runs even when an index already ordered the rows
    // (#8811): the generated columns are in the rows either way
    if (info.projectionAfterOrderBy != null && info.orderBy != null && info.orderBy.getItems() != null
        && !info.orderBy.getItems().isEmpty())
      plan.chain(new ProjectionCalculationStep(info.projectionAfterOrderBy, context));
  }

  /**
   * @param plan           the execution plan where to add the fetch step
   * @param filterClusters clusters of interest (all the others have to be excluded from the result)
   * @param info
   * @param context
   */
  private void handleTypeAsTarget(final SelectExecutionPlan plan, final Set<String> filterClusters, final QueryPlanningInfo info,
      final CommandContext context) {
    handleTypeAsTarget(plan, filterClusters, info.target, info, context);
  }

  private void handleTypeAsTarget(final SelectExecutionPlan plan, final Set<String> filterClusters, final FromClause from,
      final QueryPlanningInfo info, final CommandContext context) {
    final Identifier identifier = from.getItem().getIdentifier();

    // Check if this is a TimeSeries type — use the engine for range queries
    final DocumentType docType = context.getDatabase().getSchema().getType(identifier.getStringValue());

    // Partition-aware bucket pruning. When the type uses a PartitionedBucketSelectionStrategy and
    // the WHERE clause binds every partition property to a literal in every AndBlock, we can
    // restrict the scan to the bucket(s) the partitioning hash would route those values to. The
    // narrowed cluster set flows into every downstream path (index-based fetch, full scan with
    // predicate pushdown, plain full scan) without any of those paths needing to know about
    // partitioning. Skipped when the type's {@code needsRepartition} flag is true (the mapping
    // is stale until {@code REBUILD TYPE Doc WITH repartition = true} runs); a throttled
    // WARNING is emitted in that case so operators see the lost optimisation.
    // <p>
    // <b>Side effect.</b> When pruning fires, {@link #derivePartitionPrunedClusters} also stashes
    // the pruned bucket file ids on {@code context} (see
    // {@link CommandContext#PARTITION_PRUNED_BUCKET_FILE_IDS_VAR}) for downstream consumers like
    // {@code vector.neighbors} that do their own per-bucket fan-out and need the same narrowing.
    final Set<String> effectiveClusters = docType != null
        ? derivePartitionPrunedClusters(docType, filterClusters, info, context)
        : filterClusters;

    if (docType instanceof LocalTimeSeriesType tsType) {
      // requireEngine() fails loudly - naming the type and, when known, why - rather than silently falling
      // through to the generic document scan below, which would read zero rows from a type that has no record
      // bucket of its own and report the query as having succeeded (issue #6356).
      tsType.requireEngine();

      // Extract time range from WHERE clause (if available)
      final long[] timeRange = extractTimeRangeUnion(info.flattenedWhereClause, tsType.getTimestampColumn(), context);
      final long fromTs = timeRange[0];
      final long toTs = timeRange[1];

      // Extract tag filter from WHERE clause
      final TagFilter tagFilter = extractTagFilter(info.flattenedWhereClause, tsType.getTsColumns(),
          tsType.getTimestampColumn(), context);

      // Issue #9612: range predicates on numeric FIELD columns, which the engine judges on block statistics and on the
      // primitive columns instead of building a row for every sample
      final FieldFilter fieldFilter = extractFieldFilter(info.flattenedWhereClause, tsType.getTsColumns(), context);

      // Try push-down aggregation before falling back to full row fetch
      if (tryTimeSeriesAggregationPushDown(plan, tsType, fromTs, toTs, fieldFilter, info, context))
        return;

      // Issue #5414: last-point queries scan the series newest-first so they can stop after the
      // newest blocks instead of walking everything.
      final int descendingLimit = timeSeriesDescendingScanLimit(tsType, info, context);
      if (descendingLimit >= 0) {
        final FetchFromTimeSeriesStep fetch = new FetchFromTimeSeriesStep(tsType, fromTs, toTs, tagFilter, true, descendingLimit, context);
        if (descendingLimit == 0)
          fetch.boundByRowCap(timeSeriesRowCapSkip(tsType, info, context, true));
        consumeTimeSeriesWhereIfPushedDown(tsType, info, context, false);
        fuseTimeSeriesProjection(fetch, tsType, info);
        plan.chain(fetch);
        return;
      }

      // Issue #7663: the ascending read carries a cap too. ORDER BY ts ASC LIMIT n, and a bare LIMIT n, used to
      // walk the whole range and let LimitExecutionStep drop the surplus - after it had been decompressed, boxed
      // and held.
      //
      // The field filter goes to the unbounded read only: a capped read stops at the first n rows the engine returns, and
      // takes a cap only when isTimeSeriesWhereFullyPushedDown proved the engine returns no row the WHERE drops - which a
      // field predicate never lets it prove. The residual FilterStep still runs over the rows the field filter kept.
      final int ascendingLimit = timeSeriesAscendingScanLimit(tsType, info, context);
      final FieldFilter pushedFieldFilter = ascendingLimit > 0 ? null : fieldFilter;
      final FetchFromTimeSeriesStep fetch = new FetchFromTimeSeriesStep(tsType, fromTs, toTs, tagFilter, pushedFieldFilter, false,
          ascendingLimit, context);
      if (ascendingLimit == 0)
        fetch.boundByRowCap(timeSeriesRowCapSkip(tsType, info, context, false));
      consumeTimeSeriesWhereIfPushedDown(tsType, info, context, pushedFieldFilter != null);
      fuseTimeSeriesProjection(fetch, tsType, info);
      plan.chain(fetch);
      return;
    }

    // RID-address optimization: for queries like SELECT FROM Type WHERE @rid = <RID> or
    // WHERE @rid IN [<RID list>], fetch the records directly by RID address instead of
    // scanning the whole type. This is always cheaper than an index lookup, so it is checked
    // before the index-based paths below. See issue #5824.
    if (handleTypeWithRidFilter(plan, identifier, docType, info, context))
      return;

    // A lightweight edge allocates no record, so a scan of the edge type's buckets, an index, or an indexed
    // function cannot reach it: the edge lives inside the two vertices. Every one of those would answer zero rows
    // for a graph that holds the edges, which is how a bulk load of 75 million of them read as a load that had
    // silently done nothing (issue #7477). So this is decided ahead of all of them.
    //
    // The two paths given the chance to win first are the two that address RECORDS, and both are correct on such a
    // type precisely because they do: a `@rid` filter can only ever name a record-backed edge - a lightweight one
    // has no addressable identity, its RID carries the placeholder position -1 - so handleTypeWithRidFilter above
    // selects exactly the right rows and keeps its short-circuit, including on a mixed hierarchy where the record
    // half is the only half a RID can reach (issue #7477, keeping the short-circuit of #5824). The @out/@in
    // rewrite below reaches the same edges this step would, through ONE vertex instead of all of them.
    if (EdgeType.holdsLightweightEdges(docType)) {
      if (handleEdgeTypeWithVertexRidFilter(plan, docType, info, context))
        return;

      // Returning here skips the index paths below, and that is required rather than incidental: an index over
      // a mixed hierarchy's record half cannot see the lightweight edges, so an index-only plan would be incomplete
      // in exactly the way this issue is about. The cost is that such a supertype loses a useful index on its
      // record half - a real cliff, and the honest price of answering the whole type.
      //
      // effectiveClusters is deliberately not passed on, unlike every other branch below. It narrows the EDGE
      // type's own buckets, and the edges this step returns are not in them - they are in the vertices. For a
      // purely lightweight type the narrowing is vacuous twice over: the buckets are empty, and partition pruning
      // (the only thing that narrows a plain type target) needs partition PROPERTIES, which such a type cannot
      // have. For a non-lightweight supertype scanned with a lightweight subtype under it, the pruning is a lost
      // optimisation on the record half and not a wrong answer: the WHERE clause that enabled the pruning is left
      // un-consumed here, so handleWhere() filters those rows out downstream regardless.
      plan.chain(new FetchFromLightweightEdgeTypeStep(identifier.getStringValue(), context));
      return;
    }

    if (handleTypeAsTargetWithIndexedFunction(plan, effectiveClusters, identifier, info, context)) {
      plan.chain(new FilterByTypeStep(identifier, docType, context));
      return;
    }

    if (handleTypeAsTargetWithIndex(plan, identifier, effectiveClusters, info, context)) {
      plan.chain(new FilterByTypeStep(identifier, docType, context));
      return;
    }

    if (info.orderBy != null && handleClassWithIndexForSortOnly(plan, identifier, effectiveClusters, info, context)) {
      plan.chain(new FilterByTypeStep(identifier, docType, context));
      return;
    }

    // Edge vertex optimization: for queries like SELECT FROM EdgeType WHERE @out = #X:Y,
    // use vertex-centric edge traversal instead of scanning the entire edge type.
    if (handleEdgeTypeWithVertexRidFilter(plan, docType, info, context))
      return;

    Boolean orderByRidAsc = null; // null: no order. true: asc, false:desc
    if (isOrderByRidAsc(info))
      orderByRidAsc = true;
    else if (isOrderByRidDesc(info))
      orderByRidAsc = false;

    // Predicate pushdown: if there's a WHERE clause and no index was used, integrate the filter
    // directly into the scan step to avoid separate FilterStep overhead.
    // Only the predicate is pushed down, never the column list. A column projection push-down used to ride along
    // here, and it was unreachable by construction: it was computed only when the statement had no WHERE clause,
    // while this step exists only because it has one (issue #5756). Reviving it is not just a matter of widening
    // that computation - the row it built carried the projected columns as content AND the record as element, and
    // ResultInternal reads those two stores with different precedences, so any column left out of the projected
    // set answered null to getProperty() while hasProperty() still said true. Every downstream consumer of a
    // column the SELECT does not name - a per-record LET, an ORDER BY alias, a subquery - would have read that
    // null as the stored value. Deserialization is already per-column and on demand (ImmutableDocument.get()),
    // so there is no "materialize everything then discard it" cost here to reclaim.
    // Skip pushdown when WHERE references LET variables ($), since LET is evaluated after fetch.
    final boolean whereRefersToLet = info.perRecordLetClause != null && info.whereClause != null
        && !variableNamesIn(info.whereClause.toString()).isEmpty();
    if (info.whereClause != null && info.whereClause.baseExpression != null && !whereRefersToLet) {
      final FetchFromTypeWithFilterStep fetcher = new FetchFromTypeWithFilterStep(identifier.getStringValue(), effectiveClusters,
          info.whereClause, context, orderByRidAsc);
      if (orderByRidAsc != null)
        info.orderApplied = true;
      plan.chain(fetcher);
      // Mark WHERE as consumed so handleWhere() doesn't add a separate FilterStep
      info.whereClause = null;
      return;
    }

    final FetchFromTypeExecutionStep fetcher = new FetchFromTypeExecutionStep(identifier.getStringValue(), effectiveClusters, info,
        context, orderByRidAsc);
    if (orderByRidAsc != null)
      info.orderApplied = true;

    plan.chain(fetcher);
  }

  /**
   * Optimizes queries on edge types with @out or @in RID equality filters by using vertex-centric edge
   * traversal instead of scanning the entire edge type. Transforms:
   * <pre>SELECT FROM EdgeType WHERE @out = #X:Y AND ...</pre>
   * into a plan that fetches edges directly from the vertex's edge list.
   *
   * @return true if the optimization was applied
   */
  private boolean handleEdgeTypeWithVertexRidFilter(final SelectExecutionPlan plan, final DocumentType docType,
      final QueryPlanningInfo info, final CommandContext context) {
    if (!(docType instanceof EdgeType))
      return false;

    if (info.flattenedWhereClause == null || info.flattenedWhereClause.size() != 1)
      return false; // only handle simple AND conditions (single flattened block, no OR)

    // A remaining (non-@out/@in) condition that references a per-record LET variable can't be
    // evaluated here: LET is computed after the fetch step, in handleLet(), which runs after this
    // method (called from handleFetchFromTarget). Chaining it into a FilterStep on the fetch-side
    // plan would evaluate it before LET populates the variable, silently dropping every row. Defer
    // to the normal scan path, which applies WHERE only after LET. See issue #5856.
    if (info.perRecordLetClause != null && info.whereClause != null && !variableNamesIn(info.whereClause.toString()).isEmpty())
      return false;

    final AndBlock andBlock = info.flattenedWhereClause.getFirst();
    final String edgeTypeName = docType.getName();

    // Look for @out = <RID> or @in = <RID> in the WHERE conditions
    for (int i = 0; i < andBlock.getSubBlocks().size(); i++) {
      final BooleanExpression expr = andBlock.getSubBlocks().get(i);
      if (!(expr instanceof BinaryCondition bc))
        continue;
      if (!(bc.getOperator() instanceof EqualsCompareOperator))
        continue;

      // Check if left side is @out or @in, or a bare out / in that reads the same endpoint (issue #10807)
      final String attrName = extractEndpointName(bc.getLeft(), context);
      if (attrName == null)
        continue;

      final boolean isOut = Property.OUT_PROPERTY.equalsIgnoreCase(attrName);
      final boolean isIn = Property.IN_PROPERTY.equalsIgnoreCase(attrName);
      if (!isOut && !isIn)
        continue;

      // Check if right side is a RID literal
      final RID vertexRid = extractRidValue(bc.getRight(), context);
      if (vertexRid == null || !isAnsweredByTheAdjacencyWalk(docType, vertexRid, isIn, context))
        continue;

      // Found the pattern! Create vertex-centric edge fetch step
      final Vertex.DIRECTION direction = isOut ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN;
      plan.chain(new FetchEdgesFromVertexStep(vertexRid, direction, edgeTypeName, context));

      // Remove the @out/@in condition from WHERE (it's now handled by the fetch step)
      // and keep remaining conditions as a filter
      final List<BooleanExpression> remaining = new ArrayList<>(andBlock.getSubBlocks());
      remaining.remove(i);
      if (!remaining.isEmpty()) {
        final AndBlock remainingBlock = new AndBlock();
        remainingBlock.getSubBlocks().addAll(remaining);
        final WhereClause remainingWhere = new WhereClause();
        remainingWhere.setBaseExpression(remainingBlock);
        plan.chain(new FilterStep(remainingWhere, context));
      }

      // Mark WHERE as consumed
      info.whereClause = null;
      info.flattenedWhereClause = null;
      return true;
    }

    return false;
  }

  /**
   * Whether walking the adjacency of {@code vertexRid} answers what the scan of {@code edgeType} answers (issue #10807). The walk
   * loads the vertex, so the scan stays for a RID whose bucket holds no vertex type (no edge can name it, and the scan says so
   * instead of failing to load it) and for a user who may read the edges but not that vertex. It also stays for a user who may not
   * read every type of the edge hierarchy: the scan applies that grant, while a lightweight edge comes off the vertex with no edge
   * record to check it on. An incoming walk reads the incoming lists, which a unidirectional edge type, or any of its subtypes, does
   * not keep.
   */
  private static boolean isAnsweredByTheAdjacencyWalk(final DocumentType edgeType, final RID vertexRid, final boolean incoming,
      final CommandContext context) {
    final DatabaseInternal database = context.getDatabase();
    if (!(database.getSchema().getTypeByBucketId(vertexRid.getBucketId()) instanceof VertexType))
      return false;
    if (incoming && !keepsIncomingLists(edgeType))
      return false;
    return SecurityHelper.canAccessFile(database, vertexRid.getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD)
        && canReadTypeHierarchy(database, edgeType);
  }

  private static boolean canReadTypeHierarchy(final DatabaseInternal database, final DocumentType type) {
    if (!canReadType(database, type))
      return false;
    // each type below once, whatever the number of paths that lead down to it
    return !TypeHierarchy.anySubType(type, subType -> !canReadType(database, subType));
  }

  private static boolean canReadType(final DatabaseInternal database, final DocumentType type) {
    final List<Integer> bucketIds = type.getBucketIds(false);
    if (bucketIds.isEmpty()) {
      // A type with no bucket of its own is granted by name
      try {
        database.checkPermissionsOnType(type.getName(), SecurityDatabaseUser.ACCESS.READ_RECORD);
      } catch (final SecurityException e) {
        return false;
      }
    } else
      for (final Integer bucketId : bucketIds)
        if (!SecurityHelper.canAccessFile(database, bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
          return false;
    return true;
  }

  private static boolean keepsIncomingLists(final DocumentType type) {
    if (type instanceof EdgeType edgeType && !edgeType.isBidirectional())
      return false;
    // each type below once, whatever the number of paths that lead down to it
    return !TypeHierarchy.anySubType(type, subType -> subType instanceof EdgeType edgeType && !edgeType.isBidirectional());
  }

  /**
   * The record attribute {@code expr} reads ({@code @out}, {@code @in}, ...), or {@code @out} / {@code @in} for a bare {@code out}
   * / {@code in} that reads the same endpoint, or null. Since #10684 a bare {@code out} / {@code in} on an edge with no property of
   * that name is its endpoint, and that holds for every edge of the database while the dictionary does not know the name (issue
   * #10807): a property name reaches a record, and a declared property is created, only through the dictionary, so a name it does
   * not hold is stored by no record and declared by no type. Asked at planning time, which is exact because a plan holding a
   * {@link FetchEdgesFromVertexStep} is never cached: every execution plans again and sees a name a write has added since. Once a
   * record or a type uses the name the scan stays, whose per-record fallback lets a stored property win.
   */
  private static String extractEndpointName(final Expression expr, final CommandContext context) {
    final String attribute = extractRecordAttribute(expr);
    if (attribute != null)
      return attribute;
    if (expr == null || !(expr.getMathExpression() instanceof BaseExpression base) || base.identifier == null
        || base.identifier.suffix == null || base.modifier != null)
      return null;
    final String name = expr.toString().trim();
    if (!"out".equals(name) && !"in".equals(name))
      return null;
    return context.getDatabase().getSchema().getDictionary().getIdByName(name, false) < 0 ? "@" + name : null;
  }

  /**
   * Extracts the record attribute name (@out, @in, @rid, etc.) from an expression, or null if it's not a record attribute.
   */
  private static String extractRecordAttribute(final Expression expr) {
    if (expr == null || expr.getMathExpression() == null)
      return null;
    if (!(expr.getMathExpression() instanceof BaseExpression base))
      return null;
    if (base.identifier == null || base.identifier.suffix == null)
      return null;
    // Check if the expression string starts with @ (record attribute like @out, @in, @rid)
    final String exprStr = expr.toString().trim();
    if (exprStr.startsWith("@"))
      return exprStr;
    return null;
  }

  /**
   * RID-address optimization: rewrites {@code WHERE @rid = <RID>} or {@code WHERE @rid IN [<RID list>]}
   * on a type target into a direct {@link FetchFromRidsStep} instead of a full type scan with a
   * per-record filter. The address-based fetch is O(k) in the number of RIDs, while the scan it
   * replaces is O(n) in the size of the type. Only applies to a single AND-block (no OR at the top
   * level, mirroring {@link #handleEdgeTypeWithVertexRidFilter}) so every surviving branch of the
   * WHERE clause is guaranteed to still require these RIDs. See issue #5824.
   *
   * @return true if the optimization was applied
   */
  private boolean handleTypeWithRidFilter(final SelectExecutionPlan plan, final Identifier identifier, final DocumentType docType,
      final QueryPlanningInfo info, final CommandContext context) {
    if (info.flattenedWhereClause == null || info.flattenedWhereClause.size() != 1)
      return false; // OR at the top level: other branches may match records outside this RID set

    final boolean hasPerRecordLet =
        info.perRecordLetClause != null && info.perRecordLetClause.getItems() != null && !info.perRecordLetClause.getItems()
            .isEmpty();

    final AndBlock andBlock = info.flattenedWhereClause.getFirst();

    for (int i = 0; i < andBlock.getSubBlocks().size(); i++) {
      final BooleanExpression expr = andBlock.getSubBlocks().get(i);

      // `@rid IN $var` - which is also what `@rid IN (SELECT ...)` becomes once extractSubQueries() has lifted the
      // sub-query into a LET under a generated alias. A variable that is still unset at plan time cannot be decided
      // by extractRidEqualityOrInList() (it would read the null as "IN nothing" and answer the whole query empty for
      // every execution - issue #7054); it is usable only when something is guaranteed to populate it before the
      // fetch step pulls, which is what a GLOBAL let does - handleGlobalLet() chains ahead of the fetch, handleLet()
      // after it.
      final String ridVariable = ridInVariableName(expr);

      // A variable a PER-RECORD let owns is recomputed for every row by handleLet(), which runs after the fetch. Any
      // value the context happens to carry for that name right now - an outer script LET of the same name, say - is
      // about to be shadowed, so resolving RIDs from it would fetch the wrong records rather than merely fewer. This
      // has to be checked before the "already resolved at plan time" branch below, which would otherwise accept it.
      if (ridVariable != null && isPerRecordLetVariable(ridVariable, info))
        continue;

      final boolean unresolvedAtPlanTime = ridVariable != null && context.getVariable(ridVariable) == null;
      if (unresolvedAtPlanTime ? !isGlobalLetVariable(ridVariable, info) : extractRidEqualityOrInList(expr, context) == null)
        continue; // not one of the @rid = <RID> / @rid IN [<RID list>] / @rid IN $globalLetVar shapes

      // A condition OTHER than the one matched above that references a per-record LET variable can't be evaluated
      // here: that LET is computed after the fetch step, in handleLet(), which runs after this method. Chaining such
      // a condition into a FilterStep on the fetch-side plan would evaluate it before LET populates the variable.
      // Defer to the normal scan path, which applies WHERE only after LET. The matched condition itself is exempt:
      // any variable IT reads has just been established to be a global one, computed ahead of the fetch.
      if (hasPerRecordLet && referencesAVariableOutside(andBlock, i))
        return false;

      // Known tradeoff: this shape check runs against THIS build's bound value, and its true/false
      // outcome (not the resolved RIDs themselves, which are re-resolved per execution below) is
      // what the cached plan commits to. An atypical first bind that fails to resolve here (e.g. a
      // null @rid, or one bad element in an IN-list) permanently locks that statement text into the
      // scan fallback until the next cache invalidation, even though later executions bind good
      // RIDs. Not a correctness issue - the scan still evaluates the condition correctly - just a
      // missed optimization for that call pattern.

      // Deliberately do NOT bake the RID(s) resolved above into the fetch step: this build may run
      // once per statement text and get reused later, with different bound parameters, straight from
      // db.getExecutionPlanCache() (see ExecutionPlanCache.get()'s InternalExecutionPlan.copy(context)).
      // FetchFromRidsStep(BooleanExpression, CommandContext) re-resolves ridCondition lazily against
      // each execution's own live context instead, keeping this whole plan cacheable. That includes
      // whatever this particular build's RIDs resolved to being empty (e.g. a null-bound parameter):
      // baking THAT into a cached plan would be just as wrong for a later, differently-bound
      // execution - see EmptyStep.canBeCached()'s "DON'T TOUCH" comment for exactly this hazard, and
      // issue #5855.
      plan.chain(new FetchFromRidsStep(expr, context));
      plan.chain(new FilterByTypeStep(identifier, docType, context));

      final List<BooleanExpression> remaining = new ArrayList<>(andBlock.getSubBlocks());
      // The literal/parameter shapes resolve to exactly the RIDs the condition accepts, so the fetch step fully
      // replaces them. A variable does not: it can hold projected sub-query rows, which
      // resolveRidEqualityOrInListAtRuntime() deliberately widens into every RID they could possibly carry, so the
      // condition has to stay as a residual filter to narrow that over-approximation back to what a plain scan
      // would have answered. Kept for EVERY variable right-hand side, resolvable at plan time or not, so that the
      // filter is present exactly whenever the runtime resolution widens.
      if (ridVariable == null)
        remaining.remove(i);
      if (!remaining.isEmpty()) {
        final AndBlock remainingBlock = new AndBlock();
        remainingBlock.getSubBlocks().addAll(remaining);
        final WhereClause remainingWhere = new WhereClause();
        remainingWhere.setBaseExpression(remainingBlock);
        plan.chain(new FilterStep(remainingWhere, context));
      }

      info.whereClause = null;
      info.flattenedWhereClause = null;
      return true;
    }

    return false;
  }

  /** Whether any sub-block of {@code andBlock} other than the one at {@code skipIndex} mentions a variable. */
  private static boolean referencesAVariableOutside(final AndBlock andBlock, final int skipIndex) {
    for (int i = 0; i < andBlock.getSubBlocks().size(); i++)
      if (i != skipIndex && !variableNamesIn(andBlock.getSubBlocks().get(i).toString()).isEmpty())
        return true;

    return false;
  }

  /**
   * The variable a {@code @rid IN $var} condition reads, or {@code null} when {@code expr} is any other shape.
   * {@code @rid IN (SELECT ...)} lands here too: {@link #extractSubQueries} has by then replaced the statement with
   * a {@link SubQueryCollector}-generated alias naming the LET that computes it.
   */
  private static String ridInVariableName(final BooleanExpression expr) {
    if (!(expr instanceof InCondition in) || in.not || !RID_PROPERTY.equalsIgnoreCase(in.getLeft().toString()))
      return null;
    return variableName(in.getRightMathExpression());
  }

  /**
   * The variable name behind a bare identifier expression - a user {@code $var} or a
   * {@link SubQueryCollector}-generated sub-query alias, the two names {@code SuffixIdentifier.execute()} resolves
   * against the command context - or {@code null} when {@code expr} is anything else (a field, a literal).
   */
  private static String variableName(final MathExpression expr) {
    if (!(expr instanceof BaseExpression base) || base.getIdentifier() == null)
      return null;
    final SuffixIdentifier suffix = base.getIdentifier().getSuffix();
    if (suffix == null || suffix.identifier == null)
      return null;
    final String name = suffix.identifier.getStringValue();
    return name.startsWith("$") || SubQueryCollector.isGeneratedAlias(name) ? name : null;
  }

  /**
   * Whether {@code variable} is computed by a GLOBAL let, the only kind {@link FetchFromRidsStep} can read: those
   * steps are chained ahead of the fetch by {@link #handleGlobalLet}. A sub-query that refers to the outer record
   * ({@code Statement.refersToParent()}) is lifted into the per-record LET clause instead, which
   * {@link #handleLet} chains AFTER the fetch - its alias is still unset when the fetch pulls, so that shape has to
   * keep the ordinary scan.
   */
  private static boolean isGlobalLetVariable(final String variable, final QueryPlanningInfo info) {
    return declaresVariable(info.globalLetClause, variable);
  }

  /** Whether {@code variable} is (re)computed per row by {@link #handleLet}, which is chained after the fetch step. */
  private static boolean isPerRecordLetVariable(final String variable, final QueryPlanningInfo info) {
    return declaresVariable(info.perRecordLetClause, variable);
  }

  private static boolean declaresVariable(final LetClause letClause, final String variable) {
    if (letClause == null || letClause.getItems() == null)
      return false;

    for (final LetItem item : letClause.getItems())
      if (item.getVarName() != null && variable.equals(item.getVarName().getStringValue()))
        return true;

    return false;
  }

  /**
   * Build-time-only: recognizes {@code @rid = <RID>} and {@code @rid IN [<RID list>]} (also
   * {@code IN (<RID list>)} and {@code IN <bind parameter>}) and resolves the RID(s) against
   * {@code context}, purely to decide whether {@code expr} is one of these shapes at all. Returns
   * {@code null} if {@code expr} isn't one of these shapes, or if ANY element can't be resolved to a
   * RID given this particular build's {@code context} (e.g. a per-record field, or one bad element
   * mixed into an otherwise-valid list) - the caller ({@link #handleTypeWithRidFilter}) then falls
   * back to a normal scan, which evaluates the {@code IN}/{@code =} condition itself and handles a
   * partially-resolvable list correctly on its own. Returns an empty list if the condition can never
   * match any record (empty IN-list, or a bind parameter bound to null). {@code @rid NOT IN [...]}
   * is deliberately not handled here: excluding a RID set still requires scanning every other record
   * of the type, which this optimization cannot help with. Neither is {@code @rid IN $var} whose
   * variable is still unset at plan time - {@link #handleTypeWithRidFilter} decides that shape on
   * its own, see issue #7054.
   * <p>
   * Do NOT call this from {@link FetchFromRidsStep#syncPull} - once the plan has committed to a
   * {@code FetchFromRidsStep}, there is no scan fallback left, so "abort the whole list to null on
   * one bad element" is wrong there. Use {@link #resolveRidEqualityOrInListAtRuntime} instead.
   */
  static List<RID> extractRidEqualityOrInList(final BooleanExpression expr, final CommandContext context) {
    if (expr instanceof BinaryCondition bc && bc.getOperator() instanceof EqualsCompareOperator
        && RID_PROPERTY.equalsIgnoreCase(bc.getLeft().toString())) {
      final RID rid = extractRidValue(bc.getRight(), context);
      return rid == null ? null : List.of(rid);
    }

    if (!(expr instanceof InCondition in) || in.not || !RID_PROPERTY.equalsIgnoreCase(in.getLeft().toString()))
      return null;

    // A variable that is still unset - typically the LET alias a lifted sub-query leaves behind (see
    // extractSubQueries), computed only at execution time. Evaluating it now yields null, which the rawValue == null
    // branch below would read as "IN nothing" and answer with an empty result for every execution - issue #7054.
    // Whether that shape is usable anyway is decided by handleTypeWithRidFilter (it needs a global LET); here it is
    // simply "not a plan-time-resolvable RID list".
    final String variable = variableName(in.getRightMathExpression());
    if (variable != null && context.getVariable(variable) == null)
      return null;

    final Object rawValue;
    try {
      rawValue = resolveInRightHandRawValue(in, context);
    } catch (final Exception e) {
      return null; // not resolvable at plan time (e.g. references a per-record field)
    }
    if (rawValue == NOT_A_RESOLVABLE_RID_SHAPE)
      return null; // subquery on the right: not a plan-time-resolvable RID list
    if (rawValue == null)
      return List.of(); // WHERE @rid IN <null> matches nothing

    // A scan evaluates the IN-list as a per-record membership test, so a duplicate RID in the
    // list must not multiply the matching record into duplicate rows: dedupe with a Set.
    final Set<RID> rids = new LinkedHashSet<>();
    if (rawValue instanceof Iterable<?> iterable) {
      for (final Object item : iterable) {
        final RID rid = toRid(item, context);
        if (rid == null)
          return null;
        rids.add(rid);
      }
    } else {
      final RID rid = toRid(rawValue, context);
      if (rid == null)
        return null;
      rids.add(rid);
    }
    return new ArrayList<>(rids);
  }

  /** Sentinel returned by {@link #resolveInRightHandRawValue} for an {@code IN} shape this optimization can't handle at all (a subquery). */
  private static final Object NOT_A_RESOLVABLE_RID_SHAPE = new Object();

  /**
   * Shared by {@link #extractRidEqualityOrInList} and {@link #resolveRidEqualityOrInListAtRuntime}:
   * turns the right-hand side of an {@code @rid IN <right>} condition into the raw bound value,
   * before it's walked into individual {@link RID}s. Evaluating
   * {@code in.getRightMathExpression()} can throw (e.g. it references a per-record field, which is
   * meaningless outside a scan) - deliberately left uncaught here so each caller can apply its own
   * policy: the build-time caller treats it as "not resolvable at plan time" (falls back to a scan),
   * the runtime caller lets it propagate as a genuine execution error.
   */
  private static Object resolveInRightHandRawValue(final InCondition in, final CommandContext context) {
    final Object value;
    if (in.getRightMathExpression() != null)
      value = in.getRightMathExpression().execute((Result) null, context);
    else if (in.getRightParam() != null)
      value = in.getRightParam().getValue(context.getInputParameters());
    else
      return NOT_A_RESOLVABLE_RID_SHAPE;
    // a Java array bound to the placeholder ('@rid IN ?' with a RID[]) is the list of its elements, as a scan reads it: taken for
    // one RID it resolved to none and the fetch answered no row (issue #10721)
    return MultiValue.isSequenceArray(value) ? MultiValue.getMultiValueIterable(value) : value;
  }

  /**
   * Runtime counterpart of {@link #extractRidEqualityOrInList}, called from
   * {@link FetchFromRidsStep#syncPull} on every pull of a {@code FetchFromRidsStep} built from a
   * {@code @rid = ?} / {@code @rid IN ?} condition, re-resolving against that execution's own live
   * {@code context} so the step - and the whole plan - stays safe to reuse from
   * {@code db.getExecutionPlanCache()} with different bound parameters (issue #5855).
   * <p>
   * Unlike the build-time method, there is no scan fallback left once a plan has committed to this
   * step, so an {@code IN}-list element that fails to resolve to a RID is skipped rather than
   * aborting the whole result to empty - mirroring what a normal per-record {@code IN} scan does
   * with a non-RID element (it simply never matches). An exception thrown while evaluating
   * {@code in.getRightMathExpression()} - the only right-hand shape that can throw here - is a
   * genuine execution-time error at this point (not "unknowable at plan time" the way it is in the
   * build-time method) and is left to propagate. {@link #extractRidValue}, used for the equality
   * operand and each list-literal item, still fails safe to "no match" on any exception in both
   * this method and the build-time one - unchanged from before this split.
   */
  static List<RID> resolveRidEqualityOrInListAtRuntime(final BooleanExpression expr, final CommandContext context) {
    if (expr instanceof BinaryCondition bc && bc.getOperator() instanceof EqualsCompareOperator
        && RID_PROPERTY.equalsIgnoreCase(bc.getLeft().toString())) {
      final RID rid = extractRidValue(bc.getRight(), context);
      return rid == null ? List.of() : List.of(rid);
    }

    if (!(expr instanceof InCondition in) || in.not || !RID_PROPERTY.equalsIgnoreCase(in.getLeft().toString()))
      return List.of();

    final Object rawValue = resolveInRightHandRawValue(in, context);
    if (rawValue == NOT_A_RESOLVABLE_RID_SHAPE || rawValue == null)
      return List.of(); // subquery on the right, or WHERE @rid IN <null>: matches nothing

    // A variable can hold projected sub-query rows rather than bare RIDs, and a row can carry the RID under any
    // projection name (SELECT @rid ..., SELECT link_property ...), inside a collection, or not at all. Widen those
    // rows into every RID they could possibly match: handleTypeWithRidFilter keeps the IN condition as a residual
    // filter for every variable right-hand side, so an over-approximation here still answers exactly what a plain
    // scan would.
    final boolean widen = variableName(in.getRightMathExpression()) != null;

    // Same dedup rationale as extractRidEqualityOrInList; unresolvable elements are skipped instead
    // of aborting the whole list, matching how a normal IN scan treats a non-RID element (no match
    // for that element, not a failure of the whole condition).
    final Set<RID> rids = new LinkedHashSet<>();
    if (rawValue instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        collectRids(item, widen, context, rids);
    } else
      collectRids(rawValue, widen, context, rids);

    return new ArrayList<>(rids);
  }

  /**
   * Adds the RID(s) that one element of an {@code @rid IN <list>} right-hand side can stand for to {@code rids}.
   * With {@code widen} off this is exactly {@link #toRid} - at most one RID per element. With it on (the lifted
   * sub-query shape) a {@link Result} that is not itself a record also contributes every RID reachable through its
   * properties, one level of collection included, because the projection name that carries the RID is not known
   * here and picking one would silently drop the others.
   */
  private static void collectRids(final Object value, final boolean widen, final CommandContext context, final Set<RID> rids) {
    final RID direct = toRid(value, context);
    if (direct != null) {
      rids.add(direct);
      return;
    }

    if (!widen || !(value instanceof Result result) || result.isElement())
      return;

    for (final String propertyName : result.getPropertyNames()) {
      final Object property = result.getProperty(propertyName);
      if (MultiValue.isMultiValue(property)) {
        for (final Object item : MultiValue.getMultiValueIterable(property, false)) {
          final RID rid = toRid(item, context);
          if (rid != null)
            rids.add(rid);
        }
      } else {
        final RID rid = toRid(property, context);
        if (rid != null)
          rids.add(rid);
      }
    }
  }

  private static RID toRid(final Object value, final CommandContext context) {
    if (value instanceof RID rid)
      return rid;
    if (value instanceof Identifiable identifiable)
      return identifiable.getIdentity();
    if (value instanceof Result result && result.getIdentity().isPresent())
      return result.getIdentity().get();
    if (value instanceof String s && RID.is(s))
      return context.getDatabase().newRID(s);
    return null;
  }

  /**
   * Partition-aware bucket pruning entry point. Inspects the type's bucket selection strategy and
   * the WHERE clause; if every {@code AndBlock} in the flattened where binds every partition
   * property to a literal, computes the corresponding bucket name(s) via the strategy's hash and
   * returns a narrowed {@code filterClusters} set. Skipped (returns the original set unchanged)
   * when:
   * <ul>
   *   <li>the type does not use {@link PartitionedBucketSelectionStrategy};</li>
   *   <li>the type's {@code needsRepartition} flag is set (a schema mutation has invalidated the
   *       partition mapping; a throttled WARNING is emitted on this path so operators see the
   *       lost optimisation);</li>
   *   <li>the WHERE clause has no flattened blocks, or any block leaves a partition property
   *       unbound (we can't safely prune without knowing every partition coordinate).</li>
   * </ul>
   * The returned set is intersected with the caller-supplied {@code filterClusters} so explicit
   * cluster filters in the SQL (e.g., {@code SELECT FROM Doc IN BUCKET 'doc_3'}) are honoured.
   */
  private Set<String> derivePartitionPrunedClusters(final DocumentType docType, final Set<String> filterClusters,
      final QueryPlanningInfo info, final CommandContext context) {
    final BucketSelectionStrategy strategy = docType.getBucketSelectionStrategy();
    if (!(strategy instanceof PartitionedBucketSelectionStrategy partitioned))
      return filterClusters;

    if (docType instanceof LocalDocumentType ldt && ldt.isNeedsRepartition()) {
      // Mapping is stale; nudge the operator and bail out of the optimisation.
      ldt.warnIfNeedsRepartition();
      return filterClusters;
    }

    if (info.flattenedWhereClause == null || info.flattenedWhereClause.isEmpty())
      return filterClusters;

    final List<String> partitionProps = partitioned.getProperties();
    if (partitionProps == null || partitionProps.isEmpty())
      return filterClusters;

    // O(1) property -> position lookup. With composite partition keys (e.g.
    // {@code partitioned(orgId, region)}), a {@code List.indexOf} inside the inner predicate
    // loop would be O(n) per condition. Building a small map once amortises the cost.
    final Map<String, Integer> partitionPropPositions = new HashMap<>(partitionProps.size());
    for (int i = 0; i < partitionProps.size(); i++)
      partitionPropPositions.put(partitionProps.get(i), i);

    // Cache the bucket list once for the whole derivation, so the per AndBlock loop below does
    // not call getBuckets(false) once per block on the planner hot path. The planner holds no
    // schema lock: the list is a copy-on-write snapshot published through a volatile field
    // (issue #7033), so this read sees a complete list - the one current at this instant - and
    // the whole derivation works on that same snapshot rather than on whatever a concurrent
    // ALTER TYPE ... BUCKET publishes halfway through.
    // FQN is intentional: the file's top-level {@code Bucket} import refers to the SQL parser
    // AST node, not the engine type returned here. Using {@code var} would silently rebind to
    // the wrong type if a future edit added an {@code import com.arcadedb.engine.Bucket}.
    final List<com.arcadedb.engine.Bucket> typeBuckets = docType.getBuckets(false);

    // Each AndBlock must fully bind every partition property; otherwise pruning is unsafe and we
    // fall back to the caller's filterClusters. The union of bucket names across blocks is the
    // pruned set the OR-disjuncts collectively need to cover.
    final Set<String> derivedBuckets = new HashSet<>();
    // the same buckets by file id, which a concurrent rename of the type cannot change (issue #12758)
    final IntHashSet derivedBucketIds = new IntHashSet();
    // A plan depends on the values of its parameters when a parameter sits in a block that binds every partition coordinate:
    // pruning then happens or not, and to which bucket, by the value bound (a null prunes nothing, another value prunes to
    // its own bucket). A block that leaves a coordinate open never prunes, whatever is bound, so its plan can be cached.
    boolean prunedOnParameter = false;
    for (final AndBlock andBlock : info.flattenedWhereClause) {
      final Object[] keyValues = new Object[partitionProps.size()];
      final boolean[] bound = new boolean[partitionProps.size()];
      final boolean[] written = new boolean[partitionProps.size()];
      int boundCount = 0;
      int writtenCount = 0;
      boolean parameterInBlock = false;

      for (final BooleanExpression expr : andBlock.getSubBlocks()) {
        if (!(expr instanceof BinaryCondition bc) || !(bc.getOperator() instanceof EqualsCompareOperator))
          continue;

        // Either side may carry the property reference; the literal sits on the other side.
        String propName = extractBaseIdentifierName(bc.getLeft());
        Expression literalSide = bc.getRight();
        if (propName == null) {
          propName = extractBaseIdentifierName(bc.getRight());
          literalSide = bc.getLeft();
        }
        if (propName == null)
          continue;

        final Integer idxBoxed = partitionPropPositions.get(propName);
        if (idxBoxed == null)
          continue;
        final int idx = idxBoxed;

        // Only a literal or a parameter is bound here, not everything Expression.isEarlyCalculated() would
        // admit. The bucket derived below is baked into the plan, so the value it comes from must be free to
        // compute and fixed for the life of that plan. A literal is both. A parameter is free to compute but
        // not fixed - a cached plan would reuse the first execution's bucket id for every later binding - so a
        // plan pruned on a parameter is marked as depending on its parameters and never cached. It is pruned
        // all the same because the pruning is not only an optimization: vector.neighbors() and its sparse twin
        // restrict their own search to the pruned buckets, so a parameter that did not prune answered
        // differently from the literal it stands for - which is also what a literal the statement cache
        // extracted into a parameter would have done (issue #8307). A function call is neither - it would be
        // invoked at plan time, once more than the query asked for, and a non-deterministic one would fix a
        // bucket that its per-row value no longer agrees with. That the plan is not cached today when the
        // WHERE holds a function is an accident of FunctionCall.isCacheable() being true only for traversals;
        // pruning no longer leans on it. See issue #6179.
        if (literalSide == null)
          continue;
        final boolean parameter = isBareInputParameter(literalSide);
        if (!parameter && !literalSide.isLiteral())
          continue;
        parameterInBlock |= parameter;
        if (!written[idx]) {
          written[idx] = true;
          writtenCount++;
        }

        if (!bound[idx]) {
          final Object literalValue;
          try {
            literalValue = literalSide.execute((Result) null, context);
          } catch (final Exception e) {
            // Literal evaluation can fail at plan time for parameter-bound expressions that
            // depend on context state we don't have here. Treat as "can't bind" and bail.
            continue;
          }
          // A null literal at plan time also means "can't determine the bucket" - the strategy's
          // hash treats null specially (skipped from the running sum), so a missing value would
          // collapse every null-keyed query onto bucket 0 and silently drop records that live
          // anywhere else. Skip pruning for this AndBlock instead.
          if (literalValue == null)
            continue;
          keyValues[idx] = literalValue;
          bound[idx] = true;
          boundCount++;
        }
      }

      // a block that writes every coordinate but cannot prune with these values prunes with others: not cacheable
      final boolean valueDecides = parameterInBlock && writtenCount == partitionProps.size();
      if (boundCount != partitionProps.size()) {
        if (valueDecides)
          planDependsOnInputParameters = true;
        return filterClusters;  // Block left a partition coordinate open; cannot prune.
      }

      // keyValues was filled in partitionProps order right above, so the strategy's own check is satisfied.
      final int bucketIndex = partitioned.getBucketIdByKeys(partitionProps, keyValues, false);
      if (bucketIndex < 0 || bucketIndex >= typeBuckets.size()) {
        if (valueDecides)
          planDependsOnInputParameters = true;
        return filterClusters;  // Strategy returned an out-of-range index; abort defensively.
      }
      derivedBuckets.add(typeBuckets.get(bucketIndex).getName());
      derivedBucketIds.add(typeBuckets.get(bucketIndex).getFileId());
      if (!docType.getSubTypes().isEmpty())
        addSubTypeBuckets(docType, partitionProps, keyValues, derivedBuckets, derivedBucketIds, new HashSet<>());
      prunedOnParameter |= parameterInBlock;
    }

    // the buckets hold for this execution's bindings only
    if (prunedOnParameter)
      planDependsOnInputParameters = true;

    // No partition prune was derivable (no AndBlock fully bound the partition properties); fall
    // back to the caller's filterClusters. The hint-stashing block below is skipped intentionally:
    // with no pruning, downstream consumers (vector.neighbors etc.) must keep their full per-type
    // bucket allow-list, which the absence of the context variables already gives them.
    if (derivedBuckets.isEmpty())
      return filterClusters;

    final Set<String> result;
    if (filterClusters instanceof BucketIdSet byId) {
      // the buckets of the type target, a superset of the ones derived from its own buckets: kept by id (issue #12758)
      result = byId.filter(derivedBucketIds::contains);
    } else if (filterClusters == null || filterClusters.contains("*")) {
      result = derivedBuckets;
    } else {
      final Set<String> intersected = new HashSet<>(derivedBuckets);
      intersected.retainAll(filterClusters);
      // If the intersection is empty the user's explicit cluster filter is incompatible with the
      // partition-derived set - the query should return nothing. The downstream fetch step's
      // filtering already handles this (no buckets pass), so returning the empty set is correct.
      // Log at FINE so an operator chasing a "query mysteriously returns zero rows" report can grep
      // for the type name and see that pruning + an explicit cluster filter intersected to empty.
      if (intersected.isEmpty())
        LogManager.instance().log(SelectExecutionPlanner.class, Level.FINE,
            """
            Partition pruning on type '%s' intersected to an empty set: derived buckets %s do not \
            overlap the explicit cluster filter %s. Query will return zero rows.""",
            null, docType.getName(), derivedBuckets, filterClusters);
      result = intersected;
    }

    // Stash the pruned bucket *file ids* on the context so consumers that do their own per-bucket
    // fan-out can apply the same narrowing as the SQL fetch path. Today this benefits
    // {@code vector.neighbors} / {@code vector.sparseNeighbors}: those functions enumerate per
    // bucket vector sub-indexes and would otherwise scan every bucket of the type even when the
    // outer query already pruned to a single bucket. Skipping unrelated bucket sub-indexes is a
    // direct cost win and also narrows results to records that match the partition predicate.
    // Skipped when the result set is empty (nothing to hint). When the pruned set happens to
    // equal the type's full bucket set (e.g. an OR across every tenant value), the hint is still
    // stashed and the function-side intersection is a no-op; not worth the extra type-bucket
    // lookup to detect.
    if (!result.isEmpty()) {
      final IntHashSet bucketFileIds = new IntHashSet(result.size());
      if (result instanceof BucketIdSet byId)
        for (final int bucketId : byId.idList())
          bucketFileIds.add(bucketId);
      else
        for (final String bucketName : result) {
          final com.arcadedb.engine.Bucket bucket = context.getDatabase().getSchema().getBucketByNameIfExists(bucketName);
          if (bucket != null)
            bucketFileIds.add(bucket.getFileId());
        }
      if (!bucketFileIds.isEmpty()) {
        context.setVariable(CommandContext.PARTITION_PRUNED_BUCKET_FILE_IDS_VAR, bucketFileIds);
        context.setVariable(CommandContext.PARTITION_PRUNED_TYPE_NAME_VAR, docType.getName());
      }
    }
    return result;
  }

  /**
   * A query on a type reads its sub types too, and the bucket the partition key hashes to is a bucket of THIS type only: the records
   * of a sub type sit in the sub type's own buckets, placed by the sub type's own strategy and bucket count. Pruning to the type's
   * bucket alone made {@code SELECT FROM Parent WHERE key = 'a'} miss every record of a sub type. Each sub type, at any depth,
   * contributes the bucket its own strategy derives for the key, or all of its buckets when it cannot prune (the same rule
   * {@code TypeIndex#getIndexesByKeys} applies to the index sub-indexes). A sub type whose partition mapping is stale, or that has
   * no bucket, answers -1 there, so all of its buckets are read, as the type itself is when its own mapping is stale.
   * {@code visited} keeps a sub type reached by two paths of a multiple inheritance from being derived twice. The buckets are
   * collected by name and by file id: the ids are what a statement on the type, whose buckets are held by id, is narrowed with, so
   * a rename of the type cannot take a bucket out of the narrowing (issue #12758).
   */
  private static void addSubTypeBuckets(final DocumentType docType, final List<String> partitionProps, final Object[] keyValues,
      final Set<String> derivedBuckets, final IntHashSet derivedBucketIds, final Set<DocumentType> visited) {
    for (final DocumentType subType : docType.getSubTypes()) {
      if (!visited.add(subType))
        continue;
      // FQN on purpose: the file's Bucket import is the SQL parser AST node, see derivePartitionPrunedClusters
      final List<com.arcadedb.engine.Bucket> subBuckets = subType.getBuckets(false);
      final int subBucketIndex = subType.getBucketIndexByKeys(partitionProps, keyValues, false);
      if (subBucketIndex > -1 && subBucketIndex < subBuckets.size()) {
        final com.arcadedb.engine.Bucket subBucket = subBuckets.get(subBucketIndex);
        derivedBuckets.add(subBucket.getName());
        derivedBucketIds.add(subBucket.getFileId());
      } else
        for (final com.arcadedb.engine.Bucket subBucket : subBuckets) {
          derivedBuckets.add(subBucket.getName());
          derivedBucketIds.add(subBucket.getFileId());
        }
      addSubTypeBuckets(subType, partitionProps, keyValues, derivedBuckets, derivedBucketIds, visited);
    }
  }

  /**
   * Returns the property name when {@code expr} is a plain unqualified base identifier
   * (e.g. {@code tenant_id}), {@code null} otherwise. Walks the AST directly rather than
   * delegating to {@link Expression#getDefaultAlias()} - {@code getDefaultAlias} is a
   * projection-aliasing helper that synthesises an Identifier from {@code toString()} for
   * non-base shapes, which would mask future semantic drift behind a name string.
   * <p>
   * Qualified references like {@code doc.tenant_id} carry a {@code modifier} chain on the
   * BaseExpression and are rejected outright; the partition-pruning rule treats them as
   * unprunable rather than guessing whether the modifier resolves to the partition property.
   */
  private static String extractBaseIdentifierName(final Expression expr) {
    if (expr == null)
      return null;
    if (!(expr.getMathExpression() instanceof BaseExpression base))
      return null;
    // Modifier chain present (e.g. {@code doc.tenant_id}, {@code values[0]}): not a plain
    // property reference, refuse to prune rather than guess. Log at FINE so operators tracing
    // a missing-pruning report can see exactly why the rule bailed without any noise at INFO.
    if (base.modifier != null) {
      LogManager.instance().log(SelectExecutionPlanner.class, Level.FINE,
          "Partition pruning skipped: predicate uses qualified/modifier reference '%s', not a plain partition-property identifier",
          null, expr);
      return null;
    }
    final BaseIdentifier baseIdentifier = base.identifier;
    if (baseIdentifier == null)
      return null;
    final SuffixIdentifier suffix = baseIdentifier.getSuffix();
    if (suffix == null || suffix.identifier == null)
      return null;
    return suffix.identifier.getStringValue();
  }

  /**
   * Extracts a RID value from an expression (literal RID or string that can be parsed as RID).
   */
  private static RID extractRidValue(final Expression expr, final CommandContext context) {
    if (expr == null)
      return null;
    try {
      // RID node: the literal #X:Y, or the expression form {"@rid": <expr>}, which needs THIS context for its
      // database and its parameters (issue #9802). Like the branch below, a RID that cannot be resolved at plan time
      // costs the optimization and nothing else
      if (expr.getRid() != null)
        return expr.getRid().toRecordId((Result) null, context);

      // Evaluate the expression (handles string parameters like "#215:45086720")
      final Object value = expr.execute((Result) null, context);
      if (value instanceof RID rid)
        return rid;
      if (value instanceof String s && s.startsWith("#"))
        return context.getDatabase().newRID(s);
    } catch (final Exception e) {
      // Cannot evaluate at plan time
    }
    return null;
  }

  /**
   * Scan range of a flattened (DNF) WHERE: the UNION of the ranges of its AND blocks (issue #8916). Inside a block the
   * time predicates are AND'ed, so they tighten the block's range; across blocks they are OR'ed, so the scan has to
   * cover every block's range, and a block with no bound on a side leaves the scan unbounded on that side. A block
   * whose own predicates contradict each other matches nothing and adds nothing to the union. When no block can match,
   * the answer is the empty range {@code [Long.MAX_VALUE, Long.MIN_VALUE]}.
   * The range is only a superset of the matching rows when there is more than one block: the residual filter, or
   * {@link #isTimeSeriesWhereFullyPushedDown}, is what keeps the answer exact.
   */
  private static long[] extractTimeRangeUnion(final List<AndBlock> flattenedWhere, final String timestampColumn,
      final CommandContext context) {
    if (flattenedWhere == null || flattenedWhere.isEmpty())
      return new long[] { Long.MIN_VALUE, Long.MAX_VALUE };

    long from = Long.MAX_VALUE;
    long to = Long.MIN_VALUE;
    boolean anyBlock = false;
    for (final AndBlock andBlock : flattenedWhere) {
      long blockFrom = Long.MIN_VALUE;
      long blockTo = Long.MAX_VALUE;
      boolean matchesNothing = false;
      for (final BooleanExpression expr : andBlock.getSubBlocks()) {
        final long[] range = extractTimeRange(expr, timestampColumn, context);
        if (range != null) {
          // A predicate that is empty by itself empties the block. Said here, and not left to the bounds below: Long.MIN_VALUE
          // and Long.MAX_VALUE on a side read as "no bound", so an empty range's own ends would not tighten anything (issue #10528)
          if (range[0] > range[1]) {
            matchesNothing = true;
            break;
          }
          // Tighten bounds: take the most restrictive range
          if (range[0] != Long.MIN_VALUE)
            blockFrom = Math.max(blockFrom, range[0]);
          if (range[1] != Long.MAX_VALUE)
            blockTo = Math.min(blockTo, range[1]);
        }
      }
      if (matchesNothing || blockFrom > blockTo)
        continue; // contradictory block: matches nothing
      anyBlock = true;
      from = Math.min(from, blockFrom);
      to = Math.max(to, blockTo);
    }
    return anyBlock ? new long[] { from, to } : emptyTimeRange();
  }

  /**
   * Extracts a time range from a BETWEEN or comparison expression on the timestamp column.
   * Returns [fromTs, toTs] or null if not a matching expression.
   * Supports: BETWEEN, >, >=, <, <=, = operators.
   */
  private static long[] extractTimeRange(final BooleanExpression expr, final String timestampColumn, final CommandContext context) {
    if (expr instanceof BetweenCondition between) {
      final String fieldName = between.getFirst() != null ? identifierText(between.getFirst()) : null;
      if (timestampColumn.equals(fieldName)) {
        // ts BETWEEN a AND b is ts >= a AND ts <= b, each side read as exactly as the comparison it stands for (issue #10560)
        final long[] lower = timeRangeOf(TimeComparison.GE, between.getSecond().execute((Identifiable) null, context));
        final long[] upper = timeRangeOf(TimeComparison.LE, between.getThird().execute((Identifiable) null, context));
        // #8152: a bound that is no timestamp declines the push-down, and the generic filter runs
        if (lower == null || upper == null)
          return null;
        if (isEmptyTimeRange(lower) || isEmptyTimeRange(upper) || lower[0] > upper[1])
          return emptyTimeRange();
        return new long[] { lower[0], upper[1] };
      }
    } else if (expr instanceof BinaryCondition binary) {
      // Check if one side is the timestamp column and the other is a value
      final String leftStr = binary.left != null ? identifierText(binary.left) : null;
      final String rightStr = binary.right != null ? identifierText(binary.right) : null;
      final boolean leftIsTs = timestampColumn.equals(leftStr);
      final boolean rightIsTs = timestampColumn.equals(rightStr);

      if (leftIsTs || rightIsTs) {
        final TimeComparison comparison = TimeComparison.of(binary.operator, leftIsTs);
        if (comparison == null)
          return null;
        final Expression valueExpr = leftIsTs ? binary.right : binary.left;
        return timeRangeOf(comparison, valueExpr.execute((Identifiable) null, context));
      }
    }
    return null;
  }

  /**
   * A comparison of the timestamp column with a bound, written as {@code ts <op> bound}: a comparison with the column on the right
   * is mirrored ({@code 5 > ts} is {@code ts < 5}).
   */
  private enum TimeComparison {
    LT, LE, GT, GE, EQ, NE;

    static TimeComparison of(final BinaryCompareOperator operator, final boolean timestampOnLeft) {
      if (operator instanceof GtOperator)
        return timestampOnLeft ? GT : LT;
      if (operator instanceof GeOperator)
        return timestampOnLeft ? GE : LE;
      if (operator instanceof LtOperator)
        return timestampOnLeft ? LT : GT;
      if (operator instanceof LeOperator)
        return timestampOnLeft ? LE : GE;
      if (operator instanceof EqualsCompareOperator)
        return EQ;
      if (operator instanceof NeOperator || operator instanceof NeqOperator)
        return NE;
      return null;
    }
  }

  /**
   * The range of timestamps {@code ts <comparison> bound} selects, EXACTLY: the timestamps are whole milliseconds, so the bound is
   * read as the decimal it is and not as the long it truncates to (issue #10560). {@code ts >= 2000.5} starts at 2001, {@code ts = 2000.5}
   * and {@code ts = 1e19} select nothing, {@code ts <= 1e19} and {@code ts <> 2000.5} select every sample, and a NaN is above every
   * sample like +Infinity. Answers {@code null} (the push-down is declined, and the WHERE judges the rows) for a bound that is no
   * timestamp, for the {@code Long.MIN_VALUE} that stands for "not a timestamp" (#8152) and for {@code <>} against a whole
   * millisecond, which is two ranges and not one.
   */
  private static long[] timeRangeOf(final TimeComparison comparison, final Object rawBound) {
    final Object bound = exactTimeBound(rawBound);
    if (bound == null)
      return null;

    if (bound instanceof Double special) {
      // NaN or an infinity, the only doubles exactTimeBound does not turn into a decimal. A NaN is above every number, as the
      // engine orders it everywhere (Double.compare), so it bounds the samples from above like +Infinity
      final boolean everySampleIsBelow = special.isNaN() || special > 0;
      return switch (comparison) {
        case LT, LE -> everySampleIsBelow ? fullTimeRange() : emptyTimeRange();
        case GT, GE -> everySampleIsBelow ? emptyTimeRange() : fullTimeRange();
        case EQ -> emptyTimeRange();
        case NE -> fullTimeRange();
      };
    }

    final BigDecimal value = (BigDecimal) bound;
    // not setScale(0): a bound of 1E+999999999 would make the server build a number of a billion digits. A value beyond every long
    // answers a whole number beyond every long, which the ranges below read as above or below every sample
    final BigDecimal floor = DateUtils.floorOrBeyondLong(value);
    final boolean whole = floor.compareTo(value) == 0;
    if (whole && floor.compareTo(BIG_LONG_MIN) == 0)
      // the Long.MIN_VALUE that toEpochMs answers for "not a timestamp" (#8152): declined, as it always was
      return null;

    return switch (comparison) {
      // ts < v is ts <= ceil(v) - 1, ts <= v is ts <= floor(v)
      case LT -> upToTimeRange(whole ? floor.subtract(BigDecimal.ONE) : floor);
      case LE -> upToTimeRange(floor);
      // ts > v is ts >= floor(v) + 1, ts >= v is ts >= ceil(v)
      case GT -> fromTimeRange(floor.add(BigDecimal.ONE));
      case GE -> fromTimeRange(whole ? floor : floor.add(BigDecimal.ONE));
      case EQ -> whole && fitsALong(floor) ? new long[] { floor.longValue(), floor.longValue() } : emptyTimeRange();
      // one range holds it only when no sample can equal the bound
      case NE -> !whole || !fitsALong(floor) ? fullTimeRange() : null;
    };
  }

  /** The samples {@code ts <= last}, where {@code last} is a whole number that may lie outside the range of a long. */
  private static long[] upToTimeRange(final BigDecimal last) {
    if (last.compareTo(BIG_LONG_MIN) < 0)
      return emptyTimeRange();
    return last.compareTo(BIG_LONG_MAX) >= 0 ? fullTimeRange() : new long[] { Long.MIN_VALUE, last.longValue() };
  }

  /** The samples {@code ts >= first}, where {@code first} is a whole number that may lie outside the range of a long. */
  private static long[] fromTimeRange(final BigDecimal first) {
    if (first.compareTo(BIG_LONG_MAX) > 0)
      return emptyTimeRange();
    return first.compareTo(BIG_LONG_MIN) <= 0 ? fullTimeRange() : new long[] { first.longValue(), Long.MAX_VALUE };
  }

  private static boolean fitsALong(final BigDecimal whole) {
    return whole.compareTo(BIG_LONG_MIN) >= 0 && whole.compareTo(BIG_LONG_MAX) <= 0;
  }

  /**
   * The bound of a time predicate as the milliseconds it stands for: a {@link BigDecimal} for a finite number (it keeps its fraction)
   * and for a date/time (it keeps the part below its millisecond), a {@link Double} for a NaN or an infinity, and {@code null} for a
   * value that is no timestamp, which {@link #toEpochMs} reads as {@link Long#MIN_VALUE}.
   */
  private static Object exactTimeBound(final Object value) {
    if (value == null)
      return null;
    if (value instanceof Number number) {
      if (number instanceof BigDecimal decimal)
        return decimal;
      if (number instanceof BigInteger integer)
        return new BigDecimal(integer);
      if (number instanceof Double || number instanceof Float) {
        final double doubleValue = number instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
        return Double.isNaN(doubleValue) || Double.isInfinite(doubleValue) ? (Object) doubleValue : new BigDecimal(doubleValue);
      }
      return BigDecimal.valueOf(number.longValue());
    }
    final long millis = toEpochMs(value);
    if (millis == Long.MIN_VALUE)
      return null;
    final int subMillisecondNanos = DateUtils.subMillisecondNanos(value);
    return subMillisecondNanos == 0 ? BigDecimal.valueOf(millis) : BigDecimal.valueOf(millis).add(BigDecimal.valueOf(subMillisecondNanos, 6));
  }

  /**
   * The range of no timestamp at all, {@code [Long.MAX_VALUE, Long.MIN_VALUE]}: what a predicate that no {@code long} satisfies, or
   * a block of predicates that contradict each other, is pushed down as. A scan or a DELETE over it touches nothing.
   */
  private static long[] emptyTimeRange() {
    return new long[] { Long.MAX_VALUE, Long.MIN_VALUE };
  }

  private static boolean isEmptyTimeRange(final long[] range) {
    return range[0] > range[1];
  }

  /** The range of every timestamp: what a predicate that every long satisfies is pushed down as. */
  private static long[] fullTimeRange() {
    return new long[] { Long.MIN_VALUE, Long.MAX_VALUE };
  }

  /**
   * Epoch milliseconds of a time-range bound, or {@link Long#MIN_VALUE} when the value carries no date/time and the
   * range therefore cannot be pushed down. Every caller must treat that answer as "no push-down", NOT as a bound.
   * <p>
   * #8152: this was a fourth near-copy of the same conversion, and the one that knew the fewest types - a
   * {@link LocalDateTime}, which is the engine's own DATETIME representation and what a bound supplied as a query
   * parameter or produced by {@code date()} actually is, fell through to the sentinel. On the BETWEEN path below
   * that sentinel was not checked at all, so it became the range's UPPER bound and the scan matched NOTHING. The
   * conversion is now {@link DateUtils#toEpochMillis}'s, shared with the time-bucket function and the
   * continuous-aggregate refresher, with the sentinel kept only here where a caller acts on it.
   */
  private static long toEpochMs(final Object value) {
    if (value == null)
      return Long.MIN_VALUE;
    try {
      return DateUtils.toEpochMillis(value);
    } catch (final IllegalArgumentException e) {
      return Long.MIN_VALUE;
    } catch (final DateTimeParseException e) {
      throw new InvalidArgumentException("Cannot parse timestamp: '" + value + "'", e);
    }
  }

  /**
   * The name a TIMESERIES push-down compares with a column name: the text of {@code operand}, trimmed, without the back-quotes that
   * quote an identifier ({@code `value`} names the column {@code value}). A quoted column used to be left out of the push-down, which
   * costs a SELECT only a residual filter and a DELETE its statement (issue #10342).
   */
  private static String identifierText(final Object operand) {
    if (operand == null)
      return null;
    final String text = operand.toString().trim();
    return text.length() > 2 && text.charAt(0) == '`' && text.charAt(text.length() - 1) == '`' ? text.substring(1, text.length() - 1) : text;
  }

  /**
   * What a {@code DELETE} over a TIMESERIES type names (issue #10342): a time range on the timestamp column and the tag
   * equalities, exactly as the WHERE says them.
   */
  record TimeSeriesDeleteScope(long fromTs, long toTs, TagFilter tagFilter) {
  }

  /**
   * The samples a {@code DELETE FROM <timeseries type> WHERE ...} removes, or {@code null} when the WHERE says more than a time range
   * and tag equalities (issue #10342). A DELETE is not undone by reading the result again, so the engine is given the predicate only
   * when it IS the WHERE: the same extraction a SELECT of the same WHERE pushes into the scan, under the proof that nothing is left
   * for a residual filter ({@link #isTimeSeriesWhereFullyPushedDown}). An OR, a predicate on a FIELD column, a tag compared with a
   * parameter that is null or that its column cannot read, two equalities on one tag, an IN list: none is a scope.
   *
   * @param whereClause the WHERE of the statement, {@code null} for every sample
   */
  static TimeSeriesDeleteScope timeSeriesDeleteScope(final LocalTimeSeriesType tsType, final WhereClause whereClause,
      final CommandContext context) {
    final List<AndBlock> flattened = whereClause == null ? null : whereClause.flatten();
    if (!isTimeSeriesWhereFullyPushedDown(tsType, flattened, context, false))
      return null;
    // exact for a scan, but a DELETE takes only equalities
    if (flattened != null && !flattened.isEmpty() && flattened.getFirst().getSubBlocks().stream().anyMatch(InCondition.class::isInstance))
      return null;
    final long[] range = extractTimeRangeUnion(flattened, tsType.getTimestampColumn(), context);
    final TagFilter tagFilter = extractTagFilter(flattened, tsType.getTsColumns(), tsType.getTimestampColumn(), context);
    return new TimeSeriesDeleteScope(range[0], range[1], tagFilter);
  }

  /**
   * Extracts a TagFilter from the flattened WHERE clause by matching equality predicates and IN lists on TAG columns.
   * <p>
   * The flattened WHERE is in DNF form: a list of AndBlocks where the overall predicate is the OR of
   * each block. A row qualifies for push-down only if every block constrains the tag column to
   * (possibly different) literals via equality or IN; in that case we can safely push the union of those
   * values down as an IN filter (the residual FilterStep eliminates any false positives).
   * <p>
   * If even one block has neither on a given tag column, that block could match a row with any
   * tag value, so push-down on that column would be unsound and is skipped.
   * <p>
   * Inside one block the conditions are AND'ed, so the values of a repeated tag are intersected; an empty
   * intersection is a block that matches nothing and contributes no value to the union (issue #8917).
   */
  private static TagFilter extractTagFilter(final List<AndBlock> flattenedWhere, final List<ColumnDefinition> columns,
      final String timestampColumn, final CommandContext context) {
    if (flattenedWhere == null || flattenedWhere.isEmpty())
      return null;

    final int tagCount = columns.size();
    final List<Map<Integer, Set<Object>>> perBlockEqualities = new ArrayList<>(flattenedWhere.size());
    for (final AndBlock andBlock : flattenedWhere) {
      final Map<Integer, Set<Object>> blockMap = new HashMap<>();
      for (final BooleanExpression expr : andBlock.getSubBlocks()) {
        if (expr instanceof InCondition in) {
          final int columnIndex = tagColumnOfInList(in, columns);
          final Set<Object> values = columnIndex < 0 ? null : tagValuesOfInList(in, columns.get(columnIndex), context);
          if (values != null)
            blockMap.merge(nonTsIndexOf(columns, columnIndex), values, SelectExecutionPlanner::intersectTagValues);
          continue;
        }
        if (!(expr instanceof BinaryCondition binary))
          continue;
        if (!(binary.operator instanceof EqualsCompareOperator))
          continue;
        final String leftStr = binary.left != null ? identifierText(binary.left) : null;
        final String rightStr = binary.right != null ? identifierText(binary.right) : null;
        if (leftStr == null || rightStr == null)
          continue;
        // Skip timestamp predicates, already handled by time range extraction
        if (timestampColumn.equals(leftStr) || timestampColumn.equals(rightStr))
          continue;

        for (int i = 0; i < tagCount; i++) {
          final ColumnDefinition col = columns.get(i);
          if (col.getRole() != ColumnDefinition.ColumnRole.TAG)
            continue;
          final boolean leftIsCol = col.getName().equals(leftStr);
          final boolean rightIsCol = col.getName().equals(rightStr);
          if (!leftIsCol && !rightIsCol)
            continue;
          final Expression valueExpr = leftIsCol ? binary.right : binary.left;
          final Object value = valueExpr.execute((Identifiable) null, context);
          if (value == null)
            continue;
          final int nonTsIdx = nonTsIndexOf(columns, i);
          // Coerce to the tag's declared type: both storage layers hand the value back in that type
          // now, so a stringified literal would never match (issue #5475).
          // Equalities inside one block are AND'ed, so their values are INTERSECTED (issue #8917); an empty
          // intersection is a block that matches nothing and contributes no value to the union below
          final Object coerced;
          if (col.isTemporal()) {
            // A DATE/DATETIME tag stores an epoch count, which the literal is turned into exactly as INSERT turned the one that
            // wrote the row (issue #9724). One the column cannot read is not pushed down: the filter above the fetch decides it
            try {
              coerced = col.epochOf(context.getDatabase(), value);
            } catch (final IllegalArgumentException e) {
              break;
            }
          } else
            coerced = col.coerceValue(value);
          final Set<Object> values = new HashSet<>();
          values.add(coerced);
          blockMap.merge(nonTsIdx, values, SelectExecutionPlanner::intersectTagValues);
          break;
        }
      }
      perBlockEqualities.add(blockMap);
    }

    // For each tag column, push down only if every block constrains it; values are unioned across blocks.
    TagFilter filter = null;
    for (int i = 0; i < tagCount; i++) {
      final ColumnDefinition col = columns.get(i);
      if (col.getRole() != ColumnDefinition.ColumnRole.TAG)
        continue;
      final int nonTsIdx = nonTsIndexOf(columns, i);

      final Set<Object> unionValues = new HashSet<>();
      boolean inEveryBlock = true;
      for (final Map<Integer, Set<Object>> blockMap : perBlockEqualities) {
        final Set<Object> values = blockMap.get(nonTsIdx);
        if (values == null) {
          inEveryBlock = false;
          break;
        }
        unionValues.addAll(values); // empty: a contradictory block, which matches nothing
      }
      if (!inEveryBlock || unionValues.isEmpty())
        continue;

      filter = filter == null ? TagFilter.in(nonTsIdx, unionValues) : filter.andIn(nonTsIdx, unionValues);
    }
    return filter;
  }

  private static Set<Object> intersectTagValues(final Set<Object> values, final Set<Object> others) {
    values.retainAll(others);
    return values;
  }

  /** The index of the TAG column that {@code tag IN [...]} tests, or -1. */
  private static int tagColumnOfInList(final InCondition in, final List<ColumnDefinition> columns) {
    final String name = in.not || in.left == null ? null : identifierText(in.left);
    for (int i = 0; name != null && i < columns.size(); i++)
      if (columns.get(i).getRole() == ColumnDefinition.ColumnRole.TAG && columns.get(i).getName().equals(name))
        return i;
    return -1;
  }

  /**
   * The values of {@code tag IN [...]} in the form the tag filter compares, or {@code null} when it is not certain that no other value
   * of the column matches the list: a list that is not known at planning time (a sub-query, a property), an empty one, and one with a
   * null or with an element of another type than the column, which SQL can match through a conversion that the filter does not do.
   */
  private static Set<Object> tagValuesOfInList(final InCondition in, final ColumnDefinition column, final CommandContext context) {
    if (in.rightParam == null && (in.rightMathExpression == null || !in.rightMathExpression.isLiteral(true)))
      return null;
    if (!(in.evaluateRight((Result) null, context) instanceof Collection<?> list) || list.isEmpty())
      return null;
    final Set<Object> values = new HashSet<>();
    for (final Object element : list) {
      final Object value = tagValueOfElement(column, element, context);
      if (value == null)
        return null;
      values.add(value);
    }
    return values;
  }

  private static Object tagValueOfElement(final ColumnDefinition column, final Object element, final CommandContext context) {
    if (column.isTemporal()) {
      if (!(element instanceof String || element instanceof Date || element instanceof Temporal))
        return null;
      try {
        return column.epochOf(context.getDatabase(), element);
      } catch (final RuntimeException e) {
        // a value that is no date here, as a LocalTime or a Year: the filter above the fetch decides it
        return null;
      }
    }
    final boolean certain = switch (column.getDataType()) {
      case STRING -> element instanceof String;
      case BOOLEAN -> element instanceof Boolean;
      case BYTE, SHORT, INTEGER, LONG -> isWholeNumber(element)
          && ((Number) column.coerceValue(element)).longValue() == ((Number) element).longValue();
      // not a zero, which has two forms, nor a number that the column rounds
      case DOUBLE -> element instanceof Double number && number != 0D && !number.isNaN();
      case FLOAT -> element instanceof Float number && number != 0F && !number.isNaN();
      default -> false;
    };
    return certain ? column.coerceValue(element) : null;
  }

  private static boolean isWholeNumber(final Object value) {
    return value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte;
  }

  /**
   * Issue #9612: the range predicates of the WHERE clause on numeric FIELD columns ({@code uu > 90}, {@code ui BETWEEN 1 AND
   * 5}, {@code uu = 5}) as a {@link FieldFilter}, or {@code null} when there is none. Only for a WHERE of one AND block: the
   * predicates of an OR are not a conjunction, and a union of ranges is not what the engine evaluates.
   * <p>
   * Every predicate {@link #fieldFilterOf} accepts becomes a condition and the rest are ignored here: a scan returns a
   * superset, and whether the WHERE is reproduced EXACTLY - which an aggregation needs - is
   * {@link #isTimeSeriesWhereFullyPushedDown(LocalTimeSeriesType, QueryPlanningInfo, CommandContext, boolean)}'s question.
   */
  private static FieldFilter extractFieldFilter(final List<AndBlock> flattenedWhere, final List<ColumnDefinition> columns,
      final CommandContext context) {
    if (flattenedWhere == null || flattenedWhere.size() != 1)
      return null;
    FieldFilter filter = null;
    for (final BooleanExpression expr : flattenedWhere.getFirst().getSubBlocks()) {
      final FieldFilter one = fieldFilterOf(expr, columns, context);
      if (one != null)
        filter = filter == null ? one : filter.and(one);
    }
    return filter;
  }

  /**
   * The {@link FieldFilter} of one predicate, or {@code null} when it is not a range predicate the engine evaluates exactly
   * as SQL does: {@code <field> op <operand>} or {@code <operand> op <field>} with {@code op} one of {@code > >= < <= =}, or
   * {@code <field> BETWEEN <operand> AND <operand>}, where the field is a numeric FIELD column and each operand is known at
   * planning time (a literal or a parameter) and of a type {@link FieldFilter#supports} accepts for the column. A null operand
   * matches no row in SQL and is refused here, as is any operand that reads the record ({@code uu > us}).
   */
  private static FieldFilter fieldFilterOf(final BooleanExpression expr, final List<ColumnDefinition> columns, final CommandContext context) {
    try {
      if (expr instanceof BetweenCondition between) {
        final int columnIndex = fieldColumnIndex(between.getFirst(), columns);
        if (columnIndex < 0)
          return null;
        final Object low = plannedOperand(between.getSecond(), context);
        final Object high = plannedOperand(between.getThird(), context);
        final ColumnDefinition column = columns.get(columnIndex);
        if (!FieldFilter.supports(column, low) || !FieldFilter.supports(column, high))
          return null;
        return FieldFilter.range(nonTsIndexOf(columns, columnIndex), column, (Number) low, true, (Number) high, true);
      }
      if (!(expr instanceof BinaryCondition binary))
        return null;
      final BinaryCompareOperator op = binary.operator;
      if (!(op instanceof GtOperator || op instanceof GeOperator || op instanceof LtOperator || op instanceof LeOperator
          || op instanceof EqualsCompareOperator))
        return null;
      int columnIndex = fieldColumnIndex(binary.left, columns);
      final boolean fieldOnLeft = columnIndex >= 0;
      if (!fieldOnLeft)
        columnIndex = fieldColumnIndex(binary.right, columns);
      if (columnIndex < 0)
        return null;
      final Object operand = plannedOperand(fieldOnLeft ? binary.right : binary.left, context);
      final ColumnDefinition column = columns.get(columnIndex);
      if (!FieldFilter.supports(column, operand))
        return null;
      final Number value = (Number) operand;
      final int nonTsIdx = nonTsIndexOf(columns, columnIndex);
      // "operand > field" is "field < operand": the comparison is read from the field's side
      final boolean greater = fieldOnLeft ? op instanceof GtOperator || op instanceof GeOperator : op instanceof LtOperator || op instanceof LeOperator;
      final boolean inclusive = op instanceof GeOperator || op instanceof LeOperator;
      if (op instanceof EqualsCompareOperator)
        return FieldFilter.range(nonTsIdx, column, value, true, value, true);
      return greater ? FieldFilter.range(nonTsIdx, column, value, inclusive, null, false) : FieldFilter.range(nonTsIdx, column, null, false, value, inclusive);
    } catch (final RuntimeException e) {
      // an operand that cannot be evaluated at planning time is the generic filter's to evaluate; logged, so a planner bug
      // that lands here is not mistaken for a predicate the push-down was never meant to take
      LogManager.instance().log(SelectExecutionPlanner.class, Level.FINE, "TimeSeries field predicate '%s' left to the SQL filter: %s", null,
          expr, e.toString());
      return null;
    }
  }

  /** The schema index of the FIELD column {@code expr} names as a bare identifier, or -1. */
  private static int fieldColumnIndex(final Expression expr, final List<ColumnDefinition> columns) {
    if (expr == null || !expr.isBaseIdentifier())
      return -1;
    final String name = expr.toString().trim();
    for (int i = 0; i < columns.size(); i++)
      if (columns.get(i).getRole() == ColumnDefinition.ColumnRole.FIELD && columns.get(i).getName().equals(name))
        return i;
    return -1;
  }

  /** The value of an operand that does not read the record, or {@code null} when it does (or evaluates to null). */
  private static Object plannedOperand(final Expression expr, final CommandContext context) {
    if (expr == null || !expr.isEarlyCalculated(context))
      return null;
    return expr.execute((Result) null, context);
  }

  private static int nonTsIndexOf(final List<ColumnDefinition> columns, final int columnIndex) {
    int nonTsIdx = -1;
    for (int j = 0; j <= columnIndex; j++)
      if (columns.get(j).getRole() != ColumnDefinition.ColumnRole.TIMESTAMP)
        nonTsIdx++;
    return nonTsIdx;
  }

  /**
   * Issue #5414: decides whether the TimeSeries fetch may run newest-first, and how many rows the
   * engine is allowed to stop at.
   * <p>
   * Sealed blocks are stored in ascending timestamp order, so an unbounded last-point query used to
   * decompress the whole series just to keep its final row. Scanning backwards lets the engine stop
   * after the newest blocks. Two query shapes qualify:
   * <ul>
   *   <li>{@code ORDER BY <timestampColumn> DESC}: the fetch itself produces the requested order, so
   *       {@code orderApplied} is set and no {@link OrderByStep} is added;</li>
   *   <li>a projection made exclusively of {@code ts.last(<value>, <timestampColumn>)} with no
   *       GROUP BY: the newest row alone determines the result, so the scan stops at one row.</li>
   * </ul>
   *
   * @return {@code -1} when the fetch must stay ascending, {@code 0} for a descending fetch with no
   *         row cap, or a positive row cap that the engine may stop at
   */
  private int timeSeriesDescendingScanLimit(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.expand || info.unwind != null || info.perRecordLetClause != null || info.globalLetPresent)
      return -1;

    if (isTimeSeriesLastPointProjection(tsType, info, context))
      return 1;

    if (!isTimeSeriesTimestampOrderByDesc(tsType, info))
      return -1;

    // The fetch produces the requested order: skip the sort step.
    info.orderApplied = true;

    // The row cap may only be pushed down when nothing downstream can discard a row: no aggregation,
    // no DISTINCT and a WHERE clause the engine reproduces exactly.
    if (info.limit == null || info.distinct || info.groupBy != null || info.aggregateProjection != null)
      return 0;

    // Same guard, and for the same reason, as the ascending twin below: isTimeSeriesWhereFullyPushedDown
    // evaluates the right-hand side of a tag equality at PLANNING time against a null record, and a cap is an
    // optimisation that must never be the reason a query that used to run now fails. Reachability here is
    // narrower - this method needs an explicit ORDER BY <ts> DESC - but the exposure is the same shared helper,
    // and an asymmetric guard between two methods calling it reads as an oversight (code review on PR #7720).
    try {
      if (!isTimeSeriesWhereFullyPushedDown(tsType, info, context))
        return 0;

      final int limitValue = info.limit.getValue(context);
      if (limitValue < 0)
        return 0;
      final int skipValue = info.skip == null ? 0 : info.skip.getValue(context);
      if (skipValue < 0)
        return 0;
      return Math.addExact(skipValue, limitValue);
    } catch (final RuntimeException e) {
      // SKIP/LIMIT depend on runtime state (or overflow), or a predicate would not evaluate against a null
      // record: fall back to an uncapped descending scan.
      return 0;
    }
  }

  /**
   * Issue #7663: decides how many rows the ASCENDING TimeSeries fetch is allowed to stop at.
   * <p>
   * Reached only when {@link #timeSeriesDescendingScanLimit} declined, so the fetch runs oldest-first and its
   * first rows are the oldest rows of the range. A {@code LIMIT} may therefore be pushed into the fetch whenever
   * nothing between the engine and the caller can add, drop or reorder a row - which is a stricter condition than
   * the descending path needs, because the descending path only gets here with an explicit
   * {@code ORDER BY ts DESC} while this one also serves queries with no ORDER BY at all.
   * <p>
   * The order itself is NOT claimed: {@code info.orderApplied} stays untouched, so an
   * {@code ORDER BY ts ASC} still chains its {@link OrderByStep}. That step then sorts the capped rows, which is
   * the same answer it would have produced from the whole range - {@code queryAscending} returns the globally
   * oldest {@code n} - for a fraction of the residency. Claiming the order as well is a separate optimisation and
   * a separate risk.
   *
   * @return {@code 0} when the fetch must stay unbounded, or a positive row cap the engine may stop at
   */
  private int timeSeriesAscendingScanLimit(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.limit == null)
      return 0;

    // Each of these can hand the caller rows the fetch did not produce, or drop rows it did: UNWIND multiplies,
    // LET and $expand dereference, DISTINCT collapses, an aggregate folds the whole input into its output.
    if (info.expand || info.unwind != null || info.perRecordLetClause != null || info.globalLetPresent)
      return 0;
    // The DISTINCT/GROUP BY/aggregate trio is checked again inside isTimeSeriesTimestampOrderByAsc, and the
    // overlap is deliberate rather than dead: a query with no ORDER BY at all never reaches that method, so
    // without this line the three would go unchecked on exactly the shape - a bare LIMIT n - this method was
    // added to serve (code review on PR #7720).
    if (info.distinct || info.groupBy != null || info.aggregateProjection != null)
      return 0;

    // Everything below can evaluate caller-supplied expressions at PLANNING time - the SKIP/LIMIT values, and
    // inside isTimeSeriesWhereFullyPushedDown the right-hand side of a tag equality. The descending cap does the
    // same, but only for a query that already stated ORDER BY <ts> DESC; this one is reached by ANY time-series
    // query carrying a LIMIT, so the same evaluation now meets far more expression shapes. A cap is an
    // OPTIMISATION and must never be the reason a query that used to run now fails: anything thrown here means
    // "cannot prove it", which is an uncapped scan.
    try {
      // An ORDER BY re-orders the WHOLE result, so the oldest n rows of the fetch are not the first n of the
      // answer - unless the clause asks for exactly the ascending timestamp order the fetch already produces.
      if (info.orderBy != null && !isTimeSeriesTimestampOrderByAsc(tsType, info))
        return 0;

      // The residual FilterStep must not be able to discard a row the engine counted against the cap, which is
      // the same condition the descending cap requires (issue #5414).
      if (!isTimeSeriesWhereFullyPushedDown(tsType, info, context))
        return 0;

      final int limitValue = info.limit.getValue(context);
      if (limitValue < 0)
        return 0;
      final int skipValue = info.skip == null ? 0 : info.skip.getValue(context);
      if (skipValue < 0)
        return 0;
      // SKIP is served out of this same fetch, so the cap has to cover both or SKIP eats the answer.
      return Math.addExact(skipValue, limitValue);
    } catch (final RuntimeException e) {
      // SKIP/LIMIT depend on runtime state (or overflow), or a predicate would not evaluate against a null
      // record: fall back to an uncapped ascending scan.
      return 0;
    }
  }

  /**
   * Issue #12016: the SKIP the rows of the row cap of a caller (see {@link com.arcadedb.query.ResultRowCapScope}) are counted after,
   * for a fetch that stops at none of its own, or {@code -1} when the cap cannot bound it. The conditions are the ones under which
   * the scan takes the statement's own LIMIT ({@link #timeSeriesDescendingScanLimit}, {@link #timeSeriesAscendingScanLimit}): the
   * statement has none of its own, and nothing between the engine and the caller can add, drop or reorder a row. The fetch reads the
   * whole series otherwise: a descending scan with no bound lists every row of it in memory.
   */
  private int timeSeriesRowCapSkip(final LocalTimeSeriesType tsType, final QueryPlanningInfo info, final CommandContext context,
      final boolean descending) {
    final int skip = rowCapSkip(info, context);
    if (skip < 0 || info.facets != null || info.distinct || info.groupBy != null || info.aggregateProjection != null)
      return -1;
    if (!descending) {
      if (info.expand || info.unwind != null || info.perRecordLetClause != null || info.globalLetPresent)
        return -1;
      // An ORDER BY re-orders the WHOLE result, unless the clause asks for exactly the ascending timestamp order the fetch produces
      if (info.orderBy != null && !isTimeSeriesTimestampOrderByAsc(tsType, info))
        return -1;
    }
    try {
      // The residual FilterStep must not be able to discard a row the engine counted against the bound (issue #5414)
      return isTimeSeriesWhereFullyPushedDown(tsType, info, context) ? skip : -1;
    } catch (final RuntimeException e) {
      // a predicate would not evaluate against a null record: a bound is an optimisation, it must never be why a query fails
      return -1;
    }
  }

  /**
   * Returns true when the ORDER BY is a single ASCENDING clause on the time-series timestamp column that the
   * fetch order alone already satisfies - the ascending mirror of {@link #isTimeSeriesTimestampOrderByDesc}, and
   * subject to the same caveats: the clause is applied after the projection, so it is only about the raw
   * timestamp while the projection does not rebind that name, and aggregation, GROUP BY and DISTINCT all make it
   * refer to post-aggregation output instead.
   * <p>
   * {@link OrderByItem#getType()} defaults to {@link OrderByItem#ASC}, so an ORDER BY that states no direction
   * lands here rather than being read as a missing one.
   */
  private static boolean isTimeSeriesTimestampOrderByAsc(final LocalTimeSeriesType tsType, final QueryPlanningInfo info) {
    if (info.orderApplied || info.orderBy == null || info.orderBy.getItems() == null || info.orderBy.getItems().size() != 1)
      return false;
    if (info.aggregateProjection != null || info.groupBy != null || info.distinct || info.projectionAfterOrderBy != null)
      return false;

    final OrderByItem item = info.orderBy.getItems().getFirst();
    // A modifier, a computed expression or a parameterised direction all mean the fetch order alone cannot
    // satisfy the clause.
    if (item.modifier != null || item.expression != null || item.getDirectionParameter() != null)
      return false;
    if (!OrderByItem.ASC.equalsIgnoreCase(item.getType()))
      return false;

    final String timestampColumn = tsType.getTimestampColumn();
    if (!timestampColumn.equals(item.getName()))
      return false;

    return projectionKeepsTimestampName(info.projection, timestampColumn);
  }

  /**
   * Returns true when the ORDER BY is a single descending clause on the time-series timestamp column
   * and the fetch order alone can satisfy it.
   * <p>
   * The ORDER BY of a projecting query is applied <em>after</em> the projection (see
   * {@link #handleProjectionsBeforeOrderBy}), so the clause is only about the raw timestamp when the
   * projection does not rebind that name to something else. Aggregation, GROUP BY and DISTINCT all
   * make the clause refer to post-aggregation output, and a non-null {@code projectionAfterOrderBy}
   * is only chained together with the {@link OrderByStep} we would be removing.
   */
  private static boolean isTimeSeriesTimestampOrderByDesc(final LocalTimeSeriesType tsType, final QueryPlanningInfo info) {
    if (info.orderApplied || info.orderBy == null || info.orderBy.getItems() == null || info.orderBy.getItems().size() != 1)
      return false;
    if (info.aggregateProjection != null || info.groupBy != null || info.distinct || info.projectionAfterOrderBy != null)
      return false;

    final OrderByItem item = info.orderBy.getItems().getFirst();
    // A modifier, a computed expression or a parameterised direction all mean the fetch order alone
    // cannot satisfy the clause.
    if (item.modifier != null || item.expression != null || item.getDirectionParameter() != null)
      return false;
    if (!OrderByItem.DESC.equalsIgnoreCase(item.getType()))
      return false;

    final String timestampColumn = tsType.getTimestampColumn();
    if (!timestampColumn.equals(item.getName()))
      return false;

    return projectionKeepsTimestampName(info.projection, timestampColumn);
  }

  /**
   * Returns true unless the projection binds the timestamp column's name to a different expression,
   * in which case an {@code ORDER BY <timestampColumn>} sorts on that expression instead.
   */
  private static boolean projectionKeepsTimestampName(final Projection projection, final String timestampColumn) {
    if (projection == null || projection.getItems() == null)
      return true;
    for (final ProjectionItem item : projection.getItems()) {
      if (item.isAll() || !timestampColumn.equals(item.getProjectionAliasAsString()))
        continue;
      return item.getExpression() != null && timestampColumn.equals(item.getExpression().toString().trim());
    }
    return true;
  }

  /**
   * Returns true when the whole projection is made of {@code ts.last(<value>, <timestampColumn>)}
   * calls, so the newest row alone produces the result.
   */
  private boolean isTimeSeriesLastPointProjection(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.aggregateProjection == null || info.groupBy != null || info.distinct || info.orderBy != null)
      return false;

    final Projection projection = statement.getProjection();
    if (projection == null || projection.getItems() == null || projection.getItems().isEmpty())
      return false;

    // The single row the engine returns must be the row the aggregate would have kept: a residual
    // predicate could discard it and the aggregate would then see nothing.
    if (!isTimeSeriesWhereFullyPushedDown(tsType, info, context))
      return false;

    final String timestampColumn = tsType.getTimestampColumn();
    for (final ProjectionItem item : projection.getItems()) {
      // ts.last(v, ts).asString() still needs the newest row only: the method reshapes the aggregated value (#12799)
      final FunctionCall funcCall = extractFunctionCallWithValueModifier(item.expression, context);
      if (funcCall == null || !SQLFunctionTsLast.NAME.equalsIgnoreCase(funcCall.getName().getStringValue()))
        return false;
      final List<Expression> params = funcCall.getParams();
      if (params == null || params.size() != 2)
        return false;
      if (!timestampColumn.equals(params.get(1).toString().trim()))
        return false;
    }
    return true;
  }

  /**
   * Returns true when the time range and tag filter handed to the engine reproduce the WHERE clause
   * <em>exactly</em>, so the residual {@link FilterStep} cannot discard any row the engine returns.
   * <p>
   * Only the time predicates {@link #extractTimeRange} actually understands become bounds: any other predicate
   * mentioning the timestamp column (e.g. {@code ts != 5}) is NOT consumed. A row cap must not be pushed down
   * on the strength of a predicate the engine never saw - the newest row could be filtered out
   * afterwards and the query would return nothing.
   */
  private boolean isTimeSeriesWhereFullyPushedDown(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context) {
    return isTimeSeriesWhereFullyPushedDown(tsType, info, context, false);
  }

  /**
   * Same as above, also counting as consumed the range predicates on numeric FIELD columns that {@link #extractFieldFilter}
   * turns into a {@link FieldFilter} when {@code withFieldFilter} is set (issue #9612): only for a consumer that hands that
   * filter to the engine.
   */
  private boolean isTimeSeriesWhereFullyPushedDown(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context, final boolean withFieldFilter) {
    return isTimeSeriesWhereFullyPushedDown(tsType, info.flattenedWhereClause, context, withFieldFilter);
  }

  private static boolean isTimeSeriesWhereFullyPushedDown(final LocalTimeSeriesType tsType, final List<AndBlock> flattenedWhereClause,
      final CommandContext context, final boolean withFieldFilter) {
    if (flattenedWhereClause == null || flattenedWhereClause.isEmpty())
      return true;
    // An OR pushes the union of the per-block tag values, a superset that relies on the residual
    // filter to drop false positives.
    if (flattenedWhereClause.size() > 1)
      return false;

    final String timestampColumn = tsType.getTimestampColumn();
    final List<ColumnDefinition> columns = tsType.getTsColumns();
    final Set<String> constrainedTags = new HashSet<>();

    for (final BooleanExpression expr : flattenedWhereClause.getFirst().getSubBlocks()) {
      if (extractTimeRange(expr, timestampColumn, context) != null)
        continue;

      if (withFieldFilter && fieldFilterOf(expr, columns, context) != null)
        continue;

      final String tagName = tagOfExactCondition(expr, columns, context);
      // Two conditions on the same tag are an intersection (an empty one when the values differ) that the extracted
      // tag filter does not model as an exact filter, so they are left to the residual filter.
      if (tagName == null || !constrainedTags.add(tagName))
        return false;
    }
    return true;
  }

  /**
   * Drops the WHERE of a TIMESERIES row scan when the fetch step reproduces it exactly (issue #10324): its time range, its tag
   * filter and, when {@code withFieldFilter}, its field filter return exactly the rows the WHERE keeps, so the residual
   * {@link FilterStep} would evaluate the whole WHERE a second time on every row and drop none. A WHERE that reads a per-record
   * LET variable is kept: the variables are evaluated after the fetch.
   */
  private void consumeTimeSeriesWhereIfPushedDown(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context, final boolean withFieldFilter) {
    if (info.whereClause == null || info.perRecordLetClause != null)
      return;
    if (isTimeSeriesWhereFullyPushedDown(tsType, info, context, withFieldFilter))
      info.whereClause = null;
  }

  /**
   * Has the fetch of a TIMESERIES row scan build each row as the projection makes it (issue #10324), instead of a row of every
   * column that the projection step then copies into a second one: for a projection made only of plain references to the columns
   * of the type, when nothing planned between the fetch and the projection reads a row (no residual WHERE, no per-record LET, no
   * aggregation, expand() or UNWIND). What runs after the projection (ORDER BY, DISTINCT, SKIP, LIMIT) reads the projected row
   * anyway, the aliases an ORDER BY adds to the projection included.
   */
  private static void fuseTimeSeriesProjection(final FetchFromTimeSeriesStep fetch, final LocalTimeSeriesType tsType,
      final QueryPlanningInfo info) {
    if (info.whereClause != null || info.perRecordLetClause != null || info.projectionsCalculated || info.projection == null
        || info.projection.getItems() == null || info.projection.getItems().isEmpty() || info.projection.isExpand() || info.expand
        || info.unwind != null || info.groupBy != null || info.aggregateProjection != null || info.preAggregateProjection != null)
      return;

    final List<ProjectionItem> items = info.projection.getItems();
    final String[] aliases = new String[items.size()];
    final String[] columns = new String[items.size()];
    for (int i = 0; i < aliases.length; i++) {
      final ProjectionItem item = items.get(i);
      if (item.isAll() || item.exclude || item.nestedProjection != null || item.getExpression() == null
          || !item.getExpression().isBaseIdentifier())
        return;
      final String column = item.getExpression().getDefaultAlias().getStringValue();
      if (tsType.getTsColumn(column) == null)
        return;
      columns[i] = column;
      aliases[i] = item.getProjectionAliasAsString();
    }
    fetch.setProjection(aliases, columns);
    info.projectionsCalculated = true;
  }

  /**
   * True for {@code tag = x OR tag = y ...}, optionally under a shared time range ({@code ts >= X AND (tag = x OR tag = y)}
   * flattens to {@code (ts >= X AND tag = x) OR (ts >= X AND tag = y)}): every AND block carries the SAME time predicates plus
   * ONE equality or IN list, on the same TAG column, with non-null values. The union of the blocks' ranges is then each block's range
   * and the union of the values is an exact {@code IN}, so the aggregation push-down answers it with no residual filter,
   * which keeps the common dashboard shape on the fast path (issue #8916 made every other OR decline).
   */
  private static boolean isOrOfEqualitiesOnOneTag(final LocalTimeSeriesType tsType, final QueryPlanningInfo info,
      final CommandContext context) {
    final List<AndBlock> blocks = info.flattenedWhereClause;
    if (blocks == null || blocks.size() < 2)
      return false;
    final List<ColumnDefinition> columns = tsType.getTsColumns();
    String sharedTag = null;
    Set<List<Long>> sharedTimePredicates = null;
    for (final AndBlock block : blocks) {
      final Set<List<Long>> timePredicates = new HashSet<>();
      String tag = null;
      for (final BooleanExpression expr : block.getSubBlocks()) {
        final long[] range = extractTimeRange(expr, tsType.getTimestampColumn(), context);
        if (range != null) {
          // compared by the EVALUATED bounds: a positional parameter prints as "?" whatever it is bound to
          timePredicates.add(List.of(range[0], range[1]));
          continue;
        }
        if (tag != null)
          return false;
        tag = tagOfExactCondition(expr, columns, context);
        if (tag == null)
          return false;
      }
      if (tag == null || (sharedTag != null && !sharedTag.equals(tag)))
        return false;
      if (sharedTimePredicates != null && !sharedTimePredicates.equals(timePredicates))
        return false;
      sharedTag = tag;
      sharedTimePredicates = timePredicates;
    }
    return true;
  }

  /** The TAG column of an equality or an IN list that the tag filter reproduces exactly, or null. */
  private static String tagOfExactCondition(final BooleanExpression expr, final List<ColumnDefinition> columns,
      final CommandContext context) {
    if (expr instanceof InCondition in)
      return tagOfExactInList(in, columns, context);
    return expr instanceof BinaryCondition binary ? tagOfNonNullEquality(binary, columns, context) : null;
  }

  /**
   * The TAG column of an IN list whose every value, coerced to the type of the column as {@link #extractTagFilter} coerces it, is still
   * in the list for SQL. A value is compared with the element that it comes from, so the list is read once: to ask the list for every
   * value would scan it from the start each time, as no hash key stands for a date (N * (N + 1) / 2 comparisons for N dates). A set
   * finds an element by its hash, not by a conversion, so a set is asked itself, which takes one lookup for each value.
   */
  private static String tagOfExactInList(final InCondition in, final List<ColumnDefinition> columns, final CommandContext context) {
    final int columnIndex = tagColumnOfInList(in, columns);
    if (columnIndex < 0)
      return null;
    final ColumnDefinition column = columns.get(columnIndex);
    final Set<Object> values = tagValuesOfInList(in, column, context);
    if (values == null)
      return null;
    final Collection<?> list = (Collection<?>) in.evaluateRight((Result) null, context);
    if (list instanceof Set) {
      final ResultInternal row = new ResultInternal(context.getDatabase());
      for (final Object value : values) {
        row.setProperty(column.getName(), columnValueOf(column, value, context));
        if (!Boolean.TRUE.equals(in.evaluate(row, context)))
          return null;
      }
      return column.getName();
    }
    // two elements can give one value ('2026-01-02 10:00:00' and '2026-01-02' for a DATE): one that is equal to it is enough
    for (final Object element : list) {
      final Object value = tagValueOfElement(column, element, context);
      if (values.contains(value)
          && QueryOperatorEquals.equalsAgainstConstant(context.getDatabase(), columnValueOf(column, value, context), element, null))
        values.remove(value);
    }
    return values.isEmpty() ? column.getName() : null;
  }

  /** The value a row of the column has, for a value in the form the tag filter compares. */
  private static Object columnValueOf(final ColumnDefinition column, final Object value, final CommandContext context) {
    return column.isTemporal() ? column.temporalOf(context.getDatabase(), (Long) value) : value;
  }

  /**
   * The TAG column an equality constrains to a non-null value, or null when it is not such an equality. A null value
   * is never an exact filter: {@code tag = null} matches nothing, and {@link #extractTagFilter} skips it.
   */
  private static String tagOfNonNullEquality(final BinaryCondition binary, final List<ColumnDefinition> columns,
      final CommandContext context) {
    if (!(binary.operator instanceof EqualsCompareOperator))
      return null;
    final String leftStr = binary.left != null ? identifierText(binary.left) : null;
    final String rightStr = binary.right != null ? identifierText(binary.right) : null;
    final String tag = isTimeSeriesTagColumn(columns, leftStr) ? leftStr : isTimeSeriesTagColumn(columns, rightStr) ? rightStr : null;
    if (tag == null)
      return null;
    final Expression valueExpr = tag.equals(leftStr) ? binary.right : binary.left;
    final Object value = valueExpr == null ? null : valueExpr.execute((Identifiable) null, context);
    if (value == null)
      return null;
    // The tag filter holds the literal coerced to the column's type, as extractTagFilter coerces it: the equality is reproduced
    // only when that coerced value is still SQL-equal to the literal. A DATETIME literal on a DATE tag is truncated to its day and
    // would keep every sample of that day, which SQL does not match; a literal a temporal tag cannot read is left out of the tag
    // filter altogether. Either way only the filter above the fetch decides the equality
    for (final ColumnDefinition col : columns)
      if (col.getName().equals(tag)) {
        final Object coerced;
        try {
          coerced = col.isTemporal() ? col.temporalOf(context.getDatabase(), col.epochOf(context.getDatabase(), value)) :
              col.coerceValue(value);
        } catch (final IllegalArgumentException e) {
          return null;
        }
        if (coerced == null || !((EqualsCompareOperator) binary.operator).execute(context.getDatabase(), coerced, value))
          return null;
        break;
      }
    return tag;
  }

  private static boolean isTimeSeriesTagColumn(final List<ColumnDefinition> columns, final String name) {
    if (name == null)
      return false;
    for (final ColumnDefinition col : columns)
      if (col.getRole() == ColumnDefinition.ColumnRole.TAG && col.getName().equals(name))
        return true;
    return false;
  }

  private static boolean isLiteralOptions(final Expression expression) {
    if (expression.isLiteral())
      return true;
    if (expression.json != null) {
      for (final JsonItem item : expression.json.items)
        if (!item.right.isLiteral())
          return false;
      return true;
    }
    // the parser wraps a map literal in a BaseExpression around the Expression that holds it
    return expression.mathExpression instanceof BaseExpression base && base.modifier == null && base.expression != null
        && isLiteralOptions(base.expression);
  }

  /**
   * Attempts to push down aggregation into the TimeSeries engine.
   * Eligible queries have: simple aggregate functions (avg, max, min, sum, count), grouped by the ts.timeBucket, by TAG
   * columns, or not grouped at all (issue #9612: one row over the whole range, answered from the block statistics of every
   * block wholly inside it), no DISTINCT, no UNWIND, no LET, and a WHERE the engine reproduces exactly: a time range, tag
   * equalities, IN lists on tags and range predicates on numeric FIELD columns (issue #9612).
   */
  private boolean tryTimeSeriesAggregationPushDown(final SelectExecutionPlan plan, final LocalTimeSeriesType tsType,
      final long fromTs, final long toTs, final FieldFilter fieldFilter, final QueryPlanningInfo info, final CommandContext context) {
    // Must have aggregate projection (set by splitProjectionsForGroupBy)
    if (info.aggregateProjection == null)
      return false;

    // The engine builds its requests from the SELECT projection only: an aggregate that only the ORDER BY needs would never be computed
    if (info.orderByAggregateAdded)
      return false;

    // No DISTINCT
    if (info.distinct)
      return false;

    // Group by the time bucket, by TAG columns, or by both (issue #9489): at most one bucket and as many tags as the engine groups
    // by. Or by nothing at all (issue #9612): the answer is then one row over the whole range
    final boolean ungrouped = info.groupBy == null || info.groupBy.getItems() == null || info.groupBy.getItems().isEmpty();
    if (!ungrouped && info.groupBy.getItems().size() > 1 + TimeSeriesEngine.MAX_GROUP_COLUMNS)
      return false;

    // No unsupported clauses
    if (info.unwind != null || info.perRecordLetClause != null || info.globalLetPresent)
      return false;

    // The original projection from the statement (before splitting)
    final Projection originalProjection = statement.getProjection();
    if (originalProjection == null || originalProjection.getItems() == null)
      return false;

    // Find the timeBucket item and aggregate items
    String timeBucketAlias = null;
    String intervalStr = null;
    Object bucketOptions = null;
    final List<MultiColumnAggregationRequest> requests = new ArrayList<>();
    final Map<String, String> requestAliasToOutputAlias = new HashMap<>();
    final List<ColumnDefinition> columns = tsType.getTsColumns();
    // The projection in the order the query wrote it, and the bare TAG columns it names (output name -> column name)
    final List<AggregateFromTimeSeriesStep.OutputColumn> outputs = new ArrayList<>();
    final Map<String, String> projectedTags = new LinkedHashMap<>();

    for (final ProjectionItem item : originalProjection.getItems()) {
      final FunctionCall funcCall = extractFunctionCall(item.expression);
      if (funcCall == null) {
        // The only other item a grouped answer carries is a bare TAG column, which must be one of the grouping keys (checked below)
        if (item.expression == null || !item.expression.isBaseIdentifier())
          return false; // not a simple function call or a tag — bail out
        final String tagName = item.expression.toString().trim();
        if (!isTimeSeriesTagColumn(columns, tagName))
          return false;
        final String outputName = item.getProjectionAliasAsString();
        if (projectedTags.put(outputName, tagName) != null)
          return false; // two columns under one name
        outputs.add(new AggregateFromTimeSeriesStep.OutputColumn(outputName, AggregateFromTimeSeriesStep.OutputColumn.Kind.TAG, -1));
        continue;
      }

      final String funcName = funcCall.getName().getStringValue();

      if ("ts.timeBucket".equalsIgnoreCase(funcName)) {
        // This is the time bucket function
        if (timeBucketAlias != null)
          return false; // duplicate timeBucket
        timeBucketAlias = item.getProjectionAliasAsString();
        outputs.add(new AggregateFromTimeSeriesStep.OutputColumn(timeBucketAlias, AggregateFromTimeSeriesStep.OutputColumn.Kind.BUCKET, -1));
        // Extract interval from first parameter
        if (funcCall.getParams().size() < 2)
          return false;
        final Object intervalVal = funcCall.getParams().get(0).execute((Identifiable) null, context);
        if (!(intervalVal instanceof String))
          return false;
        intervalStr = (String) intervalVal;
        // The optional options parameter (origin, offset, timezone) moves the bucket grid and the push-down has to
        // bucket on the same one as the function does (issue #8798). Resolved here, once, so it must be a constant:
        // anything that needs the current record is left to the generic path, which evaluates it per row.
        if (funcCall.getParams().size() > 3)
          return false;
        if (funcCall.getParams().size() == 3) {
          // Only a literal, or a JSON object of literals, is resolved once here: anything that reads the record (a column,
          // coalesce(col, ...)) would be evaluated against no record and bucket differently from the generic plan
          final Expression optionsExpression = funcCall.getParams().get(2);
          if (!isLiteralOptions(optionsExpression))
            return false;
          try {
            bucketOptions = funcCall.getParams().get(2).execute((Identifiable) null, context);
          } catch (final CommandExecutionException | IllegalArgumentException e) {
            return false;
          }
        }
      } else {
        // Must be an aggregate function, over every value: the engine does not count DISTINCT ones (issue #8889)
        if (funcCall.isDistinct())
          return false;
        final String aggFuncName = funcName.toLowerCase(Locale.ROOT);
        final AggregationType aggType = switch (aggFuncName) {
          case "avg" -> AggregationType.AVG;
          case "max" -> AggregationType.MAX;
          case "min" -> AggregationType.MIN;
          case "sum" -> AggregationType.SUM;
          case "count" -> AggregationType.COUNT;
          default -> null;
        };
        if (aggType == null)
          return false; // unsupported aggregate

        // COUNT is the one aggregate this push-down never resolves a column for: it counts rows on both
        // halves, and COUNT(*) names no field to resolve (issue #8140). That is right for COUNT(*) only: COUNT(field)
        // skips the rows where the field is null, which the row counter cannot tell, so it is the generic path's
        // (issue #8915)
        int schemaIndex = -1;
        if (aggType == AggregationType.COUNT) {
          if (funcCall.getParams().size() != 1 || !"*".equals(funcCall.getParams().get(0).toString().trim()))
            return false;
        } else {
          // Extract field name from first parameter
          if (funcCall.getParams().isEmpty())
            return false;
          final String fieldName = funcCall.getParams().get(0).toString().trim();
          schemaIndex = findColumnIndex(columns, fieldName);
          if (schemaIndex < 0)
            return false; // field not found in timeseries columns
          if (!columns.get(schemaIndex).isNumericallyAggregatable())
            // A column no storage layer reads as a number - a STRING field, any TAG, the timestamp itself. The
            // push-down would answer it inconsistently (issue #7725), so decline it and let the generic
            // aggregation path have the query, which is what every other unsupported shape above does too.
            return false;
        }

        final String alias = item.getProjectionAliasAsString();
        outputs.add(new AggregateFromTimeSeriesStep.OutputColumn(alias, AggregateFromTimeSeriesStep.OutputColumn.Kind.AGGREGATE, requests.size()));
        // The factory turns the schema index into the ROW index the request carries, and gives a COUNT no
        // column at all - the two rules every producer of a request has to get right (issue #8140).
        requests.add(aggType == AggregationType.COUNT
            ? MultiColumnAggregationRequest.count(alias)
            : MultiColumnAggregationRequest.of(columns, schemaIndex, aggType, alias));
        requestAliasToOutputAlias.put(alias, alias);
      }
    }

    // Must have found at least one aggregate
    if (requests.isEmpty())
      return false;

    // Without a GROUP BY every projected column must be an aggregate: a bucket or a bare tag would be one arbitrary value
    if (ungrouped && (timeBucketAlias != null || !projectedTags.isEmpty()))
      return false;

    // Every GROUP BY key is the time bucket (by its alias) or a TAG column (by its projected name, or its own name when it is not projected)
    boolean groupsByBucket = false;
    final List<String> groupTags = new ArrayList<>();
    // The keys as the query wrote them: info.groupBy has already swapped a key the projection does not show for a generated alias
    final GroupBy writtenGroupBy = ungrouped ? null : statement.getGroupBy() != null && statement.getGroupBy().getItems() != null
        && statement.getGroupBy().getItems().size() == info.groupBy.getItems().size() ? statement.getGroupBy() : info.groupBy;
    for (final Expression groupByItem : ungrouped ? List.<Expression>of() : writtenGroupBy.getItems()) {
      // a position (GROUP BY 1) is the column it names, by the name the projection gives it, as the bucket and the tags are known
      final ProjectionItem positionalColumn = selectListColumn(originalProjection, groupByItem, "GROUP BY");
      final String key = positionalColumn != null ? positionalColumn.getProjectionAliasAsString() : groupByItem.toString().trim();
      final String tagName;
      if (timeBucketAlias != null && key.equals(timeBucketAlias)) {
        if (groupsByBucket)
          return false;
        groupsByBucket = true;
        continue;
      } else if (projectedTags.containsKey(key))
        tagName = projectedTags.get(key);
      else if (isTimeSeriesTagColumn(columns, key))
        tagName = key;
      else
        return false;
      if (groupTags.contains(tagName))
        return false;
      groupTags.add(tagName);
    }

    // A time bucket in the projection must be grouped by (otherwise it is one arbitrary value per group), and so must every projected
    // tag: the answer has one row per group
    if ((timeBucketAlias != null) != groupsByBucket)
      return false;
    for (final String projectedTag : projectedTags.values())
      if (!groupTags.contains(projectedTag))
        return false;
    // Without a bucket the query groups by tags alone, which is answered as one bucket per group
    if (!ungrouped && timeBucketAlias == null && groupTags.isEmpty())
      return false;
    if (groupTags.size() > TimeSeriesEngine.MAX_GROUP_COLUMNS)
      return false;
    if (timeBucketAlias != null && intervalStr == null)
      return false;

    // The grouping columns as the engine numbers them: among the columns that are not the timestamp, which is what a tag filter uses too
    final int[] groupColumns = new int[groupTags.size()];
    for (int g = 0; g < groupColumns.length; g++) {
      int nonTimestampIndex = 0;
      int found = -1;
      for (final ColumnDefinition column : columns) {
        if (column.getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
          continue;
        if (column.getName().equals(groupTags.get(g))) {
          // Only a dictionary-coded column can be grouped by id; any other tag stays on the generic path
          if (column.getCompressionHint() == TimeSeriesCodec.DICTIONARY)
            found = nonTimestampIndex;
          break;
        }
        nonTimestampIndex++;
      }
      if (found < 0)
        return false;
      groupColumns[g] = found;
    }

    // Parse interval (a query grouping by tags alone has none: one bucket per group)
    final long bucketIntervalMs;
    try {
      bucketIntervalMs = intervalStr != null ? SQLFunctionTimeBucket.parseInterval(intervalStr) : 0L;
    } catch (final IllegalArgumentException e) {
      return false;
    }

    // parseInterval() alone is not the whole contract: SQLFunctionTimeBucket.execute() applies a
    // 'must be a positive amount of time' guard to its RESULT (issue #6388), and this push-down read the
    // parser directly, so it skipped that guard. '0s' parses to 0, and the engine reads a non-positive
    // bucketIntervalMs as "one bucket over the whole range" - so the SAME query answered one row when it was
    // pushed down and threw when it was not. Bailing out here is what makes the two plans agree: the normal
    // aggregation path then evaluates ts.timeBucket() per row and raises that existing refusal (issue #7675).
    if (intervalStr != null && bucketIntervalMs <= 0)
      return false;

    // Same for the grid options: a malformed one is the generic path's to refuse, with the message the function gives
    final long bucketOffsetMs;
    try {
      bucketOffsetMs = intervalStr != null ? SQLFunctionTimeBucket.resolveOffset(bucketOptions, intervalStr, bucketIntervalMs) : 0L;
    } catch (final IllegalArgumentException e) {
      return false;
    }

    // Extract tag filter from WHERE clause for push-down
    final TagFilter tagFilter = extractTagFilter(info.flattenedWhereClause, columns, tsType.getTimestampColumn(), context);

    // Verify all WHERE conditions are consumed by push-down (time range, tag equality, or a range predicate on a numeric
    // field the field filter carries, issue #9612). If any other predicate remains (e.g., WHERE value > other), bail out to
    // avoid silently dropping it — the standard filter step will handle it instead.
    final boolean whereFullyConsumed = isTimeSeriesWhereFullyPushedDown(tsType, info, context, true)
        || isOrOfEqualitiesOnOneTag(tsType, info, context);
    if (info.flattenedWhereClause != null && !whereFullyConsumed)
      return false;
    // isOrOfEqualitiesOnOneTag consumes no field predicate, and extractFieldFilter builds none for an OR
    final FieldFilter pushedFieldFilter = info.flattenedWhereClause != null && info.flattenedWhereClause.size() == 1 ? fieldFilter : null;

    // Chain the push-down step
    if (ungrouped)
      plan.chain(new AggregateFromTimeSeriesStep(tsType, fromTs, toTs, requests, tagFilter, pushedFieldFilter, outputs, context));
    else if (groupTags.isEmpty())
      plan.chain(new AggregateFromTimeSeriesStep(tsType, fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs,
          timeBucketAlias, requestAliasToOutputAlias, tagFilter, pushedFieldFilter, null, null, null, context));
    else {
      // A projected tag points at its position among the grouping keys
      final List<AggregateFromTimeSeriesStep.OutputColumn> groupedOutputs = new ArrayList<>(outputs.size());
      for (final AggregateFromTimeSeriesStep.OutputColumn output : outputs)
        groupedOutputs.add(output.kind() == AggregateFromTimeSeriesStep.OutputColumn.Kind.TAG ?
            new AggregateFromTimeSeriesStep.OutputColumn(output.name(), output.kind(), groupTags.indexOf(projectedTags.get(output.name()))) :
            output);
      plan.chain(new AggregateFromTimeSeriesStep(tsType, fromTs, toTs, requests, bucketIntervalMs, bucketOffsetMs, timeBucketAlias,
          requestAliasToOutputAlias, tagFilter, pushedFieldFilter, groupColumns, groupTags.toArray(new String[0]), groupedOutputs, context));
    }

    // Null out the aggregate projections so handleProjections doesn't add duplicate steps
    info.preAggregateProjection = null;
    info.aggregateProjection = null;
    info.groupBy = null;
    info.projectionsCalculated = true;
    // The time range and tag filters are consumed by the push-down step
    info.whereClause = null;
    info.flattenedWhereClause = null;

    return true;
  }

  /**
   * Extracts a FunctionCall from an Expression if it's a simple function call.
   * Returns null if the expression is not a simple function call, including a call followed by a
   * modifier ({@code .method()}, {@code [index]}, {@code .field}): its value is not the call's value (#12799).
   */
  private static FunctionCall extractFunctionCall(final Expression expr) {
    final BaseExpression base = functionCallBase(expr);
    return base == null || base.modifier != null ? null : base.identifier.levelZero.functionCall;
  }

  /**
   * Same as {@link #extractFunctionCall(Expression)}, but also accepts a call followed by a modifier that only reshapes the
   * call's value: a chain of {@code .field} suffixes and of method calls whose arguments are record-free and hold no aggregate
   * ({@code .asString()}, {@code .format('HH')}). Such a modifier is applied to the aggregated value after the aggregation, so it
   * cannot change which rows the aggregate needs (#12799). Anything else (an index or range selector, a filter, a nested
   * projection, an argument that reads the record or aggregates) declines.
   */
  private static FunctionCall extractFunctionCallWithValueModifier(final Expression expr, final CommandContext context) {
    final BaseExpression base = functionCallBase(expr);
    if (base == null)
      return null;
    for (Modifier m = base.modifier; m != null; m = m.next) {
      if (m.squareBrackets || m.nestedProjection != null)
        return null;
      if (m.methodCall != null) {
        if (!m.methodCall.isEarlyCalculated(context))
          return null;
        for (final Expression param : m.methodCall.params)
          if (param.isAggregate(context))
            return null;
      } else if (m.suffix == null)
        return null;
    }
    return base.identifier.levelZero.functionCall;
  }

  private static BaseExpression functionCallBase(final Expression expr) {
    if (expr == null || expr.mathExpression == null)
      return null;
    if (!(expr.mathExpression instanceof BaseExpression base))
      return null;
    if (base.identifier == null || base.identifier.levelZero == null || base.identifier.levelZero.functionCall == null)
      return null;
    return base;
  }

  /**
   * Finds the index of a column by name in the timeseries column definitions.
   * Returns -1 if not found.
   */
  private static int findColumnIndex(final List<ColumnDefinition> columns, final String fieldName) {
    for (int i = 0; i < columns.size(); i++)
      if (columns.get(i).getName().equals(fieldName))
        return i;
    return -1;
  }

  private boolean handleTypeAsTargetWithIndexedFunction(final SelectExecutionPlan plan, final Set<String> filterClusters,
      final Identifier queryTarget, final QueryPlanningInfo info, final CommandContext context) {
    if (queryTarget == null)
      return false;

    final DocumentType typez = context.getDatabase().getSchema().getType(queryTarget.getStringValue());
    if (typez == null)
      throw new SchemaException("Type not found: " + queryTarget);

    if (info.flattenedWhereClause == null || info.flattenedWhereClause.isEmpty())
      return false;

    final List<InternalExecutionPlan> resultSubPlans = new ArrayList<>();

    boolean indexedFunctionsFound = false;
    // Decided before the branches are planned: it lets each of them take the rows the LIMIT needs (issue #10022)
    final boolean mergeByScore = branchesMergeByScore(typez, info, context);
    // Each branch then ends with the step that gives its rows their best $score (issue #11618)
    final boolean rescore = info.flattenedWhereClause.size() > 1 && !mergeByScore && rescoresTheBranches(typez, info, context);

    // An OR with a branch no index answers is one scan of the type with the whole WHERE: the branch needs the scan anyway, and
    // planning it as a union would read the type again for every such branch, plus an index search for each of the others,
    // only to deduplicate what the one scan returns once. Only when the scan reproduces what every index of the other branches
    // answers, which is what a key index (LSM_TREE, HASH) guarantees, see withoutKeyIndexes(): a FULL_TEXT index matches by the
    // analyzer's tokens, which the scan's own evaluation of the condition does not, so such a branch stays planned on its own
    final List<IndexSearchDescriptor> branchIndexes =
        info.flattenedWhereClause.size() > 1 ? plainBranchIndexes(typez, info, context) : null;
    if (branchIndexes != null && scanAnswersEveryBranch(branchIndexes))
      return false;

    int branchNo = 0;
    for (AndBlock block : info.flattenedWhereClause) {
      final int thisBranch = branchNo++;
      List<BinaryCondition> indexedFunctionConditions = block.getIndexedFunctionConditions(typez, context);

      indexedFunctionConditions = filterIndexedFunctionsWithoutIndex(indexedFunctionConditions, info.target, context);

      if (indexedFunctionConditions == null || indexedFunctionConditions.isEmpty()) {
        IndexSearchDescriptor bestIndex = branchIndexes != null ? branchIndexes.get(thisBranch)
            : findBestIndexFor(context, plannableIndexes(typez.getAllIndexes(true)), block, typez);
        if (bestIndex != null) {

          final FetchFromIndexStep step = FetchFromIndexStep.of(bestIndex, true, context);

          SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
              fetchLimitValue(context));
          subPlan.chain(step);
          List<Integer> filterClusterIds = null;
          if (filterClusters != null)
            filterClusterIds = classClustersFiltered(context.getDatabase(), typez, filterClusters);
          else
            filterClusterIds = typez.getBucketIds(true);

          subPlan.chain(new GetValueFromIndexEntryStep(context, filterClusterIds, looseScanFor(bestIndex, typez, filterClusters)));
          if (bestIndex.requiresDistinctStep()) {
            subPlan.chain(new DistinctExecutionStep(context));
          }
          // Use remaining condition (not covered by index) instead of the whole block, to avoid
          // re-applying index conditions (e.g. CONTAINSTEXT) as plain string filters that use
          // a different evaluation than the full-text index semantics.
          final BooleanExpression remaining = bestIndex.getRemainingCondition();
          if (remaining != null && !remaining.isEmpty()) {
            if (refersToLet(Collections.singletonList(remaining), info.perRecordLetClause)) {
              handleLet(subPlan, info, context);
            }
            subPlan.chain(new FilterStep(createWhereFrom(remaining), context));
          }
          if (rescore)
            subPlan.chain(rescoreStep(info, remaining != null && !remaining.isEmpty() && remaining.setsScore(context), context));
          resultSubPlans.add(subPlan);
        } else {
          FetchFromTypeExecutionStep step = new FetchFromTypeExecutionStep(typez.getName(), filterClusters, context, true);
          SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
              fetchLimitValue(context));
          subPlan.chain(step);
          if (!block.getSubBlocks().isEmpty()) {
            if (refersToLet(block.getSubBlocks(), info.perRecordLetClause)) {
              handleLet(subPlan, info, context);
            }
            subPlan.chain(new FilterStep(createWhereFrom(block), context));
          }
          if (rescore)
            subPlan.chain(rescoreStep(info, block.setsScore(context), context));
          resultSubPlans.add(subPlan);
        }
      } else {
        BinaryCondition blockCandidateFunction = null;
        for (BinaryCondition cond : indexedFunctionConditions) {
          if (!cond.allowsIndexedFunctionExecutionOnTarget(info.target, context)) {
            if (!cond.canExecuteIndexedFunctionWithoutIndex(info.target, context)) {
              throw new CommandExecutionException("Cannot execute " + block + " on " + queryTarget);
            }
          }
          if (blockCandidateFunction == null) {
            blockCandidateFunction = cond;
          } else {
            boolean thisAllowsNoIndex = cond.canExecuteIndexedFunctionWithoutIndex(info.target, context);
            boolean prevAllowsNoIndex = blockCandidateFunction.canExecuteIndexedFunctionWithoutIndex(info.target, context);
            if (!thisAllowsNoIndex && !prevAllowsNoIndex) {
              // none of the functions allow execution without index, so cannot choose one
              throw new CommandExecutionException(
                  "Cannot choose indexed function between " + cond + " and " + blockCandidateFunction
                      + ". Both require indexed execution");
            } else if (thisAllowsNoIndex && prevAllowsNoIndex) {
              // both can be calculated without index, choose the best one for index execution
              final long thisEstimate = cond.estimateIndexed(info.target, context);
              final long lastEstimate = blockCandidateFunction.estimateIndexed(info.target, context);
              if (thisEstimate > -1 && thisEstimate < lastEstimate) {
                blockCandidateFunction = cond;
              }
            } else if (prevAllowsNoIndex) {
              // choose current condition, because the other one can be calculated without index
              blockCandidateFunction = cond;
            }
          }
        }

        if (!blockCandidateFunction.executeIndexedFunctionAfterIndexSearch(info.target, context)) {
          block = block.copy();
          block.getSubBlocks().remove(blockCandidateFunction);
        }
        // The @rid conjuncts are decided by the function on its candidates' RIDs, before a record is loaded, instead of by
        // the filter after the fetch (issue #9909)
        final List<BooleanExpression> ridConditions = pushableRidConditions(block, info);
        if (!ridConditions.isEmpty()) {
          final AndBlock residual = new AndBlock();
          for (final BooleanExpression condition : block.getSubBlocks())
            if (!containsInstance(ridConditions, condition))
              residual.getSubBlocks().add(condition);
          block = residual;
        }
        // The property equalities the function may decide through an index before it loads a record (issue #11069). They stay
        // in the filter after the fetch, which answers a record no index listing decided
        final List<BinaryCondition> recordConditions = pushableRecordConditions(block, blockCandidateFunction, info);
        final IndexedFunctionPushdown.Order order = indexedFunctionRidOrder(blockCandidateFunction, info, context);
        // An OR splits the WHERE into branches whose rows are concatenated and deduplicated, so no branch alone knows how many
        // of its rows the LIMIT will take (issue #9895) - unless the branches are merged by score (issue #10022): a record
        // among the best n of the merge is among the best n of the branch that gives it its score, since every record ranked
        // above it there is ranked above it in the merge too
        final boolean limitable = (info.flattenedWhereClause.size() == 1 || mergeByScore) && coversWholeHierarchy(filterClusters, typez,
            info, ridConditions, context);
        final int functionLimit = limitable ?
            indexedFunctionRowLimit(blockCandidateFunction, block, recordConditions, info, order, context) :
            -1;
        // A condition besides the function's own can reject rows the limit counted: the plan may then pull past the limit
        final FetchFromIndexedFunctionStep step = new FetchFromIndexedFunctionStep(blockCandidateFunction, info.target,
            functionLimit, ridConditions, recordConditions, order,
            functionLimit > -1 && hasConditionBesides(block, blockCandidateFunction), context);
        // A caller that reads only a window of the rows (issue #12016) takes the rows of the first branch of its function only: the
        // branches of an OR are concatenated and deduplicated, so none of them alone knows how many of its rows the window takes
        if (limitable && functionLimit == -1 && info.flattenedWhereClause.size() == 1)
          step.boundByRowCap(indexedFunctionRowCapSkip(blockCandidateFunction, block, recordConditions, info, order, context));
        if (order != IndexedFunctionPushdown.Order.FUNCTION)
          // The function answers in the RID order the ORDER BY asks for, and nothing after the fetch reorders the rows
          info.orderApplied = true;
        else if (functionLimit > -1 && info.orderBy != null)
          // A limit is handed over with an ORDER BY only when it is exactly $score DESC (isOrderByScoreDescending), the order
          // the fetch produces its rows in: a sort would only drain the fetch past the rows the LIMIT takes, into the matches
          // the limit spared
          info.orderApplied = true;
        if (info.flattenedWhereClause.size() == 1) {
          plan.chain(step);
          plan.chain(new FilterByClustersStep(filterClusters, context));
          if (!block.getSubBlocks().isEmpty()) {
            if (refersToLet(block.getSubBlocks(), info.perRecordLetClause)) {
              handleLet(plan, info, context);
            }
            plan.chain(new FilterStep(createWhereFrom(block), context));
          }
        } else {
          SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
              fetchLimitValue(context));
          subPlan.chain(step);
          if (!block.getSubBlocks().isEmpty()) {
            // Same guard as every sibling branch: a residual that reads a per-record LET variable has to be filtered
            // downstream of the LET steps, or it is evaluated with the variable unset and drops every row of this
            // branch. This one was missing it (issue #7153).
            if (refersToLet(block.getSubBlocks(), info.perRecordLetClause)) {
              handleLet(subPlan, info, context);
            }
            subPlan.chain(new FilterStep(createWhereFrom(block), context));
          }
          if (rescore)
            subPlan.chain(rescoreStep(info, block.setsScore(context), context));
          resultSubPlans.add(subPlan);
        }
        indexedFunctionsFound = true;
      }
    }

    if (resultSubPlans.size() > 1) { // if resultSubPlans.size() == 1 the step was already chained (see above)
      if (mergeByScore) {
        // Best first across the branches, each record once, lazily: the ORDER BY $score DESC, if any, is already applied
        plan.chain(new MergeByScoreStep(resultSubPlans, context));
        plan.chain(new FilterByClustersStep(filterClusters, context));
        if (info.orderBy != null)
          info.orderApplied = true;
      } else {
        plan.chain(new ParallelExecStep(resultSubPlans, context));
        plan.chain(new FilterByClustersStep(filterClusters, context));
        plan.chain(new DistinctExecutionStep(context));
      }
      indexedFunctionsFound = true;
    }

    if (indexedFunctionsFound) {
      // WHERE condition already applied
      info.whereClause = null;
      info.flattenedWhereClause = null;
      return true;
    } else {
      return false;
    }
  }

  /**
   * The best index search of every branch of the WHERE's OR, in branch order (null for a branch no index answers), or null when a
   * branch calls an indexed function, which the per-branch planning handles itself.
   */
  private List<IndexSearchDescriptor> plainBranchIndexes(final DocumentType type, final QueryPlanningInfo info,
      final CommandContext context) {
    final List<TypeIndex> indexes = plannableIndexes(type.getAllIndexes(true));
    final List<IndexSearchDescriptor> result = new ArrayList<>(info.flattenedWhereClause.size());
    for (final AndBlock block : info.flattenedWhereClause) {
      final List<BinaryCondition> indexedFunctionConditions = filterIndexedFunctionsWithoutIndex(
          block.getIndexedFunctionConditions(type, context), info.target, context);
      if (indexedFunctionConditions != null && !indexedFunctionConditions.isEmpty())
        return null;
      result.add(indexes.isEmpty() ? null : findBestIndexFor(context, indexes, block, type));
    }
    return result;
  }

  /**
   * Whether one scan of the type filtered by the whole WHERE answers the OR whose branches {@link #plainBranchIndexes} planned: a
   * branch no index answers needs the scan anyway, and every index search of the other branches is through a key index, whose
   * answer the scan's evaluation of the condition reproduces exactly.
   */
  private static boolean scanAnswersEveryBranch(final List<IndexSearchDescriptor> branchIndexes) {
    boolean unindexedBranch = false;
    for (final IndexSearchDescriptor descriptor : branchIndexes)
      if (descriptor == null)
        unindexedBranch = true;
      else if (!isKeyIndex(descriptor.index))
        return false;
    return unindexedBranch;
  }

  /**
   * Whether the branches of the WHERE's OR, run one after the other and deduplicated, need the whole WHERE evaluated again on
   * each of their rows to set {@code $score} (issue #11618): a branch sets it, every indexed function of every branch can be
   * evaluated on a record, and no branch reads a per-record LET, which is evaluated inside the branches.
   */
  private static boolean rescoresTheBranches(final DocumentType type, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.whereClause == null)
      return false;
    boolean scored = false;
    for (final AndBlock block : info.flattenedWhereClause) {
      if (refersToLet(block.getSubBlocks(), info.perRecordLetClause))
        return false;
      final List<BinaryCondition> functions = block.getIndexedFunctionConditions(type, context);
      if (functions != null)
        for (final BinaryCondition function : functions)
          if (!function.canExecuteIndexedFunctionWithoutIndex(info.target, context))
            return false;
      scored |= block.setsScore(context);
    }
    return scored;
  }

  /**
   * The step that ends a branch of the WHERE's OR when the branches are rescored (issue #11618). The DISTINCT after the
   * branches keeps a record as the first branch to match served it, with the $score of that branch alone: the whole WHERE
   * gives it the best score of the arms it matches, the one MergeByScoreStep serves it with. As "WHERE OR true", which sets
   * the score and drops no row: an arm an index answered, as a full-text index answers CONTAINSTEXT, can disagree with the
   * same condition evaluated on the record. For the same reason the step keeps the branch's own score when it is higher.
   *
   * @param served whether the branch's last filter evaluated its scoring condition, so that $score holds the row's score
   */
  private static RescoreStep rescoreStep(final QueryPlanningInfo info, final boolean served, final CommandContext context) {
    final OrBlock rescore = new OrBlock();
    rescore.getSubBlocks().add(info.whereClause.getBaseExpression());
    rescore.getSubBlocks().add(BooleanExpression.TRUE);
    return new RescoreStep(createWhereFrom(rescore), served, context);
  }

  /**
   * Whether the branches of the WHERE's OR can be merged by score (issue #10022) - {@link MergeByScoreStep} - instead of run
   * one after the other, deduplicated and, for an {@code ORDER BY $score DESC}, sorted, which loads every match of every
   * branch before the first row. That takes:
   * <ul>
   *   <li>every branch fetched by a single indexed function that answers best first and sets {@code $score} to the score it
   *       ranked each record by ({@link BinaryCondition#indexedFunctionAnswersByScore}), evaluated again by the branch's
   *       filter, which is what sets it;</li>
   *   <li>nothing else in a branch's filter that could set {@code $score} to another value. Every function that sets it
   *       reads the database and so is not deterministic: a filter made of cacheable conditions only calls none of them. A
   *       per-record LET is evaluated in the branch as well, so a branch that reads one is not merged either;</li>
   *   <li>an order the merge produces: {@code ORDER BY $score DESC}, or none - then the merged rows are best first, as those
   *       of a single such condition are - and nothing that changes the rows before it: no UNWIND, expand, DISTINCT,
   *       GROUP BY or aggregate, whose answer the order of the branches cannot change.</li>
   * </ul>
   */
  private boolean branchesMergeByScore(final DocumentType type, final QueryPlanningInfo info, final CommandContext context) {
    if (info.flattenedWhereClause.size() < 2 || info.deferredLetWhereClause != null)
      return false;
    if (info.expand || info.unwind != null || info.distinct || info.groupBy != null || info.aggregateProjection != null)
      return false;
    if (info.orderBy != null && !isOrderByScoreDescending(info))
      return false;
    for (final AndBlock block : info.flattenedWhereClause) {
      final List<BinaryCondition> functions = filterIndexedFunctionsWithoutIndex(block.getIndexedFunctionConditions(type, context),
          info.target, context);
      if (functions == null || functions.size() != 1)
        return false;
      final BinaryCondition function = functions.getFirst();
      if (!function.indexedFunctionAnswersByScore(context) || !function.executeIndexedFunctionAfterIndexSearch(info.target, context))
        return false;
      // By identity, as the residual of indexedFunctionRowLimit: the function's condition is the very instance the block holds
      for (final BooleanExpression condition : block.getSubBlocks())
        if (condition != function && !condition.isCacheable())
          return false;
      if (refersToLet(block.getSubBlocks(), info.perRecordLetClause))
        return false;
    }
    return true;
  }

  /**
   * How many rows of an indexed function's answer the statement can consume, or -1 when that is not known to be a prefix of
   * the function's own best-first order (issue #9895). {@code SEARCH_INDEX(...) ... LIMIT n} returns n rows, but its
   * function used to score, sort and load every match first; with a limit it can keep only the best n.
   * <p>
   * That is only right when the rows the LIMIT takes are the first ones the function produces, so every condition below
   * excludes something that can drop, add or reorder a row between the fetch and the LIMIT:
   * <ul>
   *   <li>a residual filter other than the function's own condition, which the plan evaluates again on each row and which
   *       holds for every row the function returns - a filter could reject a row the limit counted. The exceptions are a
   *       property equality the function was handed to decide before the load ({@code recordConditions}, issue #11069): it
   *       keeps a match to the limit only when an index decided it, and leaves every other match to the filter; and any filter
   *       when the function {@link IndexableSQLFunction#continuesPastLimit() answers past its limit} (issue #12535), where the
   *       limit is only the start of its answer and the rows the filter rejects are replaced from past it, in the same order -
   *       unless the filter, or a per-record LET under an ORDER BY the fetch order replaces, may set {@code $score} itself
   *       ({@link #mayChangeScore}), which would give the rows another order than the function answers them in;</li>
   *   <li>UNWIND and expand, which turn one row into any number; DISTINCT, GROUP BY and aggregates, which fold rows;</li>
   *   <li>an ORDER BY other than {@code $score DESC}, the order the function produces its rows in, or than the
   *       {@code @rid} order it was asked to produce them in (issue #9909);</li>
   *   <li>a SKIP or LIMIT that cannot be evaluated at planning time. The plan is not cached (the fetch step is not
   *       cacheable), so a parameter is resolved for this execution only.</li>
   * </ul>
   * A bucket filter narrower than the target type (a {@code FROM BUCKET} target, partition pruning) is excluded by the
   * caller. The type filter that follows the fetch is the function's to respect: it is told the target and keeps the limit
   * only when every record it can return passes.
   */
  private static int indexedFunctionRowLimit(final BinaryCondition function, final AndBlock residual,
      final List<BinaryCondition> recordConditions, final QueryPlanningInfo info, final IndexedFunctionPushdown.Order order,
      final CommandContext context) {
    if (info.limit == null || !rowsKeepTheirOrderAfterTheFetch(info, order))
      return -1;
    // By identity: the residual is the planner's own block, or a copy of it made only to remove the function (and then
    // empty), so the function's condition is the very instance the block holds. A function that answers past its limit takes
    // the limit as where its answer starts: the filter can reject rows and the rows after them still come, in order.
    for (final BooleanExpression condition : residual.getSubBlocks())
      if (condition != function && !containsInstance(recordConditions, condition)
          && (!function.indexedFunctionContinuesPastLimit(context) || mayChangeScore(condition, context)))
        // a condition that sets $score itself would give the rows another order than the one the function answers them in
        return -1;
    // the fetch order replaces the ORDER BY $score DESC sort: nothing after the fetch may leave $score at another value
    if (info.orderBy != null && order == IndexedFunctionPushdown.Order.FUNCTION && mayRescoreRows(info, context))
      return -1;

    try {
      final int limit = info.limit.getValue(context);
      if (limit < 0)
        return -1;
      final int skip = info.skip == null ? 0 : info.skip.getValue(context);
      if (skip < 0)
        return -1;
      // SKIP is served out of the same rows, so the function has to produce both
      return Math.addExact(skip, limit);
    } catch (final RuntimeException e) {
      // SKIP/LIMIT depend on runtime state, or overflow: the function produces every row, as without a limit
      return -1;
    }
  }

  /** Whether {@code block} holds a condition other than {@code function}, by identity: a filter that follows the fetch. */
  private static boolean hasConditionBesides(final AndBlock block, final BinaryCondition function) {
    for (final BooleanExpression condition : block.getSubBlocks())
      if (condition != function)
        return true;
    return false;
  }

  /** Whether evaluating {@code condition} on a row may set {@code $score}, see {@link #mayRunScoringCall}. */
  private static boolean mayChangeScore(final BooleanExpression condition, final CommandContext context) {
    return condition.setsScore(context) || mayRunScoringCall(condition, context, true);
  }

  /**
   * Whether the per-record LET items or the projection, evaluated on every row after the fetch, may leave {@code $score} at
   * another value than the one the function gave the row: a LET that assigns {@code $score} itself, whatever its expression, or an
   * expression that may run a scoring call ({@link #mayRunScoringCall}). It matters when the fetch order replaces the sort: the
   * rows would then not be in the order of the {@code $score} the statement reads. A subquery of a LET or of the projection runs in
   * a context of its own, which {@code $score} never leaves, so it does not count as such (a scoring call inside it still does:
   * the walk cannot skip it, and the answer only costs the limit).
   */
  private static boolean mayRescoreRows(final QueryPlanningInfo info, final CommandContext context) {
    if (info.perRecordLetClause != null && info.perRecordLetClause.getItems() != null)
      for (final LetItem item : info.perRecordLetClause.getItems())
        if (withoutSigil(SCORE_VARIABLE).equals(withoutSigil(item.getVarName().getStringValue()))
            || (item.getExpression() != null && mayRunScoringCall(item.getExpression(), context, false)))
          return true;
    // the whole item, not only its expression: the items of a nested projection (x:{...}) are evaluated on every row as well
    if (info.projection != null && info.projection.getItems() != null)
      for (final ProjectionItem projected : info.projection.getItems())
        if (mayRunScoringCall(projected, context, false))
          return true;
    return false;
  }

  /**
   * Whether evaluating the expression or condition {@code root} on a row may set {@code $score}: a call that sets it anywhere
   * under it, not only at its top ({@code ifnull(SEARCH_INDEX(...), false) = true} runs the search too), or one the planner cannot
   * tell does not: a function or method the engine does not ship, {@code eval()}, whose condition is parsed only at run time,
   * {@code transform()}, which resolves the method it applies from its arguments at run time (so an application's method is
   * reached through it), or a nested statement ({@code statementsMayScore}). Answering "may" costs the limit, never a row, so every
   * doubt is one.
   */
  private static boolean mayRunScoringCall(final Object root, final CommandContext context, final boolean statementsMayScore) {
    return !SqlAstInspector.allNodesMatch(root, node -> {
      if (node instanceof Statement)
        return !statementsMayScore;
      if (node instanceof MethodCall call)
        return CorrelatedSubQueryCache.isTrustedMethod(call);
      if (!(node instanceof FunctionCall call))
        return true;
      if (call.getName() == null)
        return false;
      final String name = call.getName().getStringValue().toLowerCase(Locale.ENGLISH);
      if (!DefaultSQLFunctionFactory.getInstance().isBuiltIn(name) || SQLFunctionEval.NAME.equals(name))
        return false;
      try {
        final SQLFunction function = call.getSQLFunction(context);
        return function != null && !function.setsScore();
      } catch (final RuntimeException e) {
        // a function that cannot be built from its call (a wrong argument count, say) fails when the statement runs: the planner
        // keeps the old plan, whose evaluation raises it, instead of vouching for a call it cannot read
        return false;
      }
    });
  }

  /**
   * Issue #12016: the SKIP the rows of the row cap of a caller (see {@link com.arcadedb.query.ResultRowCapScope}) are counted after,
   * for an indexed function fetch the statement's own LIMIT does not bound, or {@code -1} when the cap cannot bound it: the statement
   * has a LIMIT of its own or a FACETS clause, or something between the fetch and the caller can drop, add or reorder a row (see
   * {@link #indexedFunctionRowLimit}). An {@code ORDER BY $score DESC} stays a sort of the rows the function produces: only a LIMIT
   * makes the fetch itself the order, and the plan does not depend on the cap.
   */
  private static int indexedFunctionRowCapSkip(final BinaryCondition function, final AndBlock residual,
      final List<BinaryCondition> recordConditions, final QueryPlanningInfo info, final IndexedFunctionPushdown.Order order,
      final CommandContext context) {
    if (info.facets != null || !rowsOfFunctionAreTheFirstOnesTheCallerTakes(function, residual, recordConditions, info, order))
      return -1;
    return rowCapSkip(info, context);
  }

  /**
   * Whether nothing between an indexed function fetch and the caller can drop, add or reorder a row, so that the rows the caller takes
   * are the first ones the function produces: the conditions {@link #indexedFunctionRowLimit} lists.
   */
  private static boolean rowsOfFunctionAreTheFirstOnesTheCallerTakes(final BinaryCondition function, final AndBlock residual,
      final List<BinaryCondition> recordConditions, final QueryPlanningInfo info, final IndexedFunctionPushdown.Order order) {
    if (!rowsKeepTheirOrderAfterTheFetch(info, order))
      return false;
    // By identity: the residual is the planner's own block, or a copy of it made only to remove the function (and then
    // empty), so the function's condition is the very instance the block holds
    for (final BooleanExpression condition : residual.getSubBlocks())
      if (condition != function && !containsInstance(recordConditions, condition))
        return false;
    return true;
  }

  /**
   * Whether the statement adds, folds or reorders no row between an indexed function fetch and its caller: no UNWIND, expand,
   * DISTINCT, GROUP BY or aggregate, no WHERE left for after a LET, and an ORDER BY (if any) that is the order the fetch answers in.
   */
  private static boolean rowsKeepTheirOrderAfterTheFetch(final QueryPlanningInfo info, final IndexedFunctionPushdown.Order order) {
    if (info.deferredLetWhereClause != null)
      return false;
    if (info.expand || info.unwind != null || info.distinct || info.groupBy != null || info.aggregateProjection != null)
      return false;
    return info.orderBy == null || order != IndexedFunctionPushdown.Order.FUNCTION || isOrderByScoreDescending(info);
  }

  /**
   * Whether the bucket filter chained after an indexed fetch keeps every record of {@code type} and its subtypes that the
   * fetch can return: a {@code FROM BUCKET} target or a partition-pruned type narrows it, and then it can drop rows a limit
   * counted. A bucket the {@code @rid} conditions decided by the fetch itself reject as a whole does not count: no record of
   * it comes out (issue #9909). The existing pruning by {@code @rid} range is what leaves those buckets out of the filter.
   * They are asked of the very conditions the fetch decides, resolved against this execution, which is the only one the
   * plan serves (the fetch step is not cacheable).
   */
  private boolean coversWholeHierarchy(final Set<String> filterClusters, final DocumentType type, final QueryPlanningInfo info,
      final List<BooleanExpression> ridConditions, final CommandContext context) {
    if (filterClusters == null)
      return true;
    final Schema schema = context.getDatabase().getSchema();
    final Set<Integer> filtered;
    if (filterClusters instanceof BucketIdSet byId)
      // by id, as the set holds them (issue #12758)
      filtered = new HashSet<>(byId.idList());
    else {
      filtered = new HashSet<>(filterClusters.size());
      for (final String bucketName : filterClusters)
        if (bucketName != null && schema.existsBucket(bucketName))
          filtered.add(schema.getBucketByName(bucketName).getFileId());
    }
    RIDFilter ridFilter = null;
    for (final Integer bucketId : type.getBucketIds(true)) {
      if (filtered.contains(bucketId))
        continue;
      if (ridFilter == null)
        ridFilter = planTimeRidFilter(ridConditions, context);
      if (ridFilter != null && !ridFilter.acceptsBucket(bucketId))
        continue;
      return false;
    }
    return true;
  }

  /** The pushed {@code @rid} conditions resolved for this execution, or null when there are none or they cannot be yet. */
  private static RIDFilter planTimeRidFilter(final List<BooleanExpression> ridConditions, final CommandContext context) {
    if (ridConditions.isEmpty())
      return null;
    try {
      return RIDFilter.resolve(ridConditions, context);
    } catch (final RuntimeException e) {
      // a variable a global LET computes after planning: the bucket filter keeps its say over the limit
      LogManager.instance().log(SelectExecutionPlanner.class, Level.FINE, "@rid conditions not resolvable at planning time", e);
      return null;
    }
  }

  /**
   * The conjuncts of {@code block} an indexed function can decide on its candidates' RIDs before it loads their records
   * (issue #9909): an {@code @rid} comparison or {@code [NOT] IN} (see {@link RIDFilter#isPushable}) whose right-hand side
   * is known before the fetch - a literal, a bound parameter, or a variable a global LET of the statement computes. They are
   * resolved at each execution, so the plan does not depend on this one's values.
   */
  private static List<BooleanExpression> pushableRidConditions(final AndBlock block, final QueryPlanningInfo info) {
    List<BooleanExpression> pushable = null;
    for (final BooleanExpression condition : block.getSubBlocks())
      if (RIDFilter.isPushable(condition) && isKnownBeforeFetch(condition, info)) {
        if (pushable == null)
          pushable = new ArrayList<>(2);
        pushable.add(condition);
      }
    return pushable == null ? List.of() : pushable;
  }

  /**
   * The conjuncts of {@code block} an indexed function may decide on its candidates through an index before it loads their
   * records (issue #11069): {@code property = value}, the property bare on the left and the value known before the fetch, as
   * for the {@code @rid} conditions. {@code WHERE SEARCH_INDEX(...) = true AND tenant = :t} used to load every match until
   * enough of them passed the filter, which for a restrictive tenant is nearly all of them. One conjunct per property: a
   * second one on the same property stays a plain filter. Whether an index can list the records, and whether the listing is
   * exact, is the search's to find out at each execution.
   */
  private static List<BinaryCondition> pushableRecordConditions(final AndBlock block, final BinaryCondition function,
      final QueryPlanningInfo info) {
    List<BinaryCondition> pushable = null;
    for (final BooleanExpression condition : block.getSubBlocks()) {
      if (condition == function || !(condition instanceof final BinaryCondition binary)
          || !(binary.getOperator() instanceof EqualsCompareOperator) || binary.getRight() == null)
        continue;
      final String property = RecordPredicateRidSet.propertyName(binary.getLeft());
      if (property == null || property.isEmpty() || property.charAt(0) == '@' || property.charAt(0) == '$'
          || !isKnownBeforeFetch(binary, info) || bindsProperty(pushable, property))
        continue;
      if (pushable == null)
        pushable = new ArrayList<>(2);
      pushable.add(binary);
    }
    return pushable == null ? List.of() : pushable;
  }

  private static boolean bindsProperty(final List<BinaryCondition> conditions, final String property) {
    if (conditions != null)
      for (final BinaryCondition condition : conditions)
        if (property.equals(RecordPredicateRidSet.propertyName(condition.getLeft())))
          return true;
    return false;
  }

  private static boolean isKnownBeforeFetch(final BooleanExpression condition, final QueryPlanningInfo info) {
    if (condition instanceof final BinaryCondition binary)
      return binary.getRight().isLiteral(true) || isVariableKnownBeforeFetch(binary.getRight().getMathExpression(), info);
    final InCondition in = (InCondition) condition;
    if (in.getRightParam() != null)
      return true;
    return in.getRightMathExpression().isLiteral(true) || isVariableKnownBeforeFetch(in.getRightMathExpression(), info);
  }

  /**
   * Whether {@code expression} is a bare variable that holds the same value for every row of the fetch: one a global LET of
   * the statement computes, which {@link #handleGlobalLet} chains ahead of the fetch. An allow-list rather than a list of
   * the variables that change: any other variable - a per-record LET, one the execution assigns per row or per traversal
   * step ($current, $score, $matched, $depth...), one set by the caller - keeps its condition in the filter after the
   * fetch, where it is right whatever it holds, and only the pushdown is lost.
   */
  private static boolean isVariableKnownBeforeFetch(final MathExpression expression, final QueryPlanningInfo info) {
    final String variable = variableName(expression);
    return variable != null && isGlobalLetVariable(variable, info);
  }

  /**
   * By identity: the pushed conditions were taken from this very block, and two conjuncts can be equal without being the
   * same one (a condition written twice is pushed twice and removed twice, which is still the same filter).
   */
  private static boolean containsInstance(final List<? extends BooleanExpression> conditions, final BooleanExpression condition) {
    for (final BooleanExpression c : conditions)
      if (c == condition)
        return true;
    return false;
  }

  /**
   * The order the indexed function is asked to produce its rows in (issue #9909): RID order when the statement orders by
   * {@code @rid} alone, the WHERE has a single block (the branches of an OR are merged after the fetch) and nothing between
   * the fetch and the ORDER BY changes the rows, and the function supports it. Then no sort runs, and a LIMIT stops the
   * loading after the rows it takes - what keyset pagination ({@code @rid > :cursor ... ORDER BY @rid LIMIT n}) needs.
   */
  private IndexedFunctionPushdown.Order indexedFunctionRidOrder(final BinaryCondition function, final QueryPlanningInfo info,
      final CommandContext context) {
    if (info.orderBy == null || info.flattenedWhereClause.size() != 1 || info.deferredLetWhereClause != null)
      return IndexedFunctionPushdown.Order.FUNCTION;
    if (info.expand || info.unwind != null || info.groupBy != null || info.aggregateProjection != null)
      return IndexedFunctionPushdown.Order.FUNCTION;
    final boolean ascending = isOrderByRidAsc(info);
    if (!ascending && !isOrderByRidDesc(info))
      return IndexedFunctionPushdown.Order.FUNCTION;
    if (!function.indexedFunctionSupportsRIDOrder(context))
      return IndexedFunctionPushdown.Order.FUNCTION;
    return ascending ? IndexedFunctionPushdown.Order.RID_ASC : IndexedFunctionPushdown.Order.RID_DESC;
  }

  /**
   * Whether the ORDER BY is exactly {@code $score DESC}, the order a scoring indexed function produces its rows in, and the
   * projection does not give {@code $score} another meaning. A name that is a projection alias is resolved through that
   * projection item, as {@link #resolveOrderByProperty} resolves it: {@code SELECT $score AS s ... ORDER BY s DESC} sorts by
   * the score, and so does {@code SELECT $score AS s ... ORDER BY $score DESC}, which the planner rewrites to the alias it
   * projects the key under ({@link #addOrderByProjections}) - while {@code SELECT n AS $score ... ORDER BY $score} does not
   * (issue #10022).
   */
  private static boolean isOrderByScoreDescending(final QueryPlanningInfo info) {
    if (info.orderBy.getItems() == null || info.orderBy.getItems().size() != 1)
      return false;
    final OrderByItem item = info.orderBy.getItems().getFirst();
    if (item.modifier != null || item.recordAttr != null || item.getDirectionParameter() != null
        || !OrderByItem.DESC.equalsIgnoreCase(item.getType()))
      return false;
    String sortedBy = item.expression != null ? item.expression.toString() : item.getAlias();
    if (sortedBy == null)
      return false;
    if (info.projection != null && info.projection.getItems() != null) {
      ProjectionItem match = null;
      for (final ProjectionItem projected : info.projection.getItems()) {
        if (projected.isAll() || !sortedBy.equals(projected.getProjectionAliasAsString()))
          continue;
        if (match != null)
          // two items under one name: which one the sort sees is not for the plan to guess
          return false;
        match = projected;
      }
      if (match != null) {
        if (match.getExpression() == null)
          return false;
        sortedBy = match.getExpression().toString();
      }
    }
    return SCORE_VARIABLE.equals(sortedBy);
  }

  /**
   * Whether any of {@code subBlocks} reads one of the variables {@code letClause} declares.
   * <p>
   * Read off the rendered condition rather than walked on the AST: a variable reference is not always the whole
   * expression ({@code #X:Y IN $brain} reads one), and there is no generic walker over the expression nodes to ask
   * instead. The names are compared whole, so a LET named {@code rel} is not found in {@code 'no relation'}
   * (issue #7153).
   * <p>
   * Compared with the leading {@code $} stripped from both sides: the grammar takes a LET name as a plain
   * identifier, so {@code LET brain = out(...)} and {@code LET $brain = out(...)} both declare the variable that
   * {@code $brain} reads, and only one of the two spellings carries the sigil.
   */
  private static boolean refersToLet(final List<BooleanExpression> subBlocks, final LetClause letClause) {
    if (subBlocks == null || letClause == null || letClause.getItems() == null || letClause.getItems().isEmpty())
      return false;

    for (final BooleanExpression exp : subBlocks) {
      final String rendered = exp.toString();
      for (final LetItem item : letClause.getItems()) {
        final String varName = item.getVarName().getStringValue();
        // A lifted sub-query's alias (_$$$SUBQUERY$$$_0) carries no leading sigil, so variableNamesIn() never reads it
        // whole: look for it as a word of its own, so that _$$$SUBQUERY$$$_1 is not found in _$$$SUBQUERY$$$_10 (issue #12287)
        if (SubQueryCollector.isGeneratedAlias(varName) && (mentionsWord(rendered, varName) || rendersLiftedSubquery(rendered, item)))
          return true;
      }
      for (final String name : variableNamesIn(rendered))
        for (final LetItem item : letClause.getItems())
          if (name.equals(withoutSigil(item.getVarName().getStringValue())))
            return true;
    }

    return false;
  }

  /**
   * Whether {@code rendered} holds the sub-query a generated LET alias was lifted from, written in place. A sub-query read
   * by {@code =}, {@code <}, a method such as {@code .size()} or a projection stays in the condition as itself and only
   * reads the alias when it runs (issue #13179), so the alias is never in the rendered text: a filter on
   * {@code (SELECT ... $parent.$current ...).size() > 0} was planned inside the index fetch, ahead of the LET computing it,
   * and read no value for every row (issue #12287). The text can only match too generously, which defers a filter behind
   * the LET: a plan, never a row.
   */
  private static boolean rendersLiftedSubquery(final String rendered, final LetItem item) {
    final Statement query = item.getQuery();
    return query != null && rendered.contains("(" + query + ")");
  }

  /**
   * Whether {@code word} occurs in {@code rendered} as a word of its own: neither the character before nor the one after
   * it can be part of an identifier. Quoted runs are not skipped: a literal that spells a generated alias is not
   * something a user writes, and reading one as a reference only defers a filter behind the LET (a plan, never a row).
   */
  static boolean mentionsWord(final String rendered, final String word) {
    int from = rendered.indexOf(word);
    while (from >= 0) {
      final int end = from + word.length();
      if ((from == 0 || !Character.isJavaIdentifierPart(rendered.charAt(from - 1)))
          && (end == rendered.length() || !Character.isJavaIdentifierPart(rendered.charAt(end))))
        return true;
      from = rendered.indexOf(word, from + 1);
    }
    return false;
  }

  private static String withoutSigil(final String variableName) {
    return variableName.startsWith("$") ? variableName.substring(1) : variableName;
  }

  /**
   * The context-variable names the rendered SQL mentions, each without its leading {@code $}: every sigil that
   * actually starts a name, and the name it starts - {@code $parent.$current.x} yields {@code parent} and
   * {@code current}. A {@code $} that starts nothing is a character inside a string literal, not a reference, which
   * is the whole point: {@code WHERE currency = 'US$'} used to read as "this condition depends on a LET" and cost
   * the statement a predicate pushdown, an edge-RID lookup, or an index (issue #7153).
   * <p>
   * Callers that only need to know whether ANY variable is mentioned test the result for emptiness. That is the
   * right question for a filter the planner wants to evaluate inside the fetch: {@code $current} and {@code $parent}
   * are no more available there than a per-record LET is.
   * <p>
   * Quoted runs - string literals and backtick-quoted identifiers - are skipped whole, so nothing inside one is
   * read as a reference. Erring here is one-directional by construction: a real {@code $name} always survives the
   * scan, so the answer can only ever be too generous, and too generous costs an optimisation rather than a row.
   * <p>
   * Package-private because {@link AbstractTraverseStep} asks it whether a TRAVERSE's WHILE or projection reads a variable, which is what
   * decides whether the walk depends on the depth a record is reached at (issue #15109). The same one-directional error holds
   * there: too generous costs a re-walk, never a row.
   */
  static List<String> variableNamesIn(final String rendered) {
    List<String> names = null;

    for (int i = 0; i < rendered.length(); ++i) {
      final char c = rendered.charAt(i);

      // A quoted run is data, not SQL: skip it whole rather than reading the names it may spell. WHERE note =
      // 'see $relation' names no variable, and a backtick-quoted `$relation` is a property whose name starts with
      // the character. Both used to read as a LET reference.
      if (c == '\'' || c == '"' || c == '`') {
        i = endOfQuotedRun(rendered, i);
        continue;
      }

      if (c != '$')
        continue;

      int end = i + 1;
      while (end < rendered.length() && Character.isJavaIdentifierPart(rendered.charAt(end)))
        ++end;

      if (end == i + 1)
        continue;

      if (names == null)
        names = new ArrayList<>(2);
      names.add(rendered.substring(i + 1, end));
      i = end - 1;
    }

    return names == null ? Collections.emptyList() : names;
  }

  /**
   * The index of the closing quote of the run {@code rendered.charAt(start)} opens, honouring backslash escapes, or
   * the last index of the string when the run is unterminated - which a rendered statement should never contain, and
   * which is answered this way so the caller's loop ends rather than reading the rest as SQL.
   */
  private static int endOfQuotedRun(final String rendered, final int start) {
    final char quote = rendered.charAt(start);

    for (int i = start + 1; i < rendered.length(); ++i) {
      final char c = rendered.charAt(i);
      if (c == '\\')
        ++i;
      else if (c == quote)
        return i;
    }

    return rendered.length() - 1;
  }

  private List<Integer> classClustersFiltered(final Database db, final DocumentType clazz, final Set<String> filterClusters) {
    final List<Integer> ids = clazz.getBucketIds(true);
    final List<Integer> filtered = new ArrayList<>();
    for (Integer id : ids) {
      // by id when the set holds them so (issue #12758)
      if (filterClusters instanceof BucketIdSet byId ? byId.containsId(id) : filterClusters.contains(db.getSchema().getBucketById(id).getName()))
        filtered.add(id);
    }

    return filtered;
  }

  private List<BinaryCondition> filterIndexedFunctionsWithoutIndex(final List<BinaryCondition> indexedFunctionConditions,
      final FromClause fromClause, final CommandContext context) {
    if (indexedFunctionConditions == null)
      return null;

    final List<BinaryCondition> result = new ArrayList<>();
    for (final BinaryCondition cond : indexedFunctionConditions) {
      if (cond.allowsIndexedFunctionExecutionOnTarget(fromClause, context))
        result.add(cond);
      else if (!cond.canExecuteIndexedFunctionWithoutIndex(fromClause, context))
        throw new CommandExecutionException("Cannot evaluate " + cond + ": no index defined");
    }
    return result;
  }

  /**
   * tries to use an index for sorting only. Also adds the fetch step to the execution plan
   *
   * @param plan    current execution plan
   * @param info    the query planning information
   * @param context the current context
   *
   * @return true if it succeeded to use an index to sort, false otherwise.
   */

  private boolean handleClassWithIndexForSortOnly(final SelectExecutionPlan plan, final Identifier queryTarget,
      final Set<String> filterClusters, final QueryPlanningInfo info, final CommandContext context) {

    final DocumentType typez = context.getDatabase().getSchema().getType(queryTarget.getStringValue());
    if (typez == null)
      throw new SchemaException("Type not found: " + queryTarget.getStringValue());

    for (final TypeIndex idx : plannableIndexes(typez.getAllIndexes(true))) {
      final List<String> indexFields;
      final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy;
      try {
        if (!idx.supportsOrderedIterations())
          continue;
        // A case-insensitive index iterates its folded keys, which is not the order of the values (issue #8700), and a DURATION
        // index iterates its keys by component, not by length (issue #14253)
        if (keysOrderOtherThanValues(idx))
          continue;
        indexFields = idx.getPropertyNames();
        nullStrategy = idx.getNullStrategy();
      } catch (final IndexException e) {
        // Dropped or rebuilt while reading it: not a candidate
        logSkippedIndex(idx, e);
        continue;
      }
      // A BY ITEM/KEY/VALUE property holds one entry per element and none for an empty collection: walked in order, the index
      // repeats the records with several elements and misses those with none, whichever of its properties is sorted on, and
      // the null sub-plan below only adds the records whose properties are all null (issue #12518)
      if (IndexSearchDescriptor.hasExpandedProperty(indexFields))
        continue;
      if (indexFields.size() < info.orderBy.getItems().size()) {
        continue;
      }
      boolean indexFound = true;
      String orderType = null;
      for (int i = 0; i < info.orderBy.getItems().size(); i++) {
        final OrderByItem orderItem = info.orderBy.getItems().get(i);
        final String indexField = indexFields.get(i);
        if (i == 0) {
          orderType = orderItem.getType();
        } else {
          if (orderType == null || !orderType.equals(orderItem.getType())) {
            indexFound = false;
            break;//ASC/DESC interleaved, cannot be used with index.
          }
        }
        if (!indexField.equals(resolveOrderByProperty(orderItem, info))) {
          indexFound = false;
          break;
        }
      }
      if (indexFound && orderType != null) {
        final boolean isAsc = OrderByItem.ASC.equals(orderType);

        List<Integer> filterClusterIds = null;
        if (filterClusters != null)
          filterClusterIds = BucketIdSet.idsOf(filterClusters, context.getDatabase().getSchema());

        // Check if the index has NULL_STRATEGY.INDEX - if so, NULLs are already in the index. The same goes when no record
        // can hold a null for the first indexed property: it is NOTNULL, or the WHERE clause filters nulls out (#8664)
        if (nullStrategy == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX || cannotHoldNull(typez, indexFields.getFirst(), info)) {
          // NULLs are indexed or there are none, just use the index directly
          plan.chain(new FetchFromIndexValuesStep((RangeIndex) idx, isAsc, context));
          plan.chain(new GetValueFromIndexEntryStep(context, filterClusterIds, null, null, true));
        } else {
          // NULLs are NOT in the index (SKIP or ERROR strategy)
          // We need to fetch records with NULL values separately and merge them with index results
          // NULL values should come first for ASC, last for DESC

          // Create sub-plan for fetching from index (sorted values)
          final SelectExecutionPlan indexPlan = new SelectExecutionPlan(context, 0);
          indexPlan.chain(new FetchFromIndexValuesStep((RangeIndex) idx, isAsc, context));
          indexPlan.chain(new GetValueFromIndexEntryStep(context, filterClusterIds, null, null, true));

          // Create sub-plan for fetching records where the indexed property IS NULL
          final SelectExecutionPlan nullPlan = new SelectExecutionPlan(context, 0);
          nullPlan.chain(new FetchFromTypeExecutionStep(queryTarget.getStringValue(), filterClusters, context, true));

          // A SKIP index drops a key only when EVERY indexed property is null, so a composite one holds the records whose
          // first property is null and a later one is not: the null scan is limited to the records the index does not hold,
          // or those would come back twice (#8978). For a single-property index that is just IS NULL on the property
          final AndBlock allNull = new AndBlock();
          for (final String propertyName : indexFields) {
            final IsNullCondition isNullCondition = new IsNullCondition();
            isNullCondition.setExpression(new Expression(new Identifier(propertyName)));
            allNull.getSubBlocks().add(isNullCondition);
          }
          final WhereClause nullWhereClause = new WhereClause();
          nullWhereClause.setBaseExpression(allNull);
          nullPlan.chain(new FilterStep(nullWhereClause, context));

          // Combine: for ASC, NULL records come first; for DESC, NULL records come last
          final List<InternalExecutionPlan> subPlans = new ArrayList<>();
          if (isAsc) {
            subPlans.add(nullPlan);
            subPlans.add(indexPlan);
          } else {
            subPlans.add(indexPlan);
            subPlans.add(nullPlan);
          }
          plan.chain(new ParallelExecStep(subPlans, context));
        }

        info.orderApplied = true;
        return true;
      }
    }
    return false;
  }

  /**
   * The record property an ORDER BY item sorts on, or null when it sorts on anything else (an expression, a computed
   * projection, a record attribute, a path). A name that is a projection alias is resolved through that projection item, so
   * {@code SELECT a AS c ... ORDER BY c} and the generated alias {@link #addOrderByProjections} gives an ORDER BY key the
   * projection does not hold both resolve to {@code a}, while {@code SELECT b AS a ... ORDER BY a} resolves to {@code b} and
   * not to the property {@code a} the alias shadows (#8811).
   */
  private static String resolveOrderByProperty(final OrderByItem item, final QueryPlanningInfo info) {
    final String name = item.getAlias();
    if (name == null || item.expression != null || item.getModifier() != null || item.getDirectionParameter() != null)
      return null;

    final Projection projection = info.projection;
    if (projection == null || projection.getItems() == null)
      return name;

    final ProjectionItem match = uniqueItemByAlias(projection, name);
    if (match == null)
      return name;
    if (match == AMBIGUOUS_ITEM)
      return null;
    final String resolved = baseIdentifierName(match);
    // What is computed on the records: the pre-aggregate projection, or the aggregation itself in a GROUP BY that is not split
    final Projection onRecords = info.preAggregateProjection != null ? info.preAggregateProjection
        : info.groupBy != null ? info.aggregateProjection : null;
    if (resolved == null || onRecords == null)
      return resolved;

    // The projection of an aggregated row (GROUP BY) holds the forwarded alias as a bare identifier: it names a column of that row,
    // not a stored property, and only resolves to one through the item that computes it on the records
    final ProjectionItem preMatch = uniqueItemByAlias(onRecords, resolved);
    return preMatch == null || preMatch == AMBIGUOUS_ITEM ? null : baseIdentifierName(preMatch);
  }

  /** Answered by {@link #uniqueItemByAlias} for two items under one name: which one the sort sees is not for the index to guess. */
  private static final ProjectionItem AMBIGUOUS_ITEM = new ProjectionItem();

  private static ProjectionItem uniqueItemByAlias(final Projection projection, final String alias) {
    if (projection.getItems() == null)
      return null;
    ProjectionItem match = null;
    for (final ProjectionItem projectionItem : projection.getItems()) {
      if (projectionItem.isAll() || !alias.equals(projectionItem.getProjectionAliasAsString()))
        continue;
      if (match != null)
        return AMBIGUOUS_ITEM;
      match = projectionItem;
    }
    return match;
  }

  private static String baseIdentifierName(final ProjectionItem item) {
    final Expression expression = item.getExpression();
    return expression != null && expression.isBaseIdentifier() ? expression.getDefaultAlias().getStringValue() : null;
  }

  /**
   * True when no record this query returns can have a null (or missing) value for {@code propertyName}: the property is
   * declared NOTNULL and MANDATORY, or every branch of the WHERE clause has a conjunct that a null cannot satisfy. Lets an
   * index-ordered read skip the full scan that would otherwise look for the records the index does not hold (#8664).
   * Only the shape {@code property <op> expression} is recognised (not {@code 5 < x}), and only the first indexed property is
   * considered: both fall back to the null sub-plan, which is always correct.
   */
  private static boolean cannotHoldNull(final DocumentType type, final String propertyName, final QueryPlanningInfo info) {
    if (everyRecordHoldsAValue(type, propertyName))
      return true;

    if (info.flattenedWhereClause == null || info.flattenedWhereClause.isEmpty())
      return false;

    for (final AndBlock branch : info.flattenedWhereClause) {
      boolean excludes = false;
      for (final BooleanExpression conjunct : branch.getSubBlocks())
        if (excludesNull(conjunct, propertyName)) {
          excludes = true;
          break;
        }
      if (!excludes)
        return false;
    }
    return true;
  }

  /**
   * True when every record a polymorphic read of {@code type} returns holds a non-null value for {@code propertyName}, so an index on it
   * holds every one of them: the type and every type below it resolve the name to a MANDATORY NOTNULL declaration. NOTNULL alone only
   * rejects an explicit null: a record that never sets the property is legal and is not in the index either (#8701). The read goes
   * down to the sub types, whose records are validated against the declaration THEY resolve: their own, or the one of the first super
   * type in their lineage that declares the name, which is not the queried type's when the sub type declares the name itself or
   * inherits it first from another super type (#14765). A sub type that inherits the queried type's declaration (#11701) passes.
   */
  public static boolean everyRecordHoldsAValue(final DocumentType type, final String propertyName) {
    return everyRecordHoldsAValue(type, propertyName, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static boolean everyRecordHoldsAValue(final DocumentType type, final String propertyName, final Set<DocumentType> visited) {
    if (!visited.add(type))
      return true;
    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    if (property == null || !property.isNotNull() || !property.isMandatory())
      return false;
    for (final DocumentType subType : type.getSubTypes())
      if (!everyRecordHoldsAValue(subType, propertyName, visited))
        return false;
    return true;
  }

  private static boolean excludesNull(final BooleanExpression conjunct, final String propertyName) {
    if (conjunct instanceof IsNotNullCondition notNull)
      return isPropertyReference(notNull.expression, propertyName);

    if (conjunct instanceof BinaryCondition binary) {
      final BinaryCompareOperator operator = binary.getOperator();
      // A comparison with a null operand is unknown, so a null row can never satisfy it (#8979)
      return operator.isUnknownOnNull() && isPropertyReference(binary.getLeft(), propertyName);
    }
    return false;
  }

  private static boolean isPropertyReference(final Expression expression, final String propertyName) {
    return expression != null && expression.isBaseIdentifier() && propertyName.equals(expression.getDefaultAlias().getStringValue());
  }

  /**
   * The condition {@code exp} written the way an index answers it, the indexed property on the left, or null when it is already
   * written so or has no such form (issue #12281). Only a form that selects the very records {@code exp} does is returned:
   * <ul>
   *   <li>{@code NOT (id <> 5)} is {@code id = 5}: {@code <>} is the negation of {@code =} and the property keeps the left side, so
   *   the two are the same function, and a comparison with a null operand is unknown and stays unknown under NOT;</li>
   *   <li>{@code NOT (NOT (id < 3))} is {@code id < 3}, in the same three-valued logic;</li>
   *   <li>{@code 5 = id} is {@code id = 5} and {@code :lo < id} is {@code id > :lo}, and {@code NOT (id >= 3)} is {@code id < 3}, but
   *   only when the value has the property's type. The scan evaluates the reversed form as its mirror, so {@code '10' > id} and
   *   {@code id < '10'} select the same records (issue #12921), but an index lookup of a value of another kind may decline where the
   *   scan answers (see {@code IndexedRangeQueryTest}), and a value the comparison cannot convert makes a range and its complement
   *   both false, so such a value keeps the scan.</li>
   * </ul>
   */
  private static BooleanExpression indexKeyForm(final BooleanExpression exp, final IndexSearchInfo info, final DocumentType clazz) {
    boolean negated = false;
    BooleanExpression unwrapped = exp;
    while (true) {
      if (unwrapped instanceof NotBlock not && not.sub != null) {
        if (not.negate)
          negated = !negated;
        unwrapped = not.sub;
      } else if (unwrapped instanceof ParenthesisBlock parenthesis && parenthesis.getSubElement() != null)
        unwrapped = parenthesis.getSubElement();
      else
        break;
    }
    if (!(unwrapped instanceof BinaryCondition condition))
      return null;

    final boolean propertyLeft = isPropertyReference(condition.getLeft(), info.getField());
    final boolean propertyRight = !propertyLeft && isPropertyReference(condition.getRight(), info.getField());
    // a plain comparison with the property first is what isIndexAware has already judged
    if (!propertyLeft && !propertyRight || propertyLeft && unwrapped == exp)
      return null;

    BinaryCompareOperator operator = condition.getOperator();
    if (negated)
      operator = complementOf(operator);
    if (operator != null && propertyRight)
      operator = mirrorOf(operator);
    if (operator == null)
      return null;

    // The operands change sides, or a range is complemented: each of them compares as the original only when the value is of the
    // property's type. An equality that keeps its operands (NOT (id <> v), a double negation) is the same function either way.
    final Expression value = propertyLeft ? condition.getRight() : condition.getLeft();
    if ((propertyRight || negated && operator.isRangeOperator()) && !valueHasPropertyType(value, info, clazz))
      return null;

    final BinaryCondition keyForm = new BinaryCondition();
    keyForm.setLeft((propertyLeft ? condition.getLeft() : condition.getRight()).copy());
    keyForm.setOperator(operator);
    keyForm.setRight(value.copy());
    return keyForm;
  }

  /**
   * {@code a op b} reads {@code b mirror a}, the mirror the comparison itself evaluates the reversed form with (issue #12921), or null
   * for an operator an index does not answer: only {@code =} and the ranges.
   */
  private static BinaryCompareOperator mirrorOf(final BinaryCompareOperator operator) {
    return operator instanceof EqualsCompareOperator || operator.isRangeOperator() ? operator.mirrored() : null;
  }

  /** The operator of {@code NOT (a op b)} written without the NOT, when it is one an index answers, else null. */
  private static BinaryCompareOperator complementOf(final BinaryCompareOperator operator) {
    return switch (operator) {
      case NeOperator ignored -> new EqualsCompareOperator();
      case NeqOperator ignored -> new EqualsCompareOperator();
      case LtOperator ignored -> new GeOperator();
      case GeOperator ignored -> new LtOperator();
      case GtOperator ignored -> new LeOperator();
      case LeOperator ignored -> new GtOperator();
      default -> null;
    };
  }

  /**
   * Whether {@code value}, computed with no record, has the type the property holds (a number for a numeric property, a string for
   * a STRING one): then a comparison converts nothing either way round. A parameter's value decides it, so the plan holds for that
   * binding only.
   * <p>
   * The value is read while planning only when it is a literal or a bound parameter, or arithmetic over them. Any other expression
   * that needs no record (a function call, {@code uuid()}, {@code sysdate()}, a user function) is {@link Expression#isEarlyCalculated}
   * too, and reading it here would invoke it once more than the statement asks for (issue #6179): such a value keeps the scan.
   */
  private static boolean valueHasPropertyType(final Expression value, final IndexSearchInfo info, final DocumentType clazz) {
    if (!value.isLiteral(true))
      return false;
    final Property property = clazz.getPolymorphicPropertyIfExists(info.getField());
    if (property == null || property.getType() == null)
      return false;
    if (!value.isLiteral())
      info.setPlanDependsOnValue();
    final Object v;
    try {
      v = value.execute((Result) null, info.getContext());
    } catch (final RuntimeException e) {
      // a value that cannot be computed (a missing parameter, a division by zero) is reported by the scan, as it always was
      return false;
    }
    return switch (property.getType()) {
      case BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL -> v instanceof Number;
      case STRING -> v instanceof String;
      default -> false;
    };
  }

  /**
   * True when every condition the index search leaves to the filter is on {@code sortKey} itself (a comparison, a BETWEEN, an IS
   * NOT NULL): the conditions an ordered walk of the sort key's index answers with its range, so it filters only on the equality.
   */
  private static boolean residualOnlyConstrainsSortKey(final BooleanExpression remaining, final String sortKey) {
    if (remaining == null)
      return true;
    if (remaining instanceof AndBlock and) {
      for (final BooleanExpression conjunct : and.getSubBlocks())
        if (!constrainsOnly(conjunct, sortKey))
          return false;
      return true;
    }
    return constrainsOnly(remaining, sortKey);
  }

  private static boolean constrainsOnly(final BooleanExpression condition, final String property) {
    final Expression subject;
    if (condition instanceof BinaryCondition binary)
      subject = binary.getLeft();
    else if (condition instanceof BetweenCondition between)
      subject = between.getFirst();
    else if (condition instanceof IsNotNullCondition notNull)
      subject = notNull.expression;
    else
      return false;
    return isPropertyReference(subject, property);
  }

  private boolean handleTypeAsTargetWithIndex(final SelectExecutionPlan plan, final Identifier targetType,
      final Set<String> filterBuckets, final QueryPlanningInfo info, final CommandContext context) {

    final List<ExecutionStepInternal> result = handleTypeAsTargetWithIndex(targetType.getStringValue(), filterBuckets, info,
        context, true);

    if (result != null) {
      result.forEach(plan::chain);
      // Normally null: the index search consumed the whole WHERE clause, or filtered what it left behind inside the
      // fetch plan. What survives here is the residual that reads a per-record LET variable, kept as the statement's
      // WHERE clause so that handleWhere() chains it after handleLet() (issue #7153).
      info.whereClause = info.deferredLetWhereClause;
      info.deferredLetWhereClause = null;
      info.flattenedWhereClause = null;
      return true;
    }

    final DocumentType typez = context.getDatabase().getSchema().getType(targetType.getStringValue());
    if (typez == null)
      throw new SchemaException("Cannot find type '" + targetType + "'");

    if (context.getDatabase().countType(typez.getName(), false) > 0 || typez.getSubTypes().isEmpty() || isDiamondHierarchy(typez))
      return false;

    final Collection<DocumentType> subTypes = typez.getSubTypes();

    // the middle types a sub type recorded are not read from their sub types alone when a sibling gives the index up
    final int recordedBefore = typesWithoutOwnRecords == null ? 0 : typesWithoutOwnRecords.size();
    final List<InternalExecutionPlan> subTypePlans = new ArrayList<>();
    for (final DocumentType subType : subTypes) {
      final List<ExecutionStepInternal> subSteps = subTypeIndexSteps(subType, subTypes.size(), filterBuckets, info, context);
      if (subSteps == null || subSteps.isEmpty()) {
        if (typesWithoutOwnRecords != null)
          typesWithoutOwnRecords.subList(recordedBefore, typesWithoutOwnRecords.size()).clear();
        return false;
      }

      final SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
          fetchLimitValue(context));
      subSteps.forEach(x -> subPlan.chain(x));
      subTypePlans.add(subPlan);
    }
    if (!subTypePlans.isEmpty()) {
      plan.chain(new ParallelExecStep(subTypePlans, context));
      noOwnRecords(typez);
      return true;
    }
    return false;
  }

  /**
   * Records that the plan reads {@code type} from its sub types alone, which holds only while the type has no record of its own:
   * the plan is still cached, and a copy taken from the cache is checked for it (issue #14905).
   */
  private void noOwnRecords(final DocumentType type) {
    if (typesWithoutOwnRecords == null)
      typesWithoutOwnRecords = new ArrayList<>(2);
    final String name = type.getName();
    if (!typesWithoutOwnRecords.contains(name))
      typesWithoutOwnRecords.add(name);
  }

  /**
   * Checks if a class is the top of a diamond hierarchy.
   */
  private boolean isDiamondHierarchy(final DocumentType typez) {
    final Set<DocumentType> traversed = new HashSet<>();
    final List<DocumentType> stack = new ArrayList<>();
    stack.add(typez);
    while (!stack.isEmpty()) {
      final DocumentType current = stack.removeFirst();
      traversed.add(current);
      for (final DocumentType sub : current.getSubTypes()) {
        if (traversed.contains(sub))
          return true;

        stack.add(sub);
        traversed.add(sub);
      }
    }
    return false;
  }

  private List<ExecutionStepInternal> handleTypeAsTargetWithIndexRecursive(final String targetType, final Set<String> filterBuckets,
      final QueryPlanningInfo info, final CommandContext context) {
    List<ExecutionStepInternal> result = handleTypeAsTargetWithIndex(targetType, filterBuckets, info, context, false);
    if (result == null) {
      result = new ArrayList<>();
      final DocumentType typez = context.getDatabase().getSchema().getType(targetType);
      if (typez == null)
        throw new SchemaException("Cannot find class " + targetType);

      if (context.getDatabase().countType(typez.getName(), false) != 0 || typez.getSubTypes().size() == 0 || isDiamondHierarchy(
          typez))
        return null;

      final Collection<DocumentType> subTypes = typez.getSubTypes();

      final List<InternalExecutionPlan> subTypePlans = new ArrayList<>();
      for (final DocumentType subType : subTypes) {
        final List<ExecutionStepInternal> subSteps = subTypeIndexSteps(subType, subTypes.size(), filterBuckets, info, context);
        if (subSteps == null || subSteps.isEmpty()) {
          return null;
        }
        final SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
            fetchLimitValue(context));
        subSteps.forEach(subPlan::chain);
        subTypePlans.add(subPlan);
      }
      if (!subTypePlans.isEmpty()) {
        result.add(new ParallelExecStep(subTypePlans, context));
        noOwnRecords(typez);
      }
    }
    return result.isEmpty() ? null : result;
  }

  /**
   * The index plan of one of {@code siblings} sub types. The rows of several sub types are concatenated one sub type after the
   * other, so none of their index searches may claim the ORDER BY: each is in order, their concatenation is not (issue #14910).
   */
  private List<ExecutionStepInternal> subTypeIndexSteps(final DocumentType subType, final int siblings,
      final Set<String> filterBuckets, final QueryPlanningInfo info, final CommandContext context) {
    final boolean concatenated = info.subTypesConcatenated;
    info.subTypesConcatenated = concatenated || siblings > 1;
    try {
      return handleTypeAsTargetWithIndexRecursive(subType.getName(), filterBuckets, info, context);
    } finally {
      info.subTypesConcatenated = concatenated;
    }
  }

  /**
   * @param allowDeferredLetFilter whether a residual condition that reads a per-record LET variable may be deferred to
   *                               the statement's WHERE clause. Only the single, top-level target can do that: there
   *                               is one WHERE clause to defer into, so a per-sub-type residual has to give the
   *                               index up instead (issue #7153).
   */
  private List<ExecutionStepInternal> handleTypeAsTargetWithIndex(final String targetType, final Set<String> filterBuckets,
      final QueryPlanningInfo info, final CommandContext context, final boolean allowDeferredLetFilter) {
    if (info.flattenedWhereClause == null || info.flattenedWhereClause.isEmpty())
      return null;

    final DocumentType typez = context.getDatabase().getSchema().getType(targetType);
    if (typez == null)
      throw new SchemaException("Cannot find type " + targetType);

    final List<TypeIndex> indexes = plannableIndexes(typez.getAllIndexes(true));

    if (indexes.isEmpty())
      return null;

    // Fix for issue #2695: If any OR branch cannot be optimized with an index,
    // we must fall back to a full scan. Otherwise, those branches would be silently
    // ignored, causing incomplete query results (e.g., DELETE only deleting some records).
    // The search stops at the first such branch: the branches after it are not planned for nothing (issue #12976)
    List<IndexSearchDescriptor> indexSearchDescriptors = new ArrayList<>(info.flattenedWhereClause.size());
    for (final AndBlock block : info.flattenedWhereClause) {
      final IndexSearchDescriptor descriptor = findBestIndexFor(context, indexes, block, typez);
      if (descriptor == null)
        return null; // some blocks could not be managed with an index, fall back to full scan
      indexSearchDescriptors.add(descriptor);
    }

    // A keyset page (WHERE e = ? AND k > :after ORDER BY k LIMIT n) can cost less walking k's index in order (issue #11700)
    if (allowDeferredLetFilter && indexSearchDescriptors.size() == 1) {
      final IndexSearchDescriptor orderedWalk = cheaperOrderedWalk(indexSearchDescriptors.getFirst(), indexes,
          info.flattenedWhereClause.getFirst(), typez, info, context);
      if (orderedWalk == WALK_WHOLE_ORDER_INDEX)
        // No condition on the sort key reaches its index: handleClassWithIndexForSortOnly() walks the whole index in order and
        // handleWhere() filters what it returns
        return null;
      if (orderedWalk != null)
        indexSearchDescriptors = List.of(orderedWalk);
    }

    List<IndexSearchDescriptor> optimumIndexSearchDescriptors =
        commonFactor(indexSearchDescriptors);

    return executionStepFromIndexes(filterBuckets, typez, info, context, optimumIndexSearchDescriptors,
        allowDeferredLetFilter);
  }

  /** What {@link #cheaperOrderedWalk} answers when the whole index of the sort key is to be walked in order. */
  private static final IndexSearchDescriptor WALK_WHOLE_ORDER_INDEX = new IndexSearchDescriptor();

  /**
   * Weighs the index search {@code chosen} against walking the index of the sort key in order, for a statement that keeps the first
   * rows of a single sort key: {@code WHERE e = ? AND k > :after ORDER BY k LIMIT n}, the page of a keyset walk (issue #11700).
   * <p>
   * The search reads the m entries the equality matches, then sorts them to keep n. The ordered walk needs no sort and stops at the
   * n-th row that passes the equality: at its selectivity m / N, in a type of N records, it reads about n * N / m entries. It is
   * chosen only when that is under half of m. The margin covers two things the entry counts leave out: the search loads its rows in
   * physical order and in parallel (see GetValueFromIndexEntryStep), which costs less per row than the walk's loads in key order,
   * and the estimate assumes that the matches spread evenly along the sort key. A walk whose matches gather at the far end of the
   * range reads up to all of it, where the search never reads more than m. Taken together the walk wins when m * m &gt; 2 * n * N,
   * so the matches are counted only up to one past that point: about sqrt(2 * n * N) index entries, and no record, per planning.
   * <p>
   * The current plan is kept without a LIMIT, with several sort keys or a sort on an expression, with an aggregation, when the search
   * already returns the rows in order (a composite index on (e, k)), when no index leads with the sort key, and when the matches
   * of the search cannot be counted from the statement (anything but equalities, or one IN, on literals and bound parameters, or a
   * range of the one property of the index, issue #12283).
   *
   * @return the search on the sort key's index, {@link #WALK_WHOLE_ORDER_INDEX} when no condition on the sort key reaches its
   * index, or null to keep {@code chosen}
   */
  private IndexSearchDescriptor cheaperOrderedWalk(final IndexSearchDescriptor chosen, final List<TypeIndex> indexes,
      final AndBlock block, final DocumentType type, final QueryPlanningInfo info, final CommandContext context) {
    final String sortKey = singleSortKey(info);
    if (sortKey == null)
      return null;
    try {
      if (chosen.keyCondition instanceof AndBlock key && fullySorted(info, key, chosen.getIndex(), context))
        return null;
    } catch (final IndexException e) {
      logSkippedIndex(chosen.getIndex(), e);
      return null;
    }
    // The estimate below counts only the entries of the equality: a residual condition on anything but the sort key filters the
    // walk further, by a fraction the planner does not know, and can make it read up to the whole index for one page
    if (!residualOnlyConstrainsSortKey(chosen.getRemainingCondition(), sortKey))
      return null;

    final long rows = rowsToReturn(info, context);
    if (rows <= 0)
      return null;

    IndexSearchDescriptor walk = null;
    int walkProperties = 0;
    boolean leadingIndexFound = false;
    boolean nullsIndexed = true;
    boolean expandedLeadingIndex = false;
    for (final TypeIndex index : indexes) {
      try {
        if (!index.supportsOrderedIterations() || keysOrderOtherThanValues(index))
          continue;
        final List<String> properties = index.getPropertyNames();
        if (!sortKey.equals(properties.getFirst()))
          continue;
        // A BY ITEM/KEY/VALUE property holds one entry per element and none for an empty collection: walked, the index repeats
        // records and misses others. The whole-index walk could pick it, so its presence keeps the current plan there too
        if (IndexSearchDescriptor.hasExpandedProperty(properties)) {
          expandedLeadingIndex = true;
          continue;
        }
        leadingIndexFound = true;
        if (index.getNullStrategy() != LSMTreeIndexAbstract.NULL_STRATEGY.INDEX)
          nullsIndexed = false;
        final IndexSearchDescriptor candidate = buildIndexSearchDescriptor(context, index, block, type);
        if (candidate == null || !(candidate.keyCondition instanceof AndBlock key) || key.getSubBlocks().size() != 1
            || candidate.requiresMultipleIndexLookups() || !fullySorted(info, key, index, context))
          continue;
        // the fewer properties the index holds, the more entries a page fits in
        if (walk == null || properties.size() < walkProperties) {
          walk = candidate;
          walkProperties = properties.size();
        }
      } catch (final IndexException e) {
        logSkippedIndex(index, e);
      }
    }
    // A walk of the whole index also scans the type for the records the index does not hold, unless none can be returned. Sorted
    // descending, those records come last (handleClassWithIndexForSortOnly): the scan runs only once the walk has run out, and the
    // walk that stops at the LIMIT never reaches it (issue #12283)
    if (walk == null && (!leadingIndexFound || expandedLeadingIndex
        || !(nullsIndexed || cannotHoldNull(type, sortKey, info) || OrderByItem.DESC.equals(info.orderBy.getItems().getFirst().getType()))))
      return null;

    // The choice reads the size of the data and the values bound to the statement: like rewriteDistinctAsGroupBy(), the plan is
    // made again for every execution, so that a type that grows or a parameter bound to another value is weighed again
    planDependsOnInputParameters = true;

    final long typeRecords = context.getDatabase().countType(type.getName(), true);
    final double breakEven = Math.sqrt(2.0 * rows * typeRecords);
    if (breakEven >= typeRecords)
      // the search cannot match more records than the type holds
      return null;

    final long matches = countMatchingEntries(chosen, (long) breakEven + 1, context);
    if (matches <= 0)
      return null;
    // the walk reads about rows * typeRecords / matches entries and is taken when that is less than half the matches, so when
    // matches * matches > 2 * rows * typeRecords: compared unrounded, since a count stopped at the cap is just past the break-even
    // and a walk estimate rounded up reached half of it
    if (2.0 * rows * typeRecords >= (double) matches * matches)
      return null;
    return walk != null ? walk : WALK_WHOLE_ORDER_INDEX;
  }

  /**
   * The property of the only ORDER BY item of a statement whose first rows are its answer, or null: no LIMIT, an ORDER BY of
   * several items or on anything but a property, or rows that are aggregated, deduplicated or multiplied before the ORDER BY.
   */
  private static String singleSortKey(final QueryPlanningInfo info) {
    if (info.orderApplied || info.limit == null || info.orderBy == null || info.orderBy.getItems() == null
        || info.orderBy.getItems().size() != 1)
      return null;
    if (info.aggregateProjection != null || info.groupBy != null || info.distinct || info.expand || info.unwind != null)
      return null;
    return resolveOrderByProperty(info.orderBy.getItems().getFirst(), info);
  }

  /** The rows the statement reads before its LIMIT stops it (SKIP included), or -1 when that is not known at planning time. */
  private static long rowsToReturn(final QueryPlanningInfo info, final CommandContext context) {
    try {
      final int limit = info.limit.getValue(context);
      final int skip = info.skip != null ? info.skip.getValue(context) : 0;
      return limit <= 0 ? -1 : (long) limit + Math.max(0, skip);
    } catch (final RuntimeException e) {
      // a LIMIT or SKIP read from a variable is not known yet
      return -1;
    }
  }

  /**
   * How many entries the index search reads, counted up to {@code cap}, or -1 when the statement does not tell: its key has to be
   * made of equalities on literals and bound parameters, of one IN on a literal list or a bound parameter, or of a range of the one
   * property of the index (issue #12283).
   */
  private static long countMatchingEntries(final IndexSearchDescriptor search, final long cap, final CommandContext context) {
    if (!(search.getIndex() instanceof TypeIndex index))
      return -1;
    if (isRangeSearch(search)) {
      try {
        return countRangeEntries(search, index, cap, context);
      } catch (final IndexException e) {
        // dropped or rebuilt while counting: no estimate
        return -1;
      } catch (final RuntimeException e) {
        if (TypeIndex.isStaleRead(index, e))
          return -1;
        throw e;
      }
    }
    if (search.additionalRangeCondition != null)
      return -1;

    final List<BooleanExpression> blocks = search.getSubBlocks();
    final List<Object[]> keys = new ArrayList<>();
    try {
      final List<String> properties = index.getPropertyNames();
      if (IndexSearchDescriptor.hasExpandedProperty(properties))
        return -1;

      // p IS NOT NULL reads the whole index (issue #12285)
      if (blocks.size() == 1 && blocks.getFirst() instanceof IsNotNullCondition)
        return countAllEntries(index, cap);

      if (blocks.size() == 1 && properties.size() == 1 && blocks.getFirst() instanceof InCondition in) {
        if (in.getRightParam() == null && (in.getRightMathExpression() == null || !in.getRightMathExpression().isLiteral(true)))
          return -1;
        if (!(in.evaluateRight((Result) null, context) instanceof Collection<?> values))
          return -1;
        // A repeated value, or two values the index reads as one key (IN (9, '9')), is one seek at execution
        // (FetchFromIndexStep.sortSeeksInIndexOrder drops the repeats): counted once
        final byte[] keyTypes = index.getBinaryKeyTypes();
        final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
        final BinaryComparator comparator = database.getSerializer().getComparator();
        for (final Object value : values) {
          if (value == null)
            return -1;
          keys.add(FetchFromIndexStep.normaliseToIndexKey(database, new Object[] { value }, keyTypes, index.getMetadata()));
        }
        try {
          keys.sort((a, b) -> comparator.compare(a[0], keyTypes[0], b[0], keyTypes[0]));
        } catch (final IllegalArgumentException e) {
          // values of types the index cannot compare: no estimate
          return -1;
        }
        int distinct = 0;
        for (final Object[] key : keys)
          if (distinct == 0 || comparator.compare(keys.get(distinct - 1)[0], keyTypes[0], key[0], keyTypes[0]) != 0)
            keys.set(distinct++, key);
        keys.subList(distinct, keys.size()).clear();
      } else {
        final Object[] key = new Object[blocks.size()];
        for (int i = 0; i < key.length; i++) {
          if (!(blocks.get(i) instanceof BinaryCondition condition) || !(condition.getOperator() instanceof EqualsCompareOperator))
            return -1;
          final Expression right = condition.getRight();
          if (!right.isLiteral() && !isBareInputParameter(right))
            return -1;
          key[i] = right.execute((Result) null, context);
          if (key[i] == null || MultiValue.isMultiValue(key[i]))
            return -1;
        }
        keys.add(key);
      }

      final boolean fullKey = blocks.size() == properties.size();
      long entries = 0;
      for (final Object[] key : keys) {
        if (fullKey) {
          // A record lives in one bucket, so the sub-indexes of the buckets hold disjoint entries: counted one by one, they spare
          // the set TypeIndex.get() merges them into
          for (final Index bucketIndex : index.getIndexesByKeys(key)) {
            entries += countUpTo(bucketIndex.get(key, (int) Math.min(Integer.MAX_VALUE, cap - entries)), cap - entries);
            if (entries >= cap)
              return entries;
          }
        } else {
          entries += countUpTo(index.range(true, key, true, key, true), cap - entries);
          if (entries >= cap)
            return entries;
        }
      }
      return entries;
    } catch (final IndexException e) {
      // dropped or rebuilt while counting: no estimate
      return -1;
    } catch (final RuntimeException e) {
      // the same, read as the page manager's "File with id n was not found" when a drop deletes the files under the cursor
      if (TypeIndex.isStaleRead(index, e))
        return -1;
      throw e;
    }
  }

  /** Whether {@code search} reads a range of one property: a comparison or a BETWEEN, with the other bound when there is one. */
  private static boolean isRangeSearch(final IndexSearchDescriptor search) {
    final List<BooleanExpression> blocks = search.getSubBlocks();
    return blocks.size() == 1 && (blocks.getFirst() instanceof BetweenCondition
        || blocks.getFirst() instanceof BinaryCondition condition && condition.getOperator().isRangeOperator());
  }

  /**
   * The entries between the bounds of a range search, counted up to {@code cap}, or -1 when they are not known at planning time:
   * the index has to hold that one property, and every bound has to be a literal or a bound parameter of a type the index compares.
   */
  private static long countRangeEntries(final IndexSearchDescriptor search, final TypeIndex index, final long cap,
      final CommandContext context) {
    final List<String> properties = index.getPropertyNames();
    if (properties.size() != 1 || IndexSearchDescriptor.hasExpandedProperty(properties))
      return -1;

    final List<BooleanExpression> conditions = new ArrayList<>(2);
    conditions.add(search.getSubBlocks().getFirst());
    if (search.additionalRangeCondition != null)
      conditions.add(search.additionalRangeCondition);

    Object lower = null;
    Object upper = null;
    boolean lowerInclusive = false;
    boolean upperInclusive = false;
    for (final BooleanExpression condition : conditions) {
      if (condition instanceof BetweenCondition between) {
        if (lower != null || upper != null)
          return -1;
        lower = rangeBoundValue(between.getSecond(), context);
        upper = rangeBoundValue(between.getThird(), context);
        lowerInclusive = upperInclusive = true;
      } else if (condition instanceof BinaryCondition comparison) {
        final Object value = rangeBoundValue(comparison.getRight(), context);
        switch (comparison.getOperator()) {
          case GtOperator ignored -> {
            if (lower != null)
              return -1;
            lower = value;
          }
          case GeOperator ignored -> {
            if (lower != null)
              return -1;
            lower = value;
            lowerInclusive = true;
          }
          case LtOperator ignored -> {
            if (upper != null)
              return -1;
            upper = value;
          }
          case LeOperator ignored -> {
            if (upper != null)
              return -1;
            upper = value;
            upperInclusive = true;
          }
          default -> {
            return -1;
          }
        }
      } else
        return -1;
      if (lower == NO_BOUND || upper == NO_BOUND)
        return -1;
    }

    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    final byte[] keyTypes = index.getBinaryKeyTypes();
    try {
      final Object[] from = lower == null ? null : FetchFromIndexStep.normaliseToIndexKey(database, new Object[] { lower }, keyTypes,
          index.getMetadata());
      final Object[] to = upper == null ? null : FetchFromIndexStep.normaliseToIndexKey(database, new Object[] { upper }, keyTypes,
          index.getMetadata());
      if (from == null && to == null)
        return countUpTo(index.iterator(true), cap);
      if (to == null)
        return countUpTo(index.iterator(true, from, lowerInclusive), cap);
      return countUpTo(index.range(true, from, lowerInclusive, to, upperInclusive), cap);
    } catch (final IllegalArgumentException | ClassCastException e) {
      // a bound of a type the index cannot compare: no estimate
      return -1;
    }
  }

  /** What {@link #rangeBoundValue} answers for a bound not known at planning time. */
  private static final Object NO_BOUND = new Object();

  /** The value of a range bound written as a literal or a bound parameter, or {@link #NO_BOUND}. */
  private static Object rangeBoundValue(final Expression bound, final CommandContext context) {
    if (bound == null || !bound.isLiteral() && !isBareInputParameter(bound))
      return NO_BOUND;
    final Object value = bound.execute((Result) null, context);
    return value == null || MultiValue.isMultiValue(value) ? NO_BOUND : value;
  }

  private static long countUpTo(final IndexCursor cursor, final long max) {
    try (cursor) {
      long entries = 0;
      while (entries < max && cursor.hasNext()) {
        cursor.next();
        ++entries;
      }
      return entries;
    }
  }

  private List<ExecutionStepInternal> executionStepFromIndexes(final Set<String> filterClusters, final DocumentType clazz,
      final QueryPlanningInfo info, final CommandContext context, final List<IndexSearchDescriptor> optimumIndexSearchDescriptors,
      final boolean allowDeferredLetFilter) {
    List<ExecutionStepInternal> result;
    if (optimumIndexSearchDescriptors.size() == 1) {
      final IndexSearchDescriptor desc = optimumIndexSearchDescriptors.getFirst();
      result = new ArrayList<>();

      final Boolean orderAsc = getOrderDirection(info);
      result.add(
          FetchFromIndexStep.of(desc, !Boolean.FALSE.equals(orderAsc), context));

      List<Integer> filterClusterIds = null;
      if (filterClusters != null) {
        filterClusterIds = classClustersFiltered(context.getDatabase(), clazz, filterClusters);
      } else {
        filterClusterIds = clazz.getBucketIds(true);
      }
      final boolean indexOrderApplied = orderAsc != null && info.orderBy != null && !info.subTypesConcatenated
          && fullySorted(info, (AndBlock) desc.keyCondition, desc.getIndex(), context);
      final GetValueFromIndexEntryStep.ScanFallback looseScan = looseScanFor(desc, clazz, filterClusters);
      result.add(new GetValueFromIndexEntryStep(context, filterClusterIds,
          looseScan != null || indexOrderApplied ? looseScan : scanFallbackFor(desc, clazz, filterClusters, info, context),
          readsEveryEntry(info, indexOrderApplied) ? planIndexIntersection(desc, clazz, info, context) : null, indexOrderApplied));
      if (desc.requiresDistinctStep()) {
        result.add(new DistinctExecutionStep(context));
      }

      if (needsFilterStep(desc.getRemainingCondition(), context)) {
        if (refersToPerRecordLet(info, desc.getRemainingCondition())) {
          if (!allowDeferredLetFilter)
            // One sub-plan per sub-type, each with its own residual, and a single WHERE clause to defer into. Give
            // the whole statement up to the plain scan, which evaluates the filter after the LET by construction.
            return null;

          // The residual reads a variable the per-record LET computes, and the LET steps run downstream of this
          // fetch. Hand it back to the planner rather than filtering here: handleWhere() chains it after
          // handleLet(), where the variable is finally set. Filtering here would read it unset, and the LET steps
          // used to be spliced in ahead of the fetch to compensate - which produced a plan whose first step had
          // nothing to pull from and raised "Cannot execute a local LET on a query without a target" (issue #7153).
          info.deferredLetWhereClause = createWhereFrom(desc.getRemainingCondition());
        } else
          result.add(new FilterStep(createWhereFrom(desc.getRemainingCondition()), context));
      }
      // Claimed only once the plan is kept: the return above gives it up for a scan, which has to sort (issue #14910)
      if (indexOrderApplied)
        info.orderApplied = true;
    } else {
      // Defensive, and not reachable through a SELECT today: handleTypeAsTargetWithIndexedFunction() runs first at
      // both call sites and claims every multi-block WHERE whose branches all have an index or call an indexed function (an OR with a
      // branch no index answers reaches the scan below), so an OR reaches its own per-branch planning - which
      // chains the LET into each sub-plan correctly, because that sub-plan is not empty by then. Kept because this
      // branch chains residual filters of its own, and one reading a per-record LET would be evaluated with the
      // variable unset, which is a wrong answer rather than a lost optimisation.
      for (final IndexSearchDescriptor desc : optimumIndexSearchDescriptors)
        if (needsFilterStep(desc.getRemainingCondition(), context) && refersToPerRecordLet(info,
            desc.getRemainingCondition()))
          return null;

      result = new ArrayList<>();
      result.add(createParallelIndexFetch(optimumIndexSearchDescriptors, clazz, filterClusters, context));
      if (optimumIndexSearchDescriptors.size() > 1) {
        result.add(new DistinctExecutionStep(context));
      }
    }
    return result;
  }

  /**
   * Whether the statement reads every entry of its index search, whatever rows it returns: it has no LIMIT, or its rows are consumed
   * whole before the LIMIT applies, by an aggregation or by a sort the order of the index does not spare. Only then is an
   * {@link IndexIntersection} planned: reading other indexes whole for a search that a LIMIT stops after its first rows could cost
   * more than the records it spares.
   */
  private static boolean readsEveryEntry(final QueryPlanningInfo info, final boolean indexOrderApplied) {
    if (info.limit == null || info.aggregateProjection != null || info.groupBy != null)
      return true;
    return info.orderBy != null && !indexOrderApplied && !info.orderApplied;
  }

  /**
   * The other indexes of the type that answer conditions the index search {@code desc} leaves to the filter, for the search to load
   * only the records they all name (issue #13289): {@code WHERE updated_at = ? AND id > ?} with an index on each property loaded
   * every record of one index to evaluate the other condition on it. Each index is picked as the search itself is, among the indexes
   * not taken yet and on the conditions not answered yet, until no condition is left that an index answers. The conditions stay in
   * the filter: the intersection only spares the load of records that cannot pass it, and decides at execution time whether each
   * index is worth reading (see {@link IndexIntersection}).
   *
   * @return null when no other index answers a condition left, the search is a lookup of whole keys of a unique index (one record
   * per key), or a full-text search
   */
  private IndexIntersection planIndexIntersection(final IndexSearchDescriptor desc, final DocumentType type, final QueryPlanningInfo info,
      final CommandContext context) {
    if (isUniqueKeyLookup(desc) || isFullText(desc.getIndex()))
      return null;
    // commonFactor() hands the residual on as an OR of the residuals of the branches it merged: with several, a record passes when
    // any of them holds, which the indexes of one cannot decide
    BooleanExpression residual = desc.getRemainingCondition();
    if (residual instanceof OrBlock or && or.getSubBlocks().size() == 1)
      residual = or.getSubBlocks().getFirst();
    if (!(residual instanceof AndBlock remaining))
      return null;

    final List<TypeIndex> indexes = plannableIndexes(type.getAllIndexes(true));
    final Set<String> taken = new HashSet<>();
    taken.add(desc.getIndex().getName());
    final List<FetchFromIndexStep> searches = new ArrayList<>(2);
    AndBlock left = remaining;
    while (!left.getSubBlocks().isEmpty()) {
      final List<IndexSearchDescriptor> candidates = new ArrayList<>();
      for (final TypeIndex index : indexes) {
        if (taken.contains(index.getName()))
          continue;
        final IndexSearchDescriptor candidate = buildIndexSearchDescriptor(context, index, left, type);
        if (candidate == null || candidate.keyCondition == null || candidate.getSubBlocks().isEmpty())
          continue;
        // a key read before the records are loaded cannot use what the per-record LET computes for each of them
        final List<BooleanExpression> key = new ArrayList<>(candidate.getSubBlocks());
        if (candidate.additionalRangeCondition != null)
          key.add(candidate.additionalRangeCondition);
        if (!refersToLet(key, info.perRecordLetClause))
          candidates.add(candidate);
      }
      if (candidates.isEmpty())
        break;

      final IndexSearchDescriptor best;
      try {
        best = pickBestDescriptors(context, candidates).getFirst();
      } catch (final IndexException e) {
        // dropped or rebuilt while it was ranked: the intersection keeps the indexes taken so far
        LogManager.instance().log(this, Level.FINE, "Index intersection stopped while planning: %s", e.getMessage());
        break;
      }
      taken.add(best.getIndex().getName());
      searches.add(new FetchFromIndexStep(best.index, best.keyCondition, best.additionalRangeCondition, context));
      if (!(best.getRemainingCondition() instanceof AndBlock next))
        break;
      left = next;
    }
    return searches.isEmpty() ? null : new IndexIntersection(searches);
  }

  /**
   * Whether {@code condition} reads a variable this statement's per-record LET computes. Asked of what an index
   * search leaves behind, to decide whether that residual can be filtered inside the fetch plan (where the variable
   * is not set yet) or has to wait for the LET steps downstream of it.
   */
  private static boolean refersToPerRecordLet(final QueryPlanningInfo info, final BooleanExpression condition) {
    return refersToLet(Collections.singletonList(condition), info.perRecordLetClause);
  }

  /**
   * The property an ORDER BY item sorts on, or its record attribute name; null when it sorts on a derived value.
   */
  private static String orderByPropertyName(final OrderByItem item, final QueryPlanningInfo info) {
    // a direction bound at execution time is unknown to the planner: the sort step stays
    if (item.getModifier() != null || item.getDirectionParameter() != null)
      return null;
    return item.getAlias() != null ? resolveOrderByProperty(item, info) : item.getName();
  }

  /** Whether the entries of a search come in the order of the ORDER BY, so that no sort step is needed. */
  private boolean fullySorted(final QueryPlanningInfo info, final AndBlock conditions, final Index idx, final CommandContext context) {
    return keysCoverSort(info, conditions, idx) && !readsSeveralKeysOfAnEquality(info, conditions, idx, context);
  }

  /**
   * Whether the entries of a search whose key covers the sort ({@link #keysCoverSort}) are out of order all the same, because an equality
   * of the key selects several keys ({@link FloatingKeyBound#isLoose}): a DOUBLE or a FLOAT looked up in a DECIMAL key (issue #14700), a
   * FLOAT in a DOUBLE one (issue #15884). The slots after it are then in order only within each of those keys, and so are the entries of a
   * list of values looked up after it (issue #15882). It depends on the value, so a plan made for a parameter is not reused for another
   * one. An equality on the property sorted on, or after it, is not asked when the search is a single lookup: the entries of that lookup
   * are in the order of the key, however many keys it selects, and the plan stays in the cache.
   */
  private boolean readsSeveralKeysOfAnEquality(final QueryPlanningInfo info, final AndBlock conditions, final Index idx,
      final CommandContext context) {
    final Type[] keyTypes = idx instanceof IndexInternal internal ? internal.getKeyTypes() : null;
    if (!FetchFromIndexStep.holdsLooseKeyType(keyTypes))
      return false;
    final List<BooleanExpression> slots = conditions.getSubBlocks();
    // only the last slot can be anything but an equality here: a comparison is a range of one lookup, a list is a lookup for each value
    final boolean singleLookup = !slots.isEmpty() && slots.getLast() instanceof BinaryCondition
        && !IndexSearchDescriptor.hasExpandedProperty(idx.getPropertyNames());
    final String firstSorted = orderByPropertyName(info.orderBy.getItems().getFirst(), info);
    for (int i = 0; i < slots.size() && i < keyTypes.length; i++) {
      if (!(slots.get(i) instanceof BinaryCondition condition) || !(condition.getOperator() instanceof EqualsCompareOperator))
        continue;
      if (singleLookup && condition.getLeft().toString().equals(firstSorted))
        return false;
      if (!FloatingKeyBound.canBeLoose(keyTypes[i]))
        continue;
      final Expression right = condition.getRight();
      if (!right.isLiteral()) {
        if (!isBareInputParameter(right))
          // known only when the search runs
          return true;
        planDependsOnInputParameters = true;
      }
      if (FloatingKeyBound.isLoose(keyTypes[i].getBinaryType(), right.execute((Result) null, context)))
        return true;
    }
    return false;
  }

  private boolean keysCoverSort(final QueryPlanningInfo info, final AndBlock conditions, final Index idx) {
    if (!idx.supportsOrderedIterations() || keysOrderOtherThanValues(idx))
      return false;

    final List<String> orderItems = new ArrayList<>();
    String order = null;

    for (final OrderByItem item : info.orderBy.getItems()) {
        if (order == null) {
        order = item.getType();
      } else if (!order.equals(item.getType())) {
        return false;
      }

      // getAlias() is null for a record attribute (ORDER BY @rid) and for a complex expression (ORDER BY CASE WHEN ...),
      // so ask for the name the item is actually known by. A modifier orders by a value derived from the property rather
      // than by the property itself (ORDER BY s.right(1), ORDER BY s[0]), which the index does not hold. In both cases
      // the planner cannot prove the index iteration already yields the requested order, so the ORDER BY step has to
      // stay (issue #6926).
      // A name that is a projection alias is the property it renames (SELECT a AS c ... ORDER BY c), or the one it shadows
      // (SELECT b AS a ... ORDER BY a sorts on b), as in handleClassWithIndexForSortOnly (#8836)
      final String name = orderByPropertyName(item, info);
      if (name == null)
        return false;

      orderItems.add(name);
    }

    final List<String> conditionItems = new ArrayList<>();

    for (int i = 0; i < conditions.getSubBlocks().size(); i++) {
      final BooleanExpression item = conditions.getSubBlocks().get(i);
      if (item instanceof BinaryCondition condition) {
        if (condition.getOperator() instanceof EqualsCompareOperator) {
          conditionItems.add(condition.getLeft().toString());
        } else if (i != conditions.getSubBlocks().size() - 1) {
          return false;
        }

      } else if (i != conditions.getSubBlocks().size() - 1) {
        return false;
      }
    }

    final List<String> orderedFields = new ArrayList<>();
    boolean overlapping = false;
    for (final String s : conditionItems) {
      if (orderItems.isEmpty()) {
        return true;//nothing to sort, the conditions completely overlap the ORDER BY
      }
      if (s.equals(orderItems.getFirst())) {
        orderItems.removeFirst();
        overlapping = true; //start overlapping
      } else if (overlapping) {
        return false; //overlapping, but next order item does not match...
      }
      orderedFields.add(s);
    }
    orderedFields.addAll(orderItems);

    final List<String> fields = idx.getPropertyNames();
    if (fields.size() < orderedFields.size()) {
      return false;
    }

    for (int i = 0; i < orderedFields.size(); i++) {
      final String orderFieldName = orderedFields.get(i);
      final String indexFieldName = fields.get(i);
      if (!orderFieldName.equals(indexFieldName)) {
        return false;
      }
    }

    return true;
  }

  /**
   * returns TRUE if all the order clauses are ASC, FALSE if all are DESC, null otherwise
   *
   * @return TRUE if all the order clauses are ASC, FALSE if all are DESC, null otherwise
   */
  private Boolean getOrderDirection(final QueryPlanningInfo info) {
    if (info.orderBy == null)
      return null;

    String result = null;
    for (final OrderByItem item : info.orderBy.getItems()) {
      if (result == null) {
        result = item.getType() == null ? OrderByItem.ASC : item.getType();
      } else {
        final String newType = item.getType() == null ? OrderByItem.ASC : item.getType();
        if (!newType.equals(result)) {
          return null;
        }
      }
    }
    return result == null || OrderByItem.ASC.equals(result);
  }

  private ExecutionStepInternal createParallelIndexFetch(final List<IndexSearchDescriptor> indexSearchDescriptors,
      final DocumentType type, final Set<String> filterClusters, final CommandContext context) {
    final List<InternalExecutionPlan> subPlans = new ArrayList<>();
    for (final IndexSearchDescriptor desc : indexSearchDescriptors) {
      final SelectExecutionPlan subPlan = new SelectExecutionPlan(context,
          fetchLimitValue(context));
      subPlan.chain(FetchFromIndexStep.of(desc, true, context));
      List<Integer> filterClusterIds = null;
      if (filterClusters != null)
        filterClusterIds = BucketIdSet.idsOf(filterClusters, context.getDatabase().getSchema());

      subPlan.chain(new GetValueFromIndexEntryStep(context, filterClusterIds, looseScanFor(desc, type, filterClusters)));
      if (desc.requiresMultipleIndexLookups()) {
        subPlan.chain(new DistinctExecutionStep(context));
      }
      if (needsFilterStep(desc.remainingCondition, context)) {
        subPlan.chain(new FilterStep(createWhereFrom(desc.remainingCondition), context));
      }
      subPlans.add(subPlan);
    }
    return new ParallelExecStep(subPlans, context);
  }

  /**
   * The scan an index search may give way to at execution time, when its range turns out to hold a large share of the
   * type (issue #8333, see {@link GetValueFromIndexEntryStep}), or null when the index must be used as planned. Built
   * only where the scan is guaranteed to answer the same rows and nothing downstream depends on reading the index:
   * <ul>
   *   <li>a plain LSM-Tree index with the default collation and no BY ITEM/KEY/VALUE property: a case-insensitive or a
   *   per-item index answers a condition differently from evaluating it on the record;</li>
   *   <li>a key made only of =, &lt;, &lt;=, &gt;, &gt;= and BETWEEN conditions, the ones a filter evaluates exactly
   *   as the index does;</li>
   *   <li>not a point lookup on a unique index, which returns one record at most;</li>
   *   <li>a statement whose output cannot show the order the rows came in: an aggregation, or an ORDER BY the index
   *   does not serve (the caller excludes one it serves). That also rules out a LIMIT stopping the index early.</li>
   * </ul>
   */
  private static GetValueFromIndexEntryStep.ScanFallback scanFallbackFor(final IndexSearchDescriptor desc,
      final DocumentType type, final Set<String> filterBuckets, final QueryPlanningInfo info, final CommandContext context) {
    final float maxSelectivity = context.getDatabase().getConfiguration()
        .getValueAsFloat(GlobalConfiguration.QUERY_INDEX_MAX_SELECTIVITY);
    if (!(maxSelectivity > 0))
      return null;
    // A DISTINCT returns its rows in first-occurrence order, which for an index search is key order: the fallbacks would change it
    if (info.distinctRewrittenAsGroupBy)
      return null;

    // The rows of an index search come in key order, and a statement that returns them as they come can show it:
    // users rely on it (a partial key on a composite index reads sorted by the rest of the key). Physical order and a
    // scan are only used where that order cannot reach the output: an aggregation consumes every row whatever their
    // order, and an ORDER BY the index does not serve re-sorts them. Both also read the whole range before their
    // first row, so a LIMIT cannot have stopped the index early either.
    final boolean aggregates = info.aggregateProjection != null || info.groupBy != null;
    if (!aggregates && info.orderBy == null)
      return null;
    if (aggregates) {
      // Groups come out in the order they are first met: without an ORDER BY, a LIMIT or SKIP picks different ones
      if (info.groupBy != null && info.orderBy == null && (info.limit != null || info.skip != null || info.deferredLimit != null
          || info.deferredSkip != null))
        return null;
      // An aggregate such as list() keeps the rows' order in its value, which no outer ORDER BY re-sorts
      if (!onlyOrderInsensitiveAggregates(info.aggregateProjection) || !onlyOrderInsensitiveAggregates(info.projection))
        return null;
    }

    final Index index = desc.getIndex();
    if (index.getType() != Schema.INDEX_TYPE.LSM_TREE)
      return null;
    // The fallback re-evaluates the key conditions on the records, which a folded key does not answer exactly. A DURATION
    // key needs no such guard: the planner never puts a range on it in the key (issue #14253), and an equality matches the
    // same records on the index and on the scan
    if (holdsFoldedKeys(index))
      return null;
    final List<String> indexProperties = index.getPropertyNames();
    if (IndexSearchDescriptor.hasExpandedProperty(indexProperties))
      return null;

    final AndBlock keyFilter = new AndBlock();
    boolean allEquality = true;
    for (final BooleanExpression block : desc.getSubBlocks()) {
      if (block instanceof BinaryCondition condition) {
        final BinaryCompareOperator operator = condition.getOperator();
        if (isRangeComparison(operator))
          allEquality = false;
        else if (!(operator instanceof EqualsCompareOperator))
          return null;
      } else if (block instanceof BetweenCondition)
        allEquality = false;
      else
        return null;
      keyFilter.getSubBlocks().add(block.copy());
    }

    final BinaryCondition additionalRange = desc.additionalRangeCondition;
    if (additionalRange != null) {
      if (!isRangeComparison(additionalRange.getOperator()))
        return null;
      keyFilter.getSubBlocks().add(additionalRange.copy());
      allEquality = false;
    }

    if (allEquality && index.isUnique() && desc.getSubBlocks().size() == indexProperties.size())
      return null;

    return new GetValueFromIndexEntryStep.ScanFallback(type.getName(), filterBuckets, createWhereFrom(keyFilter), false);
  }

  /**
   * The scan that answers a lookup of a hash index with a DECIMAL key when the value looked up turns out to be a DOUBLE or a FLOAT (issue
   * #15853), or with a DOUBLE key when it is a FLOAT (issue #15884), null for any other index. Such a value is equal to every key that
   * narrows to it, and an index with no key order finds
   * only the one it converts to. The value can be a parameter of a cached plan, so the step decides when it runs. A scan filtered by the
   * key conditions answers what a key index does, see {@link #withoutKeyIndexes()}, and a hash index serves no order to keep.
   */
  private static GetValueFromIndexEntryStep.ScanFallback looseScanFor(final IndexSearchDescriptor desc, final DocumentType type,
      final Set<String> filterBuckets) {
    if (!(desc.getIndex() instanceof IndexInternal index) || index.getType() != Schema.INDEX_TYPE.HASH
        || !FetchFromIndexStep.holdsLooseKeyType(index.getKeyTypes()))
      return null;
    final AndBlock keyFilter = new AndBlock();
    for (final BooleanExpression block : desc.getSubBlocks())
      keyFilter.getSubBlocks().add(block.copy());
    return new GetValueFromIndexEntryStep.ScanFallback(type.getName(), filterBuckets, createWhereFrom(keyFilter), true);
  }

  /** The aggregate functions whose value does not depend on the order their rows arrive in. */
  private static final Set<String> ORDER_INSENSITIVE_AGGREGATES = Set.of("count", "sum", "avg", "min", "max", "stddev",
      "variance", "median", "percentile");
  private static final Pattern     FUNCTION_CALL                = Pattern.compile("([A-Za-z_][A-Za-z0-9_.]*)\\s*\\(");

  /**
   * Whether every aggregate the projection calls is one whose value ignores the row order. A function the built-in
   * registry does not know - a user function, a method call - counts as order-sensitive, which only keeps the index
   * order.
   */
  private static boolean onlyOrderInsensitiveAggregates(final Projection projection) {
    if (projection == null)
      return true;
    final Matcher matcher = FUNCTION_CALL.matcher(projection.toString());
    while (matcher.find()) {
      final String name = matcher.group(1).toLowerCase(Locale.ENGLISH);
      if (ORDER_INSENSITIVE_AGGREGATES.contains(name))
        continue;
      final SQLFunction function = DefaultSQLFunctionFactory.getInstance().getFunctionInstance(name);
      if (function == null)
        return false;
      try {
        if (function.aggregateResults())
          return false;
      } catch (final RuntimeException e) {
        // Some functions only know whether they aggregate once configured with their arguments (list() with one
        // argument aggregates, with several builds a list per row): unknown counts as order-sensitive
        return false;
      }
    }
    return true;
  }

  private static boolean isRangeComparison(final BinaryCompareOperator operator) {
    return operator instanceof LtOperator || operator instanceof LeOperator || operator instanceof GtOperator
        || operator instanceof GeOperator;
  }

  /**
   * Whether what an index search left behind still has to be evaluated per record. A residual that is empty, or true
   * for every record, is no filter at all: {@code WHERE 1=1 AND indexedProperty = 'x'} hands the second term to the
   * index and leaves the first behind, and evaluating it would cost the index plan the very step the whole where
   * clause is spared in {@link #init(CommandContext)}.
   */
  private static boolean needsFilterStep(final BooleanExpression remainingCondition, final CommandContext context) {
    return remainingCondition != null && !remainingCondition.isEmpty() && !remainingCondition.isAlwaysTrue(context);
  }

  private static WhereClause createWhereFrom(final BooleanExpression remainingCondition) {
    final WhereClause result = new WhereClause();
    result.setBaseExpression(remainingCondition);
    return result;
  }

  /**
   * given a flat AND block and a set of indexes, returns the best index to be used to process it, with the complete description on
   * how to use it
   *
   * @param context
   * @param indexes
   * @param block
   *
   * @return
   */
  private IndexSearchDescriptor findBestIndexesFor(final CommandContext context, final Collection<TypeIndex> indexes,
      final AndBlock block, final DocumentType typez) {
    // get all valid index descriptors
    List<IndexSearchDescriptor> descriptors = indexes.stream()
        .map(index -> buildIndexSearchDescriptor(context, index, block, typez)).filter(Objects::nonNull)
        .filter(x -> x.keyCondition != null).filter(x -> x.getSubBlocks().size() > 0)
        .sorted(Comparator.comparing(x -> x.cost(context))).collect(Collectors.toList());

    descriptors = removeGenericIndexes(descriptors, typez);

    // remove the redundant descriptors (eg. if I have one on [a] and one on [a, b], the first one
    // is redundant, just discard it)
    descriptors = removePrefixIndexes(descriptors);

    // sort by cost
    List<Pair<Integer, IndexSearchDescriptor>> sortedDescriptors = descriptors.stream()
        .map(x -> (Pair<Integer, IndexSearchDescriptor>) new Pair(x.cost(context), x)).sorted().toList();

    // get only the descriptors with the lowest cost
    if (sortedDescriptors.isEmpty()) {
      descriptors = Collections.emptyList();
    } else {
      descriptors = sortedDescriptors.stream().filter(x -> x.getFirst().equals(sortedDescriptors.getFirst().getFirst()))
          .map(Pair::getSecond).collect(Collectors.toList());
    }

    // sort remaining by the number of indexed fields
    descriptors = descriptors.stream().sorted(Comparator.comparingInt(x -> x.blockCount())).collect(Collectors.toList());

    // get the one that has more indexed fields
    return descriptors.isEmpty() ? null : descriptors.getLast();
  }

  /**
   * If between the index candidates there are for the same property target class index and super
   * class index prefer the target class.
   */
  private List<IndexSearchDescriptor> removeGenericIndexes(final List<IndexSearchDescriptor> descriptors,
      final DocumentType clazz) {
    List<IndexSearchDescriptor> results = new ArrayList<>();
    for (IndexSearchDescriptor desc : descriptors) {
      IndexSearchDescriptor matching = null;
      for (IndexSearchDescriptor result : results) {
        if (desc.isSameCondition(result)) {
          matching = result;
          break;
        }
      }
      if (matching != null) {
        if (clazz.getName().equals(desc.getIndex().getTypeName())) {
          results.remove(matching);
          results.add(desc);
        }
      } else {
        results.add(desc);
      }
    }
    return results;
  }

  private static boolean isFullText(final Index index) {
    try {
      return index.getType() == FULL_TEXT;
    } catch (final IndexException e) {
      return false;
    }
  }

  private void logSkippedIndex(final Index index, final IndexException e) {
    LogManager.instance().log(this, Level.FINE, "Index '%s' skipped while planning: %s", index.getName(), e.getMessage());
  }

  /** Whether a scan filtered by the condition answers exactly what {@code index} does, see {@link #withoutKeyIndexes()}. */
  private static boolean isKeyIndex(final Index index) {
    try {
      final Schema.INDEX_TYPE type = index.getType();
      return type != null && type.isExactKeyLookup();
    } catch (final IndexException e) {
      // The index went away meanwhile: answering true removes it from the candidates, where it does not belong anyway, and lets
      // an OR with an unindexed branch be answered by the scan, which does not need it
      return true;
    }
  }

  private static boolean isPlannable(final Index index) {
    try {
      if (index instanceof TypeIndex typeIndex)
        return typeIndex.isReadyForQueries();
      return (!(index instanceof IndexInternal internal) || internal.isValid()) && index.getType() != null;
    } catch (final IndexException e) {
      return false;
    }
  }

  /**
   * The property whose {@code IS NOT NULL} a whole iteration of {@code index} answers exactly, or null (issue #12285). That is an
   * index on that one property whose null strategy is not INDEX: it holds exactly one entry for each record whose property is not
   * null and none for the others. Not a composite index (it keeps a record whose first property is null when another one is
   * not), a BY ITEM/KEY/VALUE property or a collection-typed one (one entry per element, none for an empty collection), nor an
   * index that does not answer keys by value (FULL_TEXT, vector, geospatial). Shared by SQL and openCypher.
   *
   * @throws IndexException when the index was dropped or rebuilt while being read
   */
  public static String isNotNullIndexProperty(final TypeIndex index, final DocumentType type) {
    final Schema.INDEX_TYPE indexType = index.getType();
    if (indexType == null || !indexType.isExactKeyLookup() || indexType == FULL_TEXT || !index.supportsOrderedIterations()
        || index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX)
      return null;
    final List<String> properties = index.getPropertyNames();
    if (properties.size() != 1 || IndexSearchDescriptor.hasExpandedProperty(properties))
      return null;
    final String propertyName = properties.getFirst();

    final Property property = type.getPolymorphicPropertyIfExists(propertyName);
    if (property == null)
      return null;
    final Type propertyType = property.getType();
    if (propertyType == null || propertyType.isMultiValue() || propertyType == Type.EMBEDDED || propertyType == Type.ARRAY_OF_SHORTS
        || propertyType == Type.ARRAY_OF_INTEGERS || propertyType == Type.ARRAY_OF_LONGS || propertyType == Type.ARRAY_OF_FLOATS
        || propertyType == Type.ARRAY_OF_DOUBLES)
      return null;
    return propertyName;
  }

  /**
   * An index search for {@code property IS NOT NULL}: the whole iteration of an index {@link #isNotNullIndexProperty} accepts.
   *
   * @return null when the block has no such condition or the index cannot answer it
   */
  private IndexSearchDescriptor buildIsNotNullDescriptor(final CommandContext context, final TypeIndex index,
      final AndBlock block, final DocumentType clazz) {
    final String propertyName;
    try {
      propertyName = isNotNullIndexProperty(index, clazz);
    } catch (final IndexException e) {
      logSkippedIndex(index, e);
      return null;
    }
    if (propertyName == null)
      return null;

    final AndBlock remaining = block.copy();
    for (final Iterator<BooleanExpression> it = remaining.getSubBlocks().iterator(); it.hasNext(); ) {
      final BooleanExpression conjunct = it.next();
      if (conjunct instanceof IsNotNullCondition notNull && isPropertyReference(notNull.expression, propertyName)) {
        if (!isSparseInType(context, index, clazz))
          return null;
        it.remove();
        final AndBlock key = new AndBlock();
        key.getSubBlocks().add(conjunct.copy());
        return new IndexSearchDescriptor((RangeIndex) index, key, null, remaining);
      }
    }
    return null;
  }

  /**
   * How much smaller than its type the entries of an index must be for {@code p IS NOT NULL} to walk the index rather than scan the
   * type (issue #12285). The walk loads each record in key order, the scan reads the pages in physical order, so a walk of most of
   * the type costs more than the scan it replaces. The same share bounds the range seek of openCypher's count push-down
   * ({@code CypherExecutionPlan.RANGE_ANCHOR_LABEL_SHARE}), measured there against a scan of the label.
   */
  private static final int IS_NOT_NULL_INDEX_TYPE_SHARE = 4;

  /**
   * Whether the index of a {@code p IS NOT NULL} holds fewer entries than {@link #IS_NOT_NULL_INDEX_TYPE_SHARE} of the records of
   * the type. The entries are counted up to that share, and no record is loaded. The answer reads the size of the data, so the plan
   * is made again for every execution, as {@link #cheaperOrderedWalk} does.
   */
  private boolean isSparseInType(final CommandContext context, final TypeIndex index, final DocumentType type) {
    planDependsOnInputParameters = true;
    final long cap = context.getDatabase().countType(type.getName(), true) / IS_NOT_NULL_INDEX_TYPE_SHARE;
    if (cap <= 0)
      return false;
    final long entries = countAllEntries(index, cap);
    return entries >= 0 && entries < cap;
  }

  /** The entries of the whole index, counted up to {@code cap}, or -1 when it was dropped or rebuilt while counting. */
  private static long countAllEntries(final TypeIndex index, final long cap) {
    try {
      return countUpTo(index.iterator(true), cap);
    } catch (final IndexException e) {
      return -1;
    } catch (final RuntimeException e) {
      // the same, read as the page manager's "File with id n was not found" when a drop deletes the files under the cursor
      if (TypeIndex.isStaleRead(index, e))
        return -1;
      throw e;
    }
  }

  /**
   * Snapshot of the indexes of a type that can be planned on, see {@link TypeIndex#isReadyForQueries()}: neither an index being
   * created nor one being dropped by a concurrent DDL is a candidate for a query that does not name it. The check is a best
   * effort: the callers read an index's metadata under a try/catch of IndexException, and any new planner path that reads
   * index metadata must do the same.
   */
  private List<TypeIndex> plannableIndexes(final Collection<TypeIndex> indexes) {
    final List<TypeIndex> ready = TypeIndex.filterReadyForQueries(indexes);
    if (withoutKeyIndexes)
      ready.removeIf(SelectExecutionPlanner::isKeyIndex);
    return ready;
  }

  /**
   * given a flat AND block and a set of indexes, returns the best index to be used to process it,
   * with the complete description on how to use it
   *
   * @param context
   * @param indexes
   * @param block
   *
   * @return
   */
  private IndexSearchDescriptor findBestIndexFor(final CommandContext context, final List<TypeIndex> indexes,
      final AndBlock block, final DocumentType clazz) {

    // get all valid index descriptors
    List<IndexSearchDescriptor> descriptors = indexes.stream()
        .map(index -> buildIndexSearchDescriptor(context, index, block, clazz))
        .filter(Objects::nonNull)
        .filter(x -> x.keyCondition != null)
        .filter(x -> !x.getSubBlocks().isEmpty())
        .collect(Collectors.toList());

    final List<IndexSearchDescriptor> fullTextIndexDescriptors = indexes.stream()
        .map(idx -> buildIndexSearchDescriptorForFulltextSafely(context, idx, block, clazz))
        .filter(Objects::nonNull)
        .filter(x -> x.keyCondition != null)
        .filter(x -> !x.getSubBlocks().isEmpty())
        .toList();

    descriptors.addAll(fullTextIndexDescriptors);

    // Only when no key condition reaches an index: walking a whole index for IS NOT NULL never beats a lookup (issue #12285)
    if (descriptors.isEmpty())
      for (final TypeIndex index : indexes) {
        final IndexSearchDescriptor notNull = buildIsNotNullDescriptor(context, index, block, clazz);
        if (notNull != null)
          return notNull;
      }

    // remove the redundant descriptors (eg. if I have one on [a] and one on [a, b], the first one
    // is redundant, just discard it)
    //descriptors = removePrefixIndexes(descriptors);

    // Ranking reads the metadata of the candidates again: one dropped meanwhile is discarded and the ranking restarts. It
    // ends: every pass returns, rethrows, or leaves strictly fewer candidates
    while (true) {
      if (descriptors.isEmpty())
        return null;
      try {
        return narrowestRange(context, pickBestDescriptors(context, descriptors));
      } catch (final IndexException e) {
        final List<IndexSearchDescriptor> stillValid = descriptors.stream().filter(d -> isPlannable(d.index)).toList();
        if (stillValid.size() == descriptors.size())
          throw e;
        descriptors = stillValid;
      }
    }
  }

  /**
   * Of the searches the rules and the cost ranking could not tell apart, the range with the fewest entries (issue #16336). The first
   * one the type listed is kept when the searches are lookups of keys, and when its index already returns the rows in the order the
   * statement asks for: reading it spares the sort, and lets a LIMIT stop it early.
   */
  private IndexSearchDescriptor narrowestRange(final CommandContext context, final List<IndexSearchDescriptor> tied) {
    final IndexSearchDescriptor first = tied.getFirst();
    if (tied.size() == 1 || isKeyLookup(first) || isFullText(first.index))
      return first;
    if (info.orderBy != null && getOrderDirection(info) != null && first.keyCondition instanceof AndBlock key
        && fullySorted(info, key, first.getIndex(), context))
      return first;
    return RangeChoice.narrowestOf(tied, context);
  }

  /** The searches that no rule and no cost tells apart, at least one, in the order the type lists their indexes. */
  private List<IndexSearchDescriptor> pickBestDescriptors(final CommandContext context, List<IndexSearchDescriptor> descriptors) {
    // First, prefer indexes that cover more conditions (more subBlocks)
    // This ensures composite indexes are preferred over single-property indexes
    final int maxSubBlocks = descriptors.stream()
        .mapToInt(x -> x.getSubBlocks().size())
        .max()
        .orElse(0);

    // Filter to keep only indexes with the maximum number of covered conditions
    descriptors = descriptors.stream()
        .filter(x -> x.getSubBlocks().size() == maxSubBlocks)
        .toList();

    // Prefer FULL_TEXT indexes when they cover CONTAINSTEXT conditions, because CONTAINSTEXT
    // has different semantics via full-text index (case-insensitive, tokenized) vs post-filter
    // (case-sensitive String.contains). If a standard index wins, the CONTAINSTEXT remaining
    // condition would lose full-text semantics. (Issue #3483 follow-up)
    if (descriptors.size() > 1) {
      final List<IndexSearchDescriptor> fullTextDescriptors = descriptors.stream()
          .filter(d -> isFullText(d.index))
          .toList();
      if (!fullTextDescriptors.isEmpty() && fullTextDescriptors.size() < descriptors.size())
        descriptors = fullTextDescriptors;
    }

    // Among indexes covering the same number of conditions, prefer the ones whose key is FULLY
    // matched by the predicate (subBlocks == index property count) over a partial/prefix scan on a
    // longer composite index. e.g. for `WHERE a = ?` with indexes (a) and (a,b), pick (a): a prefix
    // scan on (a,b) is both more expensive and historically problematic on compacted LSM segments,
    // which reject partial keys with "key is composed of N items, while the index defined M items".
    // This mirrors the edge-index behavior introduced by #2092 and makes the choice deterministic
    // regardless of the index iteration order (polymorphic types return a HashSet). (Issue #4600)
    if (descriptors.size() > 1) {
      final List<IndexSearchDescriptor> fullKeyDescriptors = descriptors.stream()
          .filter(d -> d.getSubBlocks().size() == d.getIndex().getPropertyNames().size())
          .toList();
      if (!fullKeyDescriptors.isEmpty() && fullKeyDescriptors.size() < descriptors.size())
        descriptors = fullKeyDescriptors;
    }

    // A lookup of whole keys of a UNIQUE index - an equality or an IN list on each of its properties - answers at most one
    // record per key, which no other index covering as many conditions can beat. It is decided here, ahead of the cost ranking
    // below: nothing records query statistics (QueryStats.get() answers a shared instance that does not, issue #9173), so every
    // candidate costs Integer.MAX_VALUE and the ranking cannot tell them apart. The first index the type lists then won, which
    // could be a NOTUNIQUE index on a tenant-like property shared by most records (issue #11963)
    if (descriptors.size() > 1) {
      final List<IndexSearchDescriptor> uniqueKeyDescriptors = descriptors.stream()
          .filter(SelectExecutionPlanner::isUniqueKeyLookup)
          .toList();
      if (!uniqueKeyDescriptors.isEmpty() && uniqueKeyDescriptors.size() < descriptors.size())
        descriptors = uniqueKeyDescriptors;
    }

    // A lookup of keys - equalities, IN lists, CONTAINS... - reads the entries of the keys it names; a range reads every entry
    // between its bounds, and an open one (score > 1) up to the whole index. Among indexes covering as many conditions, the
    // lookup is preferred before the cost ranking below, whose statistics are not recorded: every candidate then costs the same
    // and the first index the type listed won, so `cat = 'rare' AND score > 1` read the whole range of score (issue #12282)
    if (descriptors.size() > 1) {
      final List<IndexSearchDescriptor> keyLookupDescriptors = descriptors.stream()
          .filter(SelectExecutionPlanner::isKeyLookup)
          .toList();
      if (!keyLookupDescriptors.isEmpty() && keyLookupDescriptors.size() < descriptors.size())
        descriptors = keyLookupDescriptors;
    }

    // If there are multiple indexes covering the same number of conditions,
    // select based on cost (lower is better)
    if (descriptors.size() > 1) {
      final List<Pair<Integer, IndexSearchDescriptor>> sortedDescriptors = descriptors.stream()
          .map(x -> (Pair<Integer, IndexSearchDescriptor>) new Pair(x.cost(context), x))
          .sorted()
          .toList();

      // get only the descriptors with the lowest cost
      final int lowestCost = sortedDescriptors.getFirst().getFirst();
      descriptors = sortedDescriptors.stream()
          .filter(x -> x.getFirst().equals(lowestCost))
          .map(x -> x.getSecond())
          .toList();
    }

    return descriptors;
  }

  /** Whether {@code desc} looks up whole keys of a UNIQUE index: an equality or an IN list on every property of the index. */
  private static boolean isUniqueKeyLookup(final IndexSearchDescriptor desc) {
    if (!desc.getIndex().isUnique() || desc.additionalRangeCondition != null
        || desc.getSubBlocks().size() != desc.getIndex().getPropertyNames().size())
      return false;
    for (final BooleanExpression block : desc.getSubBlocks())
      if (!(block instanceof InCondition)
          && !(block instanceof BinaryCondition condition && condition.getOperator() instanceof EqualsCompareOperator))
        return false;
    return true;
  }

  /**
   * Whether {@code desc} looks up whole keys: every condition of its key names the values to find (an equality, an IN list, a
   * CONTAINS family condition or an IS NULL) and none of them is a range. Anything else, a condition added later included, counts
   * as a range, so a new shape of condition can never win over a lookup by mistake.
   */
  private static boolean isKeyLookup(final IndexSearchDescriptor desc) {
    if (desc.additionalRangeCondition != null)
      return false;
    for (final BooleanExpression block : desc.getSubBlocks()) {
      if (block instanceof BinaryCondition condition) {
        final BinaryCompareOperator operator = condition.getOperator();
        if (!(operator instanceof EqualsCompareOperator) && !(operator instanceof ContainsKeyOperator))
          return false;
      } else if (!(block instanceof InCondition) && !(block instanceof ContainsCondition) && !(block instanceof ContainsAnyCondition)
          && !(block instanceof ContainsAllCondition) && !(block instanceof ContainsValueCondition) && !(block instanceof IsNullCondition))
        return false;
    }
    return true;
  }

  /**
   * returns true if the first argument is a prefix for the second argument, eg. if the first
   * argument is [a] and the second argument is [a, b]
   *
   * @param item
   * @param desc
   *
   * @return
   */
  private boolean isPrefixOf(final IndexSearchDescriptor item, final IndexSearchDescriptor desc) {
    final List<BooleanExpression> left = item.getSubBlocks();
    final List<BooleanExpression> right = desc.getSubBlocks();
    if (left.size() > right.size()) {
      return false;
    }
    for (int i = 0; i < left.size(); i++) {
      if (!left.get(i).equals(right.get(i))) {
        return false;
      }
    }
    return true;
  }

  private boolean isPrefixOfAny(final IndexSearchDescriptor desc, final List<IndexSearchDescriptor> result) {
    for (final IndexSearchDescriptor item : result) {
      if (isPrefixOf(desc, item)) {
        return true;
      }
    }
    return false;
  }

  /**
   * finds prefix conditions for a given condition, eg. if the condition is on [a,b] and in the list
   * there is another condition on [a] or on [a,b], then that condition is returned.
   *
   * @param desc
   * @param descriptors
   *
   * @return
   */
  private List<IndexSearchDescriptor> findPrefixes(final IndexSearchDescriptor desc,
      final List<IndexSearchDescriptor> descriptors) {
    final List<IndexSearchDescriptor> result = new ArrayList<>();
    for (final IndexSearchDescriptor item : descriptors) {
      if (isPrefixOf(item, desc)) {
        result.add(item);
      }
    }
    return result;
  }

  private List<IndexSearchDescriptor> removePrefixIndexes(final List<IndexSearchDescriptor> descriptors) {
    final List<IndexSearchDescriptor> result = new ArrayList<>();
    for (final IndexSearchDescriptor desc : descriptors) {
      if (result.isEmpty()) {
        result.add(desc);
      } else {
        final List<IndexSearchDescriptor> prefixes = findPrefixes(desc, result);
        if (prefixes.isEmpty()) {
          if (!isPrefixOfAny(desc, result)) {
            result.add(desc);
          }
        } else {
          result.removeAll(prefixes);
          result.add(desc);
        }
      }
    }
    return result;
  }

  /**
   * The {@code CONTAINSTEXT} search of a full-text index, or null for any other index. A Cypher TEXT index is a FULL_TEXT index over
   * case-sensitive trigrams ({@link TextTrigramAnalyzer#isTextIndex}), and it is no full-text index here: its lookup ORs the
   * trigrams of the pattern, so {@code 'abcd'} would answer {@code 'abcX'}, and a pattern under three characters has no trigram and
   * would answer no row. The condition is then answered as on a property with no full-text index, by the filter (issue #13934).
   */
  private IndexSearchDescriptor buildIndexSearchDescriptorForFulltextSafely(final CommandContext context, final TypeIndex index,
      final AndBlock block, final DocumentType clazz) {
    try {
      return index.getType() == FULL_TEXT && !TextTrigramAnalyzer.isTextIndex(index) ?
          buildIndexSearchDescriptorForFulltext(context, index, block, clazz) :
          null;
    } catch (final IndexException e) {
      // Dropped or rebuilt after plannableIndexes()
      logSkippedIndex(index, e);
      return null;
    }
  }

  /**
   * given a full text index and a flat AND block, returns a descriptor on how to process it with an
   * index (index, index key and additional filters to apply after index fetch
   * <p>
   * Every {@code CONTAINSTEXT} the index covers is claimed, whichever properties they are and however few: a full-text index
   * key is one query string per indexed property, not a composite key whose prefix has to be contiguous, and a multi-property
   * index stores each token both field-qualified and unprefixed so a per-property lookup is exact. Requiring the FIRST index
   * property to be constrained, and then every following one, meant a condition on one property of a two-property index fell
   * back to a full scan - where {@code CONTAINSTEXT} silently changed from analyzer-token matching to
   * {@code String.contains} - while a condition on BOTH was pushed down and then answered by the first one alone, with the
   * second dropped from the filter as well (issue #6414, item 2). {@link FetchFromIndexStep} turns the claimed conditions
   * into the positional key the index expects.
   * <p>
   * EVERY condition on an index property is claimed, not just the first - the inner loop used to {@code break} after the
   * first match, which left a second condition on an already-claimed property in the residual filter, answered by
   * {@code String.contains} rather than by the index's analyzer (issue #6427). {@link FetchFromIndexStep} accumulates the
   * conditions claimed for one property into a list and turns them into one lookup per condition rather than one per
   * property, intersecting them via {@code LSMTreeFullTextIndex.intersectPerProperty}: the conjunction then comes from the
   * number of conditions in the query, not from the shape of the index.
   *
   * @param context
   * @param index
   * @param block
   * @param clazz
   *
   * @return
   */
  private IndexSearchDescriptor buildIndexSearchDescriptorForFulltext(final CommandContext context, final Index index,
      final AndBlock block, final DocumentType clazz) {
    final List<String> indexFields = index.getPropertyNames();

    final AndBlock blockCopy = block.copy();
    final AndBlock indexKeyValue = new AndBlock();
    final IndexSearchDescriptor result = new IndexSearchDescriptor();
    result.index = (RangeIndex) index;
    result.keyCondition = indexKeyValue;

    for (final String indexField : indexFields) {
      final String baseFieldName = Index.basePropertyName(indexField);
      final Iterator<BooleanExpression> blockIterator = blockCopy.getSubBlocks().iterator();
      while (blockIterator.hasNext()) {
        final BooleanExpression singleExp = blockIterator.next();
        if (singleExp instanceof ContainsTextCondition textCondition) {
          final Expression left = textCondition.getLeft();
          // Get field name from expression - handle both simple identifiers (e.g. txt) and dotted
          // path expressions (e.g. lst.txt) used with BY ITEM nested property indexes
          if (baseFieldName.equals(left.getDefaultAlias().getStringValue())) {
            final ContainsTextCondition condition = new ContainsTextCondition();
            condition.setLeft(left);
            condition.setRight(textCondition.getRight().copy());
            indexKeyValue.getSubBlocks().add(condition);
            blockIterator.remove();
            // No break: a second (or third...) CONTAINSTEXT on this same property is claimed too, not left for the
            // residual filter to answer with different (case-sensitive, non-tokenized) semantics.
          }
        }
      }
    }

    if (indexKeyValue.getSubBlocks().isEmpty())
      return null;

    result.remainingCondition = blockCopy;
    return result;
  }

  /**
   * given an index and a flat AND block, returns a descriptor on how to process it with an index (index, index key and additional
   * filters to apply after index fetch
   *
   * @param index
   * @param block
   *
   * @return
   */
  private IndexSearchDescriptor buildIndexSearchDescriptor(final CommandContext context, final Index index, final AndBlock block,
      final DocumentType clazz) {
    try {
      return buildIndexSearchDescriptorInternal(context, index, block, clazz);
    } catch (final IndexException e) {
      // Dropped or rebuilt between plannableIndexes() and here: not a candidate for this plan
      logSkippedIndex(index, e);
      return null;
    }
  }

  private IndexSearchDescriptor buildIndexSearchDescriptorInternal(final CommandContext context, final Index index,
      final AndBlock block, final DocumentType clazz) {
    // Only a key index answers "the value equals the key". A FULL_TEXT index - BY ITEM included - answers by analyzer
    // token (so `txt = 'two'` also matched the item 'two words' and 'Two') and parses the key as a query (so '--', '-two'
    // or 'a:b' find nothing), and the vector and geospatial families answer a similarity or a shape. Handing them `=`,
    // IN, CONTAINS, CONTAINSANY, CONTAINSALL and dropping the condition from the residual filter was answering them
    // wrong in both directions; a recheck could remove the extra rows but never bring back the missing ones. CONTAINSTEXT
    // reaches a FULL_TEXT index through buildIndexSearchDescriptorForFulltext instead (issues #8435, #8438).
    final Schema.INDEX_TYPE indexType = index.getType();
    // null: sub-indexes emptied by a concurrent drop or rebuild after plannableIndexes()
    if (indexType == null || !indexType.isExactKeyLookup())
      return null;

    final List<String> indexFields = index.getPropertyNames();
    boolean found = false;

    AndBlock blockCopy = block.copy();
    Iterator<BooleanExpression> blockIterator;

    AndBlock indexKeyValue = new AndBlock();
    BinaryCondition additionalRangeCondition = null;
    // Conditions the index answers with a superset of their rows, which must still be checked on what the index returns: one answered
    // through the lower-casing of a CI index key, or one the index looks up by a part of its operand (a CONTAINSALL, issue #10757)
    List<BooleanExpression> rechecks = null;

    for (String indexField : indexFields) {
      final String baseFieldName = Index.basePropertyName(indexField);

      // A FULL_TEXT index answers a key by analyzer tokens OR-ed together, not by value: handing it `name = 'x'` (or
      // IN, CONTAINS, IS NULL...) and dropping the condition from the residual filter returned every row sharing a
      // single token with 'x'. On a plain property only CONTAINSTEXT may reach it, through
      // buildIndexSearchDescriptorForFulltext (issue #8435). A BY ITEM property keeps its item-lookup behaviour.
      if (index.getType() == FULL_TEXT && !isIndexByItem(index, baseFieldName))
        break;

      final boolean supportNull = index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX;
      final boolean ciCollation = isIndexCaseInsensitive(index, indexFields.indexOf(indexField));
      final boolean byItem = isIndexByItem(index, baseFieldName);
      final boolean byKey = isIndexByKey(index, baseFieldName);
      final boolean byValue = isIndexByValue(index, baseFieldName);
      final boolean wholeCollection = !byItem && !byKey && !byValue && isWholeCollectionKey(index, indexFields.indexOf(indexField));
      final boolean durationKey = isDurationKey(index, indexFields.indexOf(indexField));
      final IndexSearchInfo info = new IndexSearchInfo(baseFieldName, allowsRangeQueries(index) && !wholeCollection && !durationKey,
          isMap(clazz, baseFieldName), byKey, byValue, byItem, supportNull, ciCollation, context);
      if (!ciCollation && info.allowsRange() && baseFieldName.equals(indexField))
        addLikePrefixRange(blockCopy, info, clazz);
      blockIterator = blockCopy.getSubBlocks().iterator();
      boolean indexFieldFound = false;
      boolean rangeOp = false;
      while (blockIterator.hasNext()) {
        BooleanExpression singleExp = blockIterator.next();
        // 5 = id, :lo < id, NOT (id <> 5): the index answers the same condition written with the property on the left (issue #12281)
        boolean indexAware = singleExp.isIndexAware(info);
        if (!indexAware) {
          final BooleanExpression keyForm = indexKeyForm(singleExp, info, clazz);
          if (keyForm != null && keyForm.isIndexAware(info)) {
            singleExp = keyForm;
            indexAware = true;
          }
        }
        if (indexAware && !hasLossyDecimalLiteralBound(singleExp, clazz, baseFieldName, context)) {
          indexFieldFound = true;
          final BooleanExpression keyExp = singleExp.copy();
          indexKeyValue.getSubBlocks().add(keyExp);
          blockIterator.remove();
          // A BY ITEM index over a LIST that can hold nested lists or maps keys them by their text, under the key of the string
          // that spells them: CONTAINS also looks up a one-item operand as that nested list, and is checked on what comes back
          // (issue #11730)
          final boolean nestedItems = keyExp instanceof ContainsCondition contains && info.isIndexByItem()
              && TypeIndexBuilder.byItemValuesMayNest(clazz, baseFieldName);
          if (nestedItems)
            ((ContainsCondition) keyExp).lookUpWholeOperand = true;
          if (nestedItems || singleExp.needsRecheckAfterIndexLookup() || (ciCollation && needsLowerCaseResidual(singleExp, info))
              || (byItem && comparesTheWholeValue(singleExp, baseFieldName))) {
            if (rechecks == null)
              rechecks = new ArrayList<>(2);
            rechecks.add(singleExp);
          }
          if (singleExp instanceof BetweenCondition
              || (singleExp instanceof BinaryCondition condition && condition.getOperator().isRangeOperator())) {
            // a range-shaped condition (BETWEEN, or a single-sided comparison like >/</>=/<=) is terminal for
            // composite-index key building: no further field can be appended as if it were still an ordered
            // equality prefix once the key contains a range component
            rangeOp = true;
          }
          if (rangeOp && info.allowsRange()) {
            // look for the opposite condition, on the same field, for range queries (the other
            // side of the range)
            while (blockIterator.hasNext()) {
              final BooleanExpression written = blockIterator.next();
              // the other side may be written with the value first too (id > 3 AND 10 > id), issue #12281
              final BooleanExpression keyForm = written.isIndexAware(info) ? null : indexKeyForm(written, info, clazz);
              final BooleanExpression next = keyForm != null ? keyForm : written;
              // The other side of a range over field.toLowerCase() is probed lower-cased too, so it must already be.
              // The other side becomes a key the index scan computes with no record, so it must pass the same
              // isIndexAware test as the first side: a bound that reads the record (u <= id, u <= w * 100) is not
              // early calculated and stays in the filter, and the search goes on for a constant partner (issue #9029)
              if (next.createRangeWith(singleExp) && next.isIndexAware(info) && rangePartnerAllowed(singleExp, next, ciCollation, info)
                  && !hasLossyDecimalLiteralBound(next, clazz, baseFieldName, context)) {
                additionalRangeCondition = (BinaryCondition) next;
                blockIterator.remove();
                break;
              }
            }
          }
          break;
        }
      }

      if (indexFieldFound) {
        found = true;
      }
      // an answer that read a parameter's value holds for this binding only
      if (info.isPlanDependsOnValue())
        planDependsOnInputParameters = true;
      if (!indexFieldFound || rangeOp) {
        break;
      }
    }

    if (indexKeyValue.getSubBlocks().size() < index.getPropertyNames().size()) {
      if (!index.supportsOrderedIterations()) {
        return null;
      }
      // A record whose BY ITEM / BY KEY / BY VALUE collection has no element has no entry at all, so a lookup that leaves such a
      // column unbound would miss it although the conditions on the bound columns match it: `m1 CONTAINSKEY 'k'` on
      // (m1 BY KEY, m2 BY VALUE) with an empty m2, `name = 'x'` on (name, tags BY ITEM) with no tags (issue #12444)
      for (int i = indexKeyValue.getSubBlocks().size(); i < indexFields.size(); ++i)
        if (!Index.basePropertyName(indexFields.get(i)).equals(indexFields.get(i)))
          return null;
    }

    if (found) {
      // The user wrote field.toLowerCase() <op> X, but a CI index lower-cases X as well before probing, and its keys hold
      // the lower-cased field. That answers the question only when X is already lower case (and a range over 'A'..'C'
      // becomes one over 'a'..'c'), so the condition stays as a filter on what the index returns (issue #8560)
      if (rechecks != null)
        for (final BooleanExpression recheck : rechecks)
          blockCopy.getSubBlocks().add(recheck.copy());
      return new IndexSearchDescriptor((RangeIndex) index, indexKeyValue, additionalRangeCondition, blockCopy);
    }

    return null;
  }

  /**
   * True when a comparison against a property has a literal bound its key type cannot hold: a BigDecimal on a property that is
   * not a DECIMAL (issue #8872), or an integer above the range a DOUBLE (2^53) or a FLOAT (2^24) holds exactly (issue #8919). A
   * key index converts the bound to its key type, so it would answer for the rounded bound, and neither the rows it returns nor
   * the ones it leaves out follow the exact comparison a scan makes. Such a condition is left to the scan, so the indexed and
   * the unindexed query agree. A double bound on a FLOAT key is not one of them: the FLOAT reads as equal to the double that
   * narrows to it on both sides (issue #8882), and the ordering operators follow that rule too.
   */
  private boolean hasLossyDecimalLiteralBound(final BooleanExpression expression, final DocumentType type, final String field,
      final CommandContext context) {
    final Property property = type.getPropertyIfExists(field);
    // A literal is a parameter by the time the statement is planned (SQLLiteralParameterizer), so the bound of a DATETIME_SECOND,
    // DATETIME_MICROS or DATETIME_NANOS key is read from the parameter: those keys count seconds, microseconds or nanoseconds, a
    // number is milliseconds, and the index cannot hold one that falls between two of its keys (issue #10560). The DATETIME key
    // counts milliseconds and maps such a bound at run time, see IntegralKeyBound#boundTypeOf
    final boolean readsParameters = property != null
        && (property.getType() == Type.DATETIME_SECOND || property.getType() == Type.DATETIME_MICROS
        || property.getType() == Type.DATETIME_NANOS);
    if (expression instanceof BinaryCondition condition)
      return isLossyBound(readsParameters ? boundValue(condition.getRight(), context) : literalValue(condition.getRight(), context),
          property);
    if (expression instanceof BetweenCondition between)
      return isLossyBound(readsParameters ? boundValue(between.getSecond(), context) : literalValue(between.getSecond(), context),
          property)
          || isLossyBound(readsParameters ? boundValue(between.getThird(), context) : literalValue(between.getThird(), context), property);
    if (expression instanceof InCondition in) {
      final MathExpression right = in.getRightMathExpression();
      if (right == null || !right.isLiteral() || !(right.execute((Result) null, context) instanceof Collection<?> values))
        return false;
      for (final Object value : values)
        if (isLossyBound(value, property))
          return true;
    }
    return false;
  }

  /**
   * True when the expression is a bare input parameter ({@code ?} or {@code :name}), possibly wrapped in parentheses,
   * with no method or selector applied to it.
   */
  static boolean isBareInputParameter(final Expression expression) {
    MathExpression math = expression.getMathExpression();
    while (true) {
      if (math instanceof ParenthesisExpression parenthesis && parenthesis.expression != null)
        math = parenthesis.expression.getMathExpression();
      else if (math instanceof BaseExpression base && base.modifier == null && base.expression != null)
        math = base.expression.getMathExpression();
      else
        return math instanceof BaseExpression base && base.modifier == null && base.inputParam != null;
    }
  }

  private static Object literalValue(final Expression expression, final CommandContext context) {
    return expression != null && expression.isLiteral() ? expression.execute((Result) null, context) : null;
  }

  /**
   * The value of a literal, or of a bare input parameter, which makes the plan depend on the parameters it was given: a plan that
   * left a bound out of the index because of its value must not be reused for another one.
   */
  private Object boundValue(final Expression expression, final CommandContext context) {
    if (expression == null)
      return null;
    if (expression.isLiteral())
      return expression.execute((Result) null, context);
    if (!isBareInputParameter(expression))
      return null;
    final Object value = expression.execute((Result) null, context);
    if (value instanceof Number)
      // only a number is judged here, so a datetime parameter keeps the plan reusable
      planDependsOnInputParameters = true;
    return value;
  }

  private static boolean isLossyBound(final Object bound, final Property property) {
    if (property != null && bound instanceof Number number && !(number instanceof BigDecimal)) {
      // A number is epoch milliseconds in SQL, and these keys count seconds, microseconds or nanoseconds: the index would convert a
      // fraction of a millisecond, a NaN, an infinity or (for seconds) a millisecond inside a second to the key it falls in, where
      // the scan compares the number exactly (issue #10560). A DATETIME key counts milliseconds and maps such a bound onto the keys
      // that bound the same set, see IntegralKeyBound#boundTypeOf
      final boolean wholeMilliseconds = number instanceof Byte || number instanceof Short || number instanceof Integer
          || number instanceof Long || number instanceof BigInteger;
      switch (property.getType()) {
      case DATETIME_MICROS, DATETIME_NANOS -> {
        if (!wholeMilliseconds)
          return true;
      }
      case DATETIME_SECOND -> {
        if (!wholeMilliseconds || (!(number instanceof BigInteger) && number.longValue() % 1000L != 0L))
          return true;
      }
      default -> {
      }
      }
    }
    if (bound instanceof BigDecimal)
      // a null property is unreachable (an index needs a declared property); treated as lossy to stay on the safe scan path
      // any non-DECIMAL key type (DOUBLE, FLOAT, INTEGER, LONG) would round or truncate the bound; the scan is slower but exact
      return property == null || property.getType() != Type.DECIMAL;
    if (property == null || !(bound instanceof Byte || bound instanceof Short || bound instanceof Integer || bound instanceof Long
        || bound instanceof BigInteger))
      return false;
    final long exactLimit;
    switch (property.getType()) {
    case DOUBLE -> exactLimit = 1L << 53;
    case FLOAT -> exactLimit = 1L << 24;
    default -> {
      return false;
    }
    }
    if (bound instanceof BigInteger bigInteger)
      return bigInteger.abs().compareTo(BigInteger.valueOf(exactLimit)) > 0;
    final long value = ((Number) bound).longValue();
    return value > exactLimit || value < -exactLimit;
  }

  /**
   * True when {@code next} may be the other side of the range {@code first} opens. Over {@code field.toLowerCase()} on a CI
   * index its bound is probed lower-cased too, so it must already be a lower-case literal (issue #8560).
   */
  private static boolean rangePartnerAllowed(final BooleanExpression first, final BooleanExpression next, final boolean ciCollation,
      final IndexSearchInfo info) {
    if (!ciCollation || !isLowerCaseRewrite(first, info))
      return true;
    return next instanceof BinaryCondition other && BinaryCondition.isLowerCaseLiteral(other.getRight(), info.getContext());
  }

  /**
   * True when a condition answered by a case-insensitive index must still be checked on what the index returns: the plain
   * property's equality or IN (issue #9403), and through {@code field.toLowerCase()} an equality or IN whose operand is
   * not a lower-case literal (a parameter cannot be judged now). A range or BETWEEN is index-aware only with lower-case
   * literal bounds, and an operand that is its own lower-case form is probed as written, so neither needs the check
   * (issue #8560).
   */
  private static boolean needsLowerCaseResidual(final BooleanExpression expression, final IndexSearchInfo info) {
    // The plain property compared to a value is case sensitive, but the folded probe also returns the rows that differ
    // from it only in case: the condition stays as a filter, so the answer is the one a scan gives (issue #9403)
    if (!isLowerCaseRewrite(expression, info))
      return (expression instanceof BinaryCondition condition && condition.getOperator() instanceof EqualsCompareOperator)
          || expression instanceof InCondition;
    final CommandContext context = info.getContext();
    if (expression instanceof BinaryCondition condition)
      return condition.getOperator() instanceof EqualsCompareOperator && !BinaryCondition.isLowerCaseLiteral(condition.getRight(), context);
    if (expression instanceof InCondition in) {
      final MathExpression right = in.getRightMathExpression();
      if (right == null || !right.isLiteral() || !(right.execute((Result) null, context) instanceof Collection<?> values))
        return true;
      for (final Object value : values)
        if (!(value instanceof String string) || !string.equals(string.toLowerCase(Locale.ROOT)))
          return true;
      return false;
    }
    return false;
  }

  /**
   * True when {@code expression} reached a case-insensitive index through {@code field.toLowerCase()} rather than through
   * the plain property.
   */
  private static boolean isLowerCaseRewrite(final BooleanExpression expression, final IndexSearchInfo info) {
    final Expression subject = switch (expression) {
      case BinaryCondition condition -> condition.getLeft();
      case InCondition condition -> condition.getLeft();
      case BetweenCondition condition -> condition.getFirst();
      default -> null;
    };
    return BinaryCondition.isFieldWithLowerCaseMethod(subject, info.getField());
  }

  /**
   * Adds, next to {@code field LIKE 'abc%'}, the range {@code field >= 'abc' AND field < 'abd'} that holds every value
   * the pattern can match, so that an ordered index on the field answers it instead of a scan of the type (issue #8666).
   * <p>
   * The {@code LIKE} itself stays in the block, and is evaluated on what the range returns: the range is only a
   * superset, and the answer never depends on how the index orders its keys. The pattern's literal prefix is what
   * precedes its first wildcard, so {@code 'abc%def'} and {@code 'ab?d%'} are bounded too, by {@code abc} and {@code ab}.
   * <p>
   * Added only where it can be used and cannot be wrong:
   * <ul>
   *   <li>the caller has already ruled out a case-insensitive index, whose keys are lower-cased while the {@code LIKE}
   *   is case sensitive, and a modified key ({@code by key}, {@code by value}, {@code by item});</li>
   *   <li>the property is a declared STRING, so every key is one;</li>
   *   <li>no condition of the block already bounds the field (an equality or a range of the user's own is tighter);</li>
   *   <li>the pattern is known now: a literal, or an input parameter, whose value shapes this plan, which is then not
   *   cached for other parameters.</li>
   * </ul>
   */
  private void addLikePrefixRange(final AndBlock block, final IndexSearchInfo info, final DocumentType clazz) {
    final Property property = clazz.getPropertyIfExists(info.getField());
    if (property == null || property.getType() != Type.STRING)
      return;

    BinaryCondition like = null;
    for (final BooleanExpression expression : block.getSubBlocks()) {
      if (expression.isIndexAware(info))
        return;
      if (like == null && expression instanceof BinaryCondition condition && condition.getOperator() instanceof LikeOperator
          && condition.getLeft().isBaseIdentifier() && info.getField().equals(condition.getLeft().getDefaultAlias().getStringValue())
          && condition.getRight().isLiteral(true))
        like = condition;
    }
    if (like == null || !(like.getRight().execute((Result) null, info.getContext()) instanceof String pattern))
      return;

    final String prefix = QueryHelper.likeLiteralPrefix(pattern);
    if (prefix.isEmpty())
      return;
    if (!like.getRight().isLiteral())
      planDependsOnInputParameters = true;

    block.getSubBlocks().add(comparison(like.getLeft(), new GeOperator(), prefix));
    final String successor = QueryHelper.prefixSuccessor(prefix);
    if (successor != null)
      block.getSubBlocks().add(comparison(like.getLeft(), new LtOperator(), successor));
  }

  private static BinaryCondition comparison(final Expression field, final BinaryCompareOperator operator, final String value) {
    final BinaryCondition condition = new BinaryCondition();
    condition.setLeft(field.copy());
    condition.setOperator(operator);
    condition.setRight(new ValueExpression(value));
    return condition;
  }

  private boolean createsRangeWith(final BinaryCondition left, final BooleanExpression next) {
    if (!(next instanceof final BinaryCondition right))
      return false;

    if (!left.getLeft().equals(right.getLeft()))
      return false;

    final BinaryCompareOperator leftOperator = left.getOperator();
    final BinaryCompareOperator rightOperator = right.getOperator();
    if (leftOperator instanceof GeOperator || leftOperator instanceof GtOperator)
      return rightOperator instanceof LeOperator || rightOperator instanceof LtOperator;

    if (leftOperator instanceof LeOperator || leftOperator instanceof LtOperator)
      return rightOperator instanceof GeOperator || rightOperator instanceof GtOperator;
    return false;
  }

  private boolean allowsRangeQueries(final Index index) {
    return index.supportsOrderedIterations() && !holdsTextOfNonTextProperty(index);
  }

  /**
   * Whether the key at {@code position} is a whole LIST or MAP value. The index orders such keys value by value, while a range
   * predicate on the property (li &lt; 5) is evaluated against the items of the collection, so only the scan answers it (issue
   * #12792).
   */
  private static boolean isWholeCollectionKey(final Index index, final int position) {
    if (!(index instanceof IndexInternal internal) || position < 0)
      return false;
    final byte[] keyTypes = internal.getBinaryKeyTypes();
    return position < keyTypes.length && (keyTypes[position] == BinaryTypes.TYPE_LIST || keyTypes[position] == BinaryTypes.TYPE_MAP);
  }

  /**
   * Whether the key at {@code position} is a DURATION. The index orders such keys by their components (months, days, seconds,
   * nanoseconds), while the scan, ORDER BY, min() and max() order durations by average length (issue #10200): a range on that
   * key is answered by the scan, an equality or an IN by the index (issue #14253).
   */
  private static boolean isDurationKey(final Index index, final int position) {
    if (!(index instanceof IndexInternal internal) || position < 0)
      return false;
    final byte[] keyTypes = internal.getBinaryKeyTypes();
    return position < keyTypes.length && keyTypes[position] == BinaryTypes.TYPE_DURATION;
  }

  /**
   * Whether any key of the index is a DURATION (see {@link #keysOrderOtherThanValues(Index)}). False for an index a concurrent
   * DROP INDEX took away while this is asked: the read that follows reports it.
   */
  private static boolean holdsDurationKeys(final Index index) {
    if (!(index instanceof IndexInternal internal))
      return false;
    final byte[] keyTypes;
    try {
      keyTypes = internal.getBinaryKeyTypes();
    } catch (final IndexException e) {
      return false;
    }
    if (keyTypes == null)
      return false;
    for (final byte keyType : keyTypes)
      if (keyType == BinaryTypes.TYPE_DURATION)
        return true;
    return false;
  }

  private boolean isMap(final DocumentType clazz, final String indexField) {
    final Property prop = clazz.getPropertyIfExists(indexField);
    if (prop == null)
      return false;
    return prop.getType() == Type.MAP;
  }

  private boolean isIndexByKey(final Index index, final String field) {
    for (String o : index.getPropertyNames()) {
      if (o.equalsIgnoreCase(field + " by key"))
        return true;
    }
    return false;
  }

  private boolean isIndexByValue(final Index index, final String field) {
    for (String o : index.getPropertyNames()) {
      if (o.equalsIgnoreCase(field + " by value"))
        return true;
    }
    return false;
  }

  private boolean isIndexByItem(final Index index, final String field) {
    for (String o : index.getPropertyNames()) {
      if (o.equalsIgnoreCase(field + " by item"))
        return true;
    }
    return false;
  }

  /**
   * Whether the condition compares the WHOLE value of the property with its operand ({@code tags = 'a'}, {@code tags IN ['a']}),
   * which a BY ITEM index can only answer with a superset: it is looked up by item, so it returns every collection holding the
   * item, while the comparison matches only the one-item collection equal to it ({@code ['a'] = 'a'}, not {@code ['a','b'] = 'a'}).
   * Such a condition stays as a filter on what the index returns, so the index does not change the answer (issue #15219). The
   * inverted {@code 'a' IN tags} asks for the item and is answered exactly.
   */
  private static boolean comparesTheWholeValue(final BooleanExpression condition, final String field) {
    if (condition instanceof BinaryCondition binary)
      return binary.getOperator() instanceof EqualsCompareOperator;
    if (condition instanceof InCondition in) {
      final Expression left = in.getLeft();
      return left != null && ((left.isBaseIdentifier() && field.equals(left.getDefaultAlias().getStringValue()))
          || BinaryCondition.isFieldWithLowerCaseMethod(left, field));
    }
    return false;
  }

  /**
   * Whether the keys of the index iterate in an order other than that of the values: case-folded (issue #8700), the text of
   * values the schema does not declare as text (see {@link #holdsTextOfNonTextProperty}), or DURATION keys, ordered by their
   * components while durations are ordered by average length (issue #14253). Every reader that stands an ordered walk or a key
   * range of an index in for a sort or a range predicate asks it, in SQL, the select API, Gremlin and openCypher.
   * <p>
   * Conservative for a composite index, as {@link #holdsFoldedKeys(Index)} is: a composite index with one DURATION column serves
   * no sort and no min() / max(), not even on a column before it. For a DURATION key only the order is wrong: an equality, an IN
   * and a prefix lookup on such an index answer the right rows, and the SQL planner refuses a range on the DURATION column only
   * ({@link #isDurationKey(Index, int)}).
   */
  public static boolean keysOrderOtherThanValues(final Index index) {
    return holdsFoldedKeys(index) || holdsTextOfNonTextProperty(index) || holdsDurationKeys(index);
  }

  /**
   * Whether a key of the index is the text of a property that is not declared STRING. Such an index (openCypher CREATE INDEX on
   * a property with no schema type, kept after a later CREATE PROPERTY, or an index on a nested path) keys every value by its
   * text, which orders 12 before 7: neither a range of its keys nor its iteration order is that of the values, so only the scan
   * answers a range or a sort on it. An equality still seeks it. The key of a BY ITEM / BY KEY / BY VALUE column is not looked
   * at: it is the item, key or value inside the collection, never the text of the property itself, and how those indexes key it
   * is not decided by the property being declared.
   * <p>
   * Like {@link #holdsFoldedKeys}, it answers false for an index a concurrent DROP or REBUILD INDEX took away while it was read:
   * the caller's own read of the index says so.
   */
  public static boolean holdsTextOfNonTextProperty(final Index index) {
    final TypeIndex typeIndex = index instanceof TypeIndex t ? t : index instanceof IndexInternal i ? i.getTypeIndex() : null;
    if (typeIndex == null)
      return false;
    try {
      final DocumentType type = typeIndex.getDocumentType();
      final Type[] keyTypes = typeIndex.getKeyTypes();
      final List<String> properties = typeIndex.getPropertyNames();
      if (type == null || keyTypes == null || properties == null)
        return false;
      for (int i = 0; i < keyTypes.length && i < properties.size(); i++)
        if (keyTypes[i] == Type.STRING) {
          final String column = properties.get(i);
          if (!column.equals(Index.basePropertyName(column)))
            continue;
          final Property property = type.getPolymorphicPropertyIfExists(column);
          if (property == null || property.getType() != Type.STRING)
            return true;
        }
      return false;
    } catch (final IndexException e) {
      return false;
    }
  }

  /**
   * Whether any key of the index is stored case-folded: its iteration order is that of the folded keys, so it can neither
   * stand in for a sort nor answer min() / max() with a key. Deliberately conservative for a composite index with one
   * folded column: it is refused even when the ORDER BY only reads a column that is not folded.
   */
  public static boolean holdsFoldedKeys(final Index index) {
    if (!(index instanceof IndexInternal internal))
      return false;
    // Read once: a TypeIndex with no metadata of its own asks its first sub-index, which a concurrent DROP INDEX can take
    // away between two calls, so a null check and a second read can disagree (issue #9332)
    final IndexMetadata metadata = internal.getMetadata();
    return metadata != null && metadata.hasAnyCaseInsensitive();
  }

  /**
   * Whether the key at {@code propertyIndex} of {@code index} is stored case-folded (COLLATE ci). False for an index whose
   * metadata is gone, see {@link #holdsFoldedKeys(Index)}.
   */
  public static boolean isIndexCaseInsensitive(final Index index, final int propertyIndex) {
    if (!(index instanceof IndexInternal internal))
      return false;
    final IndexMetadata metadata = internal.getMetadata();
    return metadata != null && metadata.isCaseInsensitive(propertyIndex);
  }

  /**
   * aggregates multiple index conditions that refer to the same key search
   *
   * @param indexSearchDescriptors
   *
   * @return
   */
  private List<IndexSearchDescriptor> commonFactor(final List<IndexSearchDescriptor> indexSearchDescriptors) {
    //index, key condition, additional filter (to aggregate in OR)
    final Map<RangeIndex, Map<IndexCondPair, OrBlock>> aggregation = new HashMap<>();
    // by the instance of the key condition: a merged search keeps the one of the first branch, and its choice
    final Map<BooleanExpression, RangeChoice> rangeChoices = new IdentityHashMap<>();
    for (final IndexSearchDescriptor item : indexSearchDescriptors) {
      final Map<IndexCondPair, OrBlock> filtersForIndex = aggregation.computeIfAbsent(item.index, k -> new HashMap<>());
      final IndexCondPair extendedCond = new IndexCondPair((AndBlock) item.keyCondition, item.additionalRangeCondition);
      if (item.rangeChoice != null)
        rangeChoices.put(item.keyCondition, item.rangeChoice);

      OrBlock existingAdditionalConditions = filtersForIndex.get(extendedCond);
      if (existingAdditionalConditions == null) {
        existingAdditionalConditions = new OrBlock();
        filtersForIndex.put(extendedCond, existingAdditionalConditions);
      }
      existingAdditionalConditions.getSubBlocks().add(item.remainingCondition);
    }
    final List<IndexSearchDescriptor> result = new ArrayList<>();
    for (final Map.Entry<RangeIndex, Map<IndexCondPair, OrBlock>> item : aggregation.entrySet()) {
      for (final Map.Entry<IndexCondPair, OrBlock> filters : item.getValue().entrySet()) {
        final IndexSearchDescriptor merged = new IndexSearchDescriptor(item.getKey(), filters.getKey().mainCondition(),
            filters.getKey().additionalRange(), filters.getValue());
        merged.rangeChoice = rangeChoices.get(merged.keyCondition);
        result.add(merged);
      }
    }
    return result;
  }

  private void handleBucketsAsTarget(final SelectExecutionPlan plan, final QueryPlanningInfo info, final List<Bucket> buckets,
      final CommandContext context) {
    final Database db = context.getDatabase();

    DocumentType candidateClass = null;
    boolean tryByIndex = true;
    final Set<String> bucketNames = new HashSet<>();

    for (final Bucket parserBucket : buckets) {
      // a bucket named by an input parameter (FROM bucket::name, FROM bucket:?) is resolved into the plan for this execution's
      // bindings only: a plan kept for the next execution of the same text would read the bucket of the first one (#12480)
      if (parserBucket.getInputParam() != null)
        planDependsOnInputParameters = true;

      String name = parserBucket.resolveName(context.getInputParameters());
      Integer bucketId = parserBucket.getBucketNumber();
      // #5636: null-tolerant, matching the name arm below. This method is an index-optimisation PROBE: every other
      // way of failing to resolve a bucket here sets tryByIndex = false and falls through to the ordinary fetch,
      // which reports "Bucket 'x' does not exist" properly. Only the id arm threw, so `SELECT FROM bucket:9999`
      // escaped as a raw SchemaException while `SELECT FROM bucket:unknown` got the real message.
      if (name == null && bucketId != null) {
        final com.arcadedb.engine.Bucket byId = db.getSchema().getBucketByIdIfExists(bucketId);
        if (byId != null)
          name = byId.getName();
      }

      if (bucketId == null && name != null) {
        final com.arcadedb.engine.Bucket bucket = db.getSchema().getBucketByNameIfExists(name);
        if (bucket != null)
          bucketId = bucket.getFileId();
      }

      if (name != null) {
        bucketNames.add(name);
        final DocumentType typez = bucketId != null ? db.getSchema().getTypeByBucketId(bucketId) : null;
        if (typez == null) {
          tryByIndex = false;
          break;
        }
        if (candidateClass == null) {
          candidateClass = typez;
        } else if (!candidateClass.equals(typez)) {
          candidateClass = null;
          tryByIndex = false;
          break;
        }
      } else {
        tryByIndex = false;
        break;
      }

    }

    if (tryByIndex && candidateClass != null) {
      final Identifier typez = new Identifier(candidateClass.getName());
      if (handleTypeAsTargetWithIndexedFunction(plan, bucketNames, typez, info, context))
        return;

      if (handleTypeAsTargetWithIndex(plan, typez, bucketNames, info, context))
        return;

      if (info.orderBy != null && handleClassWithIndexForSortOnly(plan, typez, bucketNames, info, context))
        return;
    }

    Boolean orderByRidAsc = null;//null: no order. true: asc, false:desc
    if (isOrderByRidAsc(info))
      orderByRidAsc = true;
    else if (isOrderByRidDesc(info))
      orderByRidAsc = false;

    if (orderByRidAsc != null)
      info.orderApplied = true;

    // The WHERE stays as the filter after the fetch: its @rid bounds only tell the fetch which pages to skip (issue #14290)
    final List<BooleanExpression> ridBounds = info.flattenedWhereClause != null && info.flattenedWhereClause.size() == 1 ?
        RidPageRange.boundsOf(info.flattenedWhereClause.getFirst()) : null;

    if (buckets.size() == 1) {
      final Bucket parserBucket = buckets.getFirst();

      Integer bucketId = parserBucket.getBucketNumber();
      if (bucketId == null) {
        final String resolvedName = parserBucket.resolveName(context.getInputParameters());
        if (resolvedName != null) {
          final com.arcadedb.engine.Bucket bucket = db.getSchema().getBucketByNameIfExists(resolvedName);
          if (bucket != null)
            bucketId = bucket.getFileId();
        }
      }

      if (bucketId == null)
        throw new SchemaException("Bucket '" + parserBucket + "' does not exist");

      final FetchFromClusterExecutionStep step = new FetchFromClusterExecutionStep(bucketId, context);
      if (Boolean.TRUE.equals(orderByRidAsc))
        step.setOrder(FetchFromClusterExecutionStep.ORDER_ASC);
      else if (Boolean.FALSE.equals(orderByRidAsc))
        step.setOrder(FetchFromClusterExecutionStep.ORDER_DESC);
      step.setRidBounds(ridBounds);
      plan.chain(step);
    } else {
      final int[] bucketIds = new int[buckets.size()];
      for (int i = 0; i < buckets.size(); i++) {
        final Bucket parserBucket = buckets.get(i);

        Integer bucketId = parserBucket.getBucketNumber();
        if (bucketId == null) {
          final String resolvedName = parserBucket.resolveName(context.getInputParameters());
          if (resolvedName != null) {
            final com.arcadedb.engine.Bucket bucket = db.getSchema().getBucketByNameIfExists(resolvedName);
            if (bucket != null)
              bucketId = bucket.getFileId();
          }
        }

        if (bucketId == null) {
          throw new SchemaException("Bucket '" + parserBucket + "' does not exist");
        }
        bucketIds[i] = bucketId;
      }
      final FetchFromClustersExecutionStep step = new FetchFromClustersExecutionStep(bucketIds, context, orderByRidAsc);
      step.setRidBounds(ridBounds);
      plan.chain(step);
    }
  }

  private void handleSubqueryAsTarget(final SelectExecutionPlan plan, final Statement subQuery, final CommandContext context) {
    final BasicCommandContext subCtx = new BasicCommandContext();
    subCtx.setDatabase(context.getDatabase());
    subCtx.setParent(context);
    final InternalExecutionPlan subExecutionPlan = subQuery.createExecutionPlan(subCtx);
    plan.chain(new SubQueryStep(subExecutionPlan, context, subCtx));
  }

  /**
   * When the outer SELECT has shape `SELECT ... FROM (TRAVERSE ...) WHERE <row-local cond>`, push the WHERE into the TRAVERSE step as a post-emit filter.
   * Non-matching vertices still drive expansion (the sub-graph is fully walked), they are just not emitted. This avoids materializing every intermediate vertex
   * as a Result and running each through a separate FilterStep, which is the dominant cost on the common pattern `... WHERE @type = 'X'` that filters a minority
   * class out of a multi-type traversal.
   * <p>
   * The original TraverseStatement node is not mutated: a copy is returned and the outer WHERE is cleared when consumed.
   */
  private Statement maybePushWhereIntoTraverse(final Statement subQuery, final QueryPlanningInfo info) {
    if (!(subQuery instanceof TraverseStatement traverse))
      return subQuery;
    if (info.whereClause == null || info.whereClause.getBaseExpression() == null)
      return subQuery;
    // The TRAVERSE plan chains its SKIP and LIMIT after the traverse step, so a filter pushed into that step would make them count matching rows only
    // (issue #14762): the outer WHERE must filter what the LIMIT left, not the other way round.
    if (traverse.getLimit() != null || traverse.getSkip() != null)
      return subQuery;
    // Conservative: skip if WHERE references parent scope, LET variables, or $current/$parent - any variable at all.
    if (info.whereClause.refersToParent())
      return subQuery;
    if (!variableNamesIn(info.whereClause.toString()).isEmpty())
      return subQuery;

    final TraverseStatement copy = (TraverseStatement) traverse.copy();
    copy.setPostFilter(info.whereClause.copy());
    // WHERE has been consumed by the inner TRAVERSE, so the outer plan must not add another FilterStep for it.
    info.whereClause = null;
    info.flattenedWhereClause = null;
    return copy;
  }

  private boolean isOrderByRidDesc(final QueryPlanningInfo info) {
    if (!hasTargetWithSortedRids(info))
      return false;

    if (info.orderBy == null)
      return false;

    if (info.orderBy.getItems().size() == 1) {
      OrderByItem item = info.orderBy.getItems().getFirst();
      String recordAttr = item.getRecordAttr();
      return RID_PROPERTY.equalsIgnoreCase(recordAttr) && OrderByItem.DESC.equals(item.getType());
    }
    return false;
  }

  private boolean isOrderByRidAsc(final QueryPlanningInfo info) {
    if (!hasTargetWithSortedRids(info))
      return false;

    if (info.orderBy == null)
      return false;

    if (info.orderBy.getItems().size() == 1) {
      final OrderByItem item = info.orderBy.getItems().getFirst();
      final String recordAttr = item.getRecordAttr();
      return RID_PROPERTY.equalsIgnoreCase(recordAttr) && (item.getType() == null || OrderByItem.ASC.equals(
          item.getType()));
    }
    return false;
  }

  private boolean hasTargetWithSortedRids(final QueryPlanningInfo info) {
    if (info.target == null)
      return false;

    if (info.target.getItem() == null)
      return false;

    if (info.target.getItem().getIdentifier() != null)
      return true;
    else if (info.target.getItem().getBucket() != null)
      return true;
    else
      return info.target.getItem().getBucketList() != null;
  }

  /**
   * Tries to calculate which clusters will be impacted by this query
   *
   * @return a set of bucket names this query will fetch from
   */
  private Set<String> calculateTargetBuckets(final QueryPlanningInfo info, final CommandContext context) {
    if (info.target == null)
      return Collections.emptySet();

    final FromItem item = info.target.getItem();
    if (item.getResultSet() != null)
      return Collections.emptySet();

    final Set<String> buckets = new HashSet<>();
    final Database db = context.getDatabase();

    if (item.getIdentifier() != null) {
      if (item.getIdentifier().getStringValue().startsWith("$")) {
        // RESOLVE VARIABLE - use getVariablePath to support nested paths like $parent.$current.@rid
        final Object value = context.getVariablePath(item.toString());
        if (value != null) {
          // Handle RID string (e.g., '#1:143') - Issue #2350
          if (value instanceof String strValue && strValue.startsWith("#")) {
            final RID rid = db.newRID(strValue);
            if (item.getRids() == null) {
              item.setRids(new ArrayList<>());
            }
            item.getRids().add(new Rid(rid));
            item.setIdentifier(null);
          } else if (value instanceof RID rid) {
            // Handle RID object directly
            if (item.getRids() == null) {
              item.setRids(new ArrayList<>());
            }
            item.getRids().add(new Rid(rid));
            item.setIdentifier(null);
          } else if (value instanceof Identifiable || value instanceof ResultSet) {
            // Handle Identifiable or ResultSet through setValue
            item.setValue(value);
            item.setIdentifier(null);
          } else if (value instanceof String typeName) {
            // Handle type name string - resolve as type
            item.setIdentifier(new Identifier(typeName));
          }
          // For other types, keep the identifier as-is and let handleFetchFromTarget deal with it
        }
      }
    }

    if (item.getRids() != null && !item.getRids().isEmpty()) {
      for (final Rid rid : item.getRids()) {
        final PInteger bucket = rid.getBucket();
        if (bucket == null)
          // Computed/parameterized RID (e.g. rid: :param): the bucket is only known at runtime, defer resolution
          return null;
        // #5636: an id this schema does not know is another "cannot determine statically" - the same answer this
        // method already gives for a parameterized bucket - not a reason to abort planning with a SchemaException.
        final com.arcadedb.engine.Bucket byId = db.getSchema().getBucketByIdIfExists(bucket.getValue().intValue());
        if (byId == null)
          return null;
        buckets.add(byId.getName());
      }
      return buckets;
    } else if (item.getInputParams() != null && item.getInputParams().size() > 0) {
      return null;
    } else if (item.getBucket() != null) {
      // If bucket has an input parameter, defer resolution to runtime
      if (item.getBucket().getInputParam() != null) {
        return null;
      }
      String name = item.getBucket().getBucketName();
      if (name == null && item.getBucket().getBucketNumber() != null) {
        // #5636: the `else return null` below already means "cannot determine statically"; leaving the lookup
        // throwing made SELECT FROM bucket:<unknown-id> abort here with a raw SchemaException instead, while the
        // by-name form reached the planner's own "Bucket 'x' does not exist".
        final com.arcadedb.engine.Bucket byId = db.getSchema().getBucketByIdIfExists(item.getBucket().getBucketNumber());
        if (byId != null)
          name = byId.getName();
      }
      if (name != null) {
        buckets.add(name);
        return buckets;
      } else {
        return null;
      }
    } else if (item.getBucketList() != null) {
      for (final Bucket bucket : item.getBucketList().toListOfClusters()) {
        String name = bucket.getBucketName();
        if (name == null) {
          // #5636: same probe contract as the two arms above - the `if (name != null)` guard below is what this
          // was written to reach.
          final com.arcadedb.engine.Bucket byId = db.getSchema().getBucketByIdIfExists(bucket.getBucketNumber());
          if (byId != null)
            name = byId.getName();
        }
        if (name != null) {
          buckets.add(name);
        }
      }
      return buckets;
    } else if (item.getIndex() != null) {
      final String indexName = item.getIndex().getIndexName();
      final Index idx = db.getSchema().getIndexByName(indexName);
      if (idx == null)
        throw new SchemaException("Index '" + indexName + "' does not exist");

      if (idx instanceof TypeIndex index) {
        for (final Index subIdx : index.getSubIndexes())
          buckets.add(db.getSchema().getBucketById(subIdx.getAssociatedBucketId()).getName());
      } else
        buckets.add(db.getSchema().getBucketById(idx.getAssociatedBucketId()).getName());

      if (buckets.isEmpty()) {
        return null;
      }
      return buckets;
    } else if (item.getInputParam() != null) {
      return null;
    } else if (item.getIdentifier() != null) {

      if (item.getIdentifier().getStringValue().startsWith("$")) {
        // RESOLVE VARIABLE
        final Object value = context.getVariable(item.getIdentifier().getStringValue());
        if (value != null) {
          if (value instanceof RID iD)
            item.getRids().add(new Rid(iD));
        }
      } else {
        final String className = item.getIdentifier().getStringValue();
        final DocumentType typez = db.getSchema().getType(className);
        // BY ID, NOT BY NAME (issue #12758): ALTER TYPE ... NAME renames the buckets while the statement is planned, and a name
        // read here no longer matched the one the steps read a moment later, which left the bucket out of the plan
        return new BucketIdSet(db.getSchema(),
            typez.getBuckets(true).stream().mapToInt(com.arcadedb.engine.Bucket::getFileId).toArray());
      }
      // only a $variable target gets here (a type target returned above): it names no bucket, the RIDs it resolved to were added
      // to the target instead
      return buckets;
    }

    return null;
  }
}
