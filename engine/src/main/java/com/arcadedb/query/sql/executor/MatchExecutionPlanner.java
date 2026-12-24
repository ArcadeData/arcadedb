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

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.BucketList;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.FieldMatchPathItem;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.GroupBy;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.InstanceofCondition;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.MatchExpression;
import com.arcadedb.query.sql.parser.MatchFilter;
import com.arcadedb.query.sql.parser.MatchFilterItem;
import com.arcadedb.query.sql.parser.MatchPathItem;
import com.arcadedb.query.sql.parser.MatchStatement;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;
import com.arcadedb.query.sql.parser.NestedProjection;
import com.arcadedb.query.sql.parser.NotBlock;
import com.arcadedb.query.sql.parser.OrBlock;
import com.arcadedb.query.sql.parser.OrderBy;
import com.arcadedb.query.sql.parser.OrderByItem;
import com.arcadedb.query.sql.parser.ParenthesisBlock;
import com.arcadedb.query.sql.parser.Pattern;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.ProjectionItem;
import com.arcadedb.query.sql.parser.RecordAttribute;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.SimpleNode;
import com.arcadedb.query.sql.parser.Skip;
import com.arcadedb.query.sql.parser.Timeout;
import com.arcadedb.query.sql.parser.Unwind;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.Pair;

import java.util.*;
import java.util.stream.Collectors;

/**
 * Created by luigidellaquila on 20/09/16.
 */
public class MatchExecutionPlanner {

  static final String DEFAULT_ALIAS_PREFIX = "$ARCADEDB_DEFAULT_ALIAS_";

  protected final List<MatchExpression>  matchExpressions;
  protected final List<MatchExpression>  notMatchExpressions;
  protected final List<Expression>       returnItems;
  protected final List<Identifier>       returnAliases;
  protected final List<NestedProjection> returnNestedProjections;
  final           boolean                returnElements;
  final           boolean                returnPaths;
  final           boolean                returnPatterns;
  final           boolean                returnPathElements;
  final           boolean                returnDistinct;
  protected final Skip                   skip;
  private final   GroupBy                groupBy;
  private final   OrderBy                orderBy;
  private final   Unwind                 unwind;
  protected final Limit                  limit;
  protected final Timeout                timeout;
  private final   MatchStatement         statement;
  private         boolean                withoutKeyIndexes;

  //post-parsing
  private Pattern                  pattern;
  private List<Pattern>            subPatterns;
  private Map<String, WhereClause> aliasFilters;
  // aliasFilters WITHOUT THE where: OF THE OCCURRENCES THAT READ $depth: WHAT A NODE IS FILTERED BY WHERE NO WALK GAVE $depth A VALUE
  private Map<String, WhereClause> aliasDepthFreeFilters;
  private Map<String, String>      aliasTypes;
  private Map<String, String>      aliasBuckets;
  private Map<String, Rid>         aliasRids;
  // the types of a types: [A, B] item that is not a single type, see applyTypeLists()
  private Map<String, String[]>    aliasTypeLists;
  boolean foundOptional = false;
  private static final long threshold = 100;
  private static final EdgeTraversal[] NO_HOPS = new EdgeTraversal[0];

  public MatchExecutionPlanner(final MatchStatement stm) {
    this.statement = stm;
    this.matchExpressions = stm.getMatchExpressions().stream().map(x -> x.copy()).collect(Collectors.toList());
    this.notMatchExpressions = stm.getNotMatchExpressions().stream().map(x -> x.copy()).collect(Collectors.toList());
    this.returnItems = stm.getReturnItems().stream().map(x -> x.copy()).collect(Collectors.toList());
    this.returnAliases = stm.getReturnAliases().stream().map(x -> x == null ? null : x.copy()).collect(Collectors.toList());
    this.returnNestedProjections = stm.getReturnNestedProjections().stream().map(x -> x == null ? null : x.copy())
        .collect(Collectors.toList());
    this.limit = stm.getLimit() == null ? null : stm.getLimit().copy();
    this.skip = stm.getSkip() == null ? null : stm.getSkip().copy();
    this.timeout = stm.getTimeout() == null ? null : stm.getTimeout().copy();

    this.returnElements = stm.returnsElements();
    this.returnPaths = stm.returnsPaths();
    this.returnPatterns = stm.returnsPatterns();
    this.returnPathElements = stm.returnsPathElements();
    this.returnDistinct = stm.isReturnDistinct();
    this.groupBy = stm.getGroupBy() == null ? null : stm.getGroupBy().copy();
    this.orderBy = stm.getOrderBy() == null ? null : stm.getOrderBy().copy();
    this.unwind = stm.getUnwind() == null ? null : stm.getUnwind().copy();
  }

  /**
   * Plans the root fetch of every alias as if its type had no key index, see {@link SelectExecutionPlanner#withoutKeyIndexes()}:
   * the last attempt of a statement whose index kept being dropped under it (issue #9615).
   */
  public MatchExecutionPlanner withoutKeyIndexes() {
    this.withoutKeyIndexes = true;
    return this;
  }

  public InternalExecutionPlan createExecutionPlan(final CommandContext context) {

    checkOrderByRecordAttributes();
    buildPatterns(context);
    splitDisjointPatterns(context);
    final String scoreAlias = scoreAlias(context);
    final String similarityAlias = similarityAlias(context);

    final SelectExecutionPlan result = new SelectExecutionPlan(context, limit != null ? limit.getPlanningValue(context) : 0);
    final Map<String, Long> estimatedRootEntries = estimateRootEntries(aliasTypes, aliasBuckets, aliasRids, aliasFilters, context);
    // A NODE WHOSE where: READS ANOTHER ALIAS THROUGH $matched CANNOT BE PREFETCHED: THE PREFETCH RUNS BEFORE ANY ALIAS IS
    // BOUND, SO THE PREDICATE WOULD BE FALSE FOR EVERY CANDIDATE AND THE STATEMENT WOULD SILENTLY ANSWER NOTHING (ISSUE #7434)
    // AN UNKNOWN ESTIMATE (AN INDEXED FUNCTION LIKE SEARCH_INDEX THAT CANNOT COUNT ITS RESULT) IS NOT A SMALL ONE: PREFETCHING IT
    // DRAINED THE WHOLE RESULT INTO A LIST BEFORE THE PATTERN STARTED, WHATEVER THE LIMIT (ISSUE #9908). IT IS STREAMED INSTEAD
    // A NODE REACHED THROUGH A while: OR maxDepth: ITEM IS NOT PREFETCHED EITHER: THE RECURSIVE WALK IS RESTRICTED TO THE PREFETCHED
    // CANDIDATES AT EVERY HOP, SO A PATH THROUGH A VERTEX THAT IS NOT ITSELF A CANDIDATE WAS CUT SHORT, AND A where: READING $depth
    // HAS NO VALUE BEFORE ANY TRAVERSAL (ISSUE #10216)
    final Set<String> recursiveTargets = recursiveTargetAliases();
    final Set<String> aliasesToPrefetch = estimatedRootEntries.entrySet().stream()
        .filter(x -> x.getValue() >= 0 && x.getValue() < threshold && matchedDependencies(aliasFilters.get(x.getKey())).isEmpty()
            && !ridReadsMatched(x.getKey()) && !recursiveTargets.contains(x.getKey()))
        .map(x -> x.getKey()).collect(Collectors.toSet());
    // AN OPTIONAL NODE WITH NOTHING TO MATCH IS BOUND TO null, IT DOES NOT EMPTY THE RESULT (ISSUE #12749)
    if (hasMandatoryEmptyAlias(estimatedRootEntries)) {
      // NO ROW CAN MATCH, BUT THE RETURN STILL RUNS OVER THE EMPTY INPUT: A SCALAR AGGREGATE (count(*), sum(), ...) ANSWERS ITS ONE ROW, AS
      // ON A SELECT OF AN EMPTY TYPE, AND THE SKIP STEP STILL REFUSES A NEGATIVE SKIP (ISSUE #12683)
      result.chain(new EmptyStep(context));
      addReturnSteps(result, context, scoreAlias, similarityAlias);
      return result;
    }

    addPrefetchSteps(result, aliasesToPrefetch, context, scoreAlias, similarityAlias);

    if (subPatterns.size() > 1) {
      final CartesianProductStep step = new CartesianProductStep(context);
      final List<Boolean> correlatedSubPatterns = orderSubPatternsByDependencies();
      for (int i = 0; i < subPatterns.size(); i++) {
        final Pattern subPattern = subPatterns.get(i);
        final boolean correlated = correlatedSubPatterns.get(i);
        final InternalExecutionPlan subPlan = createPlanForPattern(subPattern, context, estimatedRootEntries, aliasesToPrefetch,
            correlated);
        // A CORRELATED LEG IS PLANNED AGAIN FOR EVERY OUTER TUPLE: THE FETCH AND FILTER STEPS OF ITS ROOT SELECT DO NOT RESTART
        // THE ALIASES IT READS ARE WHAT ITS ROWS ARE REMEMBERED BY (ISSUE #8443)
        step.addSubPlan(subPlan,
            correlated ? levelContext -> createPlanForPattern(subPattern, levelContext, estimatedRootEntries, aliasesToPrefetch, true) : null,
            correlated ? outerAliasesRead(subPattern) : null, statement);
      }
      result.chain(step);
    } else {
      final InternalExecutionPlan plan = createPlanForPattern(pattern, context, estimatedRootEntries, aliasesToPrefetch, false);
      for (final ExecutionStep step : plan.getSteps()) {
        result.chain((ExecutionStepInternal) step);
      }
    }

    manageNotPatterns(result, pattern, notMatchExpressions, context);

    if (foundOptional) {
      result.chain(new RemoveEmptyOptionalsStep(context));
    }

    addReturnSteps(result, context, scoreAlias, similarityAlias);
    return result;
  }

  /**
   * Chains the steps that turn the matched rows into the {@code RETURN} of the statement: the binding of {@code $matched}, the projection
   * or the {@code $elements}/{@code $paths} rows, {@code DISTINCT}, {@code GROUP BY}, {@code ORDER BY}, {@code SKIP}, {@code LIMIT} and the
   * timeout. Shared by a plan that matches and by one that knows no row can: the aggregate of an empty input still answers its row.
   */
  private void addReturnSteps(final SelectExecutionPlan result, final CommandContext context, final String scoreAlias,
      final String similarityAlias) {
    result.chain(new MatchBindMatchedStep(context, scoreAlias, similarityAlias));

    if (returnElements || returnPaths || returnPatterns || returnPathElements) {
      addReturnStep(result, context);

      if (this.returnDistinct) {
        result.chain(new DistinctExecutionStep(context));
      }
      if (groupBy != null) {
        throw new CommandSQLParsingException(
            "Cannot execute GROUP BY in MATCH query with RETURN $elements, $pathElements, $patterns or $paths");
      }

      if (this.orderBy != null) {
        // these rows have no select list a position could count (issue #14590): ORDER BY 1 is refused, not sorted by a constant
        SelectExecutionPlanner.resolveSelectListPositions(null, orderBy, null, context);
        result.chain(new OrderByStep(orderBy, context, -1));
      }

      if (this.unwind != null) {
        result.chain(new UnwindStep(unwind, context));
      }

      // a negative SKIP is refused by the step, as on the projection branch below (issue #12683)
      if (this.skip != null)
        result.chain(new SkipExecutionStep(skip, context));
      if (this.limit != null && limit.getPlanningValue(context) >= 0) {
        result.chain(new LimitExecutionStep(limit, context));
      }
    } else {
      final QueryPlanningInfo info = new QueryPlanningInfo();
      final List<ProjectionItem> items = new ArrayList<>();
      for (int i = 0; i < this.returnItems.size(); i++) {
        final ProjectionItem item = new ProjectionItem(returnItems.get(i), this.returnAliases.get(i),
            returnNestedProjections.get(i));
        items.add(item);
      }
      info.projection = new Projection(items, returnDistinct);

      info.projection = SelectExecutionPlanner.translateDistinct(info.projection);
      info.distinct = info.projection != null && info.projection.isDistinct();
      if (info.projection != null) {
        info.projection.setDistinct(false);
      }

      info.groupBy = this.groupBy;
      info.orderBy = this.orderBy;
      // ORDER BY 1 / GROUP BY 1 name a column of the RETURN, as in SELECT (issue #14590)
      SelectExecutionPlanner.resolveSelectListPositions(info.projection, info.orderBy, info.groupBy, context);
      info.unwind = this.unwind;
      info.skip = this.skip;
      info.limit = this.limit;

      SelectExecutionPlanner.optimizeQuery(info, context);
      SelectExecutionPlanner.handleProjectionsBlock(result, info, context);
    }

    handleTimeout(result, context);
  }

  /**
   * Refuses an {@code ORDER BY} on a bare record attribute ({@code ORDER BY @rid}, {@code @type}, ...) when the rows it would
   * sort are not records (issue #9911). A {@code RETURN} of projections, {@code $paths} or {@code $patterns} builds new rows
   * out of the matched aliases, with no identity or type of their own, so every sort key was null and the stable sort silently
   * kept the pattern order: a keyset pagination built on it walked an order the engine never produced. Picking one of the
   * aliases for the attribute would be a guess, so the statement is refused with the two forms that do mean something.
   * {@code $elements} and {@code $pathElements} return the records themselves, and so does a {@code RETURN expand(...)}.
   */
  private void checkOrderByRecordAttributes() {
    if (orderBy == null || orderBy.getItems() == null || returnElements || returnPathElements)
      return;
    if (!returnPaths && !returnPatterns && returnItems.size() == 1 && returnItems.getFirst().isExpand())
      return;

    for (final OrderByItem item : orderBy.getItems()) {
      final String attribute = item.getRecordAttr();
      if (attribute == null || isReturnedColumn(attribute))
        continue;
      throw new CommandSQLParsingException("ORDER BY " + attribute
          + " has no meaning on the rows of this MATCH: its RETURN builds new rows out of the matched aliases, which have no "
          + attribute + " of their own. Order by <alias>." + attribute + " or by a column of the RETURN instead, for example "
          + "RETURN a." + attribute + " AS key ... ORDER BY key");
    }
  }

  /** Whether the RETURN projects a column with this exact name, which an ORDER BY of the same name reads first. */
  private boolean isReturnedColumn(final String name) {
    if (returnPaths || returnPatterns)
      return false;
    for (final Identifier alias : returnAliases)
      if (alias != null && name.equals(alias.getStringValue()))
        return true;
    return false;
  }

  /**
   * Chains the statement's own {@code TIMEOUT} clause, last so that it wraps everything the statement does.
   * <p>
   * MATCH accepted no such clause until issue #6304: the grammar had one for SELECT and UPDATE only, so bounding
   * one expensive MATCH meant changing {@code arcadedb.command.timeout} database-wide. The field itself already
   * existed on the shared statement base class, and {@code MatchStatement} was already setting it for the
   * profiled read timeout - which nothing then read.
   */
  private void handleTimeout(final SelectExecutionPlan result, final CommandContext context) {
    final TimeoutStep step = StatementTimeouts.stepFor(timeout, context);
    if (step != null)
      result.chain(step);
  }

  private void manageNotPatterns(final SelectExecutionPlan result, final Pattern pattern,
      final List<MatchExpression> notMatchExpressions, final CommandContext context) {
    for (final MatchExpression exp : notMatchExpressions) {
      if (pattern.aliasToNode.get(exp.getOrigin().getAlias()) == null) {
        throw new CommandSQLParsingException("""
            This kind of NOT expression is not supported (yet). \
            The first alias in a NOT expression has to be present in the positive pattern""");
      }

      if (exp.getOrigin().getFilter() != null) {
        throw new CommandSQLParsingException(
            """
                This kind of NOT expression is not supported (yet): \
                WHERE condition on the initial alias""");
        // TODO implement his
      }

      MatchFilter lastFilter = exp.getOrigin();
      final List<AbstractExecutionStep> steps = new ArrayList<>();
      for (final MatchPathItem item : exp.getItems()) {
        if (item instanceof MultiMatchPathItem) {
          throw new CommandSQLParsingException("This kind of NOT expression is not supported (yet): " + item);
        }
        final PatternEdge edge = new PatternEdge();
        edge.item = item;
        edge.out = new PatternNode();
        edge.out.alias = lastFilter.getAlias();
        edge.in = new PatternNode();
        edge.in.alias = item.getFilter().getAlias();
        final EdgeTraversal traversal = new EdgeTraversal(edge, true);
        final MatchStep step = new MatchStep(context, traversal);
        steps.add(step);
        lastFilter = item.getFilter();
      }
      result.chain(new FilterNotMatchPatternStep(steps, context));
    }
  }

  private void addReturnStep(final SelectExecutionPlan result, final CommandContext context) {
    if (returnElements) {
      result.chain(new ReturnMatchElementsStep(context));
    } else if (returnPaths) {
      result.chain(new ReturnMatchPathsStep(context));
    } else if (returnPatterns) {
      result.chain(new ReturnMatchPatternsStep(context));
    } else if (returnPathElements) {
      result.chain(new ReturnMatchPathElementsStep(context));
    } else {
      final Projection projection = new Projection();
      projection.setItems(new ArrayList<>());
      for (int i = 0; i < returnAliases.size(); i++) {
        final ProjectionItem item = new ProjectionItem();
        item.setExpression(returnItems.get(i));
        item.setAlias(returnAliases.get(i));
        item.setNestedProjection(returnNestedProjections.get(i));
        projection.getItems().add(item);
      }
      result.chain(new ProjectionCalculationStep(projection, context));
    }
  }

  /**
   * @param correlated true when the pattern is a disjoint sub-pattern that reads, through {@code $matched}, an alias bound
   *                   by another sub-pattern, so its root must extend the outer tuple the cartesian product runs it for
   */
  private InternalExecutionPlan createPlanForPattern(final Pattern pattern, final CommandContext context,
      final Map<String, Long> estimatedRootEntries, final Set<String> prefetchedAliases, final boolean correlated) {
    final SelectExecutionPlan plan = new SelectExecutionPlan(context, limit != null ? limit.getPlanningValue(context) : 0);
    final Map<Integer, List<PatternNode>> loneStarts = new HashMap<>();
    final List<EdgeTraversal> sortedEdges = getTopologicalSortedSchedule(estimatedRootEntries, pattern,
        context.getDatabase().getSchema(), loneStarts);

    boolean first = true;
    if (!sortedEdges.isEmpty()) {
      // Populate left context for all edges
      for (final EdgeTraversal edge : sortedEdges) {
        if (edge.edge.out.alias != null) {
          edge.setLeftClass(aliasTypes.get(edge.edge.out.alias));
          edge.setLeftCluster(aliasBuckets.get(edge.edge.out.alias));
          edge.setLeftRid(aliasRids.get(edge.edge.out.alias));
          edge.setLeftClass(aliasTypes.get(edge.edge.out.alias));
          edge.setLeftFilter(aliasDepthFreeFilters.get(edge.edge.out.alias));
        }
        if (edge.edge.in.alias != null) {
          edge.setRightClass(aliasTypes.get(edge.edge.in.alias));
          edge.setRightCluster(aliasBuckets.get(edge.edge.in.alias));
          edge.setRightRid(aliasRids.get(edge.edge.in.alias));
        }
      }

      // THE ALIASES THE STEPS CHAINED SO FAR BIND: EVERY HOP IS WALKED FROM ONE OF THEM, OR IT WALKS FROM NOTHING AND ANSWERS NO ROWS
      final Set<String> boundAliases = new HashSet<>();

      // Try to fuse consecutive simple hops into GAV fused steps
      int i = 0;
      while (i < sortedEdges.size()) {
        final EdgeTraversal edge = sortedEdges.get(i);

        // A NODE AN ALIAS READS THROUGH $matched, BOUND BEFORE THIS EDGE BY A ROOT OF ITS OWN: NO EDGE SCHEDULED BEFORE THE READER
        // LEADS TO IT (ISSUE #13415)
        final List<PatternNode> lone = loneStarts.get(i);
        if (lone != null)
          for (final PatternNode node : lone) {
            if (first) {
              addRootStep(plan, node, context, correlated);
              first = false;
            } else
              joinRootOf(plan, node, context);
            boundAliases.add(node.alias);
          }

        if (first) {
          addStepsFor(plan, edge, sortedEdges, context, true, correlated);
          boundAliases.add(startAlias(edge));
          boundAliases.add(endpointAlias(edge));
          first = false;
          i++;
          continue;
        }

        if (!boundAliases.contains(startAlias(edge))) {
          // THE HOP LEADS INTO A NODE THE ROWS ALREADY BOUND: WALK IT ONCE PER CANDIDATE AND PROBE THE WALKS WITH EVERY ROW, RATHER THAN
          // WALKING IT AGAIN FOR EVERY (ROW, CANDIDATE) PAIR (ISSUE #15159)
          if (boundAliases.contains(endpointAlias(edge)) && canHashJoin(edge)) {
            final PatternNode source = edge.out ? edge.edge.out : edge.edge.in;
            plan.chain(new MatchHashJoinStep(context, source, edge, createRootPlan(source.alias, context)));
            boundAliases.add(startAlias(edge));
            i++;
            continue;
          }
          joinRootOf(plan, edge.out ? edge.edge.out : edge.edge.in, context);
          boundAliases.add(startAlias(edge));
        }

        // Detect a chain of consecutive fusible edges
        final List<EdgeTraversal> chain = collectFusibleChain(sortedEdges, i, context);
        if (chain.size() >= 2) {
          plan.chain(new MatchGAVFusedStep(context, chain, chain.get(0).gavProvider, hopTypes(chain), hopBuckets(chain)));
          for (final EdgeTraversal fused : chain)
            boundAliases.add(endpointAlias(fused));
          i += chain.size();
        } else {
          addStepsFor(plan, edge, sortedEdges, context, false, correlated);
          boundAliases.add(endpointAlias(edge));
          i++;
        }
      }
    } else {
      final PatternNode node = pattern.getAliasToNode().values().iterator().next();
      if (prefetchedAliases.contains(node.alias)) {
        //from prefetch
        plan.chain(new MatchFirstStep(context, node, null, correlated));
      } else {
        //from actual execution plan
        plan.chain(new MatchFirstStep(context, node, createRootPlan(node.alias, context), correlated));
      }
    }
    return plan;
  }

  /**
   * Collects a chain of consecutive edges starting at {@code startIdx} that can be fused
   * into a single GAV CSR traversal. An edge is fusible if:
   * <ul>
   *   <li>It uses a simple out/in method (not outE/inE/bothE/field access)</li>
   *   <li>It has no while condition or max depth</li>
   *   <li>Neither of its ends is optional</li>
   *   <li>A GAV provider covers all required edge types</li>
   * </ul>
   */
  private List<EdgeTraversal> collectFusibleChain(final List<EdgeTraversal> edges, final int startIdx,
      final CommandContext context) {
    final List<EdgeTraversal> chain = new ArrayList<>();
    GraphTraversalProvider sharedProvider = null;
    // The aliases the chain has bound so far, its start included: a hop that reaches one again closes a cycle the walk does not check
    final Set<String> aliasesInChain = new HashSet<>();
    String previousEndpoint = null;

    for (int i = startIdx; i < edges.size(); i++) {
      final EdgeTraversal et = edges.get(i);
      if (!isFusibleEdge(et))
        break;
      final String startAlias = et.out ? et.edge.out.alias : et.edge.in.alias;
      final String endpointAlias = endpointAlias(et);
      // THE FUSED WALK IS ONE PATH, EACH HOP LEAVING FROM THE NODE THE HOP BEFORE IT ARRIVED AT. A SCHEDULE OF A PATTERN THAT
      // BRANCHES (a->b, b->c, c->d IS SCHEDULED c->d THEN a->b, FROM b) HAS CONSECUTIVE HOPS THAT ARE NOT SUCH A PATH, AND WALKING
      // THEM AS ONE BOUND THE NEIGHBOURS OF THE WRONG VERTEX (ISSUE #10435)
      if (previousEndpoint != null && !startAlias.equals(previousEndpoint))
        break;
      if (!aliasesInChain.isEmpty() && aliasesInChain.contains(endpointAlias))
        break;
      // THE FUSED CSR WALK BINDS THE ALIASES IT REACHES WITHOUT EVALUATING THEIR where:, SO A FILTERED HOP STAYS ON THE
      // REGULAR MatchStep, WHICH DOES (AND BINDS $matched FOR IT, ISSUE #7434). THE SAME GOES FOR A RID, WHICH IT DOES NOT
      // COMPARE. THE TYPE AND THE BUCKET IT DOES: SEE MatchGAVFusedStep
      if (aliasFilters.get(endpointAlias) != null || aliasRids.get(endpointAlias) != null)
        break;

      // Find provider for this edge's labels
      final String[] edgeLabels = extractEdgeLabels(et);
      final GraphTraversalProvider provider = edgeLabels.length == 0
          ? GraphTraversalProviderRegistry.findProvider(context.getDatabase())
          : GraphTraversalProviderRegistry.findProvider(context.getDatabase(), edgeLabels);
      if (provider == null)
        break;

      if (sharedProvider == null)
        sharedProvider = provider;
      else if (sharedProvider != provider)
        break; // Different providers, can't fuse

      et.gavProvider = provider;
      chain.add(et);
      aliasesInChain.add(startAlias);
      aliasesInChain.add(endpointAlias);
      previousEndpoint = endpointAlias;
    }

    return chain;
  }

  /** The alias the traversal of {@code et} binds: the edge's in-side when walked forward, its out-side when walked backwards. */
  private static String endpointAlias(final EdgeTraversal et) {
    return et.out ? et.edge.in.alias : et.edge.out.alias;
  }

  /** The alias the traversal of {@code et} is walked from: the edge's out-side when walked forward, its in-side when walked backwards. */
  static String startAlias(final EdgeTraversal et) {
    return et.out ? et.edge.out.alias : et.edge.in.alias;
  }

  /**
   * Binds the alias a scheduled hop is walked from when no step before it has: a later pass of the schedule starts there, which happens
   * when edges walked only forward converge on a node (issue #15140), or for a node bound by a root of its own because an alias reads it
   * through {@code $matched} (issue #13415). Its candidates are fetched like a root and joined to the rows matched so far, so the hop is
   * walked from a bound alias instead of from nothing. An optional node is never a root, so a hop walked from an unbound optional one is
   * refused rather than planned to answer silently empty.
   */
  private void joinRootOf(final SelectExecutionPlan plan, final PatternNode source, final CommandContext context) {
    if (source.isOptionalNode())
      throw new CommandSQLParsingException("""
          This query contains MATCH conditions that cannot be evaluated, \
          like an undefined alias or a circular dependency on a $matched condition.""");
    final String alias = source.alias;
    final boolean readsMatched = collectMatchedAliases(aliasFilters.get(alias), new HashSet<>()) > 0 || ridReadsMatched(alias);
    plan.chain(new MatchJoinRootStep(context, source, createRootPlan(alias, context),
        readsMatched ? perRowContext -> createRootPlan(alias, perRowContext) : null));
  }

  /**
   * Whether the hop from an unbound source into an already bound node can be served by {@link MatchHashJoinStep}: the walk from a
   * candidate of the source must not depend on the row it is joined to. So neither end, nor the hop itself, reads anything through
   * {@code $matched}; neither end is optional (an optional node is never a root, and an optional hop keeps rows with no match) nor keeps
   * a {@code $score}/{@code $similarity} (the step that binds a scoring node keeps the score it was evaluated with, per row); and the
   * hop is a plain {@code out()}/{@code in()}/{@code both()}, which reaches a vertex identified by its RID.
   */
  private boolean canHashJoin(final EdgeTraversal edge) {
    final PatternNode from = edge.edge.out;
    final PatternNode to = edge.edge.in;
    if (from.isOptionalNode() || to.isOptionalNode() || from.bindsScoring() || to.bindsScoring())
      return false;
    final MatchPathItem item = edge.edge.item;
    if (item instanceof MultiMatchPathItem || item instanceof FieldMatchPathItem || directionFor(item, true) == null)
      return false;
    if (collectMatchedAliases(item, new HashSet<>()) > 0)
      return false;
    for (final PatternNode node : new PatternNode[] { from, to })
      if (collectMatchedAliases(aliasFilters.get(node.alias), new HashSet<>()) > 0 || ridReadsMatched(node.alias))
        return false;
    return true;
  }

  /** Per hop of a fused chain, the type the pattern gives the node it reaches, null where it gives none. */
  private String[] hopTypes(final List<EdgeTraversal> chain) {
    final String[] types = new String[chain.size()];
    for (int i = 0; i < types.length; i++)
      types[i] = aliasTypes.get(endpointAlias(chain.get(i)));
    return types;
  }

  /** Per hop of a fused chain, the bucket the pattern gives the node it reaches, null where it gives none. */
  private String[] hopBuckets(final List<EdgeTraversal> chain) {
    final String[] buckets = new String[chain.size()];
    for (int i = 0; i < buckets.length; i++)
      buckets[i] = aliasBuckets.get(endpointAlias(chain.get(i)));
    return buckets;
  }

  /**
   * Returns true if this edge traversal is a simple out/in hop that can be CSR-fused.
   */
  private static boolean isFusibleEdge(final EdgeTraversal et) {
    if (et.edge.item instanceof MultiMatchPathItem)
      return false;
    if (et.edge.item instanceof FieldMatchPathItem)
      return false;
    // THE NODE A HOP BINDS IS ITS out SIDE WHEN IT IS WALKED BACKWARDS, AND A HOP FROM AN OPTIONAL NODE CAN START FROM null (ISSUE #15446)
    if (et.edge.in.isOptionalNode() || et.edge.out.isOptionalNode())
      return false;

    final var filter = et.edge.item.getFilter();
    if (filter != null) {
      if (filter.getWhileCondition() != null)
        return false;
      if (filter.getMaxDepth() != null)
        return false;
    }

    // Check that the method is a simple out/in (not outE/inE/bothE/outV/inV)
    final String methodName = et.edge.item.getMethod().methodName.getStringValue().toLowerCase(Locale.ENGLISH);
    return "out".equals(methodName) || "in".equals(methodName) || "both".equals(methodName);
  }

  /**
   * Extracts edge type labels from a MATCH edge traversal's method parameters. Package-visible: also reused by
   * {@link MatchEdgeTraverser}'s GAV expand-into fast path to pass the pattern's edge type(s) through to the
   * provider instead of matching on any edge type (#6670).
   */
  static String[] extractEdgeLabels(final EdgeTraversal et) {
    final var params = et.edge.item.getMethod().params;
    if (params == null || params.isEmpty())
      return new String[0];
    final String[] labels = new String[params.size()];
    for (int i = 0; i < params.size(); i++)
      labels[i] = params.get(i).toString().replace("'", "").replace("\"", "").trim();
    return labels;
  }

  /**
   * Returns the {@link Vertex.DIRECTION} a GAV-accelerated traversal must query for a pattern edge's method
   * (out/in/both), as seen from the vertex the traversal actually starts from - {@code forward} says whether
   * that's the edge's syntactic out-side ({@code true}, e.g. {@link MatchEdgeTraverser}/a fused chain hop with
   * {@code et.out}) or its in-side ({@code false}, e.g. {@link MatchReverseEdgeTraverser}/a hop with
   * {@code !et.out}, which runs the method's reverse - the same out&harr;in flip
   * {@link com.arcadedb.query.sql.parser.MethodCall#executeReverse} applies elsewhere). "both" has no opposite
   * and stays as-is regardless of {@code forward}.
   * <p>
   * Returns {@code null} when the item has no single direction to ask a provider about (no method, or a method
   * other than out/in/both) - the caller must then fall back to the slow, always-correct traversal instead.
   * Package-visible: shared by {@link MatchEdgeTraverser}/{@link MatchReverseEdgeTraverser}'s single-hop
   * expand-into fast path and {@link MatchGAVFusedStep}'s multi-hop fused DFS, both of which need the identical
   * mapping (#6670).
   */
  static Vertex.DIRECTION directionFor(final MatchPathItem item, final boolean forward) {
    if (item == null || item.getMethod() == null)
      return null;
    return switch (item.getMethod().methodName.getStringValue().toLowerCase(Locale.ENGLISH)) {
      case "out" -> forward ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN;
      case "in" -> forward ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT;
      case "both" -> Vertex.DIRECTION.BOTH;
      default -> null;
    };
  }

  /**
   * sort edges in the order they will be matched
   *
   * @param loneStarts filled with the nodes bound by a root of their own, by the position in the schedule of the edge they are bound
   *                   before: the start of a pass that scheduled no edge, when nothing else could start (issue #13415)
   */
  private List<EdgeTraversal> getTopologicalSortedSchedule(final Map<String, Long> estimatedRootEntries, final Pattern pattern,
      final Schema schema, final Map<Integer, List<PatternNode>> loneStarts) {
    final List<EdgeTraversal> resultingSchedule = new ArrayList<>();
    final Map<String, Set<String>> remainingDependencies = getDependencies(pattern);
    final Set<PatternNode> visitedNodes = new HashSet<>();
    final Set<PatternEdge> visitedEdges = new HashSet<>();

    // Sort the possible root vertices in order of estimated size, since we want to start with a small vertex set.
    final List<Pair<Long, String>> rootWeights = new ArrayList<>();
    // AN UNKNOWN ESTIMATE IS AN INDEXED FUNCTION: A BETTER ENTRY POINT THAN A SCAN OF A LARGE TYPE, BUT NOT BETTER THAN A RID OR A
    // SET KNOWN TO BE SMALL. RANKED AS -1 IT BEAT EVEN THOSE (ISSUE #9908). THE UNKNOWN ESTIMATE OF A TYPE THAT HOLDS LIGHT EDGES
    // IS THE OPPOSITE: ITS FETCH WALKS THE EDGE LISTS OF EVERY VERTEX, SO IT RANKS LAST (ISSUE #14904)
    for (final Map.Entry<String, Long> root : estimatedRootEntries.entrySet()) {
      final long estimate = root.getValue();
      final String typeName = aliasTypes.get(root.getKey());
      // A types: LIST WITH SUCH A TYPE IS FETCHED THE SAME WAY WHEN IT IS THE ROOT (ISSUE #14949)
      final String[] typeList = typeName == null ? aliasTypeLists.get(root.getKey()) : null;
      final long weight = estimate >= 0 ?
          estimate :
          (typeName != null && EdgeType.holdsLightweightEdges(schema.getType(typeName)))
              || (typeList != null && holdsLightweightEdges(typeList, schema)) ? Long.MAX_VALUE : threshold;
      rootWeights.add(new Pair<>(weight, root.getKey()));
    }
    rootWeights.sort(Comparator.comparing(Pair::getFirst));
    preferRootsWalkingFromStoringSides(rootWeights, pattern, schema);

    // Add the starting vertices, in the correct order, to an ordered set.
    final Set<String> remainingStarts = new LinkedHashSet<>();
    for (final Pair<Long, String> item : rootWeights) {
      remainingStarts.add(item.getSecond());
    }
    // Add all the remaining aliases after all the suggested start points.
    remainingStarts.addAll(pattern.aliasToNode.keySet());

    // A NODE WITH NO rid:, type: OR bucket: HAS NO ESTIMATE, BUT IT CAN START A PATTERN TOO, FROM EVERY VERTEX (ISSUE #12743): LEFT
    // OUT, AN EDGE WALKED ONLY FORWARD WOULD NOT WAIT FOR SUCH A SOURCE AND WOULD BE WALKED BACKWARDS FROM ITS TARGET. AN ALIAS
    // BOUND BY ANOTHER SUB-PATTERN IS NOT IN THE DEPENDENCIES: THE OUTER TUPLE SUPPLIES IT
    final Set<String> rootCandidates = new HashSet<>(estimatedRootEntries.keySet());
    for (final String alias : pattern.aliasToNode.keySet())
      if (aliasRids.get(alias) == null && aliasTypes.get(alias) == null && aliasBuckets.get(alias) == null
          && remainingDependencies.get(alias).isEmpty())
        rootCandidates.add(alias);
    // THE $matched READS AS WRITTEN: remainingDependencies FORGETS THEM AS THE SCHEDULE BINDS THE ALIASES, AND WHETHER A SOURCE CAN BE
    // BOUND BEFORE THE TARGET OF ITS EDGE WALKED ONLY FORWARD DEPENDS ON WHAT IT READS, NOT ON WHAT IS LEFT TO BIND (ISSUE #13415)
    final Map<String, Set<String>> declaredDependencies = getDependencies(pattern);
    // THE STARTS OF THE PASSES THAT SCHEDULED NO EDGE, UNDONE (ISSUE #12943): BOUND BY A ROOT OF THEIR OWN ONLY WHEN NOTHING ELSE CAN
    // START, SO THAT A SCHEDULE THAT WORKED BEFORE IS NOT CHANGED (ISSUE #13415)
    final Set<PatternNode> emptyPassStarts = new LinkedHashSet<>();
    while (resultingSchedule.size() < pattern.numOfEdges) {
      // Start a new depth-first pass, adding all nodes with satisfied dependencies.
      // 1. Find a starting vertex for the depth-first pass. A node that an edge walked only forward leads to waits for that
      //    edge's source when the source can be a root itself: started from, the node would have to walk the edge backwards
      //    (issue #10216). So does an untyped node an outE()/inE()/bothE() hop leads to: it only ever binds an edge, and an
      //    untyped root scans the vertices (issue #14712). The first pass prefers a start from which the schedule reaches every
      //    node; when none does (edges walked only forward that converge on one node, issue #15140) the cheapest start that does
      //    not wait is taken, and only when nothing else can start one that waits. A source left to a later pass is joined to the
      //    rows matched before it
      PatternNode startingNode = null;
      for (int pass = 0; pass < 3 && startingNode == null; pass++) {
        final List<String> startsToRemove = new ArrayList<>();
        for (final String currentAlias : remainingStarts) {
          final PatternNode currentNode = pattern.aliasToNode.get(currentAlias);

          if (currentNode == null) {
            // THE ROOT ESTIMATES COVER EVERY ALIAS OF THE STATEMENT: ONE BOUND BY ANOTHER DISJOINT SUB-PATTERN IS NOT A START HERE
            startsToRemove.add(currentAlias);
          } else if (visitedNodes.contains(currentNode)) {
            // If a previous traversal already visited this alias, remove it from further consideration.
            startsToRemove.add(currentAlias);
          } else if ((remainingDependencies.get(currentAlias) == null || remainingDependencies.get(currentAlias).isEmpty())
              && (pass > 1 || (!waitsForAForwardOnlySource(currentNode, visitedNodes, rootCandidates, declaredDependencies)
              && !isUntypedEdgeNode(currentNode)
              && (pass > 0 || !visitedNodes.isEmpty()
              || reachesEveryNodeKeepingForwardOnlyEdgesForward(currentNode, pattern, remainingDependencies, rootCandidates))))) {
            // If it hasn't been visited, and has all dependencies satisfied, visit it.
            startsToRemove.add(currentAlias);
            startingNode = currentNode;
            break;
          }
        }
        startsToRemove.forEach(remainingStarts::remove);
      }

      // NOTHING CAN START: EVERY NODE LEFT READS, THROUGH $matched, A NODE NOT BOUND YET, OR WAS THE START OF A PASS THAT SCHEDULED NO
      // EDGE. SUCH A START IS BOUND BY A ROOT OF ITS OWN AND STARTS ITS PASS AGAIN, KEPT EVEN WHEN IT SCHEDULES NOTHING: THE NODES AFTER
      // IT ARE JOINED TO IT. THE COMMON SHAPE: A SOURCE THAT READS THE TARGET OF ITS EDGE WALKED ONLY FORWARD, WHICH THEN WALKS THE EDGE
      // FORWARD INTO THE BOUND TARGET. WALKED BACKWARDS FROM THE TARGET INSTEAD, A while: WOULD BE EVALUATED ON THE VERTICES OF THE
      // OTHER END OF EVERY PATH (ISSUE #13415)
      boolean boundByItsOwnRoot = false;
      if (startingNode == null) {
        startingNode = firstUnboundEmptyPassStart(emptyPassStarts, visitedNodes, remainingDependencies);
        if (startingNode != null) {
          loneStarts.computeIfAbsent(resultingSchedule.size(), k -> new ArrayList<>(1)).add(startingNode);
          boundByItsOwnRoot = true;
        }
      }

      if (startingNode == null) {
        // We didn't manage to find a valid root, and yet we haven't constructed a complete schedule.
        // This means there must be a cycle in our dependency graph, or all dependency-free nodes are optional.
        // Therefore, the query is invalid.
        throw new CommandSQLParsingException("""
            This query contains MATCH conditions that cannot be evaluated, \
            like an undefined alias or a circular dependency on a $matched condition.""");
      }

      // 2. Having found a starting vertex, traverse its neighbors depth-first,
      //    adding any non-visited ones with satisfied dependencies to our schedule.
      final int scheduledBefore = resultingSchedule.size();
      // The dependency sets the start satisfies, to undo an empty pass: allocated only when an alias reads it through $matched
      List<Set<String>> satisfiedByStart = null;
      for (final Set<String> dependencies : remainingDependencies.values())
        if (dependencies.contains(startingNode.alias)) {
          if (satisfiedByStart == null)
            satisfiedByStart = new ArrayList<>(2);
          satisfiedByStart.add(dependencies);
        }
      updateScheduleStartingAt(startingNode, visitedNodes, visitedEdges, remainingDependencies, resultingSchedule, rootCandidates,
          !visitedNodes.isEmpty());
      if (resultingSchedule.size() == scheduledBefore && !boundByItsOwnRoot) {
        // A pass that schedules no edge binds nothing (only the first scheduled edge gets a root step): left visited, the node
        // would have a later edge walked from it unbound (issue #12943). The pass never recursed, so this undoes all it changed.
        // The node is NOT put back among the starts: started after another pass, it would bind nothing either. When no edge reaches
        // it later and nothing else can start, it is bound by a root of its own above rather than walked from unbound (#13415)
        visitedNodes.remove(startingNode);
        if (satisfiedByStart != null)
          for (final Set<String> dependencies : satisfiedByStart)
            dependencies.add(startingNode.alias);
        emptyPassStarts.add(startingNode);
      }
    }

    if (resultingSchedule.size() != pattern.numOfEdges) {
      throw new AssertionError("Incorrect number of edges: " + resultingSchedule.size() + " vs " + pattern.numOfEdges);
    }

    return resultingSchedule;
  }

  /**
   * Moves ahead, keeping their order by size, the roots from which every hop over an edge type declared unidirectional
   * is walked from the vertex that stores it (issue #8625). Such a type writes no incoming side, so a hop walked from
   * its target is answered by the query's {@link IncomingEdgeLookup}, which scans the whole type once; a root that
   * reaches the whole pattern without it reads the adjacency lists the edges are stored in. Nothing moves when the
   * pattern has no such hop, or when no root avoids it.
   */
  private static void preferRootsWalkingFromStoringSides(final List<Pair<Long, String>> rootWeights, final Pattern pattern,
      final Schema schema) {
    final Map<PatternEdge, PatternNode> storingSides = new HashMap<>();
    for (final PatternNode node : pattern.aliasToNode.values())
      for (final PatternEdge edge : node.out) {
        final PatternNode storingSide = storingSide(edge, schema);
        if (storingSide != null)
          storingSides.put(edge, storingSide);
      }
    if (storingSides.isEmpty())
      return;

    final List<Pair<Long, String>> reaching = new ArrayList<>(rootWeights.size());
    final List<Pair<Long, String>> others = new ArrayList<>(rootWeights.size());
    for (final Pair<Long, String> root : rootWeights) {
      final PatternNode node = pattern.aliasToNode.get(root.getSecond());
      if (node != null && reachesAllFromStoringSides(node, pattern, storingSides))
        reaching.add(root);
      else
        others.add(root);
    }
    if (reaching.isEmpty() || others.isEmpty())
      return;
    rootWeights.clear();
    rootWeights.addAll(reaching);
    rootWeights.addAll(others);
  }

  /**
   * The pattern node a hop over an edge type declared unidirectional stores its edges on: the out-side of an
   * {@code out()}/{@code outE()} hop, the in-side of an {@code in()}/{@code inE()} one. Null for a hop that is walked
   * as cheaply from either end, or whose direction this cannot tell.
   */
  private static PatternNode storingSide(final PatternEdge edge, final Schema schema) {
    if (edge.item instanceof MultiMatchPathItem || edge.item instanceof FieldMatchPathItem || edge.item.getMethod() == null)
      return null;
    final String methodName = edge.item.getMethod().methodName.getStringValue().toLowerCase(Locale.ENGLISH);
    final boolean outward = "out".equals(methodName) || "oute".equals(methodName);
    if (!outward && !"in".equals(methodName) && !"ine".equals(methodName))
      return null;

    // A label written as a parameter or an expression is not resolved here: its text names no type, so the hop is not
    // seen as unidirectional and the roots keep their size order. Only the preference is lost, never an edge
    final List<Expression> params = edge.item.getMethod().params;
    final String[] labels = new String[params == null ? 0 : params.size()];
    for (int i = 0; i < labels.length; i++)
      labels[i] = params.get(i).toString().replace("'", "").replace("\"", "").trim();
    if (!IncomingEdgeLookup.isAnyUnidirectional(schema, labels))
      return null;
    return outward ? edge.out : edge.in;
  }

  private static boolean reachesAllFromStoringSides(final PatternNode root, final Pattern pattern,
      final Map<PatternEdge, PatternNode> storingSides) {
    final Set<PatternNode> visited = new HashSet<>();
    final ArrayDeque<PatternNode> queue = new ArrayDeque<>();
    visited.add(root);
    queue.add(root);
    while (!queue.isEmpty()) {
      final PatternNode current = queue.poll();
      for (final PatternEdge edge : current.out) {
        final PatternNode storingSide = storingSides.get(edge);
        if ((storingSide == null || storingSide == current) && visited.add(edge.in))
          queue.add(edge.in);
      }
      for (final PatternEdge edge : current.in) {
        final PatternNode storingSide = storingSides.get(edge);
        if ((storingSide == null || storingSide == current) && visited.add(edge.out))
          queue.add(edge.out);
      }
    }
    return visited.size() == pattern.aliasToNode.size();
  }

  /**
   * Start a depth-first traversal from the starting node, adding all viable unscheduled edges and vertices.
   *
   * @param startNode             the node from which to start the depth-first traversal
   * @param visitedNodes          set of nodes that are already visited (mutated in this function)
   * @param visitedEdges          set of edges that are already visited and therefore don't need to be scheduled (mutated in this
   *                              function)
   * @param remainingDependencies dependency map including only the dependencies that haven't yet been satisfied (mutated in this
   *                              function)
   * @param resultingSchedule     the schedule being computed i.e. appended to (mutated in this function)
   * @param boundNeighboursFirst  true for the start of a pass after the first: nothing has bound it, so its edges to nodes an earlier
   *                              pass visited are scheduled first, and a hop walked from such a neighbour binds it. Otherwise the first
   *                              hop of the pass is walked from it, and it has to be fetched and joined to the rows matched so far
   *                              (issue #15140)
   */
  private void updateScheduleStartingAt(final PatternNode startNode, final Set<PatternNode> visitedNodes,
      final Set<PatternEdge> visitedEdges, final Map<String, Set<String>> remainingDependencies,
      final List<EdgeTraversal> resultingSchedule, final Set<String> rootCandidates, final boolean boundNeighboursFirst) {
    // Arcadedb requires the schedule to contain all edges present in the query, which is a stronger condition
    // than simply visiting all nodes in the query. Consider the following example query:
    //     MATCH {
    //         class: A,
    //         as: foo
    //     }.in() {
    //         as: bar
    //     }, {
    //         class: B,
    //         as: bar
    //     }.out() {
    //         as: foo
    //     } RETURN $matches
    // The schedule for the above query must have two edges, even though there are only two nodes and they can both
    // be visited with the traversal of a single edge.
    //
    // To satisfy it, we obey the following for each non-optional node:
    // - ignore edges to neighboring nodes which have unsatisfied dependencies;
    // - for visited neighboring nodes, add their edge if it wasn't already present in the schedule, but do not
    //   recurse into the neighboring node;
    // - for unvisited neighboring nodes with satisfied dependencies, add their edge and recurse into them.
    visitedNodes.add(startNode);
    for (final Set<String> dependencies : remainingDependencies.values()) {
      dependencies.remove(startNode.alias);
    }

    final Map<PatternEdge, Boolean> edges = new LinkedHashMap<>();
    if (boundNeighboursFirst) {
      // Only the edges walked FROM the visited neighbour bind the start: an in-edge (walked from its source) and a bidirectional out-edge
      // (flipped below). A plain out-edge to a visited node is walked from the start, so it must not come first
      for (final PatternEdge inEdge : startNode.in)
        if (inEdge.out != startNode && visitedNodes.contains(inEdge.out))
          edges.put(inEdge, false);
      for (final PatternEdge outEdge : startNode.out)
        if (outEdge.in != startNode && visitedNodes.contains(outEdge.in) && (startNode.optional || outEdge.item.isBidirectional()))
          edges.put(outEdge, true);
    }
    for (final PatternEdge outEdge : startNode.out) {
      edges.put(outEdge, true);
    }
    for (final PatternEdge inEdge : startNode.in) {
      edges.put(inEdge, false);
    }

    for (final Map.Entry<PatternEdge, Boolean> edgeData : edges.entrySet()) {
      final PatternEdge edge = edgeData.getKey();
      final boolean isOutbound = edgeData.getValue();
      final PatternNode neighboringNode = isOutbound ? edge.in : edge.out;

      if (!remainingDependencies.get(neighboringNode.alias).isEmpty()) {
        // Unsatisfied dependencies, ignore this neighboring node.
        continue;
      }

      if (visitedNodes.contains(neighboringNode)) {
        if (!visitedEdges.contains(edge)) {
          // If we are executing in this block, we are in the following situation:
          // - the startNode has not been visited yet;
          // - it has a neighboringNode that has already been visited;
          // - the edge between the startNode and the neighboringNode has not been scheduled yet.
          //
          // The isOutbound value shows us whether the edge is outbound from the point of view of the startNode.
          // However, if there are edges to the startNode, we must visit the startNode from an already-visited
          // neighbor, to preserve the validity of the traversal. Therefore, we negate the value of isOutbound
          // to ensure that the edge is always scheduled in the direction from the already-visited neighbor
          // toward the startNode. Notably, this is also the case when evaluating "optional" nodes -- we always
          // visit the optional node from its non-optional and already-visited neighbor.
          //
          // The only exception to the above is when we have edges with "while" conditions. We are not allowed
          // to flip their directionality, so we leave them as-is: walked from their source (edge.out), whichever of the
          // two ends the startNode is. isOutbound is relative to the startNode, so it walked such an edge backwards
          // whenever the startNode was its target (issue #10216).
          final boolean traversalDirection;
          if (startNode.optional || edge.item.isBidirectional()) {
            traversalDirection = !isOutbound;
          } else {
            traversalDirection = true;
          }

          visitedEdges.add(edge);
          resultingSchedule.add(new EdgeTraversal(edge, traversalDirection));
        }
      } else if (!startNode.optional) {
        // If the neighboring node wasn't visited, we don't expand the optional node into it, hence the above check.
        // Instead, we'll allow the neighboring node to add the edge we failed to visit, via the above block.
        if (!isOutbound && walksOnlyForward(edge) && startsLater(neighboringNode, rootCandidates))
          // The same for an edge that is walked only forward and whose source can start a later pass: the source starts later,
          // finds this node visited and adds the edge in its own direction (issue #10216), joined to the rows matched before it
          // when it reads this node through $matched, which bound it (issue #13415)
          continue;
        if (visitedEdges.contains(edge)) {
          // Should never happen.
          throw new AssertionError("The edge was visited, but the neighboring vertex was not: " + edge + " " + neighboringNode);
        }

        visitedEdges.add(edge);
        resultingSchedule.add(new EdgeTraversal(edge, isOutbound));
        updateScheduleStartingAt(neighboringNode, visitedNodes, visitedEdges, remainingDependencies, resultingSchedule,
            rootCandidates, false);
      }
    }
  }

  /**
   * The aliases reached through a {@code while:} or {@code maxDepth:} item. The recursive walk evaluates their {@code where:} at
   * every depth and restricts every hop to the candidates of a prefetch, so they are never prefetched (issue #10216).
   */
  private Set<String> recursiveTargetAliases() {
    final Set<String> aliases = new HashSet<>();
    for (final PatternNode node : pattern.aliasToNode.values())
      for (final PatternEdge edge : node.out) {
        final MatchFilter filter = edge.item.getFilter();
        if (filter != null && (filter.getWhileCondition() != null || filter.getMaxDepth() != null))
          aliases.add(edge.in.alias);
      }
    return aliases;
  }

  /**
   * Whether walking {@code edge} backwards, from its target, could answer something else than walking it forward (issue
   * #10216). A {@code while:} is evaluated on the vertices the walk expands from, which a backward walk takes from the other
   * end of each path, unless it reads nothing but {@code $depth}, counted the same from either end. And a {@code where:} of
   * the target that reads {@code $depth} would be applied to the target as the root of the walk, where no traversal has given
   * {@code $depth} a value. A nested path {@code .( ... )} and a field hop have no backward walk at all: their traversers
   * start from the source, which a walk from the target has not bound, so they answered nothing (issue #14862).
   */
  private boolean walksOnlyForward(final PatternEdge edge) {
    if (edge.item instanceof MultiMatchPathItem || edge.item instanceof FieldMatchPathItem)
      return true;
    final MatchFilter filter = edge.item.getFilter();
    if (filter == null)
      return false;
    if (filter.getWhileCondition() != null && !readsOnlyDepth(filter.getWhileCondition()))
      return true;
    return (filter.getWhileCondition() != null || filter.getMaxDepth() != null) && readsDepth(aliasFilters.get(edge.in.alias));
  }

  /**
   * Whether the depth-first pass {@link #updateScheduleStartingAt} makes from {@code start} reaches every node of {@code pattern}, so that
   * no node is left to a later pass. Such a pass starts at an alias nothing has bound, which then has to be fetched again and joined to
   * the rows matched so far (issue #15140), where a start reaching every node walks each edge from what the walk has bound. The walk
   * follows the rules of the schedule: an edge walked only forward is not walked backwards from its target when its source can start a
   * later pass (see {@link #startsLater}), an optional node is entered but not expanded, and a node is entered only once every
   * alias its {@code $matched} reads has been reached.
   */
  private boolean reachesEveryNodeKeepingForwardOnlyEdgesForward(final PatternNode start, final Pattern pattern,
      final Map<String, Set<String>> remainingDependencies, final Set<String> rootCandidates) {
    final Set<PatternNode> reached = new HashSet<>();
    final Set<String> reachedAliases = new HashSet<>();
    final ArrayDeque<PatternNode> queue = new ArrayDeque<>();
    reached.add(start);
    reachedAliases.add(start.alias);
    queue.add(start);
    while (!queue.isEmpty()) {
      final PatternNode current = queue.poll();
      if (current.optional)
        continue;
      for (final PatternEdge edge : current.out)
        enter(edge.in, reached, reachedAliases, queue, remainingDependencies);
      for (final PatternEdge edge : current.in)
        if (!walksOnlyForward(edge) || !startsLater(edge.out, rootCandidates))
          enter(edge.out, reached, reachedAliases, queue, remainingDependencies);
    }
    return reached.size() == pattern.aliasToNode.size();
  }

  /** Enters {@code node} in the walk of {@link #reachesEveryNodeKeepingForwardOnlyEdgesForward}, unless it waits for an alias not reached. */
  private static void enter(final PatternNode node, final Set<PatternNode> reached, final Set<String> reachedAliases,
      final ArrayDeque<PatternNode> queue, final Map<String, Set<String>> remainingDependencies) {
    if (reached.contains(node))
      return;
    final Set<String> dependencies = remainingDependencies.get(node.alias);
    if (dependencies != null && !reachedAliases.containsAll(dependencies))
      return;
    reached.add(node);
    reachedAliases.add(node.alias);
    queue.add(node);
  }

  /**
   * Whether {@code node} should not start a depth-first pass yet: an edge walked only forward leads to it from a source that is
   * not visited and can be a root, so starting from the source walks that edge forward. Not a source that reads {@code node}
   * through {@code $matched}, directly or through the aliases it reads: it cannot start before {@code node} is bound, so the wait
   * would only leave {@code node} to the last pass, where it starts anyway (issue #13415).
   */
  private boolean waitsForAForwardOnlySource(final PatternNode node, final Set<PatternNode> visitedNodes,
      final Set<String> rootCandidates, final Map<String, Set<String>> declaredDependencies) {
    for (final PatternEdge edge : node.in)
      if (!visitedNodes.contains(edge.out) && rootCandidates.contains(edge.out.alias) && walksOnlyForward(edge)
          && !reads(edge.out.alias, node.alias, declaredDependencies))
        return true;
    return false;
  }

  /**
   * Whether the source of an edge walked only forward, reached from the edge's target, can start a later pass that walks the edge
   * forward into the target: one that can be a root, or any other node that is not optional, which is joined to the rows matched
   * before it ({@link MatchJoinRootStep}). Walked backwards from the target, a {@code while:} would be evaluated on the vertices of
   * the other end of every path (issue #10216), so only an optional source, which no pass starts from, is reached that way.
   */
  private static boolean startsLater(final PatternNode source, final Set<String> rootCandidates) {
    return !source.optional || rootCandidates.contains(source.alias);
  }

  /** Whether {@code alias} reads {@code target} through {@code $matched}, directly or through the aliases it reads. */
  private static boolean reads(final String alias, final String target, final Map<String, Set<String>> declaredDependencies) {
    final Set<String> direct = declaredDependencies.get(alias);
    if (direct == null || direct.isEmpty())
      return false;
    final Set<String> seen = new HashSet<>();
    final ArrayDeque<String> queue = new ArrayDeque<>(direct);
    while (!queue.isEmpty()) {
      final String current = queue.poll();
      if (current.equals(target))
        return true;
      if (seen.add(current)) {
        final Set<String> next = declaredDependencies.get(current);
        if (next != null)
          queue.addAll(next);
      }
    }
    return false;
  }

  /**
   * Whether {@code node} has no {@code rid:}, {@code type:} or {@code bucket:} and a non-recursive {@code outE()}/{@code inE()}/
   * {@code bothE()} hop leads to it: it binds an edge, which the vertex scan of an untyped root never finds (issue #14712). A node
   * that is only the source of an {@code inV()}-like hop is not one: written first, an untyped node is a vertex (issue #12743). Nor
   * is the target of a recursive hop ({@code while:} or {@code maxDepth:}): at depth 0 it binds the source vertex itself.
   */
  private boolean isUntypedEdgeNode(final PatternNode node) {
    if (aliasRids.get(node.alias) != null || aliasTypes.get(node.alias) != null || aliasBuckets.get(node.alias) != null)
      return false;
    for (final PatternEdge edge : node.in) {
      if (edge.item instanceof MultiMatchPathItem || edge.item instanceof FieldMatchPathItem || edge.item.getMethod() == null)
        continue;
      final MatchFilter filter = edge.item.getFilter();
      if (filter != null && (filter.getWhileCondition() != null || filter.getMaxDepth() != null))
        continue;
      final String methodName = edge.item.getMethod().methodName.getStringValue();
      if ("outE".equalsIgnoreCase(methodName) || "inE".equalsIgnoreCase(methodName) || "bothE".equalsIgnoreCase(methodName))
        return true;
    }
    return false;
  }

  /**
   * The start of a pass that scheduled no edge to bind by a root of its own: the first one not visited yet that is not optional and
   * reads no alias left to bind. Null when there is none, and the schedule is stuck.
   */
  private static PatternNode firstUnboundEmptyPassStart(final Set<PatternNode> emptyPassStarts, final Set<PatternNode> visitedNodes,
      final Map<String, Set<String>> remainingDependencies) {
    for (final PatternNode node : emptyPassStarts)
      if (!visitedNodes.contains(node) && !node.optional && remainingDependencies.get(node.alias).isEmpty())
        return node;
    return null;
  }

  /** Whether {@code root} reads {@code $depth}, the depth a recursive MATCH walk has reached. */
  private static boolean readsDepth(final Object root) {
    // ANY USE OF $depth COUNTS HERE, ALSO ONE FOLLOWED BY A MODIFIER ($depth.asInteger())
    return root != null && !SqlAstInspector.allNodesMatch(root, node -> !isDepthIdentifier(node));
  }

  /**
   * The merged {@code where:} of an alias without the conditions that read {@code $depth}. Such a condition belongs to the variable-depth hop
   * the alias is the target of, where the walk gives {@code $depth} a value; the filter the other hops apply to the node they arrive at (the
   * left filter of a backwards walk) has no depth, so the condition would read {@code null} and drop every candidate (issue #12960). Each
   * occurrence of the alias is one conjunct of the merged filter, see {@link #addAliases}, so the where: of an occurrence that reads
   * {@code $depth} is left out whole, as {@link #rebindFilters} leaves it out of the other occurrences: its other conditions are applied by
   * the hop it is written on. Answers {@code merged} itself when nothing reads {@code $depth}, {@code null} when nothing is left.
   */
  private static WhereClause withoutDepthConditions(final WhereClause merged) {
    if (merged == null || !readsDepth(merged) || !(merged.getBaseExpression() instanceof AndBlock block))
      return merged;
    final AndBlock kept = new AndBlock();
    for (final BooleanExpression conjunct : block.getSubBlocks())
      if (!readsDepth(conjunct))
        kept.getSubBlocks().add(conjunct);
    if (kept.getSubBlocks().isEmpty())
      return null;
    final WhereClause result = new WhereClause();
    result.setBaseExpression(kept);
    return result;
  }

  /**
   * Whether {@code root} reads no record and no variable but {@code $depth}: every identifier it holds is {@code $depth}.
   * Conservative: a function call, a property or any other variable answers false.
   */
  private static boolean readsOnlyDepth(final Object root) {
    return SqlAstInspector.allNodesMatch(root, node -> !(node instanceof BaseExpression expression) || expression.identifier == null
        || isDepthRead(node));
  }

  /** A bare {@code $depth}, with no modifier: the only read {@link #readsOnlyDepth} accepts. */
  private static boolean isDepthRead(final SimpleNode node) {
    return isDepthIdentifier(node) && ((BaseExpression) node).modifier == null;
  }

  /** An expression rooted at {@code $depth}, whatever modifier follows it. */
  private static boolean isDepthIdentifier(final SimpleNode node) {
    return node instanceof BaseExpression expression && expression.identifier != null
        && "$depth".equalsIgnoreCase(expression.identifier.toString());
  }

  /**
   * Calculate the set of dependency aliases for each alias in the pattern.
   *
   * @param pattern
   *
   * @return map of alias to the set of aliases it depends on
   */
  private Map<String, Set<String>> getDependencies(final Pattern pattern) {
    final Map<String, Set<String>> result = new HashMap<>();

    for (final PatternNode node : pattern.aliasToNode.values()) {
      final Set<String> currentDependencies = new HashSet<>();

      for (final String dependency : aliasesRead(node.alias)) {
        // AN ALIAS BOUND BY ANOTHER DISJOINT SUB-PATTERN IS SATISFIED BY THE ORDER THE CARTESIAN PRODUCT RUNS THE SUB-PLANS IN
        // (SEE orderSubPatternsByDependencies()), NOT BY THIS SCHEDULE. AN ALIAS NO PATTERN BINDS STAYS, SO THAT THE SCHEDULE
        // STILL REPORTS IT AS UNDEFINED
        final boolean boundByAnotherSubPattern = !pattern.aliasToNode.containsKey(dependency)
            && this.pattern.aliasToNode.containsKey(dependency);
        if (!boundByAnotherSubPattern)
          currentDependencies.add(dependency);
      }

      result.put(node.alias, currentDependencies);
    }

    return result;
  }

  /**
   * The aliases a node reads through {@code $matched}, in its {@code where:} or in its {@code rid:}: a RID can be an expression
   * over another alias, and is then known only once that alias is bound, so the node cannot be a root before it (issue #9912).
   */
  private List<String> aliasesRead(final String alias) {
    final Rid rid = aliasRids.get(alias);
    final List<String> fromFilter = matchedDependencies(aliasFilters.get(alias));
    if (rid == null)
      return fromFilter;
    final Set<String> aliases = new LinkedHashSet<>(fromFilter);
    collectMatchedAliases(rid, aliases);
    return aliases.isEmpty() ? Collections.emptyList() : new ArrayList<>(aliases);
  }

  /** Whether the node's {@code rid:} is an expression that reads {@code $matched}, so it is known only once other aliases are bound. */
  private boolean ridReadsMatched(final String alias) {
    final Rid rid = aliasRids.get(alias);
    return rid != null && collectMatchedAliases(rid, new HashSet<>()) > 0;
  }

  /**
   * The aliases a node's {@code where:} reads through {@code $matched}, or an empty list when it reads none.
   */
  private static List<String> matchedDependencies(final WhereClause filter) {
    if (filter == null || filter.getBaseExpression() == null)
      return Collections.emptyList();
    final List<String> involvedAliases = filter.getBaseExpression().getMatchPatternInvolvedAliases();
    // getMatchPatternInvolvedAliases() DOES NOT SEE A $matched INSIDE A NESTED STATEMENT (A SUBQUERY OF AN IN), SO THE WHOLE TREE
    // IS WALKED TOO: A NODE THAT READS AN ALIAS ONLY THERE MUST NOT BE PREFETCHED OR PLANNED AS INDEPENDENT OF IT
    // A BARE $matched (NO ALIAS SUFFIX) IS STILL NOT ATTRIBUTED TO ANY ALIAS, AS IN outerAliasesRead()
    final Set<String> aliases = new LinkedHashSet<>();
    if (involvedAliases != null)
      aliases.addAll(involvedAliases);
    collectMatchedAliases(filter, aliases);
    return aliases.isEmpty() ? Collections.emptyList() : new ArrayList<>(aliases);
  }

  /**
   * The aliases bound outside {@code subPattern} that its nodes read through {@code $matched}, or null when that cannot
   * be told. It can be told only when every {@code $matched} in the MATCH expressions is written
   * {@code $matched.<alias>...}, the one form {@link #matchedDependencies} sees: a bare {@code $matched}, passed to a
   * function or indexed, may read any alias, so a level reading it has to be given the whole outer tuple.
   */
  private String[] outerAliasesRead(final Pattern subPattern) {
    if (!SqlAstInspector.allNodesMatch(matchExpressions, MatchExecutionPlanner::isAliasQualifiedMatchedRead))
      return null;
    // A while: IS NOT IN aliasFilters, SO AN ALIAS IT READS WOULD BE MISSING FROM THE SET BELOW: GIVE THE LEVEL THE WHOLE TUPLE
    if (!SqlAstInspector.allNodesMatch(matchExpressions, MatchExecutionPlanner::hasNoMatchedInWhile))
      return null;

    // matchedDependencies() DOES NOT SEE A $matched INSIDE A FUNCTION ARGUMENT OR A NESTED STATEMENT, SO THE ALIASES ARE COLLECTED
    // BY WALKING EVERY NODE OF THE FILTERS. IF THE FILTERS DO NOT ACCOUNT FOR EVERY $matched OF THE MATCH EXPRESSIONS, ONE SITS
    // SOMEWHERE ELSE (A PATH ITEM, ...) AND THE LEVEL HAS TO BE GIVEN THE WHOLE TUPLE
    final Set<String> all = new TreeSet<>();
    final int total = collectMatchedAliases(matchExpressions, all);
    int inFilters = 0;
    for (final WhereClause filter : aliasFilters.values())
      inFilters += collectMatchedAliases(filter, new TreeSet<>());
    if (total != inFilters)
      return null;

    final Set<String> aliases = new TreeSet<>();
    for (final PatternNode node : subPattern.aliasToNode.values())
      collectMatchedAliases(aliasFilters.get(node.alias), aliases);
    aliases.removeAll(subPattern.aliasToNode.keySet());
    return aliases.toArray(new String[0]);
  }

  /** Adds the alias of every {@code $matched.<alias>} under {@code root} to {@code aliases}; returns how many there were. */
  private static int collectMatchedAliases(final Object root, final Set<String> aliases) {
    final int[] count = { 0 };
    SqlAstInspector.allNodesMatch(root, node -> {
      if (node instanceof BaseExpression expression && expression.identifier != null
          && "$matched".equalsIgnoreCase(expression.identifier.toString())) {
        count[0]++;
        if (expression.modifier != null && expression.modifier.suffix != null && expression.modifier.suffix.identifier != null)
          aliases.add(expression.modifier.suffix.identifier.toString());
      }
      return true;
    });
    return count[0];
  }

  private static boolean hasNoMatchedInWhile(final SimpleNode node) {
    if (node instanceof MatchFilter filter && filter.getWhileCondition() != null)
      return SqlAstInspector.allNodesMatch(filter.getWhileCondition(),
          n -> !(n instanceof BaseExpression expression && expression.identifier != null
              && "$matched".equalsIgnoreCase(expression.identifier.toString())));
    return true;
  }

  private static boolean isAliasQualifiedMatchedRead(final SimpleNode node) {
    if (node instanceof BaseExpression expression && expression.identifier != null
        && "$matched".equalsIgnoreCase(expression.identifier.toString()))
      return expression.modifier != null && expression.modifier.suffix != null && expression.modifier.suffix.identifier != null;
    return true;
  }

  /**
   * Orders the disjoint sub-patterns so that one whose {@code where:} reads, through {@code $matched}, an alias bound by
   * another sub-pattern runs after it. The cartesian product then re-runs such a sub-plan for every tuple of the ones
   * before it, with {@code $matched} bound to that tuple, which turns the comma-pattern into a correlated nested loop
   * (issue #7434). Sub-patterns without cross dependencies keep their original relative order.
   *
   * @return for each sub-pattern, in its reordered position, whether it depends on another sub-pattern and so must run
   * correlated
   */
  private List<Boolean> orderSubPatternsByDependencies() {
    final Map<String, Integer> owner = new HashMap<>();
    for (int i = 0; i < subPatterns.size(); i++)
      for (final String alias : subPatterns.get(i).aliasToNode.keySet())
        owner.put(alias, i);

    final List<Set<Integer>> dependencies = new ArrayList<>(subPatterns.size());
    for (int i = 0; i < subPatterns.size(); i++) {
      final Set<Integer> current = new HashSet<>();
      for (final PatternNode node : subPatterns.get(i).aliasToNode.values())
        for (final String dependency : aliasesRead(node.alias)) {
          final Integer dependencyOwner = owner.get(dependency);
          if (dependencyOwner != null && dependencyOwner != i)
            current.add(dependencyOwner);
        }
      dependencies.add(current);
    }

    // KAHN'S ALGORITHM, TAKING THE FIRST READY SUB-PATTERN IN ORIGINAL ORDER SO INDEPENDENT ONES KEEP THEIR PLACE
    final List<Pattern> ordered = new ArrayList<>(subPatterns.size());
    final List<Boolean> correlated = new ArrayList<>(subPatterns.size());
    final Set<Integer> scheduled = new HashSet<>();
    while (ordered.size() < subPatterns.size()) {
      int next = -1;
      for (int i = 0; i < subPatterns.size() && next < 0; i++)
        if (!scheduled.contains(i) && scheduled.containsAll(dependencies.get(i)))
          next = i;

      if (next < 0)
        throw new CommandSQLParsingException("""
            This query contains MATCH conditions that cannot be evaluated, \
            like an undefined alias or a circular dependency on a $matched condition.""");

      scheduled.add(next);
      ordered.add(subPatterns.get(next));
      correlated.add(!dependencies.get(next).isEmpty());
    }
    subPatterns = ordered;
    return correlated;
  }

  private void splitDisjointPatterns(final CommandContext context) {
    if (this.subPatterns != null) {
      return;
    }

    this.subPatterns = pattern.getDisjointPatterns();
  }

  /**
   * @param schedule every hop of the pattern {@code edge} belongs to, in the order the plan walks them
   */
  private void addStepsFor(final SelectExecutionPlan plan, final EdgeTraversal edge, final List<EdgeTraversal> schedule,
      final CommandContext context, final boolean first, final boolean correlated) {
    if (first)
      addRootStep(plan, edge.out ? edge.edge.out : edge.edge.in, context, correlated);
    // THE NODE THE WALK BINDS: A HOP WRITTEN FROM AN OPTIONAL NODE IS WALKED BACKWARDS INTO IT, AND KEEPS THE ROW ALL THE SAME (ISSUE #15446)
    final PatternNode reached = endpointNode(edge);
    if (reached.isOptionalNode()) {
      // A NESTED PATH OR A FIELD HOP HAS NO BACKWARD WALK: ITS TRAVERSER WOULD START FROM THE OPTIONAL NODE, WHICH NOTHING HAS BOUND
      if (!edge.out && (edge.edge.item instanceof MultiMatchPathItem || edge.edge.item instanceof FieldMatchPathItem))
        throw new CommandSQLParsingException("""
            A nested path or a field hop cannot start from the optional node '%s': write it from the node it reaches, \
            into the optional node, as in {as: a}.(...){as: %s, optional: true}""".formatted(reached.alias, reached.alias));
      foundOptional = true;
      plan.chain(new OptionalMatchStep(context, edge, otherHopsInto(edge, schedule, false), otherHopsInto(edge, schedule, true)));
    } else {
      plan.chain(new MatchStep(context, edge));
    }
  }

  /**
   * The hops of {@code schedule} other than {@code edge} that bind the optional node {@code edge} binds, each walked as the plan walks
   * it: forward when it is written into the node, backwards when it is written from it. They are the same objects the plan walks, with
   * the type, bucket, RID and {@code where:} the pattern gives both of their ends. A hop walked FROM the node to another one is not one
   * of them: it binds another node.
   *
   * @param loops false for the hops that start from another node, true for the hops from the node to itself, which start from the
   *              node they bind and so are walked from each candidate instead
   */
  static EdgeTraversal[] otherHopsInto(final EdgeTraversal edge, final List<EdgeTraversal> schedule, final boolean loops) {
    final PatternNode node = endpointNode(edge);
    List<EdgeTraversal> others = null;
    for (final EdgeTraversal other : schedule)
      if (other != edge && endpointNode(other) == node && node.alias.equals(startAlias(other)) == loops) {
        if (others == null)
          others = new ArrayList<>();
        others.add(other);
      }
    return others == null ? NO_HOPS : others.toArray(NO_HOPS);
  }

  /** The node the traversal of {@code et} binds: the edge's in-side when walked forward, its out-side when walked backwards. */
  private static PatternNode endpointNode(final EdgeTraversal et) {
    return et.out ? et.edge.in : et.edge.out;
  }

  /** Chains the step that binds {@code patternNode} as the root of the plan, the first alias it binds. */
  private void addRootStep(final SelectExecutionPlan plan, final PatternNode patternNode, final CommandContext context,
      final boolean correlated) {
    final BasicCommandContext subContxt = new BasicCommandContext();
    subContxt.setParentWithoutOverridingChild(context);
    plan.chain(new MatchFirstStep(context, patternNode, createRootPlan(patternNode.alias, subContxt), correlated, subContxt));
  }

  private boolean hasMandatoryEmptyAlias(final Map<String, Long> estimatedRootEntries) {
    for (final Map.Entry<String, Long> entry : estimatedRootEntries.entrySet()) {
      if (entry.getValue() != 0L)
        continue;
      final PatternNode node = pattern.aliasToNode.get(entry.getKey());
      // AN ALIAS WITH NO PATTERN NODE IS TREATED AS MANDATORY: THE SAFE DEFAULT IS THE EMPTY RESULT THE PLANNER ALWAYS GAVE
      if (node == null || !node.isOptionalNode())
        return true;
    }
    return false;
  }

  private void addPrefetchSteps(final SelectExecutionPlan result, final Set<String> aliasesToPrefetch,
      final CommandContext context, final String scoreAlias, final String similarityAlias) {
    for (final String alias : aliasesToPrefetch)
      result.chain(new MatchPrefetchStep(context, createRootPlan(alias, context), alias, alias.equals(scoreAlias),
          alias.equals(similarityAlias)));
  }

  /**
   * The alias whose {@code where:} gives the rows their {@code $score} (issue #14935): of the aliases whose {@code where:} sets it,
   * the last one the pattern writes, as the last scoring operand of an AND gives it in SELECT. The rule follows the text, not the
   * order the plan binds the aliases in, which depends on estimates. An alias written more than once (a closing hop back to it)
   * takes its place from its FIRST appearance with a {@code where:}, the order {@code aliasFilters} keeps, where all of its
   * {@code where:} conditions are joined. Its node is marked, so the step that binds it keeps the score in the row; null when no
   * {@code where:} sets one.
   */
  private String scoreAlias(final CommandContext context) {
    String scoreAlias = null;
    for (final Map.Entry<String, WhereClause> entry : aliasFilters.entrySet()) {
      final BooleanExpression where = entry.getValue().getBaseExpression();
      if (where != null && where.setsScore(context))
        scoreAlias = entry.getKey();
    }
    if (scoreAlias != null)
      pattern.getAliasToNode().get(scoreAlias).bindsScore = true;
    return scoreAlias;
  }

  /**
   * The alias whose {@code where:} gives the rows their {@code $similarity} (issue #15398), by the rule of {@link #scoreAlias}: of
   * the aliases whose {@code where:} sets it (a more-like-this function), the last one the pattern writes, as the last operand of an
   * AND that sets it gives it in SELECT. It is not always the scoring alias, since a later {@code SEARCH_INDEX} gives
   * {@code $score} and no {@code $similarity}. Its node is marked; null when no {@code where:} sets one.
   */
  private String similarityAlias(final CommandContext context) {
    String similarityAlias = null;
    for (final Map.Entry<String, WhereClause> entry : aliasFilters.entrySet()) {
      final BooleanExpression where = entry.getValue().getBaseExpression();
      if (where != null && where.setsSimilarity(context))
        similarityAlias = entry.getKey();
    }
    if (similarityAlias != null)
      pattern.getAliasToNode().get(similarityAlias).bindsSimilarity = true;
    return similarityAlias;
  }

  /**
   * The plan that binds a pattern node from the database rather than from a traversal: the node is prefetched, or it is the
   * root of a single-node pattern, or the root of an edge pattern. One builder for the three, so they cannot disagree on what
   * a node with several of {@code rid:}, {@code type:} and {@code bucket:} means (issue #9912): the prefetch and the
   * single-node root used to fetch by RID and drop the type, the edge root to scan the type and drop the RID.
   * <p>
   * A {@code rid:} is the cheapest access there is, so it is the fetch; the {@code type:} (polymorphic, like a plain
   * {@code type:}) and the {@code bucket:} stay as filters on the record it answers, so a RID of another type or bucket
   * answers no rows. Without a RID the type is the fetch, so its indexes serve the {@code where:}, and the bucket is a filter
   * on it. The checks run on the record rather than at planning time because the RID can be a parameter or an
   * expression, resolved per execution of a cached plan.
   * <p>
   * A node with none of the three is every vertex, as an unlabelled openCypher {@code MATCH (n)} is (issue #12743): the fetch
   * is the buckets of every vertex type. Buckets rather than types, because a polymorphic scan of each type would visit a
   * vertex whose type has two vertex supertypes twice. The bucket list is read from the schema at planning time, like the
   * buckets of a {@code type:}, and a schema change invalidates the cached plan. Every vertex type, not only the readable ones:
   * the scan reads each bucket through the per-bucket gate, so a user who may not read one vertex type is refused the statement,
   * as by {@code MATCH (n)} and {@code SELECT FROM V}, rather than answered a silent subset.
   */
  private InternalExecutionPlan createRootPlan(final String alias, final CommandContext context) {
    final String typeName = aliasTypes.get(alias);
    final String bucketName = aliasBuckets.get(alias);
    final Rid rid = aliasRids.get(alias);
    // WHAT THE NODE IS FILTERED BY BEFORE ANY WALK HAS GIVEN $depth A VALUE: THE where: OF A RECURSIVE HOP THAT READS $depth BELONGS TO THAT HOP AND
    // IS APPLIED TO THE NODES IT RETURNS. IT WOULD BE FALSE FOR EVERY ROOT CANDIDATE HERE WHEN THE HOP'S SOURCE AND TARGET ARE THE SAME ALIAS
    final WhereClause filter = aliasDepthFreeFilters.get(alias);

    final FromItem fromItem = new FromItem();
    if (rid != null)
      fromItem.setRids(List.of(rid));
    else if (typeName != null)
      fromItem.setIdentifier(new Identifier(typeName));
    else if (bucketName != null)
      fromItem.setBucket(new Bucket(bucketName));
    else {
      final BucketList vertexBuckets = new BucketList();
      final String[] typeList = aliasTypeLists.get(alias);
      if (typeList != null && holdsLightweightEdges(typeList, context.getDatabase().getSchema()))
        return createLightEdgeListRootPlan(alias, typeList, filter, context);
      if (typeList != null) {
        // THE BUCKETS OF THE LISTED TYPES AND OF THEIR SUB TYPES, EACH ONCE: A TYPE UNDER TWO LISTED TYPES IS NOT SCANNED TWICE (ISSUE
        // #14949). ponytail: a bucket scan, the where: uses no index of the listed types; a union of one indexed fetch per type if it matters
        final Set<String> bucketNames = new LinkedHashSet<>();
        for (final String listedType : typeList)
          for (final var bucket : context.getDatabase().getSchema().getType(listedType).getBuckets(true))
            bucketNames.add(bucket.getName());
        for (final String listedBucket : bucketNames)
          vertexBuckets.buckets.add(new Identifier(listedBucket));
      } else
        for (final DocumentType type : context.getDatabase().getSchema().getTypes())
          if (type instanceof VertexType)
            // var: THE ENGINE BUCKET SHARES ITS SIMPLE NAME WITH THE PARSER NODE IMPORTED ABOVE
            for (final var bucket : type.getBuckets(false))
              vertexBuckets.buckets.add(new Identifier(bucket.getName()));
      if (vertexBuckets.buckets.isEmpty()) {
        final SelectExecutionPlan nothing = new SelectExecutionPlan(context, 0);
        nothing.chain(new EmptyStep(context));
        return nothing;
      }
      fromItem.setBucketList(vertexBuckets);
    }
    return createRootFetch(alias, fromItem, filter, typeName, bucketName, rid, context);
  }

  /** Whether a bucket scan of the listed types can miss edges: one of them holds edges that keep no record (issue #14904). */
  private static boolean holdsLightweightEdges(final String[] typeList, final Schema schema) {
    for (final String listedType : typeList)
      if (EdgeType.holdsLightweightEdges(schema.getType(listedType)))
        return true;
    return false;
  }

  /**
   * The root fetch of a {@code types:} list with a type that holds light edges, which no bucket has (issue #14904): each such type
   * is fetched as its {@code type:} is, records and light edges together, and the other listed types from their buckets. Every
   * edge comes out once: a fetch by type leaves out what an earlier one answered, and the bucket scan the buckets the fetches
   * by type have read.
   */
  private InternalExecutionPlan createLightEdgeListRootPlan(final String alias, final String[] typeList, final WhereClause filter,
      final CommandContext context) {
    final Schema schema = context.getDatabase().getSchema();
    final List<InternalExecutionPlan> fetches = new ArrayList<>(typeList.length);
    final List<String> fetchedByType = new ArrayList<>(typeList.length);
    final Set<String> scannedBuckets = new LinkedHashSet<>();
    final Set<String> bucketsFetchedByType = new HashSet<>();
    for (final String listedType : typeList) {
      final DocumentType type = schema.getType(listedType);
      if (!EdgeType.holdsLightweightEdges(type)) {
        for (final var bucket : type.getBuckets(true))
          scannedBuckets.add(bucket.getName());
        continue;
      }
      final List<BooleanExpression> conjuncts = new ArrayList<>(fetchedByType.size() + 1);
      if (filter != null && filter.getBaseExpression() != null)
        conjuncts.add(filter.getBaseExpression());
      for (final String earlier : fetchedByType) {
        final NotBlock notEarlier = new NotBlock();
        notEarlier.setSub(instanceOf(earlier));
        notEarlier.setNegate(true);
        conjuncts.add(notEarlier);
      }
      final FromItem fromItem = new FromItem();
      fromItem.setIdentifier(new Identifier(listedType));
      fetches.add(createRootFetch(alias, fromItem, conjunctionOf(conjuncts), null, null, null, context));
      fetchedByType.add(listedType);
      for (final var bucket : type.getBuckets(true))
        bucketsFetchedByType.add(bucket.getName());
    }
    scannedBuckets.removeAll(bucketsFetchedByType);
    if (!scannedBuckets.isEmpty()) {
      final BucketList buckets = new BucketList();
      for (final String bucket : scannedBuckets)
        buckets.buckets.add(new Identifier(bucket));
      final FromItem fromItem = new FromItem();
      fromItem.setBucketList(buckets);
      fetches.add(createRootFetch(alias, fromItem, filter, null, null, null, context));
    }
    final SelectExecutionPlan union = new SelectExecutionPlan(context, 0);
    union.chain(new ParallelExecStep(fetches, context));
    return union;
  }

  /** {@code @this INSTANCEOF type}. */
  private static InstanceofCondition instanceOf(final String type) {
    final RecordAttribute self = new RecordAttribute();
    self.setName(Property.THIS_PROPERTY);
    final InstanceofCondition condition = new InstanceofCondition();
    condition.left = new Expression(self, null);
    condition.right = new Identifier(type);
    return condition;
  }

  /** The fetch of {@link #createRootPlan} from {@code fromItem}, with the {@code where:} and the checks the fetch does not make. */
  private InternalExecutionPlan createRootFetch(final String alias, final FromItem fromItem, final WhereClause filter,
      final String typeName, final String bucketName, final Rid rid, final CommandContext context) {
    final FromClause from = new FromClause();
    from.setItem(fromItem);

    // THE SELECT DOES NOT BIND $currentMatch, SO THE CONJUNCTS THAT READ IT ARE EVALUATED BY A STEP THAT DOES, AFTER THE FETCH
    // (ISSUE #12949). THE OTHERS STAY IN THE SELECT, WHERE THEY CAN STILL BE SERVED BY AN INDEX
    WhereClause selectFilter = null;
    WhereClause currentMatchFilter = null;
    if (filter != null) {
      if (readsCurrentMatch(filter)) {
        final List<BooleanExpression> conjuncts = new ArrayList<>();
        collectConjuncts(filter.getBaseExpression(), conjuncts);
        final List<BooleanExpression> unbound = new ArrayList<>(conjuncts.size());
        final List<BooleanExpression> bound = new ArrayList<>(conjuncts.size());
        for (final BooleanExpression conjunct : conjuncts)
          (readsCurrentMatch(conjunct) ? bound : unbound).add(conjunct);
        selectFilter = conjunctionOf(unbound);
        currentMatchFilter = conjunctionOf(bound);
      } else
        selectFilter = filter.copy();
    }

    final SelectStatement select = new SelectStatement();
    select.setTarget(from);
    select.setWhereClause(selectFilter);

    final SelectExecutionPlanner selectPlanner = new SelectExecutionPlanner(select);
    if (withoutKeyIndexes)
      selectPlanner.withoutKeyIndexes();
    final InternalExecutionPlan plan = selectPlanner.createExecutionPlan(context, !withoutKeyIndexes);
    final boolean checkType = rid != null && typeName != null;
    final boolean checkBucket = bucketName != null && (rid != null || typeName != null);
    if (checkType || checkBucket || currentMatchFilter != null) {
      // SelectExecutionPlanner ALWAYS ANSWERS A SelectExecutionPlan. THE CHECKS MUST NEVER BE SKIPPED SILENTLY: A PLAN THEY CANNOT
      // BE CHAINED TO WOULD ANSWER RECORDS OF ANY TYPE OR BUCKET. THEY ARE CHAINED LAST, WHICH IS RIGHT ONLY BECAUSE THE SELECT ABOVE
      // IS A BARE FETCH + WHERE: GIVE IT A PROJECTION, AN ORDER BY OR A LIMIT AND THESE CHECKS MUST MOVE INTO ITS WHERE INSTEAD
      if (!(plan instanceof SelectExecutionPlan selectPlan))
        throw new CommandExecutionException(
            "Cannot apply the type/bucket constraints of MATCH alias '" + alias + "' to a " + plan.getClass().getSimpleName());
      if (checkType)
        selectPlan.chain(new FilterByTypeStep(new Identifier(typeName), context));
      if (checkBucket)
        selectPlan.chain(new FilterByClustersStep(Set.of(bucketName), context));
      if (currentMatchFilter != null)
        selectPlan.chain(new MatchRootFilterStep(currentMatchFilter, context));
    }
    return plan;
  }

  /** Whether {@code root} reads {@code $currentMatch}, the record a MATCH node is testing, anywhere (a nested statement included). */
  private static boolean readsCurrentMatch(final Object root) {
    return !SqlAstInspector.allNodesMatch(root, node -> !(node instanceof BaseExpression expression && expression.identifier != null
        && ("$" + MatchRootFilterStep.CURRENT_MATCH_VARIABLE).equalsIgnoreCase(expression.identifier.toString())));
  }

  /**
   * Adds the top-level conjuncts of {@code expression} to {@code conjuncts}: the operands of its ANDs, through the one-arm ORs,
   * the parentheses and the non-negating NOT wrappers the parser puts around them. Anything else (a real OR, a NOT, a condition)
   * is one conjunct.
   */
  private static void collectConjuncts(final BooleanExpression expression, final List<BooleanExpression> conjuncts) {
    if (expression instanceof OrBlock or && or.getSubBlocks().size() == 1)
      collectConjuncts(or.getSubBlocks().getFirst(), conjuncts);
    else if (expression instanceof AndBlock and)
      for (final BooleanExpression sub : and.getSubBlocks())
        collectConjuncts(sub, conjuncts);
    else if (expression instanceof NotBlock not && !not.isNegate() && not.getSub() != null)
      collectConjuncts(not.getSub(), conjuncts);
    else if (expression instanceof ParenthesisBlock parenthesis)
      collectConjuncts(parenthesis.getSubElement(), conjuncts);
    else
      conjuncts.add(expression);
  }

  /** A where: that is the AND of copies of {@code conjuncts}, in the shape the parser builds, or null when there are none. */
  private static WhereClause conjunctionOf(final List<BooleanExpression> conjuncts) {
    if (conjuncts.isEmpty())
      return null;
    final AndBlock and = new AndBlock();
    for (final BooleanExpression conjunct : conjuncts)
      and.subBlocks.add(conjunct.copy());
    final OrBlock or = new OrBlock();
    or.subBlocks.add(and);
    final WhereClause where = new WhereClause();
    where.setBaseExpression(or);
    return where;
  }

  private void buildPatterns(final CommandContext context) {
    if (this.pattern != null) {
      return;
    }
    // ONE COUNTER FOR BOTH LISTS: A NOT NODE MUST NOT REUSE THE DEFAULT ALIAS OF A POSITIVE NODE (ISSUE #14857)
    assignDefaultAliases(this.notMatchExpressions, assignDefaultAliases(this.matchExpressions, 0));
    applyTypeLists(context);
    pattern = new Pattern();
    for (final MatchExpression expr : this.matchExpressions) {
      // NOT A COPY: rebindFilters() below gives every occurrence of an alias the where: of the others, and it has to reach the items
      // the pattern's edges traverse, or a node reached through an occurrence that does not carry its where: is not filtered by it
      pattern.addExpression(expr);
    }

    final Map<String, WhereClause> aliasFilters = new LinkedHashMap<>();
    final Map<String, String> aliasUserTypes = new LinkedHashMap<>();
    final Map<String, String> aliasClusters = new LinkedHashMap<>();
    final Map<String, Rid> aliasRids = new LinkedHashMap<>();
    for (final MatchExpression expr : this.matchExpressions) {
      addAliases(expr, aliasFilters, aliasUserTypes, aliasClusters, aliasRids, context);
    }

    final Map<String, WhereClause> aliasDepthFreeFilters = new LinkedHashMap<>();
    for (final Map.Entry<String, WhereClause> entry : aliasFilters.entrySet()) {
      final WhereClause depthFree = withoutDepthConditions(entry.getValue());
      if (depthFree != null)
        aliasDepthFreeFilters.put(entry.getKey(), depthFree);
    }

    this.aliasFilters = aliasFilters;
    this.aliasDepthFreeFilters = aliasDepthFreeFilters;
    this.aliasTypes = aliasUserTypes;
    this.aliasBuckets = aliasClusters;
    this.aliasRids = aliasRids;

    rebindFilters();
  }

  /**
   * Applies the {@code types: [A, B]} item of every node, which nothing read before issue #14949: the node is a record of one of the
   * listed types or of one of their sub types, the union of what {@code type: A} and {@code type: B} accept. The names are resolved here,
   * once per plan, and an unknown one is refused as {@code type:} refuses it.
   * <p>
   * A list that comes down to one type ({@code [A]}, or {@code [A, B]} where B extends A) becomes that {@code type:} when no other
   * occurrence of the alias gives it a type, so it plans as {@code type:} does: index, estimate, GAV fusion. Otherwise the item becomes a
   * {@code @this INSTANCEOF A OR @this INSTANCEOF B} conjunct of the node's {@code where:}, which every place that filters a node applies
   * (root fetch, hop target, reverse walk, the other occurrences of the alias, NOT patterns). With a {@code type:} or another
   * {@code types:} on the same alias the constraints intersect, as rid, type and bucket do. A node with no {@code type:}, {@code bucket:}
   * or {@code rid:} is fetched from the buckets of the listed types, see {@link #createRootPlan}.
   * <p>
   * The origin of a NOT pattern is an alias of the positive pattern: a {@code types:} written on it there is ignored, like its
   * {@code type:}.
   */
  private void applyTypeLists(final CommandContext context) {
    aliasTypeLists = new HashMap<>();
    final List<MatchFilter> nodes = new ArrayList<>();
    for (final MatchExpression expression : matchExpressions) {
      nodes.add(expression.getOrigin());
      for (final MatchPathItem item : expression.getItems())
        nodes.add(item.getFilter());
    }
    final Map<String, Integer> typedOccurrences = new HashMap<>();
    for (final MatchFilter node : nodes)
      if (node.getTypeName(context) != null || node.getTypeNames(context) != null)
        typedOccurrences.merge(node.getAlias(), 1, Integer::sum);

    for (final MatchFilter node : nodes)
      applyTypeList(node, typedOccurrences.getOrDefault(node.getAlias(), 0) == 1 && node.getTypeName(context) == null, true, context);
    for (final MatchExpression expression : notMatchExpressions)
      for (final MatchPathItem item : expression.getItems())
        if (item.getFilter() != null)
          applyTypeList(item.getFilter(), item.getFilter().getTypeName(context) == null, false, context);
  }

  private void applyTypeList(final MatchFilter node, final boolean onlyTypedOccurrence, final boolean rootable,
      final CommandContext context) {
    final List<String> names = node.getTypeNames(context);
    if (names == null)
      return;
    if (names.isEmpty())
      throw new CommandSQLParsingException("The types: of MATCH alias '" + node.getAlias() + "' lists no type");

    final Schema schema = context.getDatabase().getSchema();
    final List<DocumentType> listed = new ArrayList<>(names.size());
    for (final String name : names) {
      if (!schema.existsType(name))
        throw new SchemaException("Type '" + name + "' not defined");
      listed.add(schema.getType(name));
    }
    // A LISTED TYPE UNDER ANOTHER LISTED TYPE ADDS NOTHING. BY IDENTITY, NOT BY NAME: isSubTypeOf(String) COMPARES NAMES IGNORING THE CASE,
    // SO TWO TYPES WHOSE NAMES DIFFER ONLY BY CASE WOULD EACH COUNT AS COVERED BY THE OTHER AND LEAVE AN EMPTY LIST, WHICH MATCHES NOTHING
    final List<String> types = new ArrayList<>(listed.size());
    for (final DocumentType type : listed) {
      boolean covered = types.contains(type.getName());
      for (final DocumentType other : listed)
        covered |= other != type && type instanceof LocalDocumentType local && local.inheritsFrom(other);
      if (!covered)
        types.add(type.getName());
    }

    final MatchFilterItem item = node.items.stream().filter(x -> x.typeNames != null).findFirst().orElseThrow();
    if (types.size() == 1 && onlyTypedOccurrence) {
      item.typeNames = null;
      item.typeName = new Expression(new Identifier(types.getFirst()));
      return;
    }

    node.items.remove(item);
    final OrBlock anyType = new OrBlock();
    for (final String type : types)
      anyType.getSubBlocks().add(instanceOf(type));
    final AndBlock where = new AndBlock();
    final WhereClause written = node.getFilter();
    if (written != null && written.getBaseExpression() != null)
      where.getSubBlocks().add(written.getBaseExpression());
    where.getSubBlocks().add(types.size() == 1 ? anyType.getSubBlocks().getFirst() : anyType);
    final WhereClause filter = new WhereClause();
    filter.setBaseExpression(where);
    node.setFilter(filter);
    if (rootable)
      aliasTypeLists.putIfAbsent(node.getAlias(), types.toArray(new String[0]));
  }

  /**
   * An alias written in several patterns is one node, so the where: of every occurrence constrains it, whichever occurrence the walk binds it
   * through. Each occurrence gets its own where: ANDed with the where:s of the other occurrences of its alias. A where: that reads
   * {@code $depth} is the one exception: it belongs to the recursive hop it is written on (the depth of its walk), and means nothing on
   * another occurrence of the alias, where no walk has given {@code $depth} a value.
   * <p>
   * {@code aliasFilters} (see {@link #addAliases}) holds the same merge once per alias, {@code $depth} included, and is what the
   * dependencies read. {@code aliasDepthFreeFilters} is that merge without the occurrences that read {@code $depth}, by the
   * same rule as here, and is what the root fetch applies to the node it binds (a hop whose source and target are the same alias gives
   * the root a {@code where:} that reads {@code $depth}) and what the reverse walk applies to the node it arrives at
   * ({@code EdgeTraversal.leftFilter}, issue #12960).
   * They have to answer the same where: for a node, so a change to how the where:s of an alias are combined belongs in all of them.
   */
  private void rebindFilters() {
    final Map<String, List<MatchFilter>> occurrences = new LinkedHashMap<>();
    for (final MatchExpression expression : matchExpressions) {
      occurrences.computeIfAbsent(expression.getOrigin().getAlias(), k -> new ArrayList<>()).add(expression.getOrigin());
      for (final MatchPathItem item : expression.getItems())
        occurrences.computeIfAbsent(item.getFilter().getAlias(), k -> new ArrayList<>()).add(item.getFilter());
    }

    // the where: of every occurrence as it was written, read before any occurrence is rebound
    final Map<MatchFilter, WhereClause> written = new IdentityHashMap<>();
    for (final List<MatchFilter> sameAlias : occurrences.values())
      for (final MatchFilter occurrence : sameAlias)
        written.put(occurrence, occurrence.getFilter());

    for (final List<MatchFilter> sameAlias : occurrences.values()) {
      if (sameAlias.size() < 2)
        continue;
      for (final MatchFilter occurrence : sameAlias) {
        final List<BooleanExpression> others = new ArrayList<>();
        for (final MatchFilter other : sameAlias) {
          final WhereClause where = written.get(other);
          if (other != occurrence && where != null && where.getBaseExpression() != null && !readsDepth(where))
            others.add(where.getBaseExpression());
        }
        if (others.isEmpty())
          continue;
        final WhereClause own = written.get(occurrence);
        final AndBlock combined = new AndBlock();
        if (own != null && own.getBaseExpression() != null)
          combined.getSubBlocks().add(own.getBaseExpression());
        combined.getSubBlocks().addAll(others);
        final WhereClause rebound = new WhereClause();
        rebound.setBaseExpression(combined);
        occurrence.setFilter(rebound);
      }
    }
  }

  private void addAliases(final MatchExpression expr, final Map<String, WhereClause> aliasFilters,
      final Map<String, String> aliasUserTypes, final Map<String, String> aliasClusters, final Map<String, Rid> aliasRids,
      final CommandContext context) {
    addAliases(expr.getOrigin(), aliasFilters, aliasUserTypes, aliasClusters, aliasRids, context);
    for (final MatchPathItem item : expr.getItems()) {
      if (item.getFilter() != null) {
        addAliases(item.getFilter(), aliasFilters, aliasUserTypes, aliasClusters, aliasRids, context);
      }
    }
  }

  private void addAliases(final MatchFilter matchFilter, final Map<String, WhereClause> aliasFilters,
      final Map<String, String> aliasUserTypes, final Map<String, String> aliasClusters, final Map<String, Rid> aliasRids,
      final CommandContext context) {
    final String alias = matchFilter.getAlias();
    final WhereClause filter = matchFilter.getFilter();
    if (alias != null) {
      if (filter != null && filter.getBaseExpression() != null) {
        WhereClause previousFilter = aliasFilters.get(alias);
        if (previousFilter == null) {
          previousFilter = new WhereClause();
          previousFilter.setBaseExpression(new AndBlock());
          aliasFilters.put(alias, previousFilter);
        }
        final AndBlock filterBlock = (AndBlock) previousFilter.getBaseExpression();
        if (filter.getBaseExpression() != null) {
          filterBlock.getSubBlocks().add(filter.getBaseExpression());
        }
      }

      final String typez = matchFilter.getTypeName(context);
      if (typez != null) {
        final String previousClass = aliasUserTypes.get(alias);
        if (previousClass == null) {
          aliasUserTypes.put(alias, typez);
        } else {
          final String lower = getLowerSubclass(context.getDatabase(), typez, previousClass);
          if (lower == null) {
            throw new CommandSQLParsingException(
                "classes defined for alias " + alias + " (" + typez + ", " + previousClass + ") are not in the same hierarchy");
          }
          aliasUserTypes.put(alias, lower);
        }
      }

      final String bucketName = matchFilter.getBucketName(context);
      if (bucketName != null) {
        final String previousCluster = aliasClusters.get(alias);
        if (previousCluster == null) {
          aliasClusters.put(alias, bucketName);
        } else if (!previousCluster.equalsIgnoreCase(bucketName)) {
          throw new CommandSQLParsingException(
              "Invalid expression for alias " + alias + " cannot be of both buckets " + previousCluster + " and " + bucketName);
        }
      }

      final Rid rid = matchFilter.getRid(context);
      if (rid != null) {
        final Rid previousRid = aliasRids.get(alias);
        if (previousRid == null) {
          aliasRids.put(alias, rid);
        } else if (!previousRid.equals(rid)) {
          throw new CommandSQLParsingException(
              "Invalid expression for alias " + alias + " cannot be of both RIDs " + previousRid + " and " + rid);
        }
      }
    }
  }

  private String getLowerSubclass(final Database db, final String className1, final String className2) {
    final Schema schema = db.getSchema();
    final DocumentType class1 = schema.getType(className1);
    final DocumentType class2 = schema.getType(className2);
    // both type: constraints hold only on the narrower type (issue #14946)
    if (class1.isSubTypeOf(class2.getName()))
      return class1.getName();
    if (class2.isSubTypeOf(class1.getName()))
      return class2.getName();
    return null;
  }

  /**
   * assigns default aliases to pattern nodes that do not have an explicit alias
   *
   * @param counter the first free default alias number, so that two lists numbered one after the other never share an alias
   *
   * @return the next free counter value
   */
  private int assignDefaultAliases(final List<MatchExpression> matchExpressions, int counter) {
    for (final MatchExpression expression : matchExpressions) {
      if (expression.getOrigin().getAlias() == null) {
        expression.getOrigin().setAlias(DEFAULT_ALIAS_PREFIX + (counter++));
      }

      for (final MatchPathItem item : expression.getItems()) {
        if (item.getFilter() == null) {
          item.setFilter(new MatchFilter());
        }
        if (item.getFilter().getAlias() == null) {
          item.getFilter().setAlias(DEFAULT_ALIAS_PREFIX + (counter++));
        }
      }
    }
    return counter;
  }

  private Map<String, Long> estimateRootEntries(final Map<String, String> aliasUserTypes, final Map<String, String> aliasClusters,
      final Map<String, Rid> aliasRids, final Map<String, WhereClause> aliasFilters, final CommandContext context) {
    final Set<String> allAliases = new LinkedHashSet<>();
    allAliases.addAll(aliasUserTypes.keySet());
    allAliases.addAll(aliasFilters.keySet());
    allAliases.addAll(aliasClusters.keySet());
    allAliases.addAll(aliasRids.keySet());

    final Schema schema = context.getDatabase().getSchema();

    final Map<String, Long> result = new LinkedHashMap<>();
    for (final String alias : allAliases) {
      final String typeName = aliasUserTypes.get(alias);
      final String bucketName = aliasClusters.get(alias);
      final Rid rid = aliasRids.get(alias);

      // existsType(), NOT getType(): getType() RAISES ON AN UNKNOWN NAME, SO A null CHECK ON IT NEVER REACHED THIS MESSAGE
      if (typeName != null && !schema.existsType(typeName))
        throw new SchemaException("Type '" + typeName + "' not defined");
      // #5636: getBucketByName(String) raises on an unknown name, so a null check on it never reached the MATCH-specific message
      if (bucketName != null && !schema.existsBucket(bucketName))
        throw new SchemaException("Bucket '" + bucketName + "' not defined");

      // A rid: BINDS THE NODE TO AT MOST ONE RECORD, WHATEVER ITS type: OR bucket: SAY: THE BEST ROOT THERE IS. IT USED TO BE
      // ESTIMATED AS THE WHOLE TYPE WHEN A type: WAS GIVEN TOO, AND NOT AT ALL WITHOUT ONE (ISSUE #9912). A RID THAT READS
      // ANOTHER ALIAS THROUGH $matched CANNOT BE RESOLVED BEFORE THAT ALIAS IS BOUND, SO IT IS NOT A ROOT CANDIDATE
      if (rid != null && !ridReadsMatched(alias)) {
        result.put(alias, 1L);
        continue;
      }

      if (typeName == null && bucketName == null) {
        // A NODE WITH A types: LIST AND NOTHING ELSE IS FETCHED FROM THE BUCKETS OF THE LISTED TYPES (ISSUE #14949)
        final String[] typeList = aliasTypeLists.get(alias);
        if (typeList != null) {
          // AS FOR A type: (ISSUE #14904): A LISTED TYPE THAT HOLDS LIGHT EDGES HAS NO RECORD COUNT TO TRUST, AND A 0 ON AN EDGE TYPE
          // IS NOT AN EMPTY TYPE. UNKNOWN, SO THE ALIAS NEITHER EMPTIES THE MATCH NOR IS PREFETCHED
          long count = 0;
          boolean edges = false;
          for (final String listedType : typeList) {
            edges |= schema.getType(listedType).getType() == Edge.RECORD_TYPE;
            count += context.getDatabase().countType(listedType, true);
          }
          result.put(alias,
              holdsLightweightEdges(typeList, schema) || (count == 0L && edges) ? WhereClause.UNKNOWN_ESTIMATE : count);
        }
        continue;
      }

      if (typeName != null) {
        final DocumentType oClass = schema.getType(typeName);
        long upperBound;
        final WhereClause filter = aliasFilters.get(alias);
        // A LIGHT EDGE KEEPS NO RECORD, SO NEITHER THE RECORD COUNT NOR A where: ESTIMATE SEES IT: THEIR 0 IS NOT AN EMPTY TYPE,
        // AND AN ESTIMATE OF 0 EMPTIES THE WHOLE MATCH (ISSUE #14904). THE ESTIMATE OF A TYPE THAT HOLDS LIGHT EDGES IS UNKNOWN,
        // AND SO IS A 0 ON ANY EDGE TYPE: A LIGHT EDGE CAN BE CREATED IN A TYPE NOT DECLARED LIGHTWEIGHT (AS CypherExecutionPlan
        // .typeIsProvablyEmpty, ISSUE #9389)
        if (EdgeType.holdsLightweightEdges(oClass))
          upperBound = WhereClause.UNKNOWN_ESTIMATE;
        // A FILTER THAT READS $matched CANNOT BE ESTIMATED BEFORE THE ALIASES IT READS ARE BOUND (ISSUE #7434), NOR ONE THAT READS
        // $depth BEFORE A TRAVERSAL GIVES IT A VALUE (ISSUE #10216)
        else if (filter != null && matchedDependencies(filter).isEmpty() && !readsDepth(filter))
          upperBound = filter.estimate(oClass, threshold, context);
        else
          upperBound = context.getDatabase().countType(oClass.getName(), true);
        if (upperBound == 0L && oClass.getType() == Edge.RECORD_TYPE)
          upperBound = WhereClause.UNKNOWN_ESTIMATE;
        result.put(alias, upperBound);
      } else if (bucketName != null) {
        final Database db = context.getDatabase();
        final int bucketId = schema.getBucketByName(bucketName).getFileId();
        final DocumentType oClass = db.getSchema().getTypeByBucketId(bucketId);
        if (oClass != null) {
          final long upperBound;
          final WhereClause filter = aliasFilters.get(alias);
          if (filter != null && matchedDependencies(filter).isEmpty() && !readsDepth(filter)) {
            // AN UNKNOWN FILTER ESTIMATE STAYS UNKNOWN: IT IS NOT A BOUND TO TAKE THE min WITH (ISSUE #9908)
            final long filterEstimate = filter.estimate(oClass, threshold, context);
            upperBound = filterEstimate == WhereClause.UNKNOWN_ESTIMATE ?
                WhereClause.UNKNOWN_ESTIMATE :
                Math.min(db.countBucket(bucketName), filterEstimate);
          } else {
            upperBound = db.countBucket(bucketName);
          }
          result.put(alias, upperBound);
        } else {
          result.put(alias, db.countBucket(bucketName));
        }
      }
    }
    return result;
  }

}
