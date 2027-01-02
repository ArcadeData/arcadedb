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
package com.arcadedb.query.opencypher.optimizer;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.IsNullExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.OrderByClause;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.executor.CypherVariableUsage;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.EdgeTypeScanPlanner;
import com.arcadedb.query.opencypher.executor.FilterPushdown;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.RowIndependentPredicates;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.VariableLengthDistinctEndpoints;
import com.arcadedb.query.opencypher.executor.operators.AllNodesScan;
import com.arcadedb.query.opencypher.executor.operators.BindPath;
import com.arcadedb.query.opencypher.executor.operators.BoundRelationship;
import com.arcadedb.query.opencypher.executor.operators.CartesianProduct;
import com.arcadedb.query.opencypher.executor.operators.EdgeIndexSeek;
import com.arcadedb.query.opencypher.executor.operators.EdgeTypeScan;
import com.arcadedb.query.opencypher.executor.operators.ExpandAll;
import com.arcadedb.query.opencypher.executor.operators.ExpandInto;
import com.arcadedb.query.opencypher.executor.operators.FilterOperator;
import com.arcadedb.query.opencypher.executor.operators.GAVEdgeRef;
import com.arcadedb.query.opencypher.executor.operators.GAVExpandAll;
import com.arcadedb.query.opencypher.executor.operators.GAVExpandInto;
import com.arcadedb.query.opencypher.executor.operators.GAVFusedChainOperator;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.InputRows;
import com.arcadedb.query.opencypher.executor.operators.IndexNestedLoopJoin;
import com.arcadedb.query.opencypher.executor.operators.MultiTypeNodeSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeByIdSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelDisjunctionScan;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelScan;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.executor.operators.NodeTextIndexSearch;
import com.arcadedb.query.opencypher.executor.operators.NoRowsOperator;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.QuantifiedExpand;
import com.arcadedb.query.opencypher.executor.operators.RelationshipAnchor;
import com.arcadedb.query.opencypher.executor.operators.RelationshipFilter;
import com.arcadedb.query.opencypher.executor.operators.SeekOrWalkExpand;
import com.arcadedb.query.opencypher.executor.operators.ShortestPathJoin;
import com.arcadedb.query.opencypher.executor.operators.GAVVarLengthExpand;
import com.arcadedb.query.opencypher.executor.operators.VarLengthExpand;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByTypeScanStep;
import com.arcadedb.query.opencypher.parser.FunctionValidator;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalNode;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalShortestPath;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.optimizer.rules.ExpandIntoRule;
import com.arcadedb.query.opencypher.optimizer.rules.FilterPushdownRule;
import com.arcadedb.query.opencypher.optimizer.rules.IndexSelectionRule;
import com.arcadedb.query.opencypher.optimizer.rules.JoinOrderRule;
import com.arcadedb.query.opencypher.optimizer.rules.OptimizationRule;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.planner.CypherEagernessAnalyzer;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.KnownLabels;
import com.arcadedb.query.opencypher.planner.MatchSegment;
import com.arcadedb.query.opencypher.planner.ShortestPathOrder;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathConditions;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathWalk;
import com.arcadedb.query.opencypher.traversal.ShortestPathSearch;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Main Cost-Based Query Optimizer for ArcadeDB Native Cypher.
 * <p>
 * Transforms logical plans (AST) into optimized physical execution plans
 * using runtime statistics and cost estimation.
 * <p>
 * Optimization Flow:
 * <pre>
 * 1. Build LogicalPlan from CypherStatement (AST)
 * 2. Collect runtime statistics (type counts, indexes)
 * 3. Select anchor node (best starting point)
 * 4. Apply optimization rules:
 *    - IndexSelectionRule (seek vs scan)
 *    - FilterPushdownRule (move filters closer to data)
 *    - ExpandIntoRule (semi-join for bounded patterns)
 *    - JoinOrderRule (reorder expansions by cardinality)
 * 5. Build PhysicalPlan (tree of physical operators)
 * </pre>
 * <p>
 * Expected Performance Improvements:
 * - Index selection: 10-100x speedup for selective queries
 * - ExpandInto: 5-10x speedup for bounded patterns
 * - Join ordering: 10-100x speedup for complex patterns
 * - Filter pushdown: 2-10x speedup depending on selectivity
 */
public class CypherOptimizer {
  // TODO: replace with runtime statistics once the statistics provider tracks per-type average degree
  private static final double DEFAULT_AVG_DEGREE              = 10.0;
  // TODO: replace with runtime statistics once histogram-based selectivity estimation is implemented
  private static final double DEFAULT_EXPAND_INTO_SELECTIVITY = 0.1;
  private static final double DEFAULT_FILTER_SELECTIVITY      = 0.5;
  /** The key types whose index order is the order Cypher sorts their values in. */
  public static final Set<Type> INDEX_ORDERED_KEY_TYPES = Collections.unmodifiableSet(
      EnumSet.of(Type.BYTE, Type.SHORT, Type.INTEGER, Type.LONG, Type.DOUBLE, Type.DECIMAL, Type.STRING, Type.BOOLEAN, Type.DATE, Type.DATETIME, Type.DATETIME_SECOND,
      Type.DATETIME_MICROS, Type.DATETIME_NANOS));

  private final DatabaseInternal    database;
  private final CypherStatement     statement;
  private final Map<String, Object> parameters;

  private final StatisticsProvider statisticsProvider;
  private final CostModel          costModel;
  private final AnchorSelector     anchorSelector;

  private final List<OptimizationRule> rules;
  private       OptimizerDecline       decline;
  /**
   * The segment planned when it is not the whole statement (#15769), null for the whole statement. The analyses that read the
   * statement read the segment's clauses instead, and the rewrites that judge what the whole statement does with the rows are
   * not applied: another clause reads the rows of the segment.
   */
  private final MatchSegment segment;
  /** Whether a hop may be served by a Graph Analytical View: not in a branch of a UNION another branch of which writes (#15961). */
  private final boolean      readsViews;
  /** The conjuncts of the WHERE of the segment its input rows are filtered with before the walk, null when there is none. */
  private       Set<BooleanExpression> decidedOnInput;
  /** The conjuncts that read a named path and that a join of the plan being built, or a filter under it, decided. */
  private final Set<BooleanExpression> decidedPathFilters = Collections.newSetFromMap(new IdentityHashMap<>());
  /** The named paths the plan being built assembles above its hops. */
  private       List<LogicalPlan.NamedPath> namedPaths = List.of();
  /** Whether a filter of the plan reads a relationship under the name the plan made up for it. */
  private       boolean aFilterReadsAnUnnamedHop;
  /** The conditions of quantified groups no chain of the plan being built binds all the names of, judged above it (#15593). */
  private final List<BooleanExpression>     postponedConditions = new ArrayList<>(0);

  public CypherOptimizer(final DatabaseInternal database,
      final CypherStatement statement,
      final Map<String, Object> parameters) {
    this(database, statement, parameters, true);
  }

  /** @param readsViews whether a hop may be served by a Graph Analytical View, see {@link #forSegment} */
  public CypherOptimizer(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final boolean readsViews) {
    this(database, statement, parameters, null, readsViews);
  }

  private CypherOptimizer(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final MatchSegment segment, final boolean readsViews) {
    this.readsViews = readsViews;
    this.database = database;
    this.statement = statement;
    this.parameters = parameters;
    this.segment = segment;

    // Initialize statistics and cost model
    this.statisticsProvider = new StatisticsProvider(database);
    this.costModel = new CostModel(statisticsProvider);
    this.anchorSelector = new AnchorSelector(statisticsProvider, costModel);

    // Initialize optimization rules (in priority order)
    this.rules = new ArrayList<>();
    this.rules.add(new IndexSelectionRule(statisticsProvider, costModel));
    this.rules.add(new FilterPushdownRule());
    this.rules.add(new ExpandIntoRule());
    this.rules.add(new JoinOrderRule(statisticsProvider, costModel));
  }

  /** {@link #forSegment(DatabaseInternal, CypherStatement, MatchSegment, Map, boolean)} for a statement that is not a branch of a UNION. */
  public static CypherOptimizer forSegment(final DatabaseInternal database, final CypherStatement statement,
      final MatchSegment segment, final Map<String, Object> parameters) {
    return forSegment(database, statement, segment, parameters, true);
  }

  /**
   * The optimizer of one run of consecutive MATCH clauses of {@code statement} (#15769). A segment that is the whole statement
   * (the statement's every MATCH clause, from its first clause) is planned exactly as {@link #CypherOptimizer(DatabaseInternal,
   * CypherStatement, Map)} plans the statement, unless a quantified group in it reads a part of the pattern no node joins it to.
   * <p>
   * In a statement that writes too (#15799) a hop of the segment may be served by an analytical view (#15961). The view holds the graph
   * from before the statement, which is the graph a segment with no write before it reads: a write after it whose changes it could
   * meet waits for its rows, and a node bound through a view reads what the statement wrote (#15816). The view is looked up when the
   * plan is made, so the caller says when the plan runs where the records already differ.
   *
   * @param readsViews false for a branch of a UNION another branch of which writes: a branch before it has written by the time it runs,
   *                   and one after it may delete a node its rows hold. False for a segment after a write too (#15593)
   */
  public static CypherOptimizer forSegment(final DatabaseInternal database, final CypherStatement statement,
      final MatchSegment segment, final Map<String, Object> parameters, final boolean readsViews) {
    final List<MatchClause> matches = statement.getMatchClauses();
    final boolean whole = !segment.readsInputRows() && !segment.isOptional() && matches != null && segment.matches().size() == matches.size()
        && !CypherExecutionPlanner.joinsItsPartsInOrder(matches, database);
    return new CypherOptimizer(database, statement, parameters, whole ? null : segment, readsViews);
  }

  /**
   * Optimizes the Cypher query and produces a physical execution plan.
   *
   * @return optimized physical plan, or {@code null} when the pattern is not one the physical
   * operators can represent, in which case the caller falls back to the ordinary pipeline
   */
  public PhysicalPlan optimize() {
    decline = null;
    final PhysicalPlan plan = buildPhysicalPlan();
    if (plan != null)
      plan.setEstimatedForItsUser(statisticsProvider.isEstimatedForItsUser());
    if (plan != null && !statement.isReadOnly())
      readRangesFirstWhereWritten(plan.getRootOperator(), CypherEagernessAnalyzer.ofPropertyWrites(statement.getClausesInOrder()));
    if (plan != null && segment != null && (segment.seeded() || segment.isOptional() && segment.readsInputRows()))
      keepJoinTables(plan.getRootOperator());
    return plan;
  }

  /**
   * The plan of a subquery body runs again for every row of the enclosing statement, and the one of an OPTIONAL MATCH for every part of
   * its input rows: its hash joins keep their tables (#15593).
   */
  private static void keepJoinTables(final PhysicalOperator operator) {
    if (operator == null)
      return;
    if (operator instanceof ValueHashJoin join)
      join.setKeepTable(true);
    else if (operator instanceof CartesianProduct product)
      product.setKeepRight(true);
    for (final PhysicalOperator input : operator.getInputs())
      keepJoinTables(input);
  }

  /**
   * Makes every index range scan of the plan whose key the statement can write read its whole range before the first row,
   * so the statement does not meet the entries its own writes move ahead of the cursor (issue #10251, the Halloween
   * problem), and so every prefix seek of such an index, a leaf or the inner side of an index nested-loop join (issue
   * #15815). A seek of a whole key is answered at once. The seeks of a label disjunction, or of an OR, are marked one by
   * one: together they serve a vertex at most once, but one whose entry moved behind the cursor would never be served.
   * Every input of every operator is visited, through {@link PhysicalOperator#getInputs()}.
   */
  private static void readRangesFirstWhereWritten(final PhysicalOperator operator, final CypherEagernessAnalyzer writes) {
    if (operator == null)
      return;
    if (operator instanceof NodeIndexRangeScan rangeScan && writes.writesAnyPropertyOf(rangeScan.getPropertiesOfEveryIndex()))
      rangeScan.setReadsEntriesFirst(true);
    else if (operator instanceof NodeIndexSeek seek) {
      if (writes.writesAnyPropertyOf(seek.getIndexProperties()))
        seek.setStatementWritesKey(true);
      // A range that serves in place of the seek walks an index of its own
      for (final NodeIndexRangeScan range : seek.getRangeAlternatives())
        if (writes.writesAnyPropertyOf(range.getIndexProperties()))
          range.setReadsEntriesFirst(true);
    } else if (operator instanceof IndexNestedLoopJoin join && writes.writesAnyPropertyOf(join.getIndexProperties()))
      join.setStatementWritesKey(true);
    for (final PhysicalOperator input : operator.getInputs())
      readRangesFirstWhereWritten(input, writes);
  }

  /** Why the last {@link #optimize()} returned no plan, null when it returned one (#15724). */
  public OptimizerDecline getDecline() {
    return decline;
  }

  /** The only way a method of this class answers "no plan": it names the reason first (OptimizerDeclineCensusTest). */
  private PhysicalPlan decline(final OptimizerDecline reason) {
    decline = reason;
    return null;
  }

  /**
   * Refuses, as the steps do, a shortest path whose relationship variable a clause before it, or a pattern before it in its clause, binds
   * (#13944).
   */
  private void refuseSearchesOfABoundRelationship() {
    final List<MatchClause> matches = matches();
    if (!ShortestPathOrder.hasShortestPath(matches))
      return;
    final Set<String> before = new HashSet<>(segment != null ? segment.boundNames() : Set.of());
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        for (final PathPattern pattern : match.getPathPatterns()) {
          if (pattern instanceof ShortestPathPattern search)
            ShortestPathSearch.newRelationshipVariableOf(search, before, Set.of());
          CypherExecutionPlanner.addNamesOf(pattern, before);
        }
  }

  private PhysicalPlan buildPhysicalPlan() {
    // 1. Build logical plan from AST
    namedPaths = List.of();
    postponedConditions.clear();
    decidedPathFilters.clear();
    final KnownLabels knownLabels = KnownLabels.of(database, statement, parameters);
    if (knownLabels.getDecline() != null)
      return decline(knownLabels.getDecline());
    final LogicalPlan logicalPlan = buildLogicalPlan(knownLabels);
    namedPaths = logicalPlan.getNamedPaths();
    aFilterReadsAnUnnamedHop = logicalPlan.getRelationships().stream().anyMatch(relationship -> logicalPlan.isReadByAFilter(relationship)
        && (relationship.getPattern().getVariable() == null || relationship.getPattern().getVariable().isEmpty()));

    refuseSearchesOfABoundRelationship();

    // 1a. A clause that names one relationship variable in two of its patterns cannot match (issue #13867): a relationship occurs
    // once in a match of a clause
    for (final MatchClause match : matches())
      if (match.hasPathPatterns() && match.unsatisfiableRepeatedRelationshipVariable() != null)
        return noRowsPlan(logicalPlan, "the pattern names the relationship " + match.unsatisfiableRepeatedRelationshipVariable()
            + " twice");

    // 1b. A conjunct of the WHERE that no row can satisfy (WHERE false, WHERE 1 = 2) leaves the whole pattern with nothing to match:
    // no scan, expansion or join is planned for it, nor read when the plan runs (issue #15432)
    if (hasUnsatisfiableConjunct(logicalPlan))
      return noRowsPlan(logicalPlan, "the WHERE has a conjunct no row satisfies");

    // 2. Collect runtime statistics
    final List<String> typeNames = extractTypeNames(logicalPlan);
    statisticsProvider.collectStatistics(typeNames);
    if (!settleNodesOfSeveralLabels(logicalPlan))
      return noRowsPlan(logicalPlan, "no type carries all the labels of a node");

    // A segment after another clause starts from the rows of that clause, and the first one of a subquery body from its seed row
    // One with a quantified group that reads another part of the pattern has its parts joined one after the other as well, from the
    // one empty row: planned apart, nothing would prune the walk of the group, which may have no upper bound (#16375). So has one with a
    // shortest path, which is searched for between nodes of any of them
    if (segment != null && (segment.readsInputRows() || CypherExecutionPlanner.joinsItsPartsInOrder(segment.matches(), database)))
      return planFromInputRows(logicalPlan);

    // Handle independent node-only patterns whether they are written as separate MATCH clauses or
    // comma-separated parts of one MATCH (e.g. MATCH (a:T), (b:T) CREATE ...). An anonymous node is one of the
    // parts too: MATCH (:T), (b:T) crosses every T with every T, and planning b alone answered |T| rows.
    if (logicalPlan.getRelationships().isEmpty() && logicalPlan.getPatternNodes().size() > 1) {
      return optimizeMultiMatchIndependent(logicalPlan);
    }

    // A later MATCH clause can still be a single, disconnected node pattern even when an earlier
    // clause has relationships, e.g. "MATCH (n)-[:E]->(m) MATCH (x)" (issue #5810).
    // Such a node is in no relationship, so it cannot seed an expansion chain: it is left out of the anchor selection and joined
    // to the pattern on its own.
    // An anonymous one as well: MATCH (a)-[:E]->(b), (:T) crosses the pattern with every T.
    final List<LogicalNode> isolatedNodes = new ArrayList<>();
    if (!logicalPlan.getRelationships().isEmpty())
      for (final LogicalNode node : logicalPlan.getPatternNodes().values())
        if (!logicalPlan.isNodeConnected(node.getVariable()))
          isolatedNodes.add(node);

    AnchorSelection anchor;
    PhysicalOperator anchorOperator;
    PhysicalOperator rootOperator;
    final List<RelationshipComponent> components = relationshipComponents(logicalPlan.getRelationships());
    final Map<Integer, Set<String>> relVarsPerClause = new HashMap<>();
    final List<DisconnectedPatternJoinPlanner.Unit> units = new ArrayList<>();

    if (components.isEmpty()) {
      anchor = anchorSelector.selectAnchor(logicalPlan);
      anchorOperator = createAnchorOperator(anchor);
      rootOperator = anchorOperator;
    } else {
      anchor = null;
      anchorOperator = null;
      rootOperator = null;
      final Set<LogicalRelationship> needsEdgeTracking =
          computeNeedsEdgeTracking(logicalPlan);
      final Map<LogicalRelationship, GraphTraversalProvider> gavTracked =
          computeGavTrackedRelationships(logicalPlan.getRelationships(), needsEdgeTracking);
      final int[] syntheticEdgeVarCounter = { 0 };

      // A disconnected relationship component gets its own selective anchor and expansion chain.
      // The components are combined only after each chain has applied its local constraints.
      for (final RelationshipComponent component : components) {
        final Set<String> excludedVariables = new HashSet<>(logicalPlan.getPatternNodes().keySet());
        excludedVariables.removeAll(component.variables());

        AnchorSelection componentAnchor = anchorSelector.selectAnchor(logicalPlan, excludedVariables);
        if (componentAnchor == null)
          throw new IllegalStateException("No node of the pattern " + component.variables() + " to start from");
        componentAnchor = validateAnchorForUnidirectionalEdges(componentAnchor, logicalPlan,
            component.relationships(), component.variables());

        PhysicalOperator nodeAnchorOperator = createAnchorOperator(componentAnchor);
        ExpansionPlan nodeExpansion = buildExpansionChain(logicalPlan, component.relationships(), componentAnchor, nodeAnchorOperator,
            needsEdgeTracking, gavTracked, syntheticEdgeVarCounter, null, null, null, null);

        // Issue #11481: a relationship whose type's index the WHERE clause pins can be a more selective start than any node. The
        // seek binds both endpoints and checks their labels, a disjunction included, so the plan is the cheaper of the two
        final EdgeSeedPlan edgeSeed = edgeIndexSeedFor(logicalPlan, component, needsEdgeTracking);
        if (edgeSeed != null && !keepsTheNodeStart(logicalPlan, edgeSeed, componentAnchor.getVariable())) {
          final List<LogicalRelationship> rest = new ArrayList<>(component.relationships());
          rest.remove(edgeSeed.relationship());
          final ExpansionPlan seeded = buildExpansionChain(logicalPlan, rest, edgeSeed.anchor(), edgeSeed.operator(),
              needsEdgeTracking, gavTracked, syntheticEdgeVarCounter, edgeSeed, null, null, null);
          // A single hop that starts nowhere but in a scan of every vertex always starts from the relationship, as the step-based plan
          // did (#15730): the seek or the scan of one type reads what the walk reaches after every vertex of the database
          // So does one whose source has no label, where only a scan of the target's label is there to start from instead
          final boolean walksEveryVertex = rest.isEmpty() && (nodeAnchorOperator instanceof AllNodesScan
              || (edgeSeed.operator() instanceof EdgeTypeScan && isUnlabelled(logicalPlan, edgeSeed.relationship().getSourceVariable())
              && (nodeAnchorOperator instanceof NodeByLabelScan || nodeAnchorOperator instanceof NodeByLabelDisjunctionScan)));
          if (walksEveryVertex || seeded.root().getEstimatedCost() < nodeExpansion.root().getEstimatedCost()) {
            componentAnchor = edgeSeed.anchor();
            nodeAnchorOperator = edgeSeed.operator();
            nodeExpansion = seeded;
          }
        }

        // A quantified group judges fewer conditions on its way from one end than from the other: the start of the chain weighs more than
        // what the start alone costs
        if (nodeExpansion.dependsOnTheStart())
          for (final String variable : component.variables()) {
            final AnchorSelection other = anchorSelector.evaluateNodeDirect(logicalPlan.getPatternNode(variable), logicalPlan);
            if (variable.equals(componentAnchor.getVariable())
                || validateAnchorForUnidirectionalEdges(other, logicalPlan, component.relationships(), component.variables()) != other)
              continue;
            final PhysicalOperator otherOperator = createAnchorOperator(other);
            final ExpansionPlan otherExpansion = buildExpansionChain(logicalPlan, component.relationships(), other, otherOperator,
                needsEdgeTracking, gavTracked, syntheticEdgeVarCounter, null, null, null, null);
            if (otherExpansion.root().getEstimatedCost() < nodeExpansion.root().getEstimatedCost()) {
              componentAnchor = other;
              nodeAnchorOperator = otherOperator;
              nodeExpansion = otherExpansion;
            }
          }
        nodeExpansion.postponed().forEach(condition -> postponedConditions.add(condition.condition()));

        final PhysicalOperator componentAnchorOperator = nodeAnchorOperator;
        final ExpansionPlan expansion = nodeExpansion;

        if (anchor == null) {
          anchor = componentAnchor;
          anchorOperator = componentAnchorOperator;
        }
        // Expansion operators see relationships bound earlier in their own connected chain. A row joining two
        // components still has to obey the same MATCH-wide uniqueness rule, so the joins test every pair against
        // these, before it is merged into a row
        expansion.relationshipVariablesByClause().forEach((clause, variables) ->
            relVarsPerClause.computeIfAbsent(clause, ignored -> new LinkedHashSet<>()).addAll(variables));

        final String componentAnchorVariable = componentAnchor.getVariable();
        units.add(new DisconnectedPatternJoinPlanner.Unit(expansion.root(), componentVariables(component), null,
            componentAnchor, conjuncts -> {
              if (componentAnchorOperator instanceof NodeByLabelScan scan)
                return pushAnchorOnlyConjuncts(conjuncts, componentAnchorVariable, logicalPlan, scan::pushDownFilter);
              if (componentAnchorOperator instanceof AllNodesScan scan)
                return pushAnchorOnlyConjuncts(conjuncts, componentAnchorVariable, logicalPlan, scan::pushDownFilter);
              if (componentAnchorOperator instanceof MultiTypeNodeSeek seek)
                return pushAnchorOnlyConjuncts(conjuncts, componentAnchorVariable, logicalPlan, seek::pushDownFilter);
              if (componentAnchorOperator instanceof NodeIndexSeek seek)
                return pushAnchorOnlyConjuncts(conjuncts, componentAnchorVariable, logicalPlan, seek::pushDownFilter);
              if (componentAnchorOperator instanceof NodeByIdSeek seek)
                return pushAnchorOnlyConjuncts(conjuncts, componentAnchorVariable, logicalPlan, seek::pushDownFilter);
              return conjuncts;
            }));
      }
      if (units.size() == 1 && isolatedNodes.isEmpty())
        rootOperator = units.getFirst().operator;
    }

    // 5a. The parts of a disconnected pattern - relationship components, and single-node MATCH clause patterns
    // (#5810) - are planned independently, each narrowed by the conjuncts of the WHERE that read it alone, and joined
    // on the ones relating them (issue #8584).
    if (rootOperator == null) {
      for (final LogicalNode node : isolatedNodes)
        units.add(nodeUnit(node, logicalPlan));
      final DisconnectedPatternJoinPlanner joinPlanner = new DisconnectedPatternJoinPlanner(database, logicalPlan, statisticsProvider,
          buffersMayReloadRecords());
      rootOperator = joinPlanner.plan(units, whereConditions(logicalPlan), relVarsPerClause);
      anchor = joinPlanner.getDriver().anchor;
    }

    // 6. Apply ExpandInto optimization
    // ExpandInto is detected during expansion chain building (step 5)
    // and applied automatically when both endpoints are bound

    // 7. Push down filters: a disconnected pattern had its own in 5a
    if (!logicalPlan.getWhereFilters().isEmpty() && units.size() <= 1 && isolatedNodes.isEmpty())
      rootOperator = applyFilterPushdown(logicalPlan, rootOperator, anchor.getVariable(), anchorOperator, relVarsPerClause);

    // 8. Fuse consecutive GAVExpandAll operators into a single GAVFusedChainOperator
    // This eliminates ALL intermediate ResultInternal/HashMap/Vertex allocations
    rootOperator = fuseGAVExpandChain(rootOperator, relVarsPerClause, logicalPlan);

    // 9. Defer vertex loading for remaining (non-fused) intermediate GAVExpandAll hops
    applyDeferredVertexLoading(rootOperator);

    // 9a. Answer the ORDER BY from the index order, so that the LIMIT stops the scan (issue #8422): the RETURN's, or that of the
    // WITH the matched rows reach first (issue #12141)
    // A predicate on a path filters a whole label as any other predicate does, though no filter of the plan so far shows it
    final OrderedProjection orderedProjection = segment == null && components.size() <= 1 && isolatedNodes.isEmpty()
        && (logicalPlan.getPathFilters().isEmpty() || !(anchorOperator instanceof NodeByLabelScan)) ? orderedProjection() : null;
    final PhysicalOperator indexOrdered = orderedProjection != null ?
        orderByIndex(logicalPlan, rootOperator, anchorOperator, orderedProjection) : null;
    if (indexOrdered != null)
      rootOperator = indexOrdered;
    else if (segment == null && !logicalPlan.bindsAPath())
      // 9b. A statement that reads only the distinct far ends of its top chain of anonymous hops gets each far end once
      rootOperator = DistinctEndsRewrite.apply(statement, rootOperator);

    // 9c. Assemble the named paths from what their hops bound, whatever the order the hops were planned in (#15593)
    rootOperator = bindNamedPaths(logicalPlan, rootOperator);

    // 10. Calculate total cost and cardinality
    final double totalCost = rootOperator.getEstimatedCost();
    final long totalCardinality = rootOperator.getEstimatedCardinality();

    // 11. Build physical plan with complete operator tree
    return new PhysicalPlan(logicalPlan, anchor, rootOperator, totalCost, totalCardinality,
        indexOrdered != null && !orderedProjection.isWith(), indexOrdered != null && orderedProjection.isWith());
  }

  /**
   * Plans a segment that starts from the rows of the clause before it (#15769): an {@link InputRows} leaf hands them on, every node
   * of the pattern they bind bound from the beginning and checked there to be a node of the labels the pattern asks for. The hops are
   * ordered from those nodes, the parts of the pattern that hold different bound nodes extending one chain rather than being crossed
   * with each other, which would multiply the input rows. A hop between two bound nodes is an expansion into the pair.
   */
  private PhysicalPlan planFromInputRows(final LogicalPlan logicalPlan) {
    // Sorted, so that one statement always plans alike
    final List<String> inputNodes = new ArrayList<>();
    for (final String name : new TreeSet<>(segment.boundNodes()))
      if (logicalPlan.getNodes().containsKey(name))
        inputNodes.add(name);
    // A relationship the input rows hold binds both its ends: the parts of the pattern with one of them hold a node too (#15593)
    final List<LogicalRelationship> heldRelationships = new ArrayList<>();
    final Set<String> heldNodes = new LinkedHashSet<>(inputNodes);
    for (final LogicalRelationship relationship : logicalPlan.getRelationships())
      if (!relationship.isVariableLength() && relationship.getVariable() != null
          && segment.boundNames().contains(relationship.getVariable())) {
        heldRelationships.add(relationship);
        heldNodes.add(relationship.getSourceVariable());
        heldNodes.add(relationship.getTargetVariable());
      }
    final List<PatternPart> freeParts = freeParts(logicalPlan, heldNodes);
    if (!freeParts.isEmpty() || !heldRelationships.isEmpty() || !logicalPlan.getShortestPaths().isEmpty())
      return planFreeParts(logicalPlan, inputNodes, heldRelationships, freeParts);
    if (inputNodes.isEmpty())
      throw new IllegalStateException("No node of the input rows in the pattern of the segment at clause " + segment.firstClause());

    final TargetLabels[] labels = new TargetLabels[inputNodes.size()];
    final boolean atMostOneSeed = segment.seeded() && inputHoldsAtMostOneRow(statement, segment.firstClause());
    long estimatedRows = 1;
    for (int i = 0; i < labels.length; i++) {
      final LogicalNode node = logicalPlan.getNodes().get(inputNodes.get(i));
      labels[i] = TargetLabels.of(node.getLabels());
      // The input is costed as the nodes of the labels it is checked for, at most: no clause before has an estimate to hand on
      final long nodes = node.getLabels().isEmpty() ? statisticsProvider.getReadableVertexCardinality() :
          statisticsProvider.getMatchingVertexCardinality(node.getLabels(), true);
      // The seed row of a subquery body is one, as the joins onto it are told (#15593)
      if (!atMostOneSeed)
        estimatedRows = Math.max(estimatedRows, nodes);
    }
    final InputRows input = new InputRows(segment.firstClause(), inputNodes.toArray(new String[0]), labels, estimatedRows);
    final String first = inputNodes.getFirst();
    final AnchorSelection anchor = new AnchorSelection(first, logicalPlan.getNodes().get(first), input.getEstimatedCost(),
        input.getEstimatedCardinality());

    // The conjuncts of the WHERE that read only what the input row holds answer the same on every row the pattern makes of it: they
    // are decided once per input row, before the walk, which the rows they drop never start (as the steps do, #15390, #15417)
    final List<BooleanExpression> inputConjuncts = inputOnlyConjuncts(logicalPlan);
    PhysicalOperator start = input;
    if (!inputConjuncts.isEmpty()) {
      BooleanExpression condition = null;
      for (final BooleanExpression conjunct : inputConjuncts)
        condition = condition == null ? conjunct : new LogicalExpression(LogicalExpression.Operator.AND, condition, conjunct);
      start = new FilterOperator(input, condition, input.getEstimatedCost() + input.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
          (long) (input.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY));
      decidedOnInput = Collections.newSetFromMap(new IdentityHashMap<>());
      decidedOnInput.addAll(inputConjuncts);
    }

    PhysicalOperator rootOperator = start;
    final Map<Integer, Set<String>> relVarsPerClause = new HashMap<>();
    if (!logicalPlan.getRelationships().isEmpty()) {
      final Set<LogicalRelationship> needsEdgeTracking = computeNeedsEdgeTracking(logicalPlan);
      final Map<LogicalRelationship, GraphTraversalProvider> gavTracked =
          computeGavTrackedRelationships(logicalPlan.getRelationships(), needsEdgeTracking);
      final ExpansionPlan expansion = buildExpansionChain(logicalPlan, logicalPlan.getRelationships(), anchor, start, needsEdgeTracking,
          gavTracked, new int[] { 0 }, null, inputNodes, null, null);
      rootOperator = expansion.root();
      expansion.postponed().forEach(condition -> postponedConditions.add(condition.condition()));
      relVarsPerClause.putAll(expansion.relationshipVariablesByClause());
    }

    if (!logicalPlan.getWhereFilters().isEmpty())
      rootOperator = applyFilterPushdown(logicalPlan, rootOperator, first, input, relVarsPerClause);
    // The fused chain reads every input row before it hands out its first: only when the rows after the segment are all read anyway
    if (!rowsAfterTheSegmentCanBeCutShort())
      rootOperator = fuseGAVExpandChain(rootOperator, relVarsPerClause, logicalPlan);
    applyDeferredVertexLoading(rootOperator);
    rootOperator = bindNamedPaths(logicalPlan, rootOperator);

    return new PhysicalPlan(logicalPlan, anchor, rootOperator, rootOperator.getEstimatedCost(), rootOperator.getEstimatedCardinality());
  }

  /** A connected part of the pattern of a segment: its nodes in pattern order, and its relationships. */
  private record PatternPart(List<String> nodes, List<LogicalRelationship> relationships) {
  }

  /**
   * The connected parts of the pattern of the segment that hold no node of the input rows (#15778), in the order the pattern writes
   * their first node: empty when every part holds one.
   */
  private static List<PatternPart> freeParts(final LogicalPlan logicalPlan, final Collection<String> heldNodes) {
    final Map<String, Integer> partOf = new HashMap<>();
    final List<List<String>> nodes = new ArrayList<>();
    final List<List<LogicalRelationship>> relationships = new ArrayList<>();
    for (final String node : logicalPlan.getPatternNodes().keySet()) {
      partOf.put(node, nodes.size());
      nodes.add(new ArrayList<>(List.of(node)));
      relationships.add(new ArrayList<>());
    }
    for (final LogicalRelationship relationship : logicalPlan.getRelationships()) {
      final Integer source = partOf.get(relationship.getSourceVariable());
      final Integer target = partOf.get(relationship.getTargetVariable());
      if (source == null || target == null)
        throw new IllegalStateException("A relationship of the pattern ends on no node of it: " + relationship);
      final int kept = Math.min(source, target);
      final int merged = Math.max(source, target);
      if (kept != merged) {
        for (final String node : nodes.get(merged))
          partOf.put(node, kept);
        nodes.get(kept).addAll(nodes.get(merged));
        relationships.get(kept).addAll(relationships.get(merged));
        nodes.set(merged, null);
        relationships.set(merged, null);
      }
      relationships.get(kept).add(relationship);
    }

    final List<PatternPart> free = new ArrayList<>();
    for (int i = 0; i < nodes.size(); i++)
      if (nodes.get(i) != null && Collections.disjoint(nodes.get(i), heldNodes))
        free.add(new PatternPart(nodes.get(i), relationships.get(i)));
    return free;
  }

  /**
   * The free parts in an order that has each one with a quantified group after the ones its conditions read, which prune its walk
   * then, and each one a filter compares with a named path after that path, which may look its nodes up. In the order they are written
   * otherwise, and where two read each other.
   *
   * @param bound the names the rows hold before the parts: no part has to come first for one of them
   */
  private static List<PatternPart> whatIsReadFirst(final LogicalPlan logicalPlan, final List<PatternPart> freeParts,
      final Set<String> bound) {
    if (freeParts.size() < 2 || logicalPlan.getPathFilters().isEmpty()
        && logicalPlan.getRelationships().stream().noneMatch(LogicalRelationship::isGroup))
      return freeParts;
    final List<PatternPart> left = new ArrayList<>(freeParts);
    final List<PatternPart> ordered = new ArrayList<>(freeParts.size());
    while (!left.isEmpty()) {
      int next = 0;
      for (int i = 0; i < left.size(); i++)
        if (!hasAGroupThatReads(logicalPlan, left.get(i), left, bound) && !isJoinedOnAPathOf(logicalPlan, left.get(i), left)) {
          next = i;
          break;
        }
      ordered.add(left.remove(next));
    }
    return ordered;
  }

  /** Whether a filter reads a name of {@code part} and a named path of another one of {@code parts}, and no path of {@code part}. */
  private static boolean isJoinedOnAPathOf(final LogicalPlan logicalPlan, final PatternPart part, final List<PatternPart> parts) {
    if (logicalPlan.getPathFilters().isEmpty())
      return false;
    final Set<String> others = new HashSet<>();
    final Set<String> own = new HashSet<>();
    for (final LogicalPlan.NamedPath path : logicalPlan.getNamedPaths())
      for (final PatternPart holder : parts)
        if (holder.nodes().contains(path.nodes().getFirst()))
          (holder == part ? own : others).add(path.variable());
    if (others.isEmpty())
      return false;
    final Set<String> names = new HashSet<>(part.nodes());
    for (final LogicalRelationship relationship : part.relationships())
      names.addAll(relationship.getBoundNames());
    for (final BooleanExpression filter : logicalPlan.getPathFilters()) {
      final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(filter);
      if (reads.referencesAny(others) && reads.referencesAny(names) && !reads.referencesAny(own))
        return true;
    }
    return false;
  }

  /** Whether the conditions of a quantified group of {@code part} read a name only another one of {@code parts} binds. */
  private static boolean hasAGroupThatReads(final LogicalPlan logicalPlan, final PatternPart part, final List<PatternPart> parts,
      final Set<String> bound) {
    if (part.relationships().stream().noneMatch(LogicalRelationship::isGroup))
      return false;
    final List<PatternPart> others = new ArrayList<>(parts);
    others.remove(part);
    final Set<String> names = namesOf(logicalPlan, others);
    names.removeAll(bound);
    return part.relationships().stream().anyMatch(relationship -> relationship.isGroup() && groupReads(relationship, names));
  }

  /** Every name {@code parts} bind: nodes, relationships and paths. */
  private static Set<String> namesOf(final LogicalPlan logicalPlan, final List<PatternPart> parts) {
    final Set<String> names = new HashSet<>();
    final Set<String> nodes = new HashSet<>();
    for (final PatternPart part : parts) {
      nodes.addAll(part.nodes());
      for (final LogicalRelationship relationship : part.relationships())
        bindRelationship(relationship, names, nodes);
    }
    names.addAll(nodes);
    for (final LogicalPlan.NamedPath path : logicalPlan.getNamedPaths())
      if (nodes.containsAll(path.nodes()))
        names.add(path.variable());
    return names;
  }

  /** Whether a condition of the quantified group reads one of {@code names}. */
  private static boolean groupReads(final LogicalRelationship relationship, final Set<String> names) {
    final QuantifiedPathPattern group = (QuantifiedPathPattern) relationship.getPattern();
    // A name two groups bind is the group's own in each of them
    if (!Collections.disjoint(names, group.getBoundNames()))
      return groupReads(relationship, withoutAll(names, Set.copyOf(group.getBoundNames())));
    return CypherReferencedVariables.of(group.getInnerPattern()).referencesAny(names)
        || group.getInnerWhere() != null && CypherReferencedVariables.freeOf(group.getInnerWhere()).referencesAny(names);
  }

  /**
   * Takes out of {@code held}, the relationships joined to the nodes of the input rows, the quantified groups that read a name of
   * {@code freeParts}, with the hops that only they lead to: the parts they read come first, and prune their walk (#16375).
   *
   * @return what was taken out, with the nodes only it binds, or null when no group reads one
   */
  private static PatternPart takeOutWhatReads(final LogicalPlan logicalPlan, final List<LogicalRelationship> held,
      final Collection<String> boundNodes, final List<PatternPart> freeParts) {
    if (freeParts.isEmpty() || held.stream().noneMatch(LogicalRelationship::isGroup))
      return null;
    final PatternPart later = whatAGroupThatReadsLeadsTo(held, boundNodes, namesOf(logicalPlan, freeParts));
    if (later != null)
      held.removeAll(later.relationships());
    return later;
  }

  /**
   * The groups among {@code relationships} that read one of {@code names}, with what only they lead to from the nodes
   * {@code startNodes}.
   *
   * @return null when no group reads one
   */
  private static PatternPart whatAGroupThatReadsLeadsTo(final List<LogicalRelationship> relationships, final Collection<String> startNodes,
      final Set<String> names) {
    final List<LogicalRelationship> later = new ArrayList<>(relationships);
    if (later.stream().noneMatch(relationship -> relationship.isGroup() && groupReads(relationship, names)))
      return null;

    final Set<String> reached = new HashSet<>(startNodes);
    for (boolean goesOn = true; goesOn; ) {
      goesOn = false;
      for (final Iterator<LogicalRelationship> iterator = later.iterator(); iterator.hasNext(); ) {
        final LogicalRelationship relationship = iterator.next();
        if (!reached.contains(relationship.getSourceVariable()) && !reached.contains(relationship.getTargetVariable())
            || relationship.isGroup() && groupReads(relationship, names))
          continue;
        reached.add(relationship.getSourceVariable());
        reached.add(relationship.getTargetVariable());
        iterator.remove();
        goesOn = true;
      }
    }
    final Set<String> nodes = new LinkedHashSet<>();
    for (final LogicalRelationship relationship : later) {
      nodes.add(relationship.getSourceVariable());
      nodes.add(relationship.getTargetVariable());
    }
    nodes.removeAll(reached);
    return new PatternPart(new ArrayList<>(nodes), later);
  }

  /**
   * What goes after the searches: the groups that read the path of one, which prunes their walk, with what only they lead to, and the
   * hops that only multiply the rows ({@link #whatOnlyMultiplies}).
   *
   * @return null when there is none
   */
  private PatternPart whatGoesAfterTheSearches(final LogicalPlan logicalPlan, final List<PatternPart> freeParts,
      final List<LogicalRelationship> heldRelationships, final Set<String> boundNodes, final List<BooleanExpression> conjuncts) {
    if (logicalPlan.getShortestPaths().isEmpty())
      return null;
    final Set<String> needed = neededBy(logicalPlan.getShortestPaths(), logicalPlan);
    final Set<String> names = new HashSet<>();
    for (final LogicalShortestPath search : logicalPlan.getShortestPaths())
      names.addAll(search.boundNames());

    final List<String> nodes = new ArrayList<>();
    final List<LogicalRelationship> relationships = new ArrayList<>();
    final List<LogicalRelationship> ofTheRow = new ArrayList<>(logicalPlan.getRelationships());
    ofTheRow.removeAll(heldRelationships);
    for (final PatternPart part : freeParts)
      ofTheRow.removeAll(part.relationships());
    final List<PatternPart> readers = new ArrayList<>();
    readers.add(whatAGroupThatReadsLeadsTo(ofTheRow, boundNodes, names));
    for (final PatternPart part : freeParts)
      for (final String node : part.nodes())
        if (needed.contains(node)) {
          readers.add(whatAGroupThatReadsLeadsTo(part.relationships(), List.of(node), names));
          break;
        }
    for (final PatternPart part : readers)
      // One that leads to the other end is needed before: its conditions are judged on the rows of the search then
      if (part != null && Collections.disjoint(namesOf(logicalPlan, List.of(part)), withoutAll(needed, startsOf(part)))) {
        nodes.addAll(part.nodes());
        relationships.addAll(part.relationships());
      }

    final PatternPart multiplies = whatOnlyMultiplies(logicalPlan, freeParts, heldRelationships, relationships, boundNodes, needed, conjuncts);
    nodes.addAll(multiplies.nodes());
    relationships.addAll(multiplies.relationships());
    return relationships.isEmpty() ? null : new PatternPart(nodes, relationships);
  }

  /** The nodes the relationships of {@code part} touch and the part does not find. */
  private static Set<String> startsOf(final PatternPart part) {
    final Set<String> starts = new HashSet<>();
    for (final LogicalRelationship relationship : part.relationships()) {
      starts.add(relationship.getSourceVariable());
      starts.add(relationship.getTargetVariable());
    }
    part.nodes().forEach(starts::remove);
    return starts;
  }

  private static Set<String> withoutAll(final Set<String> names, final Set<String> removed) {
    final Set<String> left = new HashSet<>(names);
    left.removeAll(removed);
    return left;
  }

  /**
   * Picks what each node with several labels at once, {@code (n:A:B)}, is found by (#15593): the types that carry all of them, or the
   * labels of one group, the others being tested on the node, where the schema does not tell the types ({@link #typesAreKnown}). A
   * type created later drops the cached plans. What an index answers a filter of the node by comes first, then what the fewest nodes
   * carry: the types with all the labels, which have the indexes of each.
   *
   * @return false when no type carries the labels of a node the plan has to find: the pattern has no match
   */
  private boolean settleNodesOfSeveralLabels(final LogicalPlan logicalPlan) {
    for (final Map.Entry<String, List<List<String>>> entry : logicalPlan.getNodesOfSeveralLabelGroups().entrySet()) {
      final String variable = entry.getKey();
      final List<List<String>> candidates = new ArrayList<>(entry.getValue().size() + 1);
      List<String> types = null;
      if (typesAreKnown(logicalPlan, variable)) {
        types = statisticsProvider.getVertexRootTypesOfAll(entry.getValue());
        if (types.isEmpty())
          return false;
        statisticsProvider.collectStatistics(types);
        candidates.add(types);
      }
      candidates.addAll(entry.getValue());

      List<String> best = null;
      int bestRank = 0;
      double bestCost = 0;
      for (final List<String> labels : candidates) {
        final AnchorSelection access = anchorSelector.evaluateNodeDirect(logicalPlan.nodeFoundBy(variable, labels), logicalPlan);
        final int rank = AnchorSelector.isBoundedByAnIndex(access) ? 0 : 1;
        final double cost = rank == 0 ? access.getEstimatedCost() : statisticsProvider.getMatchingVertexCardinality(labels, true);
        if (best == null || rank < bestRank || rank == bestRank && cost < bestCost) {
          best = labels;
          bestRank = rank;
          bestCost = cost;
        }
      }
      logicalPlan.findNodeBy(variable, best, best == types); // NOPMD: by identity, a group may hold the same names
    }
    return true;
  }

  /**
   * Whether the schema, as it is now, tells the types a node of the pattern can have. Not for a node of the input row, which may be one
   * of no type, made by a function; nor for one a relationship can reach in a linked database, which has types of its own; nor in a
   * branch of a UNION next to one that writes, which may create a type after this plan is made.
   */
  private boolean typesAreKnown(final LogicalPlan logicalPlan, final String variable) {
    return readsViews && (segment == null || !segment.boundNames().contains(variable))
        && (logicalPlan.getRelationshipsForNode(variable).isEmpty() || !DatabaseLinks.hasLinks(database.getSchema()));
  }

  /**
   * Whether the clauses before {@code firstClause} give at most one row, as their shape alone tells, whatever the parameters are
   * (#15778): the statement starts from one row, an UNWIND of a list written with at most one element and a WITH keep at most
   * one row, a WITH that aggregates with no grouping key or ends with {@code LIMIT 0} or {@code LIMIT 1} gives at most one, and
   * every other clause may give more. A plan is cached by the text of its statement, so a value of a parameter decides nothing.
   */
  static boolean inputHoldsAtMostOneRow(final CypherStatement statement, final int firstClause) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    boolean atMostOne = true;
    for (int i = 0; i < firstClause && i < clauses.size(); i++) {
      final ClauseEntry entry = clauses.get(i);
      switch (entry.getType()) {
      case UNWIND -> {
        final Expression list = ((UnwindClause) entry.getClause()).getListExpression();
        if (!(list instanceof ListExpression written && written.getElements().size() <= 1))
          atMostOne = false;
      }
      case WITH -> {
        final WithClause with = entry.getTypedClause();
        if (with.hasAggregations() && !with.hasNonAggregations())
          atMostOne = true;
        else if (with.getLimit() instanceof LiteralExpression limit && limit.getValue() instanceof Number number
            && number.doubleValue() <= 1)
          atMostOne = true;
        // Any other WITH hands on at most the rows it is given: its DISTINCT, WHERE, ORDER BY and SKIP only drop rows
      }
      default -> atMostOne = false;
      }
    }
    return atMostOne;
  }

  /**
   * Plans a segment after another clause with parts of its pattern that hold no node of the input rows (#15778), such as
   * {@code UNWIND $rows AS r MATCH (n:T {id: r.id})}: the parts that hold one are expanded from the {@link InputRows} first, as
   * {@link #planFromInputRows} does; then each free part, in pattern order, is joined onto those rows by one of its nodes
   * ({@link DisconnectedPatternJoinPlanner#joinEntry}) and expanded from it in its own chain. The input rows stay the left side of
   * every join, so they are read one at a time, in their order. A hop whose relationship the input rows hold comes before everything
   * else: it multiplies no row and binds both its nodes ({@link BoundRelationship}, #15593). The conjuncts of the WHERE are evaluated
   * as soon as the rows bind what they read, the ones the joins decided excepted.
   */
  private PhysicalPlan planFreeParts(final LogicalPlan logicalPlan, final List<String> inputNodes,
      final List<LogicalRelationship> heldRelationships, final List<PatternPart> writtenFreeParts) {
    final TargetLabels[] labels = new TargetLabels[inputNodes.size()];
    // Rows the clauses before can only give one of are estimated as one: the joins onto them then hold no right side
    final boolean atMostOneRow = inputHoldsAtMostOneRow(statement, segment.firstClause());
    long estimatedRows = inputNodes.isEmpty() && !atMostOneRow ? InputRows.ROWS_WITHOUT_ESTIMATE : 1;
    for (int i = 0; i < labels.length; i++) {
      final LogicalNode node = logicalPlan.getNodes().get(inputNodes.get(i));
      labels[i] = TargetLabels.of(node.getLabels());
      final long nodes = node.getLabels().isEmpty() ? statisticsProvider.getReadableVertexCardinality() :
          statisticsProvider.getMatchingVertexCardinality(node.getLabels(), true);
      if (!atMostOneRow)
        estimatedRows = Math.max(estimatedRows, nodes);
    }
    final InputRows input = segment.readsInputRows() ?
        new InputRows(segment.firstClause(), inputNodes.toArray(new String[0]), labels, estimatedRows) :
        InputRows.ofTheStart(segment.firstClause());

    // What the rows hold so far: every name of the input row, then what each chain and join binds
    final Set<String> bound = new LinkedHashSet<>(segment.boundNames());
    final Set<String> boundNodes = new LinkedHashSet<>(inputNodes);
    final Set<BooleanExpression> decided = Collections.newSetFromMap(new IdentityHashMap<>());
    final List<BooleanExpression> pending = new ArrayList<>();
    for (final WhereClause whereClause : logicalPlan.getWhereFilters())
      pending.addAll(WhereClause.conjuncts(whereClause.getConditionExpression()));
    final OptimizerDecline unplannable = writtenFreeParts.isEmpty() ? null : unplannableFreePart(logicalPlan, writtenFreeParts, pending);
    if (unplannable != null)
      return decline(unplannable);

    PhysicalOperator root = input;
    final List<BooleanExpression> inputConjuncts = inputOnlyConjuncts(logicalPlan);
    if (!inputConjuncts.isEmpty()) {
      root = new FilterOperator(input, and(inputConjuncts),
          input.getEstimatedCost() + input.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
          (long) (input.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY));
      decided.addAll(inputConjuncts);
    }
    pending.removeIf(decided::contains);

    final Set<LogicalRelationship> needsEdgeTracking = computeNeedsEdgeTracking(logicalPlan);
    final Map<LogicalRelationship, GraphTraversalProvider> gavTracked =
        computeGavTrackedRelationships(logicalPlan.getRelationships(), needsEdgeTracking);
    final int[] syntheticEdgeCounter = { 0 };
    final Map<Integer, Set<String>> relVarsPerClause = new HashMap<>();

    for (final LogicalRelationship relationship : heldRelationships) {
      final Set<String> sameClause = relVarsPerClause.computeIfAbsent(relationship.getClauseIndex(), ignored -> new HashSet<>());
      final long rows = root.getEstimatedCardinality();
      root = new BoundRelationship(root, relationship.getVariable(), relationship.getSourceVariable(),
          relationship.getTargetVariable(), relationship.getDirection(), relationship.getTypes().toArray(new String[0]),
          TargetLabels.of(labelsOf(logicalPlan, relationship.getSourceVariable())),
          TargetLabels.of(labelsOf(logicalPlan, relationship.getTargetVariable())),
          RelationshipFilter.of(relationship.getPattern()), sameClause, root.getEstimatedCost() + rows * costModel.FILTER_COST_PER_ROW, rows);
      sameClause.add(relationship.getVariable());
      bindRelationship(relationship, bound, boundNodes);
      root = filterWhatIsBound(root, pending, bound, logicalPlan, null, null, null);
    }

    final List<LogicalShortestPath> searches = searchesInOrder(logicalPlan);
    final PatternPart afterTheSearches = whatGoesAfterTheSearches(logicalPlan, writtenFreeParts, heldRelationships, boundNodes, pending);
    final List<PatternPart> freeParts = afterTheSearches == null ? writtenFreeParts : without(afterTheSearches, writtenFreeParts);

    // The parts that hold a node of the input rows: one chain from them, as when every part holds one
    AnchorSelection anchor = null;
    final List<PatternPart> parts = new ArrayList<>(freeParts);
    PatternPart heldLater = null;
    if (!boundNodes.isEmpty()) {
      final String first = boundNodes.iterator().next();
      anchor = new AnchorSelection(first, logicalPlan.getPatternNode(first), root.getEstimatedCost(), root.getEstimatedCardinality());
      final List<LogicalRelationship> boundRelationships = new ArrayList<>(logicalPlan.getRelationships());
      boundRelationships.removeAll(heldRelationships);
      for (final PatternPart part : freeParts)
        boundRelationships.removeAll(part.relationships());
      if (afterTheSearches != null)
        boundRelationships.removeAll(afterTheSearches.relationships());
      heldLater = takeOutWhatReads(logicalPlan, boundRelationships, boundNodes, freeParts);
      if (heldLater != null)
        parts.addFirst(heldLater);
      if (!boundRelationships.isEmpty()) {
        final PhysicalOperator chainStart = root;
        final Set<String> boundAtChainStart = new HashSet<>(bound);
        final ExpansionPlan expansion = buildExpansionChain(logicalPlan, boundRelationships, anchor, root, needsEdgeTracking,
            gavTracked, syntheticEdgeCounter, null, new ArrayList<>(boundNodes), bound, relVarsPerClause);
        root = expansion.root();
        expansion.postponed().forEach(condition -> postponedConditions.add(condition.condition()));
        relVarsPerClause.putAll(expansion.relationshipVariablesByClause());
        for (final LogicalRelationship relationship : boundRelationships)
          bindRelationship(relationship, bound, boundNodes);
        root = filterWhatIsBound(root, pending, bound, logicalPlan, anchor.getVariable(), chainStart, boundAtChainStart);
      }
    }

    final DisconnectedPatternJoinPlanner joinPlanner = new DisconnectedPatternJoinPlanner(database, logicalPlan, statisticsProvider,
        buffersMayReloadRecords());
    joinPlanner.setSubqueryBody(segment.seeded());
    root = searchWhatIsBound(root, searches, pending, bound, boundNodes, logicalPlan, false);
    final List<PatternPart> ordered = new ArrayList<>(whatIsReadFirst(logicalPlan, whatIsSearchedFirst(logicalPlan, parts, searches, pending), bound));
    if (afterTheSearches != null)
      ordered.add(afterTheSearches);
    for (final PatternPart part : ordered) {
      if (part == afterTheSearches)
        root = searchWhatIsBound(root, searches, pending, bound, boundNodes, logicalPlan, true);
      if (part == heldLater || part == afterTheSearches) {
        // Its nodes are on the rows already: nothing to join, and the chain goes on from them
        final PhysicalOperator chainStart = root;
        final Set<String> boundAtChainStart = new HashSet<>(bound);
        final ExpansionPlan expansion = buildExpansionChain(logicalPlan, part.relationships(), anchor, root, needsEdgeTracking,
            gavTracked, syntheticEdgeCounter, null, new ArrayList<>(boundNodes), bound, relVarsPerClause);
        root = expansion.root();
        expansion.postponed().forEach(condition -> postponedConditions.add(condition.condition()));
        expansion.relationshipVariablesByClause().forEach((clause, variables) ->
            relVarsPerClause.computeIfAbsent(clause, ignored -> new LinkedHashSet<>()).addAll(variables));
        for (final LogicalRelationship relationship : part.relationships())
          bindRelationship(relationship, bound, boundNodes);
        root = filterWhatIsBound(root, pending, bound, logicalPlan, anchor.getVariable(), chainStart, boundAtChainStart);
        root = searchWhatIsBound(root, searches, pending, bound, boundNodes, logicalPlan, false);
        continue;
      }
      root = bindPathsThatJoin(part, logicalPlan, root, bound, pending);
      final List<DisconnectedPatternJoinPlanner.Unit> candidates = new ArrayList<>(part.nodes().size());
      for (final String node : nodesToStartFrom(logicalPlan, part))
        candidates.add(nodeUnit(logicalPlan.getPatternNode(node), logicalPlan));
      final DisconnectedPatternJoinPlanner.EntryJoin entry = joinPlanner.joinEntry(
          new DisconnectedPatternJoinPlanner.Unit(root, new LinkedHashSet<>(bound), null, anchor, null), candidates, pending);
      decided.addAll(entry.decided());
      pending.removeIf(decided::contains);
      root = entry.joined().operator;

      final String entryNode = entry.entryNode();
      final AnchorSelection entryAnchor = new AnchorSelection(entryNode, logicalPlan.getPatternNode(entryNode), root.getEstimatedCost(),
          root.getEstimatedCardinality());
      if (anchor == null)
        anchor = entryAnchor;
      bound.add(entryNode);
      boundNodes.add(entryNode);

      if (!part.relationships().isEmpty()) {
        final Set<String> boundAtChainStart = new HashSet<>(bound);
        final ExpansionPlan expansion = buildExpansionChain(logicalPlan, part.relationships(), entryAnchor, root, needsEdgeTracking,
            gavTracked, syntheticEdgeCounter, null, new ArrayList<>(boundNodes), bound, relVarsPerClause);
        root = expansion.root();
        expansion.postponed().forEach(condition -> postponedConditions.add(condition.condition()));
        expansion.relationshipVariablesByClause().forEach((clause, variables) ->
            relVarsPerClause.computeIfAbsent(clause, ignored -> new LinkedHashSet<>()).addAll(variables));
        for (final LogicalRelationship relationship : part.relationships())
          bindRelationship(relationship, bound, boundNodes);
        root = filterWhatIsBound(root, pending, bound, logicalPlan, entryNode, entry.joined().operator, boundAtChainStart);
      } else
        root = filterWhatIsBound(root, pending, bound, logicalPlan, null, null, null);
      root = searchWhatIsBound(root, searches, pending, bound, boundNodes, logicalPlan, false);
    }
    root = searchWhatIsBound(root, searches, pending, bound, boundNodes, logicalPlan, true);

    // What no chain bound alone: a conjunct that reads a path, or no node of the pattern
    if (!pending.isEmpty())
      root = new FilterOperator(root, and(pending), root.getEstimatedCost() + root.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
          (long) (root.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY));

    // The fused chain reads every input row before it hands out its first: only when the rows after the segment are all read anyway
    if (!rowsAfterTheSegmentCanBeCutShort())
      root = fuseGAVExpandChain(root, relVarsPerClause, logicalPlan);
    applyDeferredVertexLoading(root);
    root = bindNamedPaths(logicalPlan, root);

    return new PhysicalPlan(logicalPlan, anchor, root, root.getEstimatedCost(), root.getEstimatedCardinality());
  }

  /**
   * Puts the operator that assembles the named paths of the pattern above {@code root}, and the predicates that read one above it: a
   * path is whole only when every hop is done, and only the rows that passed every other predicate need one (#15593). The conditions
   * left by the groups come first: they are part of the pattern, and the WHERE is not to see a path they reject.
   */
  private PhysicalOperator bindNamedPaths(final LogicalPlan logicalPlan, final PhysicalOperator root) {
    PhysicalOperator bound = root;
    if (!namedPaths.isEmpty())
      bound = new BindPath(root, namedPaths, root.getEstimatedCost() + root.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
          root.getEstimatedCardinality());
    for (final BooleanExpression condition : postponedConditions)
      bound = filter(bound, condition);
    final List<BooleanExpression> pathFilters = new ArrayList<>(logicalPlan.getPathFilters());
    pathFilters.removeIf(decidedPathFilters::contains);
    if (namedPaths.isEmpty() || pathFilters.isEmpty())
      return bound;
    final long rows = bound.getEstimatedCardinality();
    return new FilterOperator(bound, and(pathFilters), bound.getEstimatedCost() + rows * costModel.FILTER_COST_PER_ROW,
        (long) (rows * DEFAULT_FILTER_SELECTIVITY));
  }

  /**
   * Searches for the shortest paths both ends of which the rows hold, and what else they wait for ({@link ShortestPathOrder#awaitedBy}),
   * and evaluates the conjuncts that wait for one of them on its rows (#15593). The WHERE of its clause limits a search by what the
   * rows hold, so a path is not searched for before they hold all it reads.
   *
   * @param searches in the order of {@link #searchesInOrder}; the ones done are removed
   * @param all      whether the rows hold everything else: a search that still waits is done then
   */
  private PhysicalOperator searchWhatIsBound(PhysicalOperator root, final List<LogicalShortestPath> searches,
      final List<BooleanExpression> pending, final Set<String> bound, final Set<String> boundNodes, final LogicalPlan logicalPlan,
      final boolean all) {
    while (!searches.isEmpty()) {
      int next = all ? 0 : -1;
      for (int i = 0; i < searches.size(); i++) {
        final LogicalShortestPath search = searches.get(i);
        if (!boundNodes.contains(search.sourceVariable()) || !boundNodes.contains(search.targetVariable()))
          continue;
        final Set<String> awaited = awaitedBy(search);
        // Two that wait for each other: the first one is done without the path of the other, as the steps do
        for (final LogicalShortestPath later : searches.subList(i + 1, searches.size()))
          awaited.removeAll(later.boundNames());
        root = bindPathsReadBy(awaited::contains, logicalPlan, root, bound);
        if (bound.containsAll(awaited)) {
          next = i;
          break;
        }
      }
      if (next < 0)
        return root;

      final LogicalShortestPath search = searches.remove(next);
      final MatchClause clause = matches().get(search.clauseIndex());
      final Set<String> readable = new HashSet<>(bound);
      readable.removeAll(ShortestPathOrder.boundAfter(search.pattern(), clause, matches().subList(0, search.clauseIndex()), segment.boundNames()));
      final BooleanExpression limit = FilterPushdown.extractShortestPathPredicate(clause.getWhereClause(), search.pathVariable(),
          ShortestPathSearch.relationshipVariableOf(search.pattern()), readable, Set.of(), clause, statement);
      // Nothing tells how far apart two nodes are, nor whether a path joins them
      final long rows = root.getEstimatedCardinality();
      root = new ShortestPathJoin(root, search.sourceVariable(), search.targetVariable(),
          new ShortestPathSearch(search.pattern(), search.pathVariable(), limit), root.getEstimatedCost() + rows * costModel.EXPAND_COST_PER_ROW,
          rows);
      bound.addAll(search.boundNames());
      root = filterWhatIsBound(root, pending, bound, logicalPlan, null, null, null);
    }
    return root;
  }

  private Set<String> awaitedBy(final LogicalShortestPath search) {
    return ShortestPathOrder.awaitedBy(search.pattern(), matches().get(search.clauseIndex()), matches().subList(0, search.clauseIndex()));
  }

  /** The names the searches need: their ends, and what else they wait for, a named path with all it is made of. */
  private Set<String> neededBy(final List<LogicalShortestPath> searches, final LogicalPlan logicalPlan) {
    final Set<String> needed = new HashSet<>();
    for (final LogicalShortestPath search : searches) {
      needed.add(search.sourceVariable());
      needed.add(search.targetVariable());
      needed.addAll(awaitedBy(search));
    }
    for (final LogicalPlan.NamedPath path : logicalPlan.getNamedPaths())
      if (needed.contains(path.variable())) {
        needed.addAll(path.nodes());
        for (final LogicalRelationship hop : path.hops())
          bindRelationship(hop, needed, needed);
      }
    return needed;
  }

  /** The searches in the order the steps do them: as they are written, each after the ones that find what it waits for. */
  private List<LogicalShortestPath> searchesInOrder(final LogicalPlan logicalPlan) {
    final List<LogicalShortestPath> written = logicalPlan.getShortestPaths();
    if (written.size() < 2)
      return new ArrayList<>(written);
    final List<LogicalShortestPath> ordered = new ArrayList<>(written.size());
    for (final MatchClause match : matches())
      if (match.hasPathPatterns())
        for (final PathPattern pattern : ShortestPathOrder.ordered(match.getPathPatterns(), match, segment.boundNames()))
          for (final LogicalShortestPath search : written)
            if (search.pattern() == pattern)
              ordered.add(search);
    return ordered;
  }

  /**
   * The parts with a name a search needs, those of the first search first, so that none is repeated for the ends of a later one. With
   * them those a condition joins to one of them, which say which nodes the ends are, when the steps match them before the searches or an
   * index finds them. Then the others: those would only have each search repeated for their rows. What an index finds and the steps match
   * before the searches comes before all: its rows are few, and there may be none to search for.
   */
  private List<PatternPart> whatIsSearchedFirst(final LogicalPlan logicalPlan, final List<PatternPart> parts,
      final List<LogicalShortestPath> searches, final List<BooleanExpression> conjuncts) {
    if (searches.isEmpty() || parts.size() < 2)
      return parts;
    final Set<String> ofTheSearches = new HashSet<>();
    searches.forEach(search -> ofTheSearches.addAll(search.boundNames()));
    final Set<String> writtenBefore = nodesWrittenBeforeTheSearches();
    final List<PatternPart> left = new ArrayList<>(parts);
    final List<PatternPart> ordered = new ArrayList<>(parts.size());
    for (final PatternPart part : parts)
      if (!Collections.disjoint(part.nodes(), writtenBefore) && isBoundedByAnIndex(logicalPlan, part))
        ordered.add(part);
    left.removeAll(ordered);
    for (final LogicalShortestPath search : searches) {
      final Set<String> needed = neededBy(List.of(search), logicalPlan);
      final List<PatternPart> first = new ArrayList<>();
      for (final PatternPart part : left)
        if (!Collections.disjoint(namesOf(logicalPlan, List.of(part)), needed))
          first.add(part);
      left.removeAll(first);

      final Set<String> joined = namesOf(logicalPlan, first);
      for (boolean goesOn = !first.isEmpty(); goesOn; ) {
        goesOn = false;
        for (final Iterator<PatternPart> iterator = left.iterator(); iterator.hasNext(); ) {
          final PatternPart part = iterator.next();
          if (!isBoundedByAnIndex(logicalPlan, part) && Collections.disjoint(part.nodes(), writtenBefore))
            continue;
          final Set<String> names = namesOf(logicalPlan, List.of(part));
          if (conjuncts.stream().noneMatch(conjunct -> readsOneOf(conjunct, names) && readsOneOf(conjunct, joined)
              && !readsOneOf(conjunct, ofTheSearches)))
            continue;
          iterator.remove();
          first.addFirst(part);
          joined.addAll(names);
          goesOn = true;
        }
      }
      // What a constant finds in an index first, then what is no end: an end may be sought by what they hold
      first.sort(Comparator.comparingInt(part -> isBoundedByAnIndex(logicalPlan, part) ? 0 :
          part.nodes().contains(search.sourceVariable()) || part.nodes().contains(search.targetVariable()) ? 2 : 1));
      ordered.addAll(first);
    }
    ordered.addAll(left);
    return ordered;
  }

  private static boolean readsOneOf(final BooleanExpression conjunct, final Set<String> names) {
    for (final String name : names)
      if (CypherVariableUsage.expressionReferencesVariable(conjunct, name))
        return true;
    return false;
  }

  private boolean isBoundedByAnIndex(final LogicalPlan logicalPlan, final PatternPart part) {
    for (final String node : part.nodes())
      if (AnchorSelector.isBoundedByAnIndex(anchorSelector.evaluateNodeDirect(logicalPlan.getPatternNode(node), logicalPlan)))
        return true;
    return false;
  }

  private Set<String> nodesWrittenBeforeTheSearches() {
    final Set<String> before = new HashSet<>();
    for (final MatchClause match : matches())
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns()) {
          if (path instanceof ShortestPathPattern)
            return before;
          before.addAll(CypherExecutionPlanner.pathVariables(path));
        }
    return before;
  }

  /**
   * The hops that find nothing a search needs and that no condition is on, with the nodes only they lead to: each gives its row again
   * for every match, and the searches with it, so they come after them. Not in a part no index finds a node of, where the nodes they
   * start from may be the ones that leave few rows to search for. And not one written before the searches, which may find nothing for
   * most rows and spare their searches, unless it starts from the one node an index finds.
   *
   * @param takenOut the relationships that go after the searches already
   */
  private PatternPart whatOnlyMultiplies(final LogicalPlan logicalPlan, final List<PatternPart> freeParts,
      final List<LogicalRelationship> heldRelationships, final List<LogicalRelationship> takenOut, final Set<String> boundNodes,
      final Set<String> neededByTheSearches, final List<BooleanExpression> conjuncts) {
    final List<LogicalRelationship> hops = new ArrayList<>(logicalPlan.getRelationships());
    hops.removeAll(heldRelationships);
    hops.removeAll(takenOut);
    for (final PatternPart part : freeParts)
      if (!isBoundedByAnIndex(logicalPlan, part))
        hops.removeAll(part.relationships());

    final Set<String> needed = new HashSet<>(neededByTheSearches);
    needed.addAll(boundNodes);
    takenOut.forEach(relationship -> bindRelationship(relationship, needed, needed));
    final Set<RelationshipPattern> writtenBefore = writtenBeforeTheSearches();
    final List<LogicalRelationship> later = new ArrayList<>();
    final List<String> nodes = new ArrayList<>();
    for (boolean goesOn = true; goesOn; ) {
      goesOn = false;
      for (final LogicalRelationship hop : hops) {
        final String leaf = isOnlyReachedBy(hop, hop.getTargetVariable(), hops, needed) ? hop.getTargetVariable() :
            isOnlyReachedBy(hop, hop.getSourceVariable(), hops, needed) ? hop.getSourceVariable() : null;
        if (leaf == null || hop.isGroup() || hop.getPattern().hasProperties() || hop.getPattern().hasWhereExpression()
            || logicalPlan.getPatternNode(leaf).getRowLabels() != null)
          continue;
        final String start = leaf.equals(hop.getTargetVariable()) ? hop.getSourceVariable() : hop.getTargetVariable();
        if (writtenBefore.contains(hop.getPattern()) && (boundNodes.contains(start) || !isTheOneNodeOfAnIndex(start, logicalPlan)))
          continue;
        final Set<String> names = new HashSet<>();
        names.add(leaf);
        names.addAll(hop.getBoundNames());
        addVariable(names, hop.getPathVariable());
        if (!Collections.disjoint(names, needed) || conjuncts.stream().anyMatch(conjunct -> readsOneOf(conjunct, names)))
          continue;
        hops.remove(hop);
        later.add(hop);
        nodes.add(leaf);
        goesOn = true;
        break;
      }
    }
    return new PatternPart(nodes, later);
  }

  private boolean isTheOneNodeOfAnIndex(final String node, final LogicalPlan logicalPlan) {
    final AnchorSelection anchor = anchorSelector.evaluateNodeDirect(logicalPlan.getPatternNode(node), logicalPlan);
    return AnchorSelector.isBoundedByAnIndex(anchor) && anchor.getEstimatedCardinality() <= 1;
  }

  /** By identity: two hops may be written alike. */
  private Set<RelationshipPattern> writtenBeforeTheSearches() {
    final Set<RelationshipPattern> before = Collections.newSetFromMap(new IdentityHashMap<>());
    for (final MatchClause match : matches())
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns()) {
          if (path instanceof ShortestPathPattern)
            return before;
          before.addAll(path.getRelationships());
        }
    return before;
  }

  private static boolean isOnlyReachedBy(final LogicalRelationship hop, final String node, final List<LogicalRelationship> hops,
      final Set<String> needed) {
    if (needed.contains(node) || hop.getSourceVariable().equals(hop.getTargetVariable()))
      return false;
    for (final LogicalRelationship other : hops)
      if (other != hop && (node.equals(other.getSourceVariable()) || node.equals(other.getTargetVariable())))
        return false;
    return true;
  }

  private static List<PatternPart> without(final PatternPart taken, final List<PatternPart> parts) {
    final List<PatternPart> left = new ArrayList<>(parts.size());
    for (final PatternPart part : parts) {
      final List<String> nodes = new ArrayList<>(part.nodes());
      nodes.removeAll(taken.nodes());
      final List<LogicalRelationship> relationships = new ArrayList<>(part.relationships());
      relationships.removeAll(taken.relationships());
      left.add(new PatternPart(nodes, relationships));
    }
    return left;
  }

  /** The MATCH clauses the plan is for: those of the segment, or all of the statement. */
  private List<MatchClause> matches() {
    return segment != null ? segment.matches() : statement.getMatchClauses();
  }

  /**
   * Binds the named paths a condition of the quantified group reads that are whole already, so that they prune its walk (#16375). The
   * names their hops hand over stay on the rows, which later hops compare their relationships with: {@link #bindNamedPaths} takes them
   * off, as it does for every path.
   */
  private PhysicalOperator bindPathsReadBy(final LogicalRelationship group, final LogicalPlan logicalPlan, final PhysicalOperator root,
      final Set<String> boundNames) {
    return bindPathsReadBy(name -> groupReads(group, Set.of(name)), logicalPlan, root, boundNames);
  }

  private PhysicalOperator bindPathsReadBy(final Predicate<String> reads, final LogicalPlan logicalPlan, final PhysicalOperator root,
      final Set<String> boundNames) {
    final List<LogicalPlan.NamedPath> read = new ArrayList<>(0);
    for (final LogicalPlan.NamedPath path : logicalPlan.getNamedPaths())
      if (!boundNames.contains(path.variable()) && reads.test(path.variable()) && boundNames.containsAll(path.nodes())
          && path.hops().stream().allMatch(
          hop -> boundNames.contains(hop.isVariableLength() ? hop.getPathVariable() : hop.getVariable())))
        read.add(new LogicalPlan.NamedPath(path.variable(), path.nodes(), path.hops(), path.acyclic(), List.of()));
    if (read.isEmpty())
      return root;
    read.forEach(path -> boundNames.add(path.variable()));
    return new BindPath(root, read, root.getEstimatedCost() + root.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
        root.getEstimatedCardinality());
  }

  /**
   * Binds the named paths that are whole and that a filter compares {@code part} with, and adds these filters to {@code pending}
   * (#15593): one may look a node of the part up, and it drops a row before the part is walked. A filter that may answer differently
   * each time is left above the plan, where it is asked once per row.
   */
  private PhysicalOperator bindPathsThatJoin(final PatternPart part, final LogicalPlan logicalPlan, final PhysicalOperator root,
      final Set<String> bound, final List<BooleanExpression> pending) {
    if (logicalPlan.getPathFilters().isEmpty())
      return root;
    final Set<String> names = namesOf(logicalPlan, List.of(part));
    final Predicate<BooleanExpression> joins = filter -> !decidedPathFilters.contains(filter)
        && CypherReferencedVariables.freeOf(filter).referencesAny(names)
        && RowIndependentValues.isDeterministic(new BooleanWrapperExpression(filter), statement.isReadOnly());
    final PhysicalOperator withPaths = bindPathsReadBy(
        path -> logicalPlan.getPathFilters().stream().anyMatch(filter -> joins.test(filter) && readsOneOf(filter, Set.of(path))),
        logicalPlan, root, bound);
    for (final BooleanExpression filter : logicalPlan.getPathFilters())
      if (joins.test(filter) && logicalPlan.getNamedPaths().stream()
          .allMatch(path -> bound.contains(path.variable()) || !readsOneOf(filter, Set.of(path.variable())))) {
        decidedPathFilters.add(filter);
        pending.add(filter);
      }
    return withPaths;
  }

  /** Adds what a relationship of the pattern binds: its two ends, its variable and its path variable. */
  private static void bindRelationship(final LogicalRelationship relationship, final Set<String> bound, final Set<String> boundNodes) {
    boundNodes.add(relationship.getSourceVariable());
    boundNodes.add(relationship.getTargetVariable());
    bound.add(relationship.getSourceVariable());
    bound.add(relationship.getTargetVariable());
    bound.addAll(relationship.getBoundNames());
    addVariable(bound, relationship.getPathVariable());
  }

  /**
   * Takes out of {@code pending} the conjuncts every pattern variable of which the rows bind now, and evaluates them on the lowest
   * hop of the chain just built that binds what they read ({@link #placeConjunctsOnBindingHop}), or in a filter above it. A conjunct
   * that reads a path or no pattern variable stays pending, for the filter above the whole plan.
   *
   * @param chainVariable the variable the chain just built starts from, null when no chain was built
   * @param chainStart    the operator the chain just built starts from
   * @param boundAtChainStart the pattern variables the rows hold where the chain starts
   */
  private PhysicalOperator filterWhatIsBound(final PhysicalOperator root, final List<BooleanExpression> pending,
      final Set<String> bound, final LogicalPlan logicalPlan, final String chainVariable,
      final PhysicalOperator chainStart, final Set<String> boundAtChainStart) {
    final List<BooleanExpression> now = new ArrayList<>();
    for (final Iterator<BooleanExpression> iterator = pending.iterator(); iterator.hasNext(); ) {
      final BooleanExpression conjunct = iterator.next();
      final Set<String> reads = patternVariablesRead(conjunct, logicalPlan);
      if (reads == null || reads.isEmpty() || !bound.containsAll(reads))
        continue;
      now.add(conjunct);
      iterator.remove();
    }
    if (now.isEmpty())
      return root;

    BooleanExpression rest = and(now);
    if (chainVariable != null && root != chainStart)
      rest = placeConjunctsOnBindingHop(rest, root, chainVariable, chainStart, boundAtChainStart, logicalPlan);
    if (rest == null)
      return root;
    return new FilterOperator(root, rest, root.getEstimatedCost() + root.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
        (long) (root.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY));
  }

  /**
   * Why a part of the pattern that holds no node of the input rows cannot be joined onto them as the steps answer it, or null when
   * it can: a predicate on it that may answer differently each time, which the steps evaluate once per candidate of each input row,
   * where a join buffers its right side once for every input row.
   */
  private OptimizerDecline unplannableFreePart(final LogicalPlan logicalPlan, final List<PatternPart> freeParts,
      final List<BooleanExpression> conjuncts) {
    final Set<String> freeVariables = new HashSet<>();
    for (final PatternPart part : freeParts) {
      freeVariables.addAll(part.nodes());
      for (final LogicalRelationship relationship : part.relationships())
        freeVariables.addAll(relationship.getBoundNames());
    }

    for (final BooleanExpression conjunct : conjuncts) {
      final Set<String> reads = patternVariablesRead(conjunct, logicalPlan);
      if ((reads == null || !Collections.disjoint(reads, freeVariables))
          && !RowIndependentValues.isDeterministic(new BooleanWrapperExpression(conjunct), statement.isReadOnly()))
        return OptimizerDecline.NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART;
    }
    return null;
  }

  private static BooleanExpression and(final List<BooleanExpression> conjuncts) {
    BooleanExpression condition = null;
    for (final BooleanExpression conjunct : conjuncts)
      condition = condition == null ? conjunct : new LogicalExpression(LogicalExpression.Operator.AND, condition, conjunct);
    return condition;
  }

  /**
   * The top-level conjuncts of the WHERE of the segment (its clauses' and the inline property maps') that read only names the input row
   * holds, in their order: deterministic, and reading the graph only in a statement that writes nothing, so that each answers the same
   * on every row made of one input row. A conjunct whose names cannot all be listed is left out.
   */
  private List<BooleanExpression> inputOnlyConjuncts(final LogicalPlan logicalPlan) {
    List<BooleanExpression> conjuncts = null;
    for (final WhereClause whereClause : logicalPlan.getWhereFilters())
      for (final BooleanExpression conjunct : WhereClause.conjuncts(whereClause.getConditionExpression())) {
        final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(conjunct);
        if (!reads.isComplete() || !segment.boundNames().containsAll(reads.getNames())
            || !RowIndependentValues.isDeterministic(new BooleanWrapperExpression(conjunct), statement.isReadOnly()))
          continue;
        if (conjuncts == null)
          conjuncts = new ArrayList<>(2);
        conjuncts.add(conjunct);
      }
    return conjuncts != null ? conjuncts : List.of();
  }

  /**
   * Whether a LIMIT after the segment can stop the reading of its rows, and so of the rows of the clauses before it: a LIMIT with no
   * clause in between that reads every row before it hands one on (an aggregation, an ORDER BY). A DISTINCT hands on each new row
   * as it meets it, so it does not stop the cut. The statement a subquery body belongs to may stop reading it at any row (#15593).
   */
  private boolean rowsAfterTheSegmentCanBeCutShort() {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    for (int i = segment.lastClause() + 1; i < clauses.size(); i++) {
      if (clauses.get(i).getType() != ClauseEntry.ClauseType.WITH)
        continue;
      final WithClause with = clauses.get(i).getTypedClause();
      if (with.hasAggregations() || with.getOrderByClause() != null)
        return false;
      if (with.getLimit() != null)
        return true;
    }
    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause != null && returnClause.hasAggregations() || statement.getOrderByClause() != null)
      return false;
    return segment.seeded() || statement.getLimit() != null;
  }

  /**
   * Makes the anchor produce the rows in the order the ORDER BY of {@code projection} asks for (the RETURN's, or the first
   * WITH's, see {@link #orderedProjection()}), when an index holds that order,
   * so the plan leaves the sort out and the LIMIT stops the scan after its first rows instead of after the whole range
   * (issue #8422). Two anchors qualify:
   * <ul>
   *   <li>a range scan whose index keys, from the first, are the ORDER BY items: its rows come in that order in either
   *   direction, and a null leading key never matches the range predicate the scan stands for. A null trailing key does, and
   *   the index sorts it before every value where openCypher sorts it last, so every trailing ORDER BY key must be one no row
   *   can lack: MANDATORY and NOTNULL, or required by an {@code IS NOT NULL} conjunct of the WHERE (#14775);</li>
   *   <li>a scan of a whole label with an index on the single ORDER BY item, and no predicate but, at most,
   *   {@code IS NOT NULL} on that item (#8724). The vertices with no key sort last ascending and first descending: when
   *   the index holds none, a scan of the label that keeps only them follows the index entries ascending and precedes
   *   them descending (#11701, as SQL's ascending order does), they are absent when the property is MANDATORY and NOTNULL
   *   or the WHERE excludes them, and they are read from the index itself under NULL_STRATEGY INDEX. Taken only here,
   *   where the first rows of the index are the answer: with a filter, the index order could read the whole label one
   *   random access at a time to find the few rows a sort of the label would have found.</li>
   * </ul>
   * The range seek of a relationship index does too, see {@link #orderByEdgeIndex}.
   * <p>
   * Only under a LIMIT: without one the whole range is read anyway, and the adaptive range scan of #8333 reads it faster
   * out of index order and sorts it.
   *
   * @return the root operator, replaced when the anchor had to be, or null when the statement keeps its sort
   */
  private PhysicalOperator orderByIndex(final LogicalPlan logicalPlan, final PhysicalOperator rootOperator,
      final PhysicalOperator anchorOperator, final OrderedProjection projection) {
    if (anchorOperator instanceof EdgeIndexSeek seek)
      return orderByEdgeIndex(seek, rootOperator, projection) ? rootOperator : null;

    final String variable;
    final String label;
    if (anchorOperator instanceof NodeIndexRangeScan rangeScan) {
      variable = rangeScan.getVariable();
      label = rangeScan.getLabel();
    } else if (anchorOperator instanceof NodeByLabelScan labelScan && labelScan == rootOperator) {
      variable = labelScan.getVariable();
      label = labelScan.getLabel();
    } else
      return null;

    if (!preservesInputOrder(rootOperator, anchorOperator))
      return null;

    final List<String> orderedProperties = new ArrayList<>();
    final Boolean ascending = orderedPropertiesOf(variable, orderedProperties, projection);
    if (ascending == null)
      return null;

    if (!(database.getSchema().getTypeOrNull(label) instanceof VertexType type))
      return null;
    for (final String property : orderedProperties) {
      final Property schemaProperty = type.getPolymorphicPropertyIfExists(property);
      if (schemaProperty == null || !INDEX_ORDERED_KEY_TYPES.contains(schemaProperty.getType()))
        return null;
    }

    if (anchorOperator instanceof NodeIndexRangeScan rangeScan) {
      // The scan may carry a case-insensitive index, whose order is that of its folded keys (issue #8700), or one that keys the
      // text of a property declared after it (issue #14484). An index the schema no longer offers cannot give an order either
      final TypeIndex scanIndex = type.getPolymorphicIndexByProperties(rangeScan.getIndexProperties());
      if (scanIndex == null || SelectExecutionPlanner.keysOrderOtherThanValues(scanIndex)
          || holdsMostlyNodesWithoutAllTheLabels(logicalPlan, variable, type, scanIndex))
        return null;
      final List<String> indexProperties = rangeScan.getIndexProperties();
      if (orderedProperties.size() > indexProperties.size()
          || !indexProperties.subList(0, orderedProperties.size()).equals(orderedProperties)
          || !rangeScan.getPropertyName().equals(indexProperties.getFirst()))
        return null;
      // The range keeps the null keys of the leading property out, not those of the others: the composite index sorts a null
      // component before every value, where openCypher sorts it last ascending and first descending (issue #14775). Only a
      // trailing property that no row the statement returns can hold null on keeps the index order
      for (int i = 1; i < orderedProperties.size(); i++) {
        final String trailing = orderedProperties.get(i);
        if (!SelectExecutionPlanner.everyRecordHoldsAValue(type, trailing) && !excludesNullKeys(logicalPlan, variable, trailing))
          return null;
      }
      rangeScan.setIndexOrder(ascending, NodeIndexRangeScan.NullKeys.NONE);
      // The scan with no bound is the walk that answers n.p IS NOT NULL (issue #12285): it holds exactly the vertices the filter
      // above it keeps. Left there, the filter reads every vertex the walk passes over to test a property its index entry says is
      // set, so a SKIP or a LIMIT loads the rows it drops (issue #11954)
      if (rangeScan.getPredicates().isEmpty() && logicalPlan.getNodes().get(variable).getProperties().isEmpty()
          && onlyExcludesNullKeys(logicalPlan, variable, rangeScan.getPropertyName())) {
        // the filter the scan took, or the one above it: nothing else filters this node
        if (rootOperator == rangeScan) {
          rangeScan.clearPushedFilter();
          return rangeScan;
        }
        if (rootOperator instanceof FilterOperator filter && filter.getChild() == rangeScan) {
          rangeScan.clearPushedFilter();
          return rangeScan;
        }
      }
      return rootOperator;
    }

    // A whole label: nothing may filter it but the exclusion of the null keys, and the index must hold every non-null key
    if (orderedProperties.size() != 1 || !logicalPlan.getNodes().get(variable).getProperties().isEmpty())
      return null;
    final String property = orderedProperties.getFirst();
    final boolean excludesNulls = onlyExcludesNullKeys(logicalPlan, variable, property);
    if (!excludesNulls && ((NodeByLabelScan) anchorOperator).getWhereFilter() != null)
      return null;
    final TypeIndex index = type.getPolymorphicIndexByProperties(property);
    // not on the last attempt of a statement whose index kept going away, which reads no key index (issue #15397)
    if (!(index instanceof RangeIndex) || !index.isReadyForQueries() || WithoutKeyIndexes.isWithheld(index)
        || !index.supportsOrderedIterations() || index.getType() != Schema.INDEX_TYPE.LSM_TREE
        || index.getPropertyNames().size() != 1
        || SelectExecutionPlanner.keysOrderOtherThanValues(index)
        || holdsMostlyNodesWithoutAllTheLabels(logicalPlan, variable, type, index))
      return null;

    final boolean nullKeysInIndex = index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX;
    if (type.getPolymorphicPropertyIfExists(property) == null)
      return null;
    // MANDATORY makes the vertex carry the property and NOTNULL its value, on the label's type and on every type below it, whose
    // vertices the label scan reads too (issues #8701, #14765). The constraint is trusted as SQL trusts it: SQL ALTER PROPERTY
    // refuses to add it over vertices that already violate it (#8943), so only the Java schema API can reach that state
    final boolean everyVertexHasAKey = SelectExecutionPlanner.everyRecordHoldsAValue(type, property);

    final NodeIndexRangeScan.NullKeys nullKeys;
    if (everyVertexHasAKey)
      nullKeys = NodeIndexRangeScan.NullKeys.NONE;
    else if (excludesNulls)
      nullKeys = nullKeysInIndex ? NodeIndexRangeScan.NullKeys.SKIPPED_IN_INDEX : NodeIndexRangeScan.NullKeys.NONE;
    else if (nullKeysInIndex)
      nullKeys = NodeIndexRangeScan.NullKeys.PLACED_FROM_INDEX;
    else
      // The index holds no null key: only a scan of the label finds the vertices with none. They sort last, so they follow
      // the index entries ascending and come before them descending (issue #11701: that shape used to sort the whole label)
      nullKeys = ascending ? NodeIndexRangeScan.NullKeys.LAST_FROM_LABEL : NodeIndexRangeScan.NullKeys.FIRST_FROM_LABEL;

    final NodeIndexRangeScan scan = new NodeIndexRangeScan(variable, label, property, List.of(), index.getName(),
        index.getPropertyNames(), anchorOperator.getEstimatedCost(), anchorOperator.getEstimatedCardinality());
    scan.setIndexOrder(ascending, nullKeys);
    return scan;
  }

  /**
   * Has the range seek of a relationship return its edges in the order of its keys when that is the order asked for (issue #15654):
   * the leading column of its index is the one ORDER BY item. No edge without a value there is in a range, and an undirected hop
   * makes the two rows of an edge one after the other. The seek keeps that order whatever its bounds turn out to be when it runs.
   */
  private boolean orderByEdgeIndex(final EdgeIndexSeek seek, final PhysicalOperator rootOperator, final OrderedProjection projection) {
    final EdgeIndexSeedPlanner.TypeSeek range = seek.getOnlyRangeSeek();
    if (range == null || seek.getRelationshipVariable() == null || !preservesInputOrder(rootOperator, seek))
      return false;
    final List<String> orderedProperties = new ArrayList<>(1);
    final Boolean ascending = orderedPropertiesOf(seek.getRelationshipVariable(), orderedProperties, projection);
    if (ascending == null || !orderedProperties.equals(List.of(range.propertyNames()[0])))
      return false;
    // The planner of the seek refuses an index whose keys are in another order than its values
    final Property property = database.getSchema().getType(range.edgeType()).getPolymorphicPropertyIfExists(range.propertyNames()[0]);
    if (property == null || !INDEX_ORDERED_KEY_TYPES.contains(property.getType()))
      return false;
    seek.answerOrderBy(ascending);
    return true;
  }

  /**
   * Whether the walk of {@code index} could pass over many more nodes than {@code (n:A:B)} has (#15593). The index is one of {@code A}
   * or of {@code B}: where the few nodes that carry both come last in its order, the first of them is found after every other entry,
   * and to sort those few is faster. An entry passed over costs about a third of a node that is read and sorted. So it could when the
   * index holds nodes the user may not count, which the statement does not name.
   */
  private boolean holdsMostlyNodesWithoutAllTheLabels(final LogicalPlan logicalPlan, final String variable, final VertexType type,
      final TypeIndex index) {
    return logicalPlan.getNodesOfSeveralLabelGroups().containsKey(variable)
        && statisticsProvider.indexedRecords(index, Long.MAX_VALUE) > 3 * database.countType(type.getName(), true);
  }

  /**
   * Whether the only conditions the statement puts on the matched nodes are {@code variable.property IS NOT NULL}, joined
   * by AND: what the index, which holds no null key unless it has NULL_STRATEGY INDEX, already answers. A statement with no
   * WHERE at all is not that, it does not exclude anything.
   */
  private static boolean onlyExcludesNullKeys(final LogicalPlan logicalPlan, final String variable, final String property) {
    if (logicalPlan.getWhereFilters().isEmpty())
      return false;
    for (final WhereClause whereClause : logicalPlan.getWhereFilters())
      if (!isNotNullOn(whereClause.getConditionExpression(), variable, property))
        return false;
    return true;
  }

  /**
   * Whether a WHERE of the statement holds {@code variable.property IS NOT NULL} as a conjunct, among any others: no row it returns
   * has a null value there.
   */
  private static boolean excludesNullKeys(final LogicalPlan logicalPlan, final String variable, final String property) {
    for (final WhereClause whereClause : logicalPlan.getWhereFilters())
      if (hasNotNullConjunct(whereClause.getConditionExpression(), variable, property))
        return true;
    return false;
  }

  private static boolean hasNotNullConjunct(final BooleanExpression expression, final String variable, final String property) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      return hasNotNullConjunct(wrapper.getBooleanExpression(), variable, property);
    if (expression instanceof LogicalExpression logical)
      return logical.getOperator() == LogicalExpression.Operator.AND && (hasNotNullConjunct(logical.getLeft(), variable, property)
          || hasNotNullConjunct(logical.getRight(), variable, property));
    return isNotNullOn(expression, variable, property);
  }

  private static boolean isNotNullOn(final BooleanExpression expression, final String variable, final String property) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      return isNotNullOn(wrapper.getBooleanExpression(), variable, property);
    if (expression instanceof LogicalExpression logical)
      return logical.getOperator() == LogicalExpression.Operator.AND && isNotNullOn(logical.getLeft(), variable, property)
          && isNotNullOn(logical.getRight(), variable, property);
    return expression instanceof IsNullExpression isNull && isNull.isNot()
        && isNull.getExpression() instanceof PropertyAccessExpression access && variable.equals(access.getVariableName())
        && property.equals(access.getPropertyName());
  }

  /**
   * The projection the matched rows reach first in the order the MATCH produced them, when it sorts them under a LIMIT:
   * after nothing but MATCH clauses, either a RETURN that does not aggregate, or a WITH that neither aggregates nor
   * de-duplicates (issue #12141, the keyset page {@code WITH n ORDER BY n.key LIMIT k}). A WITH, UNWIND or a clause that
   * writes before it (a SET could rewrite the very key the rows are ordered by) is not the MATCH's order any more.
   * <p>
   * Only the ORDER BY of that projection is answered from the index: whatever follows a WITH sorts as it would have.
   *
   * @return the projection, or null when no projection the rows reach in the MATCH's order sorts them under a LIMIT
   */
  private OrderedProjection orderedProjection() {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null)
      return null;
    for (final ClauseEntry entry : clauses) {
      switch (entry.getType()) {
      case MATCH:
        if (entry.<MatchClause>getTypedClause().isOptional())
          return null;
        break;
      case WITH: {
        final WithClause with = entry.getTypedClause();
        if (with.getLimit() == null || with.getOrderByClause() == null || with.getOrderByClause().isEmpty()
            || with.hasAggregations() || with.isDistinct() || with.isLetBinding())
          return null;
        return new OrderedProjection(with.getItems(), with.getOrderByClause(), true);
      }
      case RETURN: {
        final ReturnClause returnClause = statement.getReturnClause();
        if (statement.getLimit() == null || statement.getOrderByClause() == null || statement.getOrderByClause().isEmpty()
            || returnClause == null || returnClause.hasAggregations())
          return null;
        return new OrderedProjection(returnClause.getReturnItems(), statement.getOrderByClause(), false);
      }
      default:
        return null;
      }
    }
    return null;
  }

  /**
   * The items and ORDER BY of the projection {@link #orderedProjection()} found, and whether it is the statement's first WITH
   * rather than its RETURN.
   */
  private record OrderedProjection(List<ReturnClause.ReturnItem> items, OrderByClause orderBy, boolean isWith) {
  }

  /**
   * Whether every operator from the root down to the anchor hands its rows on in the order it received them: a filter
   * drops rows, and an expansion emits all the rows of one input row before reading the next.
   */
  private static boolean preservesInputOrder(final PhysicalOperator rootOperator, final PhysicalOperator anchorOperator) {
    PhysicalOperator operator = rootOperator;
    while (operator != anchorOperator) {
      if (!(operator instanceof FilterOperator || operator instanceof ExpandAll || operator instanceof ExpandInto
          || operator instanceof SeekOrWalkExpand || operator instanceof VarLengthExpand || operator instanceof QuantifiedExpand))
        return false;
      operator = operator.getChild();
    }
    return true;
  }

  /**
   * Collects the properties of the variable the ORDER BY items sort on, directly ({@code ORDER BY n.id}) or through
   * the column of the projection that projects one ({@code RETURN n.id AS id ORDER BY id}).
   *
   * @return the direction all the items share, or null when an item is not a property of the variable, or the items
   * mix directions
   */
  private static Boolean orderedPropertiesOf(final String variable, final List<String> properties,
      final OrderedProjection projection) {
    final List<ReturnClause.ReturnItem> returnItems = projection.items();
    for (final ReturnClause.ReturnItem item : returnItems)
      // A column named like the variable hides it from the ORDER BY: n.id would read a property of that column
      if (!item.isStar() && variable.equals(item.getOutputName())
          && !(item.getExpression() instanceof VariableExpression v && variable.equals(v.getVariableName())))
        return null;

    Boolean ascending = null;
    for (final OrderByClause.OrderByItem item : projection.orderBy().getItems()) {
      if (ascending != null && ascending != item.isAscending())
        return null;
      ascending = item.isAscending();

      Expression expression = item.getExpressionAST();
      if (expression instanceof VariableExpression column) {
        expression = null;
        for (final ReturnClause.ReturnItem returnItem : returnItems)
          if (!returnItem.isStar() && column.getVariableName().equals(returnItem.getOutputName())) {
            expression = returnItem.getExpression();
            break;
          }
      }
      if (!(expression instanceof PropertyAccessExpression access) || !variable.equals(access.getVariableName()))
        return null;
      properties.add(access.getPropertyName());
    }
    return ascending;
  }

  /**
   * Plans a pattern of nodes no relationship connects, written as separate MATCH clauses or as comma-separated parts of
   * one: each node is matched on its own, narrowed by the conjuncts of the WHERE that read it alone, and the nodes are
   * joined on the conjuncts that relate them, by an index seek per row or a hash join, or crossed when nothing relates
   * them (issue #8584). The common edge creation pattern
   * {@code MATCH (a:T) WHERE a.id=$x MATCH (b:T) WHERE b.id=$y CREATE (a)-[:E]->(b)} crosses two index seeks.
   */
  private PhysicalPlan optimizeMultiMatchIndependent(final LogicalPlan logicalPlan) {
    final List<DisconnectedPatternJoinPlanner.Unit> units = new ArrayList<>();
    for (final LogicalNode node : logicalPlan.getPatternNodes().values())
      units.add(nodeUnit(node, logicalPlan));

    final DisconnectedPatternJoinPlanner joinPlanner = new DisconnectedPatternJoinPlanner(database, logicalPlan, statisticsProvider,
        buffersMayReloadRecords());
    final PhysicalOperator rootOperator = bindNamedPaths(logicalPlan,
        joinPlanner.plan(units, whereConditions(logicalPlan), Collections.emptyMap()));

    return new PhysicalPlan(logicalPlan, joinPlanner.getDriver().anchor, rootOperator,
        rootOperator.getEstimatedCost(), rootOperator.getEstimatedCardinality());
  }

  /**
   * Whether the join buffers of this statement may hold their records by RID and load them again when they replay a
   * row (issue #8583): only when nothing the statement does can change what a buffered record reads, or delete it,
   * between the buffering and the replay, so the rows never depend on how many the buffer happened to hold. That is a
   * statement that only reads, or whose writes only add entities: a CREATE, a MERGE without SET actions. A new
   * relationship does rewrite its endpoints' records, but not a property of theirs, and the reload reads the current
   * record.
   */
  private boolean buffersMayReloadRecords() {
    if (statement.isReadOnly())
      return true;
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null)
      return false;
    for (final ClauseEntry entry : clauses)
      if (!cannotChangeARecord(entry))
        return false;
    return true;
  }

  private static boolean cannotChangeARecord(final ClauseEntry entry) {
    return switch (entry.getType()) {
      case SET, REMOVE, DELETE, FOREACH, CALL, SUBQUERY -> false;
      case MERGE -> {
        final MergeClause merge = entry.getTypedClause();
        yield !hasActions(merge.getOnCreateSet()) && !hasActions(merge.getOnMatchSet());
      }
      default -> true;
    };
  }

  private static boolean hasActions(final SetClause setClause) {
    return setClause != null && !setClause.isEmpty();
  }

  /** A node matched on its own, by the anchor operator its own predicates select. */
  private DisconnectedPatternJoinPlanner.Unit nodeUnit(final LogicalNode node, final LogicalPlan logicalPlan) {
    final AnchorSelection nodeAnchor = anchorSelector.evaluateNodeDirect(node, logicalPlan);
    return new DisconnectedPatternJoinPlanner.Unit(createAnchorOperator(nodeAnchor), Set.of(node.getVariable()), node,
        nodeAnchor, null);
  }

  /** Every variable a relationship component binds: its nodes, its named relationships and its path variables. */
  private static Set<String> componentVariables(final RelationshipComponent component) {
    final Set<String> variables = new LinkedHashSet<>(component.variables());
    for (final LogicalRelationship relationship : component.relationships()) {
      variables.addAll(relationship.getBoundNames());
      if (relationship.getPathVariable() != null && !relationship.getPathVariable().isEmpty())
        variables.add(relationship.getPathVariable());
    }
    return variables;
  }

  /**
   * Whether a conjunct of the WHERE of a MATCH clause is made of literals alone and is not true: {@code WHERE false}, {@code WHERE null},
   * {@code WHERE 1 = 2} (issue #15432). The clauses this optimizer plans are mandatory MATCH clauses joined by what they bind, so a
   * conjunct no row satisfies leaves nothing to the rest of the statement, whichever MATCH clause it was written in.
   * <p>
   * Decided here only for what the text of the statement decides, since the plan is kept by the text and run with other parameters. A
   * predicate that reads a parameter or calls a function is decided by the {@link FilterOperator}, once per execution.
   */
  private boolean hasUnsatisfiableConjunct(final LogicalPlan logicalPlan) {
    BasicCommandContext context = null;
    for (final BooleanExpression condition : whereConditions(logicalPlan)) {
      if (context == null) {
        context = new BasicCommandContext();
        context.setDatabase(database);
      }
      if (RowIndependentPredicates.hasConjunctThatNeverHolds(condition, context))
        return true;
    }
    return false;
  }

  /**
   * The plan that answers no row: the anchor is the first node of the pattern, for what reads it of a plan.
   */
  private static PhysicalPlan noRowsPlan(final LogicalPlan logicalPlan, final String reason) {
    final List<String> labels = new ArrayList<>();
    for (final LogicalNode node : logicalPlan.getPatternNodes().values())
      labels.addAll(node.getLabels());

    final LogicalNode first = logicalPlan.getPatternNodes().values().iterator().next();
    return new PhysicalPlan(logicalPlan, new AnchorSelection(first.getVariable(), first, 0, 0),
        new NoRowsOperator(reason, labels), 0, 0);
  }

  private static List<BooleanExpression> whereConditions(final LogicalPlan logicalPlan) {
    final List<BooleanExpression> conditions = new ArrayList<>(logicalPlan.getWhereFilters().size());
    for (final WhereClause whereClause : logicalPlan.getWhereFilters())
      if (whereClause.getConditionExpression() != null)
        conditions.add(whereClause.getConditionExpression());
    return conditions;
  }

  /** The view that serves a hop over the edge types given, null when there is none or the plan is not to read one. */
  private GraphTraversalProvider viewOf(final String... edgeTypes) {
    return readsViews ? GraphTraversalProviderRegistry.findProvider(database, edgeTypes) : null;
  }

  /**
   * Picks the MATCH clauses whose colliding relationships are all walked through a Graph Analytical View, and the
   * view serving each of them (issue #8394).
   * <p>
   * A view holds adjacency ids, not edge records, so a hop walked through it binds a {@link GAVEdgeRef} label instead
   * of an edge, and labels compare only with labels. Relationship uniqueness therefore holds either when every
   * relationship of the clause that could collide binds a label, or when every one of them binds an edge record - never
   * a mix. A clause qualifies when each of those relationships is anonymous (a named one is materialized so that it can
   * be tracked), has a fixed length (variable-length expansion walks edge records), has no filter of its own (a view holds no
   * property of a relationship, #15593) and is covered by a ready view.
   * Otherwise all of them walk the edge records. An edge type with sub-types qualifies too: the tracked walk reads one
   * concrete slice at a time and labels each relationship with the type of its slice, so a hop on {@code E} and a hop on
   * {@code F EXTENDS E} give one {@code F} edge the same label (issue #10213, which lifted the leaf-only rule of #8394).
   *
   * @return the view for every relationship that binds a label; the others must not be walked through a view
   */
  private Map<LogicalRelationship, GraphTraversalProvider> computeGavTrackedRelationships(
      final List<LogicalRelationship> relationships, final Set<LogicalRelationship> needsEdgeTracking) {
    if (needsEdgeTracking.isEmpty())
      return Collections.emptyMap();

    final Map<Integer, List<LogicalRelationship>> byClause = new HashMap<>();
    for (final LogicalRelationship rel : relationships)
      if (needsEdgeTracking.contains(rel))
        byClause.computeIfAbsent(rel.getClauseIndex(), k -> new ArrayList<>()).add(rel);

    final Map<LogicalRelationship, GraphTraversalProvider> result = new HashMap<>();
    for (final List<LogicalRelationship> clauseRels : byClause.values()) {
      final Map<LogicalRelationship, GraphTraversalProvider> clauseProviders = new HashMap<>();
      boolean eligible = true;
      for (final LogicalRelationship rel : clauseRels) {
        if (rel.isVariableLength() || rel.hasRelationshipFilter() || (rel.getVariable() != null && !rel.getVariable().isEmpty())) {
          eligible = false;
          break;
        }
        final String[] edgeTypes = rel.getTypes().toArray(new String[0]);
        final GraphTraversalProvider provider = viewOf(edgeTypes);
        if (provider == null) {
          eligible = false;
          break;
        }
        // One view for the whole clause: occurrences numbered in two views, built at different times, need not agree
        // on how many parallel relationships a pair has
        if (!clauseProviders.isEmpty() && clauseProviders.values().iterator().next() != provider) {
          eligible = false;
          break;
        }
        clauseProviders.put(rel, provider);
      }
      if (eligible)
        result.putAll(clauseProviders);
    }
    return result;
  }

  /**
   * Returns the relationships that must store their edge in the row so subsequent
   * same-clause hops can enforce Cypher relationship uniqueness. A hop is included
   * when another hop in the same MATCH clause shares an edge type or either is untyped, unless the labels of their ends
   * tell the two apart. They prove nothing where the statement writes before the plan runs (as for a view, see
   * {@link #forSegment}): it may create the first node that has both labels.
   */
  private Set<LogicalRelationship> computeNeedsEdgeTracking(final LogicalPlan logicalPlan) {
    final List<LogicalRelationship> orderedRels = logicalPlan.getRelationships();
    if (orderedRels.size() <= 1)
      return Collections.emptySet();

    final Map<Integer, List<LogicalRelationship>> byClause = new HashMap<>();
    for (final LogicalRelationship rel : orderedRels)
      byClause.computeIfAbsent(rel.getClauseIndex(), k -> new ArrayList<>()).add(rel);

    final Set<LogicalRelationship> needs = new HashSet<>();
    for (final List<LogicalRelationship> clauseRels : byClause.values()) {
      for (int left = 0; left < clauseRels.size(); left++)
        for (int right = left + 1; right < clauseRels.size(); right++)
          if (relationshipTypesMayOverlap(clauseRels.get(left), clauseRels.get(right))
              && !(readsViews && endsAreDisjoint(logicalPlan, clauseRels.get(left), clauseRels.get(right)))) {
            needs.add(clauseRels.get(left));
            needs.add(clauseRels.get(right));
          }
    }
    return needs;
  }

  /**
   * Whether the labels of their ends prove that two hops never walk the same relationship: it has one start and one end, so the
   * starts, or the ends, being of types no vertex shares is enough. The proof the step-based plan makes (#15731): a hop that
   * needs no tracking follows the neighbours of a vertex without an object per relationship. Nothing is known of the start of an
   * undirected hop, nor of the relationships in the middle of a variable-length one.
   */
  private boolean endsAreDisjoint(final LogicalPlan logicalPlan, final LogicalRelationship left, final LogicalRelationship right) {
    if (left.isVariableLength() || right.isVariableLength() || left.getDirection() == Direction.BOTH
        || right.getDirection() == Direction.BOTH)
      return false;
    final boolean leftOut = left.getDirection() == Direction.OUT;
    final boolean rightOut = right.getDirection() == Direction.OUT;
    return labelsAreDisjoint(logicalPlan, leftOut ? left.getSourceVariable() : left.getTargetVariable(),
        rightOut ? right.getSourceVariable() : right.getTargetVariable())
        || labelsAreDisjoint(logicalPlan, leftOut ? left.getTargetVariable() : left.getSourceVariable(),
        rightOut ? right.getTargetVariable() : right.getSourceVariable());
  }

  private boolean labelsAreDisjoint(final LogicalPlan logicalPlan, final String variable1, final String variable2) {
    final LogicalNode node1 = logicalPlan.getPatternNode(variable1);
    final LogicalNode node2 = logicalPlan.getPatternNode(variable2);
    return node1 != null && node2 != null && Labels.areDisjoint(database.getSchema(), node1.getLabels(), node1.isLabelDisjunction(),
        node2.getLabels(), node2.isLabelDisjunction());
  }

  /** Edge subtypes overlap their supertypes just as exact type names do (issue #6310). */
  private boolean relationshipTypesMayOverlap(final LogicalRelationship left,
      final LogicalRelationship right) {
    if (left.getTypes().isEmpty() || right.getTypes().isEmpty())
      return true;

    for (final String leftName : left.getTypes())
      for (final String rightName : right.getTypes())
        if (edgeTypesMayOverlap(database.getSchema(), leftName, rightName))
          return true;
    return false;
  }

  /**
   * Whether one edge can match both relationship types: the names are equal, one type is a sub-type of the other, because a
   * pattern on a type matches its sub-types' edges too (issues #6310, #8426), or a third type extends both (issue #15768). No edge
   * matches a type the schema does not have. Shared with the count push-down, which must not call {@code [:K]} and {@code [:KC]}
   * disjoint on the strength of their names.
   */
  public static boolean edgeTypesMayOverlap(final Schema schema, final String leftName, final String rightName) {
    if (leftName.equals(rightName))
      return true;
    return schema.existsType(leftName) && schema.existsType(rightName) && !Labels.areTypesDisjoint(schema, leftName, rightName);
  }

  /** Partitions relationship patterns into deterministic node-connected components. */
  private List<RelationshipComponent> relationshipComponents(final List<LogicalRelationship> relationships) {
    final LinkedHashSet<LogicalRelationship> remaining = new LinkedHashSet<>(relationships);
    final List<RelationshipComponent> components = new ArrayList<>();

    while (!remaining.isEmpty()) {
      final LogicalRelationship seed = remaining.iterator().next();
      remaining.remove(seed);
      final List<LogicalRelationship> componentRelationships = new ArrayList<>();
      final Set<String> variables = new LinkedHashSet<>();
      componentRelationships.add(seed);
      variables.add(seed.getSourceVariable());
      variables.add(seed.getTargetVariable());

      boolean grew;
      do {
        grew = false;
        final var iterator = remaining.iterator();
        while (iterator.hasNext()) {
          final LogicalRelationship candidate = iterator.next();
          if (!variables.contains(candidate.getSourceVariable())
              && !variables.contains(candidate.getTargetVariable()))
            continue;
          iterator.remove();
          componentRelationships.add(candidate);
          variables.add(candidate.getSourceVariable());
          variables.add(candidate.getTargetVariable());
          grew = true;
        }
      } while (grew);

      components.add(new RelationshipComponent(componentRelationships, variables));
    }
    return components;
  }

  private record RelationshipComponent(List<LogicalRelationship> relationships, Set<String> variables) {
  }

  /**
   * @param postponed           the conditions of quantified groups that read a name the chain does not bind
   * @param dependsOnTheStart   whether a group is walked in a way another start of the chain could spare: with a condition it is
   *                            not pruned by, or from every node its other end can be
   */
  private record ExpansionPlan(PhysicalOperator root, Map<Integer, Set<String>> relationshipVariablesByClause,
                               List<PostponedCondition> postponed, boolean dependsOnTheStart) {
  }

  /** The conditions of a quantified group its walk could not judge, and the names they wait for (#15593). */
  private record PostponedCondition(BooleanExpression condition, Set<String> names) {
  }

  /**
   * Builds a logical plan from the Cypher AST.
   *
   * @return logical plan
   */
  private LogicalPlan buildLogicalPlan(final KnownLabels knownLabels) {
    // Extract nodes, relationships, filters, and returns from AST
    final Set<String> unreadPaths = unreadPaths();
    return segment == null ? LogicalPlan.fromAST(statement, unreadPaths, knownLabels) :
        LogicalPlan.fromMatches(statement, segment.matches(), segment.firstClause(), unreadPaths, knownLabels,
            segment.boundNames());
  }

  /**
   * The named paths of the planned clauses that nothing reads (#15593): their patterns are planned as if they had no name, so that they
   * keep the plans that hold no relationship, such as those over a view. None in a statement that writes, and never the path of an
   * {@code ACYCLIC} pattern, which is checked whole.
   */
  private Set<String> unreadPaths() {
    Set<String> unread = null;
    Set<String> read = null;
    if (statement.isReadOnly())
      for (final MatchClause match : matches())
        if (match.hasPathPatterns())
          for (final PathPattern path : match.getPathPatterns()) {
            if (!path.hasPathVariable() || path.needsAcyclicPathCheck())
              continue;
            if (read == null)
              read = collectDownstreamVariables();
            final String variable = path.getPathVariable();
            if (read.contains(variable) || CypherVariableUsage.isEdgeVariableReferenced(statement, variable))
              continue;
            if (unread == null)
              unread = new HashSet<>();
            unread.add(variable);
          }
    return unread != null ? unread : Set.of();
  }

  /**
   * Extracts type names from the logical plan for statistics collection.
   *
   * @param plan the logical plan
   *
   * @return list of type names
   */
  private List<String> extractTypeNames(final LogicalPlan plan) {
    final List<String> typeNames = new ArrayList<>();

    // Collect vertex type names. A label disjunction (n:A|B) needs every alternative collected, not just the
    // first: IndexSelectionRule's disjunction-seek path (issue #6397) asks the statistics provider for each
    // alternative's own indexes, and an alternative never collected here reads back as "no index" regardless
    // of what the schema actually has. The same holds for an anonymous node, which is anchored, sought and joined like
    // a named one: every pattern node is collected, not only the named ones.
    for (final LogicalNode node : plan.getPatternNodes().values()) {
      if (node.isLabelDisjunction() || node.getLabels().size() > 1) {
        typeNames.addAll(node.getLabels());
        continue;
      }
      final String label = node.getFirstLabel();
      if (label != null) {
        typeNames.add(label);
      }
    }

    // Collect edge type names
    plan.getRelationships().forEach(rel -> {
      if (rel.getTypes() != null) {
        typeNames.addAll(rel.getTypes());
      }
    });

    return typeNames;
  }

  /**
   * A relationship the plan can start from by its type's index (issue #11481) or by a scan of its types (issue #11874), the operator
   * doing it and the anchor it stands for.
   */
  private record EdgeSeedPlan(LogicalRelationship relationship, RelationshipAnchor operator, AnchorSelection anchor,
      String relationshipVariable, boolean uniqueKeys) {
  }

  /**
   * Whether a component starts from a node, whatever the estimates say of a start from the relationship that only a property map
   * offers (#15593). What a range or another condition keeps of a node is a guess, and a wrong one reads all the relationships
   * of a key, or of a type, for the few that leave the nodes kept. So a map in a longer pattern starts it only when nothing narrows
   * the node the plan would start from, and no {@code LIMIT} stops the walk early. A path of one hop starts from an index of its
   * relationship either way. A seek of unique keys reads one relationship per key, and is left to the estimates.
   */
  private boolean keepsTheNodeStart(final LogicalPlan logicalPlan, final EdgeSeedPlan seed, final String nodeAnchor) {
    if (seed.uniqueKeys() || seededProperties(seed.relationship()) == null)
      return false;
    if (logicalPlan.isAPathOfItsOwn(seed.relationship()))
      return seed.operator() instanceof EdgeTypeScan && isNarrowed(logicalPlan, seed.relationship().getSourceVariable());
    return isNarrowed(logicalPlan, nodeAnchor) || stopsAtALimit();
  }

  /** Whether a conjunct of the {@code WHERE} clauses, which hold the property maps of the nodes too, reads only this node. */
  private static boolean isNarrowed(final LogicalPlan logicalPlan, final String variable) {
    for (final BooleanExpression condition : whereConditions(logicalPlan))
      if (WhereClause.extractForVariables(condition, Set.of(variable)) != null)
        return true;
    return false;
  }

  /** Whether the statement returns the first rows the pattern gives, up to a LIMIT. */
  private boolean stopsAtALimit() {
    final ReturnClause returnClause = statement.getReturnClause();
    return segment == null && returnClause != null && statement.getLimit() != null && statement.getOrderByClause() == null
        && !returnClause.hasAggregations() && !returnClause.isDistinct();
  }

  /** A name for an anonymous relationship that no query can write and no other segment of the statement makes up. */
  private String anonymousEdge(final Object id) {
    return segment == null ? "  anon_e_" + id : "  anon_e_" + segment.firstClause() + "_" + id;
  }

  /**
   * The name a plan that starts from a relationship binds it to: its own, or for an anonymous one a name no query can write, when a
   * later hop of its clause must not use the relationship again, and null when none could (#15593).
   */
  private String seededVariable(final LogicalRelationship rel, final Set<LogicalRelationship> needsEdgeTracking) {
    if (rel.getVariable() != null && !rel.getVariable().isEmpty())
      return rel.getVariable();
    return needsEdgeTracking.contains(rel) ? anonymousEdge("seed") : null;
  }

  /** The property map of a hop whose plan starts from the relationship, which that start tests itself; null for none (#15593). */
  private static Map<String, Object> seededProperties(final LogicalRelationship rel) {
    return rel.getPattern() != null && rel.getPattern().hasProperties() ? rel.getPattern().getProperties() : null;
  }

  /**
   * The cheapest relationship of a component its type's index can answer, or null (issue #11481): a fixed-length relationship, named
   * or with a property map (#15593), directed or not (an undirected one is bound in both orders of its endpoints, issue #13268), whose
   * key, or a leading prefix of it, the property map or the {@code WHERE} clause pins with row-independent equalities or
   * {@code IN}-lists, over every type it names (see {@link EdgeIndexSeedPlanner}). The seek binds both endpoints and checks their
   * labels; the whole {@code WHERE} clause still filters above it, inline node maps included, which the logical plan lowered into it.
   * A relationship no index answers can still start the plan from a scan of its types, see {@link #edgeTypeScanSeedFor} (issue
   * #11874).
   * <p>
   * Left out: a component holding a unidirectional type besides the seeded hop, whose reachability the anchor validation
   * reasons about from one node; and a relationship with a {@code WHERE} of its own, or a map whose values need a row. A seek of a
   * key prefix in a statement that writes a later column of the index reads its entries first (issue #15858).
   */
  private EdgeSeedPlan edgeIndexSeedFor(final LogicalPlan logicalPlan, final RelationshipComponent component,
      final Set<LogicalRelationship> needsEdgeTracking) {
    if (component.relationships().size() > 1 && mayWalkAUnidirectionalEdge(component.relationships()))
      return null;

    EdgeSeedPlan best = null;
    for (final LogicalRelationship rel : component.relationships()) {
      final String relVar = rel.getVariable();
      final boolean named = relVar != null && !relVar.isEmpty() && !relVar.startsWith("  ");
      final Map<String, Object> relProperties = seededProperties(rel);
      if (rel.isVariableLength() || (!named && relProperties == null))
        continue;
      // An undirected hop is sought by the index (issue #13268) or by id (issue #15225), both binding each edge in both orders of its
      // endpoints. So does the scan of the types, which is taken for one that has an unlabelled endpoint (#15730)
      final boolean undirected = rel.getDirection() == Direction.BOTH;
      if (rel.getDirection() != Direction.OUT && rel.getDirection() != Direction.IN && !undirected)
        continue;
      final RelationshipPattern pattern = rel.getPattern();
      if (pattern != null && (pattern instanceof QuantifiedPathPattern || pattern.hasWhereExpression()))
        continue;
      // The start is the first operator of the plan: there is no row to resolve a value of the map against
      if (!EdgeIndexSeedPlanner.isRowIndependent(relProperties))
        continue;

      // A relationship the WHERE clause pins by id is fetched by RID with its endpoints (issue #12134). It is costed against the index
      // of the relationship's type below rather than taken outright: a list of ids can name more edges than a unique key finds
      final EdgeSeedPlan byId = named ? edgeIdSeedFor(logicalPlan, rel) : null;
      if (byId != null && (best == null || byId.operator().getEstimatedCost() < best.operator().getEstimatedCost()))
        best = byId;
      if (!rel.hasTypes())
        continue;

      final Map<String, Object> predicates = new LinkedHashMap<>();
      final Map<String, List<EdgeIndexSeedPlanner.RangeBoundExpr>> rangePredicates = new LinkedHashMap<>();
      if (named)
        for (final WhereClause where : logicalPlan.getWhereFilters()) {
          EdgeIndexSeedPlanner.collectWherePredicates(relVar, where.getConditionExpression(), predicates);
          EdgeIndexSeedPlanner.collectWhereRangePredicates(relVar, where.getConditionExpression(), rangePredicates);
        }
      EdgeIndexSeedPlanner.collectInlinePredicates(relProperties, predicates);
      final List<EdgeIndexSeedPlanner.TypeSeek> seeks = EdgeIndexSeedPlanner.planSeeks(database.getSchema(), rel.getTypes(),
          predicates, rangePredicates, statisticsProvider);
      if (seeks == null) {
        // No index answers the predicates: a scan of the types does when the property map or the WHERE clause requires a property of
        // the relationship, or when the statement only aggregates properties of it
        final EdgeSeedPlan scan = undirected && !hasUnlabelledEndpoint(logicalPlan, rel) ? null :
            edgeTypeScanSeedFor(logicalPlan, rel, needsEdgeTracking);
        if (scan != null && (best == null || scan.operator().getEstimatedCost() < best.operator().getEstimatedCost()))
          best = scan;
        continue;
      }

      long keys = 0;
      boolean uniqueKeys = true;
      boolean range = false;
      boolean onlyRanges = true;
      for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks) {
        keys += seek.keyCount();
        uniqueKeys &= seek.exact();
        range |= seek.isRange();
        onlyRanges &= seek.isRange();
      }

      // An undirected hop answers each edge in both orders of its endpoints
      final long rows = EdgeIndexSeedPlanner.estimateRows(seeks, statisticsProvider) * (undirected ? 2 : 1);
      // Each key is an index lookup; each edge found is read with its two endpoints, the work of an expansion step
      final double cost = keys * CostModel.INDEX_SEEK_COST
          + rows * (CostModel.INDEX_LOOKUP_COST_PER_ROW + CostModel.EXPAND_COST_PER_ROW);

      final LogicalNode source = logicalPlan.getPatternNode(rel.getSourceVariable());
      final LogicalNode target = logicalPlan.getPatternNode(rel.getTargetVariable());
      // A range can hold most of its type: it is left out where the scan of the type is, for the walk from a narrowed source (#15654)
      if (range && source != null && source.getLabels().isEmpty() && isNarrowed(logicalPlan, rel.getSourceVariable()))
        continue;
      final String seededVariable = seededVariable(rel, needsEdgeTracking);
      final EdgeIndexSeek operator = new EdgeIndexSeek(seeks, relProperties, rel.getDirection(), rel.getSourceVariable(), seededVariable,
          rel.getTargetVariable(),
          source != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(source.getLabels(), source.isLabelDisjunction()) :
              EdgeIndexSeedPlanner.EndpointFilter.NONE,
          target != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(target.getLabels(), target.isLabelDisjunction()) :
              EdgeIndexSeedPlanner.EndpointFilter.NONE,
          database.getSchema(), cost, rows);
      if (range) {
        final List<BooleanExpression> conjuncts = new ArrayList<>();
        for (final WhereClause where : logicalPlan.getWhereFilters())
          conjuncts.addAll(EdgeTypeScanPlanner.relationshipOnlyConjuncts(relVar, where.getConditionExpression()));
        // The order of the keys is kept where it can show, as it is for a range of a node index
        final List<String> scanTypes = onlyRanges && segment == null && statement.isReadOnly() && rowOrderIsInvisible(statement) ?
            EdgeTypeScanPlanner.scanTypes(database.getSchema(), rel.getTypes()) : null;
        operator.decideConjuncts(conjuncts, scanTypes == null ? null : new MatchEdgeByTypeScanStep.Pattern(scanTypes, rel.getDirection(),
            rel.getSourceVariable(), seededVariable, rel.getTargetVariable(), operator.getSourceFilter(), operator.getTargetFilter()));
      }
      if (best == null || cost < best.operator().getEstimatedCost())
        best = new EdgeSeedPlan(rel, operator, new AnchorSelection(rel.getSourceVariable(), source, cost, rows), seededVariable,
            uniqueKeys);
    }
    return best;
  }

  /**
   * The seek by id of a relationship the {@code WHERE} clause pins with {@code elementId(r)} or {@code id(r)} (issue #12134), or
   * null: not when one of its types (any type, for an untyped relationship) holds lightweight edges, which no RID fetches.
   */
  private EdgeSeedPlan edgeIdSeedFor(final LogicalPlan logicalPlan, final LogicalRelationship rel) {
    InListValues ids = null;
    for (final WhereClause where : logicalPlan.getWhereFilters()) {
      ids = IdSeekValues.find(where.getConditionExpression(), rel.getVariable());
      if (ids != null)
        break;
    }
    if (ids == null || !IdSeekValues.relationshipsHaveRecords(database.getSchema(), rel.getTypes()))
      return null;

    // A list parameter is costed as a handful of ids; each is a record read with its two endpoints, and an undirected hop answers it
    // in both orders of its endpoints
    final long edges = ids.getValues().size() == 1 && ids.isWholeList(ids.getValues().getFirst()) ? 10 : ids.getValues().size();
    final long rows = edges * (rel.getDirection() == Direction.BOTH ? 2 : 1);
    final double cost = edges * CostModel.INDEX_LOOKUP_COST_PER_ROW + rows * CostModel.EXPAND_COST_PER_ROW;
    final LogicalNode source = logicalPlan.getPatternNode(rel.getSourceVariable());
    final LogicalNode target = logicalPlan.getPatternNode(rel.getTargetVariable());
    final EdgeIndexSeek operator = EdgeIndexSeek.byIds(ids, seededProperties(rel), rel.getTypes(), rel.getDirection(), rel.getSourceVariable(),
        rel.getVariable(), rel.getTargetVariable(),
        source != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(source.getLabels(), source.isLabelDisjunction()) :
            EdgeIndexSeedPlanner.EndpointFilter.NONE,
        target != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(target.getLabels(), target.isLabelDisjunction()) :
            EdgeIndexSeedPlanner.EndpointFilter.NONE,
        database.getSchema(), cost, rows);
    return new EdgeSeedPlan(rel, operator, new AnchorSelection(rel.getSourceVariable(), source, cost, rows), rel.getVariable(), true);
  }

  /**
   * The scan of the types of a relationship as the start of its component (issue #11874), when no index answers its predicates but
   * its property map or the {@code WHERE} clause requires a property of it, which no light edge has, or the statement only aggregates
   * properties of it with aggregates that skip the null of a light edge (see {@link EdgeTypeScanPlanner}): the scan reads every edge of the types,
   * where a node anchor reads its vertices and expands their edges. The conjuncts that read only the relationship are checked on
   * each edge before its endpoints are loaded, and the rest of the {@code WHERE} clause filters above. Left out in a statement that
   * writes, which could meet in the buckets the edges its own writes add behind the scan, and for a source with no label that the
   * {@code WHERE} clause or an inline map narrows: the walk from it reads only the edges of the vertices that pass, the rule of the
   * step-based plan too ({@code MatchStepBuilder.isTypeScannableEndpoint}).
   */
  private EdgeSeedPlan edgeTypeScanSeedFor(final LogicalPlan logicalPlan, final LogicalRelationship rel,
      final Set<LogicalRelationship> needsEdgeTracking) {
    if (!statement.isReadOnly())
      return null;
    final LogicalNode source = logicalPlan.getPatternNode(rel.getSourceVariable());
    if (source != null && source.getLabels().isEmpty() && isNarrowed(logicalPlan, rel.getSourceVariable()))
      return null;

    final String relVar = rel.getVariable();
    final Map<String, Object> relProperties = seededProperties(rel);
    boolean filtered = relProperties != null;
    final List<BooleanExpression> relationshipConjuncts = new ArrayList<>();
    if (relVar != null && !relVar.isEmpty())
      for (final WhereClause where : logicalPlan.getWhereFilters()) {
        filtered |= EdgeTypeScanPlanner.requiresAPropertyOf(relVar, where.getConditionExpression());
        relationshipConjuncts.addAll(EdgeTypeScanPlanner.relationshipOnlyConjuncts(relVar, where.getConditionExpression()));
      }
    if (!filtered && (segment != null || !EdgeTypeScanPlanner.onlyAggregatesAPropertyOf(relVar, statement)))
      return null;
    final List<String> edgeTypes = EdgeTypeScanPlanner.scanTypes(database.getSchema(), rel.getTypes());
    if (edgeTypes == null || edgeTypes.isEmpty())
      return null;

    long edgeCount = 0;
    for (final String edgeType : edgeTypes)
      edgeCount += statisticsProvider.getCardinality(edgeType);
    // Every edge of the types is a row but for the predicates the scan decides: one that reads another variable too (r.k = a.x) is
    // evaluated above it, after the endpoints are loaded and maybe after more hops (issue #16409)
    boolean decides = relProperties != null;
    for (int i = 0; i < relationshipConjuncts.size() && !decides; i++)
      decides = WhereClause.extractForVariables(relationshipConjuncts.get(i), Set.of(relVar)) != null;
    final long kept = decides ?
        Math.max(1L, (long) (edgeCount * CostModel.SELECTIVITY_EQUALITY)) :
        Math.max(1L, edgeCount);
    // An undirected hop answers each edge in both orders of its endpoints
    final long rows = kept * (rel.getDirection() == Direction.BOTH ? 2 : 1);
    // Every edge of the types is read; each one kept is read with its two endpoints, the work of an expansion step. The read of an edge
    // is not charged on its own when all of them are kept: the walk reads each of them for its property too, and its estimate leaves
    // that out. Charged to the scan alone, it gave way to the slower walk from every vertex (issue #16409)
    final double cost = (decides ? edgeCount * CostModel.SCAN_COST_PER_ROW : 0) + rows * CostModel.EXPAND_COST_PER_ROW;

    final LogicalNode target = logicalPlan.getPatternNode(rel.getTargetVariable());
    final String seededVariable = seededVariable(rel, needsEdgeTracking);
    final MatchEdgeByTypeScanStep.Pattern pattern = new MatchEdgeByTypeScanStep.Pattern(edgeTypes, rel.getDirection(),
        rel.getSourceVariable(), seededVariable, rel.getTargetVariable(),
        source != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(source.getLabels(), source.isLabelDisjunction()) :
            EdgeIndexSeedPlanner.EndpointFilter.NONE,
        target != null ? EdgeIndexSeedPlanner.EndpointFilter.ofLabels(target.getLabels(), target.isLabelDisjunction()) :
            EdgeIndexSeedPlanner.EndpointFilter.NONE);
    final EdgeTypeScan operator = new EdgeTypeScan(pattern, relProperties, relationshipConjuncts, cost, rows);
    return new EdgeSeedPlan(rel, operator, new AnchorSelection(rel.getSourceVariable(), source, cost, rows), seededVariable, false);
  }

  private static boolean hasUnlabelledEndpoint(final LogicalPlan logicalPlan, final LogicalRelationship rel) {
    return isUnlabelled(logicalPlan, rel.getSourceVariable()) || isUnlabelled(logicalPlan, rel.getTargetVariable());
  }

  private static boolean isUnlabelled(final LogicalPlan logicalPlan, final String variable) {
    final LogicalNode node = logicalPlan.getPatternNode(variable);
    return node == null || node.getLabels().isEmpty();
  }

  /**
   * Validates the selected anchor against UNIDIRECTIONAL edge constraints (issue #5306).
   * <p>
   * Unidirectional edges do not store incoming links on the target vertex, so a hop can only be
   * traversed from source to target. A cost-based anchor may therefore sit somewhere that cannot
   * reach every other pattern node following edge directions - the expansion then silently yields
   * zero rows. The previous guard only re-anchored a single hop, which is insufficient for a chain
   * like {@code (q)-[:R1]->(a)-[:R2]->(u)} where the only valid anchor is the head {@code q}.
   * <p>
   * Here we require the anchor to reach ALL pattern nodes over the direction-constrained pattern
   * graph. If the selected anchor cannot, we re-select the lowest-cost anchor among the nodes that
   * can. If none qualifies (disconnected / cyclic unidirectional pattern), the original anchor is
   * kept so the planner behaves as before rather than throwing.
   * <p>
   * A scan of every vertex replaces no index seek, and no scan when the schema has no unidirectional type for an untyped hop to
   * select (#15730): the expansion looks up the incoming side no vertex stores (issue #8625).
   */
  private AnchorSelection validateAnchorForUnidirectionalEdges(final AnchorSelection anchor,
      final LogicalPlan logicalPlan, final List<LogicalRelationship> relationships,
      final Set<String> componentVariables) {
    // Fast path: without any unidirectional edge, every hop is reversible and any anchor is valid.
    if (!hasUnidirectionalEdge(relationships))
      return anchor;

    final Set<String> elsewhere = nodesOfLinkedDatabases(logicalPlan, relationships, componentVariables);
    if (!elsewhere.contains(anchor.getVariable()) && anchorReachesAllNodes(anchor.getVariable(), relationships, componentVariables, Set.of()))
      return anchor;

    AnchorSelection best = null;
    double lowestCost = Double.MAX_VALUE;
    for (final String variable : componentVariables) {
      final LogicalNode node = logicalPlan.getPatternNode(variable);
      if (node == null || elsewhere.contains(variable) || !anchorReachesAllNodes(variable, relationships, componentVariables, Set.of()))
        continue;
      final AnchorSelection candidate = anchorSelector.evaluateNodeDirect(node, logicalPlan);
      if (node.getLabels().isEmpty() && !AnchorSelector.isBoundedByAnIndex(candidate)
          && (AnchorSelector.isBoundedByAnIndex(anchor) || !mayWalkAUnidirectionalEdge(relationships)))
        continue;
      final double cost = anchorSelector.costAsAnchor(candidate);
      if (cost < lowestCost) {
        lowestCost = cost;
        best = candidate;
      }
    }
    if (best != null || elsewhere.isEmpty())
      return best != null ? best : anchor;
    // NO NODE IS KNOWN TO REACH THE OTHERS, BUT SOME HAVE NO VERTEX HERE OR LEAVE OUT THE EDGES INTO A LINKED DATABASE
    final List<String> starts = nodesNextToLinkedDatabases(relationships, componentVariables, elsewhere);
    if (starts.contains(anchor.getVariable()))
      return anchor;
    for (final String variable : starts) {
      final LogicalNode node = logicalPlan.getPatternNode(variable);
      if (node == null)
        continue;
      final AnchorSelection candidate = anchorSelector.evaluateNodeDirect(node, logicalPlan);
      final double cost = anchorSelector.costAsAnchor(candidate);
      if (cost < lowestCost) {
        lowestCost = cost;
        best = candidate;
      }
    }
    return best != null ? best : anchor;
  }

  /**
   * Returns true if any relationship in the pattern uses a unidirectional (non-bidirectional) edge type.
   */
  private boolean hasUnidirectionalEdge(final List<LogicalRelationship> relationships) {
    final var schema = database.getSchema();
    if (DatabaseLinks.hasLinks(schema))
      // A hop can end in a linked database, which holds no trace of it, and go on there over a type this schema does not have
      return true;
    for (final LogicalRelationship rel : relationships) {
      // An untyped hop may select a unidirectional edge, so reverse traversal cannot be proven safe.
      if (rel.getTypes().isEmpty())
        return true;
      for (final String edgeTypeName : rel.getTypes())
        if (schema.getTypeOrNull(edgeTypeName) instanceof EdgeType et && !et.isBidirectional())
          return true;
    }
    return false;
  }

  /** {@link #hasUnidirectionalEdge}, where an untyped hop counts only when the schema has a unidirectional type. */
  private boolean mayWalkAUnidirectionalEdge(final List<LogicalRelationship> relationships) {
    boolean untyped = false;
    final List<LogicalRelationship> typed = new ArrayList<>(relationships.size());
    for (final LogicalRelationship rel : relationships)
      if (rel.getTypes().isEmpty())
        untyped = true;
      else
        typed.add(rel);
    if (hasUnidirectionalEdge(typed))
      return true;
    if (untyped)
      for (final DocumentType type : database.getSchema().getTypes())
        if (type instanceof EdgeType edgeType && !edgeType.isBidirectional())
          return true;
    return false;
  }

  /**
   * The nodes a pattern over a database with links (issue #15819) cannot start from, because their vertices are in a linked database: a scan
   * of this one would answer nothing (see {@link LinkedPatterns}). Empty when that leaves no node to start from.
   * <p>
   * An unlabelled end of a quantified group is not taken for one by the label of the other end, unless the relationships are elsewhere: a
   * later repetition can go into the linked database, which keeps no trace of it, so the walk from the other end can find nothing (#15593).
   */
  private Set<String> nodesOfLinkedDatabases(final LogicalPlan logicalPlan, final List<LogicalRelationship> relationships,
      final Set<String> componentVariables) {
    if (!DatabaseLinks.hasLinks(database.getSchema()))
      return Set.of();
    final Set<String> result = new HashSet<>();
    for (final LogicalRelationship rel : relationships) {
      final List<String> source = labelsOf(logicalPlan, rel.getSourceVariable());
      final List<String> target = labelsOf(logicalPlan, rel.getTargetVariable());
      final boolean byTheOtherEnd = !rel.isGroup() || LinkedPatterns.areStoredElsewhere(database.getSchema(), rel.getTypes());
      if ((byTheOtherEnd || !source.isEmpty())
          && LinkedPatterns.isElsewhere(database.getSchema(), source, rel.getTypes(), rel.getDirection(), target))
        result.add(rel.getSourceVariable());
      if ((byTheOtherEnd || !target.isEmpty())
          && LinkedPatterns.isElsewhere(database.getSchema(), target, rel.getTypes(), rel.getDirection().reverse(), source))
        result.add(rel.getTargetVariable());
    }
    for (final WhereClause where : logicalPlan.getWhereFilters())
      result.removeIf(variable -> LinkedPatterns.isPinnedById(where.getConditionExpression(), variable));
    return result.containsAll(componentVariables) ? Set.of() : result;
  }

  /**
   * The nodes a part of the pattern can be entered by: all of them, but in a database with links (issue #15819) the ones that have vertices
   * here and, among these, the ones that reach the others.
   */
  private List<String> nodesToStartFrom(final LogicalPlan logicalPlan, final PatternPart part) {
    if (part.nodes().size() == 1 || !DatabaseLinks.hasLinks(database.getSchema()))
      return part.nodes();
    final Set<String> variables = new LinkedHashSet<>(part.nodes());
    final List<String> here = new ArrayList<>(part.nodes());
    final Set<String> elsewhere = nodesOfLinkedDatabases(logicalPlan, part.relationships(), variables);
    here.removeAll(elsewhere);
    final List<String> reaching = new ArrayList<>(here);
    reaching.removeIf(node -> !anchorReachesAllNodes(node, part.relationships(), variables, Set.of()));
    if (!reaching.isEmpty())
      return reaching;
    return elsewhere.isEmpty() ? here : nodesNextToLinkedDatabases(part.relationships(), variables, elsewhere);
  }

  /**
   * The nodes to start from when none is known to reach all the others and some are in a linked database: the neighbours of those, which know
   * the edges a linked database has into them, and the ones that reach the others over such edges and over the ones that leave from here. The
   * rest would be walked to over an edge that can end in a linked database, which leaves no trace there. All the nodes that are here when
   * there is none of them.
   */
  private List<String> nodesNextToLinkedDatabases(final List<LogicalRelationship> relationships, final Set<String> componentVariables,
      final Set<String> elsewhere) {
    final Set<String> neighbours = new HashSet<>();
    for (final LogicalRelationship rel : relationships) {
      if (elsewhere.contains(rel.getSourceVariable()))
        neighbours.add(rel.getTargetVariable());
      if (elsewhere.contains(rel.getTargetVariable()))
        neighbours.add(rel.getSourceVariable());
    }
    final List<String> here = new ArrayList<>(componentVariables);
    here.removeAll(elsewhere);
    final List<String> result = new ArrayList<>(here);
    result.removeIf(node -> !neighbours.contains(node) && !anchorReachesAllNodes(node, relationships, componentVariables, elsewhere));
    return result.isEmpty() ? here : result;
  }

  private static List<String> labelsOf(final LogicalPlan logicalPlan, final String variable) {
    final LogicalNode node = logicalPlan.getPatternNode(variable);
    return node == null ? List.of() : node.getLabels();
  }

  /**
   * Breadth-first reachability from {@code anchorVar} over the pattern graph, honoring edge
   * direction for unidirectional edges (source→target only) and allowing both directions for
   * bidirectional ones. Returns true when every pattern node is reachable.
   *
   * @param linkedNodes nodes in a linked database (issue #15819), which are reached over the edges they have into this one
   */
  private boolean anchorReachesAllNodes(final String anchorVar, final List<LogicalRelationship> relationships,
      final Set<String> componentVariables, final Set<String> linkedNodes) {
    final var schema = database.getSchema();
    final boolean linked = DatabaseLinks.hasLinks(schema);
    final Set<String> visited = new HashSet<>();
    final ArrayDeque<String> queue = new ArrayDeque<>();
    visited.add(anchorVar);
    queue.add(anchorVar);

    while (!queue.isEmpty()) {
      final String current = queue.poll();
      for (final LogicalRelationship rel : relationships) {
        final String source = rel.getSourceVariable();
        final String target = rel.getTargetVariable();
        final Direction direction = rel.getDirection();

        // Without a declared type, the matched edge set may include a unidirectional type.
        boolean bidirectional = !rel.getTypes().isEmpty() && !linked || LinkedPatterns.areStoredElsewhere(schema, rel.getTypes());
        for (final String edgeTypeName : rel.getTypes())
          if (schema.getTypeOrNull(edgeTypeName) instanceof EdgeType et && !et.isBidirectional()) {
            bidirectional = false;
            break;
          }

        // Determine the always-traversable direction (the side that owns the OUT edge) and whether
        // the reverse hop is possible (only over bidirectional edges).
        final String forwardFrom;
        final String forwardTo;
        if (direction == Direction.IN) {
          forwardFrom = target;
          forwardTo = source;
        } else {
          // OUT and BOTH both store an OUT edge on the source side.
          forwardFrom = source;
          forwardTo = target;
        }

        final boolean reverseTraversable = bidirectional || linkedNodes.contains(forwardFrom);

        if (current.equals(forwardFrom) && visited.add(forwardTo))
          queue.add(forwardTo);
        if (reverseTraversable && current.equals(forwardTo) && visited.add(forwardFrom))
          queue.add(forwardFrom);
      }
    }

    return visited.containsAll(componentVariables);
  }

  /**
   * Creates the appropriate physical operator for the anchor node.
   *
   * @param anchor the selected anchor
   *
   * @return physical operator (NodeIndexSeek or NodeByLabelScan)
   */
  private PhysicalOperator createAnchorOperator(final AnchorSelection anchor) {
    final IndexSelectionRule indexRule = (IndexSelectionRule) rules.get(0);
    final PhysicalOperator operator = indexRule.createAnchorOperator(anchor);
    // A range is picked whatever share of the label it holds: let it give way to a label scan, or load in physical
    // order, where the order its rows come in cannot show in the output (issue #8333)
    if (operator instanceof NodeIndexRangeScan rangeScan)
      rangeScan.setAdaptive(segment == null && rowOrderIsInvisible(statement));
    else if (operator instanceof NodeIndexSeek seek)
      for (final NodeIndexRangeScan range : seek.getRangeAlternatives())
        range.setAdaptive(segment == null && rowOrderIsInvisible(statement));
    return operator;
  }

  /**
   * Whether the output cannot show the order the matched rows came in: an ORDER BY re-sorts them, or the RETURN
   * aggregates them with aggregations that ignore the order (not collect()), and a grouped RETURN has no LIMIT or SKIP
   * that an unsorted group order would decide. A statement that returns its rows as they come shows the index order,
   * which callers rely on; one with a WITH is left alone, whatever its shape, since a WITH can hand the rows on in
   * their order under a LIMIT. Shared by every rewrite that changes the order the MATCH produces its rows in.
   * <p>
   * An ORDER BY answered from the index order instead ({@link #orderByIndex}) turns the adaptive serving off again:
   * the plan leaves the sort out only for a scan that produces its rows in key order.
   */
  public static boolean rowOrderIsInvisible(final CypherStatement statement) {
    if (statement == null || statement.getReturnClause() == null)
      return false;
    final List<WithClause> withClauses = statement.getWithClauses();
    if (withClauses != null && !withClauses.isEmpty())
      return false;
    final ReturnClause returnClause = statement.getReturnClause();
    if (!returnClause.hasAggregations())
      return statement.getOrderByClause() != null;

    // Groups come out in the order they are first met: without an ORDER BY, a LIMIT or SKIP picks different ones
    if (returnClause.hasNonAggregations() && statement.getOrderByClause() == null
        && (statement.getLimit() != null || statement.getSkip() != null))
      return false;
    // collect() keeps the rows' order in its value, which no ORDER BY re-sorts
    for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
      if (item.getExpression().containsAggregation() && !onlyOrderInsensitiveAggregates(item.getExpression().getText()))
        return false;
    return true;
  }

  /** The aggregations whose value does not depend on the order their rows arrive in. */
  private static final Set<String> ORDER_INSENSITIVE_AGGREGATES = Set.of("count", "sum", "avg", "min", "max", "stdev",
      "stdevp", "percentilecont", "percentiledisc");
  private static final Pattern     FUNCTION_CALL                = Pattern.compile("([A-Za-z_][A-Za-z0-9_.]*)\\s*\\(");

  /**
   * Whether every aggregation an expression calls ignores the row order. A function the validator does not know - a
   * user or APOC function, which may aggregate - counts as order-sensitive, which only keeps the index order.
   */
  private static boolean onlyOrderInsensitiveAggregates(final String expressionText) {
    final Matcher matcher = FUNCTION_CALL.matcher(expressionText);
    while (matcher.find()) {
      final String name = matcher.group(1).toLowerCase(Locale.ROOT);
      if (ORDER_INSENSITIVE_AGGREGATES.contains(name))
        continue;
      if (FunctionValidator.getSignature(name) == null || FunctionValidator.isAggregationFunction(name))
        return false;
    }
    return true;
  }

  /**
   * Builds the expansion chain by ordering relationships and creating expand operators.
   * Uses JoinOrderRule for ordering and ExpandIntoRule for optimization.
   *
   * @param logicalPlan          the logical plan
   * @param relationships        relationships in this connected component
   * @param anchor               the selected anchor
   * @param anchorOperator       the anchor operator to build upon
   * @param needsEdgeTracking    relationships whose identity can collide in their MATCH clause
   * @param gavTracked           the colliding relationships walked through a view, with the view (#8394)
   * @param syntheticEdgeCounter plan-wide counter for anonymous tracking bindings
   * @param seeded               the start from the relationship the anchor already binds, with both its endpoints, when the anchor is an
   *                             {@link EdgeIndexSeek} (issue #11481); null for a node anchor. It is not in {@code relationships}
   * @param boundAtStart         the nodes the rows the chain starts from bind besides the anchor's own variable: the nodes of the
   *                             {@link InputRows} of a segment (#15769), and those an earlier chain or join of the segment bound
   *                             (#15778); null when the anchor binds its variable alone
   * @param namesAtStart         every name the rows the chain starts from hold, when {@code boundAtStart} is not all: an earlier chain or
   *                             join of the segment binds relationships too, which a condition of a quantified group may read; null
   *                             for no other
   * @param relationshipsBoundBefore the relationship variables, per MATCH clause, an earlier chain of the segment bound on the rows
   *                             this chain starts from, which a hop of the same clause must not bind again (#15778); null for none
   *
   * @return root operator and relationship bindings of the expansion chain
   */
  private ExpansionPlan buildExpansionChain(final LogicalPlan logicalPlan,
      final List<LogicalRelationship> relationships, final AnchorSelection anchor,
      final PhysicalOperator anchorOperator, final Set<LogicalRelationship> needsEdgeTracking,
      final Map<LogicalRelationship, GraphTraversalProvider> gavTracked, final int[] syntheticEdgeCounter,
      final EdgeSeedPlan seeded, final List<String> boundAtStart, final Set<String> namesAtStart,
      final Map<Integer, Set<String>> relationshipsBoundBefore) {
    // Get optimization rules
    final JoinOrderRule joinOrderRule = (JoinOrderRule) rules.get(3);
    final ExpandIntoRule expandIntoRule = (ExpandIntoRule) rules.get(2);

    // Determine which variables are bound
    final Set<String> boundVariables = expandIntoRule.determineBoundVariables(
        logicalPlan, anchor.getVariable());
    if (seeded != null) {
      boundVariables.add(seeded.relationship().getSourceVariable());
      boundVariables.add(seeded.relationship().getTargetVariable());
    }
    if (boundAtStart != null)
      boundVariables.addAll(boundAtStart);

    // Order relationships by estimated cardinality
    final List<LogicalRelationship> orderedRels =
        joinOrderRule.orderRelationships(
            relationships,
            anchor.getVariable(),
            boundVariables,
            logicalPlan
        );

    // Build operator chain. Track relationship variables added to the chain per
    // MATCH-clause index so each new hop can scope its uniqueness check to its own
    // clause - cross-clause edge reuse is valid Cypher and must not be blocked.
    PhysicalOperator currentOp = anchorOperator;
    // Every name the rows hold, for the conditions of a quantified group: the ones that read another wait for it (#15593)
    final Set<String> boundNames = new HashSet<>(boundVariables);
    if (segment != null)
      boundNames.addAll(segment.boundNames());
    if (namesAtStart != null)
      boundNames.addAll(namesAtStart);
    if (seeded != null)
      boundNames.addAll(seeded.relationship().getBoundNames());
    final List<PostponedCondition> postponed = new ArrayList<>(0);
    boolean dependsOnTheStart = false;
    final Map<Integer, Set<String>> relVarsPerClause = new HashMap<>();
    if (relationshipsBoundBefore != null)
      relationshipsBoundBefore.forEach((clause, variables) -> relVarsPerClause.put(clause, new HashSet<>(variables)));
    // A later hop of the same clause must not reuse the relationship the anchor bound
    if (seeded != null && needsEdgeTracking.contains(seeded.relationship()))
      relVarsPerClause.computeIfAbsent(seeded.relationship().getClauseIndex(), k -> new HashSet<>()).add(seeded.relationshipVariable());

    for (final LogicalRelationship rel : orderedRels) {
      if (rel.isGroup())
        currentOp = bindPathsReadBy(rel, logicalPlan, currentOp, boundNames);

      // A hop that can share its relationship with no other one has nothing to compare it with. A copy: the name of this hop is added to
      // the set below, and the row may hold the list it walks under that name already
      final Set<String> sameClausePreceding = needsEdgeTracking.contains(rel) ?
          Set.copyOf(relVarsPerClause.getOrDefault(rel.getClauseIndex(), Set.of())) : Set.of();

      // A relationship variable nobody reads is as good as anonymous: the hop can be walked
      // through the CSR adjacency view, which never materializes an edge object. The step-based
      // executor has always made that call; both branches below have to make the same one, or the
      // same query treats an unread variable as anonymous on one branch and as edge-carrying on the
      // other depending only on whether the hop happened to land on ExpandAll or ExpandInto (#5691).
      // readLater() counts every name as read once a clause writes: a segment of such a statement asks what the steps ask (#15799).
      // A named path is made of the relationships of its hops, whoever reads their names (#15593).
      final boolean edgeIsMaterialized = rel.getVariable() != null && !rel.getVariable().isEmpty()
          && (needsEdgeTracking.contains(rel) || logicalPlan.isHopOfANamedPath(rel) || logicalPlan.isReadByAFilter(rel)
              || (segment != null && statement.isReadOnly() && segment.readLater().contains(rel.getVariable()))
              || CypherVariableUsage.isEdgeVariableReferenced(statement, rel.getVariable()));

      final boolean anonymousTracked = (rel.getVariable() == null || rel.getVariable().isEmpty()) && needsEdgeTracking.contains(rel);
      SeekOrWalkExpand seekOrWalk = null;
      // Issue #11699: an endpoint pinned by an equality on every column of a UNIQUE index is one row at most. Seeking
      // it binds both ends, so the hop reads the edges joining the pair off the shorter edge list (ExpandInto) instead
      // of every edge of the bound end followed by a filter on the far one
      if (!rel.isVariableLength()) {
        final AnchorSelection farSeek = uniqueSeekOfFarEnd(logicalPlan, rel, boundVariables);
        if (farSeek != null && farSeek.getPropertyValue() instanceof InListValues farKeys) {
          // Issue #11715: keyed by an IN-list, the far end is one row per key, which is worth seeking only from a bound end
          // with more relationships than keys: the choice is made per row, at run time, where no plan-time count exists. The
          // seek gives the rows grouped by far end, the walk in the order of the edge list, so only a statement whose output
          // cannot show the order seeks; any other keeps the walk, rows and order alike
          if (segment == null && rowOrderIsInvisible(statement))
            seekOrWalk = createSeekOrWalkOperator(logicalPlan, rel, currentOp, farSeek, farKeys, boundVariables,
                sameClausePreceding, needsEdgeTracking.contains(rel), edgeIsMaterialized, gavTracked.get(rel),
                anonymousTracked ? anonymousEdge(syntheticEdgeCounter[0]++) : null);
        } else if (farSeek != null) {
          final PhysicalOperator seek = createAnchorOperator(farSeek);
          currentOp = new CartesianProduct(currentOp, seek, currentOp.getEstimatedCost() + seek.getEstimatedCost(),
              currentOp.getEstimatedCardinality());
          boundVariables.add(farSeek.getVariable());
        }
      }

      if (seekOrWalk != null) {
        currentOp = seekOrWalk;
        if (seekOrWalk.getEdgeTrackingVar() != null)
          relVarsPerClause.computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>()).add(seekOrWalk.getEdgeTrackingVar());
      } else if (rel.isGroup()) {
        boolean backwards = !boundVariables.contains(rel.getSourceVariable());
        final String otherEnd = backwards ? rel.getSourceVariable() : rel.getTargetVariable();
        if (!boundVariables.contains(otherEnd) && QuantifiedGroups.losesPruning(logicalPlan, rel, backwards, boundNames)
            && !DatabaseLinks.hasLinks(database.getSchema())) {
          // The other end is found on its own, and the walk goes from there to the one that is bound
          final PhysicalOperator start = createAnchorOperator(
              anchorSelector.evaluateNodeDirect(logicalPlan.getPatternNode(otherEnd), logicalPlan));
          final long rows = CostModel.saturatingCardinality(currentOp.getEstimatedCardinality(), start.getEstimatedCardinality());
          final CartesianProduct pairs = new CartesianProduct(currentOp, start,
              CostModel.saturatingAdd(currentOp.getEstimatedCost(), start.getEstimatedCost()), rows);
          pairs.setReexecuteRightPastBudget(segment != null);
          currentOp = pairs;
          boundVariables.add(otherEnd);
          boundNames.add(otherEnd);
          backwards = !backwards;
          dependsOnTheStart = true;
        }
        final QuantifiedPathConditions conditions = QuantifiedGroups.conditions(logicalPlan, rel, backwards, boundNames);
        final LogicalRelationship asWritten = logicalPlan.getWalkAsWritten(rel);
        if (asWritten != null && (conditions.unprunedConditions() == 0
            || !conditions.hasPostponed() && boundVariables.contains(otherEnd)))
          // All that the filter reads is on the rows: the plain walk tests it, and can do without the paths nothing reads
          currentOp = expandVariableLength(logicalPlan, asWritten,
              QuantifiedGroups.averageDegree(rel, conditions, costModel::estimateAverageDegree), currentOp, boundVariables,
              sameClausePreceding, needsEdgeTracking.contains(rel), relVarsPerClause, syntheticEdgeCounter);
        else {
          final QuantifiedPathWalk.Lists lists = listsOf(rel, conditions, needsEdgeTracking.contains(rel), syntheticEdgeCounter);
          currentOp = createQuantifiedExpandOperator(logicalPlan, rel, currentOp, backwards, conditions, lists, sameClausePreceding);
          dependsOnTheStart |= conditions.unprunedConditions() > 0;
          if (conditions.hasPostponed())
            postponed.add(new PostponedCondition(conditions.postponed(backwards, lists.nodes(), lists.relationships()),
                conditions.getNamesOfPostponed()));
          if (needsEdgeTracking.contains(rel))
            relVarsPerClause.computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>()).addAll(Arrays.asList(lists.relationships()));
        }
      } else if (rel.isVariableLength()) {
        currentOp = expandVariableLength(logicalPlan, rel, rel.hasTypes() ? costModel.estimateAverageDegree(rel.getFirstType()) :
            DEFAULT_AVG_DEGREE, currentOp, boundVariables, sameClausePreceding, needsEdgeTracking.contains(rel), relVarsPerClause,
            syntheticEdgeCounter);
      } else if (expandIntoRule.shouldUseExpandInto(rel, boundVariables)) {
        // Use ExpandInto for bounded patterns
        currentOp = createExpandIntoOperator(rel, currentOp, sameClausePreceding, needsEdgeTracking.contains(rel),
            edgeIsMaterialized, gavTracked.get(rel));

        // An anonymous hop still binds a relationship, and a later same-clause hop must not reuse it.
        // Must run before anything wraps currentOp.
        if ((rel.getVariable() == null || rel.getVariable().isEmpty())
            && needsEdgeTracking.contains(rel)) {
          final String synVar = anonymousEdge(syntheticEdgeCounter[0]++);
          if (currentOp instanceof ExpandInto expandInto)
            expandInto.setEdgeTrackingVar(synVar);
          else if (currentOp instanceof GAVExpandInto gavExpandInto)
            gavExpandInto.setEdgeTracking(synVar, Set.copyOf(sameClausePreceding));
          relVarsPerClause
              .computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>())
              .add(synVar);
        }
      } else {
        // Use ExpandAll for unbounded patterns
        currentOp = createExpandAllOperator(rel, currentOp, boundVariables, sameClausePreceding, edgeIsMaterialized,
            !needsEdgeTracking.contains(rel), gavTracked.get(rel));

        // Must run before addTargetLabelFilter wraps currentOp.
        if ((rel.getVariable() == null || rel.getVariable().isEmpty())
            && needsEdgeTracking.contains(rel)) {
          final String synVar = anonymousEdge(syntheticEdgeCounter[0]++);
          if (currentOp instanceof ExpandAll expand)
            expand.setEdgeTrackingVar(synVar);
          else if (currentOp instanceof GAVExpandAll gavExpand)
            gavExpand.setEdgeTracking(synVar, Set.copyOf(sameClausePreceding));
          relVarsPerClause
              .computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>())
              .add(synVar);
        }

        // Add label filter for target vertex if required
        currentOp = addTargetLabelFilter(logicalPlan, rel, currentOp);
      }

      // Update bound variables after expansion
      boundVariables.add(rel.getSourceVariable());
      boundVariables.add(rel.getTargetVariable());

      // Only relationships whose type domains can overlap need identity tracking. A named variable
      // may still be materialized because the query reads it, but type-disjoint hops do not belong
      // in the hot uniqueness checks within or across connected components.
      if (needsEdgeTracking.contains(rel) && rel.getVariable() != null && !rel.getVariable().isEmpty()) {
        relVarsPerClause
            .computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>())
            .add(rel.getVariable());
      }

      boundNames.add(rel.getSourceVariable());
      boundNames.add(rel.getTargetVariable());
      boundNames.addAll(rel.getBoundNames());
      addVariable(boundNames, rel.getPathVariable());
      for (final Iterator<PostponedCondition> iterator = postponed.iterator(); iterator.hasNext(); ) {
        final PostponedCondition condition = iterator.next();
        if (boundNames.containsAll(condition.names())) {
          currentOp = filter(currentOp, condition.condition());
          iterator.remove();
        }
      }
    }

    return new ExpansionPlan(currentOp, relVarsPerClause, postponed, dependsOnTheStart);
  }

  /**
   * The walk of a variable-length hop, with the test of the labels of the node it goes to.
   *
   * @param avgDegree how many relationships of a node one step of the walk is estimated to follow
   * @param isTracked whether another hop of its clause could walk a relationship of it again: they go on the row then, under a name of
   *                  their own when the hop has none, which is added to {@code relVarsPerClause}
   */
  private PhysicalOperator expandVariableLength(final LogicalPlan logicalPlan, final LogicalRelationship rel, final double avgDegree,
      final PhysicalOperator input, final Set<String> boundVariables, final Set<String> sameClausePreceding, final boolean isTracked,
      final Map<Integer, Set<String>> relVarsPerClause, final int[] syntheticEdgeCounter) {
    final PhysicalOperator walk = createVarLengthExpandOperator(rel, avgDegree, input, boundVariables, sameClausePreceding);
    final boolean named = rel.getVariable() != null && !rel.getVariable().isEmpty();
    if (isTracked && (named || walk instanceof VarLengthExpand)) {
      final String variable = named ? rel.getVariable() : anonymousEdge(syntheticEdgeCounter[0]++);
      if (!named)
        ((VarLengthExpand) walk).setEdgeTrackingVar(variable);
      relVarsPerClause.computeIfAbsent(rel.getClauseIndex(), k -> new HashSet<>()).add(variable);
    }
    return addTargetLabelFilter(logicalPlan, rel, walk);
  }

  /**
   * The seek of the endpoint {@code relationship} is about to reach from its bound end, when that endpoint is pinned by an
   * equality on every column of a UNIQUE index, so the seek finds one row at most, or by an IN-list on one of them and
   * equalities on the others, one row per key (issue #11715); null for any other endpoint, and when neither or both ends
   * are bound already (issue #11699).
   */
  private AnchorSelection uniqueSeekOfFarEnd(final LogicalPlan logicalPlan, final LogicalRelationship relationship,
      final Set<String> boundVariables) {
    final boolean sourceBound = boundVariables.contains(relationship.getSourceVariable());
    if (sourceBound == boundVariables.contains(relationship.getTargetVariable()))
      return null;
    // getPatternNode, not getNodes: an anonymous endpoint (:N {k: $leaf}) is keyed as well as a named one
    final LogicalNode farNode = logicalPlan.getPatternNode(sourceBound ? relationship.getTargetVariable() : relationship.getSourceVariable());
    if (farNode == null || farNode.getLabels().size() != 1)
      return null;
    final AnchorSelection seek = anchorSelector.evaluateNodeDirect(farNode, logicalPlan);
    if (!seek.useIndex() || seek.isRangeScan() || seek.isTextSearch() || seek.isDisjunctionIndexSeek() || seek.isUnionIndexSeek()
        || seek.getIndex() == null || !seek.getIndex().isUnique()
        || seek.getKeyValues().size() != seek.getIndex().getPropertyNames().size())
      return null;
    return seek;
  }

  /**
   * The hop to a far end keyed by an IN-list on a UNIQUE index (issue #11715): per input row, the relationships of the
   * bound end are walked when they are few for the number of keys, and the far end is sought per key otherwise, each pair
   * then read off its shorter edge list. Null when a Graph Analytical View answers the hop, or the seek is not a node
   * index seek: the hop then keeps the plain expansion.
   *
   * @param edgeTrackingVar the binding an anonymous relationship is tracked under for the uniqueness checks, or null
   */
  private SeekOrWalkExpand createSeekOrWalkOperator(final LogicalPlan logicalPlan, final LogicalRelationship rel,
      final PhysicalOperator input, final AnchorSelection farSeek, final InListValues farKeys, final Set<String> boundVariables,
      final Set<String> sameClausePreceding, final boolean needsEdgeTracking, final boolean edgeIsMaterialized,
      final GraphTraversalProvider trackedGavView, final String edgeTrackingVar) {
    if (trackedGavView != null || !(createAnchorOperator(farSeek) instanceof NodeIndexSeek seek))
      return null;
    final PhysicalOperator walk = addTargetLabelFilter(logicalPlan, rel,
        createExpandAllOperator(rel, input, boundVariables, sameClausePreceding, edgeIsMaterialized, !needsEdgeTracking, null));
    final PhysicalOperator into = createExpandIntoOperator(rel, input, sameClausePreceding, needsEdgeTracking, edgeIsMaterialized,
        null);
    if (!(walk instanceof ExpandAll walkAll) || !(into instanceof ExpandInto expandInto))
      return null;
    // Neither reads a child: the operator hands them each input row it walks, and the pairs of each row it seeks
    walkAll.setChild(null);
    expandInto.setChild(null);
    if (edgeTrackingVar != null) {
      walkAll.setEdgeTrackingVar(edgeTrackingVar);
      expandInto.setEdgeTrackingVar(edgeTrackingVar);
    }

    final long pairs = input.getEstimatedCardinality() * Math.max(1, seek.getEstimatedCardinality());
    return new SeekOrWalkExpand(input, walkAll.getSourceVariable(), walkAll.getTargetVariable(),
        walkAll.getDirection().toArcadeDirection(), walkAll.getEdgeTypes(), farKeys, seek, walkAll, expandInto, edgeTrackingVar,
        input.getEstimatedCost() + seek.getEstimatedCost() + pairs, pairs);
  }

  /**
   * The names the lists of a quantified group are bound under: the ones the query wrote, one made up for each relationship another hop of
   * the clause must not take again, and one for every list when a condition of the group is judged on them after the walk.
   */
  private QuantifiedPathWalk.Lists listsOf(final LogicalRelationship group, final QuantifiedPathConditions conditions,
      final boolean needsEdgeTracking, final int[] syntheticEdgeCounter) {
    final QuantifiedPathWalk.Lists written = QuantifiedPathWalk.Lists.of((QuantifiedPathPattern) group.getPattern(), null)
        .only(group.getBoundNames());
    final Supplier<String> namer = () -> anonymousEdge(syntheticEdgeCounter[0]++);
    if (conditions.hasPostponed())
      return written.allNamed(namer);
    return needsEdgeTracking ? written.relationshipsNamed(namer) : written;
  }

  /** Builds the walk of a quantified group from one of its ends, which is bound (#15593). */
  private PhysicalOperator createQuantifiedExpandOperator(final LogicalPlan logicalPlan, final LogicalRelationship group,
      final PhysicalOperator input, final boolean backwards, final QuantifiedPathConditions conditions, final QuantifiedPathWalk.Lists lists,
      final Set<String> sameClausePrecedingRelVars) {
    final String start = backwards ? group.getTargetVariable() : group.getSourceVariable();
    final String end = backwards ? group.getSourceVariable() : group.getTargetVariable();
    final double degree = QuantifiedGroups.averageDegree(group, conditions, costModel::estimateAverageDegree);
    final long rows = costModel.estimateVariableLengthCardinality(input.getEstimatedCardinality(), degree, group.getEffectiveMinHops(),
        group.getEffectiveMaxHops());
    final double cost = costModel.estimateVariableLengthExpandCost(input.getEstimatedCardinality(), degree, group.getEffectiveMinHops(),
        group.getEffectiveMaxHops());
    final LogicalNode endNode = logicalPlan.getPatternNode(end);
    return new QuantifiedExpand(input, new QuantifiedPathWalk.Names(start, end, group.getPathVariable()),
        (QuantifiedPathPattern) group.getPattern(), lists, backwards, conditions, Set.copyOf(sameClausePrecedingRelVars), group.getPathMode(),
        endNode != null && endNode.hasLabels() ? TargetLabels.of(endNode.getLabels()) : null,
        CostModel.saturatingAdd(input.getEstimatedCost(), cost), rows);
  }

  private FilterOperator filter(final PhysicalOperator input, final BooleanExpression condition) {
    return new FilterOperator(input, condition,
        input.getEstimatedCost() + input.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW,
        (long) (input.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY));
  }

  /** Builds a depth-first physical expansion for one ordinary variable-length relationship. */
  private PhysicalOperator createVarLengthExpandOperator(final LogicalRelationship relationship,
      final double avgDegree, final PhysicalOperator input, final Set<String> boundVariables,
      final Set<String> sameClausePrecedingRelVars) {
    String sourceVariable = relationship.getSourceVariable();
    String targetVariable = relationship.getTargetVariable();
    Direction direction = relationship.getDirection();
    boolean reverseResultPath = false;

    final boolean sourceIsBound = boundVariables.contains(sourceVariable);
    final boolean targetIsBound = boundVariables.contains(targetVariable);
    if (targetIsBound && !sourceIsBound) {
      final String swap = sourceVariable;
      sourceVariable = targetVariable;
      targetVariable = swap;
      direction = reverseDirection(direction);
      reverseResultPath = true;
    }

    final long inputCardinality = input.getEstimatedCardinality();
    final long outputCardinality = costModel.estimateVariableLengthCardinality(inputCardinality, avgDegree,
        relationship.getEffectiveMinHops(), relationship.getEffectiveMaxHops());
    final double expansionCost = costModel.estimateVariableLengthExpandCost(inputCardinality, avgDegree,
        relationship.getEffectiveMinHops(), relationship.getEffectiveMaxHops());
    final double totalCost = CostModel.saturatingAdd(input.getEstimatedCost(), expansionCost);

    final VarLengthExpand.ExpansionVariables variables = new VarLengthExpand.ExpansionVariables(sourceVariable,
        relationship.getVariable(), targetVariable, relationship.getPathVariable());
    final VarLengthExpand.TraversalSpec traversal = new VarLengthExpand.TraversalSpec(relationship.getPattern(),
        direction, reverseResultPath, relationship.getPathMode());
    // The hop's ends as written, whichever of them the plan starts from: the rule is the same in both directions. It holds for a
    // statement that is one MATCH and its RETURN, which the body of a subquery may be too: its row binds the ends or nothing (#15593)
    final boolean distinctEndpoints = (segment == null || segment.seeded() && !segment.isOptional()) && VariableLengthDistinctEndpoints.applies(statement, null, relationship.getPattern(),
        relationship.getSourceVariable(), relationship.getTargetVariable(), relationship.getPathVariable());

    // A reachability search the view can answer alone walks its adjacency instead of the edge lists (issue #10548)
    if (distinctEndpoints && GAVVarLengthExpand.isAnswerableByView(relationship.getPattern())) {
      final GraphTraversalProvider provider = viewOf(relationship.getTypes().toArray(new String[0]));
      if (provider != null) {
        final double gavCost = CostModel.saturatingAdd(input.getEstimatedCost(), expansionCost * 0.1);
        final GAVVarLengthExpand expand = new GAVVarLengthExpand(input, provider, variables, traversal, gavCost,
            outputCardinality);
        expand.setSameClausePrecedingRelVars(sameClausePrecedingRelVars);
        return expand;
      }
    }

    final VarLengthExpand expand = new VarLengthExpand(input, variables, traversal, totalCost, outputCardinality);
    expand.setSameClausePrecedingRelVars(sameClausePrecedingRelVars);
    expand.setDistinctEndpoints(distinctEndpoints);
    return expand;
  }

  /**
   * Creates an ExpandAll operator for relationship traversal.
   * Determines which variable is already bound and adjusts direction accordingly.
   *
   * @param relationship   the logical relationship
   * @param input          the input operator
   * @param boundVariables the currently bound variables
   *
   * @param allowGav       whether a hop that cannot collide may be walked through any ready view
   * @param trackedGavView the view a colliding hop is walked through, binding a {@link GAVEdgeRef} (#8394), or null
   *
   * @return ExpandAll operator
   */
  private PhysicalOperator createExpandAllOperator(
      final LogicalRelationship relationship,
      final PhysicalOperator input,
      final Set<String> boundVariables,
      final Set<String> sameClausePrecedingRelVars,
      final boolean edgeIsMaterialized,
      final boolean allowGav,
      final GraphTraversalProvider trackedGavView) {
    // Extract parameters from relationship. A variable nobody reads binds nothing worth carrying.
    String sourceVariable = relationship.getSourceVariable();
    final String edgeVariable = edgeIsMaterialized ? relationship.getVariable() : null;
    String targetVariable = relationship.getTargetVariable();
    Direction direction = relationship.getDirection();
    final String[] edgeTypes = relationship.getTypes().toArray(new String[0]);

    // Determine which variable is bound and adjust direction if needed
    final boolean sourceIsBound = boundVariables.contains(sourceVariable);
    final boolean targetIsBound = boundVariables.contains(targetVariable);

    if (targetIsBound && !sourceIsBound) {
      // Anchor is the target: walk the hop from it, in the reverse direction. Over an edge type declared unidirectional
      // that reads the incoming side no vertex stores, which the expansion answers through the query's lookup (issue
      // #8625); the anchor selection prefers an anchor that avoids it, so this is only reached when none does. Keeping
      // the written direction instead would expand from a variable nothing has bound yet.
      final String temp = sourceVariable;
      sourceVariable = targetVariable;
      targetVariable = temp;
      direction = reverseDirection(direction);
    }

    // Estimate cost and cardinality for this expansion
    final long inputCardinality = input.getEstimatedCardinality();
    final long outputCardinality = Math.max(Math.min(1, inputCardinality), (long) (inputCardinality * DEFAULT_AVG_DEGREE
        * CostModel.relationshipFilterSelectivity(relationship.getPattern())));
    final double expansionCost = inputCardinality * DEFAULT_AVG_DEGREE * costModel.EXPAND_COST_PER_ROW;
    final double totalCost = input.getEstimatedCost() + expansionCost;

    // Check for GAV provider: use CSR-backed expand when edge variable is not captured. A hop that may collide with
    // another one of its clause is walked through a view only when the whole clause binds labels (#8394).
    if (edgeVariable == null && !relationship.hasRelationshipFilter() && (allowGav || trackedGavView != null)) {
      final GraphTraversalProvider provider = trackedGavView != null ? trackedGavView : viewOf(edgeTypes);
      if (provider != null) {
        // GAV expand: ~10x cheaper (array access vs linked list traversal)
        final double gavCost =
            input.getEstimatedCost() + inputCardinality * DEFAULT_AVG_DEGREE * costModel.EXPAND_COST_PER_ROW * 0.1;
        return new GAVExpandAll(input, provider, sourceVariable, targetVariable, direction, edgeTypes,
            gavCost, outputCardinality);
      }
    }

    final ExpandAll expandAll = new ExpandAll(
        input,
        sourceVariable,
        edgeVariable,
        targetVariable,
        direction,
        edgeTypes,
        totalCost,
        outputCardinality
    );
    expandAll.setSameClausePrecedingRelVars(sameClausePrecedingRelVars);
    expandAll.setRelationshipFilter(RelationshipFilter.of(relationship.getPattern()));
    return expandAll;
  }

  /**
   * Reverses a relationship direction.
   * OUT → IN, IN → OUT, BOTH → BOTH
   */
  private Direction reverseDirection(
      final Direction direction) {
    return switch (direction) {
      case OUT -> Direction.IN;
      case IN -> Direction.OUT;
      case BOTH -> Direction.BOTH;
    };
  }

  /**
   * Creates an ExpandInto operator for bounded pattern checking.
   *
   * @param relationship the logical relationship
   * @param input        the input operator
   *
   * @return ExpandInto operator
   */
  private PhysicalOperator createExpandIntoOperator(
      final LogicalRelationship relationship,
      final PhysicalOperator input,
      final Set<String> sameClausePrecedingRelVars,
      final boolean needsEdgeTracking,
      final boolean edgeIsMaterialized,
      final GraphTraversalProvider trackedGavView) {
    // Extract parameters from relationship. A variable nobody reads binds nothing worth carrying -
    // same rule createExpandAllOperator applies, so a named-but-unread variable does not keep this
    // hop off the CSR-backed GAVExpandInto path below.
    final String sourceVariable = relationship.getSourceVariable();
    final String targetVariable = relationship.getTargetVariable();
    final String edgeVariable = edgeIsMaterialized ? relationship.getVariable() : null;
    final Direction direction = relationship.getDirection();
    final String[] edgeTypes = relationship.getTypes().toArray(new String[0]);

    // Estimate cost and cardinality for ExpandInto
    // ExpandInto is much cheaper than ExpandAll because the edge list is filtered on the neighbour
    // pointer, so only the edges reaching the pinned target are ever materialised.
    // DEFAULT_EXPAND_INTO_SELECTIVITY alone assumes the hop can only filter (at most one edge per
    // pair), which is backwards on a multigraph: it emits one row per edge joining the pair. Scale
    // it by the type's sampled mean-edges-per-connected-pair so a multi-edge type is not undercounted
    // (#5690).
    final long inputCardinality = input.getEstimatedCardinality();
    final double meanEdgesPerConnectedPair = estimateMeanEdgesPerConnectedPair(edgeTypes);
    final long outputCardinality = (long) (inputCardinality * DEFAULT_EXPAND_INTO_SELECTIVITY * meanEdgesPerConnectedPair
        * CostModel.relationshipFilterSelectivity(relationship.getPattern()));
    // Cost intentionally stays keyed off inputCardinality alone, not the multiplicity-scaled
    // outputCardinality: it models the per-input-row pointer-comparison work of walking to the pinned
    // target, which does not grow with how many edges happen to join the pair once found. The corrected
    // outputCardinality is what JoinOrderRule orders by, which is the actual defect this fixes.
    final double expandIntoCost = inputCardinality * 1.0; // pointer comparisons per input row, no record load
    final double totalCost = input.getEstimatedCost() + expandIntoCost;

    // Check for GAV provider: use CSR-backed expand-into when no edge object is needed. The CSR holds
    // adjacency ids, not edge identities, so a hop that may collide with another one of its clause is walked
    // through a view only when the whole clause binds GAVEdgeRef labels, which the caller then arms (#8394);
    // otherwise it walks the edge list.
    if (trackedGavView != null) {
      final double gavCost = input.getEstimatedCost() + inputCardinality * 0.1;
      return new GAVExpandInto(input, trackedGavView, sourceVariable, targetVariable, direction, edgeTypes,
          gavCost, outputCardinality);
    }
    if (edgeVariable == null && !needsEdgeTracking && !relationship.hasRelationshipFilter()
        && (sameClausePrecedingRelVars == null || sameClausePrecedingRelVars.isEmpty())) {
      final GraphTraversalProvider provider = viewOf(edgeTypes);
      if (provider != null) {
        // GAV expand-into: binary search on CSR arrays, no edge loading
        final double gavCost = input.getEstimatedCost() + inputCardinality * 0.1;
        return new GAVExpandInto(input, provider, sourceVariable, targetVariable, direction, edgeTypes,
            gavCost, outputCardinality);
      }
    }

    final ExpandInto expandInto = new ExpandInto(
        input,
        sourceVariable,
        targetVariable,
        edgeVariable,
        direction,
        edgeTypes,
        totalCost,
        outputCardinality
    );
    expandInto.setSameClausePrecedingRelVars(sameClausePrecedingRelVars);
    expandInto.setRelationshipFilter(RelationshipFilter.of(relationship.getPattern()));
    expandInto.setStatementWrites(!statement.isReadOnly());
    return expandInto;
  }

  /**
   * Averages the sampled parallel-edge multiplicity across a bound-target hop's edge types. An
   * untyped hop cannot be attributed to one edge type's statistic, so it keeps the plain selectivity
   * behaviour (multiplicity 1.0, i.e. simple-graph assumption).
   * <p>
   * Averaging (rather than summing) is exact for the single-type hop this issue reports and stays a
   * reasonable heuristic for a union hop ({@code [:A|:B]}): summing would assume the pair is joined by
   * an edge of every listed type, which is not guaranteed either, so neither combination is exact for
   * a union - averaging was chosen as the more conservative of the two.
   *
   * @param edgeTypes the hop's edge types
   *
   * @return the mean estimated edges per connected pair across the given types
   */
  private double estimateMeanEdgesPerConnectedPair(final String[] edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return 1.0;

    double sum = 0.0;
    for (final String edgeType : edgeTypes)
      sum += statisticsProvider.getMeanEdgesPerConnectedPair(edgeType);
    return sum / edgeTypes.length;
  }

  /**
   * Wraps the remaining WHERE predicates in a Filter above the plan, after giving the anchor scan the
   * ones it can decide by itself.
   * <p>
   * A predicate that reads only the anchor variable answers "is this row worth expanding at all", so
   * evaluating it at the scan drops the row before the expansion multiplies it. Left at the top, the
   * plan expanded every vertex of the label and threw most of the rows away afterwards.
   * <p>
   * The WHERE clauses left (the statement's, each MATCH's, the inline property maps') form ONE Filter: the fusion of a GAV
   * chain takes the Filter right above it only, so a second one used to leave the chain unfused.
   */
  private PhysicalOperator applyFilterPushdown(final LogicalPlan logicalPlan, final PhysicalOperator rootOperator,
      final String anchorVariable, final PhysicalOperator anchorOperator, final Map<Integer, Set<String>> relVarsPerClause) {
    BooleanExpression rest = null;
    for (final WhereClause whereClause : logicalPlan.getWhereFilters()) {
      BooleanExpression filterExpression = whereClause.getConditionExpression();

      // The scan of the relationship's types decided its conjuncts on every row it passes on
      if (anchorOperator instanceof EdgeTypeScan scan)
        filterExpression = WhereClause.withoutConjuncts(filterExpression, scan.getDecidedConjuncts());
      else if (anchorOperator instanceof EdgeIndexSeek seek)
        filterExpression = WhereClause.withoutConjuncts(filterExpression, seek.getDecidedConjuncts());
      // and the filter of the input rows of a segment the conjuncts that read only them
      else if (anchorOperator instanceof InputRows && decidedOnInput != null)
        filterExpression = WhereClause.withoutConjuncts(filterExpression, decidedOnInput);

      // An index seek takes them too (issue #8537): its own equality is still evaluated, but once per seeked vertex
      // instead of once per row of the expansion above it
      if (anchorVariable != null) {
        if (anchorOperator instanceof NodeByLabelScan scan)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, scan::pushDownFilter);
        else if (anchorOperator instanceof AllNodesScan scan)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, scan::pushDownFilter);
        else if (anchorOperator instanceof MultiTypeNodeSeek seek)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, seek::pushDownFilter);
        else if (anchorOperator instanceof NodeIndexSeek seek)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, seek::pushDownFilter);
        else if (anchorOperator instanceof NodeByIdSeek seek)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, seek::pushDownFilter);
        // a TEXT index search evaluates them once per candidate, the CONTAINS it was built from included (issue #13472)
        else if (anchorOperator instanceof NodeTextIndexSearch search)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, search::pushDownFilter);
        // An adaptive range scan that is the whole pattern too (issue #11873): when it gives way to a label scan, the workers of
        // a parallel scan evaluate them, where a Filter above evaluated them on every vertex of the label on the calling thread.
        // Under an expansion the hops keep placing them, as before
        else if (anchorOperator instanceof NodeIndexRangeScan rangeScan && rangeScan.isAdaptive() && rangeScan == rootOperator)
          filterExpression = pushAnchorOnlyConjuncts(filterExpression, anchorVariable, logicalPlan, rangeScan::pushDownFilter);
      }

      if (filterExpression != null)
        rest = rest == null ? filterExpression : new LogicalExpression(LogicalExpression.Operator.AND, rest, filterExpression);
    }

    // The rest goes on the lowest hop that binds all it reads (issue #9203), unless a fused GAV chain takes it whole: the
    // fused chain evaluates each conjunct on the hop that binds its variables by itself (issue #9938)
    if (rest != null && anchorVariable != null && !fusesGAVChainWithFilter(rootOperator, rest, relVarsPerClause))
      rest = placeConjunctsOnBindingHop(rest, rootOperator, anchorVariable, anchorOperator, null, logicalPlan);

    if (rest == null)
      return rootOperator;

    final long inputCardinality = rootOperator.getEstimatedCardinality();
    final long outputCardinality = (long) (inputCardinality * DEFAULT_FILTER_SELECTIVITY);
    final double totalCost = rootOperator.getEstimatedCost() + inputCardinality * costModel.FILTER_COST_PER_ROW;
    return new FilterOperator(rootOperator, rest, totalCost, outputCardinality);
  }

  /**
   * Whether {@link #fuseGAVExpandChain} will take {@code chainTop} once a Filter with {@code predicate} is put on it: the same
   * test, so a chain the fusion refuses (a branching one, say) has its conjuncts placed hop by hop instead of keeping them
   * all above its last hop.
   */
  private boolean fusesGAVChainWithFilter(final PhysicalOperator chainTop, final BooleanExpression predicate,
      final Map<Integer, Set<String>> relVarsPerClause) {
    if (!(chainTop instanceof GAVExpandAll && chainTop.getChild() instanceof GAVExpandAll))
      return false;
    final Set<String> usedVariables = collectDownstreamVariables();
    addVariablesRead(predicate, usedVariables);
    return fusableGAVChain(chainTop, usedVariables, relVarsPerClause) != null;
  }

  /**
   * Places every top-level conjunct that reads at least one pattern variable on the lowest hop of the expansion chain that has
   * bound all of them, and returns what has to stay in the Filter above the plan (the conjuncts it could not place), or null.
   * <p>
   * A predicate on {@code p1} and {@code p3} of {@code (p1)-[:KNOWS]-(p2)-[:KNOWS]-(p3)-[:HAS_INTEREST]->(t)} is decidable once
   * {@code p3} is bound: left above the last hop it ran once per row the last hop multiplies in, 24 times as often when
   * every person has 24 interests, instead of once per path.
   * <p>
   * Only a chain of ExpandAll / ExpandInto / SeekOrWalkExpand / GAVExpandAll / GAVExpandInto hops above the anchor scan is
   * rewritten; a SeekOrWalkExpand binds its far end and relationship whichever alternative answers the row, so a conjunct on
   * them sits above it, before the hops after it multiply the rows. The caller
   * leaves out a GAV chain the fusion takes, which places the conjuncts itself (issue #9938). Anything else (a join, a
   * variable-length hop) keeps the whole predicate at the top, and so does a conjunct that reads no pattern variable, or one
   * that reads a variable the chain does not bind.
   * <p>
   * A conjunct that can fail, and reads what a quantified group binds or a hop after it, goes after the conditions the group left for
   * the finished row ({@link #bindNamedPaths}): judged before them it would fail on a row the group refuses.
   *
   * @param boundByAnchor the variables the anchor operator binds besides {@code anchorVariable}, such as the join a chain of a segment
   *                      starts from (#15778); null for none
   */
  private BooleanExpression placeConjunctsOnBindingHop(final BooleanExpression expression, final PhysicalOperator root,
      final String anchorVariable, final PhysicalOperator anchorOperator, final Set<String> boundByAnchor,
      final LogicalPlan logicalPlan) {
    // root, then each operator below it, down to the anchor
    final List<PhysicalOperator> chain = new ArrayList<>();
    for (PhysicalOperator op = root; op != null; op = op.getChild()) {
      chain.add(op);
      if (op == anchorOperator)
        break;
      if (!(op instanceof ExpandAll || op instanceof ExpandInto || op instanceof SeekOrWalkExpand || op instanceof GAVExpandAll
          || op instanceof GAVExpandInto || op instanceof QuantifiedExpand || op instanceof FilterOperator))
        return expression;
    }
    if (chain.size() < 2 || chain.getLast() != anchorOperator)
      return expression;

    // the variables bound at or below chain[i]: a hop adds its target and its relationship
    final List<Set<String>> boundAt = new ArrayList<>(Collections.nCopies(chain.size(), (Set<String>) null));
    final Set<String> bound = new HashSet<>();
    for (int i = chain.size() - 1; i >= 0; i--) {
      final PhysicalOperator op = chain.get(i);
      if (op instanceof ExpandAll expand) {
        addVariable(bound, expand.getTargetVariable());
        addVariable(bound, expand.getEdgeVariable());
      } else if (op instanceof ExpandInto into) {
        addVariable(bound, into.getTargetVariable());
        addVariable(bound, into.getEdgeVariable());
      } else if (op instanceof SeekOrWalkExpand seekOrWalk) {
        addVariable(bound, seekOrWalk.getTargetVariable());
        addVariable(bound, seekOrWalk.getEdgeVariable());
      } else if (op instanceof GAVExpandAll gavExpand) {
        addVariable(bound, gavExpand.getTargetVariable());
      } else if (op instanceof GAVExpandInto gavInto) {
        addVariable(bound, gavInto.getTargetVariable());
      } else if (op instanceof QuantifiedExpand group) {
        addVariable(bound, group.getTargetVariable());
        bound.addAll(group.getGroupVariables());
      } else if (op == anchorOperator && op instanceof RelationshipAnchor seek)
        bound.addAll(seek.getBoundVariables());
      else if (op == anchorOperator && op instanceof InputRows input)
        bound.addAll(Arrays.asList(input.getNodes()));
      else if (op == anchorOperator)
        addVariable(bound, anchorVariable);
      if (op == anchorOperator && boundByAnchor != null)
        bound.addAll(boundByAnchor);
      boundAt.set(i, new HashSet<>(bound));
    }

    final List<BooleanExpression> conjuncts = new ArrayList<>();
    collectConjuncts(expression, conjuncts);

    final List<BooleanExpression> kept = new ArrayList<>();
    for (final BooleanExpression conjunct : conjuncts) {
      final Set<String> reads = patternVariablesRead(conjunct, logicalPlan);
      int target = -1;
      if (reads != null && !reads.isEmpty())
        for (int i = chain.size() - 1; i >= 0 && target < 0; i--)
          if (boundAt.get(i).containsAll(reads))
            target = i;
      if (target >= 0
          && chain.subList(target, chain.size()).stream().anyMatch(op -> op instanceof QuantifiedExpand group && group.hasPostponed())
          && !QuantifiedPathConditions.cannotFail(conjunct, logicalPlan.getNodes()::containsKey)) {
        postponedConditions.add(conjunct);
        continue;
      }
      // One that reads the node a quantified group goes to is tested there, before the lists of the row are made
      if (target >= 0 && chain.get(target) instanceof QuantifiedExpand group && Collections.disjoint(group.getGroupVariables(), reads)) {
        group.addEndCondition(conjunct);
        continue;
      }
      // chain[0] is the root: a filter above it is the Filter the caller builds
      if (target < 1) {
        kept.add(conjunct);
        continue;
      }

      final PhysicalOperator below = chain.get(target);
      final PhysicalOperator above = chain.get(target - 1);
      final long outputCardinality = (long) (below.getEstimatedCardinality() * DEFAULT_FILTER_SELECTIVITY);
      final FilterOperator filter = new FilterOperator(below, conjunct,
          below.getEstimatedCost() + below.getEstimatedCardinality() * costModel.FILTER_COST_PER_ROW, outputCardinality);
      above.setChild(filter);
      // the next conjunct finds the chain with this filter in it
      chain.add(target, filter);
      // the filter binds nothing: it shares the set of the operator it sits on, and the sets are never mutated after this loop
      boundAt.add(target, boundAt.get(target));
    }

    BooleanExpression rest = null;
    for (final BooleanExpression conjunct : kept)
      rest = rest == null ? conjunct : new LogicalExpression(LogicalExpression.Operator.AND, rest, conjunct);
    return rest;
  }

  private static void addVariable(final Set<String> variables, final String variable) {
    if (variable != null && !variable.isEmpty())
      variables.add(variable);
  }

  private static void collectConjuncts(final BooleanExpression expression, final List<BooleanExpression> out) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      collectConjuncts(wrapper.getBooleanExpression(), out);
    else if (expression instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      collectConjuncts(logical.getLeft(), out);
      collectConjuncts(logical.getRight(), out);
    } else
      out.add(expression);
  }

  /**
   * The pattern variables (nodes and named relationships) the predicate reads, or null when it reads one the chain would not
   * bind, which is what a path variable is.
   */
  private static Set<String> patternVariablesRead(final BooleanExpression expression, final LogicalPlan logicalPlan) {
    if (readsPathVariable(expression, logicalPlan))
      return null;
    final Set<String> reads = new HashSet<>();
    for (final String variable : logicalPlan.getPatternNodes().keySet())
      if (CypherVariableUsage.expressionReferencesVariable(expression, variable))
        reads.add(variable);
    for (final LogicalRelationship relationship : logicalPlan.getRelationships())
      for (final String variable : relationship.getBoundNames())
        if (CypherVariableUsage.expressionReferencesVariable(expression, variable))
          reads.add(variable);
    for (final LogicalShortestPath search : logicalPlan.getShortestPaths())
      for (final String variable : search.boundNames())
        if (CypherVariableUsage.expressionReferencesVariable(expression, variable))
          reads.add(variable);
    return reads;
  }

  /**
   * Whether the predicate reads a named path variable ({@code p} of {@code MATCH p = ...}). A path is built when its last hop binds
   * its end, so no scan or earlier hop can decide a predicate on it (issue #13470).
   */
  private static boolean readsPathVariable(final BooleanExpression expression, final LogicalPlan logicalPlan) {
    for (final LogicalRelationship relationship : logicalPlan.getRelationships()) {
      final String pathVariable = relationship.getPathVariable();
      if (pathVariable != null && !pathVariable.isEmpty()
          && CypherVariableUsage.expressionReferencesVariable(expression, pathVariable))
        return true;
    }
    return false;
  }

  /**
   * Hands the anchor operator every top-level conjunct that reads the anchor variable and nothing else,
   * and returns what is left for the Filter above, or null when everything was pushed down.
   */
  private BooleanExpression pushAnchorOnlyConjuncts(final BooleanExpression expression,
      final String anchorVariable, final LogicalPlan logicalPlan, final Consumer<BooleanExpression> anchor) {
    if (expression == null)
      return null;

    if (expression instanceof BooleanWrapperExpression wrapper)
      return pushAnchorOnlyConjuncts(wrapper.getBooleanExpression(), anchorVariable, logicalPlan, anchor);

    if (expression instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      final BooleanExpression left = pushAnchorOnlyConjuncts(logical.getLeft(), anchorVariable, logicalPlan, anchor);
      final BooleanExpression right = pushAnchorOnlyConjuncts(logical.getRight(), anchorVariable, logicalPlan, anchor);
      if (left == null)
        return right;
      if (right == null)
        return left;
      return new LogicalExpression(LogicalExpression.Operator.AND, left, right);
    }

    if (!readsOnlyTheAnchor(expression, anchorVariable, logicalPlan))
      return expression;

    anchor.accept(expression);
    return null;
  }

  /**
   * Returns true if the predicate mentions the anchor variable and no other bound variable, so the
   * anchor scan has everything it needs to decide it.
   */
  private boolean readsOnlyTheAnchor(final BooleanExpression expression, final String anchorVariable,
      final LogicalPlan logicalPlan) {
    // Walks the parsed expression rather than Expression#getText(): ANTLR's default getText()
    // concatenates token text with no separating whitespace, which can glue a keyword onto the very
    // next variable name (e.g. "any(item IN r0.k8 ...)" becomes "any(itemINr0.k8...)") and silently
    // defeat a word-boundary text scan (issue #6567).
    if (!CypherVariableUsage.expressionReferencesVariable(expression, anchorVariable))
      return false;

    for (final String variable : logicalPlan.getPatternNodes().keySet())
      if (!variable.equals(anchorVariable) && CypherVariableUsage.expressionReferencesVariable(expression, variable))
        return false;

    for (final LogicalRelationship relationship : logicalPlan.getRelationships())
      for (final String variable : relationship.getBoundNames())
        if (CypherVariableUsage.expressionReferencesVariable(expression, variable))
          return false;

    if (readsPathVariable(expression, logicalPlan))
      return false;

    return true;
  }

  /**
   * Detects chains of consecutive GAVExpandAll operators and fuses them into a single
   * GAVFusedChainOperator. This eliminates ALL intermediate ResultInternal allocations
   * (HashMap, Vertex objects) during multi-hop traversal — the chain runs entirely
   * with int nodeIds from CSR arrays.
   * <p>
   * Requires at least 2 consecutive GAVExpandAll operators sharing the same provider.
   * <p>
   * The fused chain binds no relationship labels in its rows, so a chain with hops that enforce relationship
   * uniqueness (#8394) is fused only when it holds every colliding relationship of their MATCH clauses; the chain then
   * enforces it internally.
   * <p>
   * A Filter right above the chain is taken into it, each of its conjuncts evaluated on the hop that binds the variables it
   * reads, so a path that fails one stops there instead of being walked to its end (issue #9938).
   *
   * @param relVarsPerClause the relationship variables, synthetic tracking ones included, of every MATCH clause
   */
  private PhysicalOperator fuseGAVExpandChain(final PhysicalOperator rootOperator, final Map<Integer, Set<String>> relVarsPerClause,
      final LogicalPlan logicalPlan) {
    // Skip filters at the top (they sit above the expand chain)
    final FilterOperator topFilter = rootOperator instanceof FilterOperator filter ? filter : null;
    // The conditions of a quantified group are judged on its lists, which the rows of the fused chain would not have (#15593)
    if (topFilter != null && QuantifiedPathConditions.arePostponed(topFilter.getPredicate()))
      return rootOperator;
    final PhysicalOperator chainTop = topFilter != null ? topFilter.getChild() : rootOperator;

    // Determine which variables need materialization (read by a WHERE of the pattern or by a later clause)
    final Set<String> usedVariables = collectDownstreamVariables();

    // A filter that is about to be pushed INTO the chain still has to be evaluated there, so every
    // variable it reads must be materialized. Inline property maps (MATCH (p:Person {id: 0})) become
    // such a filter and mention no variable that a clause necessarily names (#5746).
    if (topFilter != null)
      addVariablesRead(topFilter.getPredicate(), usedVariables);

    final List<GAVExpandAll> chain = fusableGAVChain(chainTop, usedVariables, relVarsPerClause);
    if (chain == null)
      return rootOperator;

    // chain[0] is the outermost (root), chain[last] is the innermost (closest to scan)
    // Reverse to get traversal order: innermost first
    final int chainLen = chain.size();
    final GraphTraversalProvider provider = chain.getFirst().getProvider();
    final Set<String> chainTrackingVars = new HashSet<>();
    for (final GAVExpandAll gav : chain)
      if (gav.getEdgeTrackingVar() != null)
        chainTrackingVars.add(gav.getEdgeTrackingVar());

    // Build hop arrays (in traversal order: innermost → outermost)
    final Vertex.DIRECTION[] hopDirs = new Vertex.DIRECTION[chainLen];
    final String[][] hopEdgeTypes = new String[chainLen][];
    final String[] hopTargetVars = new String[chainLen];
    final int[][] hopTargetBuckets = new int[chainLen][];

    for (int i = 0; i < chainLen; i++) {
      final GAVExpandAll gav = chain.get(chainLen - 1 - i); // reverse order
      hopDirs[i] = gav.getDirection().toArcadeDirection();
      hopEdgeTypes[i] = gav.getEdgeTypes();
      hopTargetVars[i] = gav.getTargetVariable();

      // Resolve target labels to bucket IDs for fast filtering. A label matches its sub-types too, as in ExpandAll, so
      // the table holds their buckets as well. A label with no type matches nothing (#8377).
      final TargetLabels targetLabels = gav.getTargetLabels();
      if (targetLabels != null)
        hopTargetBuckets[i] = targetLabels.bucketIds(database.getSchema());
    }

    // Source variable = innermost GAVExpandAll's source variable
    final String sourceVar = chain.get(chainLen - 1).getSourceVariable();

    final boolean[] materialize = new boolean[chainLen + 1];
    materialize[0] = usedVariables.contains(sourceVar); // source
    for (int i = 0; i < chainLen; i++)
      materialize[i + 1] = hopTargetVars[i] != null && usedVariables.contains(hopTargetVars[i]);

    // The child of the innermost GAVExpandAll is the data source (e.g., NodeByLabelScan)
    final PhysicalOperator dataSource = chain.get(chainLen - 1).getChild();

    final GAVFusedChainOperator fused = new GAVFusedChainOperator(
        dataSource, provider, sourceVar,
        hopDirs, hopEdgeTypes, hopTargetVars, hopTargetBuckets, materialize,
        rootOperator.getEstimatedCost() * 0.5, // fusion is cheaper
        rootOperator.getEstimatedCardinality());

    // A source the view does not map is expanded through these instead of being dropped
    final List<GAVExpandAll> unfusedHops = new ArrayList<>(chainLen);
    for (int i = chainLen - 1; i >= 0; i--)
      unfusedHops.add(chain.get(i));
    fused.setUnfusedHops(unfusedHops);

    if (!chainTrackingVars.isEmpty()) {
      final boolean[] hopTracked = new boolean[chainLen];
      final int[][] hopConflictsWith = new int[chainLen][];
      for (int i = 0; i < chainLen; i++) {
        final GAVExpandAll gav = chain.get(chainLen - 1 - i);
        hopTracked[i] = gav.getEdgeTrackingVar() != null;
        if (!hopTracked[i])
          continue;
        final Set<String> preceding = gav.getSameClausePrecedingRelVars();
        final List<Integer> earlier = new ArrayList<>();
        for (int j = 0; j < i; j++) {
          final String earlierVar = chain.get(chainLen - 1 - j).getEdgeTrackingVar();
          if (earlierVar != null && preceding != null && preceding.contains(earlierVar))
            earlier.add(j);
        }
        hopConflictsWith[i] = earlier.stream().mapToInt(Integer::intValue).toArray();
      }
      fused.setEdgeTracking(hopTracked, hopConflictsWith);
    }

    // Push filter INTO the fused chain (evaluated via column store, before creating output objects). No need for a
    // separate FilterOperator on top: the fused chain handles it
    if (topFilter != null)
      fused.setPushedFilter(topFilter.getPredicate(),
          conjunctsByBindingDepth(topFilter.getPredicate(), sourceVar, hopTargetVars, logicalPlan));
    return fused;
  }

  /**
   * The GAVExpandAll hops from {@code chainTop} down that {@link #fuseGAVExpandChain} can fuse, outermost first, or null when
   * it cannot: a statement that writes, fewer than two hops, more than one provider, a branching chain, a relationship uniqueness
   * the chain cannot enforce alone, or a variable bound below the chain that something downstream reads.
   *
   * @param usedVariables the variables read downstream of the chain, the ones of the Filter to push into it included
   */
  private List<GAVExpandAll> fusableGAVChain(final PhysicalOperator chainTop, final Set<String> usedVariables,
      final Map<Integer, Set<String>> relVarsPerClause) {
    // A clause that writes points the rows it was given at the records it wrote, and the rows of the fused chain are read only:
    // the hops then run one by one, still through the view
    if (!statement.isReadOnly())
      return null;

    // The fused chain emits only what it binds, which is no relationship: the hops of a named path below it would be lost (#15593)
    for (final LogicalPlan.NamedPath path : namedPaths)
      if (!path.hops().isEmpty())
        return null;
    // So would the lists a condition of a quantified group is judged on, and a relationship a filter reads under no name of the query
    if (!postponedConditions.isEmpty() || aFilterReadsAnUnnamedHop)
      return null;

    final List<GAVExpandAll> chain = new ArrayList<>();
    for (PhysicalOperator current = chainTop; current instanceof GAVExpandAll gav; current = gav.getChild())
      chain.add(gav);

    // Need at least 2 GAVExpandAll for fusion to be worthwhile
    if (chain.size() < 2)
      return null;

    // Verify all use the same provider
    final GraphTraversalProvider provider = chain.getFirst().getProvider();
    for (int i = 1; i < chain.size(); i++)
      if (chain.get(i).getProvider() != provider)
        return null;

    final int chainLen = chain.size();

    // Verify the chain is LINEAR: each hop's source must be the previous hop's target.
    // The fused chain operator uses a stack where stackNodeId[depth] is the source for hop[depth],
    // which is the target of hop[depth-1]. If the JoinOrderRule reorders hops such that multiple
    // hops expand from the same node (branching), the fused chain would incorrectly use the
    // previous hop's target as the source instead of the actual source variable.
    String expectedSource = chain.get(chainLen - 1).getSourceVariable(); // innermost source
    for (int i = chainLen - 1; i >= 0; i--) {
      final GAVExpandAll gav = chain.get(i);
      if (!expectedSource.equals(gav.getSourceVariable()))
        return null; // Non-linear chain — bail out
      expectedSource = gav.getTargetVariable();
    }

    // Relationship uniqueness: every variable of a clause a tracked hop belongs to must be bound inside the chain
    final Set<String> chainTrackingVars = new HashSet<>();
    for (final GAVExpandAll gav : chain)
      if (gav.getEdgeTrackingVar() != null)
        chainTrackingVars.add(gav.getEdgeTrackingVar());
    if (!chainTrackingVars.isEmpty())
      for (final Set<String> clauseVars : relVarsPerClause.values())
        if (!Collections.disjoint(clauseVars, chainTrackingVars) && !chainTrackingVars.containsAll(clauseVars))
          return null;

    // The fused chain emits only its own variables: the source and the hop targets. A variable a hop below it bound (the
    // chain's source rows come from there) and something downstream reads would be absent from every row it emits, so a
    // predicate over it - a pattern predicate such as NOT (c)<-[:HAS_TAG]-(t1) - saw an unbound variable (#9390). The
    // chain is left unfused then, and the hops run one by one with every variable in the row.
    final Set<String> chainVariables = new HashSet<>();
    chainVariables.add(chain.get(chainLen - 1).getSourceVariable());
    for (final GAVExpandAll gav : chain)
      if (gav.getTargetVariable() != null)
        chainVariables.add(gav.getTargetVariable());
    // a tracked hop's relationship binding is the chain's own too
    chainVariables.addAll(chainTrackingVars);
    if (readsPatternVariableOutside(usedVariables, chainVariables))
      return null;

    return chain;
  }

  /**
   * Splits {@code predicate} by the hop of a fused chain that binds the variables each top-level conjunct reads: entry
   * {@code d} holds the conjuncts decidable once the source and the targets of the first {@code d} hops are bound, the last
   * entry the ones decidable on the complete path only, a conjunct that reads no pattern variable among them. Null when
   * every conjunct is of the last kind.
   */
  private static BooleanExpression[] conjunctsByBindingDepth(final BooleanExpression predicate, final String sourceVariable,
      final String[] hopTargetVariables, final LogicalPlan logicalPlan) {
    final int chainLength = hopTargetVariables.length;
    final Map<String, Integer> depthOf = new HashMap<>();
    depthOf.put(sourceVariable, 0);
    for (int i = 0; i < chainLength; i++)
      if (hopTargetVariables[i] != null)
        depthOf.put(hopTargetVariables[i], i + 1);

    final List<BooleanExpression> conjuncts = new ArrayList<>();
    collectConjuncts(predicate, conjuncts);

    final BooleanExpression[] byDepth = new BooleanExpression[chainLength + 1];
    boolean early = false;
    for (final BooleanExpression conjunct : conjuncts) {
      final Set<String> reads = patternVariablesRead(conjunct, logicalPlan);
      int depth = -1;
      if (reads != null && !reads.isEmpty())
        for (final String variable : reads) {
          final Integer variableDepth = depthOf.get(variable);
          if (variableDepth == null) {
            depth = chainLength;
            break;
          }
          depth = Math.max(depth, variableDepth);
        }
      if (depth < 0)
        depth = chainLength;
      if (depth < chainLength)
        early = true;
      byDepth[depth] = byDepth[depth] == null ? conjunct :
          new LogicalExpression(LogicalExpression.Operator.AND, byDepth[depth], conjunct);
    }
    return early ? byDepth : null;
  }

  /**
   * Whether {@code used} names a node or relationship variable of the MATCH patterns that is not one of {@code chainVariables}. A
   * relationship counts as much as a node: an {@link EdgeIndexSeek} anchor binds one below the chain, which the fused chain would
   * not carry into its rows (issue #11481).
   */
  private boolean readsPatternVariableOutside(final Set<String> used, final Set<String> chainVariables) {
    // A segment's input row holds names of its own, which a chain that emits only its variables would not carry on
    if (segment != null)
      for (final String name : segment.boundNames())
        if (isReadOutside(name, used, chainVariables))
          return true;
    for (final MatchClause mc : matches()) {
      if (!mc.hasPathPatterns())
        continue;
      for (final PathPattern pathPattern : mc.getPathPatterns()) {
        // A path its operator binds. One assembled from its hops is made above the chain
        if ((pathPattern instanceof ShortestPathPattern || !LogicalPlan.isAssembled(pathPattern))
            && isReadOutside(pathPattern.getPathVariable(), used, chainVariables))
          return true;
        for (int i = 0; i <= pathPattern.getRelationshipCount(); i++) {
          if (isReadOutside(pathPattern.getNode(i).getVariable(), used, chainVariables))
            return true;
          if (i < pathPattern.getRelationshipCount())
            for (final String name : pathPattern.getRelationship(i).getBoundNames())
              if (isReadOutside(name, used, chainVariables))
                return true;
        }
      }
    }
    return false;
  }

  private static boolean isReadOutside(final String variable, final Set<String> used, final Set<String> chainVariables) {
    return variable != null && used.contains(variable) && !chainVariables.contains(variable);
  }

  /**
   * Marks intermediate GAVExpandAll operators for deferred vertex loading.
   * A variable is "intermediate" if no WHERE of the pattern and no later clause reads it -
   * it only serves as a stepping stone for further traversal.
   * Skipping the OLTP vertex load for these variables can save ~2μs per row.
   */
  private void applyDeferredVertexLoading(final PhysicalOperator rootOperator) {
    final Set<String> usedVariables = collectDownstreamVariables();

    // Any filter still standing in the plan is evaluated on the rows the expansions produce, so its
    // variables must stay materialized even when nothing downstream projects them (#5746).
    collectFilterVariables(rootOperator, usedVariables);

    // Walk the operator tree and mark GAVExpandAll operators for deferred loading
    // The root operator's target should NOT be deferred (it's the final output)
    markDeferredRecursive(rootOperator, usedVariables, true);
  }

  /**
   * Collects every variable the plan has to hand on: those the WHERE of its MATCH clauses reads, and those a clause after them may
   * read. A variable absent from this set is only a stepping stone for traversal: it needs no place in the row.
   * <p>
   * What the later clauses read is {@link MatchSegment}'s answer, for the whole statement as for one segment of it: every clause
   * is asked, and one whose reads cannot be listed (a write, a call, a clause type added later) counts as reading everything, so
   * that it costs speed and never a binding.
   */
  private Set<String> collectDownstreamVariables() {
    final Set<String> usedVariables = new HashSet<>();
    for (final LogicalPlan.NamedPath path : namedPaths)
      usedVariables.addAll(path.nodes());
    for (final MatchClause mc : matches()) {
      if (mc.hasWhereClause())
        addVariablesRead(mc.getWhereClause().getConditionExpression(), usedVariables);
      if (mc.hasPathPatterns())
        for (final PathPattern path : mc.getPathPatterns())
          for (final RelationshipPattern relationship : path.getRelationships()) {
            if (relationship instanceof QuantifiedPathPattern group) {
              addVariablesRead(CypherReferencedVariables.of(group.getInnerPattern()), usedVariables);
              addVariablesRead(group.getInnerWhere(), usedVariables);
            }
            // What a plan may test after the hop, when it reads another part of the pattern
            addVariablesRead(relationship.getWhereExpression(), usedVariables);
            for (final Object value : relationship.getProperties().values())
              if (value instanceof Expression expression)
                addVariablesRead(CypherReferencedVariables.of(expression), usedVariables);
          }
    }
    if (segment != null) {
      usedVariables.addAll(segment.readLater());
      return usedVariables;
    }
    if (statement.getWhereClause() != null)
      addVariablesRead(statement.getWhereClause().getConditionExpression(), usedVariables);
    // The optimizer plans every MATCH clause of the statement as one run: a statement with a later run is planned by segments
    for (final MatchSegment run : MatchSegment.of(statement))
      usedVariables.addAll(run.readLater());
    return usedVariables;
  }

  /** Adds the variables {@code condition} may read: every one the rows can bind when what it reads cannot be listed. */
  private void addVariablesRead(final BooleanExpression condition, final Set<String> names) {
    if (condition == null)
      return;
    names.addAll(WhereClause.collectVariables(condition));
    addVariablesRead(CypherReferencedVariables.of(condition), names);
  }

  private void addVariablesRead(final CypherReferencedVariables read, final Set<String> names) {
    if (read.isComplete())
      names.addAll(read.getNames());
    else if (segment != null) {
      names.addAll(segment.boundNames());
      names.addAll(MatchSegment.variablesOf(segment.matches()));
    } else
      names.addAll(MatchSegment.variablesOf(statement.getMatchClauses()));
  }

  /** Adds the variables read by every FilterOperator in the operator tree. */
  private static void collectFilterVariables(final PhysicalOperator op, final Set<String> vars) {
    if (op == null)
      return;
    if (op instanceof FilterOperator filter) {
      vars.addAll(WhereClause.collectVariables(filter.getPredicate()));
      collectFilterVariables(filter.getChild(), vars);
    } else if (op instanceof GAVExpandAll gav)
      collectFilterVariables(gav.getChild(), vars);
    else if (op instanceof GAVExpandInto gavInto)
      collectFilterVariables(gavInto.getChild(), vars);
  }

  private void markDeferredRecursive(final PhysicalOperator op, final Set<String> usedVariables, final boolean isRoot) {
    if (op instanceof GAVExpandAll) {
      final GAVExpandAll gav = (GAVExpandAll) op;
      if (!isRoot) {
        final String targetVar = gav.getTargetVariable();
        if (targetVar != null && !usedVariables.contains(targetVar))
          gav.setDeferTargetLoad(true);
      }
      if (gav.getChild() != null)
        markDeferredRecursive(gav.getChild(), usedVariables, false);
    } else if (op instanceof FilterOperator) {
      if (((FilterOperator) op).getChild() != null)
        markDeferredRecursive(((FilterOperator) op).getChild(), usedVariables, false);
    }
  }

  /**
   * Adds a label filter for the target vertex if the logical plan specifies a label.
   * This ensures that after relationship expansion, we only keep vertices of the correct type.
   *
   * @param logicalPlan the logical plan
   * @param rel         the logical relationship
   * @param input       the input operator
   *
   * @return operator with label filter applied (or original if no filter needed)
   */
  private PhysicalOperator addTargetLabelFilter(final LogicalPlan logicalPlan,
      final LogicalRelationship rel,
      final PhysicalOperator input) {
    // Determine the actual expand target variable (may differ from rel.getTargetVariable()
    // when the optimizer reverses traversal direction)
    final String expandTargetVariable;
    if (input instanceof GAVExpandAll)
      expandTargetVariable = ((GAVExpandAll) input).getTargetVariable();
    else if (input instanceof ExpandAll)
      expandTargetVariable = ((ExpandAll) input).getTargetVariable();
    else if (input instanceof VarLengthExpand)
      expandTargetVariable = ((VarLengthExpand) input).getTargetVariable();
    else
      expandTargetVariable = rel.getTargetVariable();

    // Look up the LogicalNode for the expand target variable. An anonymous target carries its label
    // just as a named one does - (a)-[:R]->(:Company) means the same as (a)-[:R]->(c:Company) - so it
    // must be looked up among all pattern nodes, not only the named ones.
    final LogicalNode targetNode = logicalPlan.getPatternNode(expandTargetVariable);

    if (targetNode == null || !targetNode.hasLabels())
      return input;

    final TargetLabels targetLabels = TargetLabels.of(targetNode.getLabels());

    // Push label filter directly into the expand operator for early filtering
    // instead of wrapping with a separate FilterOperator (avoids materializing
    // rows that will be immediately discarded)
    if (input instanceof GAVExpandAll) {
      ((GAVExpandAll) input).setTargetLabels(targetLabels);
      return input;
    }
    if (input instanceof ExpandAll) {
      ((ExpandAll) input).setTargetLabels(targetLabels);
      return input;
    }
    if (input instanceof VarLengthExpand) {
      ((VarLengthExpand) input).setTargetLabels(targetLabels);
      return input;
    }

    // Fallback: wrap with FilterOperator for other operator types
    final BooleanExpression labelFilter = new BooleanExpression() {
      @Override
      public boolean evaluate(final Result result,
          final CommandContext context) {
        final Object vertexObj = result.getProperty(expandTargetVariable);
        if (vertexObj instanceof Vertex) {
          final Vertex vertex = (Vertex) vertexObj;
          // the one definition of "carries the label": a virtual node (issue #12109) has no schema type to ask
          return targetLabels.matches(vertex);
        }
        return false;
      }

      @Override
      public String getText() {
        return "labels(" + expandTargetVariable + ") = ['" + targetLabels + "']";
      }
    };

    final long inputCardinality = input.getEstimatedCardinality();
    final double filterCost = inputCardinality * costModel.FILTER_COST_PER_ROW;
    final double totalCost = input.getEstimatedCost() + filterCost;

    return new FilterOperator(
        input,
        labelFilter,
        totalCost,
        inputCardinality
    );
  }

  /**
   * Applies all optimization rules to the plan.
   *
   * @param logicalPlan  the logical plan
   * @param physicalPlan the initial physical plan
   *
   * @return optimized physical plan
   */
  private PhysicalPlan applyOptimizationRules(final LogicalPlan logicalPlan, PhysicalPlan physicalPlan) {
    for (final OptimizationRule rule : rules) {
      if (rule.isApplicable(logicalPlan)) {
        physicalPlan = rule.apply(logicalPlan, physicalPlan);
      }
    }
    return physicalPlan;
  }

  public StatisticsProvider getStatisticsProvider() {
    return statisticsProvider;
  }

  public CostModel getCostModel() {
    return costModel;
  }

  public AnchorSelector getAnchorSelector() {
    return anchorSelector;
  }

  public List<OptimizationRule> getRules() {
    return rules;
  }
}
