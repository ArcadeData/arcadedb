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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.database.Identifiable;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MapExpression;
import com.arcadedb.query.opencypher.ast.MapProjectionExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.OrderByClause;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.PropertyReadExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.RemoveClause;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.ast.SimpleCypherStatement;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.executor.steps.SubqueryStep;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;

import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Decides where a query needs an eager read/write barrier: the openCypher rule that a query's reads must
 * not be affected by that same query's writes, which Neo4j implements by planting an {@code Eager}
 * operator between a write and a read it conflicts with.
 * <p>
 * The execution pipeline is a pull model, so a MATCH hands rows downstream while it is still enumerating -
 * and re-enumerates its pattern once per input row. A CREATE, MERGE or write procedure further down the
 * pipeline that adds a vertex or an edge the MATCH's pattern can match therefore adds rows to the
 * enumerations that have not run yet, and the query reports entities it created itself. Issue #7171 is
 * that bug seen from the outside: inserting empty {@code FOREACH} clauses into a query changed its row
 * count from 480 to 474, because an empty FOREACH happens to be eager with respect to a following read
 * (issue #6922) and so accidentally supplied the barrier the query was missing. 474 - the number of rows
 * the pattern matched before the query wrote anything - is the correct answer.
 * <p>
 * <b>What it tracks.</b> The analyzer accumulates the <i>shape</i> of everything read so far - the node
 * labels and relationship types the MATCH patterns can match, plus the two "matches anything" flags an
 * unlabelled node pattern and an untyped relationship pattern raise - and compares each write clause's
 * own shape against it. A MATCH is not the only clause that reads the graph once per row: so do the MATCH clauses of a
 * {@code CALL { ... }} body, the {@code EXISTS} / {@code COUNT} / {@code COLLECT} subqueries and the pattern predicates
 * and comprehensions of any clause, and their patterns join the same footprint (issue #11463). Comparing shapes is what
 * keeps the barrier off the shapes that do not need it:
 * {@code UNWIND range(1, 1000000) AS i CREATE (:Log {i: i})} reads nothing, and
 * {@code MATCH (a)-[:KNOWS]->(b) CREATE (a)-[:SCORED]->(b)} writes a type no pattern reads, so both keep
 * their streaming, bounded-memory profile. A write procedure is opaque - it can create anything - so it
 * conflicts with any read at all.
 * <p>
 * <b>A read of a label reads the types under it.</b> A node of a type that extends {@code A}, or of a label combination that
 * holds such a type, is a node of {@code A}, so the label a write gives a node is weighed with the types it extends and not by
 * its name only (see {@link #isAnyOf(String, Collection)}).
 * <p>
 * <b>Read state is never narrowed by a WITH.</b> Rows out of a MATCH still flow one at a time through a
 * plain {@code WITH n, m}, so the enumeration behind it is just as open as before; only a WITH that
 * aggregates genuinely drains its input, and that is the one boundary {@link #observeAggregationBoundary()}
 * resets on.
 * <p>
 * <b>A deletion is not weighed against the enumeration it runs under.</b> This barrier is about entities appearing under a
 * running enumeration, not disappearing from one: a DELETE can only take away rows a forward scan has usually
 * already passed, it carries its own dangling-reference guard for the shapes where that is not true
 * (issues #6491 and #7023, see {@code DeleteStep}), and making {@code MATCH (n:Big) DETACH DELETE n}
 * eager would hold every matched vertex in memory to buy nothing this issue can demonstrate. What it is weighed against is
 * the clause that comes after it (issue #14502): a read that starts after the DELETE ({@link #needsBarrierForDeletedReads}) must
 * not see the nodes the rows not pulled yet had not deleted, and a DELETE after a MERGE ({@link #needsBarrierAfterMerge(DeleteClause)})
 * must not remove what the MERGE of the next row looks up. The exception is a node that something else than the
 * enumeration found, which can be one it has not come to: a clause of a {@code CALL { ... }} body (issue #16290), or an expression such
 * as a pattern comprehension (issue #16295). See {@link #deletesNodeInFlight}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class CypherEagernessAnalyzer {
  private final Set<String> readNodeLabels         = new HashSet<>();
  private final Set<String> readRelationshipTypes  = new HashSet<>();
  private       boolean     anyRead                = false;
  private       boolean     readsAnyNodeLabel      = false;
  // The part of the above a scan can reach: a node that no label names and that starts its pattern (or is the whole of it). The end of
  // a relationship is met by walking an edge, so a node created with no relationship cannot be found through it
  private       boolean     scansAnyNodeLabel      = false;
  // The same two for a deletion, which a read through a bound variable does not conflict with: the node of the row has been read, so
  // the a of WHERE NOT (a)-[:R]->(:C) is no read of any node. The second one is a read that starts at such a node (issue #16290)
  private       boolean     readsAnyOtherNode      = false;
  private       boolean     scansAnyOtherNode      = false;
  // The labels among readNodeLabels that a MATCH reads, as opposed to an expression of another clause (issue #16295)
  private final Set<String> matchedNodeLabels      = new HashSet<>();
  private       boolean     foldsAMatch            = false;
  // The names bound ahead of the clause whose reads are being folded
  private       Set<String> boundInReads           = Set.of();
  private       boolean     readsAnyRelationshipType = false;
  // The mirror image, for a read that comes AFTER a write: the property keys written so far that no barrier has drained.
  private final Set<String> writtenPropertyKeys    = new HashSet<>();
  private       boolean     writesAnyPropertyKey   = false;
  // Whether a clause that changes the graph has run ahead of the current one with no barrier since: what a LIMIT must not cut short (#8826, #8827).
  private       boolean     writePending           = false;
  // Sticky, never cleared by a barrier: whether any clause that changes the graph precedes the current one.
  private       boolean     writeSeen              = false;
  // THE READ CALLS PLANNED SINCE THE LAST WRITE THAT STILL RUN FOR EVERY INPUT ROW UP FRONT, EACH AS WHAT MAKES IT RUN AS ITS ROWS
  // ARE READ: DONE WHEN A BARRIER IS PLANTED BEHIND THEM, DROPPED WHEN A WRITE IS PLANNED WITH NONE (SEE deferUntilBarrier)
  private       List<Runnable> readCallsAwaitingBarrier;
  // What the MERGE clauses planned since the last barrier match on: the property keys and labels of their patterns. A MERGE
  // runs its lookup once per row, so a later SET or REMOVE of one of them changes what the MERGE of the next row finds
  // (issue #10889).
  private final Set<String> mergeReadKeys          = new HashSet<>();
  private final Set<String> mergeReadLabels        = new HashSet<>();
  private       boolean     mergeReadsAnyKey       = false;
  private       boolean     mergeReadsAnyLabel     = false;
  // What a CREATE can add to the matches of those MERGE clauses (issue #14541): a path MERGE matches its relationships, so only
  // a relationship of one of its types (any type when one has none) can make it match more, and a single-node MERGE matches
  // the nodes of its labels (any node when it names none or computes them per row)
  private final Set<String> mergeReadTypes         = new HashSet<>();
  private       boolean     mergeReadsAnyType      = false;
  private final Set<String> mergeNodeLabels        = new HashSet<>();
  private       boolean     mergeReadsAnyNode      = false;
  // The keys among them a MERGE looks the entity it binds up by with the same key of another variable, (n {uuid: row.uuid}):
  // the entity variable, the key and the other variable. A SET n = row or SET n += row writes each such key with the value
  // the MERGE matched it by, so it changes no lookup: on every row the key already holds that value (issue #12640).
  private final Set<PropertyReadSite> mergeKeyPairs;
  // Whether a MERGE that runs once per row has been planned since the last barrier: a DELETE after it removes what the MERGE
  // of a later row looks up, which the MERGE of every row has to see first (issue #14502)
  private       boolean     mergePending           = false;
  // Whether a DELETE has been planned since the last barrier: a read that starts after it scans the entities the rows not pulled
  // yet had not deleted (issue #14502)
  private       boolean     deletePending          = false;
  // What the MERGE clauses that hand their rows out while they write planned since the last barrier create: one entry per node
  // pattern that is not a reference to a bound variable, and the relationship types. A MERGE after them looks the entities of its
  // pattern up once per row, so it finds only what the rows before it created (issue #14569). The CREATE clauses and the
  // CALL { ... } bodies that run once per row add to it as well, and a MATCH after any of them is weighed against it (issue #14496)
  private final CreatedEntities      created = new CreatedEntities();
  // The same for the bodies of the CALL { ... } IN TRANSACTIONS clauses, null when there is none. Such a call hands its rows on batch by
  // batch, as they commit, and a body after it reads what the batches so far committed: the MATCH of a body is not weighed against them
  private       CreatedEntities      batchCreated;
  // The types among them that belong to a MERGE, which looks its relationships up besides creating them (issue #16291)
  private final Set<String>          lookedUpRelationshipTypes;
  // The property reads of the clauses planned since the last barrier that evaluate an expression per row (a WITH, an UNWIND,
  // the right-hand side of a SET, ...): a later write of one of those keys runs for one row before the read of the next row
  // (issue #11005). A MATCH's own pattern and WHERE are not among them, see observeClause()
  private final Set<PropertyReadSite> pendingPropertyReads;
  // The property reads of the patterns and WHERE of the MATCH clauses planned since the last barrier: they select which entities a
  // row binds, so only a write that NAMES their key conflicts (an opaque map write is left streaming, see observeClause(), and
  // issue #11173)
  private final Set<PropertyReadSite> pendingMatchReads;
  // The variables the clauses planned since the last barrier read the labels or the identity of per row (labels(n), n:L,
  // elementId(n), ...), a null element for a read through an expression or a name bound locally. A label write rewrites the
  // vertex under another type, so it changes both, and the read of a later row runs after the write of an earlier one (issue
  // #13655). A MATCH's own pattern and WHERE are not among them: they are reads in flight, which anyRead already weighs
  private final Set<String>           pendingLabelReads;
  // The variables bound to a different entity on every row: a write through one of them cannot reach a read of another row
  private final Set<String> rowUniqueVariables;
  // The variables known never to hold a record (a LOAD CSV row, an UNWIND of a literal list): no record
  // write can change what a read of one of them answers
  private final Set<String> nonRecordVariables;
  // The variables a WITH bound to a property of a variable that cannot hold a record ({@code WITH row, row.id AS id}), to the
  // variable and the key: a lookup by one of them reads the same value as that property (issue #11230)
  private final Map<String, String[]> projectedProperties;
  // The parameters of the execution being planned, or null: an UNWIND of a parameter that holds no record binds a variable no
  // record write can change, as an UNWIND of a literal list does (issue #12640)
  private final Map<String, Object> parameters;
  // The schema of the database the statement runs on, or null: it says which labels a node of a given label holds besides it
  private final Schema              schema;
  // Whether observeClause() collects anything: what it collects is read only to weigh a property write against, and a statement
  // with no write clause has none, so for it the walk of every clause's expressions is pure planning cost (issue #11323)
  private final boolean             tracksPropertyReads;

  // The functions that answer from the identity or the shape of the entity they are handed (its id, its type, the ends of a
  // relationship, the elements of a path) and never from the value of a property: a property write cannot change what they answer.
  // A function that gains an overload reading a property (or any value of the entity's content) must leave this list
  private static final Set<String> CONTENT_FREE_FUNCTIONS = Set.of("id", "elementid", "labels", "type", "startnode", "endnode", "nodes",
      "relationships", "length", "size", "head", "last", "tail", "coalesce", "isempty", "exists");

  // The functions that answer a scalar and never the entity they are handed: a procedure handed their answer holds no entity
  private static final Set<String> SCALAR_FUNCTIONS = Set.of("id", "elementid", "labels", "type", "length", "size", "isempty", "exists");

  /** An analyzer that weighs every write it is asked about: the shape of a statement it is not told about. */
  public CypherEagernessAnalyzer() {
    this(true, null, null);
  }

  private CypherEagernessAnalyzer(final boolean tracksPropertyReads, final Map<String, Object> parameters, final Schema schema) {
    this.tracksPropertyReads = tracksPropertyReads;
    this.parameters = parameters;
    this.schema = schema;
    // Only observeClause() adds to these: an analyzer that tracks nothing shares the empty collections, which read as empty
    // and clear as a no-op, instead of allocating five per planning (issue #11323)
    if (tracksPropertyReads) {
      pendingPropertyReads = new HashSet<>();
      pendingMatchReads = new HashSet<>();
      pendingLabelReads = new HashSet<>();
      rowUniqueVariables = new HashSet<>();
      nonRecordVariables = new HashSet<>();
      projectedProperties = new HashMap<>();
      mergeKeyPairs = new HashSet<>();
      lookedUpRelationshipTypes = new HashSet<>();
    } else {
      pendingPropertyReads = Collections.emptySet();
      pendingMatchReads = Collections.emptySet();
      pendingLabelReads = Collections.emptySet();
      rowUniqueVariables = Collections.emptySet();
      nonRecordVariables = Collections.emptySet();
      projectedProperties = Collections.emptyMap();
      mergeKeyPairs = Collections.emptySet();
      lookedUpRelationshipTypes = Collections.emptySet();
    }
  }

  /**
   * The analyzer for planning {@code statement}. A read-only statement asks no {@code needsBarrierForPropertyWrites} question,
   * so its analyzer skips the per-clause property-read walk of {@link #observeClause}: an indexed point lookup planned on every
   * execution paid about 1.2 KB and 13% of its time for it (issue #11323).
   *
   * @param parameters the parameters of the execution being planned, or null when the plan does not depend on them
   * @param schema     the schema of the database the statement runs on, or null to weigh the labels by their names only
   */
  public static CypherEagernessAnalyzer forStatement(final CypherStatement statement, final Map<String, Object> parameters,
      final Schema schema) {
    return new CypherEagernessAnalyzer(statement == null || !statement.isReadOnly(), parameters, schema);
  }

  /**
   * A property read: the variable it reads through (null when not known) and the key (null when any key). {@code pair} names the
   * variable the other side of an equality {@code a.k = b.k} (or of an inline {@code (a {k: b.k})}) reads through, when both
   * sides read the same key: the two reads then hold the same value on every row, which is what lets an opaque write of
   * {@code b} onto {@code a} leave the lookup alone (issue #11230).
   */
  private record PropertyReadSite(String variable, String key, String pair) {
    private PropertyReadSite(final String variable, final String key) {
      this(variable, key, null);
    }
  }

  /**
   * A node pattern a MERGE creates when it finds no match: its labels (null when it has none or computes them per row, which a
   * lookup of any label can find) and the property keys it is merged by when the MERGE is a single node pattern, or null when the
   * node is one of a longer pattern or its map is a parameter. {@code lookedUp} tells the node of a single-node MERGE of the
   * statement, which every row looks up by its labels, from one that is only created or that is found through a relationship.
   */
  private record MergedNode(Set<String> labels, Set<String> upsertKeys, boolean lookedUp) {
  }

  /** What clauses planned since the last barrier create. The collections are allocated by the first creation. */
  private static final class CreatedEntities {
    private List<MergedNode> nodes             = List.of();
    private Set<String>      relationshipTypes = Set.of();
    private boolean          anyRelationshipType;

    private void addNode(final MergedNode node) {
      if (nodes.isEmpty())
        nodes = new ArrayList<>();
      nodes.add(node);
    }

    private void addRelationshipTypes(final Collection<String> types) {
      if (relationshipTypes.isEmpty())
        relationshipTypes = new HashSet<>();
      relationshipTypes.addAll(types);
    }

    private boolean isEmpty() {
      return nodes.isEmpty() && relationshipTypes.isEmpty() && !anyRelationshipType;
    }

    private void clear() {
      nodes = List.of();
      relationshipTypes = Set.of();
      anyRelationshipType = false;
    }
  }

  /**
   * Folds one MATCH (or OPTIONAL MATCH) clause into the read footprint. A node pattern with no static and
   * no dynamic label matches every vertex, and a relationship pattern with no type matches every edge, so
   * either raises the corresponding "matches anything" flag rather than contributing a name; a dynamic
   * label ({@code (n:$(expr))}) is not known until the row is evaluated and counts the same way.
   */
  public void observeRead(final MatchClause matchClause) {
    observeRead(matchClause, Set.of());
  }

  /**
   * @param boundVariables the names bound before the clause runs, null when there are none
   */
  public void observeRead(final MatchClause matchClause, final Set<String> boundVariables) {
    if (matchClause == null)
      return;
    boundInReads = boundVariables == null ? Set.of() : boundVariables;
    foldsAMatch = true;
    if (!tracksPropertyReads) {
      // a read-only statement asks no barrier question, so it skips the walk of the expressions below (issue #11323)
      for (final PathPattern pathPattern : matchClause.getPathPatterns())
        observeReadPattern(pathPattern, boundInReads::contains, false);
      return;
    }
    // The walk hands over the clause's own patterns and, besides them, what its WHERE and its inline predicates read through an
    // EXISTS / COUNT / COLLECT subquery or a pattern predicate (issue #11463)
    final GraphReadCollector reads = collectorFor(List.of());
    // a node of several patterns has the label any one of them names
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      for (final NodePattern node : pathPattern.getNodes())
        if (node.hasLabels() && !node.hasDynamicLabels())
          reads.bind(node);
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      CypherExpressionWalker.walk(pathPattern, reads);
    if (matchClause.hasWhereClause() && matchClause.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(matchClause.getWhereClause().getConditionExpression(), reads);
  }

  /**
   * @param bound  tells the names that were bound, and their nodes read, before the pattern
   * @param walked whether the pattern is repeated inside another one, so its nodes are reached by walking relationships
   */
  private void observeReadPattern(final PathPattern pathPattern, final Predicate<String> bound, final boolean walked) {
    anyRead = true;
    boolean first = true;
    boolean anyOther = false;
    boolean anchored = walked;
    for (final NodePattern node : pathPattern.getNodes()) {
      if (node.getVariable() != null && bound.test(node.getVariable()) || node.hasLabels() && !node.hasDynamicLabels())
        anchored = true;
      else
        anyOther = true;
      if (node.hasDynamicLabels() || !node.hasLabels()) {
        readsAnyNodeLabel = true;
        if (first)
          scansAnyNodeLabel = true;
      } else {
        readNodeLabels.addAll(node.getLabels());
        if (foldsAMatch)
          matchedNodeLabels.addAll(node.getLabels());
      }
      first = false;
    }
    readsAnyOtherNode |= anyOther;
    scansAnyOtherNode |= anyOther && !anchored;
    for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
      if (relationship instanceof QuantifiedPathPattern group) {
        // the group is one untyped placeholder hop of its enclosing pattern: what it reads is the pattern it repeats
        if (group.getInnerPattern() != null)
          observeReadPattern(group.getInnerPattern(), bound, true);
        continue;
      }
      // the nodes between the ends of a variable-length relationship can be any
      readsAnyOtherNode |= relationship.isVariableLength();
      if (!relationship.hasTypes())
        readsAnyRelationshipType = true;
      else
        readRelationshipTypes.addAll(relationship.getTypes());
    }
  }

  /**
   * Folds into the read footprint every graph read a clause makes besides the patterns of an outer MATCH, which
   * {@link #observeRead(MatchClause)} folds: the MATCH clauses of a {@code CALL { ... }} body at any depth, the bodies of the
   * {@code EXISTS} / {@code COUNT} / {@code COLLECT} subqueries, the pattern predicates and the pattern comprehensions of its
   * expressions. Each of them runs once per row the clause receives, exactly as a MATCH re-enumerates its pattern once per row,
   * so a later CREATE or MERGE of what they match changes what they answer for the rows not yet pulled: issue #11463, where a
   * {@code COUNT { MATCH (:l2 ..) }} in a CALL body was not seen, the later {@code MERGE (:l2 ..)} streamed behind it, and the
   * rows of the second pull batch were filtered out by the node the first batch had merged (100 rows instead of 121).
   * <p>
   * The patterns a CREATE or a MERGE writes are not reads of this footprint: a MERGE's own lookup is weighed by
   * {@link #observeMergeRead} against the writes that can change it, and counting it here would plant a barrier between every
   * pair of upserting MERGE clauses of a bulk load.
   */
  private void observeEmbeddedReads(final ClauseEntry entry) {
    if (entry.getType() != ClauseEntry.ClauseType.MATCH)
      CypherExpressionWalker.walk(entry, collectorFor(ownWritePatterns(entry)));
  }

  /** A new one for each walk: it keeps the names the patterns of that walk bind, which the next clause does not have. */
  private GraphReadCollector collectorFor(final List<PathPattern> writePatterns) {
    return new GraphReadCollector(writePatterns, null);
  }

  /** The patterns a clause writes, as opposed to the patterns its expressions read. */
  private static List<PathPattern> ownWritePatterns(final ClauseEntry entry) {
    return switch (entry.getType()) {
      case CREATE -> {
        final List<PathPattern> created = ((CreateClause) entry.getClause()).getPathPatterns();
        yield created != null ? created : List.of();
      }
      case MERGE -> {
        final PathPattern merged = ((MergeClause) entry.getClause()).getPathPattern();
        yield merged != null ? List.of(merged) : List.of();
      }
      default -> List.of();
    };
  }

  /**
   * Folds every pattern the walk reaches into the read footprint, but the write patterns of the clause it is collecting for.
   * Entering a clause of a nested statement (a CALL body, a body of a FOREACH) re-binds it to the write patterns of that
   * clause, so the CREATE of a CALL body is not taken for a read while the MATCH next to it is.
   */
  private final class GraphReadCollector implements CypherExpressionWalker.Visitor {
    private final List<PathPattern> writePatterns;
    // The nodes the patterns walked so far have bound, besides boundInReads: null until there is one
    private       Set<String>       bound;

    private GraphReadCollector(final List<PathPattern> writePatterns, final Set<String> bound) {
      this.writePatterns = writePatterns;
      this.bound = bound;
    }

    private void bind(final NodePattern node) {
      if (node.getVariable() == null)
        return;
      if (bound == null)
        bound = new HashSet<>();
      bound.add(node.getVariable());
    }

    private boolean isBound(final String name) {
      return bound != null && bound.contains(name) || boundInReads.contains(name);
    }

    @Override
    public void visit(final Expression expression) {
      // only the patterns matter
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      for (final PathPattern written : writePatterns)
        if (written == pattern)
          return;
      observeReadPattern(pattern, this::isBound, false);
      for (final NodePattern node : pattern.getNodes())
        bind(node);
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      // what the nested statement binds is not bound behind it
      return scoped();
    }

    @Override
    public CypherExpressionWalker.Visitor forPatternComprehension() {
      return scoped();
    }

    private GraphReadCollector scoped() {
      return new GraphReadCollector(writePatterns, bound == null ? null : new HashSet<>(bound));
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      final List<PathPattern> written = ownWritePatterns(entry);
      return written.isEmpty() && writePatterns.isEmpty() ? this : new GraphReadCollector(written, bound);
    }
  }

  /**
   * Clears the read footprint at a WITH that aggregates. An aggregation cannot emit its first row before it
   * has consumed its last input one, so every enumeration feeding it is closed by the time a clause after it
   * runs - the one place in the pipeline where that is provably true.
   */
  public void observeAggregationBoundary() {
    clearReadFootprint();
  }

  /**
   * Clears the read footprint once a barrier has actually been planted. The barrier drains everything
   * upstream of it, so the enumerations that made the following write conflict are closed before that write
   * runs, and a second write behind it needs no barrier of its own: {@code MATCH (n:A) CREATE (:A) CREATE
   * (:A)} plants one, not two. A later MATCH re-opens an enumeration and {@link #observeRead} records it
   * again, so nothing that does need a barrier loses one.
   */
  public void observeBarrier() {
    clearReadFootprint();
    if (readCallsAwaitingBarrier != null) {
      // The barrier drains the calls behind it for every row before the write it was planted for: they need not run up front
      for (final Runnable streaming : readCallsAwaitingBarrier)
        streaming.run();
      readCallsAwaitingBarrier = null;
    }
  }

  /**
   * Remembers a {@code CALL} of a procedure that only reads, planned with a write clause somewhere after it (issue #15421). A
   * procedure is opaque: it may read anything, and openCypher has it read for every row before a later clause writes. The call
   * gets that by running for every input row before it hands on its first row, which holds the rows of every invocation at
   * once, under no heap limit. When a barrier is planted before the next write is planned, the barrier is what gives it, with
   * the rows it holds under both heap limits: {@code streaming} is then run, and makes the call run as its rows are read. When
   * the write is planned with no barrier, the call keeps running up front.
   */
  public void deferUntilBarrier(final Runnable streaming) {
    if (readCallsAwaitingBarrier == null)
      readCallsAwaitingBarrier = new ArrayList<>(2);
    readCallsAwaitingBarrier.add(streaming);
  }

  private void clearReadFootprint() {
    readNodeLabels.clear();
    matchedNodeLabels.clear();
    readRelationshipTypes.clear();
    anyRead = false;
    readsAnyNodeLabel = false;
    scansAnyNodeLabel = false;
    readsAnyOtherNode = false;
    scansAnyOtherNode = false;
    readsAnyRelationshipType = false;
    writtenPropertyKeys.clear();
    writesAnyPropertyKey = false;
    writePending = false;
    mergeReadKeys.clear();
    mergeReadLabels.clear();
    mergeReadsAnyKey = false;
    mergeReadsAnyLabel = false;
    mergeReadTypes.clear();
    mergeReadsAnyType = false;
    mergeNodeLabels.clear();
    mergeReadsAnyNode = false;
    mergeKeyPairs.clear();
    mergePending = false;
    deletePending = false;
    created.clear();
    batchCreated = null;
    lookedUpRelationshipTypes.clear();
    pendingPropertyReads.clear();
    pendingMatchReads.clear();
    pendingLabelReads.clear();
  }

  /**
   * Folds what a MERGE matches on into the footprint {@link #needsBarrierAfterMerge(SetClause)} weighs a later write
   * against: the keys of its inline property maps (a bare-parameter map reads keys it cannot name) and its node labels (a
   * dynamic label any label). Called only for a MERGE that can receive more than one row: one that starts the statement
   * runs its lookup once, so no later write can change what it finds.
   */
  public void observeMergeRead(final MergeClause mergeClause) {
    if (mergeClause == null || mergeClause.getPathPattern() == null)
      return;
    mergePending = true;
    final PathPattern pathPattern = mergeClause.getPathPattern();
    // The keys the MERGE's own ON CREATE SET / ON MATCH SET writes between the lookup and a SET after the MERGE: such a key no
    // longer holds the value it was matched by when that SET runs, so it pairs with nothing. Null when an action writes keys
    // the planner cannot name (a whole map, a computed key), which leaves no key paired.
    final Set<String> actionWrittenKeys = tracksPropertyReads ? actionWrittenKeys(mergeClause) : Set.of();
    // The entity a MERGE binds itself: the node of a single-node pattern (the validator refuses one bound before) and the
    // relationships of a path (MERGE cannot reuse a bound relationship). A bound endpoint of a path is only filtered by its map.
    final boolean singleNode = pathPattern.isSingleNode();
    for (final NodePattern node : pathPattern.getNodes()) {
      observeMergeReadKeys(singleNode ? node.getVariable() : null, node.getProperties(), node.getPropertiesParameterName(),
          actionWrittenKeys);
      if (node.hasDynamicLabels())
        mergeReadsAnyLabel = true;
      else if (node.hasLabels())
        mergeReadLabels.addAll(node.getLabels());
      if (singleNode) {
        if (node.hasDynamicLabels() || !node.hasLabels())
          mergeReadsAnyNode = true;
        else
          mergeNodeLabels.addAll(node.getLabels());
      }
    }
    for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
      observeMergeReadKeys(relationship.getVariable(), relationship.getProperties(), relationship.getPropertiesParameterName(),
          actionWrittenKeys);
      if (relationship.hasTypes())
        mergeReadTypes.addAll(relationship.getTypes());
      else
        mergeReadsAnyType = true;
    }
  }

  /**
   * The property keys the {@code ON CREATE SET} and {@code ON MATCH SET} actions of {@code mergeClause} write, through any
   * variable, or null when one of them writes keys the planner cannot name: {@code SET n = map}, {@code SET n += expr}, a
   * computed key or an expression target.
   */
  private static Set<String> actionWrittenKeys(final MergeClause mergeClause) {
    if (!mergeClause.hasOnCreateSet() && !mergeClause.hasOnMatchSet())
      return Set.of();
    final Set<String> keys = new HashSet<>();
    for (final SetClause action : new SetClause[] { mergeClause.getOnCreateSet(), mergeClause.getOnMatchSet() }) {
      if (action == null)
        continue;
      for (final SetClause.SetItem item : action.getItems()) {
        switch (item.getType()) {
        case PROPERTY -> {
          if (item.getKeyExpression() != null || item.getTargetExpression() != null || item.getProperty() == null)
            return null;
          keys.add(item.getProperty());
        }
        case MERGE_MAP -> {
          if (!(item.getValueExpression() instanceof MapExpression map) || item.getTargetExpression() != null)
            return null;
          keys.addAll(map.getEntries().keySet());
        }
        case REPLACE_MAP -> {
          return null;
        }
        default -> {
          // a label write changes no property
        }
        }
      }
    }
    return keys;
  }

  /**
   * @param variable          the variable of the entity the MERGE binds by these keys, or null when the pattern element only
   *                          filters an entity bound before
   * @param actionWrittenKeys the keys the MERGE's own actions write, which pair with nothing, or null when they may write any
   */
  private void observeMergeReadKeys(final String variable, final Map<String, Object> properties, final String parameterName,
      final Set<String> actionWrittenKeys) {
    if (parameterName != null)
      mergeReadsAnyKey = true;
    else if (properties != null)
      for (final Map.Entry<String, Object> entry : properties.entrySet()) {
        mergeReadKeys.add(entry.getKey());
        if (tracksPropertyReads && variable != null && actionWrittenKeys != null && !actionWrittenKeys.contains(entry.getKey())
            && entry.getValue() instanceof PropertyAccessExpression access
            && entry.getKey().equals(access.getPropertyName()) && !variable.equals(access.getVariableName()))
          mergeKeyPairs.add(new PropertyReadSite(variable, entry.getKey(), access.getVariableName()));
      }
  }

  /**
   * True when a SET needs the barrier in FRONT of it because it writes a property key or a label a MERGE before it matches
   * on. Cypher runs the MERGE for every row before the SET runs for any of them (Neo4j plants its {@code Eager} between the
   * two); streamed, the MERGE of the second row already sees the SET of the first, so
   * {@code UNWIND [1, 2] AS x MERGE (n:Item {id: 1, key: 'v'}) SET n.key = null} created two nodes, and a {@code WITH}
   * between the two clauses brought it back to one only as long as the input fit one pull batch (issue #10889).
   * <p>
   * A whole-map write ({@code SET n = map}, {@code SET n += expr}) or a key computed per row writes keys the planner
   * cannot name, and counts as writing every key; a {@code SET n += {..}} literal writes exactly its keys. The exception is
   * the upsert of a bulk load, {@code UNWIND $rows AS row MERGE (n:L {uuid: row.uuid}) SET n = row}: when every key the
   * MERGE clauses read is one the MERGE looked {@code n} up by with the same key of {@code row}, the map write gives each of
   * them the value it already holds, so it changes nothing a MERGE of another row can find (issue #12640).
   */
  public boolean needsBarrierAfterMerge(final SetClause setClause) {
    return needsBarrierAfterMerge(setClause, true);
  }

  /**
   * @param sameScope whether the SET runs in the scope of the MERGE clauses, where a variable names the entity the MERGE bound
   *                  and {@link #mergeKeyPairs} applies; a FOREACH or a CALL body can shadow either side of a pair
   */
  private boolean needsBarrierAfterMerge(final SetClause setClause, final boolean sameScope) {
    if (setClause == null || !mergeReadsAnything())
      return false;
    for (final SetClause.SetItem item : setClause.getItems()) {
      switch (item.getType()) {
      case PROPERTY -> {
        if (mergeReadsKey(item.getKeyExpression() != null ? null : item.getProperty()))
          return true;
      }
      case MERGE_MAP -> {
        if (item.getValueExpression() instanceof MapExpression map) {
          for (final String key : map.getEntries().keySet())
            if (mergeReadsKey(key))
              return true;
        } else if (mergeReadsKey(null) && !(sameScope && rewritesMergeKeysUnchanged(item)))
          return true;
      }
      case REPLACE_MAP -> {
        // replaces the whole map, so every key the MERGE reads is either rewritten or removed
        if (mergeReadsKey(null) && !(sameScope && rewritesMergeKeysUnchanged(item)))
          return true;
      }
      case LABELS -> {
        if (mergeReadsLabel(item.getLabels(), item.hasLabelExpressions()))
          return true;
      }
      }
    }
    return false;
  }

  /**
   * Whether a map write {@code SET n = row} / {@code SET n += row} writes every key a MERGE reads with the value it holds: each
   * such key is one a MERGE looked {@code n} up by as {@code k: row.k}. A key it does not pair could be removed or rewritten on
   * {@code n}, which another MERGE may be looking for.
   */
  private boolean rewritesMergeKeysUnchanged(final SetClause.SetItem item) {
    final String variable = item.getVariable();
    final String map = mapVariable(item.getValueExpression());
    if (mergeReadsAnyKey || variable == null || map == null || item.getKeyExpression() != null || item.getTargetExpression() != null)
      return false;
    for (final String key : mergeReadKeys)
      if (!mergeKeyPairs.contains(new PropertyReadSite(variable, key, map)))
        return false;
    return true;
  }

  /** The REMOVE counterpart of {@link #needsBarrierAfterMerge(SetClause)}. */
  public boolean needsBarrierAfterMerge(final RemoveClause removeClause) {
    if (removeClause == null || !mergeReadsAnything())
      return false;
    for (final RemoveClause.RemoveItem item : removeClause.getItems()) {
      if (item.getType() == RemoveClause.RemoveItem.RemoveType.PROPERTY) {
        if (mergeReadsKey(item.getKeyExpression() != null ? null : item.getProperty()))
          return true;
      } else if (mergeReadsLabel(item.getLabels(), item.hasLabelExpressions()))
        return true;
    }
    return false;
  }

  /**
   * A MERGE whose {@code ON CREATE SET} / {@code ON MATCH SET} writes what an earlier MERGE matches on: see
   * {@link #needsBarrierAfterMerge(SetClause)}. A MERGE action writing what its own MERGE matches on is not a conflict: it
   * is part of that MERGE, applied row by row.
   */
  public boolean needsBarrierAfterMerge(final MergeClause mergeClause) {
    return mergeClause != null && (needsBarrierAfterMerge(mergeClause.getOnCreateSet(), false)
        || needsBarrierAfterMerge(mergeClause.getOnMatchSet(), false));
  }

  /**
   * True when a DELETE needs the barrier in FRONT of it: a MERGE that runs once per row stands before it, with no barrier since.
   * Cypher runs the MERGE for every row before the DELETE runs for any of them, and the pull model hands the rows over in
   * batches. Streamed, the MERGE of a later row looks up what the DELETE of an earlier one removed and creates it again
   * ({@code UNWIND [1, 2, 3] AS i MERGE (a:A)-[r:R]->(b:B) DELETE r} left 6 nodes where Neo4j leaves 2), or binds a node the row
   * before deleted and fails (issue #14502). What a DELETE removes is not named by a label the planner can compare, so any
   * DELETE that deletes something conflicts with the MERGE it follows.
   */
  public boolean needsBarrierAfterMerge(final DeleteClause deleteClause) {
    return mergePending && deleteClause != null && !deleteClause.isEmpty();
  }

  /**
   * Records that a DELETE has been planned and no barrier has drained it since, for {@link #needsBarrierForDeletedReads}.
   */
  public void observeDeletion(final DeleteClause deleteClause) {
    if (deleteClause != null && !deleteClause.isEmpty())
      deletePending = true;
  }

  /**
   * Records that a {@code CALL { ... }} body that deletes has been planned, for {@link #needsBarrierForDeletedReads}: the body runs
   * once per row, so a read after it scans the entities the bodies of the rows not pulled yet had not deleted (issue #15226).
   */
  public void observeSubqueryDeletion() {
    deletePending = true;
  }

  /**
   * True when a MATCH needs the barrier in FRONT of it: a DELETE stands before it, with no barrier since, and the MATCH starts a
   * read of its own. It opens its scan for the first row it receives and keeps that candidate list for every other row, so
   * streamed, it still reads the entities the rows not pulled yet had not deleted: {@code MATCH (a:A) DETACH DELETE a WITH a
   * MATCH (b:A) RETURN count(*)} answered 12500 rows over 250 nodes where Neo4j answers none (issue #14502). A MATCH that names
   * nothing but nodes already bound reads no more than the rows carry, and conflicts with nothing.
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForDeletedReads(final MatchClause matchClause, final Set<String> boundVariables) {
    if (!deletePending || matchClause == null)
      return false;
    final DeletedReadDetector detector = new DeletedReadDetector(boundVariables, List.of(), new boolean[1]);
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      CypherExpressionWalker.walk(pathPattern, detector);
    if (matchClause.hasWhereClause() && matchClause.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(matchClause.getWhereClause().getConditionExpression(), detector);
    return detector.found[0];
  }

  /**
   * True when a clause of any kind needs the barrier in FRONT of it because it reads the graph once per row while a DELETE before it,
   * with no barrier since, has not run for every row yet. A MATCH is not the only clause that does ({@link
   * #needsBarrierForDeletedReads(MatchClause, Set)}): so do the MATCH clauses of a {@code CALL { ... }} body, the {@code EXISTS} /
   * {@code COUNT} / {@code COLLECT} subqueries, the pattern predicates and comprehensions of any expression, and the lookup of a
   * MERGE. Cypher runs the DELETE for every row before any of them starts, Neo4j plants its {@code Eager} there; streamed in pull
   * batches, {@code MATCH (a:A) DETACH DELETE a WITH a RETURN sum(COUNT { MATCH (b:A) })} answered 5000 over 250 nodes where Neo4j
   * answers 0 (issue #15226).
   * <p>
   * The patterns a CREATE writes are not reads. A pattern that names nothing but nodes already bound, with no relationship, reads
   * no more than the rows carry and needs no barrier: {@code MATCH (n) DETACH DELETE n RETURN count(*)} keeps streaming. A
   * {@code CALL} body sees only the names it imports, so the outer bindings it does not import are not bound in it.
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForDeletedReads(final ClauseEntry entry, final Set<String> boundVariables) {
    if (!deletePending || entry == null)
      return false;
    final DeletedReadDetector detector = new DeletedReadDetector(boundVariables, createdPatterns(entry), new boolean[1]);
    if (entry.getType() == ClauseEntry.ClauseType.WITH) {
      final WithClause withClause = entry.getTypedClause();
      for (final ReturnClause.ReturnItem item : withClause.getItems())
        CypherExpressionWalker.walk(item.getExpression(), detector);
      // the WHERE, ORDER BY, SKIP and LIMIT of an aggregating WITH run once the aggregation has read every row: only its items are
      // evaluated per row, the arguments of its aggregations included. Those of any other WITH see the names bound before it as
      // well as the ones it projects, the scope WithStep evaluates them against
      if (!withClause.hasAggregations()) {
        final Set<String> visible = new HashSet<>(detector.boundVariables);
        visible.addAll(detector.boundPast(entry));
        final DeletedReadDetector projected = new DeletedReadDetector(visible, List.of(), detector.found);
        if (withClause.getWhereClause() != null)
          CypherExpressionWalker.walk(withClause.getWhereClause().getConditionExpression(), projected);
        final OrderByClause orderBy = withClause.getOrderByClause();
        if (orderBy != null && orderBy.getItems() != null)
          for (final OrderByClause.OrderByItem item : orderBy.getItems())
            CypherExpressionWalker.walk(item.getExpressionAST(), projected);
        // SKIP and LIMIT are evaluated against an empty row, once the WITH has pulled its input
        final DeletedReadDetector unbound = new DeletedReadDetector(Set.of(), List.of(), detector.found);
        CypherExpressionWalker.walk(withClause.getSkip(), unbound);
        CypherExpressionWalker.walk(withClause.getLimit(), unbound);
      }
      return detector.found[0];
    }
    CypherExpressionWalker.walk(entry, detector);
    return detector.found[0];
  }

  /**
   * {@link #needsBarrierForDeletedReads(ClauseEntry, Set)} for what a statement evaluates per row after its last clause: the items
   * of its RETURN, its statement-level WHERE and its ORDER BY. A top-k sort (an ORDER BY with a LIMIT) evaluates its key as each
   * row arrives, while the DELETE of the rows not pulled yet is still to come.
   *
   * @param boundVariables the names bound when the RETURN runs
   */
  public boolean needsBarrierForDeletedReadsInReturn(final CypherStatement statement, final Set<String> boundVariables) {
    if (!deletePending || statement == null)
      return false;
    final DeletedReadDetector detector = new DeletedReadDetector(boundVariables, List.of(), new boolean[1]);
    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause != null)
      for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
        CypherExpressionWalker.walk(item.getExpression(), detector);
    final WhereClause where = statement.getWhereClause();
    if (where != null && where.getConditionExpression() != null)
      CypherExpressionWalker.walk(where.getConditionExpression(), detector);
    // the ORDER BY of an aggregating RETURN sorts the groups, once the aggregation has read every row
    final OrderByClause orderBy = statement.getOrderByClause();
    if (orderBy != null && orderBy.getItems() != null && (returnClause == null || !returnClause.hasAggregations()))
      for (final OrderByClause.OrderByItem item : orderBy.getItems())
        CypherExpressionWalker.walk(item.getExpressionAST(), detector);
    return detector.found[0];
  }

  /** The patterns a CREATE clause writes: what it creates is not read. */
  private static List<PathPattern> createdPatterns(final ClauseEntry entry) {
    if (entry.getType() != ClauseEntry.ClauseType.CREATE)
      return List.of();
    final List<PathPattern> created = ((CreateClause) entry.getClause()).getPathPatterns();
    return created != null ? created : List.of();
  }

  /**
   * Finds a pattern that reads more of the graph than the bound nodes its row carries: one with a relationship, or with a node no
   * bound name refers to. Entering a clause of a nested statement re-binds it to the patterns that clause creates and to the names
   * bound past it (the projection of a {@code WITH}, the variable of an {@code UNWIND}), and entering a {@code CALL} body to the
   * names the body imports. The one-element array is shared by every detector of one walk.
   */
  private static final class DeletedReadDetector implements CypherExpressionWalker.Visitor {
    private final Set<String>       boundVariables;
    private final List<PathPattern> createdPatterns;
    private final boolean[]         found;
    /**
     * The outer names a {@code CALL} body with no scope clause can import through the {@code WITH} that opens it, until the walk
     * enters the body (each branch of a {@code UNION} body on its own); null everywhere else.
     */
    private final Set<String>       importable;

    private DeletedReadDetector(final Set<String> boundVariables, final List<PathPattern> createdPatterns, final boolean[] found) {
      this(boundVariables, createdPatterns, found, null);
    }

    private DeletedReadDetector(final Set<String> boundVariables, final List<PathPattern> createdPatterns, final boolean[] found,
        final Set<String> importable) {
      this.boundVariables = boundVariables != null ? boundVariables : Set.of();
      this.createdPatterns = createdPatterns;
      this.found = found;
      this.importable = importable;
    }

    @Override
    public void visit(final Expression expression) {
      // only the patterns matter
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      if (found[0])
        return;
      // by identity: the walker hands over the CREATE clause's own pattern instances
      for (final PathPattern created : createdPatterns)
        if (created == pattern)
          return;
      if (pattern.getRelationshipCount() > 0) {
        found[0] = true;
        return;
      }
      for (final NodePattern node : pattern.getNodes())
        if (!isBound(node.getVariable(), boundVariables)) {
          found[0] = true;
          return;
        }
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.WITH && !found[0]) {
        // WithStep evaluates SKIP and LIMIT against an empty row, so they are weighed with no name bound here; the walk that
        // follows weighs them again against the projection, which can only find a subset of what this one finds
        final WithClause withClause = entry.getTypedClause();
        final DeletedReadDetector unbound = new DeletedReadDetector(Set.of(), List.of(), found);
        CypherExpressionWalker.walk(withClause.getSkip(), unbound);
        CypherExpressionWalker.walk(withClause.getLimit(), unbound);
      }
      final List<PathPattern> created = createdPatterns(entry);
      final Set<String> bound = boundPast(entry);
      return created.isEmpty() && createdPatterns.isEmpty() && bound == boundVariables ?
          this :
          new DeletedReadDetector(bound, created, found);
    }

    /**
     * The names bound once {@code entry} has run: a {@code WITH} keeps only what it projects ({@code WITH *} what was bound as well),
     * an {@code UNWIND} adds its variable. Every other clause keeps the names as they are: what a MATCH binds is a read of its own,
     * found when its pattern is visited, and what a CREATE binds is only left unbound, which can cost a barrier but never misses one.
     */
    private Set<String> boundPast(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.WITH) {
        final WithClause withClause = entry.getTypedClause();
        final Set<String> projected = new HashSet<>();
        for (final ReturnClause.ReturnItem item : withClause.getItems()) {
          if (item.isStar())
            projected.addAll(boundVariables);
          else
            projected.add(item.getOutputName());
        }
        return projected;
      }
      if (entry.getType() == ClauseEntry.ClauseType.UNWIND) {
        final String variable = ((UnwindClause) entry.getTypedClause()).getVariable();
        if (variable == null || boundVariables.contains(variable))
          return boundVariables;
        final Set<String> unwound = new HashSet<>(boundVariables);
        unwound.add(variable);
        return unwound;
      }
      return boundVariables;
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      if (importable == null || statement instanceof UnionStatement)
        return this;
      // a CALL body with no scope clause sees what the importing WITH that opens it imports, as SubqueryStep does
      final Set<String> imports = SubqueryStep.collectImportingWithVariables(statement);
      if (imports == null)
        return new DeletedReadDetector(importable, List.of(), found);
      final Set<String> imported = new HashSet<>();
      for (final String name : imports)
        if (importable.contains(name))
          imported.add(name);
      return new DeletedReadDetector(imported, List.of(), found);
    }

    @Override
    public CypherExpressionWalker.Visitor forCallSubquery(final SubqueryClause clause) {
      final List<String> scope = clause.getScopeVariables();
      if (scope == null)
        return new DeletedReadDetector(Set.of(), List.of(), found, boundVariables);
      if (scope.size() == 1 && "*".equals(scope.getFirst()))
        return new DeletedReadDetector(boundVariables, List.of(), found);
      final Set<String> imported = new HashSet<>();
      for (final String name : scope)
        if (boundVariables.contains(name))
          imported.add(name);
      return new DeletedReadDetector(imported, List.of(), found);
    }
  }

  /**
   * Folds into the footprint {@link #needsBarrierForCreatedReads} weighs a later MERGE against what a MERGE creates when it finds
   * no match: the labels of its nodes and the types of its relationships, the ones its pattern names as a reference to an entity
   * bound before excepted. Called only for a MERGE that can receive more than one row, and that hands its rows out while it
   * writes: a MERGE with an {@code ON CREATE SET} or an {@code ON MATCH SET} followed by another clause runs for its whole input
   * before it hands out a row ({@code MergeStep.drainsBeforeHandingOut}), so what it created is there before the next one starts.
   */
  public void observeMergeCreation(final MergeClause mergeClause, final Set<String> boundVariables) {
    if (!tracksPropertyReads || mergeClause == null || mergeClause.getPathPattern() == null || mergeClause.hasOnCreateSet()
        || mergeClause.hasOnMatchSet())
      return;
    final PathPattern pathPattern = mergeClause.getPathPattern();
    observeCreatedPatterns(created, List.of(pathPattern), boundVariables, pathPattern.isSingleNode(), true);
  }

  /**
   * True when a MERGE needs the barrier in FRONT of it: its pattern looks up a label or a relationship type that a MERGE before it
   * creates for the rows it has handed over, with no barrier since. Cypher runs a clause for every row before the next one
   * starts, so the lookup of each row finds every entity the MERGE before it created. The pull model streams the rows in batches
   * of 100: the lookup of the first rows runs while the MERGE is still creating the entities of the later ones, and finds only
   * the ones created so far. {@code UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (c:C {g: i % 4}) RETURN
   * count(*)} answered 14376 rows where Neo4j answers 15626 (issue #14569).
   * <p>
   * A pattern element that names a bound variable is a reference to an entity that exists, and conflicts with nothing. A node
   * with no label is found by a scan when it starts the pattern, and by walking the relationship it hangs on otherwise: the
   * relationship is weighed by its type. One exception keeps the bulk load streaming: a MERGE of one node by the very labels and
   * property keys a single-node MERGE before it merges by ({@code MERGE (a:P {id: row.src}) MERGE (b:P {id: row.dst})}), neither of
   * them with an action. A node is created there only when none with the key exists, so each key finds the one node whichever
   * of the two created it, and the graph left is the same.
   * <p>
   * An entity of a subtype is one of its supertype too, so the types are weighed with the ones they extend, in both directions: the
   * lookup of {@code MERGE (:P)} finds the {@code K} nodes (a type that extends {@code P}) an earlier {@code MERGE (:K)} creates, and
   * a later {@code MERGE (:K)} creates what the {@code MERGE (:P)} of the rows not pulled yet would find (issue #16291).
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForCreatedReads(final MergeClause mergeClause, final Set<String> boundVariables) {
    if (mergeClause == null || mergeClause.getPathPattern() == null || !createsAnything())
      return false;
    final PathPattern pathPattern = mergeClause.getPathPattern();
    final boolean upsert = pathPattern.isSingleNode() && !mergeClause.hasOnCreateSet() && !mergeClause.hasOnMatchSet();
    return readsCreated(created, pathPattern, boundVariables, upsert, false)
        || batchCreated != null && readsCreated(batchCreated, pathPattern, boundVariables, upsert, false)
        || createsSubtypeOfLookedUp(pathPattern, boundVariables);
  }

  /**
   * True when a MATCH (or OPTIONAL MATCH) needs the barrier in FRONT of it: its patterns, or the patterns its WHERE reads per row,
   * look up a label or a relationship type that a clause before it creates for the rows it has handed over, with no barrier since
   * (issue #14496). Cypher runs a clause for every row before the next one starts, so the MATCH reads every entity the clauses
   * before it created. Streamed, the MATCH opens its scan once the pipeline has carried the first pull batches past the write, and
   * a scan that is the same for every row keeps that first answer for all of them: {@code UNWIND range(1, 250) AS i MERGE (a:P {id:
   * i}) WITH a MATCH (b:P) RETURN count(*)} answered 50000 rows where Neo4j answers 62500. The creations weighed are those of a
   * MERGE ({@link #observeMergeCreation}), of a CREATE ({@link #observeCreation}) and of a subquery body
   * ({@link #observeSubqueryCreation}); a pattern element is weighed as the lookup of a later MERGE is, with no upsert exemption.
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForCreatedReads(final MatchClause matchClause, final Set<String> boundVariables) {
    return readsCreated(created, matchClause, boundVariables)
        || batchCreated != null && readsCreated(batchCreated, matchClause, boundVariables);
  }

  private boolean readsCreated(final CreatedEntities entities, final MatchClause matchClause, final Set<String> boundVariables) {
    if (matchClause == null || entities.isEmpty())
      return false;
    final CreatedReadDetector detector = new CreatedReadDetector(entities);
    detector.weighMatch(matchClause, boundVariables != null ? boundVariables : Set.of());
    return detector.found[0];
  }

  /**
   * True when a clause other than a MATCH needs the barrier in FRONT of it because an expression it evaluates per row, or a MATCH of a
   * {@code CALL { ... }} body, reads what a clause before it creates for the rows it has handed over, with no barrier since: the
   * {@code EXISTS} / {@code COUNT} / {@code COLLECT} subqueries, the pattern predicates and the pattern comprehensions of a WITH, an
   * UNWIND, a SET, the values a CREATE or a MERGE writes, the clauses of a FOREACH and of a {@code CALL} body, at any depth, and the
   * RETURN of that body. {@code UNWIND range(1, 250) AS i MERGE (p:P {id: i}) WITH COUNT { MATCH (b:P) } AS n RETURN sum(n)} answered
   * 42500 where Neo4j answers 62500 (issues #16350, #16379). It is what {@link #needsBarrierForDeletedReads(ClauseEntry, Set)} is for
   * the deletions.
   * <p>
   * The pattern a CREATE or a MERGE writes is no read here: the lookup of a MERGE, which has an exemption of its own, is weighed by the
   * overloads for a MERGE, a FOREACH and a subquery. What a {@code CALL { ... } IN TRANSACTIONS} creates is not weighed either: its rows
   * come batch by batch, as the batches commit, and an expression after it reads what was committed so far.
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForCreatedReads(final ClauseEntry entry, final Set<String> boundVariables) {
    if (entry == null || created.isEmpty() || entry.getType() == ClauseEntry.ClauseType.MATCH)
      return false;
    final CreatedReadDetector detector = new CreatedReadDetector(created);
    final Set<String> bound = boundVariables != null ? new HashSet<>(boundVariables) : new HashSet<>();
    if (entry.getType() == ClauseEntry.ClauseType.WITH) {
      // an aggregation has read every row when its WHERE, ORDER BY, SKIP and LIMIT run
      final WithClause withClause = entry.getTypedClause();
      detector.weighWith(withClause, bound, !withClause.hasAggregations());
    } else
      walkBodyClause(entry, bound, new HashSet<>(), Set.of(), detector);
    return detector.found[0];
  }

  /**
   * {@link #needsBarrierForCreatedReads(ClauseEntry, Set)} for what a statement evaluates per row after its last clause: the items of its
   * RETURN, its statement-level WHERE and, as a top-k sort evaluates its key when a row arrives, its ORDER BY. It is what
   * {@link #needsBarrierForDeletedReadsInReturn} is for the deletions.
   *
   * @param boundVariables the names bound when the RETURN runs
   */
  public boolean needsBarrierForCreatedReadsInReturn(final CypherStatement statement, final Set<String> boundVariables) {
    if (statement == null || created.isEmpty())
      return false;
    final CreatedReadDetector detector = new CreatedReadDetector(created);
    final ReturnClause returnClause = statement.getReturnClause();
    detector.weighResult(statement, boundVariables != null ? boundVariables : Set.of(),
        returnClause == null || !returnClause.hasAggregations());
    return detector.found[0];
  }

  /**
   * Finds a pattern that reads one of the {@code entities} created since the last barrier, in the expressions of a clause, in the body of
   * a subquery expression and in the clauses of a {@code CALL { ... }} body. The bodies are walked by {@link #walkBody}, which knows the
   * names bound at each clause. A pattern binds its names for what comes after it, until the end of the comprehension or of the clause
   * that holds it. The one-element array is shared by every detector of one walk.
   */
  private final class CreatedReadDetector implements CypherExpressionWalker.Visitor, BodyVisitor {
    private final CreatedEntities   entities;
    private final boolean[]         found;
    private final List<PathPattern> writePatterns;
    // Not this detector's own, and so not to be changed, until it binds a name
    private       Set<String>       bound;
    private       boolean           ownsBound;
    // The patterns a quantified path pattern repeats: their nodes are reached by walking relationships, not by a scan
    private       Set<PathPattern>  repeated;

    private CreatedReadDetector(final CreatedEntities entities) {
      this(entities, new boolean[1], Set.of(), List.of());
    }

    private CreatedReadDetector(final CreatedEntities entities, final boolean[] found, final Set<String> bound,
        final List<PathPattern> writePatterns) {
      this.entities = entities;
      this.found = found;
      this.bound = bound;
      this.writePatterns = writePatterns;
    }

    private CreatedReadDetector with(final Set<String> names) {
      return new CreatedReadDetector(entities, found, names, List.of());
    }

    private void weighMatch(final MatchClause matchClause, final Set<String> names) {
      // each on its own: the planner picks the order they run in, so none can count on the names of another
      for (final PathPattern pathPattern : matchClause.getPathPatterns())
        CypherExpressionWalker.walk(pathPattern, with(names));
      if (matchClause.hasWhereClause() && !found[0]) {
        final CreatedReadDetector matched = with(names);
        for (final PathPattern pathPattern : matchClause.getPathPatterns())
          matched.leavePattern(pathPattern);
        CypherExpressionWalker.walk(matchClause.getWhereClause().getConditionExpression(), matched);
      }
    }

    /** @param pastItems whether what runs once the items are projected is evaluated while the clauses ahead still create */
    private void weighWith(final WithClause withClause, final Set<String> names, final boolean pastItems) {
      weighItems(withClause.getItems(), names);
      if (pastItems) {
        final CreatedReadDetector projected = with(withColumns(withClause.getItems(), names));
        if (withClause.getWhereClause() != null)
          CypherExpressionWalker.walk(withClause.getWhereClause().getConditionExpression(), projected);
        weighOrderBy(withClause.getOrderByClause(), projected);
        weighPaging(withClause.getSkip(), withClause.getLimit());
      }
    }

    /** @param pastItems as for {@link #weighWith} */
    private void weighResult(final CypherStatement statement, final Set<String> names, final boolean pastItems) {
      final ReturnClause returnClause = statement.getReturnClause();
      if (returnClause != null)
        weighItems(returnClause.getReturnItems(), names);
      if (statement.getWhereClause() != null)
        CypherExpressionWalker.walk(statement.getWhereClause().getConditionExpression(), with(names));
      if (pastItems) {
        weighOrderBy(statement.getOrderByClause(), with(returnClause == null ? names : withColumns(returnClause.getReturnItems(), names)));
        weighPaging(statement.getSkip(), statement.getLimit());
      }
    }

    private void weighItems(final List<ReturnClause.ReturnItem> items, final Set<String> names) {
      for (final ReturnClause.ReturnItem item : items)
        CypherExpressionWalker.walk(item.getExpression(), with(names));
    }

    private void weighOrderBy(final OrderByClause orderBy, final CreatedReadDetector detector) {
      if (orderBy != null && orderBy.getItems() != null)
        for (final OrderByClause.OrderByItem item : orderBy.getItems())
          CypherExpressionWalker.walk(item.getExpressionAST(), detector);
    }

    /** SKIP and LIMIT are evaluated against an empty row. */
    private void weighPaging(final Expression skip, final Expression limit) {
      CypherExpressionWalker.walk(skip, with(Set.of()));
      CypherExpressionWalker.walk(limit, with(Set.of()));
    }

    /** What is evaluated past a projection sees the names bound before it as well as the ones it projects. */
    private static Set<String> withColumns(final List<ReturnClause.ReturnItem> items, final Set<String> names) {
      final Set<String> visible = new HashSet<>(names);
      for (final ReturnClause.ReturnItem item : items)
        if (!item.isStar())
          visible.add(item.getOutputName());
      return visible;
    }

    @Override
    public void visitClause(final ClauseEntry clause, final Set<String> names) {
      // a body that kept no clause order is weighed by needsBarrierAfterMerge(CypherStatement)
      if (clause == null || found[0])
        return;
      switch (clause.getType()) {
      case MATCH -> weighMatch(clause.getTypedClause(), names);
      // a body runs for each row, whatever it aggregates
      case WITH -> weighWith(clause.getTypedClause(), names, true);
      // the walk that hands the clauses over enters these two
      case FOREACH -> CypherExpressionWalker.walk(((ForeachClause) clause.getClause()).getListExpression(), with(names));
      case SUBQUERY -> {
      }
      case CALL -> {
        final Set<String> yielded = new HashSet<>(names);
        MatchSegment.addColumnsOf(clause, yielded);
        CypherExpressionWalker.walk(clause, with(yielded));
      }
      default -> CypherExpressionWalker.walk(clause, new CreatedReadDetector(entities, found, names, ownWritePatterns(clause)));
      }
    }

    @Override
    public void visitResult(final CypherStatement body, final Set<String> names) {
      if (!found[0])
        weighResult(body, names, true);
    }

    @Override
    public void visit(final Expression expression) {
      // only the patterns matter
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      if (found[0])
        return;
      if (!isWritten(pattern) && readsCreated(entities, pattern, bound, false, repeated != null && repeated.contains(pattern))) {
        found[0] = true;
        return;
      }
      for (final RelationshipPattern relationship : pattern.getRelationships())
        if (relationship instanceof QuantifiedPathPattern group && group.getInnerPattern() != null) {
          if (repeated == null)
            repeated = Collections.newSetFromMap(new IdentityHashMap<>());
          repeated.add(group.getInnerPattern());
        }
    }

    /** Not before: the values a CREATE or a MERGE writes are evaluated first, so a name of its pattern a subquery in them uses is a new one. */
    @Override
    public void leavePattern(final PathPattern pattern) {
      for (final NodePattern node : pattern.getNodes())
        bind(node.getVariable());
      for (final RelationshipPattern relationship : pattern.getRelationships())
        bind(relationship.getVariable());
    }

    private boolean isWritten(final PathPattern pattern) {
      // by identity: the walker hands over the clause's own pattern instances
      for (final PathPattern written : writePatterns)
        if (written == pattern)
          return true;
      return false;
    }

    private void bind(final String name) {
      if (name == null || bound.contains(name))
        return;
      if (!ownsBound) {
        bound = new HashSet<>(bound);
        ownsBound = true;
      }
      bound.add(name);
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      // the names of the row are global to the body of a subquery expression: a WITH of it that does not list them leaves them in scope
      if (!found[0])
        walkBody(statement, bound, bound, this);
      return null;
    }

    @Override
    public CypherExpressionWalker.Visitor forPatternComprehension() {
      return with(bound);
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final CreatedReadDetector local = with(bound);
      for (final String variable : variables)
        local.bind(variable);
      return local;
    }
  }

  /**
   * True when a FOREACH needs the barrier in FRONT of it because a MERGE of its body, at any nesting depth, conflicts with what a
   * clause before it creates or looks up per row, with no barrier since. The body runs once per row, so its MERGE is weighed as the
   * same MERGE of the outer statement is ({@link #needsBarrierForCreatedReads(MergeClause, Set)}), the exemption of the upsert by
   * the same key included: {@code UNWIND range(1, 250) AS i MERGE (p:P {id: i}) FOREACH (x IN [1] | MERGE (:P {id: 251 - i, g: 1}))}
   * left 400 nodes where Neo4j leaves 500, because the MERGE of the later rows found the nodes the body had created for the
   * earlier ones (issue #16298).
   *
   * @param boundVariables the names already bound when this clause runs
   */
  public boolean needsBarrierForCreatedReads(final ForeachClause foreachClause, final Set<String> boundVariables) {
    if (foreachClause == null || !createsAnything())
      return false;
    final boolean[] conflicts = new boolean[1];
    walkForeach(foreachClause, boundVariables != null ? boundVariables : Set.of(), Set.of(),
        (clause, bound) -> conflicts[0] = conflicts[0] || bodyMergeConflicts(clause, bound));
    return conflicts[0];
  }

  /**
   * The counterpart of {@link #needsBarrierForCreatedReads(ForeachClause, Set)} for the MERGE clauses of a {@code CALL { ... }} body, in
   * every UNION branch and in the bodies nested in it. Its MATCH clauses and its expressions are weighed by
   * {@link #needsBarrierForCreatedReads(ClauseEntry, Set)}, a write procedure of the body, and a body with no clause order, by
   * {@link #needsBarrierAfterMerge(CypherStatement)}.
   *
   * @param boundVariables the names bound in the outer statement when the subquery runs
   */
  public boolean needsBarrierForCreatedReads(final SubqueryClause subqueryClause, final Set<String> boundVariables) {
    if (subqueryClause == null || !createsAnything())
      return false;
    final boolean[] conflicts = new boolean[1];
    walkSubquery(subqueryClause, boundVariables,
        (clause, bound) -> conflicts[0] = conflicts[0] || bodyMergeConflicts(clause, bound));
    return conflicts[0];
  }

  private boolean bodyMergeConflicts(final ClauseEntry clause, final Set<String> bound) {
    return clause != null && clause.getType() == ClauseEntry.ClauseType.MERGE
        && needsBarrierForCreatedReads((MergeClause) clause.getClause(), bound);
  }

  /**
   * Folds into the footprint {@link #needsBarrierForCreatedReads} weighs a later read against what a CREATE adds: one entry per node
   * that is not a reference to a bound variable, with no upsert key (a CREATE always creates), and the relationship types. Called
   * only for a CREATE that can receive more than one row.
   */
  public void observeCreation(final CreateClause createClause, final Set<String> boundVariables) {
    if (!tracksPropertyReads || createClause == null || createClause.isEmpty())
      return;
    observeCreatedPatterns(created, createClause.getPathPatterns(), boundVariables, false, false);
  }

  /**
   * Folds into the footprint {@link #needsBarrierForCreatedReads} weighs a later read against what a {@code CALL { ... }} body
   * creates when it runs once per row: the nodes and relationships of its CREATE and MERGE clauses, at any depth, in every UNION
   * branch and in the bodies of its FOREACH clauses. A node that names a variable bound when its clause runs (imported, matched or
   * created by an earlier clause of the body) is a reference and creates nothing; a name an explicit {@code WITH} of the body drops
   * is a new variable when a later clause names it again, but for one a scope clause imports. A DELETE of the body counts as a DELETE of the outer statement
   * ({@link #needsBarrierForDeletedReads}). A body with no clause order, or one that calls a write procedure, is taken to create
   * any label and any relationship type.
   *
   * @param boundVariables the names bound in the outer statement when the subquery runs
   */
  public void observeSubqueryCreation(final SubqueryClause subqueryClause, final Set<String> boundVariables) {
    if (!tracksPropertyReads || subqueryClause == null)
      return;
    if (subqueryClause.getInnerStatement().isReadOnly())
      return;
    if (subqueryClause.isInTransactions() && batchCreated == null)
      batchCreated = new CreatedEntities();
    final CreatedEntities entities = subqueryClause.isInTransactions() ? batchCreated : created;
    walkSubquery(subqueryClause, boundVariables, (clause, bound) -> {
      if (clause == null) {
        observeCreatesAnything(entities);
        return;
      }
      switch (clause.getType()) {
      case CREATE -> {
        final CreateClause create = clause.getTypedClause();
        if (!create.isEmpty())
          observeCreatedPatterns(entities, create.getPathPatterns(), bound, false, false);
      }
      case MERGE -> {
        final MergeClause merge = clause.getTypedClause();
        final PathPattern merged = merge.getPathPattern();
        // a single-node MERGE with no action keeps the upsert exemption, as one of the outer statement does
        if (merged != null)
          observeCreatedPatterns(entities, List.of(merged), bound,
              merged.isSingleNode() && !merge.hasOnCreateSet() && !merge.hasOnMatchSet(), false);
      }
      case CALL -> {
        if (SimpleCypherStatement.isWriteProcedureCall(clause.getTypedClause()))
          observeCreatesAnything(entities);
      }
      case DELETE -> observeDeletion(clause.getTypedClause());
      default -> {
      }
      }
    });
  }

  /**
   * {@link #walkBody} for the body of {@code subqueryClause}, with the names it imports bound: those of its scope clause, or, with none,
   * those each branch imports by the {@code WITH} that opens it. The walk binds the names that {@code WITH} lists, but not what a
   * {@code WITH *} imports, which is every outer name.
   */
  private static void walkSubquery(final SubqueryClause subqueryClause, final Set<String> boundVariables,
      final BodyVisitor visitor) {
    final CypherStatement body = subqueryClause.getInnerStatement();
    final Set<String> outer = boundVariables != null ? boundVariables : Set.of();
    final List<String> scope = subqueryClause.getScopeVariables();
    if (scope != null) {
      final Set<String> imported = scope.size() == 1 && "*".equals(scope.getFirst()) ? outer : new HashSet<>(scope);
      walkBody(body, imported, imported, visitor);
    } else if (body instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        walkBody(branch, namesImportedByStar(branch, outer), Set.of(), visitor);
    else if (body != null)
      walkBody(body, namesImportedByStar(body, outer), Set.of(), visitor);
  }

  private static Set<String> namesImportedByStar(final CypherStatement body, final Set<String> outer) {
    return SubqueryStep.collectImportingWithVariables(body) == null ? outer : Set.of();
  }

  /** Receives what a walk of a body meets. The names it is handed are the ones the walk goes on with: a visitor must not change them. */
  @FunctionalInterface
  private interface BodyVisitor {
    /**
     * @param clause the clause, null for a body that writes and kept no clause order
     * @param bound  the names bound when the clause runs
     */
    void visitClause(ClauseEntry clause, Set<String> bound);

    /**
     * Called once the clauses of a body, or of a branch of its UNION, were handed over: for its RETURN and the expressions that belong
     * to the statement and not to a clause of it.
     */
    default void visitResult(final CypherStatement body, final Set<String> bound) {
      // most visitors are about the clauses
    }
  }

  /**
   * Hands every clause of a {@code CALL { ... }} body to {@code visitor}, at any depth, in every UNION branch and in the bodies of its
   * FOREACH clauses, with the names bound when the clause runs. A branch that writes and kept no clause order is handed over as null.
   *
   * @param global the names a scope clause imports, which a WITH of the body that does not list them leaves in scope (issue #14315)
   */
  private static void walkBody(final CypherStatement body, final Set<String> imported, final Set<String> global,
      final BodyVisitor visitor) {
    if (body == null)
      return;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        walkBody(branch, imported, global, visitor);
      return;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty()) {
      if (!body.isReadOnly())
        visitor.visitClause(null, imported);
      visitor.visitResult(body, imported);
      return;
    }
    final Set<String> bound = new HashSet<>(imported);
    final Set<String> own = new HashSet<>();
    for (final ClauseEntry clause : clauses)
      walkBodyClause(clause, bound, own, global, visitor);
    visitor.visitResult(body, bound);
  }

  private static void walkBodyClause(final ClauseEntry clause, final Set<String> bound, final Set<String> own, final Set<String> global,
      final BodyVisitor visitor) {
    visitor.visitClause(clause, bound);
    switch (clause.getType()) {
    case MATCH -> bindNames(((MatchClause) clause.getClause()).getPathPatterns(), bound, own);
    case CREATE -> {
      final CreateClause create = clause.getTypedClause();
      if (!create.isEmpty())
        bindNames(create.getPathPatterns(), bound, own);
    }
    case MERGE -> {
      final PathPattern merged = ((MergeClause) clause.getClause()).getPathPattern();
      if (merged != null)
        bindNames(List.of(merged), bound, own);
    }
    case FOREACH -> walkForeach(clause.getTypedClause(), bound, own, visitor);
    case SUBQUERY -> {
      final SubqueryClause nested = clause.getTypedClause();
      walkSubquery(nested, bound, visitor);
      final Set<String> returned = new HashSet<>();
      MatchSegment.addColumnsOf(clause, returned);
      for (final String name : returned)
        bindName(name, bound, own);
    }
    case CALL -> bindYielded(clause.getTypedClause(), bound, own);
    case UNWIND -> bindName(((UnwindClause) clause.getClause()).getVariable(), bound, own);
    case LOAD_CSV -> bindName(((LoadCSVClause) clause.getClause()).getVariable(), bound, own);
    case WITH -> {
      projectBodyScope(((WithClause) clause.getClause()).getItems(), bound, own);
      bound.addAll(global);
    }
    default -> {
    }
    }
  }

  private static void walkForeach(final ForeachClause foreach, final Set<String> bound, final Set<String> own,
      final BodyVisitor visitor) {
    final Set<String> inner = new HashSet<>(bound);
    if (foreach.getVariable() != null)
      inner.add(foreach.getVariable());
    final Set<String> innerOwn = new HashSet<>(own);
    for (final ClauseEntry innerClause : foreach.getInnerClauses())
      walkBodyClause(innerClause, inner, innerOwn, Set.of(), visitor);
  }

  /**
   * @param entities what the created entities are added to
   * @param upsert   true when a single-node MERGE with no action merges the node by the keys of its map, false when the nodes
   *                 always create (a CREATE, or a MERGE of a longer pattern)
   * @param lookup   true for the pattern of a MERGE of the statement, which every row looks up before it creates
   */
  private void observeCreatedPatterns(final CreatedEntities entities, final List<PathPattern> pathPatterns,
      final Set<String> boundVariables, final boolean upsert, final boolean lookup) {
    if (pathPatterns == null)
      return;
    for (final PathPattern pathPattern : pathPatterns) {
      for (final NodePattern node : pathPattern.getNodes()) {
        if (isBound(node.getVariable(), boundVariables))
          continue;
        final boolean labelled = node.hasLabels() && !node.hasDynamicLabels();
        entities.addNode(new MergedNode(labelled ? new HashSet<>(node.getLabels()) : null, upsert ? upsertKeysOf(node) : null,
            lookup && pathPattern.isSingleNode()));
      }
      for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
        if (isBound(relationship.getVariable(), boundVariables))
          continue;
        if (relationship.hasTypes()) {
          entities.addRelationshipTypes(relationship.getTypes());
          if (lookup)
            lookedUpRelationshipTypes.addAll(relationship.getTypes());
        } else
          entities.anyRelationshipType = true;
      }
    }
  }

  /** What a clause the planner cannot see into adds: any label, any relationship type. */
  private static void observeCreatesAnything(final CreatedEntities entities) {
    entities.addNode(new MergedNode(null, null, false));
    entities.anyRelationshipType = true;
  }

  private boolean createsAnything() {
    return !created.isEmpty() || batchCreated != null && !batchCreated.isEmpty();
  }

  /**
   * True when a pattern a clause looks up per row reads one of the {@code entities} created since the last barrier: an entity
   * of a label or a type the pattern names, or of a subtype of one.
   *
   * @param upsert whether the pattern is the single node of a MERGE with no action, the one shape the same-key exemption applies to
   * @param walked whether the pattern is repeated inside another one, so its first node is reached by walking relationships
   */
  private boolean readsCreated(final CreatedEntities entities, final PathPattern pathPattern, final Set<String> boundVariables,
      final boolean upsert, final boolean walked) {
    boolean startsPattern = !walked;
    for (final NodePattern node : pathPattern.getNodes()) {
      final boolean starts = startsPattern;
      startsPattern = false;
      if (isBound(node.getVariable(), boundVariables))
        continue;
      if (node.hasDynamicLabels() || !node.hasLabels()) {
        if (starts && !entities.nodes.isEmpty())
          return true;
        continue;
      }
      if (entities.nodes.isEmpty())
        continue;
      final Set<String> labels = new HashSet<>(node.getLabels());
      final Set<String> upsertKeys = upsert ? upsertKeysOf(node) : null;
      for (final MergedNode merged : entities.nodes) {
        if (merged.labels() == null)
          return true;
        if (!isAnyOf(merged.labels(), labels))
          continue;
        if (upsertKeys != null && upsertKeys.equals(merged.upsertKeys()) && labels.equals(merged.labels()))
          continue;
        return true;
      }
    }
    for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
      // a quantified path pattern is one untyped placeholder hop here: what it reads is the pattern it repeats, weighed on its own
      if (relationship instanceof QuantifiedPathPattern || isBound(relationship.getVariable(), boundVariables))
        continue;
      if (entities.anyRelationshipType)
        return true;
      if (!relationship.hasTypes()) {
        if (!entities.relationshipTypes.isEmpty())
          return true;
        continue;
      }
      if (isAnyOf(entities.relationshipTypes, relationship.getTypes()))
        return true;
    }
    return false;
  }

  /**
   * True when the pattern of a MERGE creates an entity of a subtype of what a MERGE before it looks up per row, with no barrier
   * since. Two MERGE of the same label or type conflict by {@link #readsCreated} already, which weighs the upsert exemption too. A
   * node with no label, or with one computed per row, is weighed here when it does not start the pattern: it is no lookup by label
   * then, but it is created, and an earlier MERGE that names no label finds it (one with a computed label, any earlier MERGE may).
   * Only a MERGE of the statement is taken as a lookup, so what a CALL IN TRANSACTIONS creates has no part in it.
   */
  private boolean createsSubtypeOfLookedUp(final PathPattern pathPattern, final Set<String> boundVariables) {
    for (final NodePattern node : pathPattern.getNodes()) {
      if (isBound(node.getVariable(), boundVariables))
        continue;
      if (node.hasDynamicLabels() || !node.hasLabels()) {
        for (final MergedNode merged : created.nodes)
          if (merged.lookedUp() && (merged.labels() == null || node.hasDynamicLabels()))
            return true;
        continue;
      }
      for (final MergedNode merged : created.nodes)
        if (merged.lookedUp() && merged.labels() != null && Collections.disjoint(merged.labels(), node.getLabels())
            && isAnyOf(node.getLabels(), merged.labels()))
          return true;
    }
    if (!lookedUpRelationshipTypes.isEmpty())
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        if (relationship.hasTypes() && !isBound(relationship.getVariable(), boundVariables)
            && isAnyOf(relationship.getTypes(), lookedUpRelationshipTypes))
          return true;
    return false;
  }

  /** Whether an entity of one of the {@code written} labels or types is found by a read of one of those {@code read}. */
  private boolean isAnyOf(final Collection<String> written, final Collection<String> read) {
    for (final String name : written)
      if (isAnyOf(name, read))
        return true;
    return false;
  }

  /**
   * Whether an entity written with the label or the type {@code written} is found by a read of one of those {@code read}: it is one of
   * them, or its type extends one ({@code MATCH (n:A)} enumerates the nodes of a type {@code B} that extends {@code A}). A name with
   * no type yet is created with no super type.
   */
  private boolean isAnyOf(final String written, final Collection<String> read) {
    if (read.contains(written))
      return true;
    if (schema == null || read.isEmpty())
      return false;
    final DocumentType type = schema.getTypeOrNull(written);
    if (type != null)
      for (final String name : read)
        if (type.instanceOf(name))
          return true;
    return false;
  }

  /** The property keys a node pattern is merged by, or null when a parameter map names keys the planner cannot know. */
  private static Set<String> upsertKeysOf(final NodePattern node) {
    if (node.getPropertiesParameterName() != null)
      return null;
    final Map<String, Object> properties = node.getProperties();
    return properties == null ? Set.of() : new HashSet<>(properties.keySet());
  }

  private static boolean isBound(final String variable, final Set<String> boundVariables) {
    return variable != null && boundVariables != null && boundVariables.contains(variable);
  }

  /**
   * A FOREACH whose body, at any nesting depth, writes, creates or deletes what a MERGE before it matches on. Each clause of the
   * body is weighed as the same clause of the outer statement would be: its own check answers whether the MERGE reads what it
   * touches, so a MERGE that reads no key nor label (an unlabelled node) is still weighed against what a body creates.
   */
  public boolean needsBarrierAfterMerge(final ForeachClause foreachClause) {
    if (foreachClause == null || !mergePending)
      return false;
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean conflicts = switch (innerClause.getType()) {
        case SET -> needsBarrierAfterMerge((SetClause) innerClause.getClause(), false);
        case REMOVE -> needsBarrierAfterMerge((RemoveClause) innerClause.getClause());
        case MERGE -> needsBarrierAfterMerge((MergeClause) innerClause.getClause());
        case FOREACH -> needsBarrierAfterMerge((ForeachClause) innerClause.getClause());
        // what the body of a row creates is matched by the MERGE of a later one (issue #14473)
        case CREATE -> needsBarrierAfterMerge((CreateClause) innerClause.getClause(), null);
        // the DELETE of a row removes what the MERGE of a later one looks up (issue #14502)
        case DELETE -> needsBarrierAfterMerge((DeleteClause) innerClause.getClause());
        default -> false;
      };
      if (conflicts)
        return true;
    }
    return false;
  }

  /**
   * A {@code CALL { ... }} subquery body that, at any nesting depth or in any branch of a UNION, writes what a MERGE before it
   * matches on: the body runs once per row the MERGE hands over, so streamed, the MERGE of the next row already sees what the
   * body wrote for the previous one and matches nothing it matched the row before (issue #12520: {@code UNWIND range(1, 101) AS
   * i MERGE (:A)-[:R]->(:B {k: false}) CALL (*) { ... SET e.k = true }} created a second pair of nodes, and only the 101st row
   * saw the write because the pull batches carry 100). It is the subquery counterpart of {@link #needsBarrierAfterMerge(SetClause)}:
   * a body is the clauses it holds, and each is weighed as the same clause of the outer statement would be. A write procedure
   * call is opaque and conflicts with every MERGE read; a body that kept no clause order cannot be weighed and does too.
   */
  public boolean needsBarrierAfterMerge(final CypherStatement body) {
    if (body == null || body.isReadOnly() || !mergePending)
      return false;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (needsBarrierAfterMerge(branch))
          return true;
      return false;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty())
      return true;
    for (final ClauseEntry clause : clauses) {
      final boolean conflicts = switch (clause.getType()) {
        case SET -> needsBarrierAfterMerge((SetClause) clause.getClause(), false);
        case REMOVE -> needsBarrierAfterMerge((RemoveClause) clause.getClause());
        case MERGE -> needsBarrierAfterMerge((MergeClause) clause.getClause());
        case FOREACH -> needsBarrierAfterMerge((ForeachClause) clause.getClause());
        // what a body creates or deletes can be what the MERGE of a later row matches (issues #14541, #14502)
        case CREATE -> needsBarrierAfterMerge((CreateClause) clause.getClause(), null);
        case DELETE -> needsBarrierAfterMerge((DeleteClause) clause.getClause());
        case SUBQUERY -> needsBarrierAfterMerge(((SubqueryClause) clause.getClause()).getInnerStatement());
        case CALL -> SimpleCypherStatement.isWriteProcedureCall((CallClause) clause.getClause());
        default -> false;
      };
      if (conflicts)
        return true;
    }
    return false;
  }

  /**
   * True when a CREATE needs the barrier in FRONT of it because it adds a node or relationship a MERGE before it matches on:
   * Cypher runs the MERGE for every row before the CREATE runs for any of them, so streamed, the MERGE of the next row finds
   * what the CREATE of the previous row added, matches it as well and hands the rows on once per match (a statement that
   * creates a node of the label it merges then grows with every row, issue #14541). Weighed by what each MERGE can match: a
   * relationship of a type a path MERGE names or of a subtype, a node of a label a single-node MERGE names or of a type that
   * extends it, any node when a single-node MERGE names no label. A node of a path MERGE is reached through its relationships, so
   * creating one adds no match by itself. A pattern node that only names a bound variable creates nothing and is skipped.
   *
   * @param boundVariables the names already bound when this clause runs, or null when not known (a body planned elsewhere)
   */
  public boolean needsBarrierAfterMerge(final CreateClause createClause, final Set<String> boundVariables) {
    if (createClause == null || createClause.isEmpty() || !mergeMatchesCreatable())
      return false;
    for (final PathPattern pathPattern : createClause.getPathPatterns()) {
      // A path MERGE matches its relationships: only a created relationship of one of its types adds a match. A created node
      // adds one to a single-node MERGE of its labels, or of any label
      for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
        if (!relationship.hasTypes()) {
          if (mergeReadsAnyType || !mergeReadTypes.isEmpty())
            return true;
          continue;
        }
        if (mergeReadsAnyType)
          return true;
        if (isAnyOf(relationship.getTypes(), mergeReadTypes))
          return true;
      }
      for (final NodePattern node : pathPattern.getNodes()) {
        if (node.hasDynamicLabels()) {
          if (mergeReadsAnyNode || !mergeNodeLabels.isEmpty())
            return true;
        } else if (!node.hasLabels()) {
          if (mergeReadsAnyNode && !isCreateReference(node, boundVariables))
            return true;
        } else {
          if (mergeReadsAnyNode)
            return true;
          if (isAnyOf(node.getLabels(), mergeNodeLabels))
            return true;
        }
      }
    }
    return false;
  }

  /**
   * Whether a label-less node of a CREATE pattern names an entity that exists rather than creating one. With the bound names
   * known that is exact; inside a body planned elsewhere (a CALL, a FOREACH) a node that names a variable and carries no map is
   * taken for one, which is what an imported or an outer variable looks like.
   */
  private static boolean isCreateReference(final NodePattern node, final Set<String> boundVariables) {
    if (node.getVariable() == null)
      return false;
    if (boundVariables != null)
      return boundVariables.contains(node.getVariable());
    return (node.getProperties() == null || node.getProperties().isEmpty()) && node.getPropertiesParameterName() == null;
  }

  private boolean mergeMatchesCreatable() {
    return mergeReadsAnyNode || !mergeNodeLabels.isEmpty() || mergeReadsAnyType || !mergeReadTypes.isEmpty();
  }

  private boolean mergeReadsAnything() {
    return mergeReadsAnyKey || mergeReadsAnyLabel || !mergeReadKeys.isEmpty() || !mergeReadLabels.isEmpty();
  }

  /** Whether writing {@code key} (null: a key the planner cannot name) can change what a MERGE planned before it matches. */
  private boolean mergeReadsKey(final String key) {
    if (mergeReadsAnyKey)
      return true;
    if (key == null)
      return !mergeReadKeys.isEmpty();
    return mergeReadKeys.contains(key);
  }

  private boolean mergeReadsLabel(final List<String> labels, final boolean dynamic) {
    if (mergeReadsAnyLabel)
      return true;
    if (dynamic)
      return !mergeReadLabels.isEmpty();
    return labels != null && isAnyOf(labels, mergeReadLabels);
  }

  /**
   * Records that a clause which changes the graph has been planned and no barrier has drained it since. The
   * {@code observeWrite} methods (SET, REMOVE, MERGE, write procedure) already do it; this is for the clauses they do not
   * cover: CREATE, DELETE, FOREACH and a subquery that writes.
   */
  public void observeWriteClause() {
    writePending = true;
    writeSeen = true;
    readCallsAwaitingBarrier = null;
  }

  /** True when a clause that changes the graph was planned ahead of the current one, whether or not a barrier drained it since. */
  public boolean hasObservedWrite() {
    return writeSeen;
  }

  /**
   * True when a {@code LIMIT} placed here (not behind an ORDER BY or an aggregation) would stop pulling before the writes ahead of it have run for every row.
   * openCypher runs each clause to completion before the next one starts, so a {@code WITH ... LIMIT n} (or a final
   * {@code RETURN ... LIMIT n}) that follows a write must see all of that write's rows, as Neo4j's {@code Eager} makes it
   * do. Without the barrier the write ran for as many rows as the pull-model batches had already carried past it (issues
   * #8826 and #8827: 1000 {@code FOREACH} creations instead of 2000, 4 deleted vertices instead of 5).
   * <p>
   * The barrier drains every row but the planner asks it to keep only the first {@code skip + limit} of them when no later
   * step can drop a row, so the memory stays O(limit).
   */
  public boolean needsBarrierBeforeLimit(final boolean hasOrderBy, final boolean hasAggregations) {
    // ORDER BY and an aggregation already drain their whole input
    return writePending && !hasOrderBy && !hasAggregations;
  }

  /** True when at least one graph read is still potentially in flight ahead of the current clause. */
  public boolean hasPendingRead() {
    return anyRead;
  }

  /**
   * True when a CREATE needs the barrier: one of the vertices or edges it adds could be matched by a pattern
   * that has already been read from.
   *
   * @param boundVariables the names already bound when this clause runs - a CREATE node pattern that names one
   *                       of them refers to that entity instead of creating a new one
   */
  public boolean needsBarrier(final CreateClause createClause, final Set<String> boundVariables) {
    if (!anyRead || createClause == null || createClause.isEmpty())
      return false;
    return pathPatternsConflict(createClause.getPathPatterns(), boundVariables);
  }

  /**
   * True when a MERGE needs the barrier. MERGE creates only when its pattern finds no match, but the planner
   * cannot know which rows will find one, so its pattern is weighed exactly as a CREATE's is.
   */
  public boolean needsBarrier(final MergeClause mergeClause, final Set<String> boundVariables) {
    if (!anyRead || mergeClause == null || mergeClause.getPathPattern() == null)
      return false;
    return pathPatternsConflict(List.of(mergeClause.getPathPattern()), boundVariables);
  }

  /**
   * True when a FOREACH needs the barrier, i.e. when any CREATE or MERGE in its body at any nesting depth
   * does. The loop variable is deliberately not added to {@code boundVariables}: treating a body node pattern
   * that names it as a creation only ever keeps a barrier that is not strictly needed, never drops one.
   */
  public boolean needsBarrier(final ForeachClause foreachClause, final Set<String> boundVariables) {
    return needsBarrier(foreachClause, boundVariables, Set.of());
  }

  /**
   * @param shadowed the names a {@code CALL} body binds itself, so a label write through one of them is not a write through the
   *                 outer variable of the same name
   */
  private boolean needsBarrier(final ForeachClause foreachClause, final Set<String> boundVariables, final Set<String> shadowed) {
    if (foreachClause == null)
      return false;
    // a label write of the body rewrites the vertex as a SET or a REMOVE of the outer query does (issue #13655), and so does the
    // label action of a MERGE of the body (issue #14873)
    if (foreachWritesConflictingLabel(foreachClause, shadowed))
      return true;
    if (!anyRead)
      return false;
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      switch (innerClause.getType()) {
      case CREATE:
        if (needsBarrier((CreateClause) innerClause.getClause(), boundVariables))
          return true;
        break;
      case MERGE:
        if (needsBarrier((MergeClause) innerClause.getClause(), boundVariables))
          return true;
        break;
      case FOREACH:
        if (needsBarrier((ForeachClause) innerClause.getClause(), boundVariables, shadowed))
          return true;
        break;
      default:
        break;
      }
    }
    return false;
  }

  /**
   * True when a {@code CALL { ... }} subquery needs the barrier in front of it: its body, at any nesting depth or in any
   * branch of a UNION, adds a node or a relationship that a read still in flight ahead of it could match, or writes a label.
   * It is the subquery counterpart of {@link #needsBarrier(ForeachClause, Set)}, and each clause of the body is weighed as the
   * same clause of the outer statement would be. The body runs once per row the read hands over, so streamed, the read goes on
   * to find what the body wrote for the rows before: {@code MATCH (n:A) CALL { WITH n CREATE (:A {p: n.p + 1}) }} matched the
   * nodes it had created itself once the label held more than the first scan pages, and answered more rows than the label held.
   * <p>
   * A node of the body's patterns that names a variable the body has bound (imported by its {@code WITH}, named by
   * {@code CALL (n)}, matched by it) refers to that entity and creates nothing. The names of a {@code WITH *} and of a clause
   * the analysis does not model are left out of that set, which only keeps a barrier that is not strictly needed. A body that
   * kept no clause order cannot be weighed and conflicts with every read in flight.
   * <p>
   * A label write is a rewrite of the vertex under another type, so any read in flight conflicts with it, whether it is a SET,
   * a REMOVE or the {@code ON CREATE SET} / {@code ON MATCH SET} of a MERGE of the body: the label action of a body MERGE can
   * rewrite the node that the read in flight enumerates ({@code MATCH (n:A) CALL { WITH n MERGE (:B {k: 1}) ON MATCH SET n:C }}
   * answered 2899 rows for 1500 nodes).
   */
  public boolean needsBarrier(final SubqueryClause subqueryClause) {
    return needsBarrier(subqueryClause, Set.of());
  }

  /**
   * @param shadowed the names an enclosing body binds itself: an outer variable of the same name is not the entity they hold
   */
  private boolean needsBarrier(final SubqueryClause subqueryClause, final Set<String> shadowed) {
    if (subqueryClause == null)
      return false;
    final Set<String> imported = new HashSet<>();
    if (subqueryClause.getScopeVariables() != null)
      imported.addAll(subqueryClause.getScopeVariables());
    return bodyNeedsBarrier(subqueryClause.getInnerStatement(), imported, shadowed);
  }

  /**
   * True when the clause at {@code index} deletes a node that a read in flight ahead of it may not have come to: a {@code CALL { ... }}
   * whose body found the node itself (issue #16290), or a {@code CALL { ... }}, a FOREACH or a DELETE of a node an expression found
   * (issue #16295). {@code MATCH (a:A) CALL (a) { MATCH (o:A {id: a.id + 150}) DETACH DELETE o }} and {@code MATCH (a:A) FOREACH (z IN
   * [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z)} ran for 150 of 250 nodes over an index range. A node found with labels that no type
   * shares with a label being read is not in flight, and a relationship is no node.
   * <p>
   * A read of any node conflicts with every such deletion, but with a subquery IN TRANSACTIONS only when it starts at that node: see
   * {@link SubqueryDeletionAnalyzer} for why a purge in batches is not made to hold its rows for a node of no known label. For the same
   * reason the read of an expression ahead of such a subquery does not conflict with the deletion of what that expression found.
   *
   * @param clauses     the clauses of the statement, those ahead of {@code index} observed already
   * @param seededNames the names bound ahead of the first clause, for the body of a subquery
   */
  public boolean deletesNodeInFlight(final List<ClauseEntry> clauses, final int index, final Set<String> seededNames) {
    if (!anyRead)
      return false;
    final ClauseEntry entry = clauses.get(index);
    if (entry.getType() == ClauseEntry.ClauseType.DELETE && deletesOnlyMatched(clauses, index))
      return false;
    final boolean inBatches =
        entry.getType() == ClauseEntry.ClauseType.SUBQUERY && entry.<SubqueryClause>getTypedClause().isInTransactions();
    final boolean anyNode = inBatches ? scansAnyOtherNode : readsAnyOtherNode;
    final Predicate<NodePattern> read = node -> anyNode || sharesNodesWithARead(node, readNodeLabels);
    return new SubqueryDeletionAnalyzer(inBatches ? node -> anyNode || sharesNodesWithARead(node, matchedNodeLabels) : read, read,
        inBatches).deletesNodeInFlight(clauses, index, seededNames);
  }

  /** Whether a DELETE names variables only, and nothing ahead of it binds one but a MATCH or a CREATE: most of them, told cheaply. */
  private static boolean deletesOnlyMatched(final List<ClauseEntry> clauses, final int index) {
    final DeleteClause delete = clauses.get(index).getTypedClause();
    if (delete.getExpressions() == null)
      return false;
    for (final Expression target : delete.getExpressions())
      if (!(target instanceof VariableExpression))
        return false;
    for (int i = 0; i < index; i++)
      switch (clauses.get(i).getType()) {
      case MATCH, CREATE, SET, REMOVE, DELETE, FOREACH -> {
        // binds no name, or one of the row
      }
      default -> {
        return false;
      }
      }
    return true;
  }

  /** Whether a node of the labels of {@code node} can be one of a label among {@code readLabels}. */
  private boolean sharesNodesWithARead(final NodePattern node, final Set<String> readLabels) {
    for (final String read : readLabels)
      if (schema == null ?
          node.getLabels().contains(read) :
          !Labels.areDisjoint(schema, node.getLabels(), node.isLabelDisjunction(), List.of(read), false))
        return true;
    return false;
  }

  private boolean bodyNeedsBarrier(final CypherStatement body, final Set<String> imported, final Set<String> enclosingShadowed) {
    if (body == null || body.isReadOnly())
      return false;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (bodyNeedsBarrier(branch, imported, enclosingShadowed))
          return true;
      return false;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty())
      return anyRead || !pendingLabelReads.isEmpty();
    final Set<String> bound = new HashSet<>(imported);
    // The names the body binds itself and does not import. A label write through one of them is not a write through the outer
    // variable of the same name, so it does not get the exemption of a variable that holds another entity on every outer row
    final Set<String> own = new HashSet<>(enclosingShadowed);
    for (final ClauseEntry clause : clauses) {
      final boolean conflicts = switch (clause.getType()) {
        case CREATE -> anyRead && !((CreateClause) clause.getClause()).isEmpty()
            && pathPatternsConflict(((CreateClause) clause.getClause()).getPathPatterns(), bound, true);
        case MERGE -> {
          final MergeClause merge = clause.getTypedClause();
          final PathPattern merged = merge.getPathPattern();
          // the pattern is weighed against the names bound before the MERGE: a node it names that is bound already is a reference
          final boolean patternConflicts = anyRead && merged != null && pathPatternsConflict(List.of(merged), bound, true);
          // its actions run after the pattern bound its names, so a name the pattern introduces is the body's own by then
          if (merged != null)
            bindNames(List.of(merged), bound, own);
          yield patternConflicts || mergeWritesConflictingLabel(merge, own);
        }
        case SET -> setWritesConflictingLabel(clause.getTypedClause(), own);
        case REMOVE -> removeWritesConflictingLabel(clause.getTypedClause(), own);
        case FOREACH -> needsBarrier((ForeachClause) clause.getClause(), bound, own);
        case SUBQUERY -> needsBarrier((SubqueryClause) clause.getClause(), own);
        case CALL -> SimpleCypherStatement.isWriteProcedureCall((CallClause) clause.getClause()) && needsBarrierForWriteProcedure();
        default -> false;
      };
      if (conflicts)
        return true;
      switch (clause.getType()) {
      case MATCH -> bindNames(((MatchClause) clause.getClause()).getPathPatterns(), bound, own);
      case CREATE -> bindNames(((CreateClause) clause.getClause()).getPathPatterns(), bound, own);
      case UNWIND -> {
        final String unwound = ((UnwindClause) clause.getClause()).getVariable();
        bindName(unwound, bound, own);
        // an UNWIND replaces the value of a name the body already holds, so the name holds a value of its own from here on
        if (unwound != null)
          own.add(unwound);
      }
      case CALL -> bindYielded((CallClause) clause.getClause(), bound, own);
      case WITH -> projectBodyScope(((WithClause) clause.getClause()).getItems(), bound, own);
      default -> {
      }
      }
    }
    return false;
  }

  /**
   * Applies a {@code WITH} of a subquery body to the names in scope: an explicit projection leaves exactly the names it lists, so a
   * name it drops is a new variable when a later clause binds it again, and {@code WITH *} forwards the incoming names. The star is
   * told by {@link ReturnClause.ReturnItem#isStar()}, as the step builder does. A name is the one the item projects, which is not
   * always the text that wrote it ({@link ReturnClause.ReturnItem#getOutputName()}: the column of {@code WITH a{.p}} is {@code a}).
   * An item that is no more than a variable forwarded under its own name keeps what the name was; any other item binds a new one.
   */
  private static void projectBodyScope(final List<ReturnClause.ReturnItem> items, final Set<String> scope, final Set<String> own) {
    boolean forwardsAll = false;
    final List<String> projected = new ArrayList<>(items.size());
    for (final ReturnClause.ReturnItem item : items) {
      if (item.isStar()) {
        forwardsAll = true;
        continue;
      }
      final String name = item.getOutputName();
      projected.add(name);
      if (!(item.getExpression() instanceof VariableExpression variable && name.equals(variable.getVariableName())))
        own.add(name);
    }
    if (!forwardsAll)
      scope.clear();
    scope.addAll(projected);
  }

  private static void bindNames(final List<PathPattern> pathPatterns, final Set<String> bound, final Set<String> own) {
    for (final PathPattern pathPattern : pathPatterns) {
      for (final NodePattern node : pathPattern.getNodes())
        bindName(node.getVariable(), bound, own);
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        bindName(relationship.getVariable(), bound, own);
      if (pathPattern.hasPathVariable())
        bindName(pathPattern.getPathVariable(), bound, own);
    }
  }

  /**
   * The names a procedure yields hold values of its own, a name it yields over one the body already holds ({@code YIELD node AS n}
   * over an imported {@code n}) replaces that one. {@code YIELD *} names outputs the analysis does not know, so every name in scope
   * is taken to be replaced.
   */
  private static void bindYielded(final CallClause call, final Set<String> bound, final Set<String> own) {
    if (call.isYieldAll()) {
      own.addAll(bound);
      return;
    }
    if (!call.hasYield())
      return;
    for (final CallClause.YieldItem item : call.getYieldItems()) {
      final String name = item.getOutputName();
      bindName(name, bound, own);
      if (name != null)
        own.add(name);
    }
  }

  /** A name a clause of the body binds that the body had not bound yet is a new variable of its own, not a reference. */
  private static void bindName(final String name, final Set<String> bound, final Set<String> own) {
    if (name != null && bound.add(name))
      own.add(name);
  }

  /**
   * True when a call to a write procedure needs the barrier. What such a procedure creates is not visible to
   * the planner - {@code merge.relationship} takes its type as a runtime argument - so any read at all counts
   * as a conflict.
   */
  public boolean needsBarrierForWriteProcedure() {
    // it can also write any property a clause ahead of it read (issue #11005), and any label a clause ahead of it read for another
    // row, as a label write through a variable the planner cannot name does (issue #13655)
    return anyRead || !pendingPropertyReads.isEmpty() || !pendingLabelReads.isEmpty();
  }

  /**
   * True when a REMOVE needs the barrier, i.e. when it writes a label. ArcadeDB derives a vertex's labels from its
   * type, so a label write rewrites the record under another type and deletes the original: a record that a
   * pattern still enumerating, or re-enumerating once per input row, reads from one type reappears in another, or is
   * gone before the scan reaches it (issue #8734: {@code OPTIONAL MATCH (), (n {..}) ... REMOVE n:l9:l8} lost one
   * row per relabelled node). Which record moves where depends on the row, so any read in flight conflicts.
   * So does a read of the labels or the identity of a node that a clause ahead of it made for another row, after an
   * aggregation drained the reads in flight: streamed, the rows of the second pull batch read the record the write of the
   * first batch replaced the node with (issue #13655: {@code WITH *, labels(n1) AS l REMOVE n1:l9} grouped 100 rows with
   * l9 and 555 without). A property-only REMOVE rewrites the record in place and needs nothing.
   */
  public boolean needsBarrier(final RemoveClause removeClause) {
    return removeWritesConflictingLabel(removeClause, Set.of());
  }

  /** True when a SET needs the barrier, i.e. when it writes a label: see {@link #needsBarrier(RemoveClause)}. */
  public boolean needsBarrier(final SetClause setClause) {
    return setWritesConflictingLabel(setClause, Set.of());
  }

  /**
   * Whether a REMOVE writes a label while a read is in flight, or a label a clause ahead of it read for another row: the
   * write rewrites the vertex under another type, and a later row reads the replacement (issue #13655, see
   * {@link #observeClause}).
   */
  private boolean removeWritesConflictingLabel(final RemoveClause removeClause, final Set<String> shadowed) {
    if (removeClause == null || !anyRead && pendingLabelReads.isEmpty())
      return false;
    for (final RemoveClause.RemoveItem item : removeClause.getItems())
      if (item.getType() == RemoveClause.RemoveItem.RemoveType.LABELS && labelWriteConflicts(item.getVariable(), shadowed, true))
        return true;
    return false;
  }

  /** The SET counterpart of {@link #removeWritesConflictingLabel}. */
  private boolean setWritesConflictingLabel(final SetClause setClause, final Set<String> shadowed) {
    if (setClause == null || setClause.isEmpty() || !anyRead && pendingLabelReads.isEmpty())
      return false;
    for (final SetClause.SetItem item : setClause.getItems())
      if (item.getType() == SetClause.SetType.LABELS && labelWriteConflicts(item.getVariable(), shadowed, true))
        return true;
    return false;
  }

  /**
   * The label actions of a MERGE in the body of a FOREACH or of a {@code CALL} subquery, weighed as a SET: any read in flight
   * conflicts, since the action can relabel a node that the read enumerates.
   */
  private boolean mergeWritesConflictingLabel(final MergeClause mergeClause, final Set<String> shadowed) {
    return setWritesConflictingLabel(mergeClause.getOnCreateSet(), shadowed)
        || setWritesConflictingLabel(mergeClause.getOnMatchSet(), shadowed);
  }

  /** A FOREACH whose body, at any nesting depth, writes a label that conflicts, see {@link #removeWritesConflictingLabel}. */
  private boolean foreachWritesConflictingLabel(final ForeachClause foreachClause, final Set<String> shadowed) {
    if (!anyRead && pendingLabelReads.isEmpty())
      return false;
    // the loop variable is a name of the body: a write through it is not a write through the outer variable it may shadow
    final Set<String> bodyShadowed = new HashSet<>(shadowed);
    bodyShadowed.add(foreachClause.getVariable());
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean conflicts = switch (innerClause.getType()) {
        case SET -> setWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed);
        case REMOVE -> removeWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed);
        case MERGE -> mergeWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed);
        case FOREACH -> foreachWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed);
        default -> false;
      };
      if (conflicts)
        return true;
    }
    return false;
  }

  /**
   * Whether a label write through {@code variable} (null: an expression) conflicts: any read in flight does, as a pending label
   * read of another row does. A read through the same variable is safe when that variable holds a different entity on every row.
   */
  private boolean labelWriteConflicts(final String variable, final Set<String> shadowed, final boolean inFlight) {
    if (inFlight && anyRead)
      return true;
    final boolean ownRowOnly = variable != null && !shadowed.contains(variable) && rowUniqueVariables.contains(variable);
    for (final String read : pendingLabelReads)
      if (!ownRowOnly || !variable.equals(read))
        return true;
    return false;
  }

  /**
   * True when the {@code ON CREATE SET} / {@code ON MATCH SET} of a MERGE writes a label while a read is in flight, or a label a
   * clause ahead of it read for another row: it is weighed as a SET is (see {@link #removeWritesConflictingLabel}). The pattern of
   * the MERGE says nothing about the node an action relabels, so it cannot stand in for the action (issue #14873:
   * {@code MATCH (n:A) MERGE (m:B {k: 1}) ON MATCH SET n:C} answered 2899 rows for 1500 :A nodes, the scan of :A meeting the
   * nodes the action had rewritten under the type of :A:C). The one action no read in flight can meet is the {@code ON CREATE SET}
   * label of a node the MERGE creates, when the read names none of the labels that node ends with, see
   * {@link #createdNodeStaysUnread}.
   *
   * @param boundVariables the names bound before the MERGE runs: a node of its pattern that names one of them is not created
   */
  public boolean needsBarrierForLabelWrites(final MergeClause mergeClause, final Set<String> boundVariables) {
    if (mergeClause == null || !anyRead && pendingLabelReads.isEmpty())
      return false;
    if (setWritesConflictingLabel(mergeClause.getOnMatchSet(), Set.of()))
      return true;
    final SetClause onCreate = mergeClause.getOnCreateSet();
    if (onCreate == null)
      return false;
    for (final SetClause.SetItem item : onCreate.getItems())
      if (item.getType() == SetClause.SetType.LABELS && labelWriteConflicts(item.getVariable(), Set.of(),
          !createdNodeStaysUnread(item, mergeClause.getPathPattern(), boundVariables)))
        return true;
    return false;
  }

  /**
   * Whether the {@code ON CREATE SET} label {@code item} relabels a node its MERGE creates, and no read in flight can meet that
   * node with the labels it ends with. A created node holds the labels its pattern names and the ones their types inherit, so with
   * the labels of the action it holds a set the planner knows, which is weighed as the labels of a created node are
   * ({@link #isReadNodeLabel}). The node the MERGE matches instead ({@code ON MATCH SET}) can carry any label besides the ones
   * of its pattern, so its relabelling is never exempt. Without this, the common shape of a MATCH feeding a MERGE that tags what
   * it creates ({@code MATCH (p:Person) MERGE (c:City {name: p.city}) ON CREATE SET c:New}) would materialise every row of the
   * MATCH for a write that the MATCH cannot see.
   */
  private boolean createdNodeStaysUnread(final SetClause.SetItem item, final PathPattern pathPattern, final Set<String> boundVariables) {
    final String variable = item.getVariable();
    if (variable == null || pathPattern == null || boundVariables == null || boundVariables.contains(variable)
        || item.hasLabelExpressions() || readsAnyNodeLabel)
      return false;
    boolean created = false;
    for (final NodePattern node : pathPattern.getNodes()) {
      if (!variable.equals(node.getVariable()))
        continue;
      if (node.hasDynamicLabels() || !node.hasLabels())
        return false;
      for (final String label : node.getLabels())
        if (isReadNodeLabel(label))
          return false;
      created = true;
    }
    // a name the pattern gives no node (a relationship, the path) is not a created node of a known label set
    if (!created || item.getLabels() == null)
      return false;
    for (final String label : item.getLabels())
      if (isReadNodeLabel(label))
        return false;
    return true;
  }

  /**
   * Folds the property writes of a SET into the write footprint. A {@code SET n = {..}} / {@code SET n += {..}} or a
   * key computed per row writes keys the planner cannot name, so it raises the "writes anything" flag instead.
   */
  public void observeWrite(final SetClause setClause) {
    if (setClause == null)
      return;
    writePending = true;
    writeSeen = true;
    readCallsAwaitingBarrier = null;
    for (final SetClause.SetItem item : setClause.getItems()) {
      switch (item.getType()) {
      case PROPERTY -> observePropertyWrite(item.getProperty(), item.getKeyExpression());
      case REPLACE_MAP, MERGE_MAP -> writesAnyPropertyKey = true;
      default -> {
        // a label write is weighed by needsBarrier(SetClause)
      }
      }
    }
  }

  /** Folds the property removals of a REMOVE into the write footprint: removing a key changes what a later read sees. */
  public void observeWrite(final RemoveClause removeClause) {
    if (removeClause == null)
      return;
    writePending = true;
    writeSeen = true;
    readCallsAwaitingBarrier = null;
    for (final RemoveClause.RemoveItem item : removeClause.getItems())
      if (item.getType() == RemoveClause.RemoveItem.RemoveType.PROPERTY)
        observePropertyWrite(item.getProperty(), item.getKeyExpression());
  }

  /** Folds the ON CREATE / ON MATCH property writes of a MERGE into the write footprint. */
  public void observeWrite(final MergeClause mergeClause) {
    if (mergeClause == null)
      return;
    writePending = true;
    writeSeen = true;
    readCallsAwaitingBarrier = null;
    observeWrite(mergeClause.getOnCreateSet());
    observeWrite(mergeClause.getOnMatchSet());
  }

  /** A write procedure is opaque: it can write any property. */
  public void observeWriteProcedure() {
    writePending = true;
    writeSeen = true;
    readCallsAwaitingBarrier = null;
    writesAnyPropertyKey = true;
  }

  /**
   * The property writes of a statement's clauses, read once for the whole plan: a {@code SET} or {@code REMOVE} of a key,
   * a {@code SET} of a whole map or of a key computed per row, the {@code ON CREATE} / {@code ON MATCH} of a MERGE, the
   * clauses of a FOREACH, and any clause whose writes the planner cannot see (a procedure call, a subquery), which counts as
   * writing every key. CREATE and the label writes are not counted: they get a barrier of their own, see
   * {@link #needsBarrier(CreateClause, Set)}. An index walked by such a statement reads its whole range before the first
   * write, or the statement meets the entries it moved (issue #10251), so {@link #writesAnyPropertyOf} is asked once per
   * index read of the plan.
   * <p>
   * The opaque clauses are counted conservatively: a read-only subquery or procedure then costs the range scans of the
   * statement their streaming, never a wrong answer. It arises for the optimizer in a statement it plans by its runs of MATCH
   * clauses (#15799), which may hold a subquery or a procedure call after a run, and for the prefix seeks of {@code MatchNodeStep}
   * (issue #15815). A statement the optimizer plans whole holds neither (see
   * {@code CypherExecutionPlan.canUseOptimizedPhysicalPlan()}).
   */
  public static CypherEagernessAnalyzer ofPropertyWrites(final List<ClauseEntry> clauses) {
    final CypherEagernessAnalyzer writes = new CypherEagernessAnalyzer();
    if (clauses != null && writesUnseen(clauses, writes))
      writes.writesAnyPropertyKey = true;
    return writes;
  }

  /** Whether the writes folded in can write one of {@code keys}, see {@link #ofPropertyWrites(List)}. */
  public boolean writesAnyPropertyOf(final Collection<String> keys) {
    if (writesAnyPropertyKey)
      return true;
    for (final String key : keys)
      if (writtenPropertyKeys.contains(key))
        return true;
    return false;
  }

  /** Folds the property writes of the clauses into {@code writes}, and answers whether one of them writes what it cannot name. */
  private static boolean writesUnseen(final List<ClauseEntry> clauses, final CypherEagernessAnalyzer writes) {
    for (final ClauseEntry entry : clauses) {
      switch (entry.getType()) {
      case SET -> writes.observeWrite((SetClause) entry.getClause());
      case REMOVE -> writes.observeWrite((RemoveClause) entry.getClause());
      case MERGE -> writes.observeWrite((MergeClause) entry.getClause());
      case FOREACH -> {
        if (writesUnseen(((ForeachClause) entry.getClause()).getInnerClauses(), writes))
          return true;
      }
      case CALL, SUBQUERY -> {
        return true;
      }
      default -> {
        // reads, CREATE and DELETE write no property of a record that already exists
      }
      }
    }
    return false;
  }

  // The names bound ahead of a clause when the planner does not track them: every name, so that no variable is taken for one
  // a clause binds anew on every row (a CREATE of a bound node creates nothing for it). Only contains() answers: observeClause()
  // asks nothing else of its boundVariables, and the set must never be iterated, sized or copied
  private static final Set<String> EVERY_NAME_BOUND = new AbstractSet<>() {
    @Override
    public boolean contains(final Object name) {
      return true;
    }

    @Override
    public Iterator<String> iterator() {
      return Collections.emptyIterator();
    }

    @Override
    public int size() {
      return 0;
    }
  };

  /**
   * Whether a clause after the SET, REMOVE, MERGE, FOREACH or CALL subquery at {@code writeIndex} reads per row a property or a
   * label that write writes, or an entity whole ({@code RETURN n}, {@code properties(n)}, a node handed to a function), so that the write must run for
   * every row before the first row moves on (issue #12656). When nothing after it does, the write hands its rows out as it writes
   * them and the rows run clause after clause in their order, as in Neo4j, which plants its {@code Eager} only where a later
   * read conflicts with an earlier write: in {@code SET n.a = row.v FOREACH (_ IN CASE WHEN row.v IS NULL THEN [1] ELSE [] END |
   * REMOVE n.a)} the FOREACH of a row no longer runs after the SET of every later row (issue #13120).
   * <p>
   * Reads are weighed by key, as {@link #needsBarrierForPropertyWrites(SetClause)} weighs them in the other direction: a read of
   * {@code row.v} does not conflict with a write of {@code n.a}, and a read of a variable known to hold no record (an UNWIND of a
   * literal list or of a parameter of plain maps) conflicts with nothing. The graph reads of the clauses after it (a MATCH, a
   * MERGE, a procedure, a subquery) are not weighed here: {@code GraphReadAnalysis.graphReadFollows} answers them. A LIMIT or a
   * statement-level WHERE after it keeps it draining, as does anything this method cannot see, so an unsure answer costs the
   * streaming and never the order the reads see.
   *
   * @param statement  the statement whose clauses these are, for its RETURN, ORDER BY, WHERE and LIMIT
   * @param clauses    the statement's clauses in textual order
   * @param writeIndex the index of the write clause in {@code clauses}
   * @param parameters the parameters of the execution being planned, or null
   */
  public static boolean writeIsReadLater(final CypherStatement statement, final List<ClauseEntry> clauses, final int writeIndex,
      final Map<String, Object> parameters) {
    if (clauses == null || writeIndex < 0 || writeIndex >= clauses.size())
      return true;
    if (statement != null && (statement.getLimit() != null || statement.getWhereClause() != null))
      return true;
    final ClauseEntry write = clauses.get(writeIndex);
    // asked only when no graph read follows the write, so there is no label read to weigh against the schema
    final CypherEagernessAnalyzer reads = new CypherEagernessAnalyzer(true, parameters, null);
    // what the clauses up to the write bind (the variables that hold no record), without the reads they make
    for (int i = 0; i <= writeIndex; i++)
      reads.observeClause(clauses.get(i), false, EVERY_NAME_BOUND);
    reads.clearReadFootprint();

    boolean drained = false;
    for (int i = writeIndex + 1; i < clauses.size() && !drained; i++) {
      final ClauseEntry entry = clauses.get(i);
      if (entry.getType() == ClauseEntry.ClauseType.WITH) {
        final WithClause withClause = entry.getTypedClause();
        if (withClause.getLimit() != null)
          return true;
        reads.observeWholeEntityReads(withClause);
        // an aggregation reads its whole input before it hands out a row: what follows it reads the writes of every row
        drained = withClause.hasAggregations();
      } else
        CypherExpressionWalker.walk(entry, reads.new WholeEntityReadCollector(false, Set.of()));
      reads.observeClause(entry, false, EVERY_NAME_BOUND);
    }

    if (!drained && statement != null) {
      final List<Expression> statementReads = new ArrayList<>();
      if (statement.getReturnClause() != null)
        for (final ReturnClause.ReturnItem item : statement.getReturnClause().getReturnItems())
          statementReads.add(item.getExpression());
      if (statement.getOrderByClause() != null)
        for (final OrderByClause.OrderByItem item : statement.getOrderByClause().getItems())
          statementReads.add(item.getExpressionAST());
      for (final Expression expression : statementReads)
        reads.observeExpressionReads(expression);
    }

    if (reads.anyRead)
      return true;
    // The uniqueness the clauses after the write gave a variable (a grouping key) does not hold where the write runs: several
    // rows of the input can bind the same entity, and a read of it after the grouping reads the writes of all of them, whatever
    // the write (issues #14476, #15218)
    reads.rowUniqueVariables.clear();
    return switch (write.getType()) {
      case SET -> reads.setIsRead(write.getTypedClause());
      case REMOVE -> {
        final RemoveClause removeClause = write.getTypedClause();
        yield reads.needsBarrierForPropertyWrites(removeClause) || reads.needsBarrier(removeClause);
      }
      case MERGE -> {
        final MergeClause mergeClause = write.getTypedClause();
        // a SET right after the MERGE can be absorbed by its step, which then writes it too
        final ClauseEntry next = writeIndex + 1 < clauses.size() ? clauses.get(writeIndex + 1) : null;
        yield reads.needsBarrierForPropertyWrites(mergeClause) || reads.needsBarrierForLabelWrites(mergeClause, EVERY_NAME_BOUND)
            || reads.setIsRead(mergeClause.getOnCreateSet()) || reads.setIsRead(mergeClause.getOnMatchSet())
            || (next != null && next.getType() == ClauseEntry.ClauseType.SET && reads.setIsRead(next.getTypedClause()));
      }
      case FOREACH -> {
        // only a body of property writes is run row by row (issue #14476): any other body keeps the drain
        final ForeachClause foreachClause = write.getTypedClause();
        if (!bodyOnlySetsAndRemoves(foreachClause))
          yield true;
        yield reads.needsBarrierForPropertyWrites(foreachClause) || reads.needsBarrier(foreachClause, EVERY_NAME_BOUND);
      }
      case SUBQUERY -> {
        // the variables of the body are its own scope: its writes are weighed by key alone (issue #16085)
        final SubqueryClause subqueryClause = write.getTypedClause();
        yield reads.needsBarrierForPropertyWrites(subqueryClause.getInnerStatement()) || reads.needsBarrier(subqueryClause);
      }
      default -> true;
    };
  }

  /**
   * Whether the body of a CALL subquery can write a property or a label of a record that exists already, which a row of an earlier
   * run can hold: a SET, a REMOVE, a MERGE with actions or a write procedure, at any depth of a FOREACH, a nested CALL or a UNION.
   * A body that only creates or deletes records does not, and one that kept no clause order can (issue #16085).
   */
  public static boolean writesExistingRecords(final CypherStatement body) {
    if (body == null || body.isReadOnly())
      return false;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (writesExistingRecords(branch))
          return true;
      return false;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    return clauses == null || clauses.isEmpty() || clausesWriteExistingRecords(clauses);
  }

  private static boolean clausesWriteExistingRecords(final List<ClauseEntry> clauses) {
    for (final ClauseEntry entry : clauses) {
      final boolean writes = switch (entry.getType()) {
        case SET, REMOVE -> true;
        case MERGE -> {
          final MergeClause mergeClause = entry.getTypedClause();
          yield mergeClause.getOnCreateSet() != null || mergeClause.getOnMatchSet() != null;
        }
        case FOREACH -> clausesWriteExistingRecords(((ForeachClause) entry.getClause()).getInnerClauses());
        case SUBQUERY -> writesExistingRecords(((SubqueryClause) entry.getClause()).getInnerStatement());
        case CALL -> SimpleCypherStatement.isWriteProcedureCall((CallClause) entry.getClause());
        default -> false;
      };
      if (writes)
        return true;
    }
    return false;
  }

  /** Whether the body of a FOREACH, at any nesting depth, holds nothing but SET and REMOVE clauses. */
  private static boolean bodyOnlySetsAndRemoves(final ForeachClause foreachClause) {
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean propertyWrite = switch (innerClause.getType()) {
        case SET, REMOVE -> true;
        case FOREACH -> bodyOnlySetsAndRemoves(innerClause.getTypedClause());
        default -> false;
      };
      if (!propertyWrite)
        return false;
    }
    return true;
  }

  private boolean setIsRead(final SetClause setClause) {
    return setClause != null && (needsBarrierForPropertyWrites(setClause) || needsBarrier(setClause));
  }

  /** The reads of a WITH: its items but the ones that forward a variable as it is, its WHERE and its ORDER BY. */
  private void observeWholeEntityReads(final WithClause withClause) {
    final WholeEntityReadCollector collector = new WholeEntityReadCollector(false, Set.of());
    for (final ReturnClause.ReturnItem item : withClause.getItems())
      if (!(item.getExpression() instanceof VariableExpression))
        CypherExpressionWalker.walk(item.getExpression(), collector);
    if (withClause.getWhereClause() != null && withClause.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(withClause.getWhereClause().getConditionExpression(), collector);
    if (withClause.getOrderByClause() != null)
      for (final OrderByClause.OrderByItem item : withClause.getOrderByClause().getItems())
        CypherExpressionWalker.walk(item.getExpressionAST(), collector);
  }

  /** Every read of one expression the statement evaluates after its clauses (a RETURN item, an ORDER BY key). */
  private void observeExpressionReads(final Expression expression) {
    if (expression == null)
      return;
    CypherExpressionWalker.walk(expression, collectorFor(List.of()));
    CypherExpressionWalker.walk(expression, new PropertyReadCollector(pendingPropertyReads, false, Set.of(), List.of(), Map.of()));
    CypherExpressionWalker.walk(expression, new LabelReadCollector(false, Set.of(), List.of()));
    CypherExpressionWalker.walk(expression, new WholeEntityReadCollector(false, Set.of()));
  }

  /**
   * Collects a variable an expression reads whole, as a read of every key and of the labels: {@code RETURN n},
   * {@code properties(n)}, {@code collect(n)}, {@code DELETE n}. A property access reads through the name and is not one.
   */
  private final class WholeEntityReadCollector implements CypherExpressionWalker.Visitor {
    private final boolean     nested;
    private final Set<String> shadowed;
    // the names the bodies around the expression bind themselves, see withBoundBy()
    private final Set<String> bodyBound;

    private WholeEntityReadCollector(final boolean nested, final Set<String> shadowed) {
      this(nested, shadowed, Set.of());
    }

    private WholeEntityReadCollector(final boolean nested, final Set<String> shadowed, final Set<String> bodyBound) {
      this.nested = nested;
      this.shadowed = shadowed;
      this.bodyBound = bodyBound;
    }

    @Override
    public void visit(final Expression expression) {
      if (!(expression instanceof VariableExpression variable))
        return;
      final String name = variable.getVariableName();
      // a value of the outer query a body imports and does not bind again holds no record in the body either (issue #16131)
      if (nested && name != null && !shadowed.contains(name) && !bodyBound.contains(name) && nonRecordVariables.contains(name))
        return;
      final boolean known = !nested && name != null && !shadowed.contains(name);
      observePropertyRead(pendingPropertyReads, known ? name : null, null, null);
      if (!known || !nonRecordVariables.contains(name))
        pendingLabelReads.add(known ? name : null);
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return new WholeEntityReadCollector(true, shadowed, withBoundBy(bodyBound, statement));
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new WholeEntityReadCollector(nested, local, bodyBound);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.FOREACH) {
        final Set<String> local = new HashSet<>(shadowed);
        local.add(((ForeachClause) entry.getClause()).getVariable());
        return new WholeEntityReadCollector(nested, local, bodyBound);
      }
      return this;
    }
  }

  /**
   * Collects the entities the arguments of a procedure call hand over, as a read of every key and of the labels (issue #15274):
   * the variables of an argument, but not the ones a function that answers a scalar is handed as they are, and not a name that is
   * a value holding no record as seen from the call, which a subquery body that imports it and does not bind it again still sees.
   * What {@link WholeEntityReadCollector} does for the clauses that read an entity whole, with the two exceptions that only a value
   * handed to a procedure has.
   */
  private final class ProcedureArgumentReadCollector implements CypherExpressionWalker.Visitor {
    private final boolean     nested;
    private final Set<String> shadowed;
    private final Set<String> bodyBound;
    // the variables a function that answers a scalar is handed as they are (id(r), size([r]), size(coalesce([r], []))): no read.
    // A function inside the argument (size(toJson(head([r])))) still reads the entity, and one that is unknown makes it one again
    private final ScalarOperands scalars;

    private ProcedureArgumentReadCollector(final boolean nested, final Set<String> shadowed, final Set<String> bodyBound,
        final ScalarOperands scalars) {
      this.nested = nested;
      this.shadowed = shadowed;
      this.bodyBound = bodyBound;
      this.scalars = scalars;
    }

    @Override
    public void visit(final Expression expression) {
      if (scalars.isSpared(expression) || !(expression instanceof VariableExpression variable))
        return;
      final String name = variable.getVariableName();
      final boolean local = name == null || shadowed.contains(name);
      // a name of the outer query: neither a local binding nor one a body around the call binds itself
      if (!local && !bodyBound.contains(name) && nonRecordVariables.contains(name))
        return;
      final String known = !nested && !local ? name : null;
      observePropertyRead(pendingPropertyReads, known, null, null);
      pendingLabelReads.add(known);
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return new ProcedureArgumentReadCollector(true, shadowed, withBoundBy(bodyBound, statement), scalars);
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new ProcedureArgumentReadCollector(nested, local, bodyBound, scalars);
    }
  }

  private void observePropertyWrite(final String property, final Expression keyExpression) {
    if (property == null || keyExpression != null)
      writesAnyPropertyKey = true;
    else
      writtenPropertyKeys.add(property);
  }

  /**
   * Folds one clause into the per-row read footprint the {@code needsBarrierForPropertyWrites} methods weigh a later write
   * against, and into what is known about the variables of the rows it hands on. Called once per clause, after the barrier
   * in front of it was decided: a clause applies its own writes row by row, so its own reads never conflict with them.
   * <p>
   * Cypher runs a clause for every row before the next clause starts, so in
   * {@code UNWIND range(1, 101) AS i WITH n, n.k AS snapshot REMOVE n.k} every row projects 42 before the REMOVE runs for
   * any of them. Streamed, the projection of the 101st row ran after the REMOVE of the first 100, which had already taken
   * the property off the one node they all share, and it answered null (issue #11005). A write therefore needs the barrier
   * when it writes a key such a read reads, unless both go through the same variable and that variable holds a different
   * entity on every row: then the write of a row cannot reach the read of another one, and
   * {@code MATCH (n:P) WITH n, n.k AS old SET n.k = old + 1} keeps streaming.
   * <p>
   * The reads of a MATCH's own pattern and WHERE are kept apart: they select which entities a row binds rather than project a
   * value into it. A write that names their key ({@code SET n.k}, {@code REMOVE n.k}, {@code SET n += {k: ..}}) conflicts with
   * them, so {@code MATCH (a)-[:R]->(c) WHERE c.k = 1 SET c.k = 2} matches every row before the first SET runs (issue #11173).
   * An opaque write ({@code SET n += map}, {@code SET n = map}, a computed key) can rewrite any key, so it conflicts with every
   * one of them, with one exception that keeps the upserts streaming: the map is the very variable the key is looked up by
   * ({@code MATCH (n {id: row.id}) SET n += row}, {@code WHERE n.id = row.id}), which rewrites the key with the value it was found
   * by. Planting the barrier there would hold the whole file of a {@code LOAD CSV} in memory (issue #11230).
   *
   * @param startsStatement whether the clause is the first one of the statement or of a subquery body, i.e. receives a
   *                        single row
   * @param boundVariables  the names bound before the clause runs
   */
  public void observeClause(final ClauseEntry entry, final boolean startsStatement, final Set<String> boundVariables) {
    // a clause that binds names can rebind either name of a pair of mergeKeyPairs to another value: a WITH, and an UNWIND, a
    // LOAD CSV, a procedure's YIELD or a subquery's RETURN, which may shadow a name already in scope
    if (entry != null)
      switch (entry.getType()) {
      case WITH, UNWIND, LOAD_CSV, CALL, SUBQUERY -> mergeKeyPairs.clear();
      default -> {
      }
      }
    if (entry == null || !tracksPropertyReads)
      return;
    boundInReads = boundVariables == null ? Set.of() : boundVariables;
    foldsAMatch = false;
    observeEmbeddedReads(entry);
    if (entry.getType() == ClauseEntry.ClauseType.MATCH)
      CypherExpressionWalker.walk(entry,
          new PropertyReadCollector(pendingMatchReads, false, Set.of(), List.of(), samePropertyPairs(entry.getTypedClause(), projectedProperties)));
    else {
      final List<PathPattern> ownPatterns = switch (entry.getType()) {
        case CREATE -> ((CreateClause) entry.getClause()).getPathPatterns();
        case MERGE -> {
          final PathPattern merged = ((MergeClause) entry.getClause()).getPathPattern();
          yield merged != null ? List.of(merged) : List.of();
        }
        default -> List.of();
      };
      // a FOREACH loop variable is a name of the loop, not the outer variable it may shadow
      final Set<String> shadowed = entry.getType() == ClauseEntry.ClauseType.FOREACH ?
          Set.of(((ForeachClause) entry.getClause()).getVariable()) :
          Set.of();
      CypherExpressionWalker.walk(entry, new PropertyReadCollector(pendingPropertyReads, false, shadowed, ownPatterns, Map.of()));
      CypherExpressionWalker.walk(entry, new LabelReadCollector(false, shadowed, ownPatterns));
    }

    // the walk above reaches the procedure calls of a subquery body (PropertyReadCollector#forClauseEntry), not the clause itself
    if (entry.getType() == ClauseEntry.ClauseType.CALL)
      observeProcedureArguments(entry.getTypedClause(), false, Set.of(), Set.of());

    switch (entry.getType()) {
    case MATCH -> {
      final String variable = startsStatement ? singleNodeVariable(entry.getTypedClause()) : null;
      rowUniqueVariables.clear();
      if (variable != null && (boundVariables == null || !boundVariables.contains(variable)))
        rowUniqueVariables.add(variable);
    }
    case WITH -> observeProjection(entry.getTypedClause());
    case UNWIND -> {
      final UnwindClause unwind = entry.getTypedClause();
      rowUniqueVariables.clear();
      if (cannotHoldRecord(unwind.getListExpression()) || parameterHoldsNoRecord(unwind.getListExpression()))
        nonRecordVariables.add(unwind.getVariable());
      else
        nonRecordVariables.remove(unwind.getVariable());
    }
    case LOAD_CSV -> {
      rowUniqueVariables.clear();
      nonRecordVariables.add(((LoadCSVClause) entry.getClause()).getVariable());
    }
    case CREATE -> {
      // every row creates entities of its own
      for (final PathPattern pathPattern : ((CreateClause) entry.getClause()).getPathPatterns()) {
        for (final NodePattern node : pathPattern.getNodes())
          observeCreated(node.getVariable(), boundVariables);
        for (final RelationshipPattern relationship : pathPattern.getRelationships())
          observeCreated(relationship.getVariable(), boundVariables);
      }
    }
    case MERGE -> rowUniqueVariables.clear(); // a MERGE can match several rows per row
    case CALL -> {
      // a procedure yield can match several rows per row, and rebinds each name it yields to a value no earlier classification covers
      rowUniqueVariables.clear();
      final CallClause call = entry.getTypedClause();
      if (call.isYieldAll())
        nonRecordVariables.clear();
      else if (call.hasYield())
        for (final CallClause.YieldItem item : call.getYieldItems())
          nonRecordVariables.remove(item.getOutputName());
    }
    case SUBQUERY -> {
      // a unit subquery hands on each row once, one that returns can hand it on several times
      // (a UNION answers the RETURN of its first branch only, so it counts as returning)
      final CypherStatement body = ((SubqueryClause) entry.getClause()).getInnerStatement();
      if (body instanceof UnionStatement || body.getReturnClause() != null)
        rowUniqueVariables.clear();
    }
    default -> {
      // SET, REMOVE, DELETE and FOREACH hand on the rows they receive
    }
    }
  }

  /**
   * Folds the arguments of a procedure call into the reads of the clauses planned since the last barrier (issue #15274). A procedure
   * is opaque Java code: it reads through the entities it is handed (the relationships of a path, the properties of a node) whatever
   * key it asks for, so every variable of an argument is a read of every key and of the labels, as the whole entity of a {@code
   * RETURN n} is. Without it a later write met no read to conflict with: in {@code MATCH p = ... CALL (p) { CALL probe(p) YIELD
   * values ... } CALL (p) { UNWIND relationships(p) AS r SET r.k5 = true }} the procedure of a row read the {@code k5} the {@code SET}
   * of an earlier row had already written to a relationship the two paths share, and the same query with a pass-through
   * {@code WITH *} answered otherwise.
   * <p>
   * A literal or a parameter hands over no entity of the row, so the shapes that pass plain values keep streaming: a variable known
   * to hold no record (an UNWIND of a literal list, a parameter of plain maps), also when the call is in the body of a subquery that
   * imports it and does not bind the name again, and the variables a function that answers a scalar is handed as they are
   * ({@code id(r)}, {@code size([r])}): the procedure gets the number, not the entity. A function inside such an argument still
   * reads it ({@code size(apoc.convert.toJson(head([r])))}).
   *
   * @param nested    whether the call is in the body of a subquery, whose variables are not the outer ones
   * @param shadowed  the names a local binding shadows at the call
   * @param bodyBound the names the bodies around the call bind themselves, see {@link #withBoundBy}
   */
  private void observeProcedureArguments(final CallClause callClause, final boolean nested, final Set<String> shadowed,
      final Set<String> bodyBound) {
    if (callClause == null || callClause.getArguments() == null || callClause.getArguments().isEmpty())
      return;
    for (final Expression argument : callClause.getArguments())
      CypherExpressionWalker.walk(argument, new ProcedureArgumentReadCollector(nested, shadowed, bodyBound, new ScalarOperands(false)));
  }

  /**
   * The names bound by the bodies around a clause: {@code enclosing} plus the names the clauses of {@code body} bind (its patterns,
   * its UNWIND variables, what its procedures YIELD, what its WITH projects, what its subqueries RETURN). A variable of the body
   * that is not among them can only be one the outer query bound and the body imports. Position does not matter, so a name bound
   * after the clause that reads it still counts: that only makes an answer more careful. {@link #EVERY_NAME_BOUND} when the names
   * cannot be told (a body that kept no clause order, a {@code YIELD *}, a {@code RETURN *}).
   */
  private static Set<String> withBoundBy(final Set<String> enclosing, final CypherStatement body) {
    if (enclosing == EVERY_NAME_BOUND)
      return enclosing;
    final Set<String> names = new HashSet<>(enclosing);
    return addNamesBoundBy(body, names) ? names : EVERY_NAME_BOUND;
  }

  private static boolean addNamesBoundBy(final CypherStatement body, final Set<String> names) {
    if (body == null)
      return false;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (!addNamesBoundBy(branch, names))
          return false;
      return true;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty())
      return false;
    final Set<String> ignored = new HashSet<>();
    for (final ClauseEntry clause : clauses)
      switch (clause.getType()) {
      case MATCH -> bindNames(((MatchClause) clause.getClause()).getPathPatterns(), names, ignored);
      case CREATE -> bindNames(((CreateClause) clause.getClause()).getPathPatterns(), names, ignored);
      case MERGE -> {
        final PathPattern merged = ((MergeClause) clause.getClause()).getPathPattern();
        if (merged != null)
          bindNames(List.of(merged), names, ignored);
      }
      case UNWIND -> names.add(((UnwindClause) clause.getClause()).getVariable());
      case LOAD_CSV -> names.add(((LoadCSVClause) clause.getClause()).getVariable());
      case FOREACH -> names.add(((ForeachClause) clause.getClause()).getVariable());
      case CALL -> {
        final CallClause call = clause.getTypedClause();
        if (call.isYieldAll())
          return false;
        if (call.hasYield())
          for (final CallClause.YieldItem item : call.getYieldItems())
            names.add(item.getOutputName());
      }
      case WITH -> {
        for (final ReturnClause.ReturnItem item : ((WithClause) clause.getClause()).getItems())
          // WITH i keeps the value the name already had (the import of a CALL { WITH i ... }): not a new binding
          if (!item.isStar() && !(item.getExpression() instanceof VariableExpression variable && variable.getVariableName() != null
              && variable.getVariableName().equals(item.getOutputName())))
            names.add(item.getOutputName());
      }
      case SUBQUERY -> {
        final CypherStatement inner = ((SubqueryClause) clause.getClause()).getInnerStatement();
        // a UNION answers the RETURN of its first branch only
        final CypherStatement returning = inner instanceof UnionStatement union && !union.getQueries().isEmpty() ?
            union.getQueries().getFirst() :
            inner;
        final ReturnClause returnClause = returning != null ? returning.getReturnClause() : null;
        if (returnClause != null)
          for (final ReturnClause.ReturnItem item : returnClause.getReturnItems()) {
            if (item.isStar())
              return false;
            names.add(item.getOutputName());
          }
      }
      default -> {
      }
      }
    return true;
  }

  /**
   * Whether {@code expression} is a parameter whose value, in the execution being planned, is a list of maps and scalars: what an
   * application sends as the rows of a batch over HTTP or Bolt. An UNWIND of it binds plain values, as an UNWIND of a literal
   * list does, so a property read of the variable reads a map entry no record write can change. A record in the list keeps it
   * one that can hold a record.
   */
  private boolean parameterHoldsNoRecord(final Expression expression) {
    if (parameters == null || !(expression instanceof ParameterExpression parameter))
      return false;
    final Object value = parameters.get(parameter.getParameterName());
    if (!(value instanceof Collection<?> rows))
      return false;
    for (final Object row : rows)
      if (row != null && !isScalar(row) && (!(row instanceof Map) || row instanceof Identifiable))
        return false;
    return true;
  }

  private boolean isScalarParameter(final ParameterExpression parameter) {
    return parameters != null && isScalar(parameters.get(parameter.getParameterName()));
  }

  private static boolean isScalar(final Object value) {
    return value instanceof String || value instanceof Number || value instanceof Boolean;
  }

  /**
   * True when a SET evaluates a value that reads the graph (an {@code EXISTS} / {@code COUNT} / {@code COLLECT} subquery, a
   * pattern predicate or a pattern comprehension) behind a write no barrier has drained. The clause before the SET runs for
   * every row first, so the value sees what that clause wrote for all of them: folded into the CREATE or MERGE before it the
   * value saw only the nodes of the earlier rows, and streamed behind it only those of the first pull batches (issue #14943).
   */
  public boolean needsBarrierForGraphReads(final SetClause setClause) {
    if (!writePending || setClause == null)
      return false;
    for (final SetClause.SetItem item : setClause.getItems())
      if (readsGraph(item.getValueExpression()))
        return true;
    return false;
  }

  /**
   * True when evaluating {@code expression} reads the graph: it holds an {@code EXISTS} / {@code COUNT} / {@code COLLECT}
   * subquery, a pattern predicate, a pattern comprehension or a shortest path. Such a value depends on which records exist
   * when it runs, so it is not the same before a node's first save as after it (issue #14943).
   */
  public static boolean readsGraph(final Expression expression) {
    if (expression == null)
      return false;
    final GraphReadDetector detector = new GraphReadDetector();
    CypherExpressionWalker.walk(expression, detector);
    return detector.reads;
  }

  /** Whether a walk met a graph read: a pattern, or a subquery expression whatever its body. */
  private static final class GraphReadDetector implements CypherExpressionWalker.Visitor {
    private boolean reads = false;

    @Override
    public void visit(final Expression expression) {
      if (expression instanceof ExistsExpression || expression instanceof CountExpression || expression instanceof CollectExpression)
        reads = true;
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      reads = true;
    }
  }

  /** True when a SET writes a key a clause ahead of it read for another row, see {@link #observeClause}. */
  public boolean needsBarrierForPropertyWrites(final SetClause setClause) {
    return setClause != null && hasPropertyReads() && setWritesConflict(setClause, Set.of());
  }

  /** The REMOVE counterpart of {@link #needsBarrierForPropertyWrites(SetClause)}. */
  public boolean needsBarrierForPropertyWrites(final RemoveClause removeClause) {
    return removeClause != null && hasPropertyReads() && removeWritesConflict(removeClause, Set.of());
  }

  /** The {@code ON CREATE SET} / {@code ON MATCH SET} counterpart of {@link #needsBarrierForPropertyWrites(SetClause)}. */
  public boolean needsBarrierForPropertyWrites(final MergeClause mergeClause) {
    return mergeClause != null && hasPropertyReads() && mergeWritesConflict(mergeClause, Set.of());
  }

  /** A FOREACH whose body, at any nesting depth, writes a key a clause ahead of it read for another row. */
  public boolean needsBarrierForPropertyWrites(final ForeachClause foreachClause) {
    return foreachClause != null && hasPropertyReads() && foreachWritesConflict(foreachClause, Set.of());
  }

  /**
   * A subquery body that writes a key a clause ahead of it read. The body's variables are its own scope, so its writes are
   * weighed by key alone.
   */
  public boolean needsBarrierForPropertyWrites(final CypherStatement body) {
    if (body == null || !hasPropertyReads() || body.isReadOnly())
      return false;
    if (body instanceof UnionStatement || body.getClausesInOrder() == null)
      return true;
    final CypherEagernessAnalyzer writes = ofPropertyWrites(body.getClausesInOrder());
    for (final PropertyReadSite read : pendingPropertyReads) {
      if (writes.writesAnyPropertyKey)
        return true;
      if (read.key() == null ? !writes.writtenPropertyKeys.isEmpty() : writes.writtenPropertyKeys.contains(read.key()))
        return true;
    }
    for (final PropertyReadSite read : pendingMatchReads)
      // an opaque write of the body can rewrite the key the MATCH found its entity by (issue #11230)
      if (writes.writesAnyPropertyKey || (read.key() == null ? !writes.writtenPropertyKeys.isEmpty() : writes.writtenPropertyKeys.contains(read.key())))
        return true;
    return false;
  }

  private boolean hasPropertyReads() {
    return !pendingPropertyReads.isEmpty() || !pendingMatchReads.isEmpty();
  }

  private boolean setWritesConflict(final SetClause setClause, final Set<String> shadowed) {
    if (setClause == null)
      return false;
    for (final SetClause.SetItem item : setClause.getItems()) {
      final String variable = item.getVariable();
      switch (item.getType()) {
      case PROPERTY -> {
        if (propertyWriteConflicts(variable, item.getKeyExpression() != null ? null : item.getProperty(), shadowed, null))
          return true;
      }
      case MERGE_MAP -> {
        if (item.getValueExpression() instanceof MapExpression map) {
          for (final String key : map.getEntries().keySet())
            if (propertyWriteConflicts(variable, key, shadowed, null))
              return true;
        } else if (propertyWriteConflicts(variable, null, shadowed, mapVariable(item.getValueExpression())))
          return true;
      }
      case REPLACE_MAP -> {
        if (propertyWriteConflicts(variable, null, shadowed, mapVariable(item.getValueExpression())))
          return true;
      }
      default -> {
        // a label write changes no property
      }
      }
    }
    return false;
  }

  private boolean removeWritesConflict(final RemoveClause removeClause, final Set<String> shadowed) {
    for (final RemoveClause.RemoveItem item : removeClause.getItems())
      if (item.getType() == RemoveClause.RemoveItem.RemoveType.PROPERTY
          && propertyWriteConflicts(item.getVariable(), item.getKeyExpression() != null ? null : item.getProperty(), shadowed, null))
        return true;
    return false;
  }

  private boolean mergeWritesConflict(final MergeClause mergeClause, final Set<String> shadowed) {
    return setWritesConflict(mergeClause.getOnCreateSet(), shadowed) || setWritesConflict(mergeClause.getOnMatchSet(), shadowed);
  }

  private boolean foreachWritesConflict(final ForeachClause foreachClause, final Set<String> shadowed) {
    // the loop variable is a name of the body: a write through it is not a write through the outer variable it may shadow
    final Set<String> bodyShadowed = new HashSet<>(shadowed);
    bodyShadowed.add(foreachClause.getVariable());
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean conflicts = switch (innerClause.getType()) {
        case SET -> setWritesConflict(innerClause.getTypedClause(), bodyShadowed);
        case REMOVE -> removeWritesConflict(innerClause.getTypedClause(), bodyShadowed);
        case MERGE -> mergeWritesConflict(innerClause.getTypedClause(), bodyShadowed);
        case FOREACH -> foreachWritesConflict(innerClause.getTypedClause(), bodyShadowed);
        default -> false;
      };
      if (conflicts)
        return true;
    }
    return false;
  }

  /**
   * Whether writing {@code key} (null: a key the planner cannot name) through {@code variable} (null: an expression) can
   * change what a pending read answers for another row. A read through the same variable is safe when that variable holds a
   * different entity on every row: the only row that reads the entity is the one that writes it.
   * <p>
   * A write that names a key conflicts with the MATCH reads of that key. An opaque one ({@code key} null) can write any key, so it
   * conflicts with every MATCH read, unless the map it writes is {@code mapVariable}, a variable the read is paired with
   * ({@link PropertyReadSite#pair}): {@code MATCH (n {id: row.id}) SET n += row} rewrites the key with the value it was found by
   * (issue #11230).
   */
  private boolean propertyWriteConflicts(final String variable, final String key, final Set<String> shadowed, final String mapVariable) {
    final boolean ownRowOnly = variable != null && !shadowed.contains(variable) && rowUniqueVariables.contains(variable);
    final boolean pairedMap = mapVariable != null && variable != null && !shadowed.contains(variable) && !shadowed.contains(mapVariable);
    for (final PropertyReadSite read : pendingPropertyReads) {
      if (key != null && read.key() != null && !key.equals(read.key()))
        continue;
      if (ownRowOnly && variable.equals(read.variable()))
        continue;
      if (key == null && pairedMap && read.key() != null && keepsMergeKey(variable, read.key(), mapVariable))
        continue;
      return true;
    }
    for (final PropertyReadSite read : pendingMatchReads) {
      if (key != null && read.key() != null && !key.equals(read.key()))
        continue;
      if (ownRowOnly && variable.equals(read.variable()))
        continue;
      if (key == null && pairedMap && read.key() != null
          && (isPairedLookup(read, variable, mapVariable) || keepsMergeKey(variable, read.key(), mapVariable)))
        continue;
      return true;
    }
    return false;
  }

  /**
   * Whether the map write {@code SET variable = mapVariable} gives {@code key} the value it holds: a MERGE looked {@code variable}
   * up by that key of {@code mapVariable}, see {@link #mergeKeyPairs}.
   */
  private boolean keepsMergeKey(final String variable, final String key, final String mapVariable) {
    return mergeKeyPairs.contains(new PropertyReadSite(variable, key, mapVariable));
  }

  /** Whether {@code read} is one side of an equality between {@code variable} and {@code mapVariable} on one key. */
  private static boolean isPairedLookup(final PropertyReadSite read, final String variable, final String mapVariable) {
    return read.pair() != null && ((variable.equals(read.variable()) && mapVariable.equals(read.pair()))
        || (mapVariable.equals(read.variable()) && variable.equals(read.pair())));
  }

  /** The variable a map write takes its map from, when the map is nothing but that variable, or null. */
  private static String mapVariable(final Expression map) {
    return map instanceof VariableExpression variable ? variable.getVariableName() : null;
  }

  /**
   * The property reads of a MATCH that look an entity up by the value of the same key of another variable, so that both sides
   * hold the same value on every row: {@code (n {id: row.id})}, and the conjuncts {@code n.id = row.id} of its WHERE. Each read
   * object maps to the variable of the opposite side. The side that is an inline key has no object of its own, and is paired
   * where its pattern is visited.
   */
  private static Map<Object, String> samePropertyPairs(final MatchClause matchClause, final Map<String, String[]> projectedProperties) {
    final Map<Object, String> pairs = new IdentityHashMap<>();
    if (matchClause == null)
      return pairs;
    for (final PathPattern pathPattern : matchClause.getPathPatterns()) {
      for (final NodePattern node : pathPattern.getNodes())
        pairInline(pairs, node.getVariable(), node.getProperties(), projectedProperties);
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        pairInline(pairs, relationship.getVariable(), relationship.getProperties(), projectedProperties);
    }
    if (matchClause.hasWhereClause())
      pairConjuncts(pairs, matchClause.getWhereClause().getConditionExpression());
    return pairs;
  }

  private static void pairInline(final Map<Object, String> pairs, final String variable, final Map<String, Object> properties,
      final Map<String, String[]> projectedProperties) {
    if (variable == null || properties == null)
      return;
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      if (entry.getValue() instanceof PropertyAccessExpression access && entry.getKey().equals(access.getPropertyName())
          && !variable.equals(access.getVariableName()))
        pairs.put(access, variable);
      else if (entry.getValue() instanceof VariableExpression name) {
        // (n {id: id}) after WITH row, row.id AS id: nothing but the lookup reads the key, the read of the row was the WITH's
        final String[] source = projectedProperties.get(name.getVariableName());
        if (source != null && source[1].equals(entry.getKey()) && !variable.equals(source[0]))
          pairs.put(name, source[0]);
      }
    }
  }

  private static void pairConjuncts(final Map<Object, String> pairs, final BooleanExpression condition) {
    if (condition instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      pairConjuncts(pairs, logical.getLeft());
      pairConjuncts(pairs, logical.getRight());
    } else if (condition instanceof ComparisonExpression comparison && comparison.getOperator() == ComparisonExpression.Operator.EQUALS
        && comparison.getLeft() instanceof PropertyAccessExpression left && comparison.getRight() instanceof PropertyAccessExpression right
        && left.getPropertyName().equals(right.getPropertyName()) && !left.getVariableName().equals(right.getVariableName())) {
      pairs.put(left, right.getVariableName());
      pairs.put(right, left.getVariableName());
    }
  }

  private void observeCreated(final String variable, final Set<String> boundVariables) {
    if (variable == null || (boundVariables != null && boundVariables.contains(variable)))
      return;
    rowUniqueVariables.add(variable);
    nonRecordVariables.remove(variable);
  }

  /**
   * A WITH hands on the variables it forwards under their own name as they were, and binds every other name it projects
   * anew: a pending read through a name that no longer means the same entity keeps the key it read but forgets the variable.
   * An aggregation drains its input, so only its grouping key, when it is one variable, is known to differ on every row.
   */
  private void observeProjection(final WithClause withClause) {
    final Set<String> unique = new HashSet<>();
    final Set<String> nonRecord = new HashSet<>();
    final Set<String> forwarded = new HashSet<>();
    final Set<String> rebound = new HashSet<>();
    boolean star = false;
    String groupingVariable = null;
    int groupingKeys = 0;
    for (final ReturnClause.ReturnItem item : withClause.getItems()) {
      if (item.isStar()) {
        star = true;
        continue;
      }
      final Expression expression = item.getExpression();
      final String name = item.getOutputName();
      final boolean aggregation = expression.isAggregation() || expression.containsAggregation();
      if (!aggregation) {
        ++groupingKeys;
        groupingVariable = expression instanceof VariableExpression ? name : null;
      }
      if (expression instanceof VariableExpression variable) {
        final String source = variable.getVariableName();
        if (source.equals(name))
          forwarded.add(name);
        else
          rebound.add(name);
        if (rowUniqueVariables.contains(source))
          unique.add(name);
        if (nonRecordVariables.contains(source))
          nonRecord.add(name);
      } else {
        rebound.add(name);
        if (!aggregation && cannotHoldRecord(expression))
          nonRecord.add(name);
      }
    }

    if (star) {
      // WITH * forwards every name but the ones an item binds anew
      for (final String name : rowUniqueVariables)
        if (!rebound.contains(name))
          unique.add(name);
      for (final String name : nonRecordVariables)
        if (!rebound.contains(name))
          nonRecord.add(name);
    }
    if (withClause.hasAggregations()) {
      unique.clear();
      if (groupingKeys == 1 && groupingVariable != null)
        unique.add(groupingVariable);
    }
    final Map<String, String[]> projected = new HashMap<>();
    for (final ReturnClause.ReturnItem item : withClause.getItems())
      if (!item.isStar() && item.getExpression() instanceof PropertyAccessExpression access && nonRecordVariables.contains(access.getVariableName()))
        projected.put(item.getOutputName(), new String[] { access.getVariableName(), access.getPropertyName() });
    for (final Map.Entry<String, String[]> kept : projectedProperties.entrySet())
      if ((star || forwarded.contains(kept.getKey())) && !rebound.contains(kept.getKey()) && !isRenamed(kept.getValue()[0], star, forwarded, rebound))
        projected.putIfAbsent(kept.getKey(), kept.getValue());
    projectedProperties.clear();
    projectedProperties.putAll(projected);
    rowUniqueVariables.clear();
    rowUniqueVariables.addAll(unique);
    nonRecordVariables.clear();
    nonRecordVariables.addAll(nonRecord);

    forgetRenamedVariables(pendingPropertyReads, star, forwarded, rebound);
    forgetRenamedVariables(pendingMatchReads, star, forwarded, rebound);
    // a label read through a name that no longer means the same entity is a read through an unknown one
    boolean labelReadRenamed = false;
    for (final Iterator<String> it = pendingLabelReads.iterator(); it.hasNext(); ) {
      final String name = it.next();
      if (name != null && isRenamed(name, star, forwarded, rebound)) {
        it.remove();
        labelReadRenamed = true;
      }
    }
    if (labelReadRenamed)
      pendingLabelReads.add(null);
  }

  private static void forgetRenamedVariables(final Set<PropertyReadSite> reads, final boolean star, final Set<String> forwarded,
      final Set<String> rebound) {
    final List<PropertyReadSite> renamed = new ArrayList<>();
    for (final Iterator<PropertyReadSite> it = reads.iterator(); it.hasNext(); ) {
      final PropertyReadSite read = it.next();
      if (read.variable() != null && isRenamed(read.variable(), star, forwarded, rebound)) {
        it.remove();
        renamed.add(new PropertyReadSite(null, read.key()));
      } else if (read.pair() != null && isRenamed(read.pair(), star, forwarded, rebound)) {
        // the other side of the equality is another value now
        it.remove();
        renamed.add(new PropertyReadSite(read.variable(), read.key()));
      }
    }
    reads.addAll(renamed);
  }

  private static boolean isRenamed(final String name, final boolean star, final Set<String> forwarded, final Set<String> rebound) {
    return rebound.contains(name) || (!star && !forwarded.contains(name));
  }

  /** The variable of a MATCH that binds one node and nothing else, or null. */
  private static String singleNodeVariable(final MatchClause matchClause) {
    if (matchClause == null || matchClause.isOptional() || matchClause.getPathPatterns().size() != 1)
      return null;
    final PathPattern pathPattern = matchClause.getPathPatterns().getFirst();
    if (pathPattern.getNodes().size() != 1 || !pathPattern.getRelationships().isEmpty())
      return null;
    return pathPattern.getNodes().getFirst().getVariable();
  }

  /**
   * Whether {@code expression} is built from literals alone (a literal list, {@code range(1, 10)}), or from the answer of a function
   * that is a scalar whatever it is handed ({@code id(r)}, {@code size(l)}), so it cannot evaluate to a record. A parameter whose
   * value is a scalar in the execution being planned counts as the literal it stands for: from its second execution on, the literals
   * of a statement are parameters (issue #16131).
   */
  private boolean cannotHoldRecord(final Expression expression) {
    final boolean[] reachesRecord = { false };
    // what a function that answers a scalar is handed does not change that its answer holds no record
    final ScalarOperands scalars = new ScalarOperands(true);
    CypherExpressionWalker.walk(expression, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression nested) {
        if (scalars.isSpared(nested))
          return;
        if (nested instanceof VariableExpression || nested instanceof PropertyReadExpression
            || (nested instanceof ParameterExpression parameter && !isScalarParameter(parameter)))
          reachesRecord[0] = true;
      }

      @Override
      public void visitPattern(final PathPattern pattern) {
        reachesRecord[0] = true;
      }

      @Override
      public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
        reachesRecord[0] = true;
        return null;
      }
    });
    return !reachesRecord[0];
  }

  /**
   * Whether {@code call} answers a number, a string, a boolean or a list of them, whatever it is handed: never an entity. A function
   * an application bound to the name of a built-in is not the built-in, and is not known to answer anything in particular.
   */
  private static boolean answersScalar(final FunctionCallExpression call) {
    return call.getFunctionName() != null && SCALAR_FUNCTIONS.contains(call.getFunctionName().toLowerCase(Locale.ROOT))
        && CypherFunctionRegistry.isBuiltInOrUnregistered(call.getFunctionName());
  }

  private static boolean readsNoContent(final String functionName) {
    return functionName != null && CONTENT_FREE_FUNCTIONS.contains(functionName.toLowerCase(Locale.ROOT))
        && CypherFunctionRegistry.isBuiltInOrUnregistered(functionName);
  }

  /**
   * Hands to {@code consumer} the variables {@code expression} passes on as entities: itself when it is a variable, the elements of
   * a list literal, and what a function that only passes entities on ({@code head}, {@code coalesce}, ...) is handed. A function
   * that answers a scalar, that reads content or that is an aggregation ends the path: what it answers is not the entity it got.
   */
  private static void forEachEntityPassedOn(final Expression expression, final Consumer<VariableExpression> consumer) {
    if (expression instanceof VariableExpression variable)
      consumer.accept(variable);
    else if (expression instanceof ListExpression list)
      for (final Expression element : list.getElements())
        forEachEntityPassedOn(element, consumer);
    else if (expression instanceof FunctionCallExpression call && !call.isAggregation() && readsNoContent(call.getFunctionName())
        && !answersScalar(call))
      for (final Expression argument : call.getArguments())
        forEachEntityPassedOn(argument, consumer);
  }

  /**
   * Tells, while an expression is walked parents first, which of its nodes are operands of a function that answers a scalar
   * ({@code id(r)}, {@code size(l)}): what is there is a number, a string or a boolean, never the entity it was computed from
   * (issue #15274). Call {@link #isSpared} for every node, before its children.
   * <p>
   * A function the analyzer knows nothing about spares nothing under it, however deep: {@code cypherRID(id(r))} is an entity again,
   * and so is whatever a user-defined function makes of a number.
   */
  private static final class ScalarOperands {
    // every node under a scalar function, or only the variables it is handed as they are (an entity read by a function nested in the
    // operand, size(toJson(head([r]))), is a read whatever the scalar makes of the answer)
    private final boolean         wholeSubtree;
    private       Set<Expression> spared;
    private       Set<Expression> opaque;

    private ScalarOperands(final boolean wholeSubtree) {
      this.wholeSubtree = wholeSubtree;
    }

    private boolean isSpared(final Expression expression) {
      if (expression instanceof FunctionCallExpression call && (opaque == null || !opaque.contains(call))) {
        if (answersScalar(call)) {
          for (final Expression operand : call.getArguments())
            if (wholeSubtree)
              CypherExpressionWalker.walk(operand, node -> spare(node));
            else
              forEachEntityPassedOn(operand, variable -> spare(variable));
        } else if (call.isAggregation() || !readsNoContent(call.getFunctionName()))
          for (final Expression operand : call.getArguments())
            CypherExpressionWalker.walk(operand, node -> {
              if (opaque == null)
                opaque = Collections.newSetFromMap(new IdentityHashMap<>());
              opaque.add(node);
            });
      }
      return spared != null && spared.contains(expression);
    }

    private void spare(final Expression node) {
      if (spared == null)
        spared = Collections.newSetFromMap(new IdentityHashMap<>());
      spared.add(node);
    }
  }

  private void observePropertyRead(final Set<PropertyReadSite> sink, final String variable, final String key, final String pair) {
    if (variable != null && nonRecordVariables.contains(variable))
      return;
    sink.add(new PropertyReadSite(variable, key, pair));
  }

  /**
   * Collects the property reads of one clause into {@link #pendingPropertyReads}. Inside a nested statement, or for a name
   * a list comprehension, a quantifier or a FOREACH binds locally, the variable is not the outer one and is recorded as
   * unknown.
   */
  private final class PropertyReadCollector implements CypherExpressionWalker.Visitor {
    private final Set<PropertyReadSite> sink;
    private final boolean           nested;
    private final Set<String>       shadowed;
    // the patterns the clause itself creates or merges: their inline maps are values written, not keys read
    private final List<PathPattern> ownPatterns;
    // the reads of a MATCH that look an entity up by the same key of another variable, each to the variable of the other side
    private final Map<Object, String> pairs;

    // the names the bodies around the clause bind themselves, which a name read in the clause may be instead of an outer one
    private final Set<String> bodyBound;

    private PropertyReadCollector(final Set<PropertyReadSite> sink, final boolean nested, final Set<String> shadowed,
        final List<PathPattern> ownPatterns, final Map<Object, String> pairs) {
      this(sink, nested, shadowed, ownPatterns, pairs, Set.of());
    }

    private PropertyReadCollector(final Set<PropertyReadSite> sink, final boolean nested, final Set<String> shadowed,
        final List<PathPattern> ownPatterns, final Map<Object, String> pairs, final Set<String> bodyBound) {
      this.sink = sink;
      this.nested = nested;
      this.shadowed = shadowed;
      this.ownPatterns = ownPatterns;
      this.pairs = pairs;
      this.bodyBound = bodyBound;
    }

    @Override
    public void visit(final Expression expression) {
      switch (expression) {
      case PropertyAccessExpression access -> read(access.getVariableName(), access.getPropertyName(), pairs.get(access));
      case ListIndexExpression index -> {
        final Expression keyExpression = index.getIndexExpression();
        if (keyExpression instanceof LiteralExpression literal && literal.getValue() instanceof Number)
          return; // an element of a list
        read(index.getListExpression() instanceof VariableExpression variable ? variable.getVariableName() : null,
            keyExpression instanceof LiteralExpression literal && literal.getValue() instanceof String key ? key : null);
      }
      // a.link.v, properties(n).v: which record is read is only known per row
      case PropertyReadExpression ignored -> read(null, null);
      case MapProjectionExpression projection -> {
        for (final MapProjectionExpression.ProjectionElement element : projection.getElements())
          if (element.isAllProperties())
            read(projection.getVariableName(), null);
          else if (element.isPropertySelector())
            read(projection.getVariableName(), element.getPropertyName());
      }
      case FunctionCallExpression call -> {
        // A function handed an entity as it is reads whatever it needs of it: properties(n), keys(n), but also
        // apoc.convert.toJson(r) and a user-defined function (issue #15274). An aggregation drains its input at its own boundary.
        // the entities it is handed are also those a list literal or head()/coalesce() passes on: toJson(head([r])) reads r
        if (!call.isAggregation() && !readsNoContent(call.getFunctionName()))
          for (final Expression argument : call.getArguments())
            forEachEntityPassedOn(argument, variable -> {
              if (!isImportedNonRecord(variable.getVariableName()))
                read(variable.getVariableName(), null);
            });
      }
      default -> {
        // reads no property
      }
      }
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      for (final PathPattern own : ownPatterns)
        if (own == pattern)
          return;
      for (final NodePattern node : pattern.getNodes())
        readInline(node.getVariable(), node.getProperties(), node.getPropertiesParameterName());
      for (final RelationshipPattern relationship : pattern.getRelationships())
        readInline(relationship.getVariable(), relationship.getProperties(), relationship.getPropertiesParameterName());
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return new PropertyReadCollector(sink, true, shadowed, List.of(), Map.of(), withBoundBy(bodyBound, statement));
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new PropertyReadCollector(sink, nested, local, ownPatterns, pairs, bodyBound);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.FOREACH) {
        final Set<String> local = new HashSet<>(shadowed);
        local.add(((ForeachClause) entry.getClause()).getVariable());
        return new PropertyReadCollector(sink, nested, local, ownPatterns, pairs, bodyBound);
      }
      // a procedure of a subquery body reads through the entities it is handed (issue #15274)
      if (entry.getType() == ClauseEntry.ClauseType.CALL)
        observeProcedureArguments(entry.getTypedClause(), nested, shadowed, bodyBound);
      return this;
    }

    private void readInline(final String variable, final Map<String, Object> properties, final String parameterName) {
      if (parameterName != null)
        read(variable, null);
      else if (properties != null)
        for (final Map.Entry<String, Object> entry : properties.entrySet())
          read(variable, entry.getKey(), switch (entry.getValue()) {
            case PropertyAccessExpression access when pairs.containsKey(access) -> access.getVariableName();
            case VariableExpression name -> pairs.get(name);
            case null, default -> null;
          });
    }

    // a name of the outer query that holds no record, seen from a subquery body that imports it and does not bind it again
    private boolean isImportedNonRecord(final String name) {
      return nested && name != null && !shadowed.contains(name) && !bodyBound.contains(name) && nonRecordVariables.contains(name);
    }

    private void read(final String variable, final String key) {
      read(variable, key, null);
    }

    private void read(final String variable, final String key, final String pair) {
      final boolean known = !nested && variable != null && !shadowed.contains(variable);
      observePropertyRead(sink, known ? variable : null, key, known && pair != null && !shadowed.contains(pair) ? pair : null);
    }
  }

  /**
   * Collects into {@link #pendingLabelReads} what one clause reads per row that a label write changes: the labels of a node
   * ({@code labels(n)}, a label predicate {@code n:L}, the labels a pattern predicate requires of a bound node) and, since the
   * write moves the vertex to a record of another type, any function handed a whole entity ({@code elementId(n)},
   * {@code toJson(n)}, ...). Inside a nested statement, or for a name bound locally, the variable is recorded as unknown.
   */
  private final class LabelReadCollector implements CypherExpressionWalker.Visitor {
    private final boolean           nested;
    private final Set<String>       shadowed;
    // the patterns the clause itself creates or merges: their labels are written, not read
    private final List<PathPattern> ownPatterns;

    private LabelReadCollector(final boolean nested, final Set<String> shadowed, final List<PathPattern> ownPatterns) {
      this.nested = nested;
      this.shadowed = shadowed;
      this.ownPatterns = ownPatterns;
    }

    @Override
    public void visit(final Expression expression) {
      if (!(expression instanceof FunctionCallExpression call) || call.isAggregation())
        return;
      final boolean readsLabels = call.getFunctionName() != null && call.getFunctionName().toLowerCase(Locale.ROOT).contains("label");
      for (final Expression argument : call.getArguments())
        if (argument instanceof VariableExpression variable)
          read(variable.getVariableName());
        else if (readsLabels && !(argument instanceof LiteralExpression))
          read(null);
    }

    @Override
    public void visitPredicate(final BooleanExpression predicate) {
      if (predicate instanceof LabelCheckExpression labelCheck)
        read(labelCheck.getVariableExpression() instanceof VariableExpression variable ? variable.getVariableName() : null);
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      for (final PathPattern own : ownPatterns)
        if (own == pattern)
          return;
      for (final NodePattern node : pattern.getNodes())
        if (node.hasLabels() || node.hasDynamicLabels())
          read(node.getVariable());
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return new LabelReadCollector(true, shadowed, List.of());
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new LabelReadCollector(nested, local, ownPatterns);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.FOREACH) {
        final Set<String> local = new HashSet<>(shadowed);
        local.add(((ForeachClause) entry.getClause()).getVariable());
        return new LabelReadCollector(nested, local, ownPatterns);
      }
      return this;
    }

    private void read(final String variable) {
      if (variable != null && !nested && !shadowed.contains(variable)) {
        if (!nonRecordVariables.contains(variable))
          pendingLabelReads.add(variable);
      } else
        pendingLabelReads.add(null);
    }
  }

  /**
   * True when a MATCH needs the barrier in FRONT of it: it reads a property that a clause before it writes, and the
   * rows flow one at a time, so the read of one row runs before the write of the next one. Clause by clause, as Cypher
   * defines it, the read sees every write of the clauses before it; streamed, it sees only the writes of the rows that
   * happened to be pulled first, and which those are depends on how many rows the consumer above asks for at a time.
   * Neo4j plants its {@code Eager} operator for the same pair (issue #8733: {@code MERGE .. ON MATCH SET n1.k2 = null}
   * followed by {@code OPTIONAL MATCH (..{k2: true})} answered differently once an empty FOREACH, which is eager,
   * was added between them).
   * <p>
   * The properties a MATCH reads are the keys of its inline property maps and every {@code var.key} of its WHERE and
   * of its patterns; a bare-parameter map or a WHERE kept only as text is unknowable and counts as reading any key.
   * A MATCH that reads no property at all cannot be affected by a property write.
   */
  public boolean needsBarrier(final MatchClause matchClause) {
    if (matchClause == null || (writtenPropertyKeys.isEmpty() && !writesAnyPropertyKey))
      return false;
    final PropertyKeyCollector reads = new PropertyKeyCollector();
    for (final PathPattern pathPattern : matchClause.getPathPatterns()) {
      for (final NodePattern node : pathPattern.getNodes())
        reads.addInline(node.getProperties(), node.getPropertiesParameterName());
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        reads.addInline(relationship.getProperties(), relationship.getPropertiesParameterName());
      CypherExpressionWalker.walk(pathPattern, reads);
    }
    if (matchClause.hasWhereClause()) {
      final WhereClause where = matchClause.getWhereClause();
      if (where.getConditionExpression() == null)
        reads.any = true;
      else
        CypherExpressionWalker.walk(where.getConditionExpression(), reads);
    }
    if (reads.any)
      return true;
    if (reads.keys.isEmpty())
      return false;
    if (writesAnyPropertyKey)
      return true;
    for (final String key : reads.keys)
      if (writtenPropertyKeys.contains(key))
        return true;
    return false;
  }

  /** Collects the property keys a clause reads: {@code any} when it reads keys it cannot name. */
  private static final class PropertyKeyCollector implements CypherExpressionWalker.Visitor {
    private final Set<String> keys = new HashSet<>();
    private       boolean     any  = false;

    void addInline(final Map<String, Object> properties, final String parameterName) {
      if (parameterName != null)
        any = true;
      else if (properties != null)
        keys.addAll(properties.keySet());
    }

    @Override
    public void visit(final Expression expression) {
      if (expression instanceof PropertyAccessExpression access)
        keys.add(access.getPropertyName());
    }
  }

  /** Whether a node written with {@code label} is one a read in flight names. */
  private boolean isReadNodeLabel(final String label) {
    return isAnyOf(label, readNodeLabels);
  }

  private boolean pathPatternsConflict(final List<PathPattern> pathPatterns, final Set<String> boundVariables) {
    return pathPatternsConflict(pathPatterns, boundVariables, false);
  }

  /**
   * @param ofABody whether the patterns are the ones of a {@code CALL} body: a node it creates with no relationship in its path is
   *                found by a scan only, so the nodes at the end of a relationship that the reads ahead of it name no label for do not
   *                count (a variable-length walk over {@code ()} is not fed by an isolated {@code CREATE (:X)})
   */
  private boolean pathPatternsConflict(final List<PathPattern> pathPatterns, final Set<String> boundVariables, final boolean ofABody) {
    for (final PathPattern pathPattern : pathPatterns) {
      final boolean isolated = ofABody && pathPattern.getRelationships().isEmpty();
      for (final NodePattern node : pathPattern.getNodes()) {
        if (node.getVariable() != null && boundVariables != null && boundVariables.contains(node.getVariable()))
          continue; // a reference to an entity that already exists, not a creation
        if (isolated ? scansAnyNodeLabel : readsAnyNodeLabel)
          return true;
        if (node.hasDynamicLabels())
          return true; // the label is only known per row: it could be any of the ones read
        if (!node.hasLabels())
          return true; // an unlabelled creation could land in any type a read pattern scans
        for (final String label : node.getLabels())
          if (isReadNodeLabel(label))
            return true;
      }
      for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
        if (relationship.getVariable() != null && boundVariables != null
            && boundVariables.contains(relationship.getVariable()))
          continue;
        if (readsAnyRelationshipType)
          return true;
        if (!relationship.hasTypes())
          return true;
        for (final String type : relationship.getTypes())
          if (readRelationshipTypes.contains(type))
            return true;
      }
    }
    return false;
  }
}
