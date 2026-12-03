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
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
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
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;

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
 * <b>Read state is never narrowed by a WITH.</b> Rows out of a MATCH still flow one at a time through a
 * plain {@code WITH n, m}, so the enumeration behind it is just as open as before; only a WITH that
 * aggregates genuinely drains its input, and that is the one boundary {@link #observeAggregationBoundary()}
 * resets on.
 * <p>
 * <b>Deletions are out of scope on purpose.</b> This barrier is about entities appearing under a running
 * enumeration, not disappearing from one: a DELETE can only take away rows a forward scan has usually
 * already passed, it carries its own dangling-reference guard for the shapes where that is not true
 * (issues #6491 and #7023, see {@code DeleteStep}), and making {@code MATCH (n:Big) DETACH DELETE n}
 * eager would hold every matched vertex in memory to buy nothing this issue can demonstrate.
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
  private       boolean     readsAnyRelationshipType = false;
  // Another mirror image: what the CREATE and MERGE clauses (and the subqueries that hold them) planned since the last barrier
  // add to the graph, the labels and relationship types of their patterns. A MATCH that comes after them reads the graph the
  // creations of every row made, however many rows the pipeline carried past the write by the time the MATCH opens its scan.
  private final Set<String> createdNodeLabels         = new HashSet<>();
  // the labels something other than a MERGE (CREATE, FOREACH, a subquery body) adds nodes of, and for each label a MERGE adds the
  // sets of property keys it looked the node up by: a later MERGE that looks up by one of those key sets is an upsert of the same key
  private final Set<String>                      createdOtherwiseLabels = new HashSet<>();
  private final Map<String, Set<Set<String>>> mergedKeySets          = new HashMap<>();
  private final Set<String> createdRelationshipTypes  = new HashSet<>();
  private       boolean     createsNodes              = false;
  private       boolean     createsDynamicNodeLabel   = false;
  private       boolean     createsRelationships      = false;
  // Whether a DELETE was planned since the last barrier: a MATCH after it reads the graph the deletions of every row left
  private       boolean     deletes                   = false;
  // The mirror image, for a read that comes AFTER a write: the property keys written so far that no barrier has drained.
  private final Set<String> writtenPropertyKeys    = new HashSet<>();
  private       boolean     writesAnyPropertyKey   = false;
  // Whether a clause that changes the graph has run ahead of the current one with no barrier since: what a LIMIT must not cut short (#8826, #8827).
  private       boolean     writePending           = false;
  // Sticky, never cleared by a barrier: whether any clause that changes the graph precedes the current one.
  private       boolean     writeSeen              = false;
  // What the MERGE clauses planned since the last barrier match on: the property keys and labels of their patterns. A MERGE
  // runs its lookup once per row, so a later SET or REMOVE of one of them changes what the MERGE of the next row finds
  // (issue #10889).
  private final Set<String> mergeReadKeys          = new HashSet<>();
  private final Set<String> mergeReadLabels        = new HashSet<>();
  private       boolean     mergeReadsAnyKey       = false;
  private       boolean     mergeReadsAnyLabel     = false;
  // The keys among them a MERGE looks the entity it binds up by with the same key of another variable, (n {uuid: row.uuid}):
  // the entity variable, the key and the other variable. A SET n = row or SET n += row writes each such key with the value
  // the MERGE matched it by, so it changes no lookup: on every row the key already holds that value (issue #12640).
  private final Set<PropertyReadSite> mergeKeyPairs;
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
  // Whether observeClause() collects anything: what it collects is read only to weigh a property write against, and a statement
  // with no write clause has none, so for it the walk of every clause's expressions is pure planning cost (issue #11323)
  private final boolean             tracksPropertyReads;
  // The collector of a clause that writes no pattern, which is most of them: created on the first walk and shared (issue #11463)
  private       GraphReadCollector  patternReadCollector;

  /** An analyzer that weighs every write it is asked about: the shape of a statement it is not told about. */
  public CypherEagernessAnalyzer() {
    this(true, null);
  }

  private CypherEagernessAnalyzer(final boolean tracksPropertyReads, final Map<String, Object> parameters) {
    this.tracksPropertyReads = tracksPropertyReads;
    this.parameters = parameters;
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
    } else {
      pendingPropertyReads = Collections.emptySet();
      pendingMatchReads = Collections.emptySet();
      pendingLabelReads = Collections.emptySet();
      rowUniqueVariables = Collections.emptySet();
      nonRecordVariables = Collections.emptySet();
      projectedProperties = Collections.emptyMap();
      mergeKeyPairs = Collections.emptySet();
    }
  }

  /**
   * The analyzer for planning {@code statement}. A read-only statement asks no {@code needsBarrierForPropertyWrites} question,
   * so its analyzer skips the per-clause property-read walk of {@link #observeClause}: an indexed point lookup planned on every
   * execution paid about 1.2 KB and 13% of its time for it (issue #11323).
   *
   * @param parameters the parameters of the execution being planned, or null when the plan does not depend on them
   */
  public static CypherEagernessAnalyzer forStatement(final CypherStatement statement, final Map<String, Object> parameters) {
    return new CypherEagernessAnalyzer(statement == null || !statement.isReadOnly(), parameters);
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
   * Folds one MATCH (or OPTIONAL MATCH) clause into the read footprint. A node pattern with no static and
   * no dynamic label matches every vertex, and a relationship pattern with no type matches every edge, so
   * either raises the corresponding "matches anything" flag rather than contributing a name; a dynamic
   * label ({@code (n:$(expr))}) is not known until the row is evaluated and counts the same way.
   */
  public void observeRead(final MatchClause matchClause) {
    if (matchClause == null)
      return;
    if (!tracksPropertyReads) {
      // a read-only statement asks no barrier question, so it skips the walk of the expressions below (issue #11323)
      for (final PathPattern pathPattern : matchClause.getPathPatterns())
        observeReadPattern(pathPattern);
      return;
    }
    // The walk hands over the clause's own patterns and, besides them, what its WHERE and its inline predicates read through an
    // EXISTS / COUNT / COLLECT subquery or a pattern predicate (issue #11463)
    final GraphReadCollector reads = collectorFor(List.of());
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      CypherExpressionWalker.walk(pathPattern, reads);
    if (matchClause.hasWhereClause() && matchClause.getWhereClause().getConditionExpression() != null)
      CypherExpressionWalker.walk(matchClause.getWhereClause().getConditionExpression(), reads);
  }

  private void observeReadPattern(final PathPattern pathPattern) {
    anyRead = true;
    boolean first = true;
    for (final NodePattern node : pathPattern.getNodes()) {
      if (node.hasDynamicLabels() || !node.hasLabels()) {
        readsAnyNodeLabel = true;
        if (first)
          scansAnyNodeLabel = true;
      } else
        readNodeLabels.addAll(node.getLabels());
      first = false;
    }
    for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
      if (relationship instanceof QuantifiedPathPattern group) {
        // the group is one untyped placeholder hop of its enclosing pattern: what it reads is the pattern it repeats
        if (group.getInnerPattern() != null)
          observeReadPattern(group.getInnerPattern());
      } else if (!relationship.hasTypes())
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

  private GraphReadCollector collectorFor(final List<PathPattern> writePatterns) {
    if (!writePatterns.isEmpty())
      return new GraphReadCollector(writePatterns);
    if (patternReadCollector == null)
      patternReadCollector = new GraphReadCollector(List.of());
    return patternReadCollector;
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

    private GraphReadCollector(final List<PathPattern> writePatterns) {
      this.writePatterns = writePatterns;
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
      observeReadPattern(pattern);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      final List<PathPattern> written = ownWritePatterns(entry);
      return written.isEmpty() && writePatterns.isEmpty() ? this : collectorFor(written);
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
  }

  private void clearReadFootprint() {
    createdNodeLabels.clear();
    createdOtherwiseLabels.clear();
    mergedKeySets.clear();
    createdRelationshipTypes.clear();
    createsNodes = false;
    createsDynamicNodeLabel = false;
    createsRelationships = false;
    deletes = false;
    readNodeLabels.clear();
    readRelationshipTypes.clear();
    anyRead = false;
    readsAnyNodeLabel = false;
    scansAnyNodeLabel = false;
    readsAnyRelationshipType = false;
    writtenPropertyKeys.clear();
    writesAnyPropertyKey = false;
    writePending = false;
    mergeReadKeys.clear();
    mergeReadLabels.clear();
    mergeReadsAnyKey = false;
    mergeReadsAnyLabel = false;
    mergeKeyPairs.clear();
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
    }
    for (final RelationshipPattern relationship : pathPattern.getRelationships())
      observeMergeReadKeys(relationship.getVariable(), relationship.getProperties(), relationship.getPropertiesParameterName(),
          actionWrittenKeys);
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

  /** A FOREACH whose body, at any nesting depth, writes what a MERGE before it matches on. */
  public boolean needsBarrierAfterMerge(final ForeachClause foreachClause) {
    if (foreachClause == null || !mergeReadsAnything())
      return false;
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean conflicts = switch (innerClause.getType()) {
        case SET -> needsBarrierAfterMerge((SetClause) innerClause.getClause(), false);
        case REMOVE -> needsBarrierAfterMerge((RemoveClause) innerClause.getClause());
        case MERGE -> needsBarrierAfterMerge((MergeClause) innerClause.getClause());
        case FOREACH -> needsBarrierAfterMerge((ForeachClause) innerClause.getClause());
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
    if (body == null || body.isReadOnly() || !mergeReadsAnything())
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
        case SUBQUERY -> needsBarrierAfterMerge(((SubqueryClause) clause.getClause()).getInnerStatement());
        case CALL -> SimpleCypherStatement.isWriteProcedureCall((CallClause) clause.getClause());
        default -> false;
      };
      if (conflicts)
        return true;
    }
    return false;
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
    if (labels != null)
      for (final String label : labels)
        if (mergeReadLabels.contains(label))
          return true;
    return false;
  }

  /**
   * Records that a clause which changes the graph has been planned and no barrier has drained it since. The
   * {@code observeWrite} methods (SET, REMOVE, MERGE, write procedure) already do it; this is for the clauses they do not
   * cover: CREATE, DELETE, FOREACH and a subquery that writes.
   */
  public void observeWriteClause() {
    writePending = true;
    writeSeen = true;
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
    return needsBarrier(foreachClause, boundVariables, Set.of(), false);
  }

  /**
   * @param shadowed       the names a {@code CALL} body binds itself, so a label write through one of them is not a write through the
   *                       outer variable of the same name
   * @param mergeInFlight  whether the label actions of a MERGE in the body conflict with any read in flight, as a SET does: a body
   *                       of a {@code CALL} subquery is weighed so, a MERGE of the outer statement by its own pattern
   */
  private boolean needsBarrier(final ForeachClause foreachClause, final Set<String> boundVariables, final Set<String> shadowed,
      final boolean mergeInFlight) {
    if (foreachClause == null)
      return false;
    // a label write of the body rewrites the vertex as a SET or a REMOVE of the outer query does (issue #13655)
    if (foreachWritesConflictingLabel(foreachClause, shadowed, mergeInFlight))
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
        if (needsBarrier((ForeachClause) innerClause.getClause(), boundVariables, shadowed, mergeInFlight))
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
   * a REMOVE or the {@code ON CREATE SET} / {@code ON MATCH SET} of a MERGE of the body: unlike the MERGE of the outer
   * statement, whose pattern is weighed on its own, the label action of a body MERGE can rewrite the node that the read in flight
   * enumerates ({@code MATCH (n:A) CALL { WITH n MERGE (:B {k: 1}) ON MATCH SET n:C }} answered 2899 rows for 1500 nodes).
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
          yield patternConflicts || mergeWritesConflictingLabel(merge, own, true);
        }
        case SET -> setWritesConflictingLabel(clause.getTypedClause(), own, true);
        case REMOVE -> removeWritesConflictingLabel(clause.getTypedClause(), own, true);
        case FOREACH -> needsBarrier((ForeachClause) clause.getClause(), bound, own, true);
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
    return removeWritesConflictingLabel(removeClause, Set.of(), true);
  }

  /** True when a SET needs the barrier, i.e. when it writes a label: see {@link #needsBarrier(RemoveClause)}. */
  public boolean needsBarrier(final SetClause setClause) {
    return setWritesConflictingLabel(setClause, Set.of(), true);
  }

  /**
   * Whether a REMOVE writes a label while a read is in flight, or a label a clause ahead of it read for another row: the
   * write rewrites the vertex under another type, and a later row reads the replacement (issue #13655, see
   * {@link #observeClause}).
   *
   * @param inFlight whether a read in flight conflicts too: not for the actions of a MERGE, whose pattern is weighed instead
   */
  private boolean removeWritesConflictingLabel(final RemoveClause removeClause, final Set<String> shadowed, final boolean inFlight) {
    if (removeClause == null || !(inFlight && anyRead) && pendingLabelReads.isEmpty())
      return false;
    for (final RemoveClause.RemoveItem item : removeClause.getItems())
      if (item.getType() == RemoveClause.RemoveItem.RemoveType.LABELS && labelWriteConflicts(item.getVariable(), shadowed, inFlight))
        return true;
    return false;
  }

  /** The SET counterpart of {@link #removeWritesConflictingLabel}. */
  private boolean setWritesConflictingLabel(final SetClause setClause, final Set<String> shadowed, final boolean inFlight) {
    if (setClause == null || setClause.isEmpty() || !(inFlight && anyRead) && pendingLabelReads.isEmpty())
      return false;
    for (final SetClause.SetItem item : setClause.getItems())
      if (item.getType() == SetClause.SetType.LABELS && labelWriteConflicts(item.getVariable(), shadowed, inFlight))
        return true;
    return false;
  }

  /**
   * @param inFlight whether a read in flight conflicts with the label actions of the MERGE: not for the MERGE of the outer
   *                 statement, which is weighed by its own pattern, but for the one of a {@code CALL} body, whose action can relabel
   *                 a node that the read in flight enumerates
   */
  private boolean mergeWritesConflictingLabel(final MergeClause mergeClause, final Set<String> shadowed, final boolean inFlight) {
    return setWritesConflictingLabel(mergeClause.getOnCreateSet(), shadowed, inFlight)
        || setWritesConflictingLabel(mergeClause.getOnMatchSet(), shadowed, inFlight);
  }

  /**
   * A FOREACH whose body, at any nesting depth, writes a label that conflicts, see {@link #removeWritesConflictingLabel}.
   *
   * @param mergeInFlight see {@link #mergeWritesConflictingLabel}
   */
  private boolean foreachWritesConflictingLabel(final ForeachClause foreachClause, final Set<String> shadowed,
      final boolean mergeInFlight) {
    if (!anyRead && pendingLabelReads.isEmpty())
      return false;
    // the loop variable is a name of the body: a write through it is not a write through the outer variable it may shadow
    final Set<String> bodyShadowed = new HashSet<>(shadowed);
    bodyShadowed.add(foreachClause.getVariable());
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      final boolean conflicts = switch (innerClause.getType()) {
        case SET -> setWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed, true);
        case REMOVE -> removeWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed, true);
        case MERGE -> mergeWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed, mergeInFlight);
        case FOREACH -> foreachWritesConflictingLabel(innerClause.getTypedClause(), bodyShadowed, mergeInFlight);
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
   * True when the {@code ON CREATE SET} / {@code ON MATCH SET} of a MERGE writes a label a clause ahead of it read for another
   * row, see {@link #removeWritesConflictingLabel}. A label write of a MERGE action while a read is in flight is weighed by the
   * MERGE's own pattern, as before.
   */
  public boolean needsBarrierForLabelWrites(final MergeClause mergeClause) {
    return mergeClause != null && !pendingLabelReads.isEmpty() && mergeWritesConflictingLabel(mergeClause, Set.of(), false);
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
    observeWrite(mergeClause.getOnCreateSet());
    observeWrite(mergeClause.getOnMatchSet());
  }

  /** A write procedure is opaque: it can write any property. */
  public void observeWriteProcedure() {
    writePending = true;
    writeSeen = true;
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
   * statement their streaming, never a wrong answer. The optimizer, the only caller, plans no statement with a subquery
   * (see {@code CypherExecutionPlan.canUseOptimizedPhysicalPlan()}) nor with a procedure call, so this does not arise there today.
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
   * Whether a clause after the SET, REMOVE or MERGE at {@code writeIndex} reads per row a property or a label that write writes,
   * or an entity whole ({@code RETURN n}, {@code properties(n)}, a node handed to a function), so that the write must run for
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
    final CypherEagernessAnalyzer reads = new CypherEagernessAnalyzer(true, parameters);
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
        yield reads.needsBarrierForPropertyWrites(mergeClause) || reads.needsBarrierForLabelWrites(mergeClause)
            || reads.setIsRead(mergeClause.getOnCreateSet()) || reads.setIsRead(mergeClause.getOnMatchSet())
            || (next != null && next.getType() == ClauseEntry.ClauseType.SET && reads.setIsRead(next.getTypedClause()));
      }
      default -> true;
    };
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

    private WholeEntityReadCollector(final boolean nested, final Set<String> shadowed) {
      this.nested = nested;
      this.shadowed = shadowed;
    }

    @Override
    public void visit(final Expression expression) {
      if (!(expression instanceof VariableExpression variable))
        return;
      final String name = variable.getVariableName();
      final boolean known = !nested && name != null && !shadowed.contains(name);
      observePropertyRead(pendingPropertyReads, known ? name : null, null, null);
      if (!known || !nonRecordVariables.contains(name))
        pendingLabelReads.add(known ? name : null);
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return new WholeEntityReadCollector(true, shadowed);
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new WholeEntityReadCollector(nested, local);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.FOREACH) {
        final Set<String> local = new HashSet<>(shadowed);
        local.add(((ForeachClause) entry.getClause()).getVariable());
        return new WholeEntityReadCollector(nested, local);
      }
      return this;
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
    case MERGE, CALL -> rowUniqueVariables.clear(); // a MERGE can match, and a procedure yield, several rows per row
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
      if (row != null && !(row instanceof String) && !(row instanceof Number) && !(row instanceof Boolean)
          && (!(row instanceof Map) || row instanceof Identifiable))
        return false;
    return true;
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

  /** Whether {@code expression} is built from literals alone (a literal list, {@code range(1, 10)}), so it cannot evaluate to a record. */
  private static boolean cannotHoldRecord(final Expression expression) {
    final boolean[] reachesRecord = { false };
    CypherExpressionWalker.walk(expression, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression nested) {
        if (nested instanceof VariableExpression || nested instanceof PropertyReadExpression || nested instanceof ParameterExpression)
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

    private PropertyReadCollector(final Set<PropertyReadSite> sink, final boolean nested, final Set<String> shadowed,
        final List<PathPattern> ownPatterns, final Map<Object, String> pairs) {
      this.sink = sink;
      this.nested = nested;
      this.shadowed = shadowed;
      this.ownPatterns = ownPatterns;
      this.pairs = pairs;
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
        if (call.getArguments().size() == 1 && call.getArguments().getFirst() instanceof VariableExpression variable
            && ("properties".equalsIgnoreCase(call.getFunctionName()) || "keys".equalsIgnoreCase(call.getFunctionName())))
          read(variable.getVariableName(), null);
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
      return new PropertyReadCollector(sink, true, shadowed, List.of(), Map.of());
    }

    @Override
    public CypherExpressionWalker.Visitor forLocalBindings(final String... variables) {
      final Set<String> local = new HashSet<>(shadowed);
      local.addAll(Arrays.asList(variables));
      return new PropertyReadCollector(sink, nested, local, ownPatterns, pairs);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.FOREACH) {
        final Set<String> local = new HashSet<>(shadowed);
        local.add(((ForeachClause) entry.getClause()).getVariable());
        return new PropertyReadCollector(sink, nested, local, ownPatterns, pairs);
      }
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
   * Applies a {@code WITH} projection to the set of variables in scope after it.
   * <p>
   * An explicit projection list resets the scope to exactly what it names, which is what makes a variable the
   * following clauses do not import unavailable. {@code WITH *} names nothing: it forwards the incoming scope
   * unchanged, so the names stay bound (#6311). Treating its single {@code "*"} item as if it were a projected
   * variable used to leave the scope holding the literal name {@code *} and nothing else, which is how a
   * variable shared with a following MATCH stopped being recognised as already bound - and a shared variable
   * that is not recognised is a Cartesian product rather than a join. A {@code WITH *, expr AS alias} both
   * forwards and adds.
   * <p>
   * The star is recognised by {@link ReturnClause.ReturnItem#isStar()}, not by the projected name being {@code *}:
   * a user can write a variable called {@code `*`}, and {@code WITH n AS `*`} is an ordinary projection that resets
   * the scope to that one name, not a star that forwards it (issue #6334).
   */
  private static void projectBodyScope(final List<ReturnClause.ReturnItem> items, final Set<String> scope) {
    boolean forwardsAll = false;
    final List<String> projected = new ArrayList<>(items.size());
    for (final ReturnClause.ReturnItem item : items) {
      if (item.isStar())
        forwardsAll = true;
      else {
        final String alias = item.getAlias();
        projected.add(alias != null ? alias : item.getExpression().getText());
      }
    }
    if (!forwardsAll)
      scope.clear();
    scope.addAll(projected);
  }

  /** Records that a DELETE was planned: what a MATCH after it reads is what the deletions of every row left, see {@link #needsBarrierForCreatedReads}. */
  public void observeDeletion() {
    deletes = true;
  }

  /**
   * A DELETE after a MERGE that can receive more than one row: the MERGE of every row runs before the DELETE of any of them, as
   * Cypher runs a clause for all its rows before the next one starts. Streamed, the MERGE of the next row no longer finds what the
   * DELETE of the previous one removed and creates it again (the DELETE counterpart of {@link #needsBarrierAfterMerge(ForeachClause)}).
   * What the DELETE removes is an entity the planner does not name by label, so it conflicts with any MERGE read.
   */
  public boolean needsBarrierAfterMerge(final DeleteClause deleteClause) {
    return deleteClause != null && !deleteClause.isEmpty() && mergeReadsAnything();
  }

  /**
   * Folds the nodes and relationships the patterns of a CREATE or a MERGE add into the footprint
   * {@link #needsBarrierForCreatedReads} weighs a later MATCH against. A pattern node that names a variable already bound refers to
   * an entity that exists and adds nothing.
   *
   * @param boundVariables the names already bound when the clause runs
   */
  public void observeCreation(final List<PathPattern> pathPatterns, final Set<String> boundVariables) {
    observeCreation(pathPatterns, boundVariables, false);
  }

  /** {@link #observeCreation(List, Set)} for the pattern of a MERGE, which also remembers the keys it looks each created node up by. */
  public void observeMergeCreation(final MergeClause mergeClause, final Set<String> boundVariables) {
    observeCreation(List.of(mergeClause.getPathPattern()), boundVariables, true);
  }

  private void observeCreation(final List<PathPattern> pathPatterns, final Set<String> boundVariables, final boolean viaMerge) {
    if (pathPatterns == null)
      return;
    for (final PathPattern pathPattern : pathPatterns) {
      for (final NodePattern node : pathPattern.getNodes()) {
        if (node.getVariable() != null && boundVariables != null && boundVariables.contains(node.getVariable()))
          continue;
        createsNodes = true;
        if (node.hasDynamicLabels())
          createsDynamicNodeLabel = true;
        createdNodeLabels.addAll(node.getLabels());
        if (viaMerge && node.getPropertiesParameterName() == null && node.getProperties() != null && !node.getProperties().isEmpty())
          for (final String label : node.getLabels())
            mergedKeySets.computeIfAbsent(label, k -> new HashSet<>()).add(new HashSet<>(node.getProperties().keySet()));
        else
          createdOtherwiseLabels.addAll(node.getLabels());
      }
      for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
        if (relationship.getVariable() != null && boundVariables != null && boundVariables.contains(relationship.getVariable()))
          continue;
        createsRelationships = true;
        createdRelationshipTypes.addAll(relationship.getTypes());
      }
    }
  }

  /** {@link #observeCreation(List, Set)} for the creations of a {@code CALL { }} subquery body, at any depth and in every UNION branch. */
  public void observeCreation(final SubqueryClause subqueryClause) {
    if (subqueryClause == null)
      return;
    final Set<String> imported = new HashSet<>();
    if (subqueryClause.getScopeVariables() != null)
      imported.addAll(subqueryClause.getScopeVariables());
    observeBodyCreation(subqueryClause.getInnerStatement(), imported);
  }

  private void observeBodyCreation(final CypherStatement body, final Set<String> imported) {
    if (body == null || body.isReadOnly())
      return;
    if (body instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        observeBodyCreation(branch, imported);
      return;
    }
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty()) {
      // a body that kept no clause order cannot be weighed: it may add any node or relationship
      createsNodes = true;
      createsDynamicNodeLabel = true;
      createsRelationships = true;
      createdRelationshipTypes.add(null);
      return;
    }
    final Set<String> bound = new HashSet<>(imported);
    for (final ClauseEntry clause : clauses) {
      switch (clause.getType()) {
      case MATCH -> collectBoundNames(((MatchClause) clause.getClause()).getPathPatterns(), bound);
      case CREATE -> {
        final List<PathPattern> patterns = ((CreateClause) clause.getClause()).getPathPatterns();
        observeCreation(patterns, bound);
        collectBoundNames(patterns, bound);
      }
      case MERGE -> {
        final List<PathPattern> patterns = List.of(((MergeClause) clause.getClause()).getPathPattern());
        observeCreation(patterns, bound);
        collectBoundNames(patterns, bound);
      }
      case FOREACH -> observeForeachCreation((ForeachClause) clause.getClause(), bound);
      case SUBQUERY -> observeCreation((SubqueryClause) clause.getClause());
      case CALL -> {
        if (SimpleCypherStatement.isWriteProcedureCall((CallClause) clause.getClause())) {
          createsNodes = true;
          createsDynamicNodeLabel = true;
          createsRelationships = true;
          createdRelationshipTypes.add(null);
        }
      }
      case UNWIND -> bound.add(((UnwindClause) clause.getClause()).getVariable());
      case WITH -> projectBodyScope(((WithClause) clause.getClause()).getItems(), bound);
      case DELETE -> {
        if (!((DeleteClause) clause.getClause()).isEmpty())
          deletes = true;
      }
      default -> {
      }
      }
    }
  }

  private void observeForeachCreation(final ForeachClause foreachClause, final Set<String> bound) {
    for (final ClauseEntry innerClause : foreachClause.getInnerClauses()) {
      switch (innerClause.getType()) {
      case CREATE -> observeCreation(((CreateClause) innerClause.getClause()).getPathPatterns(), bound);
      case MERGE -> observeCreation(List.of(((MergeClause) innerClause.getClause()).getPathPattern()), bound);
      case FOREACH -> observeForeachCreation((ForeachClause) innerClause.getClause(), bound);
      default -> {
      }
      }
    }
  }

  private static void collectBoundNames(final List<PathPattern> pathPatterns, final Set<String> target) {
    for (final PathPattern pathPattern : pathPatterns) {
      for (final NodePattern node : pathPattern.getNodes())
        if (node.getVariable() != null)
          target.add(node.getVariable());
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        if (relationship.getVariable() != null)
          target.add(relationship.getVariable());
      if (pathPattern.hasPathVariable())
        target.add(pathPattern.getPathVariable());
    }
  }

  /**
   * True when a MATCH needs the barrier in FRONT of it: one of its patterns reads a label or a relationship type that a CREATE or
   * a MERGE ahead of it adds to, and no barrier has drained those writes since. Cypher runs a clause for all its rows before the
   * next one starts, so the MATCH reads the nodes and relationships every row created; streamed, its scan opens once the pipeline
   * has carried the first two pull batches past the write, and a scan that is the same for every row keeps that first answer for
   * all of them: {@code UNWIND range(1, 300) AS i MERGE (a:P {id: i}) WITH a, i MATCH (b:P {id: i + 250}) MERGE (a)-[:K]->(b)}
   * created no relationship where Neo4j created 50, because the :P nodes of the rows past the first 200 did not exist yet.
   * <p>
   * A pattern node that names a bound variable is a lookup of an entity that exists, not a scan of its labels, and conflicts
   * with nothing. Weighed like the creations of {@link #needsBarrier(CreateClause, Set)}: a label-less node reads every label, so
   * every node the clause ahead adds counts.
   *
   * @param boundVariables the names already bound when the MATCH runs
   */
  public boolean needsBarrierForCreatedReads(final MatchClause matchClause, final Set<String> boundVariables) {
    if (matchClause == null || !(createsNodes || createsRelationships || deletes))
      return false;
    if (patternsReadCreated(matchClause.getPathPatterns(), boundVariables))
      return true;
    if (!matchClause.hasWhereClause() || matchClause.getWhereClause().getConditionExpression() == null)
      return false;
    // the patterns of a predicate in the WHERE read the graph per row too
    final List<PathPattern> predicatePatterns = new ArrayList<>();
    CypherExpressionWalker.walk(matchClause.getWhereClause().getConditionExpression(), new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression expression) {
      }

      @Override
      public void visitPattern(final PathPattern pattern) {
        predicatePatterns.add(pattern);
      }
    });
    return patternsReadCreated(predicatePatterns, boundVariables);
  }

  /**
   * True when a MERGE needs the barrier in FRONT of it because its pattern looks up a label or a relationship type that a CREATE,
   * a MERGE or a subquery before it adds to: the lookup is a read, and Cypher runs the clause ahead for every row before it. Streamed,
   * the lookup of a row already finds what the rows before it created, so
   * {@code UNWIND range(1, 250) AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (c:C {g: i % 4}) RETURN count(*)} answered 14376 rows
   * where Neo4j answers 15626 (the second MERGE matches the nodes of the rows already merged, and no more once the pipeline has
   * carried the first two pull batches past the first one). A pattern element that names a bound variable is a lookup of an entity
   * that exists and conflicts with nothing, as for {@link #needsBarrierForCreatedReads(MatchClause, Set)}.
   *
   * @param boundVariables the names already bound when the MERGE runs
   */
  public boolean needsBarrierForCreatedReads(final MergeClause mergeClause, final Set<String> boundVariables) {
    if (mergeClause == null || mergeClause.getPathPattern() == null || !(createsNodes || createsRelationships || deletes))
      return false;
    final PathPattern pathPattern = mergeClause.getPathPattern();
    // The upsert of a bulk load, MERGE (a:P {id: i}) MERGE (b:P {id: i + 1}): looking a label up by the very keys an earlier MERGE
    // merged it by finds the one node of that key whenever the keys are unique, so the pattern keeps streaming. Another set of keys
    // (or a node something else created) can match any number of the nodes the earlier rows added.
    if (!deletes && !createsDynamicNodeLabel && !createsRelationships && pathPattern.isSingleNode()) {
      final NodePattern node = pathPattern.getNodes().get(0);
      if (node.hasLabels() && !node.hasDynamicLabels() && node.getPropertiesParameterName() == null && node.getProperties() != null
          && !node.getProperties().isEmpty() && (node.getVariable() == null || boundVariables == null || !boundVariables.contains(node.getVariable()))) {
        boolean upsert = true;
        for (final String label : node.getLabels()) {
          if (createdNodeLabels.contains(label)
              && (createdOtherwiseLabels.contains(label) || !mergedKeySets.getOrDefault(label, Set.of()).contains(node.getProperties().keySet())))
            upsert = false;
        }
        if (upsert)
          return false;
      }
    }
    return patternsReadCreated(List.of(pathPattern), boundVariables);
  }

  private boolean patternsReadCreated(final List<PathPattern> pathPatterns, final Set<String> boundVariables) {
    for (final PathPattern pathPattern : pathPatterns) {
      for (final NodePattern node : pathPattern.getNodes()) {
        if (node.getVariable() != null && boundVariables != null && boundVariables.contains(node.getVariable()))
          continue;
        if (deletes)
          return true;
        if (node.hasDynamicLabels()) {
          if (createsNodes)
            return true;
        } else if (!node.hasLabels()) {
          if (createsNodes)
            return true;
        } else if (createsDynamicNodeLabel) {
          return true;
        } else
          for (final String label : node.getLabels())
            if (createdNodeLabels.contains(label))
              return true;
      }
      for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
        if (relationship.getVariable() != null && boundVariables != null && boundVariables.contains(relationship.getVariable()))
          continue;
        if (deletes)
          return true;
        if (!relationship.hasTypes()) {
          if (createsRelationships)
            return true;
        } else if (createdRelationshipTypes.contains(null))
          return true;
        else
          for (final String type : relationship.getTypes())
            if (createdRelationshipTypes.contains(type))
              return true;
      }
    }
    return false;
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
          if (readNodeLabels.contains(label))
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
