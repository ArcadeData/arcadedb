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
package com.arcadedb.query.opencypher.procedures.refactor;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.EdgeLinkedList;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.CypherVertexReload;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;

/**
 * Procedure: refactor.mergeNodes(nodes, config = {})
 * <p>
 * Merges a list of nodes into the first one (the survivor). An empty list answers no row, and a list holding a single
 * distinct node answers that node unchanged, as APOC does (issue #13685). Every incoming and outgoing edge of the
 * other nodes (the absorbed nodes) is rewired onto the survivor - an edge that connected two nodes
 * both being merged becomes a self-relationship on the survivor - and the absorbed nodes are then
 * deleted.
 * </p>
 * <p>
 * The survivor ends up with the labels of every node it absorbed, as APOC leaves it (issue #14167). A label is a type here, so
 * adding one moves the survivor to the composite type of its labels, exactly as {@code SET n:Label} does: it is the last step of the
 * merge, and the vertex and every one of its edges then have new identities (a cost proportional to its degree, under the same
 * {@code arcadedb.opencypher.labelWriteDegreeLimit}). The vertex the procedure answers, and the aliases of the survivor in the
 * rest of the statement, follow the move. When the survivor already answers to every label of the nodes it absorbs, nothing is
 * moved and it keeps its identity.
 * </p>
 * <p>
 * {@code config.properties} controls how a property present on both the survivor and an absorbed node
 * is resolved: {@code "overwrite"} ({@code "override"} too: the absorbed node's value wins, the default), {@code "discard"}
 * (the survivor's original value is kept) or {@code "combine"} (the distinct values contributed by
 * either node are kept, in first-seen order, as a list - flattening a {@code List}-valued contribution
 * into that list rather than nesting it - or, when neither node contributed a {@code List} and only one
 * distinct value survives, as that sole value itself. A property either node carried as a list stays a
 * list even where de-duplication leaves it holding one element, so {@code combine} never rewrites a
 * list-valued property as a bare element (issue #8155). A property present only on an absorbed node is
 * always copied onto the survivor.
 * The whole {@code config} argument is optional and defaults to an empty map - hence to the
 * {@code "overwrite"} policy - matching APOC's
 * {@code apoc.refactor.mergeNodes(nodes :: LIST<NODE>, config = {} :: MAP)} (issue #7427).
 * </p>
 * <p>
 * {@code config.properties} may also be a map of property name patterns (regular expressions the whole name has to match) to
 * policies, {@code {name: 'discard', `a.*`: 'combine', `.*`: 'overwrite'}}: the first pattern that matches a property names its policy,
 * the {@code `.*`} entry is the policy of the properties no other pattern matches wherever the map lists it, and without it such a
 * property is overwritten. APOC does not define which of two patterns that both match a name wins (it follows the iteration order
 * of its map, which is not the order of the config); here it is the first in the config. {@code config.singleElementAsArray: true}
 * keeps a {@code "combine"}d property that ends with one distinct value as a one-element list.
 * </p>
 * <p>
 * {@code config.mergeRels: true} then collapses the relationships that are the same after the merge, as APOC does
 * (issue #13720): the survivor's relationships are grouped by type, direction and the node at their other end, and each
 * group of two or more becomes one relationship that carries the properties of all of them, resolved by the
 * {@code config.properties} policy, which is {@code "combine"} for relationships when the config names none (APOC overwrites the
 * properties of nodes and combines those of relationships by default). The self-relationships the merge created (an edge that
 * connected two merged nodes, or the loop of an absorbed node) form one group per type, whatever their direction; a
 * self-relationship the survivor already had is left alone, unless {@code preserveExistingSelfRels} is false (it joins the group).
 * {@code produceSelfRel: false} acts in two places, as in APOC: the loop of an absorbed node is not carried over to the survivor,
 * with or without {@code mergeRels}, and under {@code mergeRels} every loop of the survivor is dropped but the ones
 * {@code preserveExistingSelfRels} keeps, i.e. all of them when that is false too. Without {@code mergeRels} a relationship between
 * two merged nodes still becomes a loop: APOC only refuses there the loop that already was one.
 * Which of two relationships' <i>conflicting</i> values wins
 * is not defined by APOC (it follows the relationship order of the store, which changes with the number of nodes merged
 * and with the creation order), so the winner here follows the order the survivor's edges are read in. Without {@code mergeRels},
 * or with {@code false}, every relationship is kept.
 * </p>
 * <p>
 * Example:
 * <pre>
 * MATCH (a:Person {name:'A'}), (b:Person {name:'B'})
 * CALL apoc.refactor.mergeNodes([a, b], {properties: 'combine'})
 * YIELD node
 * RETURN node
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class RefactorMergeNodes implements CypherProcedure {
  public static final String NAME = "refactor.mergeNodes";

  private static final Set<String> VALID_POLICIES = Set.of("overwrite", "discard", "combine");

  @Override
  public String getName() {
    return NAME;
  }

  /**
   * One, not two: APOC declares the trailing {@code config} with a default, so a call that omits it is a call this
   * procedure has to accept (issue #7427). {@link #optionalMapArg} supplies the empty map in its place.
   */
  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Merges a list of nodes into the first one, rewiring their edges and deleting the absorbed nodes.";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("node");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    final List<Vertex> nodes = RefactorProcedureArgs.extractVertices(getName(), args[0]);
    // A node an earlier row of the statement moved (a label write, this procedure's own included) is reached through the vertex that
    // replaced it. No map exists until a node was moved, and the lists of a statement that never moved one are left alone
    final LabelReplacements replacements = LabelReplacements.existing(context);
    if (replacements != null && !replacements.isEmpty())
      resolveMovedNodes(nodes, replacements);

    final Map<String, Object> config = optionalMapArg(args, 1, "config");
    // Nodes and relationships have their own default, as in APOC: a property both nodes carry is overwritten, a property both of two collapsed
    // relationships carry is combined, unless config.properties names the policy
    final PropertyPolicy namedPolicy = extractPropertiesPolicy(config);
    final PropertyPolicy nodePolicy = namedPolicy != null ? namedPolicy : PropertyPolicy.OVERWRITE;
    final PropertyPolicy relationshipPolicy = namedPolicy != null ? namedPolicy : PropertyPolicy.COMBINE;
    final boolean mergeRels = isTrue(config.get("mergeRels"));
    final SelfRelationships selfRelationships = new SelfRelationships(booleanOption(config, "produceSelfRel", true),
        booleanOption(config, "preserveExistingSelfRels", true));
    final boolean singleElementAsArray = booleanOption(config, "singleElementAsArray", false);

    // APOC answers an empty list with no row, and a list holding one distinct node (the same node repeated included)
    // with that node, untouched: there is nothing to absorb. A caller that merges every group of nodes sharing a key
    // relies on both (neo4j-graphrag's entity resolver merges its groups of one too, issue #13685). The config is
    // validated above first, so an invalid policy is refused whatever the size of the list.
    if (nodes.isEmpty())
      return Stream.empty();

    final Database database = context.getDatabase();

    if (nodes.size() == 1)
      return createResultStream(CypherVertexReload.latest(database, nodes.getFirst()));

    // Every node here arrives as the instance its row carried, loaded before the rows ahead of it applied their
    // merges. The survivor is the one the rows share: mergeProperties READS its properties and save() writes the
    // record back, so a row working from a stale snapshot would drop what earlier rows accumulated - and a read
    // has no safety net, unlike an edge APPEND, which substitutes the transaction's own written copy by RID.
    // Today's rows happen to carry a fresh survivor, so no reproducer exists for this one (see the test); the
    // re-read is what stops the procedure depending on that. Same re-read merge.relationship does for its
    // endpoints (issues #7174 and #7177).
    final Vertex survivor = CypherVertexReload.latest(database, nodes.get(0));
    final MutableVertex survivorMutable = survivor.modify();
    // The labels the survivor does not have yet, collected from each node before it is deleted: the survivor carries the labels of
    // every node it absorbs, as APOC leaves it (issue #14167)
    final DocumentType survivorType = survivor.getType();
    final List<String> labelsToAdd = new ArrayList<>();
    // The loops the merge creates, recorded as rewireEdges makes them: only those merge with each other, the loops the
    // survivor already had stay as they are
    final CreatedLoops createdLoops = mergeRels ? new CreatedLoops() : null;

    for (int i = 1; i < nodes.size(); i++) {
      // Same for the absorbed node, whose edge list rewireEdges below enumerates.
      final Vertex absorbed = CypherVertexReload.latest(database, nodes.get(i));

      // THE ABSORBED NODE IS DELETED WITH ALL ITS RELATIONSHIPS AFTER THE ONES THE USER READS WERE MOVED: A HIDDEN PROPERTY OR
      // RELATIONSHIP WOULD BE LOST
      SecurityHelper.requireFullyReadable(absorbed, "merge nodes");
      ((DatabaseInternal) database).getGraphEngine().requireEveryEdgeReadable(absorbed, "merge nodes");

      collectMissingLabels(labelsToAdd, survivorType, absorbed);
      mergeProperties(survivorMutable, absorbed, nodePolicy, singleElementAsArray);
      survivorMutable.save();

      rewireEdges(absorbed, survivorMutable, createdLoops, selfRelationships.produce, context);

      absorbed.modify().delete();
    }

    if (mergeRels)
      mergeParallelEdges(survivorMutable, createdLoops, relationshipPolicy, singleElementAsArray, selfRelationships, context);

    return createResultStream(labelsToAdd.isEmpty() ? survivorMutable : withLabels(database, survivorMutable, labelsToAdd, context));
  }

  /**
   * Replaces each node of {@code nodes} by the vertex that moved it, in place, and drops the entries that then name a vertex an
   * earlier entry names. The list was made of distinct nodes, but a survivor moved by an earlier call is held by a row as the stale
   * vertex and as the one that replaced it, and the two are one node once resolved: merged into itself, it would be deleted with
   * all its edges.
   */
  private static void resolveMovedNodes(final List<Vertex> nodes, final LabelReplacements replacements) {
    final Set<RID> distinct = new HashSet<>(nodes.size() * 2);
    int kept = 0;
    for (int i = 0; i < nodes.size(); i++) {
      final Vertex live = replacements.resolve(nodes.get(i));
      if (distinct.add(live.getIdentity()))
        nodes.set(kept++, live);
    }
    nodes.subList(kept, nodes.size()).clear();
  }

  /**
   * Adds to {@code missing}, in first-seen order, the own labels of {@code absorbed} that the survivor of type {@code survivorType}
   * does not answer to yet. Read from the type, which the bucket of the node's RID gives: no record is loaded for it.
   */
  private static void collectMissingLabels(final List<String> missing, final DocumentType survivorType, final Vertex absorbed) {
    for (final String label : Labels.getOwnLabels(absorbed))
      if (!survivorType.instanceOf(label) && !missing.contains(label))
        missing.add(label);
  }

  /**
   * The survivor under its own labels and {@code labelsToAdd}. A vertex's labels are its (composite) type, so adding one moves the
   * record to another type: the vertex and its edges get new identities and the move is recorded in the statement's
   * {@link LabelReplacements}, as a {@code SET n:Label} records it, so the rows that still hold the old vertex follow it. It is
   * done last, once every edge of the absorbed nodes is on the survivor, as {@code SET n:Label} moves a vertex that is complete:
   * a unidirectional edge type finds its incoming edges through a lookup that a move earlier in the merge would outdate.
   * <p>
   * The move can be refused ({@code arcadedb.opencypher.labelWriteDegreeLimit}), and then the merge has been applied but for the
   * labels. The transaction of the statement takes it back, as it takes back what any statement that fails halfway wrote (a
   * before-delete listener's veto of an absorbed node included); a caller that keeps its own transaction open and carries on after
   * the failure has to roll it back too.
   */
  private static MutableVertex withLabels(final Database database, final MutableVertex survivor, final List<String> labelsToAdd,
      final CommandContext context) {
    final List<String> labels = new ArrayList<>(Labels.getOwnLabels(survivor));
    labels.addAll(labelsToAdd);
    final String newTypeName = Labels.ensureCompositeType(database.getSchema(), labels);
    if (survivor.getTypeName().equals(newTypeName))
      return survivor;

    final MutableVertex moved = LabelReplacements.of(context).replace(survivor, newTypeName);
    context.getStatistics().addLabelsAdded(labelsToAdd.size());
    return moved;
  }

  private void mergeProperties(final MutableDocument survivor, final Document absorbed, final PropertyPolicy policies,
      final boolean singleElementAsArray) {
    for (final String propertyName : absorbed.getPropertyNames()) {
      final Object absorbedValue = absorbed.get(propertyName);

      if (!survivor.getPropertyNames().contains(propertyName)) {
        survivor.set(propertyName, absorbedValue);
        continue;
      }

      final String policy = policies.of(propertyName);
      switch (policy) {
        case "overwrite" -> survivor.set(propertyName, absorbedValue);
        case "discard" -> {
          // keep the survivor's original value
        }
        case "combine" -> {
          final Object survivorValue = survivor.get(propertyName);
          // APOC's contract for 'combine' is "if the values are the same, keep one; otherwise merge into a
          // list", so a list appears only once a second distinct value has actually turned up. Merging nodes
          // that agree - the common case - therefore leaves every scalar the scalar it was, instead of the
          // two-element list of duplicates this branch used to produce (issue #7428).
          //
          // That collapse is about MULTIPLICITY, so it applies only where the multiplicity is all there was:
          // when either node contributed a List, the merged property is written back as a List however few
          // distinct values came out of it. Without the guard, two nodes agreeing on tags:['x'] - or lists
          // whose union de-duplicates to one element - left the survivor holding the bare element, and save()
          // wrote that shape to disk, so a reader doing 'x' IN p.tags, UNWIND p.tags or size(p.tags) found a
          // string where its list used to be (issue #8155). A Java array is deliberately NOT a List here, so
          // two equal embeddings still collapse to the single array (issue #8099); see addDistinct.
          final boolean anyContributionWasList = survivorValue instanceof List<?> || absorbedValue instanceof List<?>;
          final List<Object> combined = new ArrayList<>();
          addDistinct(combined, survivorValue);
          addDistinct(combined, absorbedValue);
          // singleElementAsArray keeps a single distinct value in a list, as APOC does when asked to
          survivor.set(propertyName, !singleElementAsArray && !anyContributionWasList && combined.size() == 1 ? combined.getFirst() : combined);
        }
        // unreachable in practice - extractPropertiesPolicy validates policy against VALID_POLICIES
        // before mergeProperties is ever called; kept as a defensive fallback against the two drifting
        // apart under a future edit, e.g. a new call site that skips extractPropertiesPolicy
        default -> throw new CommandSemanticException(getName() + "(): unknown properties policy '" + policy + "'");
      }
    }
  }

  /**
   * Appends {@code value} to {@code combined}, skipping anything already there so that equal contributions
   * collapse to one entry and the first-seen order is the order that survives.
   * <p>
   * A list is flattened rather than nested, because by the second iteration of the merge loop the survivor's
   * value is whatever this method last accumulated, and because an absorbed node may legitimately carry a list
   * of its own. A Java array is deliberately <b>not</b> flattened the same way: it is kept as the single opaque
   * value it is - matching how ArcadeDB already treats one everywhere else (e.g. {@code UNWIND} on a sequence
   * type) - because concatenating two array-valued properties element-by-element, or deciding what type the
   * result should be when two differently-typed arrays meet, is not a merge a caller could make sense of. A
   * vector embedding carried by both merged nodes is the practical case: it must survive as the single array it
   * was, not dissolve into a list no vector index can read (issue #8099).
   * <p>
   * The membership test is a linear scan on purpose: the list holds one entry per <i>distinct</i> value across
   * the merged nodes, which is small, and a scan costs no hash set allocation per property.
   */
  private static void addDistinct(final List<Object> combined, final Object value) {
    if (value instanceof List<?> list) {
      for (final Object element : list)
        addDistinctScalar(combined, element);
    } else
      addDistinctScalar(combined, value);
  }

  /**
   * The membership test {@link #addDistinct} applies to one non-list value: {@link Object#equals} for
   * everything except a Java array, whose {@code equals} is identity rather than content, so two equal-looking
   * {@code float[]}/{@code short[]}/... instances contributed by different nodes would otherwise never collapse
   * to one entry (issue #8099).
   */
  private static void addDistinctScalar(final List<Object> combined, final Object value) {
    if (value != null && value.getClass().isArray()) {
      for (final Object existing : combined)
        if (existing != null && existing.getClass().isArray() && Objects.deepEquals(existing, value))
          return;
      combined.add(value);
    } else if (!combined.contains(value))
      combined.add(value);
  }

  private void rewireEdges(final Vertex absorbed, final MutableVertex survivor, final CreatedLoops createdLoops,
      final boolean produceSelfRel, final CommandContext context) {
    // Read through the query's lookup, which completes the edges with the incoming ones of the unidirectional types:
    // those are stored on their source only, and the delete of the absorbed node would otherwise drop them rather than
    // leave them rewired (issue #8629)
    // A self loop is met twice, from the outgoing and from the incoming side, and rewiring it rewrites its record: it is
    // rewired once, both ends at a time, or the second copy points at the record the first one replaced. The set tells
    // two lightweight edges of the same triple apart (issue #13783): a plain set of RIDs held them as one, and the
    // delete of the absorbed node dropped the twin that was not rewired
    final List<Edge> edgesToRewire = new ArrayList<>();
    final EdgeIdentitySet seen = new EdgeIdentitySet();
    for (final Iterator<Edge> it = IncomingEdgeLookup.getEdges(context, absorbed, Vertex.DIRECTION.BOTH); it.hasNext(); ) {
      final Edge edge = it.next();
      if (seen.add(edge.getIdentity()))
        edgesToRewire.add(edge);
    }

    final RID absorbedRID = absorbed.getIdentity();
    final RID survivorRID = survivor.getIdentity();
    List<Edge> lightweight = null;
    List<Edge> loopsNotCarriedOver = null;
    for (final Edge edge : edgesToRewire) {
      // produceSelfRel false: the loop the absorbed node had is not copied to the survivor, whatever mergeRels says. APOC tests
      // the two ends before it re-points them, so a relationship between two merged nodes is not refused here
      if (!produceSelfRel && absorbedRID.equals(edge.getOut()) && absorbedRID.equals(edge.getIn())) {
        if (loopsNotCarriedOver == null)
          loopsNotCarriedOver = new ArrayList<>();
        loopsNotCarriedOver.add(edge);
        continue;
      }
      if (isLightweight(edge)) {
        if (lightweight == null)
          lightweight = new ArrayList<>();
        lightweight.add(edge);
        continue;
      }

      final MutableEdge mutableEdge = edge.modify();
      // The endpoint written is the survivor, not a value computed from the edge read: no stale-read refusal (#8610)
      mutableEdge.clearBasedOnStaleRead();
      if (mutableEdge.getOut().equals(absorbedRID))
        mutableEdge.set("@out", survivorRID);
      if (mutableEdge.getIn().equals(absorbedRID))
        mutableEdge.set("@in", survivorRID);
      // A move replaces the edge record and gives this instance the new identity: that is the one the survivor lists
      if (createdLoops != null && mutableEdge.getOut().equals(survivorRID) && mutableEdge.getIn().equals(survivorRID))
        createdLoops.recordBacked.add(mutableEdge.getIdentity());
    }

    if (lightweight != null)
      rewireLightweightEdges(lightweight, absorbedRID, survivor, createdLoops, context);

    // After the lightweight edges were replaced, last first: the delete of a lightweight edge renumbers its twins after it, and a veto
    // refuses the merge instead of leaving the loop to the delete of the absorbed node, which would drop the veto
    if (loopsNotCarriedOver != null) {
      final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
      for (int i = loopsNotCarriedOver.size() - 1; i >= 0; i--)
        deleteOrRefuse(database, loopsNotCarriedOver.get(i));
    }
  }

  /**
   * A lightweight edge has no record to re-point (issue #13783): it is replaced by one of the same type between the new endpoints,
   * wired as the type says, so a unidirectional type is again stored on its source only. The old ones go first, last
   * first: a lightweight edge is told apart from its twins by its number among them, and a delete renumbers the ones after it.
   */
  private static void rewireLightweightEdges(final List<Edge> edges, final RID absorbedRID, final MutableVertex survivor,
      final CreatedLoops createdLoops, final CommandContext context) {
    final RID survivorRID = survivor.getIdentity();
    final int size = edges.size();
    final String[] typeNames = new String[size];
    final RID[] newOut = new RID[size];
    final RID[] newIn = new RID[size];
    for (int i = 0; i < size; i++) {
      final Edge edge = edges.get(i);
      typeNames[i] = edge.getTypeName();
      newOut[i] = edge.getOut().equals(absorbedRID) ? survivorRID : edge.getOut();
      newIn[i] = edge.getIn().equals(absorbedRID) ? survivorRID : edge.getIn();
    }

    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    // A before-delete listener can refuse the delete of a lightweight edge: creating the replacement anyway would leave the edge
    // twice, so the merge is refused and its transaction rolled back
    for (int i = size - 1; i >= 0; i--)
      deleteOrRefuse(database, edges.get(i));

    final GraphEngine graphEngine = database.getGraphEngine();
    for (int i = 0; i < size; i++) {
      final Vertex from = newOut[i].equals(survivorRID) ?
          CypherVertexReload.latest(database, survivor) :
          database.lookupByRID(newOut[i], false).asVertex();
      // On a UNIQUE type the creation refuses a second edge of the triple at once, before mergeParallelEdges could collapse the
      // pair: with mergeRels the edge is the one already there, as a record-backed UNIQUE type ends up after the collapse
      if (createdLoops != null && isAlreadyConnectedOnUniqueType(database, graphEngine, from, typeNames[i], newIn[i]))
        continue;
      // Created lightweight whatever the type declares: a lightweight edge of a type that is not LIGHTWEIGHT (the deprecated
      // Vertex.newLightEdge) stays one rather than turning into a record a create listener could refuse. No listener is
      // consulted for a lightweight edge, so nothing can refuse it
      graphEngine.newLightEdge((VertexInternal) from, typeNames[i], newIn[i]);
      if (createdLoops != null && newOut[i].equals(survivorRID) && newIn[i].equals(survivorRID))
        createdLoops.lightweightByType.merge(typeNames[i], 1, Integer::sum);
    }
  }

  /** The test the creation of a lightweight edge of a UNIQUE type makes ({@link GraphEngine#checkLightEdgeUniqueness}), as a boolean. */
  private static boolean isAlreadyConnectedOnUniqueType(final DatabaseInternal database, final GraphEngine graphEngine,
      final Vertex from, final String typeName, final RID to) {
    if (!(database.getSchema().getType(typeName) instanceof EdgeType edgeType) || !edgeType.isUnique())
      return false;
    final EdgeLinkedList outEdges = graphEngine.getEdgeHeadChunk((VertexInternal) from, Vertex.DIRECTION.OUT);
    return outEdges != null && outEdges.containsLightEdge(edgeType.getFirstBucketId(), to);
  }

  /** A lightweight edge has no record: its identity has a negative position. */
  private static boolean isLightweight(final Edge edge) {
    return edge instanceof LightEdge || edge.getIdentity().getPosition() < 0;
  }

  /**
   * The self-relationships the merge created, recorded by {@link #rewireEdges}: only those merge with each other. A record-backed
   * one by its identity; a lightweight one by type alone, since a lightweight loop of the survivor carries the same triple and
   * nothing else that could tell it apart from a loop the merge created (issue #13783).
   */
  private static final class CreatedLoops {
    final EdgeIdentitySet      recordBacked      = new EdgeIdentitySet();
    final Map<String, Integer> lightweightByType = new HashMap<>();
  }

  /**
   * {@code mergeRels: true} (issue #13720): collapses the survivor's relationships that are the same after the merge, i.e. of the
   * same type, the same direction and with the same node at the other end, into one. The self-relationships the merge created
   * form one group per type whatever their direction ({@code createdLoops}, recorded by {@link #rewireEdges}), and the loops
   * the survivor had before stay as they are, which is what APOC answers - unless {@code preserveExistingSelfRels} is false, which
   * puts them in that group too. {@code produceSelfRel} false drops that group instead of collapsing it. What is left of the loops of
   * one type (read from Neo4j 5.26 with APOC 5.26.33), "created" being the loops the merge made and "existing" the ones the survivor had:
   * <pre>
   * produceSelfRel  preserveExistingSelfRels  created loops       existing loops
   * true            true                      one, combined       all, untouched
   * true            false                     one, combined with the existing ones
   * false           true                      none                all, untouched
   * false           false                     none                none
   * </pre>
   * A lightweight loop has no identity that tells a created one from an existing one: as many as the merge created are taken as the
   * created ones, whichever they are.
   */
  @SuppressWarnings("unchecked")
  private void mergeParallelEdges(final MutableVertex survivor, final CreatedLoops createdLoops, final PropertyPolicy policy,
      final boolean singleElementAsArray, final SelfRelationships selfRelationships, final CommandContext context) {
    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    // Read after every rewiring: the survivor's edge lists changed under the instance the loop above held
    final Vertex current = CypherVertexReload.latest(database, survivor);
    final RID self = current.getIdentity();
    // A group holds its only edge until a second one joins it: most groups stay singletons, and they allocate no list
    final Map<EdgeGroupKey, Object> groups = new LinkedHashMap<>();
    final EdgeIdentitySet seen = new EdgeIdentitySet();
    boolean anyGroupOfTwo = false;
    Map<String, List<Edge>> lightweightLoops = null;
    List<Edge> loopsToDrop = null;
    for (final Iterator<Edge> it = IncomingEdgeLookup.getEdges(context, current, Vertex.DIRECTION.BOTH); it.hasNext(); ) {
      final Edge edge = it.next();
      // A self-relationship is met from both sides
      if (!seen.add(edge.getIdentity()))
        continue;
      final boolean outgoing = self.equals(edge.getOut());
      final boolean loop = outgoing && self.equals(edge.getIn());
      if (loop && isLightweight(edge)) {
        // The lightweight loops of a type are all the same triple: as many as the merge created become one, whichever they are. A
        // single created one is collected too: a record-backed loop the merge created takes it, and produceSelfRel false drops it
        if (!selfRelationships.preserveExisting || createdLoops.lightweightByType.containsKey(edge.getTypeName())) {
          if (lightweightLoops == null)
            lightweightLoops = new LinkedHashMap<>();
          lightweightLoops.computeIfAbsent(edge.getTypeName(), k -> new ArrayList<>()).add(edge);
        }
        continue;
      }
      if (loop) {
        // A loop the survivor already had is left alone while preserveExistingSelfRels says so
        if (selfRelationships.preserveExisting && !createdLoops.recordBacked.contains(edge.getIdentity()))
          continue;
        // Every other loop is dropped rather than collapsed when produceSelfRel is false
        if (!selfRelationships.produce) {
          if (loopsToDrop == null)
            loopsToDrop = new ArrayList<>();
          loopsToDrop.add(edge);
          continue;
        }
      }
      final EdgeGroupKey key = loop ?
          new EdgeGroupKey(edge.getTypeName(), EdgeGroupKey.LOOP, null) :
          outgoing ?
              new EdgeGroupKey(edge.getTypeName(), EdgeGroupKey.OUT, edge.getIn()) :
              new EdgeGroupKey(edge.getTypeName(), EdgeGroupKey.IN, edge.getOut());
      final Object existing = groups.putIfAbsent(key, edge);
      if (existing instanceof Edge first) {
        final List<Edge> group = new ArrayList<>(2);
        group.add(first);
        group.add(edge);
        groups.put(key, group);
        anyGroupOfTwo = true;
      } else if (existing != null)
        ((List<Edge>) existing).add(edge);
    }

    // EVERY RELATIONSHIP A COLLAPSE MERGES OR DELETES, THE ONE THAT STAYS INCLUDED, IS CHECKED BEFORE ANYTHING IS CHANGED: A PROPERTY
    // THE USER MAY NOT READ WOULD BE LOST WITH THE EDGE THAT HELD IT, OR MERGED INTO ONE IT CANNOT SEE
    if (anyGroupOfTwo)
      for (final Object group : groups.values())
        if (group instanceof List<?> members)
          for (final Object member : members)
            SecurityHelper.requireFullyReadable((Edge) member, "merge relationships");

    if (loopsToDrop != null)
      for (int i = loopsToDrop.size() - 1; i >= 0; i--)
        deleteOrRefuse(database, loopsToDrop.get(i));

    if (anyGroupOfTwo)
      for (final Object group : groups.values())
        if (group instanceof List<?>)
          collapse((List<Edge>) group, policy, singleElementAsArray, database);

    if (lightweightLoops != null)
      for (final Map.Entry<String, List<Edge>> entry : lightweightLoops.entrySet()) {
        final List<Edge> loops = entry.getValue();
        final int created = createdLoops.lightweightByType.getOrDefault(entry.getKey(), 0);
        // The rows of the table above. The loops in play are the created ones, and all of them when the existing ones are not preserved
        final int inPlay = selfRelationships.preserveExisting ? Math.min(created, loops.size()) : loops.size();
        final int toDelete;
        if (!selfRelationships.produce)
          toDelete = inPlay;
        else if (groups.containsKey(new EdgeGroupKey(entry.getKey(), EdgeGroupKey.LOOP, null)))
          // The loops of a type are one group whichever way they are stored: a record-backed loop of the type that is in play too (one
          // the merge created, or any when the existing ones are not preserved) stays, as its properties survive, and takes every
          // lightweight one in play with it
          toDelete = inPlay;
        else
          toDelete = inPlay - 1;
        // Last first, as in collapse()
        for (int i = loops.size() - 1, deleted = 0; deleted < toDelete; i--, deleted++)
          deleteOrRefuse(database, loops.get(i));
      }
  }

  /**
   * Deletes {@code edge}, or refuses the merge when a before-delete listener vetoes it: the void {@link Edge#delete()} would drop the
   * veto, and the merge would report the relationships merged while one it had to remove is still there.
   */
  private static void deleteOrRefuse(final DatabaseInternal database, final Edge edge) {
    if (!database.deleteRecordReportingVeto(edge))
      throw RecordVetoedException.ofDelete(edge.getIdentity());
  }

  /** What makes two relationships of the survivor the same one after the merge: type, direction and the node at the other end. */
  private record EdgeGroupKey(String typeName, byte direction, RID other) {
    static final byte LOOP = 0;
    static final byte OUT  = 1;
    static final byte IN   = 2;
  }

  /** Keeps one edge of {@code group}, with the properties of all of them resolved by {@code policy}, and deletes the others. */
  private void collapse(final List<Edge> group, final PropertyPolicy policy, final boolean singleElementAsArray, final DatabaseInternal database) {
    // The edge that stays carries the properties of the others, and a lightweight edge (no record, a negative position) holds
    // none: a record-backed edge leads when the group has one
    int head = 0;
    for (int i = 0; i < group.size(); i++)
      if (group.get(i).getIdentity().getPosition() >= 0) {
        head = i;
        break;
      }

    final Edge kept = group.get(head);
    if (kept.getIdentity().getPosition() >= 0) {
      final MutableEdge mutable = kept.modify();
      mutable.clearBasedOnStaleRead();
      for (int i = 0; i < group.size(); i++)
        if (i != head)
          mergeProperties(mutable, group.get(i), policy, singleElementAsArray);
      mutable.save();
    }

    // Last first: a lightweight edge is told apart from its twins by its number among them, and a delete renumbers the ones after it
    for (int i = group.size() - 1; i >= 0; i--)
      if (i != head)
        deleteOrRefuse(database, group.get(i));
  }

  private Stream<Result> createResultStream(final Vertex node) {
    final ResultInternal result = new ResultInternal();
    result.setProperty("node", node);
    return Stream.of(result);
  }

  /**
   * A boolean option of the config as APOC reads it: a client that sends its config as JSON strings or numbers
   * ({@code 'true'}, {@code 1}) means the same as {@code true}, and reading only a {@code Boolean} would ignore the option
   * as silently as before issue #13720.
   */
  private static boolean isTrue(final Object value) {
    if (value instanceof Boolean b)
      return b;
    if (value instanceof String s)
      return "true".equalsIgnoreCase(s.trim());
    if (value instanceof Number n)
      return n.doubleValue() != 0D;
    return false;
  }

  /**
   * What {@code produceSelfRel} and {@code preserveExistingSelfRels} say about the loops: the first one about the loop of an absorbed
   * node in any merge, both of them about the loops of the survivor under {@code mergeRels}.
   */
  private record SelfRelationships(boolean produce, boolean preserveExisting) {
  }

  /**
   * How a property both merged elements carry is resolved: one policy for every property, or APOC's map form, where the first pattern
   * (a regular expression the whole property name has to match, in the order the config lists them) that matches names the policy.
   * {@code fallback} is the policy of a property no pattern matches: the one the map gives {@code `.*`}, which APOC reads as that
   * fallback and not as a pattern of the list (so it does not shadow the patterns listed after it), or {@code "overwrite"}.
   */
  private record PropertyPolicy(String fallback, Map<Pattern, String> byName) {
    static final String         MATCH_ALL = ".*";
    static final PropertyPolicy OVERWRITE = new PropertyPolicy("overwrite", null);
    static final PropertyPolicy COMBINE   = new PropertyPolicy("combine", null);

    String of(final String propertyName) {
      if (byName != null)
        for (final Map.Entry<Pattern, String> entry : byName.entrySet())
          if (entry.getKey().matcher(propertyName).matches())
            return entry.getValue();
      return fallback;
    }
  }

  /**
   * {@code config.properties}: a policy name or a map of property name patterns to policy names, compiled once for the nodes and the
   * relationships. Null when the config has none: the default is then not the same for a node and for a relationship.
   */
  private PropertyPolicy extractPropertiesPolicy(final Map<String, Object> config) {
    final Object raw = config.get("properties");
    if (raw == null)
      return null;
    if (raw instanceof Map<?, ?> map) {
      String fallback = "overwrite";
      Map<Pattern, String> byName = null;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final String pattern = String.valueOf(entry.getKey());
        final String policy = policyName(entry.getValue());
        if (PropertyPolicy.MATCH_ALL.equals(pattern)) {
          fallback = policy;
          continue;
        }
        if (byName == null)
          byName = new LinkedHashMap<>();
        try {
          byName.put(Pattern.compile(pattern), policy);
        } catch (final PatternSyntaxException e) {
          throw new CommandSemanticException(getName() + "(): '" + pattern + "' is not a regular expression: " + e.getDescription());
        }
      }
      return new PropertyPolicy(fallback, byName);
    }
    return new PropertyPolicy(policyName(raw), null);
  }

  /** A policy name; {@code override} is APOC's second spelling of {@code overwrite}. */
  private String policyName(final Object raw) {
    final String policy = String.valueOf(raw);
    if (policy.equals("override"))
      return "overwrite";
    if (!VALID_POLICIES.contains(policy))
      throw new CommandSemanticException(getName() + "(): unknown properties policy '" + policy + "'");
    return policy;
  }

  private static boolean booleanOption(final Map<String, Object> config, final String key, final boolean absent) {
    final Object value = config.get(key);
    return value == null ? absent : isTrue(value);
  }
}
