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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the apoc.refactor.mergeNodes Cypher procedure (registered as "refactor.mergeNodes").
 * <p>
 * The procedure mutates the graph, so every CALL runs inside an explicit transaction that is fully
 * consumed and committed before any assertion - CypherProcedure execution is lazy (it runs on the
 * first {@code ResultSet.next()} pull) and is not auto-committed by the engine the way built-in write
 * clauses like SET/DELETE/CREATE are, so leaving it for an assertion to trigger would both run it
 * outside the transaction and, on assertion failure, leave the transaction open for teardown.
 * </p>
 */
class RefactorMergeNodesTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-refactor-merge-nodes");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");
  }

  @AfterEach
  void teardown() {
    if (database != null) {
      // A failed assertion inside an explicit transaction would otherwise leave it open, the drop would fail, and
      // every following test would find the database still in use
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
  }

  @Test
  void registeredUnderBothPlainAndApocPrefixedName() {
    assertThat(CypherProcedureRegistry.hasProcedure("refactor.mergeNodes")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.refactor.mergeNodes")).isTrue();
    assertThat(CypherProcedureRegistry.get("apoc.refactor.mergeNodes")).isSameAs(CypherProcedureRegistry.get("refactor.mergeNodes"));
  }

  @Test
  void survivorIsTheFirstNodeAndAbsorbedNodeIsDeleted() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    database.commit();
    final String aId = a.getIdentity().toString();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) CALL apoc.refactor.mergeNodes([a,b], {}) YIELD node RETURN node");
    final Result result = rs.next();
    final String survivorId = result.getVertex().get().getIdentity().toString();
    database.commit();

    assertThat(survivorId).isEqualTo(aId);
    assertThatThrownBy(() -> database.lookupByRID(b.getIdentity(), true))
        .isInstanceOf(RecordNotFoundException.class);
  }

  @Test
  void overwritePolicyLetsAbsorbedValueWin() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("age", 30L).save();
    database.newVertex("Person").set("name", "B").set("age", 25L).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'overwrite'}) YIELD node RETURN node.age AS age");
    final Long age = rs.next().getProperty("age");
    database.commit();

    assertThat(age).isEqualTo(25L);
  }

  @Test
  void discardPolicyKeepsSurvivorsOriginalValue() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("age", 30L).save();
    database.newVertex("Person").set("name", "B").set("age", 25L).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'discard'}) YIELD node RETURN node.age AS age");
    final Long age = rs.next().getProperty("age");
    database.commit();

    assertThat(age).isEqualTo(30L);
  }

  @Test
  void combinePolicyProducesListOfBothValues() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", "y").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(java.util.List.of("x", "y"));
  }

  @Test
  void unknownPropertiesPolicyThrows() {
    database.begin();
    database.newVertex("Person").set("name", "A").save();
    database.newVertex("Person").set("name", "B").save();
    database.commit();

    assertThatThrownBy(() -> database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'bogus'}) YIELD node RETURN node").hasNext())
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void combinePolicyAccumulatesAcrossMultipleAbsorbedNodes() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", "y").save();
    database.newVertex("Person").set("name", "C").set("tag", "z").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}), (c:Person {name:'C'}) "
            + "CALL apoc.refactor.mergeNodes([a,b,c], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(java.util.List.of("x", "y", "z"));
  }

  @Test
  void edgesFromAbsorbedNodeAreRewiredToSurvivor() {
    database.begin();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    database.newVertex("Person").set("name", "A").save();
    final MutableVertex c = database.newVertex("Person").set("name", "C").save();
    b.newEdge("KNOWS", c, "since", 2020L).save();
    database.commit();

    // properties: 'discard' keeps the survivor's own 'name' (both nodes carry that property, and
    // the default 'overwrite' policy would otherwise rename the survivor to 'B' along with everything
    // else absorbed from it) so the post-merge node stays reachable by MATCH {name:'A'}.
    database.begin();
    database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'discard'}) YIELD node RETURN node").next();
    database.commit();

    final ResultSet rs = database.query("opencypher",
        "MATCH (a:Person {name:'A'})-[r:KNOWS]->(c:Person {name:'C'}) RETURN r.since AS since");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<Long>getProperty("since")).isEqualTo(2020L);
  }

  @Test
  void edgeBetweenMergedNodesBecomesSelfRelationshipOnSurvivor() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("KNOWS", b, "since", 2020L).save();
    database.commit();

    database.begin();
    database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'discard'}) YIELD node RETURN node").next();
    database.commit();

    final ResultSet rs = database.query("opencypher", "MATCH (a:Person {name:'A'})-[r:KNOWS]->(a) RETURN r");
    assertThat(rs.hasNext()).isTrue();
  }

  /**
   * APOC answers a list of one node with that node, untouched: nothing is absorbed. A caller that merges every group
   * of nodes sharing a key (neo4j-graphrag's SinglePropertyExactMatchResolver) does not special-case the groups of one
   * (issue #13685).
   */
  @Test
  void singleNodeIsReturnedUnchanged() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").set("age", 30L).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}) CALL apoc.refactor.mergeNodes([a], {}) YIELD node RETURN node");
    final List<Result> rows = rs.stream().toList();
    database.commit();

    assertThat(rows).hasSize(1);
    final Vertex node = rows.getFirst().getVertex().get();
    assertThat(node.getIdentity()).isEqualTo(a.getIdentity());
    assertThat(node.getString("name")).isEqualTo("A");
    assertThat(node.getLong("age")).isEqualTo(30L);
    assertThat(database.countType("Person", true)).isEqualTo(1L);
  }

  /**
   * The resolver's own form: {@code collect(n)} over a group of one, with {@code properties:'discard', mergeRels:true}
   * (issue #13685). The node keeps its edges and properties.
   */
  @Test
  void collectedGroupOfOneWithResolverConfigReturnsTheNode() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    a.newEdge("KNOWS", b).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (n:Person {name:'A'}) WITH collect(n) AS ns "
            + "CALL apoc.refactor.mergeNodes(ns, {properties: 'discard', mergeRels: true}) YIELD node "
            + "RETURN labels(node) AS l, node.name AS name, count(*) AS c");
    final List<Result> rows = rs.stream().toList();
    database.commit();

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<List<String>>getProperty("l")).containsExactly("Person");
    assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("A");
    assertThat(rows.getFirst().<Long>getProperty("c")).isEqualTo(1L);
    assertThat(database.query("opencypher", "MATCH (:Person {name:'A'})-[r:KNOWS]->(:Person {name:'B'}) RETURN r").stream().count())
        .isEqualTo(1L);
  }

  /**
   * APOC answers an empty list with no row and no error (issue #13685).
   */
  @Test
  void emptyListReturnsNoRow() {
    database.begin();
    final ResultSet rs = database.command("opencypher", "CALL apoc.refactor.mergeNodes([]) YIELD node RETURN node");
    final long rows = rs.stream().count();
    database.commit();

    assertThat(rows).isZero();
  }

  /**
   * An empty group collected by the resolver-like form: {@code collect} over no match is {@code []}, so no row.
   */
  @Test
  void emptyCollectedGroupReturnsNoRow() {
    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (n:Person {name:'nobody'}) WITH collect(n) AS ns "
            + "CALL apoc.refactor.mergeNodes(ns, {properties: 'discard', mergeRels: true}) YIELD node RETURN node");
    final long rows = rs.stream().count();
    database.commit();

    assertThat(rows).isZero();
  }

  /**
   * The config is still validated when there is nothing to merge: an unknown policy is refused for a list of one too.
   */
  @Test
  void unknownPropertiesPolicyThrowsForASingleNode() {
    database.begin();
    database.newVertex("Person").set("name", "A").save();
    database.commit();

    assertThatThrownBy(() -> database.command("opencypher",
        "MATCH (a:Person {name:'A'}) CALL apoc.refactor.mergeNodes([a], {properties: 'bogus'}) YIELD node RETURN node").hasNext())
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void duplicateAbsorbedNodeInTheListIsDeduplicatedNotCrashed() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    database.commit();
    final String aId = a.getIdentity().toString();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) CALL apoc.refactor.mergeNodes([a,b,b], {}) YIELD node RETURN node");
    final String survivorId = rs.next().getVertex().get().getIdentity().toString();
    database.commit();

    assertThat(survivorId).isEqualTo(aId);
    assertThatThrownBy(() -> database.lookupByRID(b.getIdentity(), true))
        .isInstanceOf(RecordNotFoundException.class);
  }

  /**
   * The same node twice is one distinct node: APOC answers it, untouched, and does not delete it (issue #13685).
   */
  @Test
  void nodesCollapsingToOneAfterDeduplicationReturnTheNode() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}) WITH a LIMIT 1 WITH [a, a] AS ns CALL apoc.refactor.mergeNodes(ns) YIELD node RETURN node.name AS name");
    final List<Result> rows = rs.stream().toList();
    database.commit();

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("A");
    assertThat(database.lookupByRID(a.getIdentity(), true)).isNotNull();
  }

  @Test
  void threeWayMergeRewiresEdgesFromEveryAbsorbedNode() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").save();
    final MutableVertex c = database.newVertex("Person").set("name", "C").save();
    final MutableVertex d = database.newVertex("Person").set("name", "D").save();
    b.newEdge("KNOWS", d, "since", 2020L).save();
    c.newEdge("KNOWS", d, "since", 2021L).save();
    database.commit();

    // properties: 'discard' keeps the survivor's own 'name' - see edgesFromAbsorbedNodeAreRewiredToSurvivor
    // above for why the default 'overwrite' policy would otherwise break the post-merge MATCH {name:'A'}.
    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}), (c:Person {name:'C'}) "
            + "CALL apoc.refactor.mergeNodes([a,b,c], {properties: 'discard'}) YIELD node RETURN node");
    final String survivorId = rs.next().getVertex().get().getIdentity().toString();
    database.commit();

    assertThat(survivorId).isEqualTo(a.getIdentity().toString());
    assertThatThrownBy(() -> database.lookupByRID(b.getIdentity(), true)).isInstanceOf(RecordNotFoundException.class);
    assertThatThrownBy(() -> database.lookupByRID(c.getIdentity(), true)).isInstanceOf(RecordNotFoundException.class);

    final ResultSet rewiredEdges = database.query("opencypher",
        "MATCH (a:Person {name:'A'})-[r:KNOWS]->(d:Person {name:'D'}) RETURN r.since AS since ORDER BY r.since");
    assertThat(rewiredEdges.hasNext()).isTrue();
    assertThat(rewiredEdges.next().<Long>getProperty("since")).isEqualTo(2020L);
    assertThat(rewiredEdges.hasNext()).isTrue();
    assertThat(rewiredEdges.next().<Long>getProperty("since")).isEqualTo(2021L);
    assertThat(rewiredEdges.hasNext()).isFalse();
  }

  /**
   * Issue #7427: APOC declares {@code apoc.refactor.mergeNodes(nodes :: LIST<NODE>, config = {} :: MAP)}. Omitting
   * the config must merge with the documented default property policy ({@code overwrite}), not be rejected.
   */
  @Test
  void mergesNodesWithTheDefaultPolicyWhenTheConfigArgumentIsOmitted() {
    database.begin();
    final MutableVertex a = database.newVertex("Person").set("name", "A").set("age", 30L).save();
    final MutableVertex b = database.newVertex("Person").set("name", "B").set("age", 25L).save();
    database.commit();
    final String aId = a.getIdentity().toString();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) CALL apoc.refactor.mergeNodes([a,b]) YIELD node "
            + "RETURN node");
    final Vertex survivor = rs.next().getVertex().get();
    final String survivorId = survivor.getIdentity().toString();
    final Long age = survivor.getLong("age");
    database.commit();

    assertThat(survivorId).isEqualTo(aId);
    // "overwrite" is the default policy, so the absorbed node's value wins - exactly as with an explicit {}
    assertThat(age).isEqualTo(25L);
    assertThatThrownBy(() -> database.lookupByRID(b.getIdentity(), true)).isInstanceOf(RecordNotFoundException.class);
  }

  /**
   * Issue #7427, the direct-caller entry point: {@code execute()} is public, so the arity gate every caller passes
   * through is {@code validateArgs}. It has to accept 1 and 2 arguments and keep rejecting 0 and 3.
   */
  @Test
  void arityGateAcceptsOneOrTwoArgumentsAndStillRejectsTheRest() {
    final CypherProcedure procedure = CypherProcedureRegistry.get("apoc.refactor.mergeNodes");

    assertThat(procedure.getMinArgs()).isEqualTo(1);
    assertThat(procedure.getMaxArgs()).isEqualTo(2);

    assertThatCode(() -> procedure.validateArgs(new Object[] { List.of() })).doesNotThrowAnyException();
    assertThatCode(() -> procedure.validateArgs(new Object[] { List.of(), Map.of() })).doesNotThrowAnyException();

    assertThatThrownBy(() -> procedure.validateArgs(new Object[] {}))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("expects 1-2 arguments but got 0");
    assertThatThrownBy(() -> procedure.validateArgs(new Object[] { List.of(), Map.of(), Map.of() }))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("expects 1-2 arguments but got 3");
  }

  /**
   * Issue #7428: APOC's contract for the 'combine' strategy is "if the values are the same, keep one;
   * otherwise merge into a list". Two nodes that agree on a property must therefore leave the survivor
   * with the scalar it already had, not with a two-element list of duplicates.
   */
  @Test
  void combinePolicyCollapsesTwoEqualScalarValuesToTheScalar() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "Review").save();
    database.newVertex("Person").set("name", "B").set("tag", "Review").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo("Review");
  }

  /**
   * Issue #7428, verbatim reporter shape: the node list arrives from collect() rather than as a literal,
   * and the config map carries an extra key the procedure does not read.
   */
  @Test
  void combinePolicyCollapsesEqualValuesWhenTheNodeListComesFromCollect() {
    database.begin();
    database.newVertex("Person").set("name", "Review").save();
    database.newVertex("Person").set("name", "Review").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (s:Person {name:'Review'}) WITH collect(s) AS nodes "
            + "CALL apoc.refactor.mergeNodes(nodes, {properties:'combine', mergeRels:true}) YIELD node RETURN node.name AS name");
    final Object name = rs.next().getProperty("name");
    database.commit();

    assertThat(name).isEqualTo("Review");
  }

  /**
   * Three absorbed nodes that all agree: the collapse has to survive every iteration of the merge loop,
   * not just the first, so the survivor never grows a list at all.
   */
  @Test
  void combinePolicyCollapsesThreeEqualScalarValuesToTheScalar() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", "x").save();
    database.newVertex("Person").set("name", "C").set("tag", "x").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}), (c:Person {name:'C'}) "
            + "CALL apoc.refactor.mergeNodes([a,b,c], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo("x");
  }

  /**
   * The survivor already holds the list an earlier iteration accumulated, so the repeated value has to be
   * matched against that list - and the first-seen order is what survives.
   */
  @Test
  void combinePolicySkipsAValueTheAccumulatedListAlreadyHolds() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", "y").save();
    database.newVertex("Person").set("name", "C").set("tag", "x").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}), (c:Person {name:'C'}) "
            + "CALL apoc.refactor.mergeNodes([a,b,c], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x", "y"));
  }

  /** The survivor's property is a list the user stored, and the absorbed scalar is already one of its elements. */
  @Test
  void combinePolicySkipsAnAbsorbedScalarAlreadyInTheSurvivorList() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of("x", "y")).save();
    database.newVertex("Person").set("name", "B").set("tag", "x").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x", "y"));
  }

  /** The absorbed node's property is itself a list that overlaps the survivor's scalar. */
  @Test
  void combinePolicySkipsAbsorbedListElementsAlreadyPresent() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x", "z")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x", "z"));
  }

  /**
   * Issue #8155, the reported regression: #7428's "if the values are the same, keep one" is about MULTIPLICITY,
   * and this test used to pin it applying to the TYPE as well - two nodes agreeing on {@code tag: ['x']} left the
   * survivor holding the bare string {@code "x"}, and {@code save()} wrote that shape to disk, so {@code 'x' IN
   * p.tag}, {@code UNWIND p.tag} and {@code size(p.tag)} all stopped working on a property nothing had asked to
   * change. A contribution that arrived as a list now keeps the merged property a list.
   */
  @Test
  void combinePolicyKeepsEqualSingleElementListsAsAList() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of("x")).save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));

    // ...and that is the shape that was stored, not a projection artefact: read it back in a fresh query.
    final ResultSet readBack = database.query("opencypher", "MATCH (p:Person) RETURN p.tag AS tag");
    assertThat(readBack.next().<Object>getProperty("tag")).isEqualTo(List.of("x"));
  }

  /**
   * A property only the absorbed node carries never reaches the combine branch: it is copied across verbatim,
   * so a list stays the list it was and is not collapsed by the new de-duplication.
   */
  @Test
  void combinePolicyCopiesAPropertyOnlyTheAbsorbedNodeCarriesVerbatim() {
    database.begin();
    database.newVertex("Person").set("name", "A").save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));
  }

  /**
   * A property both nodes carry as null reaches the combine branch like any other: one distinct value, so the
   * survivor keeps the null rather than the two-element list of nulls the branch used to build. Pinned because
   * the de-duplication's membership test has to stay null-safe and the collapsed null has to survive save().
   */
  @Test
  void combinePolicyCollapsesAPropertyBothNodesCarryAsNull() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", null).save();
    database.newVertex("Person").set("name", "B").set("tag", null).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isNull();
  }

  /**
   * An empty list contributes no VALUE - the merge sees exactly one distinct value, {@code "x"} - but it is still
   * a list, and issue #8155 is that the shape of the surviving property is decided by the shapes that were
   * contributed, not by how many distinct values came out. So the survivor keeps a one-element list here, where
   * before #8155 it was handed the bare scalar.
   */
  @Test
  void combinePolicyKeepsAListWhenTheOnlyValueCameFromTheOtherSide() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of()).save();
    database.newVertex("Person").set("name", "B").set("tag", "x").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));
  }

  /**
   * Both sides empty leaves no distinct value at all, so the property stays the empty list it was - the collapse to
   * a scalar applies to exactly one distinct value, not to fewer.
   */
  @Test
  void combinePolicyLeavesTwoEmptyListsAsAnEmptyList() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of()).save();
    database.newVertex("Person").set("name", "B").set("tag", List.of()).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of());
  }

  /**
   * Issue #8099, follow-up to #7428: a property whose value is a Java array - the shape a vector embedding takes -
   * is not a {@code List}, so the de-duplication above never saw it; array {@code equals} is identity, so two
   * nodes carrying the "same" embedding as two distinct {@code float[]} instances used to produce a two-element
   * list of duplicates instead of collapsing like every other equal contribution does.
   */
  @Test
  void combinePolicyCollapsesEqualFloatArraysToTheArray() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("vec", new float[] { 1f, 2f }).save();
    database.newVertex("Person").set("name", "B").set("vec", new float[] { 1f, 2f }).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.vec AS vec");
    final Object vec = rs.next().getProperty("vec");
    database.commit();

    assertThat(vec).isInstanceOf(float[].class);
    assertThat((float[]) vec).containsExactly(1f, 2f);
  }

  /**
   * Two genuinely different arrays are kept as two separate entries, each the single array it was - not
   * flattened element-by-element the way a {@code List} property is, since concatenating two embeddings would
   * not be a merge a caller could make sense of.
   */
  @Test
  void combinePolicyKeepsDistinctFloatArraysAsSeparateListElements() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("vec", new float[] { 1f, 2f }).save();
    database.newVertex("Person").set("name", "B").set("vec", new float[] { 3f, 4f }).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.vec AS vec");
    final Object vec = rs.next().getProperty("vec");
    database.commit();

    assertThat(vec).isInstanceOf(List.class);
    final List<?> combined = (List<?>) vec;
    assertThat(combined).hasSize(2);
    assertThat((float[]) combined.get(0)).containsExactly(1f, 2f);
    assertThat((float[]) combined.get(1)).containsExactly(3f, 4f);
  }

  /** Same content-equality collapse, on a different element type, to pin that the fix is not float[]-specific. */
  @Test
  void combinePolicyCollapsesEqualIntArraysToTheArray() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("vec", new int[] { 1, 2, 3 }).save();
    database.newVertex("Person").set("name", "B").set("vec", new int[] { 1, 2, 3 }).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.vec AS vec");
    final Object vec = rs.next().getProperty("vec");
    database.commit();

    assertThat(vec).isInstanceOf(int[].class);
    assertThat((int[]) vec).containsExactly(1, 2, 3);
  }

  /**
   * Deliberate consequence flagged in code review, pinned here so it is a decision and not a surprise: a
   * pre-existing duplicate WITHIN one node's own list-valued property is also collapsed, because the survivor's
   * list is flattened into the same accumulator that de-duplicates cross-node contributions - there is no
   * "already deduplicated" flag to tell an original duplicate apart from one the merge itself would have created.
   * This matches upstream APOC's "distinct union of contributed values" semantics for 'combine'.
   */
  @Test
  void combinePolicyCollapsesADuplicateThatWasAlreadyInOneNodesOwnList() {
    // B must also carry 'tag', or mergeProperties never visits the property at all - it iterates the ABSORBED
    // node's property names, so a property only the survivor has is left untouched, not run through combine.
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of("x", "x", "y")).save();
    database.newVertex("Person").set("name", "B").set("tag", "x").save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x", "y"));
  }

  /**
   * Issue #8155, the de-duplicating shape: the union of {@code ['x','x']} and {@code ['x']} is one element, but
   * both contributions were lists, so the survivor stays a list. Before the fix it became the string {@code "x"}.
   */
  @Test
  void combinePolicyKeepsAListWhenDeduplicationCollapsesTheUnionToOneElement() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of("x", "x")).save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));
  }

  /**
   * Issue #8155 across the merge loop: the survivor's value on the second and third iterations is whatever the
   * previous one wrote, so the list has to survive every iteration and not only the first.
   */
  @Test
  void combinePolicyKeepsThreeEqualSingleElementListsAsAList() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", List.of("x")).save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x")).save();
    database.newVertex("Person").set("name", "C").set("tag", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}), (c:Person {name:'C'}) "
            + "CALL apoc.refactor.mergeNodes([a,b,c], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));
  }

  /**
   * Issue #8155 with only the ABSORBED node carrying the list: the survivor's scalar equals the list's sole
   * element, so the union is one value, yet a list was contributed and the merged property is a list.
   */
  @Test
  void combinePolicyKeepsAListContributedOnlyByTheAbsorbedNode() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").save();
    database.newVertex("Person").set("name", "B").set("tag", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag");
    final Object tag = rs.next().getProperty("tag");
    database.commit();

    assertThat(tag).isEqualTo(List.of("x"));
  }

  /**
   * Issue #8155 on a SCHEMA-TYPED list: the property is declared {@code LIST}, which is the case where writing the
   * collapsed scalar back puts a value of the wrong type into a typed slot rather than merely surprising a reader.
   */
  @Test
  void combinePolicyKeepsASchemaDeclaredListPropertyAList() {
    database.getSchema().getType("Person").createProperty("tags", Type.LIST);

    database.begin();
    database.newVertex("Person").set("name", "A").set("tags", List.of("x")).save();
    database.newVertex("Person").set("name", "B").set("tags", List.of("x")).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tags AS tags");
    final Object tags = rs.next().getProperty("tags");
    database.commit();

    assertThat(tags).isInstanceOf(List.class);
    assertThat(tags).isEqualTo(List.of("x"));
  }

  /**
   * Issue #8155 must not take #7428 back with it: two equal SCALARS still collapse to the scalar, because neither
   * contribution was a list. Pinned next to the list cases so the boundary between them is explicit.
   */
  @Test
  void combinePolicyStillCollapsesTwoEqualScalarsWhenNoListWasContributed() {
    database.begin();
    database.newVertex("Person").set("name", "A").set("tag", "x").set("n", 5L).save();
    database.newVertex("Person").set("name", "B").set("tag", "x").set("n", 5L).save();
    database.commit();

    database.begin();
    final ResultSet rs = database.command("opencypher",
        "MATCH (a:Person {name:'A'}), (b:Person {name:'B'}) "
            + "CALL apoc.refactor.mergeNodes([a,b], {properties: 'combine'}) YIELD node RETURN node.tag AS tag, node.n AS n");
    final Result row = rs.next();
    final Object tag = row.getProperty("tag");
    final Object n = row.getProperty("n");
    database.commit();

    assertThat(tag).isEqualTo("x");
    assertThat(n).isEqualTo(5L);
  }

  // apoc.refactor.mergeNodes(nodes, {mergeRels: true}) collapses the relationships that are the same after the merge (same type,
  // same direction, same node at the other end) into one, as APOC does. neo4j-graphrag's SinglePropertyExactMatchResolver relies on
  // it: two entities extracted from the same chunk must leave the merged entity with one FROM_CHUNK edge to that chunk. Every
  // expectation of these mergeRels tests was read from a live Neo4j 5.26.33 with APOC.
  // Regression: #13720
  @Test
  void parallelRelationshipsOfTwoMergedNodesBecomeOneWithTheProperties() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C {id:'c'}), (a1)-[:FROM_CHUNK {w1:1}]->(c), (a2)-[:FROM_CHUNK {w2:2}]->(c), "
        + "(c)-[:BACK {b1:1}]->(a1), (c)-[:BACK {b2:2}]->(a2)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:BACK]-(:C)")).isEqualTo(1L);
    final Result from = database.query("opencypher", "MATCH (:P)-[r:FROM_CHUNK]->(:C) RETURN r.w1 AS w1, r.w2 AS w2").next();
    assertThat(num(from, "w1")).isEqualTo(1L);
    assertThat(num(from, "w2")).isEqualTo(2L);
    final Result back = database.query("opencypher", "MATCH (:P)<-[r:BACK]-(:C) RETURN r.b1 AS b1, r.b2 AS b2").next();
    assertThat(num(back, "b1")).isEqualTo(1L);
    assertThat(num(back, "b2")).isEqualTo(2L);
  }

  // Regression: #13720
  @Test
  void relationshipsWithoutPropertiesCollapseToo() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:LINK]->(c), (a2)-[:LINK]->(c), (a2)-[:LINK]->(c)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:LINK]->(:C)")).isEqualTo(1L);
  }

  // Regression: #13720
  @Test
  void withoutMergeRelsEveryRelationshipIsKept() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:FROM_CHUNK {w:1}]->(c), (a2)-[:FROM_CHUNK {w:2}]->(c)");
    merge("{properties:'discard'}");
    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(2L);

    run("MATCH (n) DETACH DELETE n");
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:FROM_CHUNK {w:1}]->(c), (a2)-[:FROM_CHUNK {w:2}]->(c)");
    merge("{properties:'discard', mergeRels:false}");
    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(2L);
  }

  // Regression: #13720
  @Test
  void parallelRelationshipsAlreadyOnTheSurvivorCollapse() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R {p:1}]->(c), (a)-[:R {q:2}]->(c)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
    final Result r = database.query("opencypher", "MATCH (:P)-[r:R]->(:C) RETURN r.p AS p, r.q AS q").next();
    assertThat(num(r, "p")).isEqualTo(1L);
    assertThat(num(r, "q")).isEqualTo(2L);
  }

  // Regression: #13720
  @Test
  void differentTypesAndOppositeDirectionsStayApart() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:Q]->(c), (c)-[:R]->(b)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)-[r:Q]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:R]-(:C)")).isEqualTo(1L);
  }

  // Regression: #13720
  @Test
  void onlyRelationshipsToTheSameNodeCollapse() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (e:P {k:'e'}), (c:C {id:1}), (d:C {id:2}), (a)-[:R {p:1}]->(c), (b)-[:R {q:2}]->(c), "
        + "(e)-[:R {r:3}]->(d), (e)-[:R {s:4}]->(c)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C {id:1})")).isEqualTo(1L);
    assertThat(count("MATCH (:P)-[r:R]->(:C {id:2})")).isEqualTo(1L);
    final Result r = database.query("opencypher", "MATCH (:P)-[r:R]->(:C {id:1}) RETURN r.p AS p, r.q AS q, r.s AS s").next();
    assertThat(num(r, "p")).isEqualTo(1L);
    assertThat(num(r, "q")).isEqualTo(2L);
    assertThat(num(r, "s")).isEqualTo(4L);
  }

  // Regression: #13720
  @Test
  void relationshipsBetweenTheMergedNodesBecomeOneSelfRelationship() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:L {p:1}]->(b), (b)-[:L {q:2}]->(a), (a)-[:L {r:3}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(1L);
  }

  // Regression: #13720
  @Test
  void theSurvivorsOwnLoopStaysAndTheLoopOfAnAbsorbedNodeMergesWithTheRest() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:L {p:1}]->(a), (a)-[:L {q:2}]->(b)");
    merge("{properties:'discard', mergeRels:true}");
    // the survivor's loop is not merged with the loop the merge creates
    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(2L);

    run("MATCH (n:P) DETACH DELETE n");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (b)-[:L {p:1}]->(b), (a)-[:L {q:2}]->(b)");
    merge("{properties:'discard', mergeRels:true}");
    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(1L);
  }

  // Regression: #13720
  @Test
  void loopsCreatedAcrossThreeMergedNodesBecomeOneAndTheSurvivorsLoopStays() {
    // b->c becomes a loop only once c is absorbed too, after its first rewiring onto a
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:P {k:'c'}), (a)-[:L {own:1}]->(a), (b)-[:L {p:1}]->(c), (c)-[:L {q:2}]->(a), "
        + "(b)-[:L {r:3}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(2L);
    assertThat(count("MATCH (:P)-[r:L]->(:P) WHERE r.own = 1")).isEqualTo(1L);
    final Result merged = database.query("opencypher", "MATCH (:P)-[r:L]->(:P) WHERE r.own IS NULL RETURN r.p AS p, r.q AS q, r.r AS r")
        .next();
    assertThat(num(merged, "p")).isEqualTo(1L);
    assertThat(num(merged, "q")).isEqualTo(2L);
    assertThat(num(merged, "r")).isEqualTo(3L);
  }

  // Regression: #13720
  @Test
  void mergeRelsIsReadAsApocReadsABooleanOption() {
    for (final String value : List.of("'true'", "'TRUE'", "1")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");
      merge("{mergeRels:" + value + "}");
      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(value).isEqualTo(1L);
    }
    for (final String value : List.of("'false'", "0", "null")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");
      merge("{mergeRels:" + value + "}");
      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(value).isEqualTo(2L);
    }
  }

  // Regression: #13720
  /** A unidirectional type keeps no incoming list: the survivor's incoming relationships of it come from the lookup only. */
  @Test
  void unidirectionalRelationshipsCollapseInBothDirections() {
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:U {p:1}]->(c), (b)-[:U {q:2}]->(c), (c)-[:U {x:1}]->(a), "
        + "(c)-[:U {y:2}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:U]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:U]-(:C)")).isEqualTo(1L);
    final Result in = database.query("opencypher", "MATCH (:P)<-[r:U]-(:C) RETURN r.x AS x, r.y AS y").next();
    assertThat(num(in, "x")).isEqualTo(1L);
    assertThat(num(in, "y")).isEqualTo(2L);
  }

  // Regression: #13720
  /** A lightweight relationship has no record: the parallel ones on the survivor collapse by deleting all but one. */
  @Test
  void parallelLightweightRelationshipsOfTheSurvivorCollapse() {
    database.command("sql", "CREATE EDGE TYPE LW LIGHTWEIGHT");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (d:C), (a)-[:LW]->(c), (a)-[:LW]->(c), (a)-[:LW]->(c), (a)-[:LW]->(d)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(2L);
    assertThat(database.query("opencypher", "MATCH (c:C)<-[:LW]-(:P) RETURN count(DISTINCT c) AS c").next().<Long>getProperty("c"))
        .isEqualTo(2L);
  }

  // Regression: #13720
  @Test
  void thePropertiesPolicyResolvesConflictingRelationshipValues() {
    for (final String policy : List.of("discard", "overwrite", "combine")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R {w:1}]->(c), (b)-[:R {w:2}]->(c)");

      merge("{properties:'" + policy + "', mergeRels:true}");

      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(policy).isEqualTo(1L);
      final Object w = database.query("opencypher", "MATCH (:P)-[r:R]->(:C) RETURN r.w AS w").next().getProperty("w");
      switch (policy) {
      // which of two conflicting values APOC keeps is not defined (it follows Neo4j's relationship order): one of the two
      case "discard", "overwrite" -> assertThat(((Number) w).longValue()).as(policy).isIn(1L, 2L);
      default -> assertThat(((List<?>) w).stream().map(Number.class::cast).map(Number::longValue).toList()).as(policy)
          .containsExactlyInAnyOrder(1L, 2L);
      }
    }
  }

  // Regression: #13720
  /** neo4j-graphrag's SinglePropertyExactMatchResolver: the merged entity keeps one edge to the chunk, and the others it had. */
  @Test
  void entityResolverShape() {
    run("CREATE (d:Document {id:'0', path:'path'}), (c:Chunk {id:'0:0'}), (c)-[:FROM_DOCUMENT]->(d), "
        + "(alice1:__Entity__:P {k:'0:0:1', name:'Alice'}), (alice2:__Entity__:P {k:'0:0:2', name:'Alice'}), "
        + "(sweden:__Entity__:Country {id:'0:0:3', name:'Sweden'}), (alice1)-[:LIVES_IN]->(sweden), "
        + "(alice1)-[:FROM_CHUNK]->(c), (alice2)-[:FROM_CHUNK]->(c), (sweden)-[:FROM_CHUNK]->(c)");

    final List<Result> rows = run("MATCH (n:__Entity__) WITH n.name AS name, n UNWIND labels(n) AS lab WITH name, lab, n "
        + "WHERE NOT lab IN ['__Entity__'] WITH name, lab, collect(n) AS entities "
        + "CALL apoc.refactor.mergeNodes(entities, {properties:'discard', mergeRels:true}) YIELD node RETURN count(node) AS c");
    assertThat(rows).hasSize(1);
    assertThat(num(rows.getFirst(), "c")).isEqualTo(2L);

    assertThat(count("MATCH (:P {name:'Alice'})-[r:FROM_CHUNK]->(:Chunk)")).isEqualTo(1L);
    assertThat(count("MATCH (:P {name:'Alice'})-[r:LIVES_IN]->(:Country {name:'Sweden'})")).isEqualTo(1L);
    assertThat(count("MATCH (:Country {name:'Sweden'})-[r:FROM_CHUNK]->(:Chunk)")).isEqualTo(1L);
    assertThat(database.query("opencypher", "MATCH (n:__Entity__) RETURN count(n) AS c").next().<Long>getProperty("c")).isEqualTo(2L);
  }

  /**
   * Issue #13783: {@code apoc.refactor.mergeNodes} refused to merge a node that carried an edge of a LIGHTWEIGHT type ("Lightweight
   * edges cannot be modified") and rolled the whole merge back. A lightweight edge has no record to re-point, so it is rewired by
   * replacing it with one between the new endpoints, as Neo4j moves the relationship onto the survivor.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class LightweightEdges {
    @BeforeEach
    void createLightweightType() {
      database.command("sql", "CREATE EDGE TYPE LW LIGHTWEIGHT");
    }

    private long countRows(final String match) {
      // the matched rows themselves, not a count(*) a fused operator could answer from the adjacency
      return database.query("opencypher", match + " RETURN 1 AS one").stream().count();
    }

    private List<String> keys(final String match) {
      return database.query("opencypher", match + " RETURN x.k AS k ORDER BY k").stream().map(r -> r.<String>getProperty("k")).toList();
    }

    private void assertNoAbsorbedNodeLeft() {
      assertThat(keys("MATCH (x:P)")).containsExactly("a");
      // no adjacency entry is left pointing at a deleted node or edge
      try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
        final Result check = rs.next();
        assertThat(check.<Number>getProperty("totalErrors").longValue()).as("CHECK DATABASE: %s", check.toJSON()).isZero();
      }
    }

    // Regression: #13783
    @Test
    void outgoingLightweightEdgeOfTheAbsorbedNodeMovesToTheSurvivor() {
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (b)-[:LW]->(c)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      // read from both ends: the survivor's outgoing list and the far node's incoming list agree
      assertThat(keys("MATCH (x:P)-[:LW]->(:C)")).containsExactly("a");
      assertThat(keys("MATCH (:C)<-[:LW]-(x)")).containsExactly("a");
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    void incomingLightweightEdgeOfTheAbsorbedNodeMovesToTheSurvivor() {
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (c)-[:LW]->(b)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      assertThat(keys("MATCH (:C)-[:LW]->(x)")).containsExactly("a");
      assertThat(keys("MATCH (x:P)<-[:LW]-(:C)")).containsExactly("a");
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    void unidirectionalLightweightEdgesMoveBothWays() {
      database.command("sql", "CREATE EDGE TYPE LU UNIDIRECTIONAL LIGHTWEIGHT");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C {id:1}), (d:C {id:2}), (b)-[:LU]->(c), (d)-[:LU]->(b)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      assertThat(keys("MATCH (x:P)-[:LU]->(:C {id:1})")).containsExactly("a");
      assertThat(keys("MATCH (:C {id:2})-[:LU]->(x)")).containsExactly("a");
      assertThat(keys("MATCH (x:P)<-[:LU]-(:C)")).containsExactly("a");
      assertThat(countRows("MATCH ()-[r:LU]->()")).isEqualTo(2L);
    }

    // Regression: #13783
    @Test
    void twinLightweightEdgesAreAllKeptWithoutMergeRels() {
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LW]->(c), (b)-[:LW]->(c), (b)-[:LW]->(c)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(3L);
      assertThat(countRows("MATCH (:C)<-[r:LW]-(:P)")).isEqualTo(3L);
    }

    // Regression: #13783
    @Test
    void parallelLightweightEdgesCollapseWithMergeRels() {
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LW]->(c), (b)-[:LW]->(c), (b)-[:LW]->(c), (c)-[:LW]->(b)");

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(1L);
      assertThat(countRows("MATCH (:C)<-[r:LW]-(:P)")).isEqualTo(1L);
      assertThat(countRows("MATCH (:C)-[r:LW]->(:P)")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    void lightweightEdgeBetweenMergedNodesBecomesALoop() {
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH (x:P)-[r:LW]->(y:P) WHERE x = y")).isEqualTo(3L);
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(3L);
    }

    // Regression: #13783
    @Test
    void createdLightweightLoopsBecomeOneWithMergeRelsAndTheSurvivorsOwnLoopStays() {
      // as theSurvivorsOwnLoopStaysAndTheLoopOfAnAbsorbedNodeMergesWithTheRest of #13720 for record-backed edges: the loop the
      // survivor had is not merged with the loops the merge creates, and those become one
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(a), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(2L);

      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

      merge("{properties:'discard', mergeRels:true}");

      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    void loopsCreatedAcrossThreeMergedNodesBecomeOne() {
      // b->c becomes a loop only once c is absorbed too, after b's edges were rewired onto a
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:P {k:'c'}), (a)-[:LW]->(a), (b)-[:LW]->(c), (c)-[:LW]->(a), (b)-[:LW]->(b)");

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(2L);
    }

    // Regression: #13783
    @Test
    void threeNodesWithMixedEdgesAndPropertiesMergeIntoOne() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a', x:1}), (b:P {k:'b', y:2}), (c:P {k:'c', z:3}), (d:C {id:1}), (e:C {id:2}), "
          + "(a)-[:LW]->(d), (b)-[:LW]->(d), (b)-[:R {w:1}]->(e), (e)-[:LW]->(c), (c)-[:R {w:2}]->(d)");

      merge("{properties:'discard'}");

      assertNoAbsorbedNodeLeft();
      final Result survivor = database.query("opencypher", "MATCH (x:P) RETURN x.x AS x, x.y AS y, x.z AS z").next();
      assertThat(survivor.<Number>getProperty("x").longValue()).isEqualTo(1L);
      assertThat(survivor.<Number>getProperty("y").longValue()).isEqualTo(2L);
      assertThat(survivor.<Number>getProperty("z").longValue()).isEqualTo(3L);
      assertThat(countRows("MATCH (:P)-[r:LW]->(:C {id:1})")).isEqualTo(2L);
      assertThat(countRows("MATCH (:C {id:2})-[r:LW]->(:P)")).isEqualTo(1L);
      assertThat(countRows("MATCH (:P)-[r:R]->(:C)")).isEqualTo(2L);
      assertThat(countRows("MATCH ()-[r]->()")).isEqualTo(5L);
    }

    // Regression: #13783
    @Test
    void aUniqueLightweightTypeCollapsesWithMergeRelsAndStillRefusesTheDuplicateWithout() {
      database.command("sql", "CREATE EDGE TYPE LU LIGHTWEIGHT UNIQUE");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LU]->(c), (b)-[:LU]->(c), (c)-[:LU]->(b), (a)-[:LU]->(a), (b)-[:LU]->(b)");

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH (:P)-[r:LU]->(:C)")).isEqualTo(1L);
      assertThat(countRows("MATCH (:C)-[r:LU]->(:P)")).isEqualTo(1L);
      assertThat(countRows("MATCH (x:P)-[r:LU]->(y:P) WHERE x = y")).isEqualTo(1L);

      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LU]->(c), (b)-[:LU]->(c)");

      // without mergeRels the merge would hold the pair the type forbids, as a record-backed UNIQUE type refuses it too
      assertThatThrownBy(() -> merge("{properties:'discard'}")).hasStackTraceContaining(DuplicatedKeyException.class.getSimpleName());
      if (database.isTransactionActive())
        database.rollback();
      assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
      assertThat(countRows("MATCH (:P)-[r:LU]->(:C)")).isEqualTo(2L);
    }

    // Regression: #13783
    @Test
    void aVetoedDeleteOfALightweightEdgeRefusesTheMergeInsteadOfDoublingTheEdge() {
      final BeforeRecordDeleteListener veto = record -> !(record instanceof Edge edge) || !"LW".equals(edge.getTypeName());
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (b)-[:LW]->(c)");

      database.getEvents().registerListener(veto);
      try {
        assertThatThrownBy(() -> merge("{properties:'discard'}")).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
        if (database.isTransactionActive())
          database.rollback();
      } finally {
        database.getEvents().unregisterListener(veto);
      }

      // rolled back: nothing merged, the edge is where it was and is there once
      assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
      assertThat(keys("MATCH (x:P)-[:LW]->(:C)")).containsExactly("b");
      assertThat(countRows("MATCH ()-[r:LW]->()")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    @SuppressWarnings("deprecation")
    void aLightweightEdgeOfARegularTypeStaysLightweight() {
      // Vertex.newLightEdge still creates a lightweight edge of a type that does not declare LIGHTWEIGHT
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C)");
      database.transaction(() -> {
        final Vertex b = database.query("opencypher", "MATCH (x:P {k:'b'}) RETURN x").next().<Vertex>getProperty("x");
        final Vertex c = database.query("opencypher", "MATCH (x:C) RETURN x").next().<Vertex>getProperty("x");
        b.newLightEdge("R", c);
        b.newLightEdge("R", b);
        b.newLightEdge("R", b);
      });

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(countRows("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
      // the two loops of the absorbed node are the loops the merge created: they become one
      assertThat(countRows("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(1L);
      // still lightweight: no record was created for any of them
      assertThat(database.countType("R", true)).isZero();
    }

    private Vertex vertex(final String k) {
      return database.query("opencypher", "MATCH (x:P {k:'" + k + "'}) RETURN x").next().<Vertex>getProperty("x");
    }

    // Regression: #13783
    @Test
    @SuppressWarnings("deprecation")
    void aRecordBackedAndALightweightLoopBecomeOneWhenTheLoopsOfTheSurvivorAreNotPreserved() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:R {w:1}]->(a)");
      database.transaction(() -> vertex("b").newLightEdge("R", vertex("a")));

      merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false}");

      assertNoAbsorbedNodeLeft();
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).as("one loop of the type, whichever way each was stored").isEqualTo(1L);
      assertThat(count("MATCH (x:P)-[r:R {w:1}]->(y:P) WHERE x = y")).as("the record-backed one stays, with its properties").isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    @SuppressWarnings("deprecation")
    void theLightweightLoopsOfTheSurvivorAreDroppedWhenNeitherOptionKeepsThem() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
      database.transaction(() -> {
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("a").newLightEdge("R", vertex("a"));
      });

      merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false, produceSelfRel:false}");

      assertNoAbsorbedNodeLeft();
      // Neo4j 5.26 with APOC 5.26.33 leaves no loop: produceSelfRel false drops every loop preserveExistingSelfRels does not keep
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isZero();
    }

    // Regression: #13783
    @Test
    @SuppressWarnings("deprecation")
    void aLoopTheMergeCreatedAndTheLightweightLoopsTheSurvivorHadAreDroppedWhenNeitherOptionKeepsThem() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
      database.transaction(() -> {
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("b").newLightEdge("R", vertex("a"));
      });

      merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false, produceSelfRel:false}");

      assertNoAbsorbedNodeLeft();
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isZero();
    }

    // Regression: #14664
    @Test
    @SuppressWarnings("deprecation")
    void aRecordBackedLoopTheMergeCreatedIsDroppedAndTheLightweightLoopsOfTheSurvivorStay() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:R {w:1}]->(b)");
      database.transaction(() -> {
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("a").newLightEdge("R", vertex("a"));
      });

      // produceSelfRel false with the loops of the survivor preserved (the default): only the loop the merge made goes
      merge("{properties:'discard', mergeRels:true, produceSelfRel:false}");

      assertNoAbsorbedNodeLeft();
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(2L);
      assertThat(count("MATCH (x:P)-[r:R {w:1}]->(y:P) WHERE x = y")).isZero();
    }

    // Regression: #14664
    @Test
    @SuppressWarnings("deprecation")
    void aRecordBackedAndTheLightweightLoopsTheMergeCreatedBecomeOne() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:R {w:1}]->(b)");
      database.transaction(() -> {
        vertex("b").newLightEdge("R", vertex("a"));
        vertex("b").newLightEdge("R", vertex("a"));
      });

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).as("one loop, whichever way each was stored").isEqualTo(1L);
      assertThat(count("MATCH (x:P)-[r:R {w:1}]->(y:P) WHERE x = y")).as("the record-backed one stays, with its properties").isEqualTo(1L);
    }

    // Regression: #14664
    @Test
    @SuppressWarnings("deprecation")
    void aRecordBackedLoopTheMergeCreatedTakesTheOnlyLightweightOneAndLeavesTheLoopOfTheSurvivor() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:R {w:1}]->(b)");
      database.transaction(() -> {
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("b").newLightEdge("R", vertex("a"));
      });

      merge("{properties:'discard', mergeRels:true}");

      assertNoAbsorbedNodeLeft();
      // the lightweight loop the survivor had, and the one the two created loops became
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(2L);
      assertThat(count("MATCH (x:P)-[r:R {w:1}]->(y:P) WHERE x = y")).isEqualTo(1L);
    }

    // Regression: #14664
    @Test
    @SuppressWarnings("deprecation")
    void theLightweightLoopOfAnAbsorbedNodeIsNotCarriedOverWithoutMergeRels() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
      database.transaction(() -> {
        vertex("b").newLightEdge("R", vertex("b"));
        vertex("b").newLightEdge("R", vertex("b"));
        vertex("a").newLightEdge("R", vertex("b"));
      });

      merge("{properties:'discard', produceSelfRel:false}");

      assertNoAbsorbedNodeLeft();
      // the two loops of the absorbed node are gone, the relationship between the two merged nodes is a loop of the survivor
      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(1L);
    }

    // Regression: #13783
    @Test
    @SuppressWarnings("deprecation")
    void theLightweightLoopsOfTheSurvivorStayWhenTheyArePreserved() {
      database.command("sql", "CREATE EDGE TYPE R");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
      database.transaction(() -> {
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("a").newLightEdge("R", vertex("a"));
        vertex("b").newLightEdge("R", vertex("a"));
      });

      merge("{properties:'discard', mergeRels:true, produceSelfRel:false}");

      assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(2L);
    }

    // Regression: #13783
    @Test
    void aVetoedDeleteOfAParallelRelationshipRefusesTheMerge() {
      database.command("sql", "CREATE EDGE TYPE R");
      final BeforeRecordDeleteListener veto = record -> !(record instanceof Edge edge) || !"R".equals(edge.getTypeName());
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");

      database.getEvents().registerListener(veto);
      try {
        assertThatThrownBy(() -> merge("{properties:'discard', mergeRels:true}")).hasStackTraceContaining(
            RecordVetoedException.class.getSimpleName());
        if (database.isTransactionActive())
          database.rollback();
      } finally {
        database.getEvents().unregisterListener(veto);
      }

      assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
      assertThat(countRows("MATCH (:P)-[r:R]->(:C)")).isEqualTo(2L);
    }

    // Regression: #13783
    @Test
    void theReproducerOfTheIssue() {
      run("CREATE (a:P {k:1}), (b:P {k:2}), (c:C), (b)-[:LW]->(c)");

      merge("{properties:'discard'}");

      assertThat(countRows("MATCH (:P {k:1})-[r:LW]->(:C)")).isEqualTo(1L);
      assertThat(countRows("MATCH (x:P)")).isEqualTo(1L);
    }
  }

  private List<Result> run(final String cypher) {
    database.begin();
    final List<Result> rows = database.command("opencypher", cypher).stream().toList();
    database.commit();
    return rows;
  }

  private void merge(final String config) {
    run("MATCH (n:P) WITH n ORDER BY n.k WITH collect(n) AS ns CALL apoc.refactor.mergeNodes(ns, " + config + ") YIELD node RETURN node");
  }

  private long count(final String match) {
    return database.query("opencypher", match + " RETURN count(r) AS c").next().<Long>getProperty("c");
  }

  private static long num(final Result row, final String name) {
    return row.<Number>getProperty(name).longValue();
  }
}
