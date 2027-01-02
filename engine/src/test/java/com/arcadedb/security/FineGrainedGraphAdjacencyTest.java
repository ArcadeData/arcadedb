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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.EdgeEntryRIDIterator;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The adjacency lists answer from pointers stored inline, without reading a record: a user with a read rule must not learn through them
 * of the relationships and neighbours the rule hides (probes, counts, RID walks, pattern predicates), and an operation that rebuilds a
 * vertex or deletes it with everything it owns must not destroy the relationships the user cannot see.
 * <p>
 * Graph: {@code a -E-> b}, {@code a -E-> s} (s is hidden), {@code s -E-> b}, {@code b -E-> a}, lightweight {@code a -Light-> b} and
 * {@code a -Light-> s}; {@code d -E-> s} (d's only relationship leads to a hidden vertex); {@code x -K-> b} where the K edge is hidden
 * by a rule on its own property; {@code e -E-> f} (everything readable); {@code c} has no relationship.
 */
class FineGrainedGraphAdjacencyTest {
  private static final String   PATH        = "target/databases/FineGrainedGraphAdjacencyTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;
  private static final String   DENY_HIDDEN =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"hid\",\"operator\":\"=\",\"value\":true}}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridA, ridB, ridS, ridC, ridD, ridX, ridE, ridF;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final VertexType post = database.getSchema().createVertexType("Post");
    post.createProperty("name", Type.STRING);
    post.createProperty("secret", Type.BOOLEAN);
    database.getSchema().createEdgeType("E");
    database.getSchema().buildEdgeType().withName("Light").withLightweight(true).create();
    database.getSchema().createEdgeType("K").createProperty("hid", Type.BOOLEAN);

    database.transaction(() -> {
      final MutableVertex a = post("a", false);
      final MutableVertex b = post("b", false);
      final MutableVertex s = post("s", true);
      final MutableVertex c = post("c", false);
      final MutableVertex d = post("d", false);
      final MutableVertex x = post("x", false);
      final MutableVertex e = post("e", false);
      final MutableVertex f = post("f", false);
      a.newEdge("E", b);
      a.newEdge("E", s);
      s.newEdge("E", b);
      b.newEdge("E", a);
      a.newEdge("Light", b);
      a.newEdge("Light", s);
      d.newEdge("E", s);
      x.newEdge("K", b, "hid", true);
      e.newEdge("E", f);
      ridA = a.getIdentity();
      ridB = b.getIdentity();
      ridS = s.getIdentity();
      ridC = c.getIdentity();
      ridD = d.getIdentity();
      ridX = x.getIdentity();
      ridE = e.getIdentity();
      ridF = f.getIdentity();
    });
  }

  private MutableVertex post(final String name, final boolean secret) {
    return database.newVertex("Post").set("name", name).set("secret", secret).save();
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private void restrict() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).type("K", ALL, DENY_HIDDEN).bind();
  }

  private void unrestrict() {
    PolicyTestUser.unbind(database);
  }

  private Vertex vertex(final RID rid) {
    return database.lookupByRID(rid, true).asVertex();
  }

  private long cypher(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long sql(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private List<RID> ridsOf(final Iterable<RID> rids) {
    final List<RID> list = new ArrayList<>();
    for (final RID rid : rids)
      list.add(rid);
    return list;
  }

  @Test
  void isConnectedToDoesNotRevealAHiddenNeighbourOrEdge() {
    final Vertex a = vertex(ridA);
    final Vertex x = vertex(ridX);
    final Vertex d = vertex(ridD);
    assertThat(a.isConnectedTo(ridS)).isTrue();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT)).isTrue();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT, "E")).isTrue();
    assertThat(x.isConnectedTo(ridB, Vertex.DIRECTION.OUT, "K")).isTrue();
    assertThat(d.isConnectedTo(ridS)).isTrue();

    restrict();
    assertThat(a.isConnectedTo(ridS)).isFalse();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT)).isFalse();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.IN)).isFalse();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT, "E")).isFalse();
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT, "Light")).isFalse();
    assertThat(d.isConnectedTo(ridS)).isFalse();
    // THE EDGE IS HIDDEN BY ITS OWN RULE, BOTH ENDPOINTS ARE READABLE
    assertThat(x.isConnectedTo(ridB)).isFalse();
    assertThat(x.isConnectedTo(ridB, Vertex.DIRECTION.OUT, "K")).isFalse();
    assertThat(vertex(ridB).isConnectedTo(ridA, Vertex.DIRECTION.OUT, "E")).isTrue();
    assertThat(a.isConnectedTo(ridB, Vertex.DIRECTION.OUT, "E")).isTrue();
    assertThat(a.isConnectedTo(ridB)).isTrue();
  }

  @Test
  void cypherPatternPredicatesDoNotRevealHiddenRelationships() {
    final String hiddenEdge = "MATCH (x:Post {name:'x'}), (b:Post {name:'b'}) WHERE (x)-[:K]->(b) RETURN count(x) AS c";
    final String visibleEdge = "MATCH (a:Post {name:'a'}), (b:Post {name:'b'}) WHERE (a)-[:E]->(b) RETURN count(a) AS c";
    final String hiddenEdgeInverse = "MATCH (x:Post {name:'x'}), (b:Post {name:'b'}) WHERE NOT (x)-[:K]->(b) RETURN count(x) AS c";
    assertThat(cypher(hiddenEdge)).isEqualTo(1);
    assertThat(cypher(hiddenEdgeInverse)).isZero();

    restrict();
    assertThat(cypher(hiddenEdge)).isZero();
    assertThat(cypher(hiddenEdgeInverse)).isEqualTo(1);
    assertThat(cypher(visibleEdge)).isEqualTo(1);
  }

  @Test
  void cypherExistsAndCountSubqueriesCoverOnlyReadableRelationships() {
    // d's only relationship leads to a hidden vertex, x's only one is a hidden edge; a has one readable and one hidden E
    final String existsD = "MATCH (d:Post {name:'d'}) RETURN count { (d)-[:E]->() } > 0 AS c";
    final String countA = "MATCH (a:Post {name:'a'}) RETURN count { (a)-[:E]->() } AS c";
    final String countLabelledA = "MATCH (a:Post {name:'a'}) RETURN count { (a)-[:E]->(:Post) } AS c";
    final String existsX = "MATCH (x:Post {name:'x'}) WHERE exists { (x)-[:K]->() } RETURN count(x) AS c";
    final String existsDWhere = "MATCH (d:Post {name:'d'}) WHERE exists { (d)-[:E]->() } RETURN count(d) AS c";
    final String degreeA = "MATCH (a:Post {name:'a'}) RETURN size([(a)-[:E]->() | 1]) AS c";

    assertThat(cypher(existsDWhere)).isEqualTo(1);
    assertThat(cypher(countA)).isEqualTo(2);
    assertThat(cypher(countLabelledA)).isEqualTo(2);
    assertThat(cypher(existsX)).isEqualTo(1);
    assertThat(cypher(degreeA)).isEqualTo(2);

    restrict();
    assertThat(cypher(existsDWhere)).isZero();
    assertThat(cypher(countA)).isEqualTo(1);
    assertThat(cypher(countLabelledA)).isEqualTo(1);
    assertThat(cypher(existsX)).isZero();
    assertThat(cypher(degreeA)).isEqualTo(1);
    try (final ResultSet rs = database.query("opencypher", existsD)) {
      assertThat((Boolean) rs.next().getProperty("c")).isFalse();
    }
  }

  @Test
  void variableLengthExpansionDoesNotFollowHiddenRelationships() {
    // d -E-> s -E-> b -E-> a: the first hop is hidden, so nothing behind it is reachable either
    final String reach = "MATCH (d:Post {name:'d'})-[:E*1..3]->(m) RETURN count(m) AS c";
    final String reachFromA = "MATCH (a:Post {name:'a'})-[:E*1..2]->(m) RETURN count(m) AS c";
    final String expand = "MATCH (d:Post {name:'d'}) CALL apoc.path.expand(d, 'E>', null, 1, 3) YIELD path RETURN count(path) AS c";
    final String expandA = "MATCH (a:Post {name:'a'}) CALL apoc.path.expand(a, 'E>', null, 1, 1) YIELD path RETURN count(path) AS c";
    assertThat(cypher(reach)).isEqualTo(3);
    assertThat(cypher(expand)).isEqualTo(3);
    assertThat(cypher(expandA)).isEqualTo(2);
    final long reachFromAUnrestricted = cypher(reachFromA);

    restrict();
    assertThat(cypher(reach)).isZero();
    assertThat(cypher(expand)).isZero();
    assertThat(cypher(expandA)).isEqualTo(1);
    // a -E-> b -E-> a is the only 2-hop walk through readable records
    assertThat(cypher(reachFromA)).isLessThan(reachFromAUnrestricted);
  }

  @Test
  void connectedVertexRidWalksSkipHiddenEntries() {
    final Vertex a = vertex(ridA);
    final Vertex d = vertex(ridD);
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.OUT))).contains(ridS, ridB);
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "E"))).containsExactlyInAnyOrder(ridB, ridS);

    restrict();
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.OUT))).doesNotContain(ridS).contains(ridB);
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "E"))).containsExactly(ridB);
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.BOTH, "E"))).doesNotContain(ridS);
    assertThat(ridsOf(d.getConnectedVertexRIDs(Vertex.DIRECTION.OUT))).isEmpty();
    assertThat(ridsOf(d.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "E"))).isEmpty();
    assertThat(ridsOf(vertex(ridX).getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "K"))).isEmpty();
    assertThat(ridsOf(vertex(ridX).getConnectedVertexRIDs(Vertex.DIRECTION.OUT))).isEmpty();
    // THE RIDS OF S ARE NOT HANDED OUT ON THE INCOMING SIDE OF B EITHER
    assertThat(ridsOf(vertex(ridB).getConnectedVertexRIDs(Vertex.DIRECTION.IN, "E"))).containsExactly(ridA);
  }

  @Test
  void connectedVertexEntriesSkipHiddenEntriesAndKeepTheEdgeOfTheEntry() {
    final VertexInternal a = (VertexInternal) vertex(ridA);
    restrict();
    for (final String[] types : new String[][] { {}, { "E" } }) {
      final EdgeEntryRIDIterator entries = ((DatabaseInternal) database).getGraphEngine().getConnectedVertexEntries(a, Vertex.DIRECTION.OUT, types);
      final List<RID> far = new ArrayList<>();
      while (entries.hasNext()) {
        far.add(entries.next());
        final RID edge = entries.getEdgeRID();
        if (edge.getPosition() >= 0)
          assertThat(database.lookupByRID(edge, false).asEdge().getIn()).isEqualTo(far.getLast());
      }
      assertThat(far).as("types=" + String.join(",", types)).doesNotContain(ridS);
      assertThat(far).contains(ridB);
    }
  }

  @Test
  void relationshipCountsCoverOnlyTheReadableOnes() {
    final Vertex a = vertex(ridA);
    final Vertex d = vertex(ridD);
    final Vertex x = vertex(ridX);
    assertThat(a.getEdges(Vertex.DIRECTION.OUT, "E").size()).isEqualTo(2);
    assertThat(a.getVertices(Vertex.DIRECTION.OUT, "E").size()).isEqualTo(2);
    assertThat(d.getEdges(Vertex.DIRECTION.OUT).size()).isEqualTo(1);
    assertThat(x.getEdges(Vertex.DIRECTION.OUT, "K").size()).isEqualTo(1);

    restrict();
    assertThat(a.getEdges(Vertex.DIRECTION.OUT, "E").size()).isEqualTo(1);
    assertThat(a.getEdges(Vertex.DIRECTION.IN, "E").size()).isEqualTo(1);
    assertThat(a.getEdges(Vertex.DIRECTION.BOTH, "E").size()).isEqualTo(2);
    assertThat(a.getVertices(Vertex.DIRECTION.OUT, "E").size()).isEqualTo(1);
    assertThat(a.getVertices(Vertex.DIRECTION.IN, "E").size()).isEqualTo(1);
    assertThat(a.getVertices(Vertex.DIRECTION.BOTH, "E").size()).isEqualTo(2);
    assertThat(a.getEdges().size()).isEqualTo(a.getEdges().toList().size());
    assertThat(a.getVertices().size()).isEqualTo(a.getVertices().toList().size());
    assertThat(d.getEdges(Vertex.DIRECTION.OUT).size()).isZero();
    assertThat(d.getEdges(Vertex.DIRECTION.BOTH).size()).isZero();
    assertThat(d.getVertices(Vertex.DIRECTION.OUT, "E").size()).isZero();
    assertThat(d.getVertices().size()).isZero();
    assertThat(x.getEdges(Vertex.DIRECTION.OUT, "K").size()).isZero();
    assertThat(x.getEdges().size()).isZero();
  }

  @Test
  void sqlDegreeFunctionsCoverOnlyTheReadableRelationships() {
    final String outA = "SELECT out('E').size() AS c FROM Post WHERE name = 'a'";
    final String bothEA = "SELECT bothE('E').size() AS c FROM Post WHERE name = 'a'";
    final String outED = "SELECT outE().size() AS c FROM Post WHERE name = 'd'";
    final String outX = "SELECT outE('K').size() AS c FROM Post WHERE name = 'x'";
    assertThat(sql(outA)).isEqualTo(2);
    assertThat(sql(bothEA)).isEqualTo(3);
    assertThat(sql(outED)).isEqualTo(1);
    assertThat(sql(outX)).isEqualTo(1);

    restrict();
    assertThat(sql(outA)).isEqualTo(1);
    assertThat(sql(bothEA)).isEqualTo(2);
    assertThat(sql(outED)).isZero();
    assertThat(sql(outX)).isZero();
  }

  @Test
  void setLabelIsRefusedWhenTheVertexHasRelationshipsTheUserCannotSee() {
    restrict();
    for (final String name : new String[] { "d", "x", "a" })
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:Post {name:'" + name + "'}) SET n:Extra").close())).as(name)
          .hasMessageContaining("may not read");

    unrestrict();
    // NOTHING WAS LOST
    assertThat(vertex(ridD).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(vertex(ridX).countEdges(Vertex.DIRECTION.OUT, "K")).isEqualTo(1);
    assertThat(vertex(ridA).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(2);
    assertThat(sql("SELECT count(*) AS c FROM Post WHERE name IN ['a','d','x']")).isEqualTo(3);
  }

  @Test
  void setLabelStillWorksWhenEveryRelationshipIsReadable() {
    restrict();
    database.transaction(() -> database.command("opencypher", "MATCH (n:Post {name:'e'}) SET n:Extra").close());
    database.transaction(() -> database.command("opencypher", "MATCH (n:Post {name:'c'}) SET n:Extra").close());

    unrestrict();
    assertThat(cypher("MATCH (n:Extra:Post {name:'e'})-[:E]->(f:Post {name:'f'}) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(cypher("MATCH (n:Extra:Post {name:'c'}) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void setLabelStillWorksForAnUnrestrictedUserOnAVertexWithRelationships() {
    database.transaction(() -> database.command("opencypher", "MATCH (n:Post {name:'d'}) SET n:Extra").close());
    assertThat(cypher("MATCH (n:Extra:Post {name:'d'})-[:E]->(s:Post {name:'s'}) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void moveVertexIsRefusedWhenTheVertexHasRelationshipsTheUserCannotSee() {
    database.getSchema().createVertexType("Archive");
    restrict();
    for (final String name : new String[] { "d", "x" })
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sql", "MOVE VERTEX (SELECT FROM Post WHERE name = '" + name + "') TO TYPE:Archive")))
          .as(name).hasMessageContaining("may not read");

    unrestrict();
    assertThat(vertex(ridD).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(vertex(ridX).countEdges(Vertex.DIRECTION.OUT, "K")).isEqualTo(1);
    assertThat(sql("SELECT count(*) AS c FROM Archive")).isZero();
  }

  @Test
  void moveVertexStillWorksWhenEveryRelationshipIsReadable() {
    database.getSchema().createVertexType("Archive");
    restrict();
    database.transaction(() -> database.command("sql", "MOVE VERTEX (SELECT FROM Post WHERE name = 'e') TO TYPE:Archive"));

    unrestrict();
    assertThat(sql("SELECT count(*) AS c FROM Archive")).isEqualTo(1);
    assertThat(cypher("MATCH (n:Archive {name:'e'})-[:E]->(f:Post {name:'f'}) RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void mergeNodesIsRefusedWhenTheAbsorbedNodeHasRelationshipsTheUserCannotSee() {
    restrict();
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "MATCH (c:Post {name:'c'}), (d:Post {name:'d'}) CALL apoc.refactor.mergeNodes([c, d]) YIELD node RETURN node").close()))
        .hasMessageContaining("may not read");

    unrestrict();
    assertThat(vertex(ridD).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(sql("SELECT count(*) AS c FROM Post WHERE name IN ['c','d']")).isEqualTo(2);
  }

  @Test
  void mergeNodesStillWorksWhenTheAbsorbedNodeIsFullyReadable() {
    restrict();
    // d survives (its hidden relationship stays on it), c has nothing to lose
    database.transaction(() -> database.command("opencypher",
        "MATCH (c:Post {name:'c'}), (d:Post {name:'d'}) CALL apoc.refactor.mergeNodes([d, c]) YIELD node RETURN node").close());
    database.transaction(() -> database.command("opencypher",
        "MATCH (e:Post {name:'e'}), (f:Post {name:'f'}) CALL apoc.refactor.mergeNodes([e, f]) YIELD node RETURN node").close());

    unrestrict();
    assertThat(vertex(ridD).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    // c AND f WERE ABSORBED: 8 - 2
    assertThat(sql("SELECT count(*) AS c FROM Post")).isEqualTo(6);
  }

  @Test
  void plainDeleteIsRefusedWhenTheOnlyRelationshipsAreHidden() {
    restrict();
    for (final String name : new String[] { "d", "x", "a" })
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:Post {name:'" + name + "'}) DELETE n").close())).as(name)
          .hasMessageContaining("still has relationships");

    unrestrict();
    assertThat(vertex(ridD).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(vertex(ridX).countEdges(Vertex.DIRECTION.OUT, "K")).isEqualTo(1);
    assertThat(sql("SELECT count(*) AS c FROM Post WHERE name IN ['a','d','x']")).isEqualTo(3);
  }

  @Test
  void plainDeleteStillWorksOnAnIsolatedVertexAndDetachDeleteStillDetaches() {
    restrict();
    database.transaction(() -> database.command("opencypher", "MATCH (n:Post {name:'c'}) DELETE n").close());
    database.transaction(() -> database.command("opencypher", "MATCH (n:Post {name:'e'}) DETACH DELETE n").close());

    unrestrict();
    assertThat(sql("SELECT count(*) AS c FROM Post WHERE name IN ['c','e']")).isZero();
    assertThat(vertex(ridF).countEdges(Vertex.DIRECTION.IN, "E")).isZero();
  }

  private static final String DENY_NOTE = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"note\"]}";

  /**
   * A unidirectional type U: {@code x -U-> c} hidden by its own property (c holds no trace of it), {@code e -U-> f} readable, so the type
   * has a visible edge and is not left out of the incoming scan.
   */
  private void addUnidirectionalEdges() {
    database.getSchema().buildEdgeType().withName("U").withBidirectional(false).create().createProperty("hid", Type.BOOLEAN);
    database.transaction(() -> {
      vertex(ridX).modify().newEdge("U", vertex(ridC), "hid", true);
      vertex(ridE).modify().newEdge("U", vertex(ridF), "hid", false);
    });
  }

  private void restrictWithUnidirectional() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).type("K", ALL, DENY_HIDDEN).type("U", ALL, DENY_HIDDEN).bind();
  }

  @Test
  void aHiddenIncomingUnidirectionalEdgeRefusesMoveRelabelAndMerge() {
    database.getSchema().createVertexType("Archive");
    addUnidirectionalEdges();
    final String[] operations = {
        "sql:MOVE VERTEX (SELECT FROM Post WHERE name = 'c') TO TYPE:Archive",
        "opencypher:MATCH (n:Post {name:'c'}) SET n:Extra",
        "opencypher:MATCH (d:Post {name:'d'}), (c:Post {name:'c'}) CALL apoc.refactor.mergeNodes([d, c]) YIELD node RETURN node" };

    for (final boolean primed : new boolean[] { false, true })
      for (final String operation : operations) {
        final String language = operation.substring(0, operation.indexOf(':'));
        final String command = operation.substring(operation.indexOf(':') + 1);
        final RID unrelated = primed ? createIsolatedPost() : null;

        restrictWithUnidirectional();
        assertThatThrownBy(() -> database.transaction(() -> {
          // deleting another vertex first fills the transaction's lookup of incoming unidirectional edges
          if (unrelated != null)
            vertex(unrelated).delete();
          database.command(language, command).close();
        })).as("%s (primed: %s)", command, primed).hasMessageContaining("may not read");

        unrestrict();
        assertThat(vertex(ridC).getString("name")).isEqualTo("c");
        assertThat(sql("SELECT count(*) AS c FROM U WHERE @out = " + ridX + " AND @in = " + ridC + " AND hid = true")).as(command)
            .isEqualTo(1);
        assertThat(sql("SELECT count(*) AS c FROM Archive")).isZero();
        assertThat(cypher("MATCH (n:Extra) RETURN count(n) AS c")).isZero();
      }
  }

  private RID createIsolatedPost() {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = post("z", false).getIdentity());
    return rid[0];
  }

  @Test
  void aMaskedPropertyOnACopiedEdgeRefusesTheMoveBeforeTheOriginalIsDeleted() {
    database.getSchema().createVertexType("Archive");
    database.transaction(() -> database.command("sql", "UPDATE E SET note = 'kept' WHERE @out = " + ridE).close());
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).type("E", ALL, DENY_NOTE).bind();

    database.begin();
    try {
      assertThatThrownBy(() -> vertex(ridE).moveToType("Archive")).hasMessageContaining("may not read");
      // the caller owns the transaction: nothing was deleted before the refusal
      assertThat(vertex(ridE).getString("name")).isEqualTo("e");
      assertThat(vertex(ridE).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
      assertThat(sql("SELECT count(*) AS c FROM Archive")).isZero();
    } finally {
      database.rollback();
    }

    unrestrict();
    assertThat(cypher("MATCH (e:Post {name:'e'})-[r:E {note:'kept'}]->(f:Post {name:'f'}) RETURN count(r) AS c")).isEqualTo(1);
  }

  @Test
  void mergeRelsIsRefusedWhenAParallelEdgeOfTheSurvivorHasAMaskedProperty() {
    database.transaction(() -> {
      database.command("sql", "UPDATE E SET note = 'first' WHERE @out = " + ridE).close();
      vertex(ridE).modify().newEdge("E", vertex(ridF), "note", "second");
    });
    final String merge =
        "MATCH (e:Post {name:'e'}), (c:Post {name:'c'}) CALL apoc.refactor.mergeNodes([e, c], {mergeRels:true}) YIELD node RETURN node";

    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).type("E", ALL, DENY_NOTE).bind();
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", merge).close()))
        .hasMessageContaining("may not read");

    unrestrict();
    assertThat(sql("SELECT count(*) AS c FROM Post WHERE name IN ['c','e']")).isEqualTo(2);
    final List<String> notes = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT note FROM E WHERE @out = " + ridE + " ORDER BY note")) {
      while (rs.hasNext())
        notes.add(rs.next().getProperty("note"));
    }
    assertThat(notes).containsExactly("first", "second");

    // an unrestricted user may merge them
    database.transaction(() -> database.command("opencypher", merge).close());
    assertThat(vertex(ridE).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
  }

  @Test
  void aNeighbourTheDeleteCascadeWroteIsNotServedUnfilteredFromTheTransactionCache() {
    restrict();
    database.begin();
    try {
      // a's relationships include hidden ones to s: the cascade rewrites s's lists with the read rules suspended
      vertex(ridA).delete();
      assertThatThrownBy(() -> database.lookupByRID(ridS, true)).isInstanceOf(RecordNotFoundException.class);
      assertThat(database.existsRecord(ridS)).isFalse();
      assertThat(sql("SELECT count(*) AS c FROM Post WHERE name = 's'")).isZero();
    } finally {
      database.rollback();
    }
  }

  @Test
  void aNeighbourTheDeleteCascadeWroteKeepsItsMaskInTheTransactionCache() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET, DENY_NOTE.replace("note", "name")).bind();
    database.begin();
    try {
      vertex(ridE).delete();
      final Vertex f = vertex(ridF);
      assertThat(f.has("name")).isFalse();
      assertThat(f.toJSON().has("name")).isFalse();
    } finally {
      database.rollback();
    }
  }

  @Test
  void unrestrictedUsersKeepEveryProbeAndCount() {
    final Vertex a = vertex(ridA);
    assertThat(a.isConnectedTo(ridS, Vertex.DIRECTION.OUT, "E")).isTrue();
    assertThat(a.getEdges(Vertex.DIRECTION.OUT, "E").size()).isEqualTo(2);
    assertThat(ridsOf(a.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "E"))).containsExactlyInAnyOrder(ridB, ridS);
    assertThat(cypher("MATCH (a:Post {name:'a'}) RETURN count { (a)-[:E]->() } AS c")).isEqualTo(2);
    assertThat(ridsOf(vertex(ridE).getConnectedVertexRIDs(Vertex.DIRECTION.OUT))).containsExactly(ridF);
  }
}
