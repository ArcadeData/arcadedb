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
package com.arcadedb.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@code LIGHTWEIGHT} and {@code UNIQUE} declared on the edge type, through both the schema API and SQL.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LightweightEdgeTypeTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.getSchema().buildVertexType().withName("V").create());
  }

  @Test
  void newEdgeOnALightweightTypeStoresNoRecord() {
    database.transaction(
        () -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(() -> {
      final Edge edge = database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b);
      assertThat(edge).isInstanceOf(LightEdge.class);
      assertThat(edge.getIdentity().getPosition()).isNegative();
    });

    // the edge exists on the graph...
    database.transaction(() -> assertThat(database.lookupByRID(a, true).asVertex().countEdges(Vertex.DIRECTION.OUT))
        .isEqualTo(1));
    // ...but no record was allocated for it: the type's bucket is empty, which is what countType() reports
    assertThat(database.countType("Follows", true)).isZero();
    assertThat(count("select count(*) as c from bucket:Follows_0")).isZero();
    // ...and a query on the type still answers with the edge, because the SQL scan walks the vertices that hold
    // lightweight edges rather than the bucket that by construction cannot (issue #7477)
    assertThat(count("select count(*) as c from Follows")).isEqualTo(1);
  }

  @Test
  void aLightweightTypeRejectsProperties() {
    database.transaction(
        () -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    assertThatThrownBy(() -> database.transaction(
        () -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, "since", 2020)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("LIGHTWEIGHT");

    assertThatThrownBy(() -> database.transaction(
        () -> database.getSchema().getType("Follows").createProperty("since", Type.INTEGER)))
        .isInstanceOf(SchemaException.class)
        .hasMessageContaining("LIGHTWEIGHT");
  }

  /** Issue #8056: an empty property map means "no properties", exactly like no arguments at all. */
  @Test
  void anEmptyPropertyMapOnALightweightTypeCreatesTheEdge() {
    database.transaction(
        () -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(
        () -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, new HashMap<String, Object>()));

    assertThat(database.lookupByRID(a, true).asVertex().countEdges(Vertex.DIRECTION.OUT, "Follows")).isEqualTo(1);

    final Map<String, Object> notEmpty = new HashMap<>();
    notEmpty.put("since", 2020);
    assertThatThrownBy(() -> database.transaction(
        () -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, notEmpty)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("LIGHTWEIGHT");
  }

  /** Issue #8934: GraphBatch.newEdge agrees with Vertex.newEdge that an empty property map means no properties. */
  @Test
  void graphBatchAcceptsAnEmptyPropertyMapOnALightweightType() {
    database.transaction(
        () -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      batch.newEdge(a, "Follows", b, new HashMap<String, Object>());

      final Map<String, Object> notEmpty = new HashMap<>();
      notEmpty.put("since", 2020);
      assertThatThrownBy(() -> batch.newEdge(a, "Follows", b, notEmpty))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("LIGHTWEIGHT");
    }

    assertThat(database.lookupByRID(a, true).asVertex().countEdges(Vertex.DIRECTION.OUT, "Follows")).isEqualTo(1);
  }

  @Test
  void theReturnedEdgeIsAMutableEdgeThatRefusesToMutate() {
    database.transaction(
        () -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(() -> {
      // The declared return type is unchanged, so existing code keeps compiling and running.
      final MutableEdge edge = database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b);

      assertThat(edge.getOut()).isEqualTo(a);
      assertThat(edge.getIn()).isEqualTo(b);
      assertThat(edge.isDirty()).isFalse();
      // save() is a no-op rather than a throw: the edge is already connected.
      assertThat(edge.save()).isSameAs(edge);

      assertThatThrownBy(() -> edge.set("since", 2020)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("LIGHTWEIGHT");
    });
  }

  @Test
  void uniqueOnALightweightTypeRejectsTheSecondEdge() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true)
        .withUnique(true).create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(() -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b));

    assertThatThrownBy(() -> database.transaction(
        () -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b)))
        .isInstanceOf(DuplicatedKeyException.class);

    // the reverse direction is a different ordered pair and stays allowed
    database.transaction(() -> database.lookupByRID(b, true).asVertex().modify().newEdge("Follows", a));

    database.transaction(() -> assertThat(database.lookupByRID(a, true).asVertex().countEdges(Vertex.DIRECTION.OUT))
        .isEqualTo(1));
  }

  @Test
  void uniqueOnARegularTypeIsEnforcedByAnIndex() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withUnique(true).create());

    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isTrue();

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(() -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, "since", 2020));

    assertThatThrownBy(() -> database.transaction(
        () -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, "since", 2021)))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  @Test
  void theIndexBackingAUniqueDeclarationCannotBeDropped() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withUnique(true).create());

    assertThatThrownBy(() -> database.getSchema().dropIndex("Follows[@out,@in]"))
        .isInstanceOf(SchemaException.class)
        .hasMessageContaining("unique = false");

    // withdrawing the declaration drops the index with it
    database.command("sql", "alter type Follows with unique = false").close();

    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isFalse();
    assertThat(((EdgeType) database.getSchema().getType("Follows")).isUnique()).isFalse();
  }

  /**
   * The guard protects a user-issued DROP INDEX only. Dropping the type itself cascades to its indexes and must not
   * trip over its own constraint.
   */
  @Test
  void aUniqueEdgeTypeCanStillBeDropped() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withUnique(true).create());
    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isTrue();

    database.getSchema().dropType("Follows");

    assertThat(database.getSchema().existsType("Follows")).isFalse();
    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isFalse();
  }

  /**
   * Declaring UNIQUE on a populated regular type builds the index over existing data, so it reports the actual
   * duplicate rather than failing somewhere in its own rollback.
   */
  @Test
  void declaringUniqueOnATypeThatAlreadyHasDuplicatesReportsTheDuplicate() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").create());

    final RID a = newVertex(0);
    final RID b = newVertex(1);
    database.transaction(() -> {
      final MutableVertex source = database.lookupByRID(a, true).asVertex().modify();
      source.newEdge("Follows", b, "n", 1);
      source.newEdge("Follows", b, "n", 2);
    });

    // The index builder wraps it, but the duplicate is what surfaces as the root cause. What this pins is that the
    // failure reports the offending data rather than dying in its own rollback (the rollback drops the half-built
    // index, and that drop must not be blocked by the constraint it was being built for).
    assertThatThrownBy(() -> database.command("sql", "alter type Follows with unique = true").close())
        .hasRootCauseInstanceOf(DuplicatedKeyException.class);

    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isFalse();
  }

  /**
   * A vertex that crosses the super-node threshold has its edge list striped, and {@link StripedEdgeList} routes
   * every lookup to the stripe that can hold the neighbour. UNIQUE has to be routed the same way: walking the base
   * chain of a striped list finds nothing, so the constraint would silently stop being enforced exactly on the
   * vertices where duplicates are most likely.
   */
  @Test
  void uniqueIsEnforcedOnASuperNode() {
    final int savedThreshold = GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.getValueAsInteger();
    try {
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(16);

      database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true)
          .withUnique(true).create());

      final RID hub = newVertex(0);
      final RID[] targets = new RID[64];
      for (int i = 0; i < targets.length; i++)
        targets[i] = newVertex(i + 1);

      database.transaction(() -> {
        final MutableVertex source = database.lookupByRID(hub, true).asVertex().modify();
        for (final RID target : targets)
          source.newEdge("Follows", target);
      });

      database.transaction(() -> assertThat(database.lookupByRID(hub, true).asVertex()
          .countEdges(Vertex.DIRECTION.OUT)).as("precondition: the hub is well past the threshold")
          .isEqualTo(targets.length));

      // a duplicate of an edge buried in some stripe must still be rejected
      assertThatThrownBy(() -> database.transaction(
          () -> database.lookupByRID(hub, true).asVertex().modify().newEdge("Follows", targets[7])))
          .isInstanceOf(DuplicatedKeyException.class);

      // ...and a genuinely new neighbour must still be accepted
      final RID fresh = newVertex(999);
      database.transaction(() -> database.lookupByRID(hub, true).asVertex().modify().newEdge("Follows", fresh));

      database.transaction(() -> assertThat(database.lookupByRID(hub, true).asVertex()
          .countEdges(Vertex.DIRECTION.OUT)).isEqualTo(targets.length + 1));
    } finally {
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(savedThreshold);
    }
  }

  @Test
  void flagsSurviveAReopen() {
    database.transaction(() -> database.getSchema().buildEdgeType().withName("Follows").withLightweight(true)
        .withUnique(true).create());

    reopenDatabase();

    final EdgeType type = (EdgeType) database.getSchema().getType("Follows");
    assertThat(type.isLightweight()).isTrue();
    assertThat(type.isUnique()).isTrue();
  }

  @Test
  void sqlDeclaresBothFlags() {
    database.command("sql", "create edge type Follows lightweight unique").close();

    final EdgeType type = (EdgeType) database.getSchema().getType("Follows");
    assertThat(type.isLightweight()).isTrue();
    assertThat(type.isUnique()).isTrue();

    // modifiers are order-independent
    database.command("sql", "create edge type Likes unique lightweight").close();
    final EdgeType likes = (EdgeType) database.getSchema().getType("Likes");
    assertThat(likes.isLightweight()).isTrue();
    assertThat(likes.isUnique()).isTrue();
  }

  @Test
  void sqlCreateEdgeMakesALightweightEdgeOnALightweightType() {
    database.command("sql", "create edge type Follows lightweight").close();

    final RID a = newVertex(0);
    final RID b = newVertex(1);

    database.transaction(() -> database.command("sql", "create edge Follows from " + a + " to " + b).close());

    database.transaction(() -> {
      final Edge edge = database.lookupByRID(a, true).asVertex().getEdges(Vertex.DIRECTION.OUT).iterator().next();
      assertThat(edge).isInstanceOf(LightEdge.class);
      assertThat(edge.getIn()).isEqualTo(b);
    });
    // no record was allocated for it: the type's bucket is empty, which is what countType() reports
    assertThat(database.countType("Follows", true)).isZero();
    // ...and the edge is nonetheless what a query on the type returns (issue #7477)
    assertThat(count("select count(*) as c from Follows")).isEqualTo(1);
  }

  /**
   * Issue #12133: {@code IF NOT EXISTS} on an edge that exists returns that edge, as on a regular type, instead of failing
   * with an internal error because a lightweight edge has no record to modify.
   */
  @Test
  void sqlCreateEdgeIfNotExistsReturnsTheExistingLightweightEdge() {
    database.command("sql", "create edge type Follows lightweight").close();

    final RID a = newVertex(0);
    final RID b = newVertex(1);
    final RID c = newVertex(2);
    final String statement = "create edge Follows from " + a + " to " + b + " if not exists";

    database.transaction(() -> database.command("sql", statement).close());

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", statement)) {
        final Edge edge = rs.next().getEdge().get();
        assertThat(edge).isInstanceOf(LightEdge.class);
        assertThat(edge.getOut()).isEqualTo(a);
        assertThat(edge.getIn()).isEqualTo(b);
        // the very edge stored in the vertices, not a new one
        assertThat(edge.getIdentity()).isEqualTo(
            database.lookupByRID(a, true).asVertex().getEdges(Vertex.DIRECTION.OUT, "Follows").iterator().next().getIdentity());
        assertThat(rs.hasNext()).isFalse();
      }
    });
    assertThat(count("select count(@rid) as c from Follows")).isEqualTo(1);

    // with a SET, the existing edge is returned untouched, as IF NOT EXISTS does for a record-backed edge
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", statement + " set w = 1")) {
        assertThat(rs.next().getEdge().get().getIn()).isEqualTo(b);
      }
    });
    assertThat(count("select count(@rid) as c from Follows")).isEqualTo(1);

    // one existing and one missing target: the existing edge is returned, the missing one created
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql",
          "create edge Follows from " + a + " to [" + b + ", " + c + "] if not exists")) {
        assertThat(rs.stream().count()).isEqualTo(2);
      }
    });
    assertThat(count("select count(@rid) as c from Follows")).isEqualTo(2);
    database.transaction(
        () -> assertThat(database.lookupByRID(a, true).asVertex().countEdges(Vertex.DIRECTION.OUT, "Follows")).isEqualTo(2));
  }

  @Test
  void alterTypeTogglesTheFlags() {
    database.command("sql", "create edge type Follows").close();

    database.command("sql", "alter type Follows with lightweight = true").close();
    assertThat(((EdgeType) database.getSchema().getType("Follows")).isLightweight()).isTrue();

    database.command("sql", "alter type Follows with unique = true").close();
    assertThat(((EdgeType) database.getSchema().getType("Follows")).isUnique()).isTrue();
    // a lightweight type has no records, so UNIQUE must not have built an index
    assertThat(database.getSchema().existsIndex("Follows[@out,@in]")).isFalse();
  }

  @Test
  void aPopulatedTypeCannotBecomeLightweight() {
    database.command("sql", "create edge type Follows").close();

    final RID a = newVertex(0);
    final RID b = newVertex(1);
    database.transaction(() -> database.lookupByRID(a, true).asVertex().modify().newEdge("Follows", b, "since", 2020));

    assertThatThrownBy(() -> database.command("sql", "alter type Follows with lightweight = true").close())
        .hasMessageContaining("already contains edge records");
  }

  // ---------------------------------------------------------------- helpers

  private RID newVertex(final int id) {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableVertex v = database.newVertex("V");
      v.set("id", id);
      v.save();
      rid[0] = v.getIdentity();
    });
    return rid[0];
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  /*
   * Issue #12871: a property write on an edge of a {@code LIGHTWEIGHT} type is refused on every path with the same
   * {@link IllegalArgumentException} openCypher {@code CREATE} raises, the type the HTTP layer answers 400 for (the exception or
   * its direct cause), and an empty {@code CONTENT} map, which describes no property, creates the edge as openCypher
   * {@code CREATE (a)-[:K {}]->(b)} and the batch loader already do.
   */
  private static final String REFUSAL = "is declared LIGHTWEIGHT, so its edges cannot have properties";

  private void createLightweightK() {
    database.command("sql", "create vertex type P").close();
    database.command("sql", "create edge type K lightweight").close();
    database.transaction(() -> {
      database.command("sql", "create vertex P set k = 1").close();
      database.command("sql", "create vertex P set k = 2").close();
    });
  }

  // Regression: #12871
  @Test
  void anEmptyContentCreatesTheEdge() {
    createLightweightK();
    database.transaction(() -> database.command("sql", "create edge K from (select from P where k = 1) to (select from P where k = 2) content {}")
        .close());

    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #12871
  @Test
  void anEmptyContentParameterCreatesTheEdge() {
    createLightweightK();
    database.transaction(() -> database.command("sql",
        "create edge K from (select from P where k = 1) to (select from P where k = 2) content :props", Map.of("props", Map.of()))
        .close());

    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #12871
  @Test
  void aContentOfMetadataOnlyCreatesTheEdge() {
    createLightweightK();
    // metadata names are skipped by every record's content, so this content writes nothing, like an empty one
    database.transaction(() -> database.command("sql",
        "create edge K from (select from P where k = 1) to (select from P where k = 2) content {\"@type\": \"K\", \"@cat\": \"e\"}")
        .close());

    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #12871
  @Test
  void aContentThatRepointsTheEdgeIsRefused() {
    createLightweightK();
    database.transaction(() -> {
      final MutableEdge created = database.lookupByRID(vertex(1), true).asVertex().modify().newEdge("K", vertex(2));
      assertTheRefusal(catchThrowable(() -> created.fromMap(Map.of("@in", vertex(1)))));
      assertTheRefusal(catchThrowable(() -> created.set(Map.of("@type", "K", "x", 1))));
    });
  }

  // Regression: #12871
  @Test
  void aNullContentWritesNothing() {
    createLightweightK();
    database.transaction(() -> {
      final MutableEdge created = database.lookupByRID(vertex(1), true).asVertex().modify().newEdge("K", vertex(2));
      assertThat(created.set((Map<String, Object>) null)).isSameAs(created);
      assertThat(created.fromMap(null)).isSameAs(created);
      assertThat(created.fromJSON(null)).isSameAs(created);
      created.merge(null);
    });
    assertThat(edgeCount()).isEqualTo(1);
  }

  // Regression: #12871
  @Test
  void aContentWithAPropertyIsRefused() {
    createLightweightK();
    assertRefused("sql", "create edge K from (select from P where k = 1) to (select from P where k = 2) content {\"x\": 1}");
    assertThat(edgeCount()).isZero();
  }

  // Regression: #12871
  @Test
  void aContentParameterWithAPropertyIsRefused() {
    createLightweightK();
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("sql",
        "create edge K from (select from P where k = 1) to (select from P where k = 2) content :props",
        Map.of("props", Map.of("x", 1))).close()));

    assertTheRefusal(thrown);
    assertThat(edgeCount()).isZero();
  }

  // Regression: #12871
  @Test
  void aCreateEdgeSetIsRefused() {
    createLightweightK();
    assertRefused("sql", "create edge K from (select from P where k = 1) to (select from P where k = 2) set x = 1");
    assertThat(edgeCount()).isZero();
  }

  // Regression: #12871
  @Test
  void anUpdateSetIsRefused() {
    createLightweightK();
    createEdge();
    assertRefused("sql", "update K set x = 1");
  }

  // Regression: #12871
  @Test
  void aCypherSetPropertyIsRefused() {
    createLightweightK();
    createEdge();
    assertRefused("opencypher", "MATCH (:P {k: 1})-[r:K]->() SET r.x = 5");
  }

  // Regression: #12871
  @Test
  void aCypherSetMergeMapIsRefused() {
    createLightweightK();
    createEdge();
    assertRefused("opencypher", "MATCH (:P {k: 1})-[r:K]->() SET r += {y: 1}");
  }

  // Regression: #12871
  @Test
  void aCypherSetReplaceMapIsRefused() {
    createLightweightK();
    createEdge();
    assertRefused("opencypher", "MATCH (:P {k: 1})-[r:K]->() SET r = {y: 1}");
  }

  // Regression: #12871
  @Test
  void aCypherSetOnTheEdgeJustCreatedIsRefused() {
    createLightweightK();
    assertRefused("opencypher", "MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[r:K]->(b) SET r.x = 1");
    assertThat(edgeCount()).isZero();
  }

  // Regression: #12871
  @Test
  void theEdgeItselfRefusesAPropertyWithTheSameException() {
    createLightweightK();
    database.transaction(() -> {
      final MutableEdge created = database.lookupByRID(vertex(1), true).asVertex().modify().newEdge("K", vertex(2));
      assertTheRefusal(catchThrowable(() -> created.set("x", 1)));
      assertTheRefusal(catchThrowable(() -> created.fromMap(Map.of("x", 1))));

      // an empty map describes no property, as for GraphEngine.newEdge
      assertThat(created.fromMap(Map.of())).isSameAs(created);
      assertThat(created.set(Map.of())).isSameAs(created);
      created.merge(Map.of());
    });

    database.transaction(() -> {
      final Edge persisted = database.lookupByRID(vertex(1), true).asVertex().getEdges(Vertex.DIRECTION.OUT, "K").iterator().next();
      assertTheRefusal(catchThrowable(persisted::modify));
    });
  }

  private void assertRefused(final String language, final String statement) {
    assertTheRefusal(catchThrowable(() -> database.transaction(() -> database.command(language, statement).close())));
  }

  /**
   * The refusal, as the HTTP layer reads it: the thrown exception or its direct cause is the {@link IllegalArgumentException}
   * that names the type.
   */
  private static void assertTheRefusal(final Throwable thrown) {
    assertThat(thrown).as("the statement must be refused").isNotNull();
    final Throwable refusal = thrown instanceof IllegalArgumentException ? thrown : thrown.getCause();
    assertThat(refusal).as("refused with %s", thrown).isInstanceOf(IllegalArgumentException.class);
    assertThat(refusal.getMessage()).contains("Edge type 'K' " + REFUSAL);
  }

  private void createEdge() {
    database.transaction(
        () -> database.command("sql", "create edge K from (select from P where k = 1) to (select from P where k = 2)").close());
    assertThat(edgeCount()).isEqualTo(1);
  }

  private RID vertex(final int k) {
    try (final ResultSet rs = database.query("sql", "select from P where k = ?", k)) {
      return rs.next().getIdentity().get();
    }
  }

  private long edgeCount() {
    // count(), not count(*): the latter answers from the cached bucket counter, and this is the ground truth of the assertions
    try (final ResultSet rs = database.query("sql", "select count() as c from K")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
