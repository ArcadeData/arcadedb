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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Records the user may not read behave as if they did not exist: lookups, scans, iterators, queries, index fetches and graph walks.
 */
class FineGrainedRecordAccessTest {
  private static final String PATH = "target/databases/FineGrainedRecordAccessTest";
  private static final String[] ALL = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridA, ridB, ridSecret;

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
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Post", "secret");
    database.getSchema().createEdgeType("E");
    database.getSchema().buildEdgeType().withName("Light").withLightweight(true).create();
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Post", "name");

    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Post").set("name", "a").set("secret", false).save();
      final MutableVertex b = database.newVertex("Post").set("name", "b").set("secret", false).save();
      final MutableVertex s = database.newVertex("Post").set("name", "s").set("secret", true).save();
      a.newEdge("E", b);
      a.newEdge("E", s);
      s.newEdge("E", b);
      b.newEdge("E", a);
      a.newEdge("Light", b);
      a.newEdge("Light", s);
      ridA = a.getIdentity();
      ridB = b.getIdentity();
      ridSecret = s.getIdentity();
    });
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
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).bind();
  }

  @Test
  void theReadRulesAreSuspendedOnlyInsideTheBypassAndComeBackWhenNested() throws Exception {
    assertThat(SecurityHelper.hasFineGrainedReadRules(database)).isFalse();
    restrict();
    assertThat(SecurityHelper.hasFineGrainedReadRules(database)).isTrue();

    final boolean outer = SecurityHelper.suspendReadPolicy(database);
    try {
      assertThat(outer).isFalse();
      assertThat(SecurityHelper.hasFineGrainedReadRules(database)).isFalse();
      assertThat(database.lookupByRID(ridSecret, true).getIdentity()).isEqualTo(ridSecret);
      final boolean inner = SecurityHelper.suspendReadPolicy(database);
      assertThat(inner).isTrue();
      SecurityHelper.restoreReadPolicy(database, inner);
      // the inner restore leaves the outer bypass in force
      assertThat(database.lookupByRID(ridSecret, true).getIdentity()).isEqualTo(ridSecret);
    } finally {
      SecurityHelper.restoreReadPolicy(database, outer);
    }
    assertThat(SecurityHelper.hasFineGrainedReadRules(database)).isTrue();
    assertThatThrownBy(() -> database.lookupByRID(ridSecret, true)).isInstanceOf(RecordNotFoundException.class);

    // a thread that never used the database has no context to suspend
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread fresh = new Thread(() -> {
      try {
        assertThat(SecurityHelper.suspendReadPolicy(database)).isFalse();
        SecurityHelper.restoreReadPolicy(database, false);
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    fresh.start();
    fresh.join();
    assertThat(failure.get()).isNull();
  }

  private List<String> names(final String sql) {
    final List<String> names = new ArrayList<>();
    final ResultSet rs = database.query("sql", sql);
    while (rs.hasNext())
      names.add(rs.next().getProperty("name"));
    rs.close();
    return names;
  }

  @Test
  void indexCandidatesMustBeReadable() {
    final DatabaseInternal db = (DatabaseInternal) database;
    assertThat(SecurityHelper.isRecordReadable(db, ridSecret)).isTrue();
    restrict();
    assertThat(SecurityHelper.isRecordReadable(db, ridSecret)).isFalse();
    assertThat(SecurityHelper.isRecordReadable(db, ridA)).isTrue();
  }

  @Test
  void aHiddenRecordIsTheSameExceptionAsAMissingOneAndDoesNotExist() {
    restrict();
    // exactly the class a missing record raises, so nothing that serializes the exception can tell the two apart
    assertThatThrownBy(() -> database.lookupByRID(ridSecret, true)).isExactlyInstanceOf(RecordNotFoundException.class)
        .hasMessage("Record " + ridSecret + " not found");
    assertThat(database.existsRecord(ridSecret)).isFalse();
    assertThat(database.existsRecord(ridA)).isTrue();
    PolicyTestUser.unbind(database);
    assertThat(database.existsRecord(ridSecret)).isTrue();
  }

  @Test
  void lookupOfAHiddenRecordFailsAsNotFound() {
    restrict();
    for (final boolean loadContent : new boolean[] { false, true })
      assertThatThrownBy(() -> database.lookupByRID(ridSecret, loadContent)).as("loadContent=" + loadContent)
          .isInstanceOf(RecordNotFoundException.class);
    assertThat(database.lookupByRID(ridA, true)).isNotNull();
    assertThat(database.lookupByRID(ridB, false).asVertex().getString("name")).isEqualTo("b");
  }

  @Test
  void scansAndIteratorsOmitTheHiddenRecord() {
    restrict();
    database.begin();
    final Set<String> iterated = new HashSet<>();
    final Iterator<Record> it = database.iterateType("Post", true);
    while (it.hasNext())
      iterated.add(it.next().asVertex().getString("name"));
    assertThat(iterated).containsExactlyInAnyOrder("a", "b");

    final Set<String> scannedType = new HashSet<>();
    database.scanType("Post", true, record -> {
      scannedType.add(record.asVertex().getString("name"));
      return true;
    });
    assertThat(scannedType).containsExactlyInAnyOrder("a", "b");

    final Set<String> scannedBucket = new HashSet<>();
    database.scanBucket(database.getSchema().getType("Post").getBuckets(false).getFirst().getName(), record -> {
      scannedBucket.add(record.asVertex().getString("name"));
      return true;
    });
    assertThat(scannedBucket).containsExactlyInAnyOrder("a", "b");

    final Set<String> bucketIterated = new HashSet<>();
    final Iterator<Record> bucketIt = database.iterateBucket(database.getSchema().getType("Post").getBuckets(false).getFirst().getName());
    while (bucketIt.hasNext())
      bucketIterated.add(bucketIt.next().asVertex().getString("name"));
    assertThat(bucketIterated).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void sqlOmitsTheHiddenRecordIncludingByRidAndByIndex() {
    restrict();
    assertThat(names("SELECT FROM Post")).containsExactlyInAnyOrder("a", "b");
    assertThat(names("SELECT FROM #" + ridSecret.getBucketId() + ":" + ridSecret.getPosition())).isEmpty();
    assertThat(names("SELECT FROM Post WHERE name = 's'")).isEmpty();
    assertThat(names("SELECT FROM Post WHERE name = 'a'")).containsExactly("a");
    assertThat(database.lookupByKey("Post", "name", "s").hasNext()).isFalse();
    assertThat(database.lookupByKey("Post", "name", "a").hasNext()).isTrue();
  }

  @Test
  void unrestrictedAndPolicyFreeUsersSeeEverything() {
    assertThat(names("SELECT FROM Post")).containsExactlyInAnyOrder("a", "b", "s");

    // a user whose type entry carries no privileges
    PolicyTestUser.forDatabase(database).type("Post", ALL).bind();
    assertThat(names("SELECT FROM Post")).containsExactlyInAnyOrder("a", "b", "s");
    assertThat(database.lookupByRID(ridSecret, false).asVertex().getBoolean("secret")).isTrue();
  }

  @Test
  void conditionalGrantExposesOnlyMatchingRowsWithoutReadInAccess() {
    PolicyTestUser.forDatabase(database).type("Post", new String[] {},
        "{\"effect\":\"grant\",\"action\":\"readRecord\",\"where\":{\"property\":\"name\",\"operator\":\"in\",\"value\":[\"a\",\"s\"]}}")
        .bind();
    assertThat(names("SELECT FROM Post")).containsExactlyInAnyOrder("a", "s");
    assertThatThrownBy(() -> database.lookupByRID(ridB, true)).isInstanceOf(RecordNotFoundException.class);
  }

  @Test
  void traversalsDropHiddenNeighboursAndTheirEdges() {
    restrict();
    final Vertex a = database.lookupByRID(ridA, true).asVertex();

    final List<String> out = new ArrayList<>();
    for (final Vertex v : a.getVertices(Vertex.DIRECTION.OUT, "E"))
      out.add(v.getString("name"));
    assertThat(out).containsExactly("b");

    final List<RID> edges = new ArrayList<>();
    for (final Edge e : a.getEdges(Vertex.DIRECTION.OUT, "E"))
      edges.add(e.getIn());
    assertThat(edges).containsExactly(ridB);

    assertThat(names("SELECT expand(out('E')) FROM #" + ridA.getBucketId() + ":" + ridA.getPosition())).containsExactly("b");
    final ResultSet outE = database.query("sql", "SELECT expand(outE('E')) FROM #" + ridA.getBucketId() + ":" + ridA.getPosition());
    int edgeCount = 0;
    while (outE.hasNext()) {
      outE.next();
      edgeCount++;
    }
    assertThat(edgeCount).isEqualTo(1);

    final ResultSet cypher = database.query("opencypher", "MATCH (x:Post {name:'a'})-[r:E]->(y) RETURN y.name AS name");
    final List<String> cypherNames = new ArrayList<>();
    while (cypher.hasNext())
      cypherNames.add(cypher.next().getProperty("name"));
    assertThat(cypherNames).containsExactly("b");
  }

  @Test
  void edgeRecordsWithAHiddenEndpointAreNotReadable() {
    restrict();
    final ResultSet rs = database.query("sql", "SELECT FROM E");
    final List<String> ends = new ArrayList<>();
    while (rs.hasNext()) {
      final Result r = rs.next();
      ends.add(r.getProperty("@out") + "->" + r.getProperty("@in"));
    }
    // a->b and b->a stay; a->s and s->b involve the hidden vertex
    assertThat(ends).containsExactlyInAnyOrder(ridA + "->" + ridB, ridB + "->" + ridA);
  }

  @Test
  void lightweightEdgesToAHiddenVertexAreSkipped() {
    restrict();
    final Vertex a = database.lookupByRID(ridA, true).asVertex();
    final List<RID> ends = new ArrayList<>();
    for (final Edge e : a.getEdges(Vertex.DIRECTION.OUT, "Light"))
      ends.add(e.getIn());
    assertThat(ends).containsExactly(ridB);
    final AtomicInteger vertices = new AtomicInteger();
    a.getVertices(Vertex.DIRECTION.OUT, "Light").forEach(v -> vertices.incrementAndGet());
    assertThat(vertices.get()).isEqualTo(1);
  }

  private int storedEdgeEntries() {
    // as the unrestricted user: every entry of the out lists of the three posts
    PolicyTestUser.unbind(database);
    final int[] total = { 0 };
    database.transaction(() -> {
      for (final RID rid : new RID[] { ridA, ridB, ridSecret })
        for (final Edge ignored : database.lookupByRID(rid, true).asVertex().getEdges(Vertex.DIRECTION.OUT))
          total[0]++;
    });
    return total[0];
  }

  @Test
  void aRestrictedWalkOfTypedEdgesDoesNotPruneHiddenEntries() {
    final int before = storedEdgeEntries();
    assertThat(before).isEqualTo(6);

    restrict();
    // the handle is used after the transaction ended: no transaction is active while the entries are walked, the condition under
    // which the corruption handler of a typed walk prunes a ghost entry out of the list
    final Vertex[] holder = new Vertex[1];
    database.transaction(() -> holder[0] = database.lookupByRID(ridA, true).asVertex());
    for (int i = 0; i < 3; i++) {
      final Vertex v = holder[0];
      int visible = 0;
      for (final Edge ignored : v.getEdges(Vertex.DIRECTION.OUT, "E"))
        visible++;
      for (final Edge ignored : v.getEdges(Vertex.DIRECTION.OUT, "Light"))
        visible++;
      for (final Vertex ignored : v.getVertices(Vertex.DIRECTION.OUT, "E", "Light"))
        visible++;
      assertThat(visible).isEqualTo(4);
    }

    assertThat(storedEdgeEntries()).isEqualTo(before);
  }

  @Test
  void deletingAVisibleVertexRemovesItsEdgesToHiddenOnes() {
    restrict();
    database.transaction(() -> {
      final Vertex b = database.lookupByRID(ridB, true).asVertex();
      b.asVertex().modify().delete();
    });

    PolicyTestUser.unbind(database);
    database.transaction(() -> {
      // b is gone, and so is every edge that had it as an endpoint, the ones from the hidden vertex included
      assertThatThrownBy(() -> database.lookupByRID(ridB, true)).isInstanceOf(RecordNotFoundException.class);
      final Vertex s = database.lookupByRID(ridSecret, true).asVertex();
      assertThat(s.countEdges(Vertex.DIRECTION.OUT, "E")).isZero();
      final Vertex a = database.lookupByRID(ridA, true).asVertex();
      assertThat(a.countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
      assertThat(a.countEdges(Vertex.DIRECTION.IN, "E")).isZero();
    });
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      while (check.hasNext()) {
        final Collection<String> warnings = check.next().getProperty("warnings");
        assertThat(warnings == null ? List.<String>of() : warnings).isEmpty();
      }
    }
  }

  private long scalar(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  @Test
  void countsAndAggregatesCoverOnlyTheVisibleRecords() {
    final String postBucket = database.getSchema().getType("Post").getBuckets(false).getFirst().getName();
    restrict();
    database.begin();

    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post")).isEqualTo(2);
    assertThat(database.countType("Post", true)).isEqualTo(2);
    long inBuckets = 0;
    for (final Bucket b : database.getSchema().getType("Post").getBuckets(false))
      inBuckets += database.countBucket(b.getName());
    assertThat(inBuckets).isEqualTo(2);
    assertThat(postBucket).isNotNull();
    assertThat(scalar("opencypher", "MATCH (n:Post) RETURN count(n) AS c")).isEqualTo(2);

    final Vertex a = database.lookupByRID(ridA, true).asVertex();
    assertThat(a.countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(a.countEdges(Vertex.DIRECTION.OUT, "E", "Light")).isEqualTo(2);
    assertThat(a.countEdges(Vertex.DIRECTION.BOTH, "E")).isEqualTo(2);
    assertThat(scalar("opencypher", "MATCH (a:Post)-[r]->(b) RETURN count(r) AS c")).isEqualTo(3);
    assertThat(scalar("sql", "SELECT count(*) AS c FROM E")).isEqualTo(2);
    database.rollback();

    // the same statements for the unrestricted user, which also fills the plan caches the restricted one must not reuse
    PolicyTestUser.unbind(database);
    database.begin();
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post")).isEqualTo(3);
    assertThat(scalar("opencypher", "MATCH (n:Post) RETURN count(n) AS c")).isEqualTo(3);
    assertThat(scalar("opencypher", "MATCH (a:Post)-[r]->(b) RETURN count(r) AS c")).isEqualTo(6);
    database.rollback();
  }

  @Test
  void aCachedShortcutPlanIsNotRunForAUserWithAReadRule() {
    final String[] statements = { "SELECT count(*) AS c FROM Post", "SELECT count(*) AS c FROM index:`Post[name]`",
        "SELECT max(name) AS c FROM Post" };
    // the unrestricted user plans, and caches, the shortcut forms
    for (final String statement : statements)
      try (final ResultSet rs = database.query("sql", statement)) {
        assertThat(rs.hasNext()).isTrue();
      }
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post")).isEqualTo(3);
    assertThat(scalar("sql", "SELECT count(*) AS c FROM index:`Post[name]`")).isEqualTo(3);
    assertThat(scalar("opencypher", "MATCH (a:Post)-[r:E]->(b) RETURN count(r) AS c")).isEqualTo(4);

    restrict();
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post")).isEqualTo(2);
    assertThat(scalar("sql", "SELECT count(*) AS c FROM index:`Post[name]`")).isEqualTo(2);
    assertThat(scalar("opencypher", "MATCH (a:Post)-[r:E]->(b) RETURN count(r) AS c")).isEqualTo(2);
    try (final ResultSet rs = database.query("sql", "SELECT max(name) AS m FROM Post")) {
      assertThat((String) rs.next().getProperty("m")).isEqualTo("b");
    }
  }

  @Test
  void countingByAnIndexedConditionDoesNotSeeHiddenRecords() {
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post WHERE secret = true")).isEqualTo(1);
    restrict();
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post WHERE secret = true")).isEqualTo(0);
    assertThat(scalar("sql", "SELECT count(*) AS c FROM Post WHERE secret = false")).isEqualTo(2);
    assertThat(scalar("opencypher", "MATCH (n:Post {secret: true}) RETURN count(n) AS c")).isEqualTo(0);
  }

  @Test
  void anIndexEntryListingOmitsHiddenRecords() {
    restrict();
    final List<Object> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM index:`Post[name]`")) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("key"));
    }
    assertThat(keys).hasSize(2);
    assertThat(keys.toString()).contains("a").contains("b").doesNotContain("s");
  }

  @Test
  void aWalkWhoseLastNeighboursAreHiddenEndsWithoutAnException() {
    database.transaction(() -> {
      final MutableVertex z = database.newVertex("Post").set("name", "z").set("secret", false).save();
      z.newEdge("E", database.lookupByRID(ridSecret, true));
      z.newEdge("Light", database.lookupByRID(ridSecret, true));
    });
    restrict();
    database.begin();
    final Vertex z = database.query("sql", "SELECT FROM Post WHERE name = 'z'").next().getVertex().get();
    for (final String type : new String[] { "E", "Light" }) {
      final Iterator<Vertex> vertices = z.getVertices(Vertex.DIRECTION.OUT, type).iterator();
      assertThat(vertices.hasNext()).as(type).isFalse();
      final Iterator<Vertex> all = z.getVertices(Vertex.DIRECTION.OUT).iterator();
      assertThat(all.hasNext()).isFalse();
    }
    assertThat(names("SELECT expand(out()) FROM Post WHERE name = 'z'")).isEmpty();
    database.rollback();
  }

  @Test
  void edgesFoundThroughAnIndexAreSubjectToTheReadRules() {
    database.getSchema().createEdgeType("K").createProperty("key", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "K", "key");
    database.transaction(() -> {
      database.lookupByRID(ridA, true).asVertex().modify().newEdge("K", database.lookupByRID(ridB, true), "key", 1);
      database.lookupByRID(ridA, true).asVertex().modify().newEdge("K", database.lookupByRID(ridSecret, true), "key", 2);
    });
    restrict();

    final List<Object> visible = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x)-[r:K {key: 1}]->(y) RETURN y.name AS name")) {
      while (rs.hasNext())
        visible.add(rs.next().getProperty("name"));
    }
    assertThat(visible).containsExactly("b");

    try (final ResultSet rs = database.query("opencypher", "MATCH (x)-[r:K {key: 2}]->(y) RETURN y AS y, r AS r")) {
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM K WHERE key = 2")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void anEdgeHiddenByItsOwnRuleIsNotFollowedEvenWhenBothEndpointsAreVisible() {
    database.getSchema().createEdgeType("K2").createProperty("key", Type.INTEGER);
    database.transaction(() -> {
      final MutableVertex a = database.lookupByRID(ridA, true).asVertex().modify();
      a.newEdge("K2", database.lookupByRID(ridB, true), "key", 1);
      a.newEdge("K2", database.lookupByRID(ridB, true), "key", 2);
    });
    PolicyTestUser.forDatabase(database).type("K2", ALL,
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"key\",\"operator\":\"=\",\"value\":2}}").bind();
    database.begin();
    final Vertex a = database.lookupByRID(ridA, true).asVertex();
    int plain = 0, typed = 0, edges = 0;
    for (final Vertex ignored : a.getVertices(Vertex.DIRECTION.OUT, "K2"))
      ++typed;
    for (final Edge ignored : a.getEdges(Vertex.DIRECTION.OUT, "K2"))
      ++edges;
    for (final Vertex v : a.getVertices(Vertex.DIRECTION.OUT))
      if (v.getIdentity().equals(ridB))
        ++plain;
    // the typed walk sees the one K2 edge the rule leaves; the untyped walk reaches b through that edge, the E edge and the Light one
    assertThat(typed).isEqualTo(1);
    assertThat(edges).isEqualTo(1);
    assertThat(plain).isEqualTo(3);
    assertThat(a.countEdges(Vertex.DIRECTION.OUT, "K2")).isEqualTo(1);
    database.rollback();
  }

  @Test
  void aVisibleRecordCanBeUpdatedUnderAConditionalDeny() {
    restrict();
    // the update reloads each visible record, which evaluates the condition again on a record that carries its previous mask
    database.transaction(() -> database.command("sql", "UPDATE Post SET name = name + '!' WHERE secret = false").close());
    PolicyTestUser.unbind(database);
    assertThat(names("SELECT FROM Post")).containsExactlyInAnyOrder("a!", "b!", "s");
  }
}
