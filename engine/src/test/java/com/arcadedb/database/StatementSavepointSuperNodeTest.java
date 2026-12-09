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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement that fails inside a transaction is taken back on its own and the transaction goes on (#10346). The edge list of a
 * super-node (promoted to the striped layout) keeps its stripe heads in a {@link StripeDirectory}, a record that
 * is neither a document nor an edge segment: a failing statement that read the directory after an earlier statement of the same
 * transaction had written it used to make the whole transaction uncommittable, whatever the statement did.
 */
class StatementSavepointSuperNodeTest extends TestHelper {
  private static final int THRESHOLD = 8;
  private static final int EDGES     = 40;

  @BeforeEach
  void promoteEarly() {
    // Both settings are read from the database's own configuration: set there, they do not leak to the other tests of the JVM
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, THRESHOLD);
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES, 2);
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
  }

  private long edgeCount() {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM E")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private long outDegree(final RID vertex) {
    try (final ResultSet rs = database.query("sql", "SELECT outE().size() AS c FROM " + vertex)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private boolean isSuperNode(final RID vertex) {
    final RID head = ((VertexInternal) vertex.asVertex()).getOutEdgesHeadChunk();
    return head != null && database.lookupByRID(head, true) instanceof StripeDirectory;
  }

  private void assertDatabaseIsConsistent() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result result = rs.next();
      assertThat(result.<Number>getProperty("totalErrors").intValue()).as("CHECK DATABASE: %s", result).isZero();
    }
  }

  @Test
  void aRefusedStatementReadingASuperNodePromotedInTheTransactionLeavesItCommittable() {
    database.begin();
    final MutableVertex hub = database.newVertex("V").set("id", 0).save();
    for (int i = 0; i < EDGES; i++)
      hub.newEdge("E", hub, "n", i);
    final RID hubRid = hub.getIdentity();

    // A PLAIN DELETE OF A CONNECTED NODE IS A USER ERROR: IT WRITES NOTHING
    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:V {id: 0}) DELETE n").close()).hasMessageContaining(
        "relationships");

    assertThat(outDegree(hubRid)).isEqualTo(EDGES);
    database.commit();

    assertThat(edgeCount()).isEqualTo(EDGES);
    assertThat(outDegree(hubRid)).isEqualTo(EDGES);
    assertDatabaseIsConsistent();
  }

  @Test
  void aStatementThatFailsAfterAppendingToASuperNodeTakesItsEdgesBack() {
    database.begin();
    final MutableVertex hub = database.newVertex("V").set("id", 0).save();
    for (int i = 0; i < EDGES; i++)
      hub.newEdge("E", hub, "n", i);
    final RID hubRid = hub.getIdentity();
    final RID other = database.newVertex("V").set("id", 1).save().getIdentity();

    // THE EDGES TO THE FIRST TARGETS ARE APPENDED TO THE SUPER-NODE BEFORE THE LAST TARGET, WHICH DOES NOT EXIST, FAILS THE STATEMENT
    assertThatThrownBy(() -> database.command("sql",
        "CREATE EDGE E FROM " + hubRid + " TO [" + other + ", " + other + ", " + other + ", #99:99999]").close()).isInstanceOf(
        RuntimeException.class);

    assertThat(outDegree(hubRid)).isEqualTo(EDGES);
    final Vertex reloaded = hubRid.asVertex();
    assertThat(reloaded.countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(EDGES);
    database.command("sql", "CREATE EDGE E FROM " + hubRid + " TO " + other).close();
    database.commit();

    assertThat(edgeCount()).isEqualTo(EDGES + 1L);
    assertThat(outDegree(hubRid)).isEqualTo(EDGES + 1L);
    assertDatabaseIsConsistent();
  }

  @Test
  void aStatementThatFailsAfterRewritingADirectoryNotYetQueuedTakesItBack() {
    database.begin();
    final MutableVertex hub = database.newVertex("V").set("id", 0).save();
    final RID hubRid = hub.getIdentity();
    final RID other = database.newVertex("V").set("id", 1).save().getIdentity();

    // STOPS RIGHT AFTER THE PROMOTION: THE DIRECTORY IS CREATED WITH A FIRST CHUNK FOR EVERY STRIPE, AND NO SLOT OF IT IS REWRITTEN YET
    int edges = 0;
    while (!isSuperNode(hubRid)) {
      hub.newEdge("E", hub, "n", edges++);
      assertThat(edges).as("the vertex is promoted to a super-node").isLessThan(1000);
    }
    final RID directory = ((VertexInternal) hubRid.asVertex()).getOutEdgesHeadChunk();
    final Binary promoted = ((StripeDirectory) database.lookupByRID(directory, true)).snapshotContent();

    // THE EDGES TO THE SAME TARGET GO TO ONE STRIPE, AND FILL ITS FIRST CHUNK: THE STATEMENT SETS A NEW HEAD IN THE DIRECTORY BEFORE
    // THE LAST TARGET, WHICH DOES NOT EXIST, FAILS IT
    final StringBuilder targets = new StringBuilder();
    for (int i = 0; i < EDGES; i++)
      targets.append(other).append(", ");
    targets.append("#99:99999");
    assertThatThrownBy(() -> database.command("sql", "CREATE EDGE E FROM " + hubRid + " TO [" + targets + "]").close()).isInstanceOf(
        RuntimeException.class);

    assertThat(((StripeDirectory) database.lookupByRID(directory, true)).snapshotContent().toByteArray()).isEqualTo(
        promoted.toByteArray());
    assertThat(outDegree(hubRid)).isEqualTo(edges);
    database.command("sql", "CREATE EDGE E FROM " + hubRid + " TO " + other).close();
    database.commit();

    assertThat(edgeCount()).isEqualTo(edges + 1L);
    assertThat(outDegree(hubRid)).isEqualTo(edges + 1L);
    assertDatabaseIsConsistent();
  }
}
