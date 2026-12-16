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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A Graph Analytical View persisted at a clean close is reused at the next open when the database's last transaction id still
 * equals the one stored with it. A commit made with the WAL off took no transaction id, so the id stood still across it and the
 * file, which does not hold the edge, was restored as current: the view answered one edge fewer than the records hold.
 * <p>
 * Two shapes reach it: the view is restored and listening when the unlogged commit happens (its overlay then keeps the old file
 * in place at the next close), or the commit comes before anything touches the restored view, whose restore is still deferred and
 * has no listener armed, so the certificate is the only thing that can catch it.
 */
class GavPersistedCsrNoWalCommitTest extends TestHelper {
  private static final String VIEW = "persisted-no-wal";

  @Test
  void aCommitMadeWithoutTheWalInvalidatesThePersistedCsr() throws Exception {
    createGraphWithViewPersistedAtClose();

    // the clean close writes the CSR beside the database; the next open restores it
    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(restored.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).as("nothing was committed since the close").isTrue();

    addEdgeWithoutTheWal();

    reopenDatabase();
    final GraphAnalyticalView reopened = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(reopened.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertThat(reopened.isRestoredFromPersistedCsr()).as("the persisted file predates a commit").isFalse();
    assertThat(reopened.getEdgeCount()).isEqualTo(3);
    assertThat(edgesThroughCypher()).isEqualTo(3L);
  }

  @Test
  void aCommitMadeWithoutTheWalBeforeTheDeferredRestoreIsNotMissedByTheFirstQuery() throws Exception {
    createGraphWithViewPersistedAtClose();

    // nothing has touched the view since the open: its restore is deferred and no listener is armed
    addEdgeWithoutTheWal();

    // the first query is the one that resolves the deferred restore, and must not answer from the file written before the commit
    assertThat(edgesThroughCypher()).as("first query after the unlogged commit").isEqualTo(3L);
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(view.isRestoredFromPersistedCsr()).as("the persisted file predates a commit").isFalse();
    assertThat(view.getEdgeCount()).isEqualTo(3);

    reopenDatabase();
    final GraphAnalyticalView reopened = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(reopened.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(reopened.getEdgeCount()).isEqualTo(3);
    assertThat(edgesThroughCypher()).isEqualTo(3L);
  }

  /** Builds V1 -> V2 -> V3 and a named view over it, closes the database cleanly (the CSR is written) and opens it again. */
  private void createGraphWithViewPersistedAtClose() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.begin();
    final MutableVertex a = database.newVertex("V").set("id", 1).save();
    final MutableVertex b = database.newVertex("V").set("id", 2).save();
    final MutableVertex c = database.newVertex("V").set("id", 3).save();
    a.newEdge("E", b);
    b.newEdge("E", c);
    database.commit();
    GraphAnalyticalView.builder(database)
        .withName(VIEW)
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)
        .build();

    reopenDatabase();
  }

  /** One more edge V1 -> V3, committed with the WAL off (the documented bulk-load setting). */
  private void addEdgeWithoutTheWal() {
    database.setUseWAL(false);
    try {
      database.begin();
      final MutableVertex first = database.query("sql", "SELECT FROM V WHERE id = 1").next().getVertex().get().modify();
      final MutableVertex last = database.query("sql", "SELECT FROM V WHERE id = 3").next().getVertex().get().modify();
      first.newEdge("E", last);
      database.commit();
    } finally {
      database.setUseWAL(true);
    }
  }

  private long edgesThroughCypher() {
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:E]->() RETURN count(r) AS c")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
