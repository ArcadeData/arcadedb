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
 */
class GavPersistedCsrNoWalCommitTest extends TestHelper {
  private static final String VIEW = "persisted-no-wal";

  @Test
  void aCommitMadeWithoutTheWalInvalidatesThePersistedCsr() throws Exception {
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

    // the clean close writes the CSR beside the database; the next open restores it
    reopenDatabase();
    final GraphAnalyticalView restored = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(restored.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(restored.isRestoredFromPersistedCsr()).as("nothing was committed since the close").isTrue();

    // one more edge, committed without the WAL
    database.setUseWAL(false);
    database.begin();
    final MutableVertex first = database.query("sql", "SELECT FROM V WHERE id = 1").next().getVertex().get().modify();
    final MutableVertex last = database.query("sql", "SELECT FROM V WHERE id = 3").next().getVertex().get().modify();
    first.newEdge("E", last);
    database.commit();
    database.setUseWAL(true);

    reopenDatabase();
    final GraphAnalyticalView reopened = GraphAnalyticalViewRegistry.get(database, VIEW);
    assertThat(reopened.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertThat(reopened.isRestoredFromPersistedCsr()).as("the persisted file predates a commit").isFalse();
    assertThat(reopened.getEdgeCount()).isEqualTo(3);
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:E]->() RETURN count(r) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(3L);
    }
  }
}
