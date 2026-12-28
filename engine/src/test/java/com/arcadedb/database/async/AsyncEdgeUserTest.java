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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.graph.Vertex;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/** The callback of an edge between two workers runs as who asked for the edge. */
class AsyncEdgeUserTest extends TestHelper {
  private DatabaseInternal          db;
  private DatabaseAsyncExecutorImpl async;
  private RID                       source;
  private RID                       destination;

  @BeforeEach
  void createGraph() {
    db = (DatabaseInternal) database;
    async = (DatabaseAsyncExecutorImpl) db.async();
    async.setParallelLevel(4);
    db.getSchema().buildVertexType().withName("V").withTotalBuckets(9).create();
    db.getSchema().createEdgeType("E");
    source = newVertexInSlot(0);
    destination = newVertexInSlot(1);
  }

  @Test
  @Timeout(120)
  void eachCallbackOfAGroupRunsAsTheSubmitterOfItsEdge() {
    final List<SecurityDatabaseUser> ranAs = new CopyOnWriteArrayList<>();
    final SecurityDatabaseUser first = new AsyncTestUser("first");
    final SecurityDatabaseUser second = new AsyncTestUser("second");
    for (final SecurityDatabaseUser user : new SecurityDatabaseUser[] { first, second, null, first })
      CallerUser.runAs(db, user, () -> async.newEdge(source.asVertex(), "E", destination, false,
          (edge, createdSource, createdDestination) -> ranAs.add(CallerUser.current(db))));
    async.waitCompletion();

    assertThat(ranAs).containsExactly(first, second, null, first);
    assertThat(destination.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(4);
  }

  private RID newVertexInSlot(final int slot) {
    for (final Bucket bucket : db.getSchema().getType("V").getBuckets(false))
      if (async.getSlot(bucket.getFileId()) == slot) {
        final RID[] created = new RID[1];
        db.transaction(() -> created[0] = db.newVertex("V").save(bucket.getName()).getIdentity());
        return created[0];
      }
    throw new IllegalStateException("No bucket in slot " + slot);
  }
}
