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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Vertex;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lookup every count push-down uses for a vertex a scan or an adjacency named (issue #14052): a vertex a commit deleted since
 * then is {@code null}, which the operators read as "adds no path". The stress test of {@code
 * CountChainDuringConcurrentDetachDeleteTest} depends on timing; this one pins the helper itself.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CSRCountUtilsLookupVertexTest extends TestHelper {
  @Test
  void aVertexThatExistsIsLoaded() {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      database.getSchema().createVertexType("Q");
      rid[0] = database.newVertex("Q").set("g", 1).save().getIdentity();
    });

    database.transaction(() -> {
      final Vertex vertex = CSRCountUtils.lookupVertexOrNull(database, rid[0]);

      assertThat(vertex).isNotNull();
      assertThat(vertex.getIdentity()).isEqualTo(rid[0]);
      assertThat(vertex.getInteger("g")).isEqualTo(1);
    });
  }

  @Test
  void aVertexACommitDeletedIsNull() {
    final RID[] rid = new RID[2];
    database.transaction(() -> {
      database.getSchema().createVertexType("Q");
      rid[0] = database.newVertex("Q").set("g", 1).save().getIdentity();
      rid[1] = database.newVertex("Q").set("g", 2).save().getIdentity();
    });
    // the RID was named while the vertex still existed, as a scan or an adjacency names it
    database.transaction(() -> rid[1].asVertex().delete());

    database.transaction(() -> {
      assertThat(CSRCountUtils.lookupVertexOrNull(database, rid[1])).isNull();
      // the neighbour of the deleted one is untouched
      assertThat(CSRCountUtils.lookupVertexOrNull(database, rid[0])).isNotNull();
    });
  }

  @Test
  void aPositionBeyondTheEndOfTheBucketIsNull() {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      database.getSchema().createVertexType("Q");
      rid[0] = database.newVertex("Q").save().getIdentity();
    });

    database.transaction(() -> assertThat(CSRCountUtils.lookupVertexOrNull(database, new RID(rid[0].getBucketId(), 100_000L))).isNull());
  }
}
