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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14065: a label write moves a vertex to another type and re-creates its relationships, naming the vertex at the other end of
 * each by the RID it read from the edge list. When a concurrent label write moves that vertex and commits first, its RID is free,
 * and the vertex the first write creates takes it: the relationships then point at the new vertex itself (a self loop). The commit
 * used to be accepted, because a vertex this transaction created on a RID freed since it began is taken for the transaction's own.
 * Two vertices joined by {@code a -> b} and {@code b -> a}, one client each, must still be joined by exactly those two relationships.
 * <p>
 * Issue #15007: the RID can also be taken by a vertex another transaction created (the neighbour's next move, or the previous image
 * of this vertex), and the relationships then join this vertex to that one: duplicated, lost, or a self loop. The commit is refused
 * when a vertex named by the RID of the other end was deleted after the transaction began. A failure here is rare (a few runs in a
 * thousand before the fix): loop it to check a change.
 */
class LabelWriteReusedRidKeepsRelationshipsTest extends TestHelper {
  private static final int WRITES = 600;

  @Test
  void concurrentLabelWritesOnTheTwoEndsOfARelationshipKeepTheRelationshipsBetweenTheTwoVertices() throws Exception {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE PROPERTY V.id INTEGER");
      database.command("sql", "CREATE INDEX ON V (id) NOTUNIQUE");
      database.command("sql", "CREATE EDGE TYPE R");
    });
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:V {id: 0}), (b:V {id: 1}) CREATE (a)-[:R]->(b) CREATE (b)-[:R]->(a)"));

    final List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 2; t++) {
      final int id = t;
      threads.add(new Thread(() -> {
        for (int i = 0; i < WRITES; i++) {
          final String statement = i % 2 == 0 ? "MATCH (n:V {id: $id}) SET n:X" : "MATCH (n:V {id: $id}) REMOVE n:X";
          try {
            database.transaction(() -> database.command("opencypher", statement, Map.of("id", id)).close(), true, 0);
          } catch (final Exception e) {
            // A refused write is contention (a failure mode of its own is the subject of #14066): only the state it leaves is checked
          }
        }
      }, "label-writer-" + t));
    }
    threads.forEach(Thread::start);
    for (final Thread thread : threads)
      thread.join();

    final List<String> pairs = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:V)-[:R]->(b:V) RETURN a.id AS a, b.id AS b ORDER BY a, b")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        pairs.add(row.<Integer>getProperty("a") + "->" + row.<Integer>getProperty("b"));
      }
    }
    assertThat(pairs).containsExactly("0->1", "1->0");
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:V) RETURN count(n) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(2L);
    }
  }
}
