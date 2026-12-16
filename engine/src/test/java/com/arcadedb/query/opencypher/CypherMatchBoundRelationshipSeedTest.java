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
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code MATCH} whose relationship variable an earlier clause already bound starts from that edge's ends, instead of a scan of
 * every vertex the pattern's start node allows and a walk of all their edges to find the one the row holds (issue #14347). The
 * answers must stay those of the same pattern matched with the edge free and pinned by its key.
 */
class CypherMatchBoundRelationshipSeedTest extends TestHelper {
  private static final int PEOPLE         = 60;
  private static final int KNOWS_PER_HEAD = 20;

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE VERTEX TYPE City");
      database.command("sql", "CREATE EDGE TYPE KNOWS");
      database.command("sql", "CREATE EDGE TYPE LIVES_IN");
      database.command("sql", "CREATE PROPERTY KNOWS.uuid STRING");
      database.command("sql", "CREATE INDEX ON KNOWS (uuid) UNIQUE");
    });

    database.transaction(() -> {
      final List<MutableVertex> people = new ArrayList<>();
      for (int i = 0; i < PEOPLE; i++)
        people.add(database.newVertex("Person").set("name", "p" + i).set("even", i % 2 == 0).save());
      final MutableVertex rome = database.newVertex("City").set("name", "Rome").save();
      for (int i = 0; i < PEOPLE; i++) {
        for (int k = 1; k <= KNOWS_PER_HEAD; k++)
          people.get(i).newEdge("KNOWS", people.get((i + k) % PEOPLE)).set("uuid", "k" + i + "_" + k).save();
        people.get(i).newEdge("LIVES_IN", rome).save();
      }
      people.get(7).newEdge("KNOWS", people.get(7)).set("uuid", "loop").save();
    });
  }

  /** The issue's measure: the seeded match reads no edge the earlier clause did not already read, where it read them all. */
  @Test
  void aBoundRelationshipIsNotLookedForAmongEveryEdgeOfEverySource() {
    final List<String> keys = List.of("k3_1", "k10_5", "k42_20");
    final Map<RID, Integer> reads = countKnowsReads(() -> rows(
        "MATCH ()-[r:KNOWS]->() WHERE r.uuid IN $keys WITH r "
            + "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b, r.uuid AS uuid ORDER BY uuid",
        Map.of("keys", keys)));

    // the edge-index seed of the first MATCH reads the 3 edges; the walk the seed replaces read all 1,200 KNOWS edges
    assertThat(reads.values().stream().mapToInt(Integer::intValue).sum()).as("KNOWS edge reads of %d distinct edges", reads.size()).isLessThanOrEqualTo(
        2 * keys.size());
  }

  /** The last relationship of a longer chain pins the chain the same way: it is walked back from that edge. */
  @Test
  void aBoundLastRelationshipOfAChainIsWalkedBackFromItsEdge() {
    final Map<RID, Integer> reads = countKnowsReads(() -> rows(
        "MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH r "
            + "MATCH (c:City)<-[:LIVES_IN]-(a:Person)-[r:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b, c.name AS c",
        Map.of()));

    assertThat(reads.values().stream().mapToInt(Integer::intValue).sum()).as("KNOWS edge reads of %d distinct edges", reads.size()).isLessThanOrEqualTo(2);
  }

  @Test
  void aDirectedPatternBindsTheEdgeEndsAsWritten() {
    assertSameAsFree("(a:Person)-[r:KNOWS]->(b:Person)", "k3_1", "RETURN a.name AS a, b.name AS b");
    assertThat(seeded("(a:Person)-[r:KNOWS]->(b:Person)", "k3_1", "RETURN a.name AS a, b.name AS b"))
        .containsExactly("a=p3,b=p4");
  }

  @Test
  void anIncomingPatternBindsTheEdgeEndsAsWritten() {
    assertThat(seeded("(b:Person)<-[r:KNOWS]-(a:Person)", "k3_1", "RETURN a.name AS a, b.name AS b"))
        .containsExactly("a=p3,b=p4");
    assertSameAsFree("(b:Person)<-[r:KNOWS]-(a:Person)", "k3_1", "RETURN a.name AS a, b.name AS b");
  }

  @Test
  void anUndirectedPatternTriesBothOrientations() {
    assertThat(seeded("(x:Person)-[r:KNOWS]-(y:Person)", "k3_1", "RETURN x.name AS x, y.name AS y ORDER BY x"))
        .containsExactly("x=p3,y=p4", "x=p4,y=p3");
    assertSameAsFree("(x:Person)-[r:KNOWS]-(y:Person)", "k3_1", "RETURN x.name AS x, y.name AS y ORDER BY x");
  }

  @Test
  void anUndirectedSelfLoopIsMatchedAsWhenTheEdgeIsFree() {
    assertSameAsFree("(x:Person)-[r:KNOWS]-(y:Person)", "loop", "RETURN x.name AS x, y.name AS y");
    assertSameAsFree("(x:Person)-[r:KNOWS]->(y:Person)", "loop", "RETURN x.name AS x, y.name AS y");
  }

  @Test
  void endpointLabelsAndPropertiesStillFilter() {
    assertThat(seeded("(a:City)-[r:KNOWS]->(b)", "k3_1", "RETURN a.name AS a")).isEmpty();
    assertThat(seeded("(a:Person {name: 'p9'})-[r:KNOWS]->(b)", "k3_1", "RETURN a.name AS a")).isEmpty();
    assertThat(seeded("(a:Person {name: 'p3'})-[r:KNOWS]->(b {even: true})", "k3_1", "RETURN a.name AS a, b.name AS b"))
        .containsExactly("a=p3,b=p4");
    assertThat(seeded("(a:Person {name: 'p3'})-[r:KNOWS]->(b {even: false})", "k3_1", "RETURN a.name AS a")).isEmpty();
    assertSameAsFree("(a:Person)-[r:KNOWS]->(b:Person) WHERE a.even = false", "k3_1", "RETURN a.name AS a");
    assertSameAsFree("(a:Person)-[r:KNOWS]->(b:Person) WHERE b.even = true", "k3_1", "RETURN a.name AS a");
  }

  @Test
  void anEdgeThePatternRejectsProducesNoRow() {
    // wrong type
    assertThat(seeded("(a)-[r:LIVES_IN]->(b)", "k3_1", "RETURN a.name AS a")).isEmpty();
    // wrong direction against the labels: the edge goes p3 -> p4, never into a City
    assertThat(seeded("(a:Person)-[r:KNOWS]->(b:City)", "k3_1", "RETURN a.name AS a")).isEmpty();
    // wrong endpoint: the row already holds another vertex under b
    assertThat(rows("MATCH (z:Person {name: 'p5'}) MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH r, z "
        + "MATCH (a)-[r:KNOWS]->(z) RETURN a.name AS a", Map.of())).isEmpty();
    assertThat(rows("MATCH (z:Person {name: 'p4'}) MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH r, z "
        + "MATCH (a)-[r:KNOWS]->(z) RETURN a.name AS a", Map.of())).containsExactly("a=p3");
  }

  @Test
  void anOptionalMatchKeepsTheRowWhenThePatternRejectsTheEdge() {
    assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH r "
        + "OPTIONAL MATCH (a:City)-[r]->(b) RETURN r.uuid AS uuid, a AS a", Map.of())).containsExactly("uuid=k3_1,a=null");
    assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH r "
        + "OPTIONAL MATCH (a:Person)-[r]->(b) RETURN r.uuid AS uuid, a.name AS a", Map.of())).containsExactly("uuid=k3_1,a=p3");
  }

  @Test
  void aRelationshipBoundToNullMatchesNothing() {
    assertThat(rows("MATCH (c:City) OPTIONAL MATCH (c)-[r:KNOWS]->() WITH r "
        + "MATCH (a)-[r]->(b) RETURN a.name AS a", Map.of())).isEmpty();
  }

  @Test
  void aRelationshipDeletedSinceItWasBoundMatchesNothing() {
    database.transaction(() -> assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' DELETE r WITH r "
        + "MATCH (a)-[r]->(b) RETURN a.name AS a", Map.of())).isEmpty());
  }

  /**
   * A row can carry an image of the edge older than the transaction's: here the edge sits inside a collected list, which a later
   * SET through another variable does not refresh. The seeded hop must check and bind the transaction's current edge, as the walk
   * of the source's edge list did.
   */
  @Test
  void aSeededHopSeesTheEdgeAsTheTransactionLastWroteIt() {
    database.transaction(() -> assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' WITH collect(r) AS rs "
        + "MATCH ()-[x:KNOWS]->() WHERE x.uuid = 'k3_1' SET x.w = 5 WITH DISTINCT rs UNWIND rs AS r "
        + "MATCH (a)-[r:KNOWS {w: 5}]->(b) RETURN a.name AS a, r.w AS w", Map.of())).containsExactly("a=p3,w=5"));
  }

  @Test
  void aChainSeededFromItsFirstRelationshipMatchesAsWhenTheEdgeIsFree() {
    assertSameAsFree("(a:Person)-[r:KNOWS]->(b:Person)-[:LIVES_IN]->(c:City)", "k3_1",
        "RETURN a.name AS a, b.name AS b, c.name AS c");
    assertSameAsFree("(c:City)<-[:LIVES_IN]-(a:Person)-[r:KNOWS]->(b:Person)", "k3_1",
        "RETURN a.name AS a, b.name AS b, c.name AS c");
    assertSameAsFree("(x:Person)-[:KNOWS]->(a:Person)-[r:KNOWS]->(b:Person)", "k3_1",
        "RETURN x.name AS x, a.name AS a, b.name AS b ORDER BY x");
  }

  /** A subquery body reads the outer row's relationship as bound, so it is seeded from it the same way. */
  @Test
  void aSubqueryMatchOverTheOuterRelationshipIsSeededFromIt() {
    final Map<RID, Integer> reads = countKnowsReads(() -> rows(
        "MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' "
            + "CALL (r) { MATCH (a:Person)-[r]->(b:Person) RETURN a.name AS a, b.name AS b } RETURN a, b", Map.of()));
    assertThat(reads.values().stream().mapToInt(Integer::intValue).sum()).as("KNOWS edge reads of %d distinct edges",
        reads.size()).isLessThanOrEqualTo(2);

    assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' "
        + "CALL (r) { MATCH (a:Person)-[r]->(b:Person) RETURN a.name AS a, b.name AS b } RETURN a, b", Map.of()))
        .containsExactly("a=p3,b=p4");
    assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = 'k3_1' "
        + "RETURN EXISTS { MATCH (a:Person {name: 'p3'})-[r]->(b) } AS yes, EXISTS { MATCH (a:City)-[r]->(b) } AS no", Map.of()))
        .containsExactly("yes=true,no=false");
  }

  @Test
  void manyBoundRelationshipsFromAnUnwindAreEachMatchedOnce() {
    final List<String> keys = List.of("k1_1", "k2_2", "k3_3", "loop");
    assertThat(rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid IN $keys WITH collect(r) AS rs UNWIND rs AS r "
        + "MATCH (a)-[r]->(b) RETURN a.name AS a, b.name AS b, r.uuid AS uuid ORDER BY uuid", Map.of("keys", keys)))
        .containsExactly("a=p1,b=p2,uuid=k1_1", "a=p2,b=p4,uuid=k2_2", "a=p3,b=p6,uuid=k3_3", "a=p7,b=p7,uuid=loop");
  }

  private List<String> seeded(final String pattern, final String key, final String tail) {
    return rows("MATCH ()-[r:KNOWS]->() WHERE r.uuid = $key WITH r MATCH " + pattern + " " + tail, Map.of("key", key));
  }

  /** The seeded match answers what the same pattern answers with the edge free and pinned by its key afterwards. */
  private void assertSameAsFree(final String pattern, final String key, final String tail) {
    final String freePattern = pattern.contains(" WHERE ") ? pattern + " AND r.uuid = $key" : pattern + " WHERE r.uuid = $key";
    final List<String> free = rows("MATCH " + freePattern + " " + tail, Map.of("key", key));
    assertThat(free).as("the reference query must match something").isNotEmpty();
    assertThat(seeded(pattern, key, tail)).isEqualTo(free);
  }

  private Map<RID, Integer> countKnowsReads(final Supplier<List<String>> query) {
    final Map<RID, Integer> reads = new HashMap<>();
    final AfterRecordReadListener listener = record -> {
      reads.merge(record.getIdentity(), 1, Integer::sum);
      return record;
    };
    database.getSchema().getType("KNOWS").getEvents().registerListener(listener);
    try {
      assertThat(query.get()).isNotEmpty();
    } finally {
      database.getSchema().getType("KNOWS").getEvents().unregisterListener(listener);
    }
    return reads;
  }

  private List<String> rows(final String cypher, final Map<String, Object> params) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", cypher, new HashMap<>(params))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder line = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (!line.isEmpty())
            line.append(',');
          line.append(name).append('=').append(row.<Object>getProperty(name));
        }
        rows.add(line.toString());
      }
    }
    return rows;
  }
}
