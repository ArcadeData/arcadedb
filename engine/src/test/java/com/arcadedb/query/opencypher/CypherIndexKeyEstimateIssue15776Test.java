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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15776 (#13267, #13272): a seek of a NOTUNIQUE index is estimated from the entries a key holds in the index, not as
 * a tenth of its type. A MATCH that reads a value of the row is planned by the optimizer (#15778): the step plan of the same
 * shape is kept by a clause in front ({@link #STEPS}), after which the optimizer plans no MATCH.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherIndexKeyEstimateIssue15776Test extends TestHelper {
  private static final int ENTITIES = 2_000;
  private static final int EPISODES = 40;
  private static final int EDGES    = 3_000;
  /** A clause in front that keeps the statement on the step plan. */
  private static final String STEPS = LegacySteps.FIRST_CLAUSE;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Entity");
    database.command("sql", "CREATE VERTEX TYPE Episodic");
    database.command("sql", "CREATE EDGE TYPE MENTIONS");
    database.command("sql", "CREATE EDGE TYPE RELATES_TO");
    database.command("sql", "CREATE PROPERTY Entity.uuid STRING");
    database.command("sql", "CREATE PROPERTY Entity.shared STRING");
    database.command("sql", "CREATE PROPERTY RELATES_TO.group_id STRING");
    database.command("sql", "CREATE INDEX ON Entity (uuid) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Entity (shared) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON RELATES_TO (group_id) NOTUNIQUE");

    database.transaction(() -> {
      final List<MutableVertex> entities = new ArrayList<>(ENTITIES);
      for (int i = 0; i < ENTITIES; i++)
        entities.add(database.newVertex("Entity").set("uuid", "ent" + i).set("shared", "all").save());
      final List<MutableVertex> episodes = new ArrayList<>(EPISODES);
      for (int i = 0; i < EPISODES; i++)
        episodes.add(database.newVertex("Episodic").set("uuid", "ep" + i).save());
      for (int i = 0; i < EDGES; i++) {
        episodes.get(i % EPISODES).newEdge("MENTIONS", entities.get(i % ENTITIES));
        entities.get(i % ENTITIES).newEdge("RELATES_TO", entities.get((i + 1) % ENTITIES), "group_id", "g1", "uuid", "r" + i);
      }
    });
  }

  /** #13272: the one value of group_id holds every edge, so the endpoint pinned by uuid is the start. */
  @Test
  void aGroupPredicateDoesNotReplaceTheSeekOfAPinnedEndpoint() {
    final String query = "MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity) " //
        + "WHERE e.group_id IN $groups AND n.uuid = $source AND m.uuid = $target RETURN e.uuid AS uuid";
    final Map<String, Object> params = Map.of("groups", List.of("g1"), "source", "ent7", "target", "ent8");

    final String plan = explain(query, params);
    assertThat(plan).contains("NodeIndexSeek").doesNotContain("EdgeIndexSeek");
    assertThat(column(query, params, "uuid")).containsExactlyInAnyOrder("r7", "r2007");
  }

  /** #13267: the target label holds 50 times the vertices of the source label, each key one of them. */
  @Test
  void aUniquelyValuedKeyOfANotUniqueIndexIsTheStartWhateverTheSizeOfItsType() {
    final String query = "UNWIND $ids AS id MATCH (e:Episodic)-[:MENTIONS]->(n:Entity {uuid: id}) RETURN count(*) AS score, n.uuid AS uuid";
    final Map<String, Object> params = Map.of("ids", List.of("ent1", "ent2", "ent1500"));

    assertStartsAtEntity(explain(STEPS + query, params));
    assertThat(column(STEPS + query, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent2", "ent1500");

    // the optimizer seeks the key the row gives and expands from it
    assertThat(explain(query, params)).contains("Anchor: AnchorSelection{variable='n'").contains("IndexNestedLoopJoin(n:Entity)")
        .doesNotContain("NodeByLabelScan(e:Episodic)");
    assertThat(column(query, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent2", "ent1500");
  }

  /** #13267: a key pinned by an IN list of a known size reverses the hop too. */
  @Test
  void anInListParameterReversesTheHop() {
    final String query = "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) WHERE n.uuid IN $ids RETURN n.uuid AS uuid";
    final Map<String, Object> params = Map.of("ids", List.of("ent1", "ent2", "ent1500"));

    assertStartsAtEntity(explain(STEPS + query, params));
    assertThat(column(STEPS + query, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2", "ent1500");

    // the optimizer, after a WITH, starts from the seek of the list as well
    final String afterWith = "WITH 1 AS one " + query;
    assertThat(explain(afterWith, params)).contains("Anchor: AnchorSelection{variable='n'").contains("NodeIndexSeek(n:Entity)")
        .doesNotContain("NodeByLabelScan(e:Episodic)");
    assertThat(column(afterWith, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2", "ent1500");
  }

  /** A key every vertex of the target holds is no reason to start from the target. */
  @Test
  void aKeySharedByEveryVertexKeepsTheWrittenOrder() {
    final String query = "UNWIND ['all'] AS v MATCH (e:Episodic)-[:MENTIONS]->(n:Entity {shared: v}) RETURN count(*) AS c";

    final String plan = explain(STEPS + query, Map.of());
    assertThat(plan).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
    try (final ResultSet rs = database.query("opencypher", STEPS + query)) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(EDGES);
    }

    // nor for the optimizer, which would seek every vertex of the target per row instead of reading the source once
    assertThat(explain(query, Map.of())).contains("Anchor: AnchorSelection{variable='e'").contains("NodeByLabelScan(e:Episodic)")
        .doesNotContain("IndexNestedLoopJoin(n:Entity)");
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(EDGES);
    }
  }

  /** A key the row gives that pins one vertex of the target is still sought, whatever the size of the source. */
  @Test
  void aKeyOfOneVertexIsSoughtFromTheRow() {
    final String query = "UNWIND ['ent3'] AS v MATCH (e:Episodic)-[:MENTIONS]->(n:Entity {uuid: v}) RETURN e.uuid AS uuid";

    assertThat(explain(query, Map.of())).contains("IndexNestedLoopJoin(n:Entity)").doesNotContain("NodeByLabelScan(e:Episodic)");
    assertThat(column(query, Map.of(), "uuid")).containsExactlyInAnyOrder("ep3", "ep3");
  }

  /** A list only the execution can size keeps the written order. */
  @Test
  void anInListOfAnUnknownSizeKeepsTheWrittenOrder() {
    for (final String list : new String[] { "[x IN range(1, 2) | 'ent' + x]", "$map.ids" }) {
      final Map<String, Object> params = Map.of("map", Map.of("ids", List.of("ent1", "ent2")));
      final String query = "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) WHERE n.uuid IN " + list + " RETURN n.uuid AS uuid";

      assertThat(explain(STEPS + query, params)).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
      assertThat(column(STEPS + query, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2");
      // the optimizer seeks the list it evaluates once, and answers the same rows
      assertThat(column("WITH 1 AS one " + query, params, "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2");
    }
  }

  /** An array parameter is sought once per element, so a long one is no cheaper than the scan. */
  @Test
  void anArrayParameterCountsAsItsElements() {
    final String[] ids = new String[EPISODES + 1];
    for (int i = 0; i < ids.length; i++)
      ids[i] = "ent" + i;
    final String query = STEPS + "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) WHERE n.uuid IN $ids RETURN n.uuid AS uuid";

    assertThat(explain(query, Map.of("ids", ids))).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
  }

  /** A composite index answers no IN-list in the node step, so it is no reason to start from the target. */
  @Test
  void anInListOnACompositeIndexKeepsTheWrittenOrder() {
    database.command("sql", "CREATE VERTEX TYPE Pair");
    database.command("sql", "CREATE PROPERTY Pair.a INTEGER");
    database.command("sql", "CREATE PROPERTY Pair.b INTEGER");
    database.command("sql", "CREATE INDEX ON Pair (a, b) NOTUNIQUE");
    database.transaction(() -> {
      final MutableVertex episode = database.newVertex("Episodic").set("uuid", "pair").save();
      for (int i = 0; i < 100; i++)
        episode.newEdge("MENTIONS", database.newVertex("Pair").set("a", i).set("b", i).save());
    });
    final String query = "MATCH (e:Episodic)-[:MENTIONS]->(n:Pair) WHERE n.a IN [1] AND n.b IN [1] RETURN n.a AS a";

    assertThat(explain(STEPS + query, Map.of())).contains("MATCH NODE (e:Episodic)");
    assertThat(column(STEPS + query, Map.of(), "a")).containsExactly(1);

    // the optimizer seeks the IN-list on the leading key of the composite index, so the target is the start there
    final String afterWith = "WITH 1 AS one " + query;
    assertThat(explain(afterWith, Map.of())).contains("NodeIndexSeek(n:Pair) [index=Pair[a,b]");
    assertThat(column(afterWith, Map.of(), "a")).containsExactly(1);
  }

  /** The node step seeks an equality before an IN-list, so the reversal is costed with the index of the equality. */
  @Test
  void theReversalIsCostedWithTheIndexTheNodeStepSeeks() {
    final String query = STEPS + "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) "
        + "WHERE n.shared = 'all' AND n.uuid IN $ids RETURN n.uuid AS uuid";
    final Map<String, Object> params = Map.of("ids", List.of("ent1"));

    assertThat(explain(query, params)).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
    assertThat(column(query, params, "uuid")).containsExactly("ent1", "ent1");
  }

  /** The node step takes the IN-list of the fewest distinct keys, so repeated items are counted once. */
  @Test
  void theListOfTheFewestDistinctKeysIsTheOneCosted() {
    final String query = STEPS + "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) "
        + "WHERE n.uuid IN ['ent1', 'ent2'] AND n.shared IN ['all', 'all', 'all'] RETURN n.uuid AS uuid";

    assertThat(explain(query, Map.of())).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
    assertThat(column(query, Map.of(), "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2");
  }

  /** A text spelling a RID no id can hold equals no number: neither the planning nor the execution of a statement fails (#15795). */
  @Test
  void aRidTextNoIdCanEncodeMatchesNothing() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE PROPERTY N.num LONG");
    database.command("sql", "CREATE INDEX ON N (num) NOTUNIQUE");
    database.transaction(() -> {
      final MutableVertex episode = database.newVertex("Episodic").set("uuid", "epN").save();
      for (long i = 0; i < 5; i++)
        episode.newEdge("MENTIONS", database.newVertex("N").set("num", i).save());
    });

    for (final String rid : new String[] { "#99999999:0", "#2147483648:0" }) {
      final String query = "MATCH (e:Episodic)-[:MENTIONS]->(n:N) WHERE n.num IN ['" + rid + "'] RETURN n.num AS num";

      // a list of one key, which the node step seeks as any other
      assertThat(explain(STEPS + query, Map.of())).contains("MATCH NODE (n:N)");
      assertThat(explain("WITH 1 AS one " + query, Map.of())).contains("OPTIMIZED MATCH").contains("NodeIndexSeek(n:N)");

      final String mixed = query.replace("']", "', 3]");
      for (final String prefix : new String[] { "", STEPS, "WITH 1 AS one " }) {
        assertThat(column(prefix + query, Map.of(), "num")).as(prefix + query).isEmpty();
        assertThat(column(prefix + mixed, Map.of(), "num")).as(prefix + mixed).containsExactly(3L);
      }
    }
  }

  /** An element that is no key leaves the node step scanning, so it is no reason to start from the target. */
  @Test
  void anInListHoldingAListKeepsTheWrittenOrder() {
    final String query = STEPS + "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) WHERE n.uuid IN $ids RETURN n.uuid AS uuid";

    assertThat(explain(query, Map.of("ids", List.of(List.of("ent1"))))).contains("MATCH NODE (e:Episodic)")
        .doesNotContain("MATCH NODE (n:Entity)");
  }

  /** The node step seeks no OR of equalities, so it is no reason to start from the target. */
  @Test
  void anOrOfKeysKeepsTheWrittenOrder() {
    final String query = STEPS + "MATCH (e:Episodic)-[:MENTIONS]->(n:Entity) "
        + "WHERE n.uuid = 'ent1' OR n.uuid = 'ent2' RETURN n.uuid AS uuid";

    assertThat(explain(query, Map.of())).contains("MATCH NODE (e:Episodic)").doesNotContain("MATCH NODE (n:Entity)");
    assertThat(column(query, Map.of(), "uuid")).containsExactlyInAnyOrder("ent1", "ent1", "ent2", "ent2");
  }

  @Test
  void aSampleOfUncommittedEntriesIsNotCached() {
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.k INTEGER");
    database.command("sql", "CREATE INDEX ON U (k) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newVertex("U").set("k", i).save();
    });

    database.begin();
    database.command("sql", "UPDATE U SET k = 1");
    assertThat(rowsPerKey("U[k]", 1)).isEqualTo(100);
    database.rollback();

    assertThat(rowsPerKey("U[k]", 1)).isEqualTo(1);
  }

  @Test
  void theRowsOfAKeyAreReadFromTheIndex() {
    database.command("sql", "CREATE VERTEX TYPE K BUCKETS 4");
    for (final String property : new String[] { "one", "distinct", "five", "skewed", "uniq", "hashed" })
      database.command("sql", "CREATE PROPERTY K." + property + " INTEGER");
    database.command("sql", "CREATE INDEX ON K (one) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON K (distinct) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON K (five) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON K (skewed) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON K (uniq) UNIQUE");
    database.command("sql", "CREATE INDEX ON K (hashed) NOTUNIQUE_HASH");
    database.command("sql", "CREATE INDEX ON K (five, distinct) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < 2_000; i++)
        database.newVertex("K").set("one", 1).set("distinct", i).set("five", i / 5).set("skewed", i < 1_000 ? i : 5_000)
            .set("uniq", i).set("hashed", i).save();
    });

    assertThat(rowsPerKey("K[one]", 1)).isEqualTo(2_000);
    assertThat(rowsPerKey("K[distinct]", 1)).isEqualTo(1);
    assertThat(rowsPerKey("K[five]", 1)).isEqualTo(5);
    assertThat(rowsPerKey("K[uniq]", 1)).isEqualTo(1);
    // the large key at one end of the index is not hidden by the distinct ones at the other
    assertThat(rowsPerKey("K[skewed]", 1)).isGreaterThanOrEqualTo(256);
    // an index that cannot be walked in key order keeps the tenth of the type
    assertThat(rowsPerKey("K[hashed]", 1)).isEqualTo(200);
    assertThat(rowsPerKey("K[five,distinct]", 1)).isEqualTo(5);
    assertThat(rowsPerKey("K[five,distinct]", 2)).isEqualTo(1);
  }

  /** #16411: a key too large for the sample was taken for a tenth of the type, here a fifth of what each of the two holds. */
  @Test
  void anIndexOfFewLargeKeysIsNotTakenForASelectiveOne() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE PROPERTY N.x INTEGER");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE PROPERTY R.k INTEGER");
    database.command("sql", "CREATE INDEX ON N (x) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON R (k) NOTUNIQUE");
    database.transaction(() -> database.command("opencypher", "CREATE (b:N) WITH b UNWIND range(1, 560) AS i CREATE (a:N {x: 0}) "
        + "WITH a, b UNWIND range(1, 10) AS j CREATE (a)-[:R {k: j % 2}]->(b)"));

    assertThat(new StatisticsProvider((DatabaseInternal) database).estimateRowsPerKey("R[k]", 1, 5_600)).isBetween(2_500L, 3_100L);
    // a type that inherits the index has its share of the entries
    assertThat(new StatisticsProvider((DatabaseInternal) database).estimateRowsPerKey("R[k]", 1, 560)).isBetween(250L, 310L);

    final String match = "MATCH (a:N)-[r:R]->(b:N) WHERE a.x < 0 AND r.k IN [0, 1] RETURN a.x AS v";
    assertThat(explain(match, Map.of())).contains("NodeIndexRangeScan").doesNotContain("EdgeIndexSeek");
    assertThat(column(match, Map.of(), "v")).isEmpty();
    final String every = "MATCH (a:N)-[r:R]->(b:N) WHERE a.x < 1 AND r.k IN [0, 1] RETURN a.x AS v";
    assertThat(column(every, Map.of(), "v")).hasSize(5_600);

    // a relationship index that does find few is still the start
    database.command("sql", "CREATE PROPERTY R.id INTEGER");
    database.command("sql", "CREATE INDEX ON R (id) NOTUNIQUE");
    database.transaction(() -> database.command("opencypher", "MATCH (a:N)-[r:R]->(b:N) WITH r, id(r) AS i ORDER BY i "
        + "WITH collect(r) AS rels UNWIND range(0, size(rels) - 1) AS i WITH rels[i] AS r, i SET r.id = i"));
    assertThat(explain("MATCH (a:N)-[r:R]->(b:N) WHERE a.x < 1 AND r.id IN [0, 1] RETURN a.x AS v", Map.of())).contains("EdgeIndexSeek");
  }

  private long rowsPerKey(final String indexName, final int columns) {
    return new StatisticsProvider((DatabaseInternal) database).estimateRowsPerKey(indexName, columns, 2_000);
  }

  private static void assertStartsAtEntity(final String plan) {
    assertThat(plan).containsPattern("MATCH NODE \\(n:Entity\\)");
  }

  private String explain(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private List<Object> column(final String query, final Map<String, Object> params, final String name) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty(name));
      }
    }
    return values;
  }
}
