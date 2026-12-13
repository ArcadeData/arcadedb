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
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code db.index.vector.queryRelationships}: the Neo4j procedure that searches a vector index over a relationship type.
 * ArcadeDB could create such an index and answer it through {@code db.index.vector.queryNodes}, but had no procedure that
 * yields the relationships as relationships, so a vector index over the facts of a knowledge graph could not be read the
 * way {@code db.index.fulltext.queryRelationships} reads a full-text one.
 */
class CypherVectorQueryRelationshipsTest extends TestHelper {
  private static final int DIMENSIONS = 16;
  private static final int EDGES      = 100;
  private static final int GROUPS     = 20;

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Entity IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY Entity.id IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY Entity.embedding IF NOT EXISTS ARRAY_OF_FLOATS");
      database.command("sql", "CREATE EDGE TYPE RELATES_TO IF NOT EXISTS");
      database.command("sql", "CREATE EDGE TYPE OTHER IF NOT EXISTS");
      database.command("sql", "CREATE PROPERTY RELATES_TO.uuid IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY RELATES_TO.grp IF NOT EXISTS STRING");
      database.command("sql", "CREATE PROPERTY RELATES_TO.fact_embedding IF NOT EXISTS ARRAY_OF_FLOATS");
      database.command("sql", """
          CREATE INDEX IF NOT EXISTS ON RELATES_TO (fact_embedding) LSM_VECTOR
          METADATA {
            dimensions: 16,
            similarity: 'COSINE',
            idPropertyName: 'uuid'
          }""");
      database.command("sql", """
          CREATE INDEX IF NOT EXISTS ON Entity (embedding) LSM_VECTOR
          METADATA {
            dimensions: 16,
            similarity: 'COSINE',
            idPropertyName: 'id'
          }""");
    });

    database.transaction(() -> {
      final MutableVertex source = database.newVertex("Entity").set("id", "a").set("embedding", vector(0)).save();
      final MutableVertex target = database.newVertex("Entity").set("id", "b").set("embedding", vector(1)).save();
      for (int i = 0; i < EDGES; i++)
        source.newEdge("RELATES_TO", target).set("uuid", "e" + i).set("grp", "g" + (i % GROUPS))
            .set("fact_embedding", vector(i)).save();
    });
  }

  /** The nearest relationship comes first, with the full score of an identical vector, and each is a distinct edge. */
  @Test
  void yieldsTheNearestRelationshipsNearestFirst() {
    final List<Result> rows = query(
        "CALL db.index.vector.queryRelationships('RELATES_TO[fact_embedding]', 5, $v) YIELD relationship AS r, score "
            + "RETURN r.uuid AS uuid, score AS score", Map.of("v", vector(3)));

    assertThat(rows).hasSize(5);
    assertThat(rows.getFirst().<String>getProperty("uuid")).isEqualTo("e3");
    assertThat(rows.getFirst().<Number>getProperty("score").doubleValue()).isEqualTo(1.0, Offset.offset(1e-5));
    assertThat(new LinkedHashSet<>(uuids(rows))).as("rows %s must be distinct relationships", uuids(rows)).hasSize(5);
    for (int i = 1; i < rows.size(); i++)
      assertThat(rows.get(i).<Number>getProperty("score").doubleValue())
          .isLessThanOrEqualTo(rows.get(i - 1).<Number>getProperty("score").doubleValue());
  }

  /** What is yielded is a relationship: its endpoints can be read, which a bare record could not offer. */
  @Test
  void theYieldedRelationshipKnowsItsEndpoints() {
    final List<Result> rows = query(
        "CALL db.index.vector.queryRelationships('RELATES_TO[fact_embedding]', 1, $v) YIELD relationship AS r "
            + "RETURN startNode(r).id AS source, endNode(r).id AS target", Map.of("v", vector(3)));

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<String>getProperty("source")).isEqualTo("a");
    assertThat(rows.getFirst().<String>getProperty("target")).isEqualTo("b");
  }

  /**
   * The relationship the search loaded is the one yielded: looking its RID up again read every edge twice, and an edge deleted
   * between the two reads failed outside the search's handling of a record gone.
   */
  @Test
  void aYieldedRelationshipIsReadOnce() {
    final Map<RID, Integer> reads = new HashMap<>();
    final AfterRecordReadListener listener = record -> {
      reads.merge(record.getIdentity(), 1, Integer::sum);
      return record;
    };
    database.getSchema().getType("RELATES_TO").getEvents().registerListener(listener);
    try {
      final String call = "CALL db.index.vector.queryRelationships('RELATES_TO[fact_embedding]', 5, $v) YIELD relationship AS r RETURN r.uuid AS uuid";
      // the first search builds the index graph, which reads the edges: the one that follows reads only the 5 it answers
      query(call, Map.of("v", vector(3)));
      reads.clear();

      assertThat(query(call, Map.of("v", vector(3)))).hasSize(5);
      assertThat(reads).hasSize(5).allSatisfy((rid, count) -> assertThat(count).as("reads of %s", rid).isEqualTo(1));
    } finally {
      database.getSchema().getType("RELATES_TO").getEvents().unregisterListener(listener);
    }
  }

  /**
   * The {@code where} option is applied by the index while it walks. Asking for as many rows as the group holds, with a query
   * vector nearest to another group, only comes back full if the filter is a pre-filter: a top k cut down afterwards would hold
   * rows of the other groups and leave the group short.
   */
  @Test
  void theWhereOptionFiltersDuringTheSearchNotAfterIt() {
    final List<Result> rows = query(
        "CALL db.index.vector.queryRelationships('RELATES_TO[fact_embedding]', 5, $v, {where: {grp: 'g3'}}) "
            + "YIELD relationship AS r RETURN r.uuid AS uuid, r.grp AS grp", Map.of("v", vector(0)));

    assertThat(rows).hasSize(EDGES / GROUPS);
    assertThat(rows).allSatisfy(row -> assertThat(row.<String>getProperty("grp")).isEqualTo("g3"));
  }

  /** An index over a vertex type is refused, and the message says which procedure answers it. */
  @Test
  void anIndexOverAVertexTypeIsRefused() {
    assertThatThrownBy(() -> query(
        "CALL db.index.vector.queryRelationships('Entity[embedding]', 5, $v) YIELD relationship AS r RETURN r",
        Map.of("v", vector(0))))
        .hasMessageContaining("node type 'Entity'")
        .hasMessageContaining("db.index.vector.queryNodes()");
  }

  /**
   * The Cypher 25 {@code SEARCH} clause binds a relationship variable of its {@code MATCH}: the k nearest relationships of the
   * index, each with its score, and the pattern's endpoints read off them. Until this the clause refused anything but a node
   * variable, so a vector index over the facts of a graph could not be read the way the standard says to read one.
   */
  @Test
  void theSearchClauseBindsARelationshipVariable() {
    final List<Result> rows = query(
        "MATCH (a:Entity)-[r:RELATES_TO]->(b:Entity) "
            + "SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) SCORE AS s "
            + "RETURN r.uuid AS uuid, s AS score, a.id AS source, b.id AS target ORDER BY s DESC",
        Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3)));

    assertThat(rows).hasSize(5);
    assertThat(rows.getFirst().<String>getProperty("uuid")).isEqualTo("e3");
    assertThat(rows.getFirst().<Number>getProperty("score").doubleValue()).isEqualTo(1.0, Offset.offset(1e-5));
    assertThat(rows).allSatisfy(row -> {
      assertThat(row.<String>getProperty("source")).isEqualTo("a");
      assertThat(row.<String>getProperty("target")).isEqualTo("b");
    });
    assertThat(new LinkedHashSet<>(uuids(rows))).as("rows %s must be distinct relationships", uuids(rows)).hasSize(5);
  }

  /**
   * The {@code MATCH} a {@code SEARCH} binds a relationship of starts from the ends of each relationship found (issue #14347): it
   * used to scan every {@code Entity} for each of them and read all the source's relationships to find the one the row holds,
   * so every relationship of the source was read once per row.
   */
  @Test
  void theSearchClauseMatchReadsNoRelationshipBeyondTheOnesFound() {
    final Map<RID, Integer> reads = new HashMap<>();
    final AfterRecordReadListener listener = record -> {
      reads.merge(record.getIdentity(), 1, Integer::sum);
      return record;
    };
    final String search = "MATCH (a:Entity)-[r:RELATES_TO]->(b:Entity) SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) "
        + "RETURN r.uuid AS uuid, a.id AS source, b.id AS target";
    final Map<String, Object> params = Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3));
    database.getSchema().getType("RELATES_TO").getEvents().registerListener(listener);
    try {
      // the first search builds the index graph, which reads the edges: the one that follows reads only the 5 it answers
      query(search, params);
      reads.clear();

      final List<Result> rows = query(search, params);
      assertThat(rows).hasSize(5).allSatisfy(row -> {
        assertThat(row.<String>getProperty("source")).isEqualTo("a");
        assertThat(row.<String>getProperty("target")).isEqualTo("b");
      });
      assertThat(reads).hasSize(5).allSatisfy((rid, count) -> assertThat(count).as("reads of %s", rid).isEqualTo(1));
    } finally {
      database.getSchema().getType("RELATES_TO").getEvents().unregisterListener(listener);
    }
  }

  /** The search's own {@code WHERE} is tested by the index on each candidate, as it is for a node. */
  @Test
  void theSearchClauseWhereFiltersARelationshipVariableDuringTheSearch() {
    final List<Result> rows = query(
        "MATCH (a:Entity)-[r:RELATES_TO]->(b:Entity) "
            + "SEARCH r IN (VECTOR INDEX $idx FOR $v WHERE r.grp = 'g3' LIMIT 5) "
            + "RETURN r.uuid AS uuid, r.grp AS grp",
        Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(0)));

    assertThat(rows).hasSize(EDGES / GROUPS);
    assertThat(rows).allSatisfy(row -> assertThat(row.<String>getProperty("grp")).isEqualTo("g3"));
  }

  /**
   * The search runs in front of the MATCH, so the relationships it binds are only candidates: the pattern still decides. An
   * endpoint the relationship does not have, or a type it is not, leaves no row rather than a relationship the pattern
   * excludes.
   */
  @Test
  void theMatchPatternStillRestrictsTheRelationshipTheSearchBound() {
    final Map<String, Object> params = Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3));

    // every relationship runs from a to b, so none starts at b
    assertThat(query("MATCH (a:Entity {id: 'b'})-[r:RELATES_TO]->(b:Entity) "
        + "SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) RETURN r.uuid AS uuid", params)).isEmpty();
    // and none is of another type, one the schema does declare, so it is the type test that refuses them
    assertThat(query("MATCH (a:Entity)-[r:OTHER]->(b:Entity) "
        + "SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) RETURN r.uuid AS uuid", params)).isEmpty();
  }

  /**
   * A relationship of a {@code shortestPath()} is refused: the step that finds the path keeps the row's bindings and would carry
   * the relationship the search bound (here {@code e3}, from a to b) beside a path from c to d that does not use it.
   */
  @Test
  void theSearchClauseRefusesARelationshipOfAShortestPath() {
    database.transaction(() -> {
      final MutableVertex c = database.newVertex("Entity").set("id", "c").set("embedding", vector(2)).save();
      final MutableVertex d = database.newVertex("Entity").set("id", "d").set("embedding", vector(4)).save();
      c.newEdge("RELATES_TO", d).set("uuid", "cd").set("grp", "gx").set("fact_embedding", vector(5)).save();
    });

    assertThatThrownBy(() -> query(
        "MATCH shortestPath((x:Entity {id: 'c'})-[r:RELATES_TO]->(y:Entity {id: 'd'})) "
            + "SEARCH r IN (VECTOR INDEX $idx FOR $v WHERE r.uuid = 'e3' LIMIT 5) RETURN r.uuid AS uuid, x.id AS x, y.id AS y",
        Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3))))
        .hasMessageContaining("shortestPath");
  }

  /** A relationship variable cannot be bound by an index over a vertex type: it would be rebound to every edge. */
  @Test
  void theSearchClauseRefusesAVertexIndexForARelationshipVariable() {
    assertThatThrownBy(() -> query(
        "MATCH (a:Entity)-[r:RELATES_TO]->(b:Entity) SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) RETURN r.uuid AS uuid",
        Map.of("idx", "Entity[embedding]", "v", vector(3))))
        .hasMessageContaining("node type 'Entity'");
  }

  /** A variable that is neither a node nor a (single) relationship of the pattern is still refused. */
  @Test
  void theSearchClauseStillRefusesAVariableThePatternDoesNotBind() {
    assertThatThrownBy(() -> query(
        "MATCH (a:Entity)-[r:RELATES_TO]->(b:Entity) SEARCH x IN (VECTOR INDEX $idx FOR $v LIMIT 5) RETURN r",
        Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3))))
        .hasMessageContaining("must be a node or relationship variable");
  }

  /** A variable-length relationship binds a list of relationships, which one search cannot bind. */
  @Test
  void theSearchClauseRefusesAVariableLengthRelationship() {
    assertThatThrownBy(() -> query(
        "MATCH (a:Entity)-[r:RELATES_TO*1..2]->(b:Entity) SEARCH r IN (VECTOR INDEX $idx FOR $v LIMIT 5) RETURN r",
        Map.of("idx", "RELATES_TO[fact_embedding]", "v", vector(3))))
        .hasMessageContaining("must be a node or relationship variable");
  }

  private List<Result> query(final String cypher, final Map<String, Object> params) {
    final Map<String, Object> copy = new HashMap<>(params);
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher, copy)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private static List<String> uuids(final List<Result> rows) {
    return rows.stream().map(row -> row.<String>getProperty("uuid")).toList();
  }

  private static float[] vector(final int i) {
    final float[] v = new float[DIMENSIONS];
    v[i % DIMENSIONS] = 1.0f;
    v[(i + 1) % DIMENSIONS] = 0.1f + (i % 7) * 0.01f;
    v[(i + 2) % DIMENSIONS] = 0.05f + (i % 5) * 0.02f;
    return v;
  }
}
