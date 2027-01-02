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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13688: {@code apoc.meta.data}, {@code apoc.schema.nodes}, {@code apoc.schema.properties.distinct} and {@code apoc.any.property},
 * which neo4j-graphrag's {@code get_structured_schema} (so langchain-neo4j's {@code Neo4jGraph} and the Text2Cypher retrievers) calls.
 * Every expectation was observed on Neo4j 5.26.33 with APOC on this very graph ({@code apoc.meta.data()} answered 18 rows); the
 * {@code left} and {@code right} of the degree graphs below on graphs built for the purpose.
 */
class Issue13688ApocMetaDataTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:Person {name: 'ann', age: 30, tags: ['x', 'y'], score: 1.5, ok: true}), (b:Person {name: 'bob'}), "
            + "(c:City {name: 'oslo'}), (d:Company {name: 'acme'}) "
            + "CREATE (a)-[:KNOWS {since: 2000, w: 0.5}]->(b), (a)-[:LIVES_IN]->(c), (b)-[:LIVES_IN]->(c), "
            + "(a)-[:WORKS_AT {role: 'x'}]->(d), (d)-[:LOCATED]->(c)").close());
    database.command("opencypher", "CREATE INDEX person_name FOR (n:Person) ON (n.name)").close();
  }

  @Test
  void metaDataAnswersTheEighteenRowsNeo4jAnswers() {
    final List<Map<String, Object>> rows = rows("CALL apoc.meta.data() YIELD label, property, count, unique, index, existence, type, array, "
        + "sample, left, right, other, otherLabels, elementType RETURN *");
    assertThat(rows).hasSize(18);

    // (elementType, label, property) -> type, as Neo4j types them
    final Map<String, String> types = new LinkedHashMap<>();
    for (final Map<String, Object> r : rows)
      types.put(r.get("elementType") + "/" + r.get("label") + "/" + r.get("property"), (String) r.get("type"));
    assertThat(types).containsExactlyInAnyOrderEntriesOf(Map.ofEntries(
        Map.entry("node/City/name", "STRING"), Map.entry("node/Company/name", "STRING"), Map.entry("node/Company/LOCATED", "RELATIONSHIP"),
        Map.entry("node/Person/KNOWS", "RELATIONSHIP"), Map.entry("node/Person/LIVES_IN", "RELATIONSHIP"),
        Map.entry("node/Person/WORKS_AT", "RELATIONSHIP"), Map.entry("node/Person/age", "INTEGER"), Map.entry("node/Person/name", "STRING"),
        Map.entry("node/Person/ok", "BOOLEAN"), Map.entry("node/Person/score", "FLOAT"), Map.entry("node/Person/tags", "LIST"),
        Map.entry("relationship/KNOWS/Person", "RELATIONSHIP"), Map.entry("relationship/KNOWS/since", "INTEGER"),
        Map.entry("relationship/KNOWS/w", "FLOAT"), Map.entry("relationship/LIVES_IN/Person", "RELATIONSHIP"),
        Map.entry("relationship/LOCATED/Company", "RELATIONSHIP"), Map.entry("relationship/WORKS_AT/Person", "RELATIONSHIP"),
        Map.entry("relationship/WORKS_AT/role", "STRING")));

    // a RELATIONSHIP row, under the start label and under the type: count = nodes with one leaving, left = the average on one of them (1 for each of them here)
    for (final String key : List.of("node/Person/LIVES_IN", "relationship/LIVES_IN/Person")) {
      final Map<String, Object> row = row(rows, key);
      assertThat(row.get("other")).isEqualTo(List.of("City"));
      assertThat(row.get("count")).isEqualTo(2L);
      assertThat(row.get("left")).isEqualTo(1L);
      assertThat(row.get("array")).isEqualTo(false);
      assertThat(row.get("sample")).isNull();
    }
    assertThat(row(rows, "node/Person/KNOWS").get("other")).isEqualTo(List.of("Person"));
    assertThat(row(rows, "node/Person/KNOWS").get("count")).isEqualTo(1L);
    assertThat(row(rows, "node/Person/WORKS_AT").get("other")).isEqualTo(List.of("Company"));
    assertThat(row(rows, "node/Company/LOCATED").get("other")).isEqualTo(List.of("City"));
    assertThat(row(rows, "relationship/LOCATED/Company").get("other")).isEqualTo(List.of("City"));

    // a property row: count, left, right 0, no end labels; the list is an array; the indexed property says so
    final Map<String, Object> tags = row(rows, "node/Person/tags");
    assertThat(tags.get("array")).isEqualTo(true);
    assertThat(tags.get("count")).isEqualTo(0L);
    assertThat(tags.get("other")).isEqualTo(List.of());
    assertThat(row(rows, "node/Person/name").get("index")).isEqualTo(true);
    assertThat(row(rows, "node/Person/age").get("index")).isEqualTo(false);
    assertThat(row(rows, "node/City/name").get("unique")).isEqualTo(false);
  }

  /**
   * {@code left} and {@code right} of a RELATIONSHIP row are the integer averages of the relationships of the type that leave and that
   * reach the examined start nodes (those with one leaving). The answers are Neo4j 5.26.33's for the same graphs.
   */
  @Test
  void leftAndRightAreTheAverageDegreesOfTheStartNodes() {
    // out degrees 5, 1, 1: count 3, array, left 7 / 3 = 2, right 0
    database.transaction(() -> database.command("opencypher",
        "CREATE (a0:Mqa)-[:MQR]->(:Mqz), (a0)-[:MQR]->(:Mqz), (a0)-[:MQR]->(:Mqz), (a0)-[:MQR]->(:Mqz), (a0)-[:MQR]->(:Mqz), "
            + "(a1:Mqa)-[:MQR]->(:Mqz), (a2:Mqa)-[:MQR]->(:Mqz)").close());
    // start nodes with one leaving each and in degrees 0, 0, 6: right 6 / 3 = 2
    database.transaction(() -> database.command("opencypher",
        "CREATE (b0:Mqb)-[:MQR]->(:Mqz), (b1:Mqb)-[:MQR]->(:Mqz), (b2:Mqb)-[:MQR]->(:Mqz), "
            + "(:Mqy)-[:MQR]->(b2), (:Mqy)-[:MQR]->(b2), (:Mqy)-[:MQR]->(b2), (:Mqy)-[:MQR]->(b2), (:Mqy)-[:MQR]->(b2), (:Mqy)-[:MQR]->(b2)").close());
    // a self loop: left 1, right 1
    database.transaction(() -> database.command("opencypher", "CREATE (c:Mqc)-[:MQR]->(c)").close());
    // a cycle between two labels: each label's row has left 1 and right 1
    database.transaction(() -> database.command("opencypher", "CREATE (d:Mqd)-[:MQR]->(e:Mqe)-[:MQR]->(d)").close());
    // a node that only receives the type is not examined for it: no row for its label
    final List<Map<String, Object>> rows = rows("CALL apoc.meta.data() YIELD label, property, count, type, array, left, right, other, elementType "
        + "WHERE type = 'RELATIONSHIP' AND elementType = 'node' RETURN *");

    assertThat(degreeRow(rows, "Mqa")).containsExactly(3L, true, 2L, 0L);
    assertThat(degreeRow(rows, "Mqb")).containsExactly(3L, false, 1L, 2L);
    assertThat(degreeRow(rows, "Mqc")).containsExactly(1L, false, 1L, 1L);
    assertThat(degreeRow(rows, "Mqd")).containsExactly(1L, false, 1L, 1L);
    assertThat(degreeRow(rows, "Mqe")).containsExactly(1L, false, 1L, 1L);
    assertThat(degreeRow(rows, "Mqy")).containsExactly(6L, false, 1L, 0L);
    assertThat(rows).noneMatch(r -> "Mqz".equals(r.get("label")));
  }

  private static List<Object> degreeRow(final List<Map<String, Object>> rows, final String label) {
    final Map<String, Object> row = rows.stream().filter(r -> label.equals(r.get("label")) && "MQR".equals(r.get("property"))).findFirst()
        .orElseThrow();
    return List.of(row.get("count"), row.get("array"), row.get("left"), row.get("right"));
  }

  @Test
  void theQueriesOfNeo4jGraphragReadTheirColumns() {
    // NODE_PROPERTIES_QUERY / REL_PROPERTIES_QUERY / REL_QUERY of neo4j_graphrag/schema.py
    final List<Map<String, Object>> nodeProps = rows("CALL apoc.meta.data({sample: 1000}) YIELD label, other, elementType, type, property "
        + "WHERE NOT type = 'RELATIONSHIP' AND elementType = 'node' AND NOT label IN ['_Bloom_Perspective_'] "
        + "WITH label AS nodeLabel, collect({property: property, type: type}) AS properties "
        + "RETURN {label: nodeLabel, properties: properties} AS output");
    assertThat(nodeProps).hasSize(3);
    final List<Map<String, Object>> rels = rows("CALL apoc.meta.data({sample: 1000}) YIELD label, other, elementType, type, property "
        + "WHERE type = 'RELATIONSHIP' AND elementType = 'node' UNWIND other AS other_node "
        + "RETURN {start: label, type: property, end: toString(other_node)} AS output ORDER BY output.type");
    assertThat(rels).extracting(r -> r.get("output")).containsExactly(
        Map.of("start", "Person", "type", "KNOWS", "end", "Person"), Map.of("start", "Person", "type", "LIVES_IN", "end", "City"),
        Map.of("start", "Company", "type", "LOCATED", "end", "City"), Map.of("start", "Person", "type", "WORKS_AT", "end", "Company"));
    final List<Map<String, Object>> relProps = rows("CALL apoc.meta.data({sample: 1000}) YIELD label, other, elementType, type, property "
        + "WHERE NOT type = 'RELATIONSHIP' AND elementType = 'relationship' RETURN label, property, type ORDER BY label, property");
    assertThat(relProps).hasSize(3);
  }

  @Test
  void schemaNodesListsTheIndexesOfALabel() {
    final List<Map<String, Object>> rows = rows("CALL apoc.schema.nodes() YIELD name, label, properties, status, type, size, valuesSelectivity RETURN *");
    assertThat(rows).hasSize(1);
    final Map<String, Object> index = rows.getFirst();
    assertThat(index.get("name")).isEqualTo(":Person(name)");
    assertThat(index.get("label")).isEqualTo("Person");
    assertThat(index.get("properties")).isEqualTo(List.of("name"));
    assertThat(index.get("status")).isEqualTo("ONLINE");
    assertThat(index.get("type")).isEqualTo("RANGE");
    assertThat(((Number) index.get("size")).longValue()).isEqualTo(2L);
    assertThat(((Number) index.get("valuesSelectivity")).doubleValue()).isEqualTo(1.0d);
    assertThat(rows("CALL apoc.schema.nodes({labels: ['City']}) YIELD label RETURN label")).isEmpty();
  }

  @Test
  void distinctValuesAreReadFromTheIndex() {
    assertThat(rows("CALL apoc.schema.properties.distinct('Person', 'name') YIELD value RETURN value").getFirst().get("value"))
        .isEqualTo(List.of("ann", "bob"));
    // no index over it: an empty list, as in APOC
    assertThat(rows("CALL apoc.schema.properties.distinct('Person', 'age') YIELD value RETURN value").getFirst().get("value"))
        .isEqualTo(List.of());
    assertThat(rows("CALL apoc.schema.properties.distinct('Nope', 'age') YIELD value RETURN value").getFirst().get("value"))
        .isEqualTo(List.of());
  }

  @Test
  void anyPropertyReadsNodesRelationshipsMapsAndTheVirtualRelationshipsOfMetaGraph() {
    assertThat(rows("MATCH (n:Person {name: 'ann'}) RETURN apoc.any.property(n, 'age') AS a, apoc.any.property(n, 'nope') AS b, "
        + "apoc.any.property(n, null) AS c").getFirst()).containsEntry("a", 30L).containsEntry("b", null).containsEntry("c", null);
    assertThat(rows("MATCH ()-[r:KNOWS]->() RETURN apoc.any.property(r, 'since') AS a").getFirst().get("a")).isEqualTo(2000L);
    assertThat(rows("RETURN apoc.any.property({a: 1}, 'a') AS a, apoc.any.property(null, 'a') AS b, apoc.any.property(5, 'a') AS c").getFirst())
        .containsEntry("a", 1L).containsEntry("b", null).containsEntry("c", null);

    // SCHEMA_COUNTS_QUERY of neo4j_graphrag/schema.py
    final Map<String, Object> counts = rows("CALL apoc.meta.graph({sample: 1000, maxRels: 100}) YIELD nodes, relationships "
        + "RETURN nodes, [rel IN relationships | {name: apoc.any.property(rel, 'type'), count: apoc.any.property(rel, 'count')}] AS relationships")
        .getFirst();
    @SuppressWarnings("unchecked") final List<Map<String, Object>> relationships = (List<Map<String, Object>>) counts.get("relationships");
    assertThat(relationships).extracting(r -> r.get("name")).containsExactlyInAnyOrder("KNOWS", "LIVES_IN", "LOCATED", "WORKS_AT");
    assertThat(relationships).filteredOn(r -> "LIVES_IN".equals(r.get("name"))).extracting(r -> ((Number) r.get("count")).longValue())
        .containsExactly(2L);
  }

  private static Map<String, Object> row(final List<Map<String, Object>> rows, final String key) {
    for (final Map<String, Object> r : rows)
      if ((r.get("elementType") + "/" + r.get("label") + "/" + r.get("property")).equals(key))
        return r;
    throw new AssertionError("no row " + key);
  }

  private List<Map<String, Object>> rows(final String statement) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", statement)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final Map<String, Object> row = new LinkedHashMap<>(r.toMap());
        row.replaceAll((k, v) -> v instanceof Integer i ? Long.valueOf(i) : v);
        rows.add(row);
      }
    }
    return rows;
  }
}
