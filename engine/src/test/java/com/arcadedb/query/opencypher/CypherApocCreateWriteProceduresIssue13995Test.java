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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13995: the {@code apoc.create.*} write procedures (node, nodes, relationship, setProperty, setProperties, removeProperties, the Rel variants,
 * addLabels, removeLabels, setLabels). The expected answers were read from a live Neo4j 5.26.33 with APOC. The label procedures leave the variable the call
 * was handed pointing at the live node, as LlamaIndex's {@code upsert_nodes} needs.
 */
class CypherApocCreateWriteProceduresIssue13995Test extends TestHelper {
  @Test
  void nodeAndNodesCreateNodesWithTheLabelsAndProperties() {
    assertThat(column("CALL apoc.create.node(['ACA', 'ACB'], {a: 1, n: null}) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACA", "ACB"));
    assertThat(column("MATCH (n:ACA) RETURN n.a AS v")).containsExactly(1L);
    assertThat(column("CALL apoc.create.nodes(['ACC'], [{a: 2}, {a: 3}]) YIELD node RETURN node.a AS v ORDER BY v")).containsExactly(2L, 3L);
    assertThat(column("CALL apoc.create.node([], {a: 9}) YIELD node RETURN size(labels(node)) AS v")).containsExactly(0L);
  }

  @Test
  void relationshipCreatesAnEdgeWithItsProperties() {
    database.command("opencypher", "CREATE (:ACA {a: 1}), (:ACA {a: 2})").close();
    assertThat(column("MATCH (a:ACA {a: 1}), (b:ACA {a: 2}) CALL apoc.create.relationship(a, 'ACR', {w: 1, z: null}, b) YIELD rel RETURN type(rel) + toString(rel.w) AS v"))
        .containsExactly("ACR1");
    assertThat(column("MATCH (:ACA {a: 1})-[r:ACR]->(:ACA {a: 2}) RETURN count(r) AS v")).containsExactly(1L);
  }

  @Test
  void propertyProceduresSetRemoveAndTakeAListOfNodes() {
    database.command("opencypher", "CREATE (:ACA {a: 1, x: 1}), (:ACA {a: 2, x: 2})").close();
    assertThat(column("MATCH (n:ACA) WITH collect(n) AS ns CALL apoc.create.setProperty(ns, 'k', 5) YIELD node RETURN node.k AS v")).containsExactly(5L, 5L);
    assertThat(column("MATCH (n:ACA {a: 1}) CALL apoc.create.setProperties(n, ['y', 'z'], [7, 'q']) YIELD node RETURN node.y AS v")).containsExactly(7L);
    assertThat(column("MATCH (n:ACA {a: 1}) RETURN n.z AS v")).containsExactly("q");
    assertThat(column("MATCH (n:ACA {a: 1}) CALL apoc.create.removeProperties(n, ['x', 'y']) YIELD node RETURN node.x AS v")).containsExactly((Object) null);
    assertThat(column("MATCH (n:ACA {a: 1}) RETURN n.y AS v")).containsExactly((Object) null);
    // a null value removes the property
    assertThat(column("MATCH (n:ACA {a: 1}) CALL apoc.create.setProperty(n, 'z', null) YIELD node RETURN node.z AS v")).containsExactly((Object) null);
    assertThat(column("MATCH (n:ACA {a: 2}) RETURN n.x AS v")).containsExactly(2L);
  }

  @Test
  void relPropertyProceduresWriteRelationships() {
    database.command("opencypher", "CREATE (:ACA {a: 1})-[:ACR {w: 1}]->(:ACA {a: 2})").close();
    assertThat(column("MATCH ()-[r:ACR]->() CALL apoc.create.setRelProperty(r, 'q', 9) YIELD rel RETURN rel.q AS v")).containsExactly(9L);
    assertThat(column("MATCH ()-[r:ACR]->() CALL apoc.create.setRelProperties(r, ['p1', 'p2'], [1, 2]) YIELD rel RETURN rel.p2 AS v")).containsExactly(2L);
    assertThat(column("MATCH ()-[r:ACR]->() CALL apoc.create.removeRelProperties(r, ['w', 'q']) YIELD rel RETURN rel.w AS v")).containsExactly((Object) null);
    assertThat(column("MATCH ()-[r:ACR]->() RETURN r.p1 AS v")).containsExactly(1L);
  }

  @Test
  void labelProceduresChangeTheLabelsOfTheNode() {
    database.command("opencypher", "CREATE (:ACA {a: 1})").close();
    assertThat(column("MATCH (n:ACA) CALL apoc.create.addLabels(n, ['ACB', 'ACC']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACA", "ACB", "ACC"));
    assertThat(column("MATCH (n:ACB) RETURN n.a AS v")).containsExactly(1L);
    assertThat(column("MATCH (n:ACA) CALL apoc.create.removeLabels(n, ['ACC', 'NotThere']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACA", "ACB"));
    assertThat(column("MATCH (n:ACA) CALL apoc.create.setLabels(n, ['ACA', 'ACD']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACA", "ACD"));
    assertThat(column("MATCH (n:ACD) RETURN count(n) AS v")).containsExactly(1L);
    assertThat(column("MATCH (n:ACB) RETURN count(n) AS v")).containsExactly(0L);
    // the variable the call was handed reads the new labels in the same statement
    assertThat(column("MATCH (n:ACA) WITH n CALL apoc.create.addLabels(n, ['ACZ']) YIELD node WITH n, node RETURN apoc.coll.sort(labels(n)) AS v")).containsExactly(List.of("ACA", "ACD", "ACZ"));
    assertThat(column("MATCH (n:ACZ) WITH n CALL apoc.create.removeLabels(n, ['ACZ']) YIELD node WITH n, node RETURN apoc.coll.sort(labels(n)) AS v")).containsExactly(List.of("ACA", "ACD"));
    // a label the node has adds nothing; the edges of the node come along
    assertThat(column("MATCH (n:ACA) CALL apoc.create.addLabels(n, ['ACA']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACA", "ACD"));
  }

  @Test
  void theVariableTheCallWasHandedKeepsNamingTheNodeLikeLlamaIndexUpsert() {
    database.command("opencypher", "CREATE (:Chunk {id: 'c'})").close();
    // upsert_nodes: MERGE, SET, addLabels, then a write and an edge on the same variable
    assertThat(column("""
        UNWIND [{id: 'x', label: 'PERSON', name: 'Ann'}] AS row
        MERGE (e:`__Node__` {id: row.id})
        SET e.name = row.name
        WITH e, row
        CALL apoc.create.addLabels(e, [row.label]) YIELD node
        WITH e, row
        SET e.embedding = [1.0, 2.0]
        WITH e
        MATCH (c:Chunk {id: 'c'})
        MERGE (e)<-[:MENTIONS]-(c)
        SET e.after = 1
        RETURN apoc.coll.sort(labels(e)) AS v""")).containsExactly(List.of("PERSON", "__Node__"));
    assertThat(column("MATCH (e:PERSON)<-[:MENTIONS]-(:Chunk) RETURN e.name + ':' + toString(e.after) + ':' + toString(size(e.embedding)) AS v")).containsExactly("Ann:1:2");
    assertThat(column("MATCH (e:`__Node__`) RETURN count(e) AS v")).containsExactly(1L);
  }

  @Test
  void refusalsNameTheProblem() {
    database.command("opencypher", "CREATE (:ACA {a: 1})-[:ACR]->(:ACA {a: 2})").close();
    assertThatThrownBy(() -> column("MATCH ()-[r:ACR]->() CALL apoc.create.setProperty(r, 'k', 1) YIELD node RETURN node AS v")).hasMessageContaining("expected a node");
    assertThatThrownBy(() -> column("MATCH (n:ACA {a: 1}) CALL apoc.create.setRelProperty(n, 'k', 1) YIELD rel RETURN rel AS v")).hasMessageContaining("expected a relationship");
    assertThatThrownBy(() -> column("MATCH (n:ACA {a: 1}) CALL apoc.create.setProperties(n, ['a', 'b'], [1]) YIELD node RETURN node AS v")).hasMessageContaining("same size");
    assertThatThrownBy(() -> column("MATCH (n:ACA {a: 1}) CALL apoc.create.addLabels(n, [1]) YIELD node RETURN node AS v")).hasMessageContaining("string");
    assertThatThrownBy(() -> column("MATCH (n:ACA {a: 1}) CALL apoc.create.addLabels(n, 'ACB') YIELD node RETURN node AS v")).hasMessageContaining("list of strings");
    assertThatThrownBy(() -> column("CALL apoc.create.addLabels(null, ['ACB']) YIELD node RETURN node AS v")).hasMessageContaining("null");
    assertThatThrownBy(() -> column("MATCH (n:ACA {a: 1}) CALL apoc.create.setProperty(n, 'k', {m: 1}) YIELD node RETURN node AS v")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void setLabelsKeepsTheLabelsTheRequestedOnesInherit() {
    database.getSchema().createVertexType("ACP");
    database.getSchema().createVertexType("ACDev").addSuperType("ACP");
    database.command("opencypher", "CREATE (:ACDev {a: 1})").close();
    // the node answers to ACDev and ACP; asking for ['ACDev'] leaves it as it is instead of trying to drop the inherited ACP
    assertThat(column("MATCH (n:ACDev) CALL apoc.create.setLabels(n, ['ACDev']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACDev", "ACP"));
    assertThat(column("MATCH (n:ACDev) CALL apoc.create.setLabels(n, ['ACDev', 'ACX']) YIELD node RETURN apoc.coll.sort(labels(node)) AS v")).containsExactly(List.of("ACDev", "ACP", "ACX"));
  }

  private List<Object> column(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.stream().map(row -> {
        final Object v = row.getProperty("v");
        return v instanceof Integer i ? (Object) i.longValue() : v;
      }).toList();
    }
  }
}
