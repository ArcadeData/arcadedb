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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

;

/**
 * Tests for SET clause in OpenCypher queries.
 */
public class OpenCypherSetTest {
  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/testopencypher-set").create();

    // Create schema
    database.getSchema().createVertexType("Person");
    database.getSchema().createVertexType("Company");
    database.getSchema().createEdgeType("WORKS_AT");
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void setSingleProperty() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Alice', age: 30})"));

    // Update age
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Alice'}) SET n.age = 31 RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat(((Number) v.get("age")).intValue()).isEqualTo(31);
    });

    // Verify persistence
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'Alice'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat(((Number) v.get("age")).intValue()).isEqualTo(31);
  }

  @Test
  void setMultipleProperties() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Bob', age: 25})"));

    // Update multiple properties
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Bob'}) SET n.age = 26, n.city = 'NYC' RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat(((Number) v.get("age")).intValue()).isEqualTo(26);
      assertThat((String) v.get("city")).isEqualTo("NYC");
    });

    // Verify persistence
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'Bob'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat(((Number) v.get("age")).intValue()).isEqualTo(26);
    assertThat((String) v.get("city")).isEqualTo("NYC");
  }

  @Test
  void setWithWhere() {
    // Create multiple people
    database.transaction(() -> {
      database.command("opencypher", "CREATE (a:Person {name: 'Alice', age: 30})");
      database.command("opencypher", "CREATE (b:Person {name: 'Bob', age: 25})");
      database.command("opencypher", "CREATE (c:Person {name: 'Charlie', age: 35})");
    });

    // Update all people over 30
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person) WHERE n.age > 30 SET n.senior = true RETURN n");

      int count = 0;
      while (result.hasNext()) {
        final Vertex v = (Vertex) result.next().toElement();
        assertThat((Boolean) v.get("senior")).isTrue();
        count++;
      }
      assertThat(count).isEqualTo(1); // Only Charlie
    });

    // Verify only Charlie has senior flag
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person) RETURN n ORDER BY n.age");
    int seniorCount = 0;
    while (verify.hasNext()) {
      final Vertex v = (Vertex) verify.next().toElement();
      if (v.get("senior") != null && (Boolean) v.get("senior")) {
        seniorCount++;
      }
    }
    assertThat(seniorCount).isEqualTo(1);
  }

  @Test
  void setStringValue() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Alice'})"));

    // Set string property
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Alice'}) SET n.email = 'alice@example.com' RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat((String) v.get("email")).isEqualTo("alice@example.com");
    });
  }

  @Test
  void setNumericValue() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Bob'})"));

    // Set numeric properties
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Bob'}) SET n.age = 42, n.salary = 75000.50 RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat(((Number) v.get("age")).intValue()).isEqualTo(42);
      assertThat((Double) v.get("salary")).isEqualTo(75000.50);
    });
  }

  @Test
  void setBooleanValue() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Charlie'})"));

    // Set boolean property
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Charlie'}) SET n.active = true RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat((Boolean) v.get("active")).isTrue();
    });

    // Update to false
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'Charlie'}) SET n.active = false RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat((Boolean) v.get("active")).isFalse();
    });
  }

  @Test
  void setNullValue() {
    // Create a person with age
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'David', age: 30})"));

    // Set age to null (remove property)
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person {name: 'David'}) SET n.age = null RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat(v.get("age")).isNull();
    });

    // Verify property is null
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'David'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat(v.get("age")).isNull();
  }

  @Test
  void setOnMultipleNodes() {
    // Create multiple people
    database.transaction(() -> {
      database.command("opencypher", "CREATE (a:Person {name: 'Alice', age: 30})");
      database.command("opencypher", "CREATE (b:Person {name: 'Bob', age: 25})");
      database.command("opencypher", "CREATE (c:Person {name: 'Charlie', age: 35})");
    });

    // Update all people
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (n:Person) SET n.verified = true RETURN n");

      int count = 0;
      while (result.hasNext()) {
        final Vertex v = (Vertex) result.next().toElement();
        assertThat((Boolean) v.get("verified")).isTrue();
        count++;
      }
      assertThat(count).isEqualTo(3);
    });

    // Verify all have verified flag
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person) RETURN n");
    int count = 0;
    while (verify.hasNext()) {
      final Vertex v = (Vertex) verify.next().toElement();
      assertThat((Boolean) v.get("verified")).isTrue();
      count++;
    }
    assertThat(count).isEqualTo(3);
  }

  @Test
  void setWithoutReturn() {
    // Create a person
    database.transaction(() ->
      database.command("opencypher", "CREATE (n:Person {name: 'Eve', age: 28})"));

    // Update without RETURN
    database.transaction(() ->
      database.command("opencypher", "MATCH (n:Person {name: 'Eve'}) SET n.age = 29"));

    // Verify update persisted
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'Eve'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat(((Number) v.get("age")).intValue()).isEqualTo(29);
  }

  @Test
  void setOnRelationship() {
    // Create two people and a relationship
    database.transaction(() ->
      database.command("opencypher",
          "CREATE (a:Person {name: 'Alice'})-[r:WORKS_AT {since: 2020}]->(c:Company {name: 'ArcadeDB'})"));

    // Update relationship property
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "MATCH (a:Person)-[r:WORKS_AT]->(c:Company) SET r.since = 2021, r.role = 'Engineer' RETURN r");

      assertThat(result.hasNext()).isTrue();
      final Result res = result.next();
      final Edge edge = (Edge) res.toElement();
      assertThat(((Number) edge.get("since")).intValue()).isEqualTo(2021);
      assertThat((String) edge.get("role")).isEqualTo("Engineer");
    });

    // Verify persistence
    final ResultSet verify = database.query("opencypher",
        "MATCH (a:Person)-[r:WORKS_AT]->(c:Company) RETURN r");
    assertThat(verify.hasNext()).isTrue();
    final Edge edge = (Edge) verify.next().toElement();
    assertThat(((Number) edge.get("since")).intValue()).isEqualTo(2021);
    assertThat((String) edge.get("role")).isEqualTo("Engineer");
  }

  /**
   * Issue #3468: SET (CASE WHEN ... THEN t END).prop = value pattern.
   * In Neo4j this is a standard pattern for conditionally setting properties.
   * When the CASE returns null (condition not met), the SET should be a no-op.
   */
  @Test
  void setCaseSubclauseConditionalProperty() {
    database.getSchema().createVertexType("Thing");

    // Create a node with only propA set
    database.transaction(() ->
      database.command("opencypher", "CREATE (t:Thing {id: 'thing1', propA: 'valueA'})"));

    // Use CASE subclause to conditionally set properties
    // propA is not null, so it should be set; propB is not present, so it should be skipped
    database.transaction(() ->
      database.command("opencypher",
          """
          MATCH (t:Thing {id: 'thing1'}) \
          SET (CASE WHEN t.propA IS NOT NULL THEN t END).propA = 'updatedA' \
          SET (CASE WHEN t.propB IS NOT NULL THEN t END).propB = 'updatedB'"""));

    // Verify: propA should be updated, propB should not exist
    final ResultSet verify = database.query("opencypher", "MATCH (t:Thing {id: 'thing1'}) RETURN t");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat((String) v.get("propA")).isEqualTo("updatedA");
    assertThat(v.get("propB")).isNull();
  }

  /**
   * Issue #3468: UNWIND with CASE subclause in SET - full pattern from issue.
   */
  @Test
  void setCaseSubclauseWithUnwind() {
    database.getSchema().createVertexType("Thing");

    // Use UNWIND with CASE subclause SET pattern
    database.transaction(() ->
      database.command("opencypher",
          """
          UNWIND [{id: 'a', propA: 'A1', propB: 'B1'}, {id: 'b', propA: 'A2'}] AS thing \
          MERGE (t:Thing {id: thing.id}) \
          SET (CASE WHEN thing.propA IS NOT NULL THEN t END).propA = thing.propA \
          SET (CASE WHEN thing.propB IS NOT NULL THEN t END).propB = thing.propB"""));

    // Verify thing 'a': both propA and propB set
    final ResultSet verifyA = database.query("opencypher", "MATCH (t:Thing {id: 'a'}) RETURN t");
    assertThat(verifyA.hasNext()).isTrue();
    final Vertex va = (Vertex) verifyA.next().toElement();
    assertThat((String) va.get("propA")).isEqualTo("A1");
    assertThat((String) va.get("propB")).isEqualTo("B1");

    // Verify thing 'b': propA set, propB not present
    final ResultSet verifyB = database.query("opencypher", "MATCH (t:Thing {id: 'b'}) RETURN t");
    assertThat(verifyB.hasNext()).isTrue();
    final Vertex vb = (Vertex) verifyB.next().toElement();
    assertThat((String) vb.get("propA")).isEqualTo("A2");
    assertThat(vb.get("propB")).isNull();
  }

  /**
   * Issue #4000: SET through one alias must be visible through other aliases bound to the same node in the same row.
   */
  @Test
  void setThroughOneAliasPropagatestoOtherAliasOnSameNode() {
    database.transaction(() ->
      database.command("opencypher", "CREATE (:Person {name: 'Alice', age: 30}), (:Person {name: 'Bob', age: 25})"));

    final ResultSet result = database.command("opencypher",
        "MATCH (n:Person {name: 'Alice'}), (m:Person {name: 'Alice'}) SET n.age = 35 RETURN n.age AS n_age, m.age AS m_age");

    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(((Number) row.getProperty("n_age")).intValue()).isEqualTo(35);
    assertThat(((Number) row.getProperty("m_age")).intValue()).isEqualTo(35);
  }

  /**
   * Issue #4000: stronger reproducer — full node aliases bound via WITH+MATCH to the same node must reflect a SET on the other alias.
   */
  @ParameterizedTest
  @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
  void setThroughOneAliasPropagatestoOtherAliasOnSameNodeFullNode(final String clauseBefore) {
    // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
    database.transaction(() ->
      database.command("opencypher", "CREATE (:Person {name: 'Alice', age: 30})"));

    final ResultSet result = database.command("opencypher",
        clauseBefore + "MATCH (n:Person {name: 'Alice'}) WITH n MATCH (m:Person {name: 'Alice'}) SET n.age = 35 RETURN n.age AS n_age, m.age AS m_age");

    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(((Number) row.getProperty("n_age")).intValue()).isEqualTo(35);
    assertThat(((Number) row.getProperty("m_age")).intValue()).isEqualTo(35);
  }

  @Test
  void setLabelThroughOneAliasPropagatestoOtherAliasOnSameNode() {
    database.transaction(() ->
      database.command("opencypher", "CREATE (:Person {name: 'Alice', age: 30})"));

    final ResultSet result = database.command("opencypher",
        "MATCH (n:Person {name: 'Alice'}), (m:Person {name: 'Alice'}) SET n:Employee RETURN n.name AS n_name, m.name AS m_name");

    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat((String) row.getProperty("n_name")).isEqualTo("Alice");
    assertThat((String) row.getProperty("m_name")).isEqualTo("Alice");
  }

  /**
   * Repeated SET n:Label on the same node across row fanout must be idempotent.
   * Alice qualifies for one pair (n=Alice > m=Bob), Charlie for two pairs (n=Charlie > m=Bob
   * and n=Charlie > m=Alice), so Alice appears once and Charlie twice. Expected rows: Alice, Charlie, Charlie.
   */
  @Test
  void setLabelIdempotentOnSameNodeAcrossRowFanout() {
    database.transaction(() ->
      database.command("opencypher",
          "CREATE (:Person {name: 'Alice', age: 30}), (:Person {name: 'Bob', age: 25}), (:Person {name: 'Charlie', age: 35})"));

    final List<String> names = new ArrayList<>();
    final ResultSet rs = database.command("opencypher",
        "MATCH (n:Person) MATCH (m:Person) WHERE n.age > m.age SET n:Employee RETURN n.name AS name ORDER BY name");
    while (rs.hasNext())
      names.add((String) rs.next().getProperty("name"));

    assertThat(names).containsExactly("Alice", "Charlie", "Charlie");
  }

  /**
   * Repeated SET n:Label1:Label2 on the same node across row fanout must be idempotent.
   */
  @Test
  void setMultipleLabelsIdempotentOnSameNodeAcrossRowFanout() {
    database.transaction(() ->
      database.command("opencypher",
          "CREATE (:Person {name: 'Alice', age: 30}), (:Person {name: 'Bob', age: 25}), (:Person {name: 'Charlie', age: 35})"));

    final List<String> names = new ArrayList<>();
    final ResultSet rs = database.command("opencypher",
        "MATCH (n:Person) MATCH (m:Person) WHERE n.age > m.age SET n:Employee:Checked RETURN n.name AS name ORDER BY name");
    while (rs.hasNext())
      names.add((String) rs.next().getProperty("name"));

    assertThat(names).containsExactly("Alice", "Charlie", "Charlie");
  }

  /**
   * Edges must survive label replacement when the same node is hit via row fanout.
   * The second fanout hit redirects to the already-replaced vertex and skips the
   * replace-and-copy step, so the edges created on the first hit must still be present.
   */
  @Test
  void setLabelPreservesEdgesAcrossRowFanout() {
    database.transaction(() -> {
      database.command("opencypher",
          "CREATE (a:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company {name: 'ArcadeDB'})");
      database.command("opencypher", "CREATE (:Person {name: 'Bob'})");
    });

    // Cartesian MATCH produces Alice twice (Alice×Alice, Alice×Bob); the second hit uses the replacement vertex
    database.command("opencypher",
        "MATCH (n:Person) MATCH (m:Person) WHERE n.name = 'Alice' SET n:Employee");

    final ResultSet rs = database.query("opencypher",
        "MATCH (n:Employee {name: 'Alice'})-[:WORKS_AT]->(c:Company) RETURN c.name AS company");
    assertThat(rs.hasNext()).isTrue();
    assertThat((String) rs.next().getProperty("company")).isEqualTo("ArcadeDB");
  }

  @Test
  void setAfterCreate() {
    // CREATE and SET in same query
    database.transaction(() -> {
      final ResultSet result = database.command("opencypher",
          "CREATE (n:Person {name: 'Frank'}) SET n.age = 40 RETURN n");

      assertThat(result.hasNext()).isTrue();
      final Vertex v = (Vertex) result.next().toElement();
      assertThat((String) v.get("name")).isEqualTo("Frank");
      assertThat(((Number) v.get("age")).intValue()).isEqualTo(40);
    });

    // Verify both properties persisted
    final ResultSet verify = database.query("opencypher", "MATCH (n:Person {name: 'Frank'}) RETURN n");
    assertThat(verify.hasNext()).isTrue();
    final Vertex v = (Vertex) verify.next().toElement();
    assertThat(((Number) v.get("age")).intValue()).isEqualTo(40);
  }

  /**
   * Self-referential SET across UNWIND row fanout must accumulate: UNWIND [1,2,3] AS i SET p.age = p.age + i
   * with initial age=30 gives 36 (30+1+2+3), not 33 (last delta only).
   */
  @Test
  void setSelfReferentialPropertyAccumulatesAcrossUnwindRows() {
    database.transaction(() ->
      database.command("opencypher", "CREATE (:Person {name: 'Alice', age: 30})"));

    database.transaction(() ->
      database.command("opencypher",
          "MATCH (p:Person {name: 'Alice'}) UNWIND [1, 2, 3] AS i SET p.age = p.age + i"));

    final ResultSet result = database.query("opencypher", "MATCH (p:Person {name: 'Alice'}) RETURN p.age AS age");
    assertThat(result.hasNext()).isTrue();
    assertThat(((Number) result.next().getProperty("age")).intValue()).isEqualTo(36);
  }

  /**
   * Constant self-referential SET across UNWIND row fanout must accumulate per row:
   * UNWIND [1,2,3] AS i SET p.age = p.age + 1 with initial age=30 gives 33 (30+1+1+1).
   */
  @Test
  void setSelfReferentialConstantIncrementAccumulatesAcrossUnwindRows() {
    database.transaction(() ->
      database.command("opencypher", "CREATE (:Person {name: 'Bob', age: 30})"));

    database.transaction(() ->
      database.command("opencypher",
          "MATCH (p:Person {name: 'Bob'}) UNWIND [1, 2, 3] AS i SET p.age = p.age + 1"));

    final ResultSet result = database.query("opencypher", "MATCH (p:Person {name: 'Bob'}) RETURN p.age AS age");
    assertThat(result.hasNext()).isTrue();
    assertThat(((Number) result.next().getProperty("age")).intValue()).isEqualTo(33);
  }

  /**
   * Two bound nodes updated together via UNWIND row fanout must both accumulate:
   * p.age starts at 30 (ends 36), c.founded starts at 2000 (ends 1994).
   */
  @Test
  void setSelfReferentialTwoNodesAccumulateAcrossUnwindRows() {
    database.transaction(() ->
      database.command("opencypher",
          "CREATE (:Person {name: 'Alice', age: 30}), (:Company {name: 'TechCorp', founded: 2000})"));

    database.transaction(() ->
      database.command("opencypher",
          """
          MATCH (p:Person {name: 'Alice'}), (c:Company {name: 'TechCorp'}) \
          UNWIND [1, 2, 3] AS i \
          SET p.age = p.age + i, c.founded = c.founded - i"""));

    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person {name: 'Alice'}), (c:Company {name: 'TechCorp'}) RETURN p.age AS age, c.founded AS founded");
    assertThat(result.hasNext()).isTrue();
    final Result row = result.next();
    assertThat(((Number) row.getProperty("age")).intValue()).isEqualTo(36);
    assertThat(((Number) row.getProperty("founded")).intValue()).isEqualTo(1994);
  }
}
