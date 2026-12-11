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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14193: a name bound to a value that is plainly not a graph element (the variable of an UNWIND over a list of literals, the
 * list collect() answers, a literal, a map, a literal list) and then used as a node or a relationship in a pattern was accepted and
 * answered empty rows. Neo4j refuses it with a type mismatch. A value whose kind is known only at run time (a property, which can
 * hold a link, an UNWIND over a list of nodes) is not concerned.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherScalarAsGraphElementIssue14193Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void theVariableOfAnUnwindOverLiteralsIsNoNode() {
    refused("UNWIND [1, 2] AS x MATCH (x:P) RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS x OPTIONAL MATCH (x:P) RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS x MATCH ()-[x]->() RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS x MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS x MATCH (a:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS x CALL (x) { MATCH (x:P) RETURN count(*) AS m } RETURN m AS c");
  }

  @Test
  void aNegativeNumberIsALiteralToo() {
    refused("UNWIND [-1, 2] AS x MATCH (x:P) RETURN count(*) AS c");
    refused("UNWIND [-1.5] AS x MATCH (x:P) RETURN count(*) AS c");
    refused("WITH -1 AS x MATCH (x:P) RETURN count(*) AS c");
    refused("WITH [-1] AS x MATCH (x:P) RETURN count(*) AS c");
  }

  @Test
  void aCollectedListIsNoNode() {
    refused("MATCH (q:P) WITH collect(q) AS x MATCH (x:P) RETURN count(*) AS c");
    refused("MATCH (q:P) WITH collect(q) AS x MATCH (a:P) WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c");
  }

  @Test
  void aLiteralUsedInABodyOrAPatternPredicateIsNoNode() {
    refused("WITH 1 AS x MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
    refused("WITH 1 AS x MATCH (a:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
    refused("WITH 1 AS x MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS c");
    refused("WITH {a: 1} AS x MATCH (a:P) WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c");
    refused("WITH [1] AS x CALL (x) { MATCH (x:P) RETURN count(*) AS m } RETURN m AS c");
  }

  @Test
  void aCollectedListOfRelationshipsStillMatchesAVariableLengthPattern() {
    assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a)-[rs*]->(b) RETURN a.id * 10 + b.id AS c")).isEqualTo(12L);
    assertThat(count("MATCH ()-[r:R]->() WITH collect(DISTINCT r) AS rs WITH rs AS l MATCH (a)-[l*]->(b) RETURN count(*) AS c"))
        .isEqualTo(1L);
    assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a:P) WHERE EXISTS { MATCH (a)-[rs*]->() } RETURN count(*) AS c"))
        .isEqualTo(1L);
    assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a:P) WHERE (a)-[rs*]->() RETURN count(*) AS c")).isEqualTo(1L);
    // collected from values of no statically known kind
    assertThat(count("MATCH p = ()-[:R]->() UNWIND relationships(p) AS r WITH collect(r) AS rs MATCH ()-[rs*]->() RETURN count(*) AS c"))
        .isEqualTo(1L);
    // the empty list matches the zero-length walk, once per vertex
    assertThat(count("OPTIONAL MATCH ()-[r:NONE]->() WITH collect(r) AS rs MATCH (a)-[rs*0..]->(b) RETURN count(*) AS c")).isEqualTo(3L);
    // it is still neither a relationship nor a node
    refused("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH ()-[rs]->() RETURN count(*) AS c");
    refused("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (rs) RETURN count(*) AS c");
    // and a list that cannot hold a relationship is no list of relationships
    refused("MATCH (q:P) WITH collect(q) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
    refused("MATCH p = (q:P) WITH collect(p) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
    refused("UNWIND [1, 2] AS i WITH collect(1) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
  }

  @Test
  void aKindDeclaredAfterASubqueryIsNotTheKindItsBodySees() {
    // n is a node where the body imports it, and a value only after the outer WITH dropped it
    assertThat(count("MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f UNWIND [1, 2] AS n RETURN count(*) AS c"))
        .isEqualTo(2L);
    assertThat(count(
        "MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f MATCH (q:P) WITH f, collect(q) AS n RETURN count(*) AS c"))
        .isEqualTo(1L);
    assertThat(count("MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f, 1 AS n RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (n:P) WHERE EXISTS { WITH n MATCH (n)-->() RETURN 1 AS one } WITH n AS f UNWIND [1] AS n RETURN count(*) AS c"))
        .isEqualTo(1L);
    // the kind the name has where the body is written still holds
    refused("UNWIND [1] AS n CALL { WITH n MATCH (n) RETURN 1 AS f } RETURN count(*) AS c");
    // even when a later WITH drops the name
    refused("MATCH ()-[r:R]->() CALL { WITH r CREATE (r)-[:T]->(:Q) RETURN 1 AS f } WITH f RETURN count(*) AS c");
  }

  @Test
  void aValueOfARunTimeKindIsStillAccepted() {
    // an UNWIND over a list of nodes binds a node
    assertThat(count("MATCH (q:P) WITH collect(q) AS l UNWIND l AS x MATCH (x)-[:R]->() RETURN count(*) AS c")).isEqualTo(1L);
    // a parenthesized Boolean variable is no pattern
    assertThat(count("WITH true AS x MATCH (a:P) WHERE (x) RETURN count(*) AS c")).isEqualTo(3L);
    // the name of an UNWIND variable is free again after a WITH that drops it
    assertThat(count("UNWIND [1, 2] AS x WITH count(*) AS k MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
  }

  private void refused(final String query) {
    assertThatThrownBy(() -> count(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      final Object value = rs.next().getProperty("c");
      return value instanceof Number number ? number.longValue() : -1L;
    }
  }
}
