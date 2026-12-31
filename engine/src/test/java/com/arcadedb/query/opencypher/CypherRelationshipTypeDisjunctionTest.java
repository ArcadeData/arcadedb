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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;



import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for relationship-type disjunction patterns in Cypher MATCH clauses.
 * Tests that -[:A|B]-> matches relationships of type A OR type B.
 *
 * Reproduces GitHub issue #4480 where MATCH (a)-[:R1|R2]->(b) returned 0 rows even when
 * a relationship of type R1 (or R2) existed.
 * <p>
 * The nested class covers the conjunction {@code [r:R&S]} / {@code r:R&S} of relationship types.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherRelationshipTypeDisjunctionTest {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-rel-type-disjunction");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(() ->
        database.command("opencypher", "CREATE (a:T {id:1})-[:R1]->(b:T {id:2})"));
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  private int count(final String query) {
    final ResultSet rs = database.query("opencypher", query);
    assertThat(rs.hasNext()).isTrue();
    return ((Number) rs.next().getProperty("c")).intValue();
  }

  @Test
  void singleTypeMatches() {
    assertThat(count("MATCH (a:T)-[:R1]->(b:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionFirstAlternativeMatches() {
    assertThat(count("MATCH (a:T)-[:R1|R2]->(b:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionSecondAlternativeMatches() {
    assertThat(count("MATCH (a:T)-[:R2|R1]->(b:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionNoMatch() {
    assertThat(count("MATCH (a:T)-[:R2|R3]->(b:T) RETURN count(*) AS c")).isEqualTo(0);
  }

  @Test
  void typeInListWorkaroundMatches() {
    assertThat(count("MATCH (a:T)-[r]->(b:T) WHERE type(r) IN ['R1','R2'] RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionWithVariableReturnsType() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (a:T)-[r:R1|R2]->(b:T) RETURN type(r) AS t");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<String>getProperty("t")).isEqualTo("R1");
  }

  @Test
  void typeDisjunctionUndirectedMatches() {
    assertThat(count("MATCH (a:T)-[:R1|R2]-(b:T) RETURN count(*) AS c")).isEqualTo(2);
  }

  @Test
  void typeDisjunctionReverseDirectionMatches() {
    assertThat(count("MATCH (b:T)<-[:R1|R2]-(a:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionBothTypesExistOnlyFirstHasData() {
    // Create R2 edge type so both alternatives are real types in the schema.
    database.transaction(() ->
        database.command("opencypher", "CREATE (c:T {id:3})-[:R2]->(d:T {id:4})"));
    // R1|R2 should now match both the R1 edge and the R2 edge.
    assertThat(count("MATCH (a:T)-[:R1|R2]->(b:T) RETURN count(*) AS c")).isEqualTo(2);
  }

  @Test
  void typeDisjunctionSecondTypeHasData() {
    database.transaction(() ->
        database.command("opencypher", "CREATE (c:T {id:3})-[:R2]->(d:T {id:4})"));
    // Match only via the second alternative.
    assertThat(count("MATCH (a:T {id:3})-[:R1|R2]->(b:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionVariableLengthMatches() {
    assertThat(count("MATCH (a:T)-[:R1|R2*1..2]->(b:T) RETURN count(*) AS c")).isEqualTo(1);
  }

  /**
   * Refined repro from issue #4480 (comment): the disjunction dropped the whole match only when
   * BOTH (1) one alternative was an undeclared edge type and (2) the target node carried an inline
   * property anchor. Removing either condition returned the correct count.
   */
  @Test
  void typeDisjunctionUndeclaredSecondTypeWithTargetPropertyAnchor() {
    database.transaction(() ->
        database.command("opencypher", "CREATE (a:Z {k:'a'})-[:RX]->(b:Z {k:'b'})"));
    // RY is never declared. The disjunction must still match the existing RX edge.
    assertThat(count("MATCH (a:Z)-[:RX|RY]->(b:Z) RETURN count(*) AS c")).isEqualTo(1);
    // Same query with an inline property anchor on the target node: must also match.
    assertThat(count("MATCH (a:Z)-[:RX|RY]->(b:Z {k:'b'}) RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void typeDisjunctionUndeclaredFirstTypeWithTargetPropertyAnchor() {
    database.transaction(() ->
        database.command("opencypher", "CREATE (a:Z {k:'a'})-[:RX]->(b:Z {k:'b'})"));
    // Order-independent: undeclared type listed first.
    assertThat(count("MATCH (a:Z)-[:RY|RX]->(b:Z {k:'b'}) RETURN count(*) AS c")).isEqualTo(1);
  }

  /**
   * Issue #12339: a conjunction of relationship types was true in a pattern ({@code [r:R&R]}) and false in a WHERE
   * ({@code r:R&R}), because the WHERE answered "an edge has one type" without testing the operands. A conjunction holds when
   * the edge type is (polymorphically, #9124) an instance of every operand. {@code [r:R&$('R')]} was refused with a message that
   * named operators the expression does not contain.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class RelationshipTypeConjunction {
    // Own database rather than a TestHelper: a nested TestHelper force-closes the database of the outer fixture.
    private Database database;

    @BeforeEach
    void setUpGraph() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-rel-type-conjunction");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("sql", "CREATE EDGE TYPE A").close();
        database.command("sql", "CREATE EDGE TYPE B").close();
        // C extends both A and B, so a C relationship is an instance of A and of B
        database.command("sql", "CREATE EDGE TYPE C EXTENDS A, B").close();
        database.command("opencypher", "CREATE (a)-[:R]->(b), (c)-[:A]->(d), (e)-[:C]->(f)").close();
      });
    }

    @AfterEach
    void dropGraph() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    // Regression: #12339
    @Test
    void conjunctionInWhereAgreesWithThePattern() {
      assertThat(count("MATCH ()-[r:R&R]->() RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:R&R RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:R:R RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:R&A RETURN count(r) AS c")).isZero();
      assertThat(count("MATCH ()-[r:R&A]->() RETURN count(r) AS c")).isZero();
    }

    // Regression: #12339
    @Test
    void conjunctionIsPolymorphic() {
      assertThat(count("MATCH ()-[r]->() WHERE r:A&B RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r:A&B]->() RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:A RETURN count(r) AS c")).isEqualTo(2);
    }

    // Regression: #12339
    @Test
    void conjunctionWithADynamicType() {
      assertThat(count("MATCH ()-[r]->() WHERE r:R&$('R') RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:A&$('B') RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r]->() WHERE r:$(['A', 'B']) RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r:R&$('R')]->() RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r:A&$('B')]->() RETURN count(r) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r:R&$('A')]->() RETURN count(r) AS c")).isZero();
    }

    // Regression: #12339
    /** A dynamic type under '!', '%' or a mix of '&' and '|' is evaluated per relationship instead of refused. */
    @Test
    void aDynamicTypeCombinesWithEveryOperator() {
      assertThat(count("MATCH ()-[r:!$('R')]->() RETURN count(r) AS c")).isEqualTo(2);
      assertThat(count("MATCH ()-[r]->() WHERE r:!$('R') RETURN count(r) AS c")).isEqualTo(2);
      assertThat(count("MATCH ()-[r:(R|$('A'))&!$('B')]->() RETURN count(r) AS c")).isEqualTo(2);
      assertThat(count("MATCH ()-[r:%&$('A')]->() RETURN count(r) AS c")).isEqualTo(2);
      assertThat(count("MATCH ()-[r:R|$('A')&$('B')]->() RETURN count(r) AS c")).isEqualTo(2);
    }

    // Regression: #12339
    @Test
    void aDynamicLabelCombinesWithEveryOperatorOnANode() {
      database.transaction(() -> database.command("opencypher", "CREATE (:X), (:Y), (:X:Y)").close());
      assertThat(count("MATCH (n:!$('X')) WHERE n:X OR n:Y RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:$('X')&!$('Y')) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:($('X')|$('Y'))&!X) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n) WHERE n:$('X')&!$(['X', 'Y']) RETURN count(n) AS c")).isEqualTo(1);
    }

    // Regression: #12339
    @Test
    void aDynamicLabelInAWriteClauseUnderAnOperatorIsRefused() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:!$('X'))").close()))
          .isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:$any(['X']))").close()))
          .isInstanceOf(CommandParsingException.class);
    }
  }
}
