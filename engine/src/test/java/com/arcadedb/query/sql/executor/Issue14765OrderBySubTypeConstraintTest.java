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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #14765: an index-ordered read trusted a MANDATORY NOTNULL declaration of the queried type to mean the index holds every record, but
 * a sub type that resolves the name to another declaration (its own, or a first super type's) accepts records without the property,
 * which the index does not hold. The ORDER BY then dropped them.
 */
class Issue14765OrderBySubTypeConstraintTest extends TestHelper {

  @Test
  void diamondWhoseFirstSuperTypeDeclaresThePropertyWithoutTheConstraint() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE PROPERTY P.r STRING");
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE PROPERTY Q.r STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE INDEX ON Q (r) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE C EXTENDS P, Q");
      database.command("sql", "INSERT INTO Q SET r = 'a'");
    });
    // C resolves r to P.r first, so the planner cannot count on the index holding C's records
    assertThat(SelectExecutionPlanner.everyRecordHoldsAValue(database.getSchema().getType("Q"), "r")).isFalse();

    // Whether C's record without r is stored depends on whether the write path also holds C to Q.r (#14766): if it is, the ordered
    // reads must return it, if it is not, there is nothing to drop
    boolean stored;
    try {
      database.transaction(() -> database.command("sql", "INSERT INTO C SET k = 1"));
      stored = true;
    } catch (final ValidationException e) {
      stored = false;
    }
    if (stored)
      assertOrderedReadsReturnEveryRecord();
    else
      assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r"))).containsExactly("a");
  }

  @Test
  void subTypeThatDeclaresThePropertyItselfWithoutTheConstraint() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE PROPERTY Q.r STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE INDEX ON Q (r) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE C");
      database.command("sql", "CREATE PROPERTY C.r STRING");
      database.command("sql", "ALTER TYPE C SUPERTYPE +Q");
      database.command("sql", "INSERT INTO Q SET r = 'a'");
      database.command("sql", "INSERT INTO C SET k = 1");
    });
    assertOrderedReadsReturnEveryRecord();
  }

  @Test
  void theIndexStillServesTheOrderWhenEverySubTypeEnforcesTheConstraint() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE PROPERTY Q.r STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE INDEX ON Q (r) NOTUNIQUE");
      // inherits Q.r
      database.command("sql", "CREATE VERTEX TYPE C EXTENDS Q");
      // redeclares it with the same constraint
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.r STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "ALTER TYPE D SUPERTYPE +Q");
      database.command("sql", "INSERT INTO Q SET r = 'b'");
      database.command("sql", "INSERT INTO C SET r = 'a'");
      database.command("sql", "INSERT INTO D SET r = 'c'");
    });

    assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r"))).containsExactly("a", "b", "c");
    assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r DESC"))).containsExactly("c", "b", "a");
    final String plan = database.query("sql", "SELECT FROM Q ORDER BY r").getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    assertThat(plan).contains("FETCH FROM INDEX VALUES ASC").doesNotContain("FETCH FROM BUCKET").doesNotContain("ORDER BY");
    assertThat(SelectExecutionPlanner.everyRecordHoldsAValue(database.getSchema().getType("Q"), "r")).isTrue();
  }

  /**
   * The openCypher count push-down reads {@code p1.id <> p3.id} as {@code p1 <> p3} when the property is unique and never null over
   * the label's type. A sub type that declares the property itself without the constraint holds vertices without it, for which the
   * property inequality is null (the row is dropped) while the node inequality is true.
   */
  @Test
  void countPushDownDoesNotReadAPropertyInequalityAsTheNodeInequality() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE PROPERTY Person.id LONG (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE INDEX ON Person (id) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE Kid");
      database.command("sql", "CREATE PROPERTY Kid.id LONG");
      database.command("sql", "ALTER TYPE Kid SUPERTYPE +Person");
      database.command("sql", "CREATE VERTEX TYPE Tag");
      database.command("sql", "CREATE EDGE TYPE KNOWS");
      database.command("sql", "CREATE EDGE TYPE HAS_INTEREST");
      database.command("sql", "CREATE VERTEX Person SET id = 1");
      database.command("sql", "CREATE VERTEX Person SET id = 2");
      database.command("sql", "CREATE VERTEX Kid SET name = 'k1'");
      database.command("sql", "CREATE VERTEX Kid SET name = 'k2'");
      database.command("sql", "CREATE VERTEX Tag");
      database.command("sql", "CREATE EDGE KNOWS FROM (SELECT FROM Person WHERE id = 1) TO (SELECT FROM Person WHERE id = 2)");
      database.command("sql", "CREATE EDGE KNOWS FROM (SELECT FROM Person WHERE id = 2) TO (SELECT FROM Kid WHERE name = 'k1')");
      database.command("sql", "CREATE EDGE KNOWS FROM (SELECT FROM Person WHERE id = 2) TO (SELECT FROM Kid WHERE name = 'k2')");
      database.command("sql", "CREATE EDGE HAS_INTEREST FROM (SELECT FROM Person) TO (SELECT FROM Tag)");
    });
    assertThat(SelectExecutionPlanner.everyRecordHoldsAValue(database.getSchema().getType("Person"), "id")).isFalse();

    final String chain = "MATCH (p1:Person)-[:KNOWS]-(p2:Person)-[:KNOWS]-(p3:Person)-[:HAS_INTEREST]->(t:Tag) WHERE NOT (p1)-[:KNOWS]-(p3) AND ";
    // every chain has a Kid at one end at least: the node inequality holds for all 6, the id inequality for none
    assertThat(count(chain + "p1 <> p3 RETURN count(*) AS n")).isEqualTo(6L);
    assertThat(count(chain + "p1.id <> p3.id RETURN count(*) AS n")).isZero();
  }

  private long count(final String query) {
    try (final ResultSet result = database.query("opencypher", query)) {
      return ((Number) result.next().getProperty("n")).longValue();
    }
  }

  private void assertOrderedReadsReturnEveryRecord() {
    final long count = ((Number) database.query("sql", "SELECT count(*) AS n FROM Q").next().getProperty("n")).longValue();
    assertThat(count).isEqualTo(2L);
    assertThat(SelectExecutionPlanner.everyRecordHoldsAValue(database.getSchema().getType("Q"), "r")).isFalse();

    // SQL sorts the null key first ascending, last descending
    assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r"))).containsExactly(null, "a");
    assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r DESC"))).containsExactly("a", null);
    assertThat(rs(database.query("sql", "SELECT FROM Q ORDER BY r"))).hasSize(2);
    assertThat(rs(database.query("sql", "SELECT r FROM Q ORDER BY r LIMIT 5"))).hasSize(2);

    // openCypher sorts the null key last ascending, first descending
    assertThat(rs(database.query("opencypher", "MATCH (n:Q) RETURN n.r AS r ORDER BY n.r LIMIT 5"))).containsExactly("a", null);
    assertThat(rs(database.query("opencypher", "MATCH (n:Q) RETURN n.r AS r ORDER BY n.r DESC LIMIT 5"))).containsExactly(null, "a");
  }

  private static List<Object> rs(final ResultSet result) {
    final List<Object> values = new ArrayList<>();
    while (result.hasNext())
      values.add(result.next().getProperty("r"));
    return values;
  }
}
