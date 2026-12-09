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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13724: the index a uniqueness constraint enforces through is the constraint's, and Neo4j names it so. {@code SHOW
 * INDEXES} listed it under ArcadeDB's physical name ({@code B[id]}), {@code SHOW CONSTRAINTS} named that physical index as
 * {@code ownedIndex}, the statement listed for it created a plain index, and {@code DROP INDEX <constraint name>} was "no such
 * index", or with {@code IF EXISTS} silently succeeded.
 */
class Issue13724ConstraintIndexNameTest extends TestHelper {

  @Test
  void theIndexOfAConstraintIsListedUnderTheConstraintsName() {
    command("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");

    final List<Map<String, Object>> indexes = rows("SHOW INDEXES YIELD name, type, owningConstraint, labelsOrTypes, properties");
    assertThat(indexes).hasSize(1);
    assertThat(indexes.getFirst()).containsEntry("name", "c_b").containsEntry("type", "RANGE")
        .containsEntry("owningConstraint", "c_b").containsEntry("labelsOrTypes", List.of("B"))
        .containsEntry("properties", List.of("id"));
    assertThat(rows("SHOW INDEXES YIELD name WHERE name = 'c_b' RETURN name")).hasSize(1);
    assertThat(rows("SHOW INDEXES YIELD name WHERE name = 'B[id]' RETURN name")).isEmpty();

    final Map<String, Object> constraint = rows("SHOW CONSTRAINTS YIELD name, type, ownedIndex, options").getFirst();
    assertThat(constraint).containsEntry("name", "c_b").containsEntry("type", "UNIQUENESS").containsEntry("ownedIndex", "c_b");
    assertThat(constraint.get("options")).isEqualTo(Map.of("indexProvider", "range-1.0", "indexConfig", Map.of()));
  }

  @Test
  void theStatementListedForThatIndexCreatesTheConstraint() {
    command("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");
    final String index = (String) rows("SHOW INDEXES YIELD createStatement").getFirst().get("createStatement");
    final String constraint = (String) rows("SHOW CONSTRAINTS YIELD createStatement").getFirst().get("createStatement");
    assertThat(index).startsWith("CREATE CONSTRAINT `c_b` FOR (n:`B`)").endsWith("IS UNIQUE").isEqualTo(constraint);
  }

  @Test
  void anUnnamedConstraintNamesItsIndexToo() {
    command("CREATE CONSTRAINT FOR (n:B2) REQUIRE n.id IS UNIQUE");
    final String constraint = (String) rows("SHOW CONSTRAINTS YIELD name").getFirst().get("name");
    final Map<String, Object> index = rows("SHOW INDEXES YIELD name, owningConstraint").getFirst();
    assertThat(index).containsEntry("name", constraint).containsEntry("owningConstraint", constraint);
    assertThat(rows("SHOW CONSTRAINTS YIELD ownedIndex").getFirst()).containsEntry("ownedIndex", constraint);
  }

  @Test
  void aNodeKeyIsListedTheSameWay() {
    command("CREATE CONSTRAINT k FOR (n:K) REQUIRE (n.a, n.b) IS NODE KEY");
    assertThat(rows("SHOW INDEXES YIELD name, owningConstraint, properties").getFirst()).containsEntry("name", "k")
        .containsEntry("owningConstraint", "k").containsEntry("properties", List.of("a", "b"));
    assertThat(rows("SHOW CONSTRAINTS YIELD ownedIndex").getFirst()).containsEntry("ownedIndex", "k");
  }

  @Test
  void dropIndexOfTheConstraintsNameIsRefusedAsNeo4jRefusesIt() {
    command("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");

    assertThatThrownBy(() -> command("DROP INDEX c_b")).hasStackTraceContaining("Index belongs to constraint: `c_b`");
    assertThatThrownBy(() -> command("DROP INDEX c_b IF EXISTS")).hasStackTraceContaining("Index belongs to constraint: `c_b`");
    // the physical name stays refused too, and nothing was dropped
    assertThatThrownBy(() -> command("DROP INDEX `B[id]`")).hasStackTraceContaining("belongs to constraint");
    assertThat(rows("SHOW INDEXES YIELD name")).hasSize(1);
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).hasSize(1);

    command("DROP CONSTRAINT c_b");
    assertThat(rows("SHOW INDEXES YIELD name")).isEmpty();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).isEmpty();
    // no constraint, no index of that name: IF EXISTS is a no-op again
    command("DROP INDEX c_b IF EXISTS");
  }

  @Test
  void otherIndexesKeepTheirNames() {
    command("CREATE INDEX idx_a FOR (n:A) ON (n.p)");
    command("CREATE INDEX FOR (n:A) ON (n.q)");
    final List<Map<String, Object>> indexes = rows("SHOW INDEXES YIELD name, owningConstraint ORDER BY name");
    assertThat(indexes).extracting(r -> r.get("name")).containsExactly("A[q]", "idx_a");
    assertThat(indexes).extracting(r -> r.get("owningConstraint")).containsOnlyNulls();
    command("DROP INDEX idx_a");
  }

  @Test
  void aUniqueIndexSqlCreatedIsListedUnderItsOwnNameAsAConstraint() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.code STRING");
    database.command("sql", "CREATE INDEX ON S (code) UNIQUE");
    final Map<String, Object> index = rows("SHOW INDEXES YIELD name, owningConstraint, createStatement").getFirst();
    assertThat(index.get("owningConstraint")).isEqualTo(index.get("name"));
    assertThat((String) index.get("createStatement")).startsWith("CREATE CONSTRAINT ");
    assertThat(rows("SHOW CONSTRAINTS YIELD name, ownedIndex").getFirst()).containsEntry("name", index.get("name"))
        .containsEntry("ownedIndex", index.get("name"));
  }

  @Test
  void aSecondConstraintCannotShareTheIndexSoItHasOneOwner() {
    // SHOW INDEXES names the owner by the unique index over the properties, DROP INDEX by the index the constraint recorded:
    // the two agree because no second constraint can be made to enforce through an index already there
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.code STRING");
    database.command("sql", "CREATE INDEX ON P (code) UNIQUE");
    assertThatThrownBy(() -> command("CREATE CONSTRAINT p_code FOR (n:P) REQUIRE n.code IS UNIQUE"))
        .hasStackTraceContaining("Constraint already exists");
    command("CREATE CONSTRAINT q_u FOR (n:Q) REQUIRE n.code IS UNIQUE");
    assertThatThrownBy(() -> command("CREATE CONSTRAINT q_k FOR (n:Q) REQUIRE n.code IS NODE KEY"))
        .hasStackTraceContaining("Constraint already exists");
    assertThatThrownBy(() -> command("DROP INDEX `Q[code]`")).hasStackTraceContaining("Index belongs to constraint: `q_u`");
  }

  @Test
  void showConstraintsYieldStarCarriesTheOptionsInTheirColumn() {
    command("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");
    final Map<String, Object> row = rows("SHOW CONSTRAINTS YIELD *").getFirst();
    assertThat(row.get("ownedIndex")).isEqualTo("c_b");
    assertThat(row.get("options")).isEqualTo(Map.of("indexProvider", "range-1.0", "indexConfig", Map.of()));
    assertThat((String) row.get("createStatement")).startsWith("CREATE CONSTRAINT `c_b`");
  }

  private void command(final String statement) {
    database.command("opencypher", statement).close();
  }

  private List<Map<String, Object>> rows(final String statement) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", statement)) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        rows.add(row.toMap());
      }
    }
    return rows;
  }
}
