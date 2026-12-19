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
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The columns a {@code SHOW} command answers, as Neo4j 5.26 answers them: {@code YIELD *} keeps the order the command declares them in, since a client
 * reading a row by position (record[0], tuple unpacking) would otherwise read the wrong value under the wrong name; a {@code WHERE} with no
 * {@code YIELD} answers the default columns, and may read any column; a {@code YIELD} chooses its own columns.
 */
class CypherShowCommandColumnsTest extends TestHelper {

  private static final List<String> DATABASE_FIELDS = List.of("name", "type", "access", "default");

  private static final List<List<Object>> DATABASE_ROWS = List.of(
      List.of("alpha", "standard", "read-write", true),
      List.of("beta", "standard", "read-only", false));

  /** The columns SHOW INDEXES declares, in the order it declares them. */
  private static final List<String> INDEX_COLUMNS = List.of("id", "name", "state", "populationPercent", "type",
      "entityType", "labelsOrTypes", "properties", "indexProvider", "owningConstraint", "lastRead", "readCount",
      "trackedSince", "options", "failureMessage", "createStatement");

  /** The columns SHOW CONSTRAINTS declares, in the order it declares them. */
  private static final List<String> CONSTRAINT_COLUMNS = List.of("id", "name", "type", "entityType", "labelsOrTypes",
      "properties", "ownedIndex", "propertyType", "options", "createStatement");

  // Regression: #13861
  /**
   * The failure the issue is about: a bare YIELD * keeps the columns of the command in the order the command
   * declares them.
   */
  @Test
  void aYieldStarKeepsTheColumnsInTheOrderTheCommandDeclares() {
    final ShowCommandTail.Table table = apply("SHOW DATABASES YIELD *", Map.of());

    assertThat(table.fields()).containsExactlyElementsOf(DATABASE_FIELDS);
    assertThat(table.rows()).hasSize(2);
  }

  // Regression: #13861
  /**
   * The same through the command itself: SHOW INDEXES declares its columns in a fixed order, and a client that reads
   * them positionally reads them in that order.
   */
  @Test
  void showIndexesYieldStarKeepsTheColumnsInTheOrderTheCommandDeclares() {
    command("CREATE INDEX FOR (n:ShowColumnOrder) ON (n.id)");

    try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD *")) {
      final Result row = rs.next();

      assertThat(row.getPropertyNames()).containsExactlyElementsOf(INDEX_COLUMNS);
    }
  }

  // Regression: #13861
  /**
   * SHOW CONSTRAINTS, the other command the issue names, declares its columns in a fixed order too.
   */
  @Test
  void showConstraintsYieldStarKeepsTheColumnsInTheOrderTheCommandDeclares() {
    command("CREATE CONSTRAINT FOR (n:ShowColumnOrder) REQUIRE n.id IS UNIQUE");

    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS YIELD *")) {
      final Result row = rs.next();

      assertThat(row.getPropertyNames()).containsExactlyElementsOf(CONSTRAINT_COLUMNS);
    }
  }

  // Regression: #13861
  /**
   * A YIELD * followed by WHERE, ORDER BY, SKIP or LIMIT still projects the declared columns in order, and an empty
   * result reports them too, since there is no row to read them from.
   */
  @Test
  void aYieldStarWithAFilterOrAnOrderKeepsTheDeclaredOrder() {
    final ShowCommandTail.Table ordered = apply("SHOW DATABASES YIELD * ORDER BY name DESC LIMIT 1", Map.of());
    assertThat(ordered.fields()).containsExactlyElementsOf(DATABASE_FIELDS);
    assertThat(ordered.rows()).hasSize(1);
    assertThat(ordered.rows().getFirst().getFirst()).isEqualTo("beta");

    final ShowCommandTail.Table filtered = apply("SHOW DATABASES YIELD * WHERE access = 'read-only'", Map.of());
    assertThat(filtered.fields()).containsExactlyElementsOf(DATABASE_FIELDS);
    assertThat(filtered.rows()).containsExactly(List.of("beta", "standard", "read-only", false));

    final ShowCommandTail.Table empty = apply("SHOW DATABASES YIELD * WHERE name = 'none'", Map.of());
    assertThat(empty.fields()).containsExactlyElementsOf(DATABASE_FIELDS);
    assertThat(empty.rows()).isEmpty();
  }

  // Regression: #13861
  /**
   * The control: the bare command, and an explicit projection, were already in the order the command declares.
   */
  @Test
  void theBareCommandAndAnExplicitProjectionKeepTheDeclaredOrder() {
    final ShowCommandTail.Table bare = apply("SHOW DATABASES", Map.of());
    assertThat(bare.fields()).containsExactlyElementsOf(DATABASE_FIELDS);

    final ShowCommandTail.Table projected = apply("SHOW DATABASES YIELD type, name", Map.of());
    assertThat(projected.fields()).containsExactly("type", "name");
  }

  // Regression: #13924
  @Test
  void showIndexesWithAWhereAnswersTheDefaultColumns() {
    database.getSchema().createVertexType("Person");
    database.command("opencypher", "CREATE INDEX personName FOR (n:Person) ON (n.name)");

    final List<String> bare = columns("SHOW INDEXES");
    assertThat(bare).hasSize(12);
    assertThat(columns("SHOW INDEXES WHERE type = 'RANGE'")).isEqualTo(bare);
    assertThat(columns("SHOW INDEXES WHERE name = 'personName'")).isEqualTo(bare);
    // the WHERE reads a column that is not a default one, and the answer is still the default columns
    assertThat(columns("SHOW INDEXES WHERE createStatement CONTAINS 'personName'")).isEqualTo(bare);
    assertThat(rows("SHOW INDEXES WHERE createStatement CONTAINS 'personName'")).hasSize(1);
    assertThat(rows("SHOW INDEXES WHERE createStatement CONTAINS 'noSuchIndex'")).isEmpty();
  }

  // Regression: #13924
  @Test
  void showConstraintsWithAWhereAnswersTheDefaultColumns() {
    database.getSchema().getOrCreateVertexType("Person");
    database.command("opencypher", "CREATE CONSTRAINT personEmail FOR (n:Person) REQUIRE n.email IS UNIQUE");

    final List<String> bare = columns("SHOW CONSTRAINTS");
    assertThat(bare).hasSize(8);
    assertThat(columns("SHOW CONSTRAINTS WHERE type = 'UNIQUENESS'")).isEqualTo(bare);
    assertThat(columns("SHOW CONSTRAINTS WHERE createStatement CONTAINS 'personEmail'")).isEqualTo(bare);
    assertThat(rows("SHOW CONSTRAINTS WHERE createStatement CONTAINS 'personEmail'")).hasSize(1);
    assertThat(rows("SHOW CONSTRAINTS WHERE createStatement CONTAINS 'noSuchConstraint'")).isEmpty();
  }

  // Regression: #13924
  @Test
  void showFunctionsWithAWhereAnswersTheDefaultColumns() {
    assertThat(columns("SHOW FUNCTIONS")).containsExactly("name", "category", "description");
    assertThat(columns("SHOW FUNCTIONS WHERE name = 'abs'")).containsExactly("name", "category", "description");
    // the WHERE reads a column that is not a default one
    assertThat(columns("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).containsExactly("name", "category", "description");
    assertThat(rows("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).hasSize(1);
  }

  // Regression: #13924
  @Test
  void showProceduresWithAWhereAnswersTheDefaultColumns() {
    assertThat(columns("SHOW PROCEDURES")).containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(columns("SHOW PROCEDURES WHERE name = 'db.labels'")).containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(columns("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'"))
        .containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(rows("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'")).hasSize(1);
  }

  // Regression: #13924
  /** A {@code YIELD} chooses its columns, and {@code YIELD *} reaches all of them: only a {@code WHERE} alone answers the defaults. */
  @Test
  void aYieldKeepsChoosingItsColumns() {
    database.getSchema().createVertexType("Person");
    database.command("opencypher", "CREATE INDEX personName FOR (n:Person) ON (n.name)");

    assertThat(columns("SHOW FUNCTIONS YIELD name WHERE name = 'abs'")).containsExactly("name");
    assertThat(columns("SHOW FUNCTIONS YIELD signature, name WHERE name = 'abs'")).containsExactly("signature", "name");
    assertThat(columns("SHOW FUNCTIONS YIELD * WHERE name = 'abs'")).containsExactlyInAnyOrder("name", "category", "description",
        "signature", "isBuiltIn", "argumentDescription", "returnDescription", "aggregating", "rolesExecution", "rolesBoostedExecution",
        "isDeprecated", "deprecatedBy");
    assertThat(columns("SHOW INDEXES YIELD name, createStatement")).containsExactly("name", "createStatement");
  }

  // Regression: #13924
  /** The tail is applied over the full table and projected to the columns the command declares as its defaults. */
  @Test
  void theTailProjectsTheFullTableToTheDefaultColumns() {
    final List<String> fields = List.of("a", "b", "c");
    final List<List<Object>> rows = List.of(List.of(1, "x", true), List.of(2, "y", false));

    final ShowCommandTail.Table where = ShowCommandTail.apply(database, "SHOW THINGS WHERE c", fields, rows, Map.of(),
        List.of("a", "b"));
    assertThat(where.fields()).containsExactly("a", "b");
    assertThat(where.rows()).containsExactly(List.of(1, "x"));

    // nothing matches: the columns are still the defaults
    final ShowCommandTail.Table none = ShowCommandTail.apply(database, "SHOW THINGS WHERE a > 5", fields, rows, Map.of(),
        List.of("a", "b"));
    assertThat(none.fields()).containsExactly("a", "b");
    assertThat(none.rows()).isEmpty();

    // a YIELD is not narrowed to the defaults
    final ShowCommandTail.Table yielded = ShowCommandTail.apply(database, "SHOW THINGS YIELD c, a WHERE c", fields, rows, Map.of(),
        List.of("a", "b"));
    assertThat(yielded.fields()).containsExactly("c", "a");
    assertThat(yielded.rows()).containsExactly(List.of(true, 1));

    // the defaults a caller does not name are the whole table, as before
    final ShowCommandTail.Table all = ShowCommandTail.apply(database, "SHOW THINGS WHERE c", fields, rows, Map.of());
    assertThat(all.fields()).containsExactly("a", "b", "c");
  }

  private ShowCommandTail.Table apply(final String query, final Map<String, Object> parameters) {
    return ShowCommandTail.apply(database, query, DATABASE_FIELDS, DATABASE_ROWS, parameters);
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private List<String> columns(final String statement) {
    try (final ResultSet resultSet = database.query("opencypher", statement)) {
      if (!resultSet.hasNext())
        throw new AssertionError("No row to read the columns of: " + statement);
      return new ArrayList<>(resultSet.next().getPropertyNames());
    }
  }

  private List<Result> rows(final String statement) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", statement)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }
}
