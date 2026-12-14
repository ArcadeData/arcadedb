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
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for issue #13861: a bare {@code YIELD *} on a {@code SHOW} command answered its columns in alphabetical
 * order, while Neo4j 5.26 answers the columns of a SHOW command in the order the command declares them. The tail of a
 * SHOW command is applied by rewriting it onto an UNWIND over the rows and a RETURN *, and the engine answers the
 * columns of a RETURN * sorted by name - which is what Neo4j does for the variables of a scope, but the columns of a
 * SHOW command are the ones the command declares.
 * <p>
 * A client that reads a row positionally - record.values(), record[0], tuple unpacking, the Bolt/Neo4j driver
 * contract - reads the wrong value under the wrong name when the columns are sorted.
 *
 * @author shaunpatterson
 */
class Issue13861ShowCommandTailYieldStarColumnOrderTest {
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

  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-13861");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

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

  private ShowCommandTail.Table apply(final String query, final Map<String, Object> parameters) {
    return ShowCommandTail.apply(database, query, DATABASE_FIELDS, DATABASE_ROWS, parameters);
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
