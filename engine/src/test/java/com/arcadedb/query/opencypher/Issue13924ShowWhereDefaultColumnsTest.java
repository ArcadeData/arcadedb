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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13924: a {@code SHOW} command with a {@code WHERE} and no {@code YIELD} answered every column of the command, where Neo4j
 * answers the default ones - the same as the bare command. The {@code WHERE} may read any column, only the default ones come back.
 * A {@code YIELD} keeps choosing its own columns.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13924ShowWhereDefaultColumnsTest {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/Issue13924ShowWhereDefaultColumnsTest");
    // what a run that died before its tearDown left behind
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

  @Test
  void showFunctionsWithAWhereAnswersTheDefaultColumns() {
    assertThat(columns("SHOW FUNCTIONS")).containsExactly("name", "category", "description");
    assertThat(columns("SHOW FUNCTIONS WHERE name = 'abs'")).containsExactly("name", "category", "description");
    // the WHERE reads a column that is not a default one
    assertThat(columns("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).containsExactly("name", "category", "description");
    assertThat(rows("SHOW FUNCTIONS WHERE isBuiltIn AND name = 'abs'")).hasSize(1);
  }

  @Test
  void showProceduresWithAWhereAnswersTheDefaultColumns() {
    assertThat(columns("SHOW PROCEDURES")).containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(columns("SHOW PROCEDURES WHERE name = 'db.labels'")).containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(columns("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'"))
        .containsExactly("name", "description", "mode", "worksOnSystem");
    assertThat(rows("SHOW PROCEDURES WHERE signature IS NOT NULL AND name = 'db.labels'")).hasSize(1);
  }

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
