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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.query.CypherSchemaCommands;
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13875: {@code SHOW CONSTRAINTS YIELD *} answered an {@code enforcedLabel} column, always null, that Neo4j does not have.
 * A client that reads a row by position (a driver's {@code record.values()}, a tuple unpacking) read every column from
 * {@code ownedIndex} on under the wrong name. The columns are the ones Neo4j answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13875ShowConstraintsColumnsTest extends TestHelper {
  private static final List<String> NEO4J_ALL_COLUMNS = List.of("id", "name", "type", "entityType", "labelsOrTypes", "properties",
      "ownedIndex", "propertyType", "options", "createStatement");

  private static final List<String> NEO4J_DEFAULT_COLUMNS = List.of("id", "name", "type", "entityType", "labelsOrTypes", "properties",
      "ownedIndex", "propertyType");

  // Regression: #13875
  @Test
  void yieldStarAnswersTheColumnsOfNeo4j() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:ShowConstraintColumns) REQUIRE n.name IS UNIQUE");

    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS YIELD *")) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      // a row lists its names sorted, the order of the columns is the one of the table (see the last test)
      assertThat(row.getPropertyNames()).containsExactlyInAnyOrderElementsOf(NEO4J_ALL_COLUMNS);
      assertThat(row.<String>getProperty("entityType")).isEqualTo("NODE");
      assertThat(row.<String>getProperty("type")).isEqualTo("UNIQUENESS");
      assertThat(row.<String>getProperty("ownedIndex")).isNotNull();
      assertThat(row.<String>getProperty("createStatement")).startsWith("CREATE CONSTRAINT");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #13875
  @Test
  void theBareCommandKeepsItsDefaultColumns() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:ShowConstraintColumns) REQUIRE n.name IS UNIQUE");

    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().getPropertyNames()).containsExactlyInAnyOrderElementsOf(NEO4J_DEFAULT_COLUMNS);
    }
  }

  // Regression: #13875
  @Test
  void aWireProtocolThatServesTheCommandItselfReportsTheSameColumnsEvenWithNoRow() {
    // a result set carries its columns only on its rows: the table is what Bolt reads when no constraint exists
    final ShowCommandTail.Table all = CypherSchemaCommands.untailedTable((DatabaseInternal) database, "SHOW CONSTRAINTS YIELD *");
    assertThat(all).isNotNull();
    assertThat(all.rows()).isEmpty();
    assertThat(all.fields()).containsExactlyElementsOf(NEO4J_ALL_COLUMNS);

    final ShowCommandTail.Table defaults = CypherSchemaCommands.untailedTable((DatabaseInternal) database, "SHOW CONSTRAINTS");
    assertThat(defaults).isNotNull();
    assertThat(defaults.fields()).containsExactlyElementsOf(NEO4J_DEFAULT_COLUMNS);
  }
}
