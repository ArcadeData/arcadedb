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
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.query.CypherSchemaCommands;
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What {@code SHOW INDEXES} and {@code SHOW CONSTRAINTS} report:
 * <ul>
 * <li>the index a uniqueness constraint enforces through is the constraint's and carries its name, as in Neo4j;</li>
 * <li>{@code SHOW CONSTRAINTS} answers the columns Neo4j answers, so a client that reads a row by position reads them right;</li>
 * <li>a point index is reported as one. ArcadeDB holds one index per property set and its geospatial index indexes the geo shapes
 * of the SQL layer, not the map the Cypher {@code point()} builds, so the physical index stays a range one and the kind the
 * statement asked for is recorded on the type.</li>
 * </ul>
 */
class CypherShowIndexesAndConstraintsTest extends TestHelper {
  private static final List<String> NEO4J_ALL_COLUMNS = List.of("id", "name", "type", "entityType", "labelsOrTypes", "properties",
      "ownedIndex", "propertyType", "options", "createStatement");

  private static final List<String> NEO4J_DEFAULT_COLUMNS = List.of("id", "name", "type", "entityType", "labelsOrTypes", "properties",
      "ownedIndex", "propertyType");

  // Regression: #13724
  @Test
  void theIndexOfAConstraintIsListedUnderTheConstraintsName() {
    cypher("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");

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

  // Regression: #13724
  @Test
  void theStatementListedForThatIndexCreatesTheConstraint() {
    cypher("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");
    final String index = (String) rows("SHOW INDEXES YIELD createStatement").getFirst().get("createStatement");
    final String constraint = (String) rows("SHOW CONSTRAINTS YIELD createStatement").getFirst().get("createStatement");
    assertThat(index).startsWith("CREATE CONSTRAINT `c_b` FOR (n:`B`)").endsWith("IS UNIQUE").isEqualTo(constraint);
  }

  // Regression: #13724
  @Test
  void anUnnamedConstraintNamesItsIndexToo() {
    cypher("CREATE CONSTRAINT FOR (n:B2) REQUIRE n.id IS UNIQUE");
    final String constraint = (String) rows("SHOW CONSTRAINTS YIELD name").getFirst().get("name");
    final Map<String, Object> index = rows("SHOW INDEXES YIELD name, owningConstraint").getFirst();
    assertThat(index).containsEntry("name", constraint).containsEntry("owningConstraint", constraint);
    assertThat(rows("SHOW CONSTRAINTS YIELD ownedIndex").getFirst()).containsEntry("ownedIndex", constraint);
  }

  // Regression: #13724
  @Test
  void aNodeKeyIsListedTheSameWay() {
    cypher("CREATE CONSTRAINT k FOR (n:K) REQUIRE (n.a, n.b) IS NODE KEY");
    assertThat(rows("SHOW INDEXES YIELD name, owningConstraint, properties").getFirst()).containsEntry("name", "k")
        .containsEntry("owningConstraint", "k").containsEntry("properties", List.of("a", "b"));
    assertThat(rows("SHOW CONSTRAINTS YIELD ownedIndex").getFirst()).containsEntry("ownedIndex", "k");
  }

  // Regression: #13724
  @Test
  void dropIndexOfTheConstraintsNameIsRefusedAsNeo4jRefusesIt() {
    cypher("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");

    assertThatThrownBy(() -> cypher("DROP INDEX c_b")).hasStackTraceContaining("Index belongs to constraint: `c_b`");
    assertThatThrownBy(() -> cypher("DROP INDEX c_b IF EXISTS")).hasStackTraceContaining("Index belongs to constraint: `c_b`");
    // the physical name stays refused too, and nothing was dropped
    assertThatThrownBy(() -> cypher("DROP INDEX `B[id]`")).hasStackTraceContaining("belongs to constraint");
    assertThat(rows("SHOW INDEXES YIELD name")).hasSize(1);
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).hasSize(1);

    cypher("DROP CONSTRAINT c_b");
    assertThat(rows("SHOW INDEXES YIELD name")).isEmpty();
    assertThat(rows("SHOW CONSTRAINTS YIELD name")).isEmpty();
    // no constraint, no index of that name: IF EXISTS is a no-op again
    cypher("DROP INDEX c_b IF EXISTS");
  }

  // Regression: #13724
  @Test
  void otherIndexesKeepTheirNames() {
    cypher("CREATE INDEX idx_a FOR (n:A) ON (n.p)");
    cypher("CREATE INDEX FOR (n:A) ON (n.q)");
    final List<Map<String, Object>> indexes = rows("SHOW INDEXES YIELD name, owningConstraint ORDER BY name");
    assertThat(indexes).extracting(r -> r.get("name")).containsExactly("A[q]", "idx_a");
    assertThat(indexes).extracting(r -> r.get("owningConstraint")).containsOnlyNulls();
    cypher("DROP INDEX idx_a");
  }

  // Regression: #13724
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

  // Regression: #13724
  @Test
  void aSecondConstraintCannotShareTheIndexSoItHasOneOwner() {
    // SHOW INDEXES names the owner by the unique index over the properties, DROP INDEX by the index the constraint recorded:
    // the two agree because no second constraint can be made to enforce through an index already there
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.code STRING");
    database.command("sql", "CREATE INDEX ON P (code) UNIQUE");
    assertThatThrownBy(() -> cypher("CREATE CONSTRAINT p_code FOR (n:P) REQUIRE n.code IS UNIQUE"))
        .hasStackTraceContaining("Constraint already exists");
    cypher("CREATE CONSTRAINT q_u FOR (n:Q) REQUIRE n.code IS UNIQUE");
    assertThatThrownBy(() -> cypher("CREATE CONSTRAINT q_k FOR (n:Q) REQUIRE n.code IS NODE KEY"))
        .hasStackTraceContaining("Constraint already exists");
    assertThatThrownBy(() -> cypher("DROP INDEX `Q[code]`")).hasStackTraceContaining("Index belongs to constraint: `q_u`");
  }

  // Regression: #13724
  @Test
  void showConstraintsYieldStarCarriesTheOptionsInTheirColumn() {
    cypher("CREATE CONSTRAINT c_b FOR (n:B) REQUIRE n.id IS UNIQUE");
    final Map<String, Object> row = rows("SHOW CONSTRAINTS YIELD *").getFirst();
    assertThat(row.get("ownedIndex")).isEqualTo("c_b");
    assertThat(row.get("options")).isEqualTo(Map.of("indexProvider", "range-1.0", "indexConfig", Map.of()));
    assertThat((String) row.get("createStatement")).startsWith("CREATE CONSTRAINT `c_b`");
  }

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

  // Regression: #14107
  @Test
  void showIndexesReportsAPointIndexAsOne() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(indexTypes("place_loc")).containsExactly("POINT");
    assertThat(indexProviders("place_loc")).containsExactly("point-1.0");
  }

  // Regression: #14107
  @Test
  void showPointIndexesListsTheIndex() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).contains("place_loc");
  }

  // Regression: #14107
  @Test
  void showRangeIndexesDoesNotListIt() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(names("SHOW RANGE INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
  }

  // Regression: #14107
  @Test
  void aRangeIndexIsStillARangeOne() {
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
  }

  // Regression: #14107
  @Test
  void theKindSurvivesAReopen() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    reopenDatabase();

    assertThat(indexTypes("place_loc")).containsExactly("POINT");
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).contains("place_loc");
  }

  // Regression: #14107
  @Test
  void droppingTheIndexForgetsTheKind() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    cypher("DROP INDEX place_loc");

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
    assertThat(names("SHOW INDEXES YIELD name RETURN name")).doesNotContain("place_loc");

    // the name is free again, and the index it takes is a range one
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");
    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
  }

  // Regression: #14107
  @Test
  void theIndexStillServesTheQueries() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    cypher("CREATE (:Place {loc: point({longitude: 12.5, latitude: 41.9})})");

    // the record is in the index the statement built, not only in the type
    assertThat(database.getSchema().getIndexByName("place_loc").countEntries()).isEqualTo(1L);
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:Place) WHERE n.loc.longitude = 12.5 RETURN count(n) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
  }

  // Regression: #14107
  @Test
  void aPointIndexIsOnExactlyOneProperty() {
    assertThatThrownBy(() -> cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc, n.name)"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("A POINT index is on exactly one property");

    assertThat(database.getSchema().existsIndex("place_loc")).isFalse();
  }

  // Regression: #14107
  @Test
  void ifNotExistsOverARangeIndexDoesNotRelabelIt() {
    cypher("CREATE INDEX FOR (n:Place) ON (n.loc)");

    // the range index already on the property answers the guarded request: nothing is built, nothing is relabelled
    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:Place) ON (n.loc)").getIndexesAdded()).isZero();

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).isEmpty();
    assertThat(names("SHOW RANGE INDEXES YIELD name RETURN name")).hasSize(1);
  }

  // Regression: #14107
  @Test
  void ifNotExistsOverAPointIndexIsANoOp() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:Place) ON (n.loc)").getIndexesAdded()).isZero();
    assertThat(indexTypes("place_loc")).containsExactly("POINT");
  }

  // Regression: #14107
  @Test
  void theSameNameAndPropertyAsAPointIndexIsNotAnEquivalentRangeIndex() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThatThrownBy(() -> cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)"))
        .hasRootCauseInstanceOf(AlreadyExistsException.class).rootCause()
        .hasMessageContaining("There already exists an index called 'place_loc'");
    assertThatThrownBy(() -> cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)"))
        .hasRootCauseInstanceOf(AlreadyExistsException.class).rootCause()
        .hasMessageContaining("An equivalent index already exists");
  }

  // Regression: #14107
  @Test
  void theSameNameAndPropertyAsARangeIndexIsNotAnEquivalentPointIndex() {
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThatThrownBy(() -> cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)"))
        .hasRootCauseInstanceOf(AlreadyExistsException.class).rootCause()
        .hasMessageContaining("There already exists an index called 'place_loc'");
  }

  // Regression: #14107
  @Test
  void aKindLeftByADropOutsideCypherIsNotInheritedByAnIndexOfAnotherShape() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    database.command("sql", "DROP INDEX place_loc");
    database.command("sql", "CREATE PROPERTY Place.loc STRING");
    database.command("sql", "CREATE INDEX place_loc ON Place (loc) UNIQUE");

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
  }

  // Regression: #14107
  @Test
  void aKindLeftByADropOutsideCypherIsClearedByTheNextCypherIndex() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    database.command("sql", "DROP INDEX place_loc");
    assertThat(database.getSchema().getType("Place").getCustomValue("cypher.indexkind.place_loc")).isNotNull();

    cypher("CREATE INDEX place_name FOR (n:Place) ON (n.name)");

    assertThat(database.getSchema().getType("Place").getCustomValue("cypher.indexkind.place_loc")).isNull();
    // and the name, free again, takes a range index
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");
    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
  }

  // Regression: #14107
  @Test
  void aPointIndexOfAParentTypeAnswersTheGuardedRequestOfAChild() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    database.command("sql", "CREATE VERTEX TYPE City EXTENDS Place");

    // the inherited index is a point one, so the guarded point request on the child is answered by it
    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:City) ON (n.loc)").getIndexesAdded()).isZero();
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).containsExactly("place_loc");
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

  private List<String> names(final String cypher) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  private List<String> indexTypes(final String name) {
    final List<String> types = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "SHOW INDEXES YIELD name, type WHERE name = '" + name + "' RETURN type")) {
      while (rs.hasNext())
        types.add(rs.next().getProperty("type"));
    }
    return types;
  }

  private List<String> indexProviders(final String name) {
    final List<String> providers = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "SHOW INDEXES YIELD name, indexProvider WHERE name = '" + name + "' RETURN indexProvider")) {
      while (rs.hasNext())
        providers.add(rs.next().getProperty("indexProvider"));
    }
    return providers;
  }

  private QueryStatistics stats(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
      return rs.getStatistics().orElseThrow();
    }
  }

  private void cypher(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
