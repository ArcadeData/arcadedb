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
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #14107: {@code CREATE POINT INDEX} built a range index and the schema reported it as one, so
 * {@code SHOW INDEXES} answered the type {@code RANGE} where Neo4j answers {@code POINT} and {@code SHOW POINT INDEXES}
 * did not list it at all.
 * <p>
 * ArcadeDB holds one index per property set and its geospatial index indexes the geo shapes of the SQL layer, whose
 * representation is not the map the Cypher {@code point()} builds, so the physical index of a point index stays a range
 * one: the kind the statement asked for is recorded on the type and the schema reports it, as it already does for a text
 * index over the full-text index that backs it (#13472).
 */
class Issue14107PointIndexTypeTest extends TestHelper {

  @Test
  void showIndexesReportsAPointIndexAsOne() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(indexTypes("place_loc")).containsExactly("POINT");
    assertThat(indexProviders("place_loc")).containsExactly("point-1.0");
  }

  @Test
  void showPointIndexesListsTheIndex() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).contains("place_loc");
  }

  @Test
  void showRangeIndexesDoesNotListIt() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(names("SHOW RANGE INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
  }

  @Test
  void aRangeIndexIsStillARangeOne() {
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
  }

  @Test
  void theKindSurvivesAReopen() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    reopenDatabase();

    assertThat(indexTypes("place_loc")).containsExactly("POINT");
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).contains("place_loc");
  }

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

  @Test
  void aPointIndexIsOnExactlyOneProperty() {
    assertThatThrownBy(() -> cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc, n.name)"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("A POINT index is on exactly one property");

    assertThat(database.getSchema().existsIndex("place_loc")).isFalse();
  }

  @Test
  void ifNotExistsOverARangeIndexDoesNotRelabelIt() {
    cypher("CREATE INDEX FOR (n:Place) ON (n.loc)");

    // the range index already on the property answers the guarded request: nothing is built, nothing is relabelled
    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:Place) ON (n.loc)").getIndexesAdded()).isZero();

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).isEmpty();
    assertThat(names("SHOW RANGE INDEXES YIELD name RETURN name")).hasSize(1);
  }

  @Test
  void ifNotExistsOverAPointIndexIsANoOp() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:Place) ON (n.loc)").getIndexesAdded()).isZero();
    assertThat(indexTypes("place_loc")).containsExactly("POINT");
  }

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

  @Test
  void theSameNameAndPropertyAsARangeIndexIsNotAnEquivalentPointIndex() {
    cypher("CREATE INDEX place_loc FOR (n:Place) ON (n.loc)");

    assertThatThrownBy(() -> cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)"))
        .hasRootCauseInstanceOf(AlreadyExistsException.class).rootCause()
        .hasMessageContaining("There already exists an index called 'place_loc'");
  }

  @Test
  void aKindLeftByADropOutsideCypherIsNotInheritedByAnIndexOfAnotherShape() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    database.command("sql", "DROP INDEX place_loc");
    database.command("sql", "CREATE PROPERTY Place.loc STRING");
    database.command("sql", "CREATE INDEX place_loc ON Place (loc) UNIQUE");

    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).doesNotContain("place_loc");
    assertThat(indexTypes("place_loc")).containsExactly("RANGE");
  }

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

  @Test
  void aPointIndexOfAParentTypeAnswersTheGuardedRequestOfAChild() {
    cypher("CREATE POINT INDEX place_loc FOR (n:Place) ON (n.loc)");
    database.command("sql", "CREATE VERTEX TYPE City EXTENDS Place");

    // the inherited index is a point one, so the guarded point request on the child is answered by it
    assertThat(stats("CREATE POINT INDEX IF NOT EXISTS FOR (n:City) ON (n.loc)").getIndexesAdded()).isZero();
    assertThat(names("SHOW POINT INDEXES YIELD name RETURN name")).containsExactly("place_loc");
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
