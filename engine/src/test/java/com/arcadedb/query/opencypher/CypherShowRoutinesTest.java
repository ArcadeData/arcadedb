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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13541: {@code SHOW PROCEDURES} and {@code SHOW FUNCTIONS} were answered over Bolt with no row whatever the {@code YIELD} and
 * {@code WHERE} said, and refused by the engine, so by gRPC and HTTP. A client asks the server which procedures it has with
 * {@code SHOW PROCEDURES YIELD name WHERE name = '...'}; it is now answered from the registries, with Neo4j's columns, on every
 * transport.
 */
class CypherShowRoutinesTest {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherShowRoutinesTest");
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

  // Regression: #13541
  @Test
  void aProcedureThatExistsIsListed() {
    assertThat(names("SHOW PROCEDURES YIELD name WHERE name = 'db.labels' RETURN name")).containsExactly("db.labels");
    assertThat(names("SHOW PROCEDURES YIELD name WHERE name STARTS WITH 'db.' RETURN name")).contains("db.labels",
        "db.propertyKeys", "db.relationshipTypes");
    assertThat(names("SHOW PROCEDURES YIELD name WHERE name = 'no.such.procedure' RETURN name")).isEmpty();
  }

  // Regression: #13541
  @Test
  void aProcedureIsListedUnderTheApocNameItIsResolvedBy() {
    assertThat(names("SHOW PROCEDURES YIELD name WHERE name IN ['merge.relationship', 'apoc.merge.relationship'] RETURN name"))
        .containsExactlyInAnyOrder("merge.relationship", "apoc.merge.relationship");
  }

  // Regression: #13541
  /**
   * A function registered under its own {@code apoc.} name is described by itself: {@code apoc.date.format} follows APOC and
   * {@code date.format} does not, so the row of the first must not carry the description of the second, whichever the registry
   * hands out first.
   */
  @Test
  void aRoutineRegisteredUnderAnApocNameIsNotDescribedByItsNamesake() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, description WHERE name IN ['date.format', 'apoc.date.format'] RETURN name, description "
            + "ORDER BY name")) {
      final Result apoc = rows.next();
      assertThat(apoc.<String>getProperty("name")).isEqualTo("apoc.date.format");
      assertThat(apoc.<String>getProperty("description")).startsWith("Format a timestamp to a string as APOC does");
      final Result own = rows.next();
      assertThat(own.<String>getProperty("name")).isEqualTo("date.format");
      assertThat(own.<String>getProperty("description")).isEqualTo("Format a timestamp to a string using the specified format pattern");
      assertThat(rows.hasNext()).isFalse();
    }
    // a function that has no apoc. registration of its own is still listed under the apoc. name it is resolved by
    assertThat(names("SHOW FUNCTIONS YIELD name WHERE name IN ['text.indexOf', 'apoc.text.indexOf'] RETURN name ORDER BY name"))
        .containsExactly("apoc.text.indexOf", "text.indexOf");
  }

  // Regression: #13541
  /**
   * An explicit projection keeps the order it was written in. (The order of a bare {@code YIELD *} is issue #13861's.)
   */
  @Test
  void anExplicitProjectionKeepsItsOrder() {
    try (final ResultSet rows = database.query("opencypher", "SHOW PROCEDURES YIELD mode, name")) {
      assertThat(rows.next().getPropertyNames()).containsExactly("mode", "name");
    }
    try (final ResultSet rows = database.query("opencypher", "SHOW FUNCTIONS YIELD signature, name RETURN name, signature")) {
      assertThat(rows.next().getPropertyNames()).containsExactly("name", "signature");
    }
  }

  // Regression: #13541
  /** The rows come in name order, case-insensitively, as Neo4j lists them. */
  @Test
  void theRoutinesAreListedInNameOrder() {
    for (final String kind : new String[] { "FUNCTIONS", "PROCEDURES" }) {
      final List<String> listed = names("SHOW " + kind);
      final List<String> sorted = new ArrayList<>(listed);
      sorted.sort(String.CASE_INSENSITIVE_ORDER);
      assertThat(listed).as(kind).hasSizeGreaterThan(20).doesNotHaveDuplicates();
      assertThat(listed.stream().map(n -> n.toLowerCase(Locale.ROOT)).toList()).as(kind)
          .isEqualTo(sorted.stream().map(n -> n.toLowerCase(Locale.ROOT)).toList());
    }
  }

  // Regression: #13541
  /** The columns of a result set are a set; their order is checked over Bolt, where a record is a list. */
  @Test
  void aBareShowAnswersTheDefaultColumnsAndAYieldStarAllOfThem() {
    try (final ResultSet bare = database.query("opencypher", "SHOW PROCEDURES")) {
      assertThat(bare.next().getPropertyNames()).containsExactly("name", "description", "mode", "worksOnSystem");
    }
    try (final ResultSet all = database.query("opencypher", "SHOW PROCEDURES YIELD *")) {
      assertThat(all.next().getPropertyNames()).containsExactlyInAnyOrder("name", "description", "mode", "worksOnSystem", "signature",
          "argumentDescription", "returnDescription", "admin", "rolesExecution", "rolesBoostedExecution", "isDeprecated",
          "deprecatedBy", "option");
    }
    try (final ResultSet bare = database.query("opencypher", "SHOW FUNCTIONS")) {
      assertThat(bare.next().getPropertyNames()).containsExactly("name", "category", "description");
    }
    try (final ResultSet all = database.query("opencypher", "SHOW FUNCTIONS YIELD *")) {
      assertThat(all.next().getPropertyNames()).containsExactlyInAnyOrder("name", "category", "description", "signature", "isBuiltIn",
          "argumentDescription", "returnDescription", "aggregating", "rolesExecution", "rolesBoostedExecution", "isDeprecated",
          "deprecatedBy");
    }
  }

  // Regression: #13541
  /** The neo4j JDBC driver reads these four columns of every routine into a {@code Map.of()}: a null is a NullPointerException in prepareCall. */
  @Test
  void everyRoutineAnswersATextDescriptionAndAReturnedType() {
    for (final String kind : new String[] { "FUNCTIONS", "PROCEDURES" }) {
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher",
          "SHOW " + kind + " YIELD name, description, argumentDescription, returnDescription RETURN name, description, argumentDescription, returnDescription")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final String name = row.getProperty("name");
          assertThat((Object) row.getProperty("description")).as(kind + " " + name + " description").isInstanceOf(String.class);
          assertThat((Object) row.getProperty("argumentDescription")).as(kind + " " + name + " argumentDescription").isInstanceOf(List.class);
          assertThat((Object) row.getProperty("returnDescription")).as(kind + " " + name + " returnDescription").isNotNull();
          ++rows;
        }
      }
      assertThat(rows).as(kind).isGreaterThan(100);
    }
  }

  // Regression: #13541
  @Test
  void aCommandComposedAfterAShowRoutinesIsRefused() {
    for (final String query : new String[] { "SHOW PROCEDURES SHOW FUNCTIONS", "SHOW FUNCTIONS SHOW PROCEDURES", "SHOW FUNCTIONS SHOW INDEXES" })
      assertThatThrownBy(() -> database.query("opencypher", query).close())
          .as(query).hasMessageContaining("cannot be followed by another command");
  }

  // Regression: #13541
  @Test
  void anExplainOfAShowRoutinesDoesNotListTheRoutines() {
    // no catch: an exception out of EXPLAIN fails the test, and the plan it answers never lists a routine
    for (final String query : new String[] { "EXPLAIN SHOW FUNCTIONS", "EXPLAIN SHOW PROCEDURES" })
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          assertThat(rs.next().getPropertyNames()).as(query).doesNotContain("category", "signature", "returnDescription", "mode",
              "worksOnSystem");
      }
  }

  // Regression: #13541
  @Test
  void theModeOfAProcedureSaysWhetherItWrites() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW PROCEDURES YIELD name, mode WHERE name IN ['db.labels', 'merge.relationship'] RETURN name, mode ORDER BY name")) {
      assertThat(rows.next().<String>getProperty("mode")).isEqualTo("READ");
      assertThat(rows.next().<String>getProperty("mode")).isEqualTo("WRITE");
    }
  }

  // Regression: #13541
  @Test
  void aFunctionIsListedUnderNeo4jSpelling() {
    assertThat(names("SHOW FUNCTIONS YIELD name WHERE name IN ['toString', 'abs', 'elementId', 'randomUUID'] RETURN name ORDER BY name"))
        .containsExactly("abs", "elementId", "randomUUID", "toString");
    assertThat(names("SHOW FUNCTIONS YIELD name WHERE name = 'tostring' RETURN name")).isEmpty();
  }

  // Regression: #13541
  @Test
  void theFunctionKindsAreFiltered() {
    assertThat(names("SHOW BUILT IN FUNCTIONS YIELD name WHERE name IN ['abs', 'text.indexOf'] RETURN name")).containsExactly("abs");
    assertThat(names("SHOW USER DEFINED FUNCTIONS YIELD name WHERE name IN ['abs', 'text.indexOf'] RETURN name"))
        .containsExactly("text.indexOf");
    assertThat(names("SHOW ALL FUNCTIONS YIELD name WHERE name IN ['abs', 'text.indexOf'] RETURN name ORDER BY name"))
        .containsExactly("abs", "text.indexOf");
    assertThat(names("SHOW FUNCTIONS YIELD name WHERE name = 'count' RETURN name")).containsExactly("count");
  }

  // Regression: #13541
  @Test
  void anAggregatingFunctionSaysSo() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, aggregating, isBuiltIn WHERE name IN ['collect', 'abs'] RETURN name, aggregating, isBuiltIn "
            + "ORDER BY name")) {
      final Result abs = rows.next();
      assertThat(abs.<String>getProperty("name")).isEqualTo("abs");
      assertThat(abs.<Boolean>getProperty("aggregating")).isFalse();
      assertThat(abs.<Boolean>getProperty("isBuiltIn")).isTrue();
      final Result collect = rows.next();
      assertThat(collect.<Boolean>getProperty("aggregating")).isTrue();
    }
  }

  // Regression: #13541
  /**
   * Every plain name the parser accepts is listed, the aliases the SQL bridge maps included: {@code stdev_samp} and {@code stdev_pop}
   * run as {@code stDev} and {@code stDevP} do, and aggregate as they do.
   */
  @Test
  void theAggregatesOfTheSqlBridgeAreListedWithTheirAliases() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, aggregating, isBuiltIn WHERE name IN ['stdev_samp', 'stdev_pop', 'stDev', 'stDevP', 'count', 'sum'] "
            + "RETURN name, aggregating, isBuiltIn ORDER BY name")) {
      final List<String> listed = new ArrayList<>();
      while (rows.hasNext()) {
        final Result row = rows.next();
        final String name = row.getProperty("name");
        assertThat(row.<Boolean>getProperty("aggregating")).as(name).isTrue();
        assertThat(row.<Boolean>getProperty("isBuiltIn")).as(name).isTrue();
        listed.add(name);
      }
      assertThat(listed).containsExactlyInAnyOrder("count", "stDev", "stDevP", "stdev_pop", "stdev_samp", "sum");
    }
    // both names run, so both are the client's to find
    try (final ResultSet rows = database.query("opencypher",
        "UNWIND [1.0, 2.0, 3.0] AS x RETURN stdev_samp(x) AS samp, stdev_pop(x) AS pop")) {
      final Result row = rows.next();
      assertThat(row.<Number>getProperty("samp").doubleValue()).isEqualTo(1.0);
      assertThat(row.<Number>getProperty("pop").doubleValue()).isGreaterThan(0.8).isLessThan(0.82);
    }
  }

  // Regression: #13541
  /**
   * {@code RETURN sql.abs(-1)} runs, so the SQL functions are listed under the prefix that reaches them: user defined, as the registry's
   * are, and aggregating when the call of one argument is one, as {@code sql.sum(x)} over rows is.
   */
  @Test
  void theSqlFunctionsAreListedUnderTheSqlPrefix() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, isBuiltIn, aggregating WHERE name IN ['sql.abs', 'sql.sum', 'sql.count', 'sql.avg', 'sql.max', 'sql.ifnull', 'abs'] "
            + "RETURN name, isBuiltIn, aggregating ORDER BY name")) {
      final Map<String, Boolean> aggregating = new LinkedHashMap<>();
      while (rows.hasNext()) {
        final Result row = rows.next();
        final String name = row.getProperty("name");
        aggregating.put(name, row.getProperty("aggregating"));
        assertThat(row.<Boolean>getProperty("isBuiltIn")).as(name).isEqualTo(name.equals("abs"));
      }
      assertThat(aggregating).containsOnlyKeys("abs", "sql.abs", "sql.avg", "sql.count", "sql.ifnull", "sql.max", "sql.sum");
      assertThat(aggregating).containsEntry("abs", false).containsEntry("sql.abs", false).containsEntry("sql.ifnull", false)
          .containsEntry("sql.sum", true).containsEntry("sql.count", true).containsEntry("sql.avg", true).containsEntry("sql.max", true);
    }
    assertThat(names("SHOW FUNCTIONS YIELD name, aggregating WHERE aggregating AND name STARTS WITH 'sql.' RETURN name")).contains("sql.sum",
        "sql.count", "sql.avg", "sql.min", "sql.max", "sql.stddev");
    assertThat(names("SHOW BUILT IN FUNCTIONS YIELD name WHERE name STARTS WITH 'sql.' RETURN name")).isEmpty();
    // listed means callable, and the aggregates aggregate
    try (final ResultSet rows = database.query("opencypher", "UNWIND [1, 2, 3] AS x RETURN sql.abs(-1) AS a, sql.sum(x) AS s")) {
      assertThat(rows.next().<Number>getProperty("s").intValue()).isEqualTo(6);
      assertThat(rows.hasNext()).isFalse();
    }
  }

  /**
   * {@code apoc.agg.median} runs as APOC's aggregate, while {@code agg.median} is the scalar function over a list: each row describes
   * the function its name executes.
   */
  @Test
  void anApocAggregateIsListedAsTheAggregateItRunsAs() {
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, aggregating WHERE name IN ['agg.median', 'apoc.agg.median', 'agg.maxItems', 'apoc.agg.maxItems'] "
            + "RETURN name, aggregating ORDER BY name")) {
      final Result scalarMaxItems = rows.next();
      assertThat(scalarMaxItems.<String>getProperty("name")).isEqualTo("agg.maxItems");
      assertThat(scalarMaxItems.<Boolean>getProperty("aggregating")).isFalse();
      final Result scalarMedian = rows.next();
      assertThat(scalarMedian.<String>getProperty("name")).isEqualTo("agg.median");
      assertThat(scalarMedian.<Boolean>getProperty("aggregating")).isFalse();
      final Result apocMaxItems = rows.next();
      assertThat(apocMaxItems.<String>getProperty("name")).isEqualTo("apoc.agg.maxItems");
      assertThat(apocMaxItems.<Boolean>getProperty("aggregating")).isTrue();
      final Result apocMedian = rows.next();
      assertThat(apocMedian.<String>getProperty("name")).isEqualTo("apoc.agg.median");
      assertThat(apocMedian.<Boolean>getProperty("aggregating")).isTrue();
      assertThat(rows.hasNext()).isFalse();
    }
    // the planner agrees: the APOC name aggregates the rows
    try (final ResultSet rows = database.query("opencypher", "UNWIND [1, 2, 3] AS x RETURN apoc.agg.median(x) AS median")) {
      assertThat(rows.next().<Number>getProperty("median").doubleValue()).isEqualTo(2.0);
    }
  }

  // Regression: #13541
  /** A function a database defines is a user-defined one of that database: listed with the others, never as built in. */
  @Test
  void aFunctionTheDatabaseDefinesIsListedAsUserDefined() {
    database.command("sql", "DEFINE FUNCTION userlib.answer \"SELECT 42\" LANGUAGE sql");
    try (final ResultSet rows = database.command("opencypher", "RETURN userlib.answer() AS answer")) {
      assertThat(rows.hasNext()).isTrue();
    }
    assertThat(names("SHOW USER DEFINED FUNCTIONS YIELD name WHERE name = 'userlib.answer' RETURN name"))
        .containsExactly("userlib.answer");
    assertThat(names("SHOW FUNCTIONS YIELD name WHERE name = 'userlib.answer' RETURN name")).containsExactly("userlib.answer");
    assertThat(names("SHOW BUILT IN FUNCTIONS YIELD name WHERE name = 'userlib.answer' RETURN name")).isEmpty();
    try (final ResultSet rows = database.query("opencypher",
        "SHOW FUNCTIONS YIELD name, isBuiltIn, aggregating WHERE name = 'userlib.answer' RETURN isBuiltIn, aggregating")) {
      final Result row = rows.next();
      assertThat(row.<Boolean>getProperty("isBuiltIn")).isFalse();
      assertThat(row.<Boolean>getProperty("aggregating")).isFalse();
    }
  }

  // Regression: #13541
  @Test
  void theCommandsAreReadOnlyAndRunThroughCommandToo() {
    try (final ResultSet rows = database.command("opencypher", "SHOW PROCEDURES YIELD name WHERE name = 'db.labels' RETURN name")) {
      assertThat(rows.next().<String>getProperty("name")).isEqualTo("db.labels");
    }
  }

  private List<String> names(final String statement) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rows = database.query("opencypher", statement)) {
      while (rows.hasNext())
        names.add(rows.next().getProperty("name"));
    }
    return names;
  }
}
