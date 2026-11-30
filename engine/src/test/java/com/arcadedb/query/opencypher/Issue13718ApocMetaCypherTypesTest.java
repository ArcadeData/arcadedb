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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13718: APOC's {@code apoc.meta.cypher.type}, {@code apoc.meta.cypher.types} and {@code apoc.meta.cypher.isType} were not
 * defined, so neomodel's {@code neomodel_inspect_database} (which asks for the types of the properties of a sample node of every
 * label) could not run. The expected answers were read from a live Neo4j 5.26.33 with APOC 5.26.33.
 */
class Issue13718ApocMetaCypherTypesTest extends TestHelper {

  @Test
  void theTypesOfTheStoredPropertiesOfANode() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:A13718 {k: 1, s: 'x', f: 1.5, b: true, l: ['a', 'b'], li: [1, 2], d: date('2020-01-01'), "
            + "dt: datetime('2020-01-01T10:00:00Z'), ldt: localdatetime('2020-01-01T10:00:00'), t: time('10:00:00Z'), "
            + "lt: localtime('10:00'), du: duration('P1D')})"));

    assertThat(value("MATCH (n:A13718) RETURN apoc.meta.cypher.types(properties(n)) AS v")).isEqualTo(Map.ofEntries(
        Map.entry("k", "INTEGER"), Map.entry("s", "STRING"), Map.entry("f", "FLOAT"), Map.entry("b", "BOOLEAN"),
        Map.entry("l", "LIST OF STRING"), Map.entry("li", "LIST OF INTEGER"), Map.entry("d", "DATE"),
        Map.entry("dt", "DATE_TIME"), Map.entry("ldt", "LOCAL_DATE_TIME"), Map.entry("t", "TIME"), Map.entry("lt", "LOCAL_TIME"),
        Map.entry("du", "DURATION")));
    // a node answers its own properties, as a map does
    assertThat(value("MATCH (n:A13718) RETURN apoc.meta.cypher.types(n) AS v"))
        .isEqualTo(value("MATCH (n:A13718) RETURN apoc.meta.cypher.types(properties(n)) AS v"));
  }

  @Test
  void theTypesOfTheValuesOfAMapAndOfAnythingElse() {
    assertThat(value("RETURN apoc.meta.cypher.types({a: [1, 2], c: null, d: {x: 1}, e: [1, 'a'], g: [[1], [2]], h: [{a: 1}], "
        + "i: [true, false], j: [null], k: [1, null], m: [1, 1.5], n: []}) AS v")).isEqualTo(Map.ofEntries(
        Map.entry("a", "LIST OF INTEGER"), Map.entry("c", "NULL"), Map.entry("d", "MAP"), Map.entry("e", "LIST OF ANY"),
        Map.entry("g", "LIST OF LIST"), Map.entry("h", "LIST OF MAP"), Map.entry("i", "LIST OF BOOLEAN"),
        Map.entry("j", "LIST OF NULL"), Map.entry("k", "LIST OF ANY"), Map.entry("m", "LIST OF ANY"), Map.entry("n", "LIST OF ANY")));
    assertThat(value("RETURN apoc.meta.cypher.types(null) AS v")).isEqualTo(Map.of());
    assertThat(value("RETURN apoc.meta.cypher.types({}) AS v")).isEqualTo(Map.of());
    assertThat(value("RETURN apoc.meta.cypher.types('x') AS v")).isEqualTo(Map.of());
  }

  @Test
  void theTypeOfAValue() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A13718 {k: 1})-[:R13718 {w: 1}]->(:B13718)"));

    assertThat(value("RETURN apoc.meta.cypher.type(null) AS v")).isEqualTo("NULL");
    assertThat(value("RETURN apoc.meta.cypher.type(1) AS v")).isEqualTo("INTEGER");
    assertThat(value("RETURN apoc.meta.cypher.type(1.5) AS v")).isEqualTo("FLOAT");
    assertThat(value("RETURN apoc.meta.cypher.type('x') AS v")).isEqualTo("STRING");
    assertThat(value("RETURN apoc.meta.cypher.type(true) AS v")).isEqualTo("BOOLEAN");
    assertThat(value("RETURN apoc.meta.cypher.type({a: 1}) AS v")).isEqualTo("MAP");
    assertThat(value("RETURN apoc.meta.cypher.type(point({x: 1, y: 2})) AS v")).isEqualTo("POINT");
    assertThat(value("RETURN apoc.meta.cypher.type([1.5]) AS v")).isEqualTo("LIST OF FLOAT");
    assertThat(value("RETURN apoc.meta.cypher.type([date()]) AS v")).isEqualTo("LIST OF DATE");
    assertThat(value("RETURN apoc.meta.cypher.type([1, [2]]) AS v")).isEqualTo("LIST OF ANY");
    assertThat(value("MATCH (n:A13718) RETURN apoc.meta.cypher.type(n) AS v")).isEqualTo("NODE");
    assertThat(value("MATCH ()-[r:R13718]->() RETURN apoc.meta.cypher.type(r) AS v")).isEqualTo("RELATIONSHIP");
    assertThat(value("MATCH p = (:A13718)-[:R13718]->(:B13718) RETURN apoc.meta.cypher.type(p) AS v")).isEqualTo("PATH");
    assertThat(value("MATCH ()-[r:R13718]->() RETURN apoc.meta.cypher.types(r) AS v")).isEqualTo(Map.of("w", "INTEGER"));
  }

  @Test
  void isTypeComparesTheNameWhateverItsCase() {
    assertThat(value("RETURN apoc.meta.cypher.isType(1, 'INTEGER') AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.meta.cypher.isType(1.5, 'INTEGER') AS v")).isEqualTo(false);
    assertThat(value("RETURN apoc.meta.cypher.isType([1], 'LIST OF INTEGER') AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.meta.cypher.isType(null, 'NULL') AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.meta.cypher.isType(1, 'integer') AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.meta.cypher.isType(1, 'ANY') AS v")).isEqualTo(false);
    assertThat(value("RETURN apoc.meta.cypher.isType(1, null) AS v")).isNull();
  }

  @Test
  void theNativeNamesAnswerToo() {
    assertThat(value("RETURN meta.cypher.type(1) AS v")).isEqualTo("INTEGER");
    assertThat(value("RETURN meta.cypher.types({a: 'x'}) AS v")).isEqualTo(Map.of("a", "STRING"));
    assertThat(value("RETURN meta.cypher.isType('x', 'STRING') AS v")).isEqualTo(true);
  }

  /** A DATETIME property of a database set to java.time.Instant holds an Instant: the type of the default setting's LocalDateTime. */
  @Test
  void anInstantIsALocalDateTimeLikeTheDefaultSettingsDatetime() {
    try (final ResultSet rs = database.query("opencypher", "RETURN apoc.meta.cypher.type($i) AS t, apoc.meta.cypher.types({k: $i}) AS ts",
        Map.of("i", java.time.Instant.parse("2020-01-01T10:00:00Z")))) {
      final var row = rs.next();
      assertThat(row.<String>getProperty("t")).isEqualTo("LOCAL_DATE_TIME");
      assertThat(row.<Map<String, Object>>getProperty("ts")).isEqualTo(Map.of("k", "LOCAL_DATE_TIME"));
    }
  }

  private Object value(final String query) {
    try (final ResultSet results = database.query("opencypher", query)) {
      final List<Object> rows = results.stream().map(row -> row.getProperty("v")).toList();
      assertThat(rows).as("rows of %s", query).hasSize(1);
      return rows.get(0);
    }
  }
}
