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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Concatenating a string with a temporal prints the temporal as {@code toString()} does (issue #13183). Since #11912
 * {@code toString()} gives the Neo4j 5 text (seconds always present, no trailing zeros in the fraction), while {@code +}
 * still used the Java text of the value, so {@code '' + localtime('10:00')} gave {@code 10:00} and
 * {@code toString(localtime('10:00'))} gave {@code 10:00:00}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherTemporalConcatIssue13183Test {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherTemporalConcatIssue13183Test");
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
  void issueExamples() {
    assertThat(scalar("RETURN '' + localtime('10:00') AS v")).isEqualTo("10:00:00");
    assertThat(scalar("RETURN 'x' + datetime('2020-01-01T10:00:00.500Z') AS v")).isEqualTo("x2020-01-01T10:00:00.5Z");
  }

  @ParameterizedTest
  @ValueSource(strings = { "localtime('10:00')", "localtime('10:00:00.120')", "time('09:00Z')", "time('09:00:01.500+02:00')",
      "localdatetime('2020-01-01T10:00')", "localdatetime('2020-01-01T10:00:00.250')", "datetime('2020-01-01T10:00:00.500Z')",
      "datetime('2020-01-01T10:00[Europe/Rome]')", "date('2020-01-02')", "duration('P1DT2H')" })
  void concatenationPrintsTheTemporalAsToStringDoes(final String temporal) {
    final Result row = database.query("opencypher",
        "WITH " + temporal + " AS t RETURN 'x' + t AS left, t + 'x' AS right, '' + t AS empty, 'x' + toString(t) AS leftText, "
            + "toString(t) + 'x' AS rightText, toString(t) AS text").next();
    assertThat((String) row.getProperty("left")).isEqualTo(row.getProperty("leftText"));
    assertThat((String) row.getProperty("right")).isEqualTo(row.getProperty("rightText"));
    assertThat((String) row.getProperty("empty")).isEqualTo(row.getProperty("text"));
  }

  @Test
  void constantFoldedConcatenationAgreesToo() {
    // literal operands are folded at plan time: the folded value must be the same text
    assertThat(scalar("RETURN 'a' + localtime('10:00') + 'b' AS v")).isEqualTo("a10:00:00b");
    assertThat(scalar("RETURN localdatetime('2020-01-01T10:00:00.500') + '!' AS v")).isEqualTo("2020-01-01T10:00:00.5!");
  }

  @Test
  void nativeTemporalParametersPrintAsTheCypherTemporal() {
    final Map<String, Object> params = Map.of(//
        "lt", LocalTime.of(10, 0),//
        "ot", OffsetTime.of(9, 0, 0, 0, ZoneOffset.UTC),//
        "ldt", LocalDateTime.of(2020, 1, 1, 10, 0, 0, 500_000_000),//
        "zdt", ZonedDateTime.of(2020, 1, 1, 10, 0, 0, 500_000_000, ZoneOffset.UTC));
    final Result row = database.query("opencypher",
        "RETURN 'x' + $lt AS lt, 'x' + toString($lt) AS ltText, $ot + 'x' AS ot, toString($ot) + 'x' AS otText, "
            + "'x' + $ldt AS ldt, 'x' + toString($ldt) AS ldtText, 'x' + $zdt AS zdt, 'x' + toString($zdt) AS zdtText", params).next();
    assertThat((String) row.getProperty("lt")).isEqualTo("x10:00:00").isEqualTo(row.getProperty("ltText"));
    assertThat((String) row.getProperty("ot")).isEqualTo(row.getProperty("otText"));
    assertThat((String) row.getProperty("ldt")).isEqualTo("x2020-01-01T10:00:00.5").isEqualTo(row.getProperty("ldtText"));
    assertThat((String) row.getProperty("zdt")).isEqualTo("x2020-01-01T10:00:00.5Z").isEqualTo(row.getProperty("zdtText"));
  }

  @Test
  void storedTemporalPropertyPrintsAsToStringDoes() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Event {at: localdatetime('2020-01-01T10:00'), t: localtime('08:30')})"));
    final Result row = database.query("opencypher",
        "MATCH (e:Event) RETURN 'at ' + e.at AS at, 'at ' + toString(e.at) AS atText, e.t + '' AS t, toString(e.t) AS tText").next();
    assertThat((String) row.getProperty("at")).isEqualTo("at 2020-01-01T10:00:00").isEqualTo(row.getProperty("atText"));
    assertThat((String) row.getProperty("t")).isEqualTo("08:30:00").isEqualTo(row.getProperty("tText"));
  }

  private String scalar(final String query) {
    final ResultSet rs = database.query("opencypher", query);
    assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
    return (String) rs.next().getProperty("v");
  }
}
