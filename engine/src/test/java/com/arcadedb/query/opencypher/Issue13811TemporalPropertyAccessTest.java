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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13811: a property access on a temporal value answered null where Neo4j 5.26 raises a type error. A temporal value has a
 * fixed set of fields, and a name that is not one of them is a type error there, the same way a property access on a number or a
 * string is refused here.
 */
class Issue13811TemporalPropertyAccessTest extends TestHelper {

  @Test
  void anUnknownFieldOfADateTimeIsATypeError() {
    assertThatThrownBy(() -> single("RETURN datetime('2020-01-01T00:00:00').name AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: name");
  }

  @Test
  void anUnknownFieldOfEveryTemporalTypeIsATypeError() {
    for (final String temporal : new String[] { "date('2020-01-01')", "time('10:00:00')", "localdatetime('2020-01-01T00:00:00')",
        "localtime('10:00:00')", "duration('PT1H')" })
      assertThatThrownBy(() -> single("RETURN " + temporal + ".name AS v"))
          .as("%s.name", temporal)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
  }

  @Test
  void anUnknownFieldOfAStoredTemporalIsATypeError() {
    database.command("opencypher", "CREATE (:Issue13811 {t: datetime('2020-01-01T00:00:00'), d: date('2020-01-01')})");

    assertThatThrownBy(() -> single("MATCH (n:Issue13811) RETURN n.t.name AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: name");
    assertThatThrownBy(() -> single("MATCH (n:Issue13811) RETURN n.d.name AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: name");
  }

  @Test
  void theFieldsOfATemporalKeepAnswering() {
    assertThat(single("RETURN datetime('2020-01-01T00:00:00').year AS v")).isEqualTo(2020L);
    assertThat(single("RETURN date('2020-01-01').year AS v")).isEqualTo(2020L);
    assertThat(single("RETURN time('10:30:00').hour AS v")).isEqualTo(10L);
    assertThat(single("RETURN localdatetime('2020-01-01T00:00:00').year AS v")).isEqualTo(2020L);
    assertThat(single("RETURN localtime('10:30:00').hour AS v")).isEqualTo(10L);
    assertThat(single("RETURN duration('P1Y2M3DT4H').months AS v")).isEqualTo(14L);
  }

  @Test
  void anUnknownFieldThroughASubscriptIsATypeError() {
    assertThatThrownBy(() -> single("RETURN datetime('2020-01-01T00:00:00')['name'] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: name");
    assertThatThrownBy(() -> single("RETURN duration('PT1H')['name'] AS v"))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("No such field: name");
  }

  @Test
  void aKnownFieldThroughASubscriptAnswersTheField() {
    assertThat(single("RETURN datetime('2020-01-01T00:00:00')['year'] AS v")).isEqualTo(2020L);
    assertThat(single("RETURN date('2020-03-01')['month'] AS v")).isEqualTo(3L);
    assertThat(single("RETURN duration('P1Y2M')['months'] AS v")).isEqualTo(14L);
  }

  @Test
  void anUnknownFieldOfATemporalParameterIsATypeError() {
    final Map<String, Object> params = Map.of("p", LocalDateTime.of(2020, 1, 1, 0, 0), "z",
        ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneId.of("UTC")), "d", LocalDate.of(2020, 1, 1));

    for (final String query : new String[] { "RETURN $p.name AS v", "RETURN $z.name AS v", "RETURN $d.name AS v",
        "RETURN $p['name'] AS v" })
      assertThatThrownBy(() -> single(query, params))
          .as(query)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("No such field: name");
  }

  @Test
  void aKnownFieldOfATemporalParameterAnswersTheField() {
    final Map<String, Object> params = Map.of("p", LocalDateTime.of(2020, 1, 1, 0, 0), "z",
        ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneId.of("UTC")), "d", LocalDate.of(2020, 1, 1));

    assertThat(single("RETURN $p.year AS v", params)).isEqualTo(2020L);
    assertThat(single("RETURN $z.year AS v", params)).isEqualTo(2020L);
    assertThat(single("RETURN $d.year AS v", params)).isEqualTo(2020L);
    assertThat(single("RETURN $p['year'] AS v", params)).isEqualTo(2020L);
  }

  @Test
  void aTemporalWithoutTheFieldAskedForKeepsItsOwnError() {
    // date() built from a time reads the year of a value that has none: the error is the one of date(), not one about a field.
    assertThatThrownBy(() -> single("RETURN date(time('10:00:00')) AS v"))
        .isNotInstanceOf(TypeMismatchException.class);
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  private Object single(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.command("opencypher", query, params)) {
      return rs.next().getProperty("v");
    }
  }
}
