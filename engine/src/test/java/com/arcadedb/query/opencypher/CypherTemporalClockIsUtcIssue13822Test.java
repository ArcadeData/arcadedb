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

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13822: the clock functions answer the host's time zone, where the reference implementation answers UTC whatever the
 * host's time zone is. A {@code datetime()} was therefore rendered {@code 2026-11-29T22:28:47.715038417Z[Etc/UTC]} and its
 * {@code timezone} was {@code Etc/UTC}, where the reference answers {@code 2026-11-29T22:28:47.627Z} and {@code Z}.
 */
class CypherTemporalClockIsUtcIssue13822Test extends TestHelper {

  /** The zoned clock functions answer UTC, so their text ends with the UTC offset and names no zone. */
  @Test
  void theZonedClockFunctionsAnswerUtc() {
    for (final String function : new String[] { "datetime()", "datetime.statement()", "datetime.transaction()",
        "datetime.realtime()", "time()", "time.statement()", "time.transaction()", "time.realtime()" }) {
      assertThat(text("RETURN " + function + " AS v")).as(function).endsWith("Z").doesNotContain("[");
    }
  }

  /** The zone of the clock functions is the UTC offset, not the host's zone. */
  @Test
  void theClockFunctionsNameTheUtcZone() {
    assertThat(text("RETURN datetime().timezone AS v")).isEqualTo("Z");
    assertThat(text("RETURN datetime().offset AS v")).isEqualTo("Z");
    assertThat(text("RETURN datetime.realtime().timezone AS v")).isEqualTo("Z");
    assertThat(text("RETURN time().timezone AS v")).isEqualTo("Z");
  }

  /**
   * The local clock functions answer the UTC wall time and calendar day, as the reference implementation does. Each answer is
   * bracketed by two UTC readings taken around the statement, so the check cannot wrap at midnight; on a host whose zone is not
   * UTC the system-zone answer falls outside the bracket.
   */
  @Test
  void theLocalClockFunctionsAnswerTheUtcLocalTime() {
    final LocalDateTime before = LocalDateTime.now(ZoneOffset.UTC);
    final List<String> values = columns(
        "RETURN localdatetime() AS ldt, localtime() AS lt, date() AS d, localdatetime.realtime() AS rldt, date.realtime() AS rd",
        "ldt", "lt", "d", "rldt", "rd");
    final LocalDateTime after = LocalDateTime.now(ZoneOffset.UTC);

    final LocalDateTime answered = LocalDateTime.parse(values.get(0));
    assertThat(answered).isBetween(before, after);
    // One statement clock: localtime() and date() are the time and the day of the same reading.
    assertThat(LocalTime.parse(values.get(1))).isEqualTo(answered.toLocalTime());
    assertThat(LocalDate.parse(values.get(2))).isEqualTo(answered.toLocalDate());

    final LocalDateTime realtime = LocalDateTime.parse(values.get(3));
    assertThat(realtime).isBetween(before, after);
    assertThat(LocalDate.parse(values.get(4))).isBetween(before.toLocalDate(), after.toLocalDate());
  }

  /** Every clock function of a statement answers the same instant. */
  @Test
  void everyClockFunctionOfAStatementAnswersTheSameInstant() {
    final List<String> values = columns("RETURN datetime() AS a, datetime.statement() AS b, datetime.transaction() AS c",
        "a", "b", "c");
    assertThat(values).hasSize(3);
    assertThat(values.get(1)).isEqualTo(values.get(0));
    assertThat(values.get(2)).isEqualTo(values.get(0));
  }

  private String text(final String query) {
    final List<String> values = columns(query, "v");
    assertThat(values).hasSize(1);
    return values.getFirst();
  }

  /**
   * The values of the given columns of the only row of the statement.
   */
  private List<String> columns(final String query, final String... names) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.forEachRemaining(r -> {
        for (final String name : names) {
          final Object value = r.getProperty(name);
          values.add(value == null ? null : value.toString());
        }
      });
    }
    return values;
  }
}
