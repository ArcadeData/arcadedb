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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13923: the keys of the map a temporal constructor takes ({@code datetime({epochmillis: ...})},
 * {@code date({YEAR: 2020})}, {@code duration({DAYS: 2})}) and of the adjustment map of {@code truncate()} are read
 * case-insensitively, as Neo4j reads them. Any spelling but the exact lower-camel one used to be refused ("No such field",
 * "Unknown field"), which broke the neo4j-migrations tool whose own Cypher migration writes {@code datetime({epochmillis: ...})}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherTemporalMapKeyCaseIssue13923Test extends TestHelper {

  // reference spelling, then other spellings of the same call
  private static final List<String[]> CONSTRUCTORS = List.of(
      new String[] { "datetime({epochMillis: 1700000000000})", "datetime({epochmillis: 1700000000000})",
          "datetime({EPOCHMILLIS: 1700000000000})" },
      new String[] { "datetime({epochSeconds: 1700000000})", "datetime({EPOCHSECONDS: 1700000000})" },
      new String[] { "datetime({year: 2020, month: 3, timezone: 'UTC'})", "datetime({year: 2020, MONTH: 3, Timezone: 'UTC'})" },
      new String[] { "datetime({timezone: 'UTC', datetime: datetime('2020-01-02T03:04:05Z')})",
          "datetime({TimeZone: 'UTC', DATETIME: datetime('2020-01-02T03:04:05Z')})" },
      new String[] { "date({year: 2020, week: 3, dayOfWeek: 2})", "date({YEAR: 2020, WEEK: 3, DAYOFWEEK: 2})" },
      new String[] { "date({date: date('2020-02-03'), day: 9})", "date({DATE: date('2020-02-03'), Day: 9})" },
      new String[] { "localdatetime({year: 2020, month: 2, day: 3, hour: 3, minute: 4, second: 5, millisecond: 6})",
          "localdatetime({Year: 2020, MONTH: 2, Day: 3, HOUR: 3, Minute: 4, SECOND: 5, MilliSecond: 6})" },
      new String[] { "time({hour: 3, minute: 4, timezone: '+01:00'})", "time({Hour: 3, MINUTE: 4, TimeZone: '+01:00'})" },
      new String[] { "localtime({hour: 3, minute: 4, second: 5, nanosecond: 7})",
          "localtime({HOUR: 3, Minute: 4, SECOND: 5, NANOSECOND: 7})" },
      new String[] { "duration({days: 2, hours: 5})", "duration({DAYS: 2, Hours: 5})" },
      new String[] { "duration({days: 2})", "duration({Days: 2})", "duration({DAYS: 2})" },
      new String[] { "duration({minutes: 90, seconds: 30, milliseconds: 5})", "duration({MINUTES: 90, SECONDS: 30, MILLISECONDS: 5})" },
      new String[] { "duration({days: 1.5})", "duration({DAYS: 1.5})" });

  // reference spelling, then other spellings of the adjustment map of a truncate()
  private static final List<String[]> TRUNCATIONS = List.of(
      new String[] { "date.truncate('month', date('2020-05-17'), {day: 2})", "date.truncate('month', date('2020-05-17'), {DAY: 2})" },
      new String[] { "localtime.truncate('hour', localtime('10:11:12'), {minute: 5})",
          "localtime.truncate('hour', localtime('10:11:12'), {Minute: 5})" },
      new String[] { "time.truncate('hour', time('10:11:12Z'), {minute: 5, timezone: '+02:00'})",
          "time.truncate('hour', time('10:11:12Z'), {MINUTE: 5, TimeZone: '+02:00'})" },
      new String[] { "localdatetime.truncate('day', localdatetime('2020-05-17T10:11:12'), {hour: 3})",
          "localdatetime.truncate('day', localdatetime('2020-05-17T10:11:12'), {HOUR: 3})" },
      new String[] { "datetime.truncate('day', datetime('2020-05-17T10:11:12Z'), {hour: 3, timezone: 'Europe/Rome'})",
          "datetime.truncate('day', datetime('2020-05-17T10:11:12Z'), {Hour: 3, TIMEZONE: 'Europe/Rome'})" });

  @Test
  void everySpellingOfAConstructorKeyReadsAsTheKey() {
    for (final String[] spellings : CONSTRUCTORS)
      assertEveryCallAnswersTheFirst(spellings);
  }

  @Test
  void everySpellingOfATruncateAdjustmentKeyReadsAsTheKey() {
    for (final String[] spellings : TRUNCATIONS)
      assertEveryCallAnswersTheFirst(spellings);
  }

  @Test
  void aTimezoneOnlyMapOfAnyCaseIsTheCurrentValueInThatZone() {
    // the map holding only a timezone is the clock in that zone, not a map with no year
    assertThat(evaluate("datetime({TimeZone: 'Europe/Rome'}).timezone")).isEqualTo("Europe/Rome");
    assertThat(evaluate("localtime({TIMEZONE: 'Europe/Rome'}) IS NOT NULL")).isEqualTo(true);
  }

  @Test
  void anUnknownKeyIsStillRefused() {
    assertThatThrownBy(() -> evaluate("date({YEARR: 2020})")).hasMessageContaining("No such field");
    assertThatThrownBy(() -> evaluate("duration({DAYZ: 2})")).hasMessageContaining("Unknown field");
    assertThatThrownBy(() -> evaluate("date.truncate('month', date('2020-05-17'), {DAYZ: 2})")).hasMessageContaining("No such field");
  }

  @Test
  void aKeyOfTheOtherHalfIsStillNotSupported() {
    assertThatThrownBy(() -> evaluate("date({YEAR: 2020, HOUR: 3})")).hasMessageContaining("Not supported");
  }

  @Test
  void twoSpellingsOfOneKeyAreRefusedInsteadOfOneOverwritingTheOther() {
    assertThatThrownBy(() -> evaluate("date({year: 2020, YEAR: 2021})")).hasMessageContaining("Duplicate field");
    assertThatThrownBy(() -> evaluate("duration({days: 1, DAYS: 2})")).hasMessageContaining("Duplicate field");
  }

  private void assertEveryCallAnswersTheFirst(final String[] spellings) {
    final Object expected = evaluate(spellings[0]);
    assertThat(expected).as(spellings[0]).isNotNull();
    for (int i = 1; i < spellings.length; i++)
      assertThat(evaluate(spellings[i])).as(spellings[i]).hasToString(expected.toString());
  }

  private Object evaluate(final String expression) {
    try (final ResultSet result = database.command("opencypher", "RETURN " + expression + " AS v")) {
      return result.next().getProperty("v");
    }
  }
}
