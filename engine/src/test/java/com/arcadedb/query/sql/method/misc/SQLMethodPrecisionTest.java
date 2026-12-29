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
package com.arcadedb.query.sql.method.misc;

import com.arcadedb.query.sql.executor.SQLMethod;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.NanoClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Time;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Date;
import java.util.TimeZone;
import java.util.concurrent.Callable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SQLMethodPrecisionTest {
  private SQLMethod method;

  @BeforeEach
  void setUp() {
    method = new SQLMethodPrecision();
  }

  @Test
  void requiredArgs() {
    assertThatThrownBy(() -> method.execute(null, null, null, new Object[]{null})).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void localDateTime() throws Exception {
    testPrecision("microsecond", LocalDateTime::now);
    testPrecision("microseconds", LocalDateTime::now);
    testPrecision("millisecond", LocalDateTime::now);
    testPrecision("milliseconds", LocalDateTime::now);
  }

  @Test
  void zonedDateTime() throws Exception {
    testPrecision("microsecond", ZonedDateTime::now);
    testPrecision("millisecond", ZonedDateTime::now);
  }

  @Test
  void instant() throws Exception {
    // ONE clock, reused for every sample below: NanoClock.instant() returns beginInstant PLUS the nanoseconds
    // elapsed (via System.nanoTime(), which is high-resolution and monotonic) since the clock was built. A fresh
    // `new NanoClock()` per sample - as this test used to do - resets that baseline every time, so each call
    // returns beginInstant plus an elapsed delta of essentially zero: the nanosecond precision it exists to add
    // never has any time to accumulate, and every sample collapses to whatever resolution the underlying
    // Clock.systemUTC() itself happens to have. That defeated the retry loop below: ten retries of a call shaped
    // like that are ten copies of the same coarse reading, not ten independent samples (issue #6399). Reusing one
    // instance lets real elapsed nanoseconds build up between calls, which is what actually varies the precision.
    final NanoClock clock = new NanoClock();
    testPrecision("microsecond", clock::instant);
    testPrecision("microseconds", clock::instant);
    testPrecision("millisecond", clock::instant);
    testPrecision("milliseconds", clock::instant);
    testPrecision("nanosecond", clock::instant);
    testPrecision("nanoseconds", clock::instant);
  }

  @Test
  void date() {
    final Date now = new Date();
    Object result = method.execute(now, null, null, new String[] { "millisecond" });
    assertThat(result).isInstanceOf(Date.class);
    assertThat(result).isEqualTo(now);
  }

  @Test
  void dateToADayOrLonger() {
    // issue #14882: a java.util.Date truncated to a day or longer, read in UTC as the finer units always were
    final Date date = Date.from(Instant.parse("2021-02-03T12:34:56.789Z"));
    assertThat(method.execute(date, null, null, new String[] { "hour" })).isEqualTo(LocalDateTime.of(2021, 2, 3, 12, 0));
    assertThat(method.execute(date, null, null, new String[] { "day" })).isEqualTo(LocalDateTime.of(2021, 2, 3, 0, 0));
    assertThat(method.execute(date, null, null, new String[] { "week" })).isEqualTo(LocalDateTime.of(2021, 2, 1, 0, 0));
    assertThat(method.execute(Instant.parse("2021-02-03T12:34:56Z"), null, null, new String[] { "year" })).isEqualTo(
        Instant.parse("2021-01-01T00:00:00Z"));
  }

  @Test
  void sqlDateTimeAndCalendarReceivers() {
    // java.sql.Date and java.sql.Time throw UnsupportedOperationException from toInstant(): the truncation must read
    // their epoch milliseconds instead, as it did before issue #14882
    final long epochMillis = Instant.parse("2021-02-03T12:34:56.789Z").toEpochMilli();
    // java.sql.Date clashes with the java.util.Date import
    final java.sql.Date sqlDate = new java.sql.Date(epochMillis);
    assertThat(method.execute(sqlDate, null, null, new String[] { "second" })).isEqualTo(LocalDateTime.of(2021, 2, 3, 12, 34, 56));
    assertThat(method.execute(sqlDate, null, null, new String[] { "month" })).isEqualTo(LocalDateTime.of(2021, 2, 1, 0, 0));

    final Time sqlTime = new Time(epochMillis);
    assertThat(method.execute(sqlTime, null, null, new String[] { "minute" })).isEqualTo(LocalDateTime.of(2021, 2, 3, 12, 34));

    final Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(epochMillis);
    assertThat(method.execute(calendar, null, null, new String[] { "year" })).isEqualTo(LocalDateTime.of(2021, 1, 1, 0, 0));
  }

  @Test
  void zonedDateTimeToAMonthKeepsItsZone() {
    final ZonedDateTime value = ZonedDateTime.of(2021, 2, 3, 12, 34, 56, 0, ZoneId.of("Europe/Rome"));
    assertThat(method.execute(value, null, null, new String[] { "month" })).isEqualTo(
        ZonedDateTime.of(2021, 2, 1, 0, 0, 0, 0, ZoneId.of("Europe/Rome")));
  }

  private void testPrecision(final String precisionAsString, final Callable<Object> getNow) throws Exception {
    final ChronoUnit precision = DateUtils.parsePrecision(precisionAsString);

    // NANOS COULD END WITH 000 AND THEREFORE HE TEST WON'T PASS, RETRY MULTIPLE TIME IN CASE
    Object result = null;
    for (int retry = 0; retry < 10; retry++) {
      final Object now = getNow.call();

      result = method.execute(now, null, null, new String[] { precisionAsString });
      assertThat(result).isInstanceOf(now.getClass());

      if (DateUtils.getPrecision(DateUtils.getNanos(result)) == precision)
        break;

      // A sample taken on a whole millisecond truncates to whole seconds, and back-to-back retries land in that same
      // millisecond: the ten of them were one sample, and the test failed whenever the first one did. Let the clock move first.
      Thread.sleep(1);
    }
    assertThat(DateUtils.getPrecision(DateUtils.getNanos(result))).isEqualTo(precision);
  }
}
