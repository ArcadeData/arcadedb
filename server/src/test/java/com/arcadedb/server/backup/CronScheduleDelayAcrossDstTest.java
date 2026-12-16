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
package com.arcadedb.server.backup;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The delay the scheduler waits for the next CRON execution is a span of real time. It was the difference of two LOCAL times, which
 * is an hour too long across a DST spring-forward and an hour too short across a fall-back: on those two nights of the year a
 * backup scheduled for 03:00 ran at 04:00, or at 02:00 and then again at 03:00 once the schedule was rebuilt.
 */
class CronScheduleDelayAcrossDstTest {
  private static final ZoneId     NEW_YORK = ZoneId.of("America/New_York");
  private static final ZoneOffset EDT      = ZoneOffset.ofHours(-4);
  private static final ZoneOffset EST      = ZoneOffset.ofHours(-5);

  @Test
  void aSpringForwardNightWaitsForTheInstantOfTheExpression() {
    // 2027-03-14: the clock jumps from 02:00 to 03:00, so 12:00 EST to 03:00 EDT is 14 hours of real time, not 15
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(newYork(2027, 3, 13, 12, 0, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(14).toMillis());
  }

  @Test
  void aFallBackNightWaitsForTheInstantOfTheExpression() {
    // 2027-11-07: 01:00 to 02:00 happens twice, so 12:00 EDT to 03:00 EST is 16 hours of real time, not 15
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(newYork(2027, 11, 6, 12, 0, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(16).toMillis());
  }

  @Test
  void aLocalTimeTheSpringForwardSkipsRunsWhenTheClockJumps() {
    // 02:30 does not exist on 2027-03-14: it runs at 03:00 EDT, the first instant after the gap
    final long delay = new CronScheduleParser("0 30 2 * * *").getDelayMillis(newYork(2027, 3, 13, 12, 0, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(14).toMillis());
  }

  @Test
  void aStartInsideTheRepeatedHourIsMeasuredFromItsOwnInstant() {
    // 01:50 on 2027-11-07 happens twice; this is the second one (EST). 03:00 EST is 70 minutes away. Read off the local clock alone
    // it would be taken for the first one (EDT), which is 130 minutes away
    final ZonedDateTime secondOccurrence = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 50), NEW_YORK, EST);
    assertThat(secondOccurrence.getOffset()).isEqualTo(EST);

    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(secondOccurrence);

    assertThat(delay).isEqualTo(Duration.ofMinutes(70).toMillis());
  }

  @Test
  void aTimeOfDayInsideTheRepeatedHourRunsOnce() {
    // Fired at 01:30 EDT on 2027-11-07: the 01:30 EST of the second pass is not a second run, the next one is 01:30 EST tomorrow
    final ZonedDateTime firstPass = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 30, 0, 5_000_000), NEW_YORK, EDT);
    assertThat(firstPass.getOffset()).isEqualTo(EDT);

    final long delay = new CronScheduleParser("0 30 1 * * *").getDelayMillis(firstPass);

    assertThat(delay).isEqualTo(Duration.ofHours(25).minusMillis(5).toMillis());
  }

  @Test
  void anHourlyScheduleKeepsItsPaceThroughTheRepeatedHour() {
    // Fired at 01:00 EDT on 2027-11-07: the next hour of real time is 01:00 EST, not 02:00 EST two hours later
    final ZonedDateTime firstPass = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 0, 0, 5_000_000), NEW_YORK, EDT);

    final long delay = new CronScheduleParser("0 0 * * * *").getDelayMillis(firstPass);

    assertThat(delay).isEqualTo(Duration.ofHours(1).minusMillis(5).toMillis());
  }

  @Test
  void aFrequentScheduleRunsThroughTheSecondPassOfTheRepeatedHour() {
    // Fired at 01:45 EDT on 2027-11-07: every 15 minutes, the next run is 01:00 EST, 15 minutes of real time later
    final ZonedDateTime lastOfFirstPass = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 45, 0, 5_000_000), NEW_YORK, EDT);
    final CronScheduleParser parser = new CronScheduleParser("0 */15 * * * *");

    assertThat(parser.getDelayMillis(lastOfFirstPass)).isEqualTo(Duration.ofMinutes(15).minusMillis(5).toMillis());

    // ... and from the second pass it goes on at the same pace, out of the repeated hour into 02:00 EST
    final ZonedDateTime lastOfSecondPass = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 45, 0, 5_000_000), NEW_YORK, EST);
    assertThat(parser.getDelayMillis(lastOfSecondPass)).isEqualTo(Duration.ofMinutes(15).minusMillis(5).toMillis());
  }

  @Test
  void aFrequentScheduleOutsideTheRepeatedHourIsUnchanged() {
    // Every 15 minutes, but only at 03:xx: nothing matches in the repeated hour, the next run is 03:00 EST
    final ZonedDateTime firstPass = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 45), NEW_YORK, EDT);

    final long delay = new CronScheduleParser("0 */15 3 * * *").getDelayMillis(firstPass);

    assertThat(delay).isEqualTo(Duration.ofMinutes(135).toMillis());
  }

  @Test
  void anOrdinaryDayIsUnchanged() {
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(newYork(2027, 6, 15, 2, 59, 0));

    assertThat(delay).isEqualTo(60_000L);
  }

  @Test
  void aLocalStartIsReadInTheDefaultZone() {
    // The LocalDateTime overload reads its start on the wall clock of the JVM default zone
    final TimeZone previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone(NEW_YORK));
    try {
      final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(LocalDateTime.of(2027, 3, 13, 12, 0));

      assertThat(delay).isEqualTo(Duration.ofHours(14).toMillis());
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  private static ZonedDateTime newYork(final int year, final int month, final int day, final int hour, final int minute,
      final int second) {
    return ZonedDateTime.of(year, month, day, hour, minute, second, 0, NEW_YORK);
  }
}
