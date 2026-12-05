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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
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
  private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");

  private TimeZone previous;

  @BeforeEach
  void useNewYork() {
    previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone(NEW_YORK));
  }

  @AfterEach
  void restoreTheZone() {
    TimeZone.setDefault(previous);
  }

  @Test
  void aSpringForwardNightWaitsForTheInstantOfTheExpression() {
    // 2027-03-14: the clock jumps from 02:00 to 03:00, so 12:00 EST to 03:00 EDT is 14 hours of real time, not 15
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(LocalDateTime.of(2027, 3, 13, 12, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(14).toMillis());
  }

  @Test
  void aFallBackNightWaitsForTheInstantOfTheExpression() {
    // 2027-11-07: 01:00 to 02:00 happens twice, so 12:00 EDT to 03:00 EST is 16 hours of real time, not 15
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(LocalDateTime.of(2027, 11, 6, 12, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(16).toMillis());
  }

  @Test
  void aLocalTimeTheSpringForwardSkipsRunsWhenTheClockJumps() {
    // 02:30 does not exist on 2027-03-14: it runs at 03:00 EDT, the first instant after the gap
    final long delay = new CronScheduleParser("0 30 2 * * *").getDelayMillis(LocalDateTime.of(2027, 3, 13, 12, 0));

    assertThat(delay).isEqualTo(Duration.ofHours(14).toMillis());
  }

  @Test
  void aStartInsideTheRepeatedHourIsMeasuredFromItsOwnInstant() {
    // 01:50 on 2027-11-07 happens twice; this is the second one (EST). 03:00 EST is 70 minutes away. Read off the local clock alone
    // it would be taken for the first one (EDT), which is 130 minutes away
    final ZonedDateTime secondOccurrence = ZonedDateTime.ofLocal(LocalDateTime.of(2027, 11, 7, 1, 50), NEW_YORK,
        ZoneOffset.ofHours(-5));
    assertThat(secondOccurrence.getOffset()).isEqualTo(ZoneOffset.ofHours(-5));

    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(secondOccurrence);

    assertThat(delay).isEqualTo(Duration.ofMinutes(70).toMillis());
  }

  @Test
  void anOrdinaryDayIsUnchanged() {
    final long delay = new CronScheduleParser("0 0 3 * * *").getDelayMillis(LocalDateTime.of(2027, 6, 15, 2, 59));

    assertThat(delay).isEqualTo(60_000L);
  }
}
