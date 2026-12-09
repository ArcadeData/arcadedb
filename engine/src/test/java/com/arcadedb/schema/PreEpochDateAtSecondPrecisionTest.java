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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.utility.DateUtils;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Date;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An instant before 1970 with a fractional second, written to a DATETIME_SECOND property as a {@code java.util.Date} or a
 * {@code Calendar}, was stored one second LATER than the same instant written as a {@code LocalDateTime}, an {@code Instant},
 * a {@code ZonedDateTime} or a number: the narrowing from milliseconds truncated toward zero, every other path floors.
 */
class PreEpochDateAtSecondPrecisionTest extends TestHelper {
  private static final long[] PRE_EPOCH_MILLIS = { -1L, -999L, -1000L, -1001L, -1500L, -1999L, -2000L, -86_400_001L };

  @Test
  void aDateBeforeTheEpochIsStoredInTheSecondItBelongsTo() {
    database.getSchema().createDocumentType("Event").createProperty("at", Type.DATETIME_SECOND);

    for (final long millis : PRE_EPOCH_MILLIS) {
      final LocalDateTime expected = LocalDateTime.ofEpochSecond(Math.floorDiv(millis, 1000L), 0, ZoneOffset.UTC);

      assertThat(storedAt(new Date(millis))).as("Date(%d)", millis).isEqualTo(expected);
      assertThat(storedAt(calendar(millis))).as("Calendar(%d)", millis).isEqualTo(expected);
      assertThat(storedAt(Instant.ofEpochMilli(millis))).as("Instant(%d)", millis).isEqualTo(expected);
      assertThat(storedAt(LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC))).as("LocalDateTime(%d)", millis)
          .isEqualTo(expected);
    }
  }

  @Test
  void aDateAfterTheEpochIsStillTruncatedToItsSecond() {
    database.getSchema().createDocumentType("Event").createProperty("at", Type.DATETIME_SECOND);

    assertThat(storedAt(new Date(0L))).isEqualTo(LocalDateTime.of(1970, 1, 1, 0, 0, 0));
    assertThat(storedAt(new Date(999L))).isEqualTo(LocalDateTime.of(1970, 1, 1, 0, 0, 0));
    assertThat(storedAt(new Date(1999L))).isEqualTo(LocalDateTime.of(1970, 1, 1, 0, 0, 1));
  }

  @Test
  void narrowingATimestampFloorsAndWideningStillSaturates() {
    assertThat(DateUtils.convertTimestamp(-1L, ChronoUnit.MILLIS, ChronoUnit.SECONDS)).isEqualTo(-1L);
    assertThat(DateUtils.convertTimestamp(-1000L, ChronoUnit.MILLIS, ChronoUnit.SECONDS)).isEqualTo(-1L);
    assertThat(DateUtils.convertTimestamp(-1001L, ChronoUnit.MILLIS, ChronoUnit.SECONDS)).isEqualTo(-2L);
    assertThat(DateUtils.convertTimestamp(-1L, ChronoUnit.MICROS, ChronoUnit.MILLIS)).isEqualTo(-1L);
    assertThat(DateUtils.convertTimestamp(-1_000_000_001L, ChronoUnit.NANOS, ChronoUnit.SECONDS)).isEqualTo(-2L);
    assertThat(DateUtils.convertTimestamp(1999L, ChronoUnit.MILLIS, ChronoUnit.SECONDS)).isEqualTo(1L);
    assertThat(DateUtils.convertTimestamp(Long.MIN_VALUE, ChronoUnit.NANOS, ChronoUnit.SECONDS)).isEqualTo(-9_223_372_037L);

    assertThat(DateUtils.convertTimestamp(Long.MAX_VALUE / 1000 + 1, ChronoUnit.SECONDS, ChronoUnit.MILLIS)).isEqualTo(Long.MAX_VALUE);
    assertThat(DateUtils.convertTimestamp(-5L, ChronoUnit.SECONDS, ChronoUnit.MILLIS)).isEqualTo(-5000L);
  }

  @Test
  void theTimestampOfADateAtSecondPrecisionFloorsToo() {
    assertThat(DateUtils.dateTimeToTimestamp(new Date(-1L), ChronoUnit.SECONDS)).isEqualTo(-1L);
    assertThat(DateUtils.dateTimeToTimestamp(calendar(-1500L), ChronoUnit.SECONDS)).isEqualTo(-2L);
    assertThat(DateUtils.dateTimeToTimestampExact(database, new Date(-1L), ChronoUnit.SECONDS)).isEqualTo(-1L);
    assertThat(DateUtils.dateTimeToTimestampExact(database, calendar(-1500L), ChronoUnit.SECONDS)).isEqualTo(-2L);
  }

  private Object storedAt(final Object value) {
    final MutableDocument document = database.newDocument("Event");
    document.set("at", value);
    database.transaction(document::save);
    return database.lookupByRID(document.getIdentity(), true).asDocument().get("at");
  }

  private static Calendar calendar(final long millis) {
    final Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(millis);
    return calendar;
  }
}
