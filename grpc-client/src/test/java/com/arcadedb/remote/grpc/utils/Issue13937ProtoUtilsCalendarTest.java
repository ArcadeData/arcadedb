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
package com.arcadedb.remote.grpc.utils;

import com.arcadedb.server.grpc.GrpcTemporalCodec;
import com.arcadedb.server.grpc.GrpcValue;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13937, gRPC side: the shared temporal encoder had no arm for {@link Calendar}, so {@link ProtoUtils} sent the
 * {@code GregorianCalendar[time=...,areFieldsSet=...]} debug dump of it as a {@code string_value}. It now travels as the
 * {@code datetime} timestamp a {@link Date} travels as, with the milliseconds kept.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13937ProtoUtilsCalendarTest {

  private static Calendar calendar(final String zone, final long millis) {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone(zone));
    calendar.setTimeInMillis(millis);
    return calendar;
  }

  @Test
  void aCalendarIsEncodedAsADatetimeTimestamp() {
    final GrpcValue encoded = ProtoUtils.toGrpcValue(calendar("UTC", 1709212455123L));

    assertThat(encoded.getKindCase()).isEqualTo(GrpcValue.KindCase.TIMESTAMP_VALUE);
    assertThat(encoded.getLogicalType()).isEqualTo(GrpcTemporalCodec.DATETIME);
    assertThat(encoded.getTimestampValue().getSeconds()).isEqualTo(1709212455L);
    assertThat(encoded.getTimestampValue().getNanos()).isEqualTo(123_000_000);
    // What a Date of the same instant gets: the engine stores the same DATETIME
    assertThat(encoded).isEqualTo(ProtoUtils.toGrpcValue(new Date(1709212455123L)));
    // The client reads a datetime timestamp as the UTC datetime it names, the same for the Calendar and for the Date
    assertThat(ProtoUtils.fromGrpcValue(encoded)).isEqualTo(LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123_000_000))
        .isEqualTo(ProtoUtils.fromGrpcValue(ProtoUtils.toGrpcValue(new Date(1709212455123L))));
  }

  @Test
  void theZoneOfTheCalendarDoesNotChangeTheInstant() {
    final long millis = 1709212455123L;

    assertThat(ProtoUtils.toGrpcValue(calendar("Asia/Tokyo", millis))).isEqualTo(ProtoUtils.toGrpcValue(calendar("UTC", millis)));
  }

  @Test
  void aCalendarBeforeTheEpochKeepsItsMilliseconds() {
    final GrpcValue encoded = ProtoUtils.toGrpcValue(calendar("UTC", -1500L));

    assertThat(encoded.getTimestampValue().getSeconds()).isEqualTo(-2L);
    assertThat(encoded.getTimestampValue().getNanos()).isEqualTo(500_000_000);
  }

  @Test
  void theSharedCodecHandlesACalendar() {
    assertThat(GrpcTemporalCodec.encode(calendar("UTC", 0L))).isNotNull();
  }
}
