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
package com.arcadedb.remote;

import org.junit.jupiter.api.Test;

import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13937: a {@link Calendar}, a {@link LocalTime} and an {@link OffsetTime} parameter went on the wire as the JSON the
 * serializer writes for them (epoch millis, and the ISO text of the time), so an undeclared property stored a LONG and a STRING
 * where the embedded API stores a DATETIME, a LOCAL_TIME and an OFFSET_TIME. They now travel as the {@code $datetime},
 * {@code $localTime} and {@code $offsetTime} markers the server decodes.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13937EncodeCalendarAndTimeParametersTest {

  private static Calendar calendar() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1709212455123L);
    return calendar;
  }

  @Test
  void calendarBecomesADatetimeMarker() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("c", calendar());

    final Map<String, Object> out = RemoteHttpComponent.encodeParameters(in);

    assertThat(out.get("c")).isEqualTo(Map.of("$datetime", 1709212455123L));
  }

  @Test
  void localTimeBecomesALocalTimeMarker() {
    assertThat(RemoteHttpComponent.encodeParameter(LocalTime.of(10, 15, 30, 123456789)))
        .isEqualTo(Map.of("$localTime", "10:15:30.123456789"));
    // The seconds are always spelled, as the gRPC encoder spells them
    assertThat(RemoteHttpComponent.encodeParameter(LocalTime.of(10, 15))).isEqualTo(Map.of("$localTime", "10:15:00"));
  }

  @Test
  void offsetTimeBecomesAnOffsetTimeMarker() {
    assertThat(RemoteHttpComponent.encodeParameter(OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2))))
        .isEqualTo(Map.of("$offsetTime", "10:15:30+02:00"));
    assertThat(RemoteHttpComponent.encodeParameter(OffsetTime.of(10, 15, 0, 0, ZoneOffset.UTC)))
        .isEqualTo(Map.of("$offsetTime", "10:15:00Z"));
  }

  @Test
  void theMarkerTextParsesBackToTheSameValue() {
    final LocalTime localTime = LocalTime.of(23, 59, 59, 999_000_000);
    final OffsetTime offsetTime = OffsetTime.of(0, 0, 1, 5, ZoneOffset.ofHoursMinutes(-5, -30));

    @SuppressWarnings("unchecked")
    final Map<String, Object> local = (Map<String, Object>) RemoteHttpComponent.encodeParameter(localTime);
    @SuppressWarnings("unchecked")
    final Map<String, Object> offset = (Map<String, Object>) RemoteHttpComponent.encodeParameter(offsetTime);

    // The server decodes the markers with LocalTime::parse and OffsetTime::parse
    assertThat(LocalTime.parse((String) local.get("$localTime"))).isEqualTo(localTime);
    assertThat(OffsetTime.parse((String) offset.get("$offsetTime"))).isEqualTo(offsetTime);
  }

  @Test
  void theNewTypesNestedInACollectionOrAMapAreEncodedToo() {
    final Object out = RemoteHttpComponent.encodeParameter(
        List.of(calendar(), Map.of("at", LocalTime.of(1, 2, 3)), OffsetTime.of(1, 2, 3, 0, ZoneOffset.UTC)));

    assertThat(out).isEqualTo(List.of(Map.of("$datetime", 1709212455123L), Map.of("at", Map.of("$localTime", "01:02:03")),
        Map.of("$offsetTime", "01:02:03Z")));
  }
}
