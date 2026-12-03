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
package com.arcadedb.server.http.handler;

import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import org.junit.jupiter.api.Test;

import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13937: the {@code $localTime} and {@code $offsetTime} markers the Java remote client sends for a {@link LocalTime} and an
 * {@link OffsetTime}, which reached the engine as a STRING because JSON has no time-of-day.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13937TypedTimeMarkersTest {

  @Test
  @SuppressWarnings("unchecked")
  void timeMarkersDecodeIntoTheirJavaType() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("local", Map.of("$localTime", "10:15:30.123456789"));
    in.put("offset", Map.of("$offsetTime", "10:15:30+02:00"));
    in.put("utc", Map.of("$offsetTime", "10:15:00Z"));
    in.put("nested", List.of(Map.of("$localTime", "01:02:03"), Map.of("k", Map.of("$offsetTime", "01:02:03-05:30"))));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("local")).isEqualTo(LocalTime.of(10, 15, 30, 123456789));
    assertThat(out.get("offset")).isEqualTo(OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)));
    assertThat(out.get("utc")).isEqualTo(OffsetTime.of(10, 15, 0, 0, ZoneOffset.UTC));
    final List<Object> nested = (List<Object>) out.get("nested");
    assertThat(nested.get(0)).isEqualTo(LocalTime.of(1, 2, 3));
    assertThat(((Map<String, Object>) nested.get(1)).get("k")).isEqualTo(OffsetTime.of(1, 2, 3, 0, ZoneOffset.ofHoursMinutes(-5, -30)));
  }

  @Test
  void malformedTimeMarkersAreRefused() {
    for (final Map<String, Object> marker : List.<Map<String, Object>>of(
        Map.of("$localTime", "25:00"), Map.of("$localTime", 5), Map.of("$localTime", "10:15:30+02:00"),
        Map.of("$offsetTime", "10:15:30"), Map.of("$offsetTime", "nope"), Map.of("$offsetTime", 5)))
      assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", marker))))
          .as(marker.toString())
          .isInstanceOf(RequestRefusedBeforeExecutionException.class);
  }
}
