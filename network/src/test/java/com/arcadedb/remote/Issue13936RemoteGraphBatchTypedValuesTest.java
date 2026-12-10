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

import com.arcadedb.database.RID;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13936: the bulk loader of the HTTP remote client wrote every value it had no branch for as its {@code toString()}, so a
 * {@link Date} became "Thu Feb 29 13:14:15 WET 2024" (refused by a declared DATETIME property, which failed the whole load) and a
 * {@link LocalDateTime}, an {@link Instant} or a {@link LocalDate} on an undeclared property was stored as a STRING. It now writes
 * the typed markers the parameter and save routes write, which the batch endpoint decodes.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13936RemoteGraphBatchTypedValuesTest {

  private static String json(final Object value) {
    final StringBuilder sb = new StringBuilder();
    RemoteGraphBatch.appendJsonValue(sb, value);
    return sb.toString();
  }

  private static Calendar calendar() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1709212455123L);
    return calendar;
  }

  @Test
  void aDateIsAMillisecondsMarkerNotItsToString() {
    assertThat(json(new Date(1709212455123L))).isEqualTo("{\"$datetime\":1709212455123}");
  }

  @Test
  void aCalendarIsAMillisecondsMarker() {
    assertThat(json(calendar())).isEqualTo("{\"$datetime\":1709212455123}");
  }

  @Test
  void theJavaTimeTypesAreMarkersWithTheirIsoText() {
    assertThat(json(LocalDateTime.of(2024, 2, 29, 13, 14, 15))).isEqualTo("{\"$localDateTime\":\"2024-02-29T13:14:15\"}");
    assertThat(json(Instant.parse("2024-02-29T13:14:15.123Z"))).isEqualTo("{\"$instant\":\"2024-02-29T13:14:15.123Z\"}");
    assertThat(json(LocalDate.of(2024, 2, 29))).isEqualTo("{\"$date\":\"2024-02-29\"}");
    assertThat(json(ZonedDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneId.of("Europe/Rome"))))
        .isEqualTo("{\"$zonedDateTime\":\"2024-02-29T13:14:15+01:00[Europe/Rome]\"}");
    assertThat(json(OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneOffset.ofHours(2))))
        .isEqualTo("{\"$zonedDateTime\":\"2024-02-29T13:14:15+02:00\"}");
    assertThat(json(LocalTime.of(10, 15, 30))).isEqualTo("{\"$localTime\":\"10:15:30\"}");
    assertThat(json(OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)))).isEqualTo("{\"$offsetTime\":\"10:15:30+02:00\"}");
  }

  @Test
  void aDecimalAndALinkAreMarkersToo() {
    // A bare JSON number is read back as a double, and a link as a string: the same shapes the parameter route fixed in #12187
    assertThat(json(new BigDecimal("0.10"))).isEqualTo("{\"$decimal\":\"0.10\"}");
    assertThat(json(new RID(12, 3))).isEqualTo("{\"$rid\":\"#12:3\"}");
  }

  @Test
  void typedValuesNestedInAMapOrAListAreMarkers() {
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("at", new Date(1709212455123L));
    map.put("days", List.of(LocalDate.of(2024, 2, 29), "plain", 7));

    assertThat(json(map)).isEqualTo("{\"at\":{\"$datetime\":1709212455123},\"days\":[{\"$date\":\"2024-02-29\"},\"plain\",7]}");
  }

  @Test
  void plainScalarsAreUnchanged() {
    assertThat(json("a \"quoted\" text")).isEqualTo("\"a \\\"quoted\\\" text\"");
    assertThat(json(42)).isEqualTo("42");
    assertThat(json(1.5d)).isEqualTo("1.5");
    assertThat(json(true)).isEqualTo("true");
    assertThat(json(null)).isEqualTo("null");
    assertThat(json(7L)).isEqualTo("7");
    assertThat(json(new int[] { 1, 2 })).isEqualTo("[1,2]");
  }

  /** A non-lenient calendar holding an impossible date: asking it for its instant throws, halfway through a record. */
  private static Calendar impossibleCalendar() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setLenient(false);
    calendar.set(2024, Calendar.FEBRUARY, 30);
    return calendar;
  }

  @Test
  void aVertexWhoseValueCannotBeWrittenLeavesNoTraceInTheBatch() {
    final RemoteGraphBatch batch = new RemoteGraphBatch(null, new HashMap<>(), Integer.MAX_VALUE);

    assertThatThrownBy(() -> batch.createVertex("Person", "name", "Alice", "at", impossibleCalendar()))
        .isInstanceOf(IllegalArgumentException.class);

    // The refused vertex took no id: the next one is still the first of the batch
    assertThat(batch.createVertex("Person", "name", "Bob")).isEqualTo("v0");
  }

  @Test
  void anEdgeWhoseValueCannotBeWrittenLeavesNoTraceInTheBatch() {
    final RemoteGraphBatch batch = new RemoteGraphBatch(null, new HashMap<>(), Integer.MAX_VALUE);

    assertThatThrownBy(() -> batch.createEdge("KNOWS", "#3:0", "#3:1", "at", impossibleCalendar()))
        .isInstanceOf(IllegalArgumentException.class);

    // The refused edge left the batch without edges, so it still accepts vertices
    assertThat(batch.createVertex("Person", "name", "Bob")).isEqualTo("v0");
  }

  /**
   * The bulk loader and the parameter route are two writers of one value: each value must reach the server as the same marker
   * through both, so it is stored with the same type through {@code command}, {@code save()} and {@code batch()}.
   */
  @Test
  void theBatchWriterAgreesWithTheParameterEncoder() {
    final List<Object> values = List.of(new Date(1709212455123L), calendar(), LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123456789),
        Instant.parse("2024-02-29T13:14:15.123Z"), LocalDate.of(2024, 2, 29),
        ZonedDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneId.of("Europe/Rome")),
        OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneOffset.ofHours(2)), LocalTime.of(10, 15, 30),
        OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)), new BigDecimal("0.10"), new RID(12, 3));

    for (final Object value : values) {
      final Object parsed = new JSONObject("{\"v\":" + json(value) + "}").toMap().get("v");
      assertThat(parsed).as(value.getClass().getSimpleName()).isEqualTo(RemoteHttpComponent.encodeParameter(value));
    }
  }
}
