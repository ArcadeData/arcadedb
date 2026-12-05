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
package com.arcadedb.server.http.handler.batch;

import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13936: a property of a JSONL batch line that is a typed marker ({@code {"$datetime": 1709212455123}}, the values the
 * Java remote client writes for a {@link Date}, a {@code java.time} value, a decimal or a link) is decoded into the Java value,
 * as the markers of a query parameter are, so the property is stored with the type the embedded API gives the same value.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13936JsonlBatchTypedMarkersTest {

  private static BatchRecord parse(final String line) throws Exception {
    try (final JsonlBatchRecordStream stream = new JsonlBatchRecordStream(
        new ByteArrayInputStream((line + "\n").getBytes(StandardCharsets.UTF_8)))) {
      assertThat(stream.hasNext()).isTrue();
      return stream.next();
    }
  }

  private static Object property(final BatchRecord record, final String name) {
    for (int i = 0; i < record.propertyCount; i++)
      if (name.equals(record.properties[i * 2]))
        return record.properties[i * 2 + 1];
    throw new AssertionError("no property " + name);
  }

  @Test
  void everyMarkerOfTheRemoteClientIsDecoded() throws Exception {
    final BatchRecord record = parse("{\"@type\":\"vertex\",\"@class\":\"VB\","
        + "\"date\":{\"$datetime\":1709212455123},"
        + "\"ldt\":{\"$localDateTime\":\"2024-02-29T13:14:15.123456789\"},"
        + "\"instant\":{\"$instant\":\"2024-02-29T13:14:15.123Z\"},"
        + "\"day\":{\"$date\":\"2024-02-29\"},"
        + "\"zoned\":{\"$zonedDateTime\":\"2024-02-29T13:14:15+01:00[Europe/Rome]\"},"
        + "\"lt\":{\"$localTime\":\"10:15:30\"},"
        + "\"ot\":{\"$offsetTime\":\"10:15:30+02:00\"},"
        + "\"dec\":{\"$decimal\":\"0.10\"},"
        + "\"rid\":{\"$rid\":\"#12:3\"}}");

    assertThat(property(record, "date")).isEqualTo(new Date(1709212455123L));
    assertThat(property(record, "ldt")).isEqualTo(LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123456789));
    assertThat(property(record, "instant")).isEqualTo(Instant.parse("2024-02-29T13:14:15.123Z"));
    assertThat(property(record, "day")).isEqualTo(LocalDate.of(2024, 2, 29));
    assertThat(property(record, "zoned")).isEqualTo(ZonedDateTime.of(2024, 2, 29, 13, 14, 15, 0, ZoneId.of("Europe/Rome")));
    assertThat(property(record, "lt")).isEqualTo(LocalTime.of(10, 15, 30));
    assertThat(property(record, "ot")).isEqualTo(OffsetTime.of(10, 15, 30, 0, ZoneOffset.ofHours(2)));
    assertThat(property(record, "dec")).isEqualTo(new BigDecimal("0.10"));
    assertThat(((BigDecimal) property(record, "dec")).scale()).isEqualTo(2);
    assertThat(property(record, "rid")).isEqualTo(new RID(12, 3));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aMarkerInsideAMapOrAListIsDecodedToo() throws Exception {
    final BatchRecord record = parse("{\"@type\":\"vertex\",\"@class\":\"VB\","
        + "\"m\":{\"at\":{\"$datetime\":1709212455123},\"plain\":1},"
        + "\"l\":[{\"$date\":\"2024-02-29\"},\"text\",7]}");

    assertThat(((Map<String, Object>) property(record, "m")).get("at")).isEqualTo(new Date(1709212455123L));
    assertThat(((Map<String, Object>) property(record, "m")).get("plain")).isEqualTo(1);
    assertThat((List<Object>) property(record, "l")).containsExactly(LocalDate.of(2024, 2, 29), "text", 7);
  }

  @Test
  void anEdgePropertyIsDecodedToo() throws Exception {
    final BatchRecord record = parse("{\"@type\":\"edge\",\"@class\":\"E\",\"@from\":\"a\",\"@to\":\"b\",\"since\":{\"$date\":\"2024-02-29\"}}");

    assertThat(property(record, "since")).isEqualTo(LocalDate.of(2024, 2, 29));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aValueThatIsNotAMarkerIsLeftAsItIs() throws Exception {
    final BatchRecord record = parse("{\"@type\":\"vertex\",\"@class\":\"VB\",\"s\":\"text\",\"n\":5,\"b\":true,\"z\":null,"
        + "\"two\":{\"$date\":\"2024-02-29\",\"other\":1},\"unknown\":{\"$other\":\"x\"},\"empty\":{}}");

    assertThat(property(record, "s")).isEqualTo("text");
    assertThat(property(record, "n")).isEqualTo(5);
    assertThat(property(record, "b")).isEqualTo(true);
    assertThat(property(record, "z")).isNull();
    // A map with more than the marker's one key is a map of the user, whatever its keys are called
    assertThat((Map<String, Object>) property(record, "two")).containsEntry("$date", "2024-02-29").containsEntry("other", 1);
    assertThat((Map<String, Object>) property(record, "unknown")).containsEntry("$other", "x");
    assertThat((Map<String, Object>) property(record, "empty")).isEmpty();
  }

  @Test
  void aMalformedMarkerIsRefusedWithItsLine() {
    assertThatThrownBy(() -> parse("{\"@type\":\"vertex\",\"@class\":\"VB\",\"d\":{\"$datetime\":\"yesterday\"}}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$datetime")
        .hasMessageContaining("line 1");
    assertThatThrownBy(() -> parse("{\"@type\":\"vertex\",\"@class\":\"VB\",\"d\":{\"$localTime\":\"25:00\"}}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$localTime");
  }
}
