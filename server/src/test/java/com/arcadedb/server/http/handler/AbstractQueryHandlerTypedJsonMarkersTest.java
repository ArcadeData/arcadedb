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

import com.arcadedb.database.RID;
import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the typed-JSON-marker decoder: {@code $bytes}, {@code $int8} (#4135), links, decimals and the temporal types.
 */
class AbstractQueryHandlerTypedJsonMarkersTest {

  @Test
  @SuppressWarnings("unchecked")
  void dateMarkerDecodesIntoLocalDate() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("d", Map.of("$date", "2024-01-15"));
    in.put("l", List.of(Map.of("$date", "2024-01-16")));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("d")).isEqualTo(LocalDate.of(2024, 1, 15));
    assertThat((List<Object>) out.get("l")).containsExactly(LocalDate.of(2024, 1, 16));
  }

  @Test
  void dateMarkerThatIsNotADateIsRefused() {
    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("d", Map.of("$date", "nope")))))
        .isInstanceOf(RequestRefusedBeforeExecutionException.class);
    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("d", Map.of("$date", 19737)))))
        .isInstanceOf(RequestRefusedBeforeExecutionException.class);
  }

  @Test
  void bytesMarkerDecodesBase64IntoByteArray() {
    final byte[] expected = { 1, 2, 3, -1, 127 };
    final String b64 = Base64.getEncoder().encodeToString(expected);
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$bytes", b64));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly(expected);
  }

  @Test
  void int8MarkerDecodesFloatArrayIntoByteArray() {
    // optimizeNumericArrays=true on the JSON parser hands an integer array as float[].
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", new float[] { 0f, 64f, 127f, -1f, -128f }));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly((byte) 0, (byte) 64, (byte) 127, (byte) -1, (byte) -128);
  }

  @Test
  void int8MarkerDecodesDoubleArrayIntoByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", new double[] { 0.0, 64.0, 127.0, -1.0, -128.0 }));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly((byte) 0, (byte) 64, (byte) 127, (byte) -1, (byte) -128);
  }

  @Test
  void int8MarkerDecodesLongArrayIntoByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", new long[] { 0L, 64L, 127L, -1L, -128L }));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly((byte) 0, (byte) 64, (byte) 127, (byte) -1, (byte) -128);
  }

  @Test
  void int8MarkerAcceptsByteRangeBoundaries() {
    // Pin the full signed-byte range explicitly: -128 and 127 must round-trip without rejection.
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", List.of(-128, 127)));

    final byte[] out = (byte[]) AbstractQueryHandler.decodeTypedJsonMarkers(in).get("q");
    assertThat(out).containsExactly((byte) -128, (byte) 127);
  }

  @Test
  void bytesMarkerAcceptsUrlSafeBase64() {
    // URL-safe base64 (RFC 4648 section 5) uses '-' and '_' in place of '+' and '/'. Common in
    // ML tooling that base64-encodes embeddings for transport - must decode transparently.
    final byte[] expected = { 1, -1, 2, -2, 127, -128 };
    final String urlSafe = Base64.getUrlEncoder().encodeToString(expected);
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$bytes", urlSafe));

    final byte[] out = (byte[]) AbstractQueryHandler.decodeTypedJsonMarkers(in).get("q");
    assertThat(out).containsExactly(expected);
  }

  @Test
  void mapWithNoMarkersReturnsSameReference() {
    // Performance contract: a parameter map with only scalar / non-marker values must not
    // allocate a new map - the original reference flows through unchanged.
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("a", 42);
    in.put("b", "hello");
    in.put("c", Map.of("status", "active"));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out).isSameAs(in);
  }

  @Test
  void int8MarkerDecodesIntArrayIntoByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", new int[] { 0, 64, 127, -1, -128 }));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly((byte) 0, (byte) 64, (byte) 127, (byte) -1, (byte) -128);
  }

  @Test
  void int8MarkerRejectsFractionalFloatValue() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", new float[] { 0.5f, 1f, 2f }));

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$int8")
        .hasMessageContaining("not an integer value");
  }

  @Test
  void int8MarkerEmptyArrayProducesEmptyByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", List.of()));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).isEmpty();
  }

  @Test
  void bytesMarkerEmptyStringProducesEmptyByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$bytes", ""));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).isEmpty();
  }

  @Test
  void int8MarkerNullValueIsRejected() {
    final Map<String, Object> in = new LinkedHashMap<>();
    final Map<String, Object> inner = new LinkedHashMap<>();
    inner.put("$int8", null);
    in.put("q", inner);

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$int8")
        .hasMessageContaining("null");
  }

  @Test
  void deeplyNestedPayloadIsRejected() {
    // Build a chain {"q": {"l1": {"l2": ... {"l40": "x"}}}} that exceeds the decoder's depth
    // ceiling and assert the wire-side guard fires before a JVM stack overflow can.
    Map<String, Object> deepest = new LinkedHashMap<>();
    deepest.put("leaf", "x");
    for (int i = 0; i < 40; i++) {
      final Map<String, Object> wrapper = new LinkedHashMap<>();
      wrapper.put("l" + i, deepest);
      deepest = wrapper;
    }
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", deepest);

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nesting exceeds");
  }

  @Test
  void bytesMarkerNullValueIsRejected() {
    // A single-key map with $bytes holding null is almost certainly a client mistake - surface it
    // as a wire error rather than passing the map through unchanged.
    final Map<String, Object> in = new LinkedHashMap<>();
    final Map<String, Object> inner = new LinkedHashMap<>();
    inner.put("$bytes", null);
    in.put("q", inner);

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$bytes")
        .hasMessageContaining("null");
  }

  @Test
  void int8MarkerNestedTwoLevelsIsDecoded() {
    // The decoder recurses through nested maps just as it does through nested lists.
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("outer", Map.of("inner", Map.of("$int8", List.of(1, 2, 3))));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    @SuppressWarnings("unchecked") final Map<String, Object> outer = (Map<String, Object>) out.get("outer");
    assertThat(outer.get("inner")).isInstanceOf(byte[].class);
    assertThat((byte[]) outer.get("inner")).containsExactly((byte) 1, (byte) 2, (byte) 3);
  }

  @Test
  void int8MarkerDecodesIntegerListIntoByteArray() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", List.of(0, 64, 127, -1, -128)));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("q")).containsExactly((byte) 0, (byte) 64, (byte) 127, (byte) -1, (byte) -128);
  }

  @Test
  void int8MarkerRejectsOutOfRangeElement() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", List.of(0, 200, 1)));

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$int8")
        .hasMessageContaining("out of byte range")
        .hasMessageContaining("200");
  }

  @Test
  void int8MarkerRejectsNonNumericElement() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$int8", List.of(0, "oops", 1)));

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$int8")
        .hasMessageContaining("must be a number");
  }

  @Test
  void bytesMarkerRejectsInvalidBase64() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("$bytes", "this is not base64!!!"));

    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(in))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("$bytes")
        .hasMessageContaining("base64");
  }

  @Test
  void multiKeyMapWithDollarBytesIsLeftAlone() {
    // Only single-key maps trigger the decoder; user data with leading-$ keys must round-trip.
    final Map<String, Object> in = new LinkedHashMap<>();
    final Map<String, Object> userData = new LinkedHashMap<>();
    userData.put("$bytes", "not-a-marker-because-other-keys");
    userData.put("note", "hello");
    in.put("q", userData);

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(Map.class);
    @SuppressWarnings("unchecked") final Map<String, Object> got = (Map<String, Object>) out.get("q");
    assertThat(got).containsEntry("$bytes", "not-a-marker-because-other-keys");
    assertThat(got).containsEntry("note", "hello");
  }

  @Test
  void unrelatedSingleKeyMapPassesThrough() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("q", Map.of("name", "Alice"));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("q")).isInstanceOf(Map.class);
    @SuppressWarnings("unchecked") final Map<String, Object> got = (Map<String, Object>) out.get("q");
    assertThat(got).containsExactlyEntriesOf(Map.of("name", "Alice"));
  }

  @Test
  void markersInsideListAreDecoded() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("batch", List.of(
        Map.of("$int8", List.of(1, 2, 3)),
        Map.of("$int8", List.of(4, 5, 6))));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("batch")).isInstanceOf(List.class);
    final List<?> batch = (List<?>) out.get("batch");
    assertThat(batch).hasSize(2);
    assertThat(batch.get(0)).isInstanceOf(byte[].class);
    assertThat((byte[]) batch.get(0)).containsExactly((byte) 1, (byte) 2, (byte) 3);
    assertThat(batch.get(1)).isInstanceOf(byte[].class);
    assertThat((byte[]) batch.get(1)).containsExactly((byte) 4, (byte) 5, (byte) 6);
  }

  @Test
  void ordinalKeyMapWithMarkersIsDecoded() {
    // Positional params (JSON array form) get ordinal string keys "0", "1", ... in
    // PostCommandHandler before reaching the decoder. Pin that the typed markers still resolve
    // when keyed ordinally so the positional-array call shape at the HTTP layer round-trips too.
    final byte[] expected = { 1, 2, 3 };
    final String b64 = Base64.getEncoder().encodeToString(expected);
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("0", Map.of("$bytes", b64));
    in.put("1", Map.of("$int8", List.of(0, 64, -1)));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("0")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("0")).containsExactly(expected);
    assertThat(out.get("1")).isInstanceOf(byte[].class);
    assertThat((byte[]) out.get("1")).containsExactly((byte) 0, (byte) 64, (byte) -1);
  }

  @Test
  void scalarValuesPassThrough() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("a", 42);
    in.put("b", "hello");
    in.put("c", List.of(1.0, 2.0, 3.0));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out).containsEntry("a", 42);
    assertThat(out).containsEntry("b", "hello");
    assertThat(out.get("c")).isEqualTo(List.of(1.0, 2.0, 3.0));
  }

  // Regression: #12187
  // The typed markers the Java remote client sends for a link, a decimal and the date-time types.
  @Test
  @SuppressWarnings("unchecked")
  void markersDecodeIntoTheirJavaType() {
    final Map<String, Object> in = new LinkedHashMap<>();
    in.put("rid", Map.of("$rid", "#12:3"));
    in.put("decimal", Map.of("$decimal", "0.10"));
    in.put("datetime", Map.of("$datetime", 1700000000123L));
    in.put("localDateTime", Map.of("$localDateTime", "2024-02-29T13:14:15.123456789"));
    in.put("instant", Map.of("$instant", "2023-11-14T22:13:20.123Z"));
    in.put("zoned", Map.of("$zonedDateTime", "2024-01-01T10:00:00+01:00[Europe/Rome]"));
    in.put("nested", List.of(Map.of("$rid", "#1:0"), Map.of("k", Map.of("$decimal", "1.230"))));

    final Map<String, Object> out = AbstractQueryHandler.decodeTypedJsonMarkers(in);

    assertThat(out.get("rid")).isEqualTo(new RID(12, 3));
    assertThat(out.get("decimal")).isEqualTo(new BigDecimal("0.10"));
    assertThat(((BigDecimal) out.get("decimal")).scale()).isEqualTo(2);
    assertThat(out.get("datetime")).isEqualTo(new Date(1700000000123L));
    assertThat(out.get("localDateTime")).isEqualTo(LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123456789));
    assertThat(out.get("instant")).isEqualTo(Instant.ofEpochMilli(1700000000123L));
    assertThat(out.get("zoned")).isEqualTo(ZonedDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneId.of("Europe/Rome")));
    final List<Object> nested = (List<Object>) out.get("nested");
    assertThat(nested.get(0)).isEqualTo(new RID(1, 0));
    assertThat(((Map<String, Object>) nested.get(1)).get("k")).isEqualTo(new BigDecimal("1.230"));
  }

  @Test
  void malformedMarkersAreRefused() {
    for (final Map<String, Object> marker : List.<Map<String, Object>>of(
        Map.of("$rid", "not a rid"), Map.of("$rid", 12),
        Map.of("$decimal", "1.2.3"), Map.of("$decimal", 1.5),
        Map.of("$datetime", "yesterday"), Map.of("$datetime", 1.5),
        Map.of("$localDateTime", "2024-13-01T00:00"), Map.of("$instant", 5), Map.of("$zonedDateTime", "2024-01-01")))
      assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", marker))))
          .as(marker.toString())
          .isInstanceOf(RequestRefusedBeforeExecutionException.class);
  }

  /**
   * A {@code $decimal} is as hostile as a JSON number token: {@code 1E+999999999} is a few bytes that {@code :p + 1} or
   * {@code :p.asLong()} would expand into a billion digits. It goes through the limits the JSON number parser applies (1000
   * characters, an exponent up to 1000), and is refused before it reaches the engine.
   */
  @Test
  void aDecimalBeyondTheJsonNumberLimitsIsRefused() {
    // the exponent is measured on its value whatever script its digits are written in (Arabic-Indic nines)
    final String nines = "٩٩٩٩٩٩٩٩٩";
    for (final String text : List.of("1E+999999999", "1E-999999999", "-1.5E999999999", "1".repeat(1001), "0." + "0".repeat(1000) + "1",
        "1E" + nines, "1E-" + nines))
      assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", Map.of("$decimal", text)))))
          .as(text.length() > 40 ? text.length() + " characters" : text)
          .isInstanceOf(RequestRefusedBeforeExecutionException.class)
          .hasMessageContaining("$decimal");
  }

  @Test
  void aDecimalWithinTheJsonNumberLimitsIsKept() {
    for (final String text : List.of("1E+1000", "1.2345E-30", "-0.10", "12345678901234567890.123456789", "1".repeat(1000),
        "1E١٠٠٠")) {
      final Object decoded = AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", Map.of("$decimal", text)))).get("p");
      assertThat(decoded).isEqualTo(new BigDecimal(text));
    }
  }

  /** {@code RID.is()} only checks for digit runs, so a record id that overflows an int or a long used to escape as a NumberFormatException. */
  @Test
  void aRecordIdBeyondTheNumericRangeIsRefusedBeforeExecution() {
    for (final String text : List.of("#99999999999:0", "#1:99999999999999999999", "#-99999999999:-1"))
      assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", Map.of("$rid", text)))))
          .as(text)
          .isInstanceOf(RequestRefusedBeforeExecutionException.class)
          .hasMessageContaining("$rid");
  }

  /** A JSON integer beyond the long range is parsed as a BigDecimal, and its longValue() would keep only the low 64 bits. */
  @Test
  void aDatetimeBeyondTheLongRangeIsRefused() {
    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(
        new LinkedHashMap<>(Map.of("p", Map.of("$datetime", new BigDecimal("18446744073709551617"))))))
        .isInstanceOf(RequestRefusedBeforeExecutionException.class)
        .hasMessageContaining("$datetime");

    assertThat(AbstractQueryHandler.decodeTypedJsonMarkers(new LinkedHashMap<>(Map.of("p", Map.of("$datetime", 5)))).get("p"))
        .isEqualTo(new Date(5L));
  }

  @Test
  void aZoneThatDoesNotExistIsRefused() {
    assertThatThrownBy(() -> AbstractQueryHandler.decodeTypedJsonMarkers(
        new LinkedHashMap<>(Map.of("p", Map.of("$zonedDateTime", "2024-01-01T10:00:00+01:00[Mars/Olympus]")))))
        .isInstanceOf(RequestRefusedBeforeExecutionException.class)
        .hasMessageContaining("$zonedDateTime");
  }

  // Regression: #13937
  // The {@code $localTime} and {@code $offsetTime} markers the Java remote client sends for a {@link LocalTime} and an
  // {@link OffsetTime}, which reached the engine as a STRING because JSON has no time-of-day.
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
