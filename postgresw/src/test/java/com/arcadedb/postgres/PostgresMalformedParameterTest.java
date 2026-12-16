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
package com.arcadedb.postgres;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A Bind parameter that is no value of the type it was bound under is the client's mistake, answered {@code 22P02}
 * invalid_text_representation (text) or {@code 22P03} invalid_binary_representation (binary), as PostgreSQL answers it. The
 * decoders let their own failures out as they came: a buffer that ran out answered {@code XX000} internal_error with the message
 * {@code null}, a boolean, uuid, bytea, json or array literal that is not one answered {@code XX000} too, and a binary value wider
 * than its fixed-width type was read from its leading bytes: an int2 sent as the four bytes of the int 1 was the number 0.
 */
class PostgresMalformedParameterTest {
  private static final int TEXT_FORMAT   = 0;
  private static final int BINARY_FORMAT = 1;

  @Test
  void aBinaryValueOfAnotherWidthThanItsFixedWidthTypeIsInvalidBinaryRepresentation() {
    // oid, bytes in binary format
    final int[][] fixed = { { 16, 1 }, { 18, 1 }, { 20, 8 }, { 21, 2 }, { 23, 4 }, { 26, 4 }, { 700, 4 }, { 701, 8 }, { 1082, 4 },
        { 1083, 8 }, { 1114, 8 }, { 1184, 8 }, { 1266, 12 }, { 1186, 16 } };
    for (final int[] type : fixed) {
      // the right width is a value
      assertThat(PostgresType.deserialize(type[0], BINARY_FORMAT, new byte[type[1]])).as("oid %d at its width", type[0]).isNotNull();
      for (final int width : new int[] { 0, type[1] - 1, type[1] + 1, type[1] * 2 }) {
        if (width < 0 || width == type[1])
          continue;
        final Throwable refused = catchThrowable(() -> PostgresType.deserialize(type[0], BINARY_FORMAT, new byte[width]));
        assertThat(refused).as("oid %d given %d bytes", type[0], width).isNotNull();
        assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).as("oid %d given %d bytes", type[0], width).isEqualTo("22P03");
        assertThat(refused.getMessage()).as("message of oid %d given %d bytes", type[0], width).isNotNull().contains("binary");
      }
    }
  }

  @Test
  void anInt2SentAsFourBytesIsNotItsFirstTwoBytes() {
    // the four bytes of the int 1 were read as the int2 0
    final Throwable refused = catchThrowable(() -> PostgresType.deserialize(21, BINARY_FORMAT, new byte[] { 0, 0, 0, 1 }));
    assertThat(refused).isNotNull();
    assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).isEqualTo("22P03");
    assertThat(PostgresType.deserialize(21, BINARY_FORMAT, new byte[] { 0, 1 })).isEqualTo((short) 1);
  }

  @Test
  void aBooleanIsTrueWhateverNonZeroByteSaysIt() {
    // boolrecv reads a byte, and every value but 0 is true: 2 was false here, as the elements of a bool[] never were
    assertThat(PostgresType.deserialize(16, BINARY_FORMAT, new byte[] { 0 })).isEqualTo(false);
    assertThat(PostgresType.deserialize(16, BINARY_FORMAT, new byte[] { 1 })).isEqualTo(true);
    assertThat(PostgresType.deserialize(16, BINARY_FORMAT, new byte[] { 2 })).isEqualTo(true);
    assertThat(PostgresType.deserialize(16, BINARY_FORMAT, new byte[] { (byte) 0xFF })).isEqualTo(true);
  }

  @Test
  void aBinaryNumericThatEndsEarlyIsInvalidBinaryRepresentation() {
    final Throwable refused = catchThrowable(() -> PostgresType.deserialize(1700, BINARY_FORMAT, new byte[] { 0, 0 }));
    assertThat(refused).isNotNull();
    assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).isEqualTo("22P03");
    assertThat(refused.getMessage()).isNotNull();
  }

  @Test
  void anArrayElementOfAnotherWidthThanItsTypeIsInvalidBinaryRepresentation() {
    // int4[] {x}: the element is 2 bytes, then 8 bytes
    for (final int elementWidth : new int[] { 2, 8 }) {
      final ByteBuffer array = ByteBuffer.allocate(20 + 4 + elementWidth);
      array.putInt(1).putInt(0).putInt(23).putInt(1).putInt(1).putInt(elementWidth).put(new byte[elementWidth]);
      final Throwable refused = catchThrowable(() -> PostgresType.deserialize(1007, BINARY_FORMAT, array.array()));
      assertThat(refused).as("int4[] element of %d bytes", elementWidth).isNotNull();
      assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).isEqualTo("22P03");
    }
  }

  @Test
  void anArrayElementReadAsItsScalarIsHeldToTheWidthOfItsTypeToo() {
    // date[] (element oid 1082, 4 bytes), whose elements are read by the scalar decoder: {x} with x of 4, then 2, then 8 bytes
    assertThat(PostgresType.deserialize(1182, BINARY_FORMAT, binaryArray(1082, 4))).isEqualTo(List.of(LocalDate.of(2000, 1, 1)));
    for (final int elementWidth : new int[] { 2, 8 }) {
      final Throwable refused = catchThrowable(() -> PostgresType.deserialize(1182, BINARY_FORMAT, binaryArray(1082, elementWidth)));
      assertThat(refused).as("date[] element of %d bytes", elementWidth).isNotNull();
      assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).isEqualTo("22P03");
      assertThat(refused.getMessage()).contains("date").contains("4 bytes");
    }
  }

  @Test
  void aWellFormedArrayIsStillReadWithItsNullElements() {
    // int4[] {7, NULL, 9}: the width check must not refuse the -1 length that marks a NULL element
    final ByteBuffer array = ByteBuffer.allocate(20 + 8 + 4 + 8);
    array.putInt(1).putInt(1).putInt(23).putInt(3).putInt(1).putInt(4).putInt(7).putInt(-1).putInt(4).putInt(9);
    assertThat(PostgresType.deserialize(1007, BINARY_FORMAT, array.array())).isEqualTo(Arrays.asList(7, null, 9));
    // text[] {"abc"}: an element of a type with no fixed width takes any length
    final ByteBuffer texts = ByteBuffer.allocate(20 + 4 + 3);
    texts.putInt(1).putInt(0).putInt(25).putInt(1).putInt(1).putInt(3).put("abc".getBytes(StandardCharsets.UTF_8));
    assertThat(PostgresType.deserialize(1009, BINARY_FORMAT, texts.array())).isEqualTo(List.of("abc"));
  }

  @Test
  void aBinaryTimeOutOfTheDayIsInvalidBinaryRepresentation() {
    // time (oid 1083): int64 microseconds since midnight. One microsecond before it, the first of the next day, and a count whose
    // nanoseconds overflow a long (some of those wrap to a time of day, which was read as the value)
    assertThat(PostgresType.deserialize(1083, BINARY_FORMAT, ByteBuffer.allocate(8).putLong(86_399_999_999L).array()))
        .isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
    for (final long microseconds : new long[] { -1L, 86_400_000_000L, Long.MAX_VALUE, Long.MAX_VALUE / 1_000L + 1 }) {
      final Throwable refused = catchThrowable(
          () -> PostgresType.deserialize(1083, BINARY_FORMAT, ByteBuffer.allocate(8).putLong(microseconds).array()));
      assertThat(refused).as("time of %d microseconds", microseconds).isNotNull();
      assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).as("time of %d microseconds", microseconds).isEqualTo("22P03");
    }

    // timetz (oid 1266): the same time, then an int32 zone offset in seconds, which java.time holds up to 18 hours
    final Throwable offset = catchThrowable(
        () -> PostgresType.deserialize(1266, BINARY_FORMAT, ByteBuffer.allocate(12).putLong(0L).putInt(100_000).array()));
    assertThat(offset).isNotNull();
    assertThat(PostgresNetworkExecutor.sqlStateFor(offset)).isEqualTo("22P03");

    // time[] (oid 1183) {-1 microsecond}: the element is read by the same decoder
    final ByteBuffer array = ByteBuffer.allocate(20 + 4 + 8);
    array.putInt(1).putInt(0).putInt(1083).putInt(1).putInt(1).putInt(8).putLong(-1L);
    final Throwable element = catchThrowable(() -> PostgresType.deserialize(1183, BINARY_FORMAT, array.array()));
    assertThat(element).isNotNull();
    assertThat(PostgresNetworkExecutor.sqlStateFor(element)).isEqualTo("22P03");
  }

  @Test
  void aTextValueThatIsNotALiteralOfItsTypeIsInvalidTextRepresentation() {
    assertMalformedText(16, "x");        // bool
    assertMalformedText(16, "");
    assertMalformedText(2950, "1");      // uuid
    assertMalformedText(17, "\\xZZ");    // bytea
    assertMalformedText(17, "\\x123");
    assertMalformedText(1007, "{1,2");   // int4[]
    assertMalformedText(1009, "{a,\"b}"); // text[]
    assertMalformedText(18, "");         // "char"
    assertMalformedText(3802, "{");      // jsonb
    assertMalformedText(114, "{");       // json
  }

  @Test
  void whatTheEngineClassifiesKeepsItsCode() {
    assertThat(sqlStateOfText(23, "abc")).isEqualTo("22P02");
    assertThat(sqlStateOfText(21, "70000")).isEqualTo("22P02");
    assertThat(sqlStateOfText(1082, "2024-02-30")).isEqualTo("22007");
    assertThat(sqlStateOfText(1114, "2024-01-01 25:00:00")).isEqualTo("22007");
  }

  @Test
  void anUnknownTypeIsStillNotSupported() {
    final Throwable refused = catchThrowable(() -> PostgresType.deserialize(869, BINARY_FORMAT, new byte[4]));
    assertThat(refused).isInstanceOf(PostgresType.UnsupportedTypeException.class);
    assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).isEqualTo("0A000");
  }

  private static void assertMalformedText(final int oid, final String text) {
    final Throwable refused = catchThrowable(() -> PostgresType.deserialize(oid, TEXT_FORMAT, text.getBytes(StandardCharsets.UTF_8)));
    assertThat(refused).as("oid %d given '%s'", oid, text).isNotNull();
    assertThat(PostgresNetworkExecutor.sqlStateFor(refused)).as("oid %d given '%s'", oid, text).isEqualTo("22P02");
  }

  /** A one-dimensional binary array of one zeroed element of {@code elementWidth} bytes. */
  private static byte[] binaryArray(final int elementOid, final int elementWidth) {
    final ByteBuffer array = ByteBuffer.allocate(20 + 4 + elementWidth);
    array.putInt(1).putInt(0).putInt(elementOid).putInt(1).putInt(1).putInt(elementWidth).put(new byte[elementWidth]);
    return array.array();
  }

  private static String sqlStateOfText(final int oid, final String text) {
    return PostgresNetworkExecutor.sqlStateFor(
        catchThrowable(() -> PostgresType.deserialize(oid, TEXT_FORMAT, text.getBytes(StandardCharsets.UTF_8))));
  }
}
