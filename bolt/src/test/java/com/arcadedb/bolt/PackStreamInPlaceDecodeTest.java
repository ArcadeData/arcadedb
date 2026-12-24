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
package com.arcadedb.bolt;

import com.arcadedb.bolt.packstream.PackStreamReader;
import com.arcadedb.bolt.packstream.PackStreamWriter;
import com.arcadedb.bolt.structure.BoltStructureMapper;

import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #12641: a RUN message is decoded in place, and its parameters are copied only where a value
 * inside them changes. A bulk write of 500 rows of 1024 floats used to be rebuilt whole, every map and every list of it, to
 * hand on the same values.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PackStreamInPlaceDecodeTest {
  private static final byte SIG_DATE = 0x44; // 'D'

  // ---- the parameters are copied only where they change ----

  @Test
  void plainParametersAreHandedOnWithoutACopy() throws Exception {
    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeMapHeader(2);
    writer.writeString("rows");
    writer.writeListHeader(2);
    for (int row = 0; row < 2; row++) {
      writer.writeMapHeader(2);
      writer.writeString("id");
      writer.writeInteger(row);
      writer.writeString("embedding");
      writer.writeListHeader(3);
      writer.writeFloat(0.5);
      writer.writeFloat(1.5);
      writer.writeFloat(2.5);
    }
    writer.writeString("name");
    writer.writeString("bulk");

    final Map<?, ?> decoded = (Map<?, ?>) new PackStreamReader(writer.toByteArray()).readValue();
    final List<?> rows = (List<?>) decoded.get("rows");
    final Map<?, ?> firstRow = (Map<?, ?>) rows.get(0);
    final Object embedding = firstRow.get("embedding");

    final Object converted = BoltStructureMapper.fromPackStreamValue(decoded);

    // Without the fix every one of these was a fresh copy
    assertThat(converted).isSameAs(decoded);
    final List<?> convertedRows = (List<?>) ((Map<?, ?>) converted).get("rows");
    assertThat(convertedRows).isSameAs(rows);
    assertThat(convertedRows.get(0)).isSameAs(firstRow);
    assertThat(((Map<?, ?>) convertedRows.get(0)).get("embedding")).isSameAs(embedding);
    assertThat(embedding).isEqualTo(List.of(0.5, 1.5, 2.5));
  }

  @Test
  void mapIsCopiedFromTheFirstEntryThatChangesAndKeepsItsOrder() throws Exception {
    final LocalDate day = LocalDate.of(2026, 7, 2);
    final List<Object> untouched = new ArrayList<>(List.of(1L, 2L));

    final Map<String, Object> source = new LinkedHashMap<>();
    source.put("before", untouched);
    source.put("day", dateStructure(day));
    source.put("after", "text");
    source.put("lastDay", dateStructure(day.plusDays(1)));

    final Object converted = BoltStructureMapper.fromPackStreamValue(source);

    assertThat(converted).isNotSameAs(source);
    final Map<?, ?> convertedMap = (Map<?, ?>) converted;
    assertThat(new ArrayList<Object>(convertedMap.keySet())).containsExactly("before", "day", "after", "lastDay");
    assertThat(convertedMap.get("before")).isSameAs(untouched);
    assertThat(convertedMap.get("day")).isEqualTo(day);
    assertThat(convertedMap.get("after")).isEqualTo("text");
    assertThat(convertedMap.get("lastDay")).isEqualTo(day.plusDays(1));

    // The decoded map is left as it was read
    assertThat(source.get("day")).isInstanceOf(PackStreamReader.StructureValue.class);
    assertThat(source.get("lastDay")).isInstanceOf(PackStreamReader.StructureValue.class);
  }

  @Test
  @SuppressWarnings("unchecked")
  void listIsCopiedOnlyWhenAnElementChanges() throws Exception {
    final LocalDate day = LocalDate.of(2026, 7, 2);
    final List<Object> plain = new ArrayList<>(Arrays.asList(1L, "two", null, 3.0));
    assertThat(BoltStructureMapper.fromPackStreamValue(plain)).isSameAs(plain);

    final List<Object> withDate = new ArrayList<>(Arrays.asList(1L, null, dateStructure(day), "last"));
    final Object converted = BoltStructureMapper.fromPackStreamValue(withDate);

    assertThat(converted).isNotSameAs(withDate);
    assertThat((List<Object>) converted).containsExactly(1L, null, day, "last");
    assertThat(withDate.get(2)).isInstanceOf(PackStreamReader.StructureValue.class);
  }

  @Test
  void aChangeDeepInsideCopiesOnlyThePathToIt() throws Exception {
    final LocalDate day = LocalDate.of(2026, 7, 2);
    final List<Object> plainSibling = new ArrayList<>(List.of(1.0, 2.0));
    final Map<String, Object> changedRow = new LinkedHashMap<>();
    changedRow.put("embedding", plainSibling);
    changedRow.put("day", dateStructure(day));
    final Map<String, Object> plainRow = new LinkedHashMap<>();
    plainRow.put("id", 7L);

    final List<Object> rows = new ArrayList<>(List.of(plainRow, changedRow));
    final Map<String, Object> source = new LinkedHashMap<>();
    source.put("rows", rows);

    final Map<?, ?> converted = (Map<?, ?>) BoltStructureMapper.fromPackStreamValue(source);

    assertThat(converted).isNotSameAs(source);
    final List<?> convertedRows = (List<?>) converted.get("rows");
    assertThat(convertedRows).isNotSameAs(rows);
    assertThat(convertedRows.get(0)).isSameAs(plainRow);
    final Map<?, ?> convertedRow = (Map<?, ?>) convertedRows.get(1);
    assertThat(convertedRow).isNotSameAs(changedRow);
    assertThat(convertedRow.get("embedding")).isSameAs(plainSibling);
    assertThat(convertedRow.get("day")).isEqualTo(day);
  }

  @Test
  void aKeyThatIsNotAStringStillBecomesOne() {
    final Map<Object, Object> source = new LinkedHashMap<>();
    source.put("first", 1L);
    source.put(2L, "two");
    source.put("third", 3L);

    final Map<?, ?> converted = (Map<?, ?>) BoltStructureMapper.fromPackStreamValue(source);

    assertThat(converted).isNotSameAs(source);
    assertThat(new ArrayList<Object>(converted.keySet())).containsExactly("first", "2", "third");
    assertThat(converted.get("2")).isEqualTo("two");
  }

  // ---- the message is read in place ----

  @Test
  void integersOfEveryWidthKeepTheirSignAndByteOrder() throws Exception {
    final long[] values = { 0L, -1L, -16L, -17L, 127L, -128L, 128L, -129L, Short.MAX_VALUE, Short.MIN_VALUE, 32768L, -32769L,
        Integer.MAX_VALUE, Integer.MIN_VALUE, 2147483648L, -2147483649L, 0x0102030405060708L, Long.MAX_VALUE, Long.MIN_VALUE };

    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeListHeader(values.length);
    for (final long value : values)
      writer.writeInteger(value);

    final List<?> decoded = (List<?>) new PackStreamReader(writer.toByteArray()).readValue();
    assertThat(decoded).hasSize(values.length);
    for (int i = 0; i < values.length; i++)
      assertThat(decoded.get(i)).isEqualTo(values[i]);
  }

  @Test
  void floatsStringsAndBytesAreReadFromTheirPosition() throws Exception {
    final String text = "caf\u00e9 \u4e16\u754c \uD83D\uDE00";
    final byte[] blob = { 1, 2, 3, -1, 0 };

    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeListHeader(7);
    writer.writeFloat(Math.PI);
    writer.writeString(text);
    writer.writeFloat(-0.0);
    writer.writeBytes(blob);
    writer.writeFloat(Double.NaN);
    writer.writeString("");
    writer.writeFloat(Double.MIN_VALUE);

    final PackStreamReader reader = new PackStreamReader(writer.toByteArray());
    final List<?> decoded = (List<?>) reader.readValue();

    assertThat(decoded.get(0)).isEqualTo(Math.PI);
    assertThat(decoded.get(1)).isEqualTo(text);
    assertThat(Double.doubleToRawLongBits((Double) decoded.get(2))).isEqualTo(Double.doubleToRawLongBits(-0.0));
    assertThat((byte[]) decoded.get(3)).containsExactly(blob);
    assertThat((Double) decoded.get(4)).isNaN();
    assertThat(decoded.get(5)).isEqualTo("");
    assertThat(decoded.get(6)).isEqualTo(Double.MIN_VALUE);
    assertThat(reader.available()).isZero();
  }

  @Test
  void theBytesHandedBackAreNotAViewOfTheMessage() throws Exception {
    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeBytes(new byte[] { 10, 20, 30 });
    final byte[] message = writer.toByteArray();

    final byte[] decoded = (byte[]) new PackStreamReader(message).readValue();
    Arrays.fill(message, (byte) 0);

    assertThat(decoded).containsExactly(10, 20, 30);
  }

  @Test
  void availableCountsDownWithEveryValueRead() throws Exception {
    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeInteger(1L); // 1 byte
    writer.writeInteger(1000L); // marker + 2 bytes
    writer.writeFloat(1.0); // marker + 8 bytes
    final PackStreamReader reader = new PackStreamReader(writer.toByteArray());

    assertThat(reader.available()).isEqualTo(13);
    reader.readValue();
    assertThat(reader.available()).isEqualTo(12);
    reader.readValue();
    assertThat(reader.available()).isEqualTo(9);
    reader.readValue();
    assertThat(reader.available()).isZero();
    assertThatThrownBy(reader::readValue).isInstanceOf(EOFException.class);
  }

  @Test
  void aNumberCutShortIsAnEndOfFileAndNotARead() {
    // marker, then one byte fewer than the width needs
    final byte[][] truncated = { { (byte) 0xC8 }, // INT_8
        { (byte) 0xC9, 0x01 }, // INT_16
        { (byte) 0xCA, 0x01, 0x02, 0x03 }, // INT_32
        { (byte) 0xCB, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07 }, // INT_64
        { (byte) 0xC1, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07 }, // FLOAT
        { (byte) 0xD0 }, // STRING_8 without its length
        { (byte) 0xD1, 0x00 }, // STRING_16 with half its length
        { (byte) 0xD6, 0x00, 0x00, 0x00 }, // LIST_32 with three bytes of its size
        { (byte) 0xB1 } // TINY_STRUCT without its signature
    };

    for (final byte[] message : truncated)
      assertThatThrownBy(() -> new PackStreamReader(message).readValue()).as("message %s", Arrays.toString(message))
          .isInstanceOf(EOFException.class);

    assertThatThrownBy(() -> new PackStreamReader(new byte[0]).readValue()).isInstanceOf(EOFException.class);
  }

  @Test
  void rawReadsStopAtTheEndOfTheMessage() throws Exception {
    final PackStreamReader reader = new PackStreamReader(new byte[] { (byte) 0xFF, (byte) 0xFE, 0x00, 0x00, 0x01, 0x02, 0x7F, 0x09 });

    assertThat(reader.readRawShort()).isEqualTo(0xFFFE);
    assertThat(reader.readRawInt()).isEqualTo(0x0102);
    assertThat(reader.readRawByte()).isEqualTo(0x7F);
    assertThatThrownBy(() -> reader.readRawBytes(2)).isInstanceOf(EOFException.class);
    // a read that failed consumed nothing
    assertThat(reader.available()).isEqualTo(1);
    assertThat(reader.readRawBytes(1)).containsExactly(9);
    assertThatThrownBy(reader::readRawByte).isInstanceOf(EOFException.class);
  }

  // ---- a list is pre-sized up to 1024 elements, and reads the same on either side of it ----

  @Test
  void listsAroundThePresizeLimitAreReadWhole() throws Exception {
    for (final int size : new int[] { 1, 15, 16, 1023, 1024, 1025, 5000 }) {
      final PackStreamWriter writer = new PackStreamWriter();
      writer.writeListHeader(size);
      for (int i = 0; i < size; i++)
        writer.writeFloat(i + 0.25);

      final PackStreamReader reader = new PackStreamReader(writer.toByteArray());
      final List<?> decoded = (List<?>) reader.readValue();

      assertThat(decoded).as("list of %d", size).hasSize(size);
      assertThat(decoded.get(0)).isEqualTo(0.25);
      assertThat(decoded.get(size - 1)).isEqualTo(size - 1 + 0.25);
      assertThat(reader.available()).isZero();
    }
  }

  @Test
  void aDeclaredListLongerThanTheMessageIsStillRefused() {
    // LIST_16 of 1024 elements with a single byte behind it
    final byte[] message = { (byte) 0xD5, 0x04, 0x00, 0x01 };

    assertThatThrownBy(() -> new PackStreamReader(message).readValue()).hasMessageContaining("exceeds the remaining message bytes");
  }

  private static PackStreamReader.StructureValue dateStructure(final LocalDate day) throws Exception {
    final PackStreamWriter writer = new PackStreamWriter();
    writer.writeStructureHeader(SIG_DATE, 1);
    writer.writeValue(day.toEpochDay());
    return (PackStreamReader.StructureValue) new PackStreamReader(writer.toByteArray()).readValue();
  }
}
