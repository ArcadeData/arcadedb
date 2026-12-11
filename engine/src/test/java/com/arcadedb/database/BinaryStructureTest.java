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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class BinaryStructureTest {

  @Test
  void write() {
    addValues(new Binary());
  }

  @Test
  void read() {
    final Binary blob = new Binary();
    addValues(blob);

    blob.rewind();

    assertThat(blob.getByte()).isEqualTo((byte) 10);
    assertThat(blob.getShort()).isEqualTo((short) 10);
    assertThat(blob.getInt()).isEqualTo(10);
    assertThat(blob.getLong()).isEqualTo(10L);
    assertThat(blob.getNumber()).isEqualTo(10L);
    assertThat(blob.getString()).isEqualTo("ciao");
    assertThat(new String(blob.getBytes())).isEqualTo("ciao");
    final byte[] bytes = new byte[4];
    blob.getByteArray(bytes);
    assertThat(new String(bytes)).isEqualTo("ciao");
  }

  /**
   * #6217: the bulk region comparison a chunked read validates itself with. The properties that matter to it are
   * that both indexes are ABSOLUTE and independent (the same bytes at different offsets in the two buffers must
   * compare equal), that neither buffer's position moves, and that a buffer whose content does not start at array
   * index 0 - which is what a page view is - is compared from where its content really begins.
   */
  @Test
  void isSameRegionAs() {
    final Binary one = new Binary("--hello world--".getBytes());
    final Binary other = new Binary("hello world".getBytes());

    one.position(3);
    other.position(7);

    assertThat(one.isSameRegionAs(2, other, 0, 11)).isTrue();
    assertThat(one.isSameRegionAs(2, other, 0, 0)).as("an empty region is the same as any other").isTrue();
    assertThat(one.isSameRegionAs(8, other, 6, 5)).as("the same bytes at different offsets").isTrue();
    assertThat(one.isSameRegionAs(2, other, 1, 10)).as("shifted by one, so 'hello worl' against 'ello world'").isFalse();
    assertThat(one.isSameRegionAs(0, other, 0, 11)).isFalse();

    assertThat(one.position()).as("comparing must not move either position").isEqualTo(3);
    assertThat(other.position()).isEqualTo(7);

    // A buffer whose content begins past the start of its array, as every page view is.
    final Binary sliced = new Binary(java.nio.ByteBuffer.wrap("--hello world".getBytes()).position(2).slice());
    assertThat(sliced.isSameRegionAs(0, other, 0, 11)).isTrue();
    assertThat(other.isSameRegionAs(0, sliced, 0, 11)).isTrue();
  }

  private void addValues(final BinaryStructure blob) {
    int size = 0;
    assertThat(blob.size()).isEqualTo(size);

    blob.putByte((byte) 10);
    size += Binary.BYTE_SERIALIZED_SIZE;
    assertThat(blob.size()).isEqualTo(size);

    blob.putShort((short) 10);
    size += Binary.SHORT_SERIALIZED_SIZE;
    assertThat(blob.size()).isEqualTo(size);

    blob.putInt(10);
    size += Binary.INT_SERIALIZED_SIZE;
    assertThat(blob.size()).isEqualTo(size);

    blob.putLong(10L);
    size += Binary.LONG_SERIALIZED_SIZE;
    assertThat(blob.size()).isEqualTo(size);

    int added = blob.putNumber(10);
    assertThat(added).isEqualTo(1);
    size += added;
    assertThat(blob.size()).isEqualTo(size);

    added = blob.putString("ciao");
    assertThat(added).isEqualTo(5);
    size += added;
    assertThat(blob.size()).isEqualTo(size);

    added = blob.putBytes("ciao".getBytes());
    assertThat(added).isEqualTo(5);
    size += added;
    assertThat(blob.size()).isEqualTo(size);

    blob.putByteArray("ciao".getBytes());
    size += 4;
    assertThat(blob.size()).isEqualTo(size);
  }

  /**
   * Regression test for #11709: Binary grew its buffer to the next multiple of its allocation chunk (512 bytes by default), so
   * writing N bytes in small pieces reallocated and copied the whole buffer about N / 512 times, and reading or writing a large
   * record cost about the square of its size.
   */
  @Nested
  class BinaryGeometricGrowth extends TestHelper {

    // Regression: #11709
    /** Reallocations while writing 4 MB in 100-byte pieces: logarithmic in the size, not 4 MB / 512. */
    @Test
    void writingInSmallPiecesReallocatesLogarithmically() {
      final Binary binary = new Binary();
      final byte[] piece = new byte[100];
      Arrays.fill(piece, (byte) 7);
      byte[] content = binary.getContent();
      int reallocations = 0;
      for (int i = 0; i < 4 * 1024 * 1024 / piece.length; i++) {
        binary.putByteArray(piece);
        if (binary.getContent() != content) {
          content = binary.getContent();
          ++reallocations;
        }
      }
      assertThat(reallocations).isLessThan(64);
      assertThat(binary.size()).isGreaterThanOrEqualTo(4 * 1024 * 1024 / piece.length * piece.length);
    }

    // Regression: #11709
    /** The same with append, as a multi-page record is assembled one page chunk at a time. */
    @Test
    void appendingChunksReallocatesLogarithmically() {
      final Binary chunk = new Binary(new byte[60_000]);
      final Binary record = new Binary();
      byte[] content = record.getContent();
      int reallocations = 0;
      for (int i = 0; i < 200; i++) {
        record.append(chunk);
        if (record.getContent() != content) {
          content = record.getContent();
          ++reallocations;
        }
      }
      assertThat(reallocations).isLessThan(32);
      assertThat(record.size()).isEqualTo(200 * 60_000);
    }

    // Regression: #11709
    /** A size the caller asked for in advance is still what the first growth gives it. */
    @Test
    void aPresizedChunkIsKept() {
      final Binary binary = new Binary(16);
      binary.setAllocationChunkSize(100_000);
      binary.putByteArray(new byte[1_000]);
      assertThat(binary.capacity()).isGreaterThanOrEqualTo(100_000);
    }

    // Regression: #11709
    /** Large records keep their content through a write and a read. */
    @Test
    void largeRecordsRoundTrip() {
      final String big = "x".repeat(3 * 1024 * 1024) + "end";
      final List<String> list = new ArrayList<>();
      for (int i = 0; i < 50_000; i++)
        list.add("tok" + i);
      database.transaction(() -> {
        database.getSchema().createDocumentType("D");
        database.newDocument("D").set("k", 1, "big", big, "list", list).save();
      });
      database.transaction(() -> database.command("sql", "UPDATE D SET small = 1 WHERE k = 1"));
      try (final ResultSet rs = database.query("sql", "SELECT big, list, small FROM D WHERE k = 1")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("big")).isEqualTo(big);
        assertThat(row.<List<String>>getProperty("list")).containsExactlyElementsOf(list);
        assertThat(row.<Integer>getProperty("small")).isEqualTo(1);
      }
    }
  }
}
