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
package com.arcadedb.query.literal;

import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The literals a {@link LiteralScan} records, and the first identical one it finds for each (issue #13239: the search took a
 * string key and a map entry for every literal of a long list, which a bulk text pays on every statement).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LiteralScanTest {
  /** Several hundreds of distinct values written in a text of this many literals: all the sizes the table of the scan grows to. */
  private static final int[] SIZES = { 3, 16, 17, 40, 200, 1000, LiteralParameterizer.MAX_LITERALS };

  @Test
  void theFirstIdenticalLiteralIsTheOneABruteForceSearchFinds() {
    final Random random = new Random(13239);
    for (final int size : SIZES) {
      // few distinct values for a text with many duplicates, many for one with few: both shapes of a long list
      for (final int distinct : new int[] { 1, 7, size, size * 5 }) {
        final int[] types = new int[size];
        final String[] values = new String[size];
        final StringBuilder text = new StringBuilder();
        final int[] starts = new int[size];
        for (int i = 0; i < size; i++) {
          types[i] = 1 + random.nextInt(2);
          // same length for different values and a common prefix: what a list of RID positions looks like
          values[i] = "#12:" + random.nextInt(distinct);
          if (i % 5 == 0)
            // the same characters under the other token type are not the same literal
            values[i] = String.valueOf(random.nextInt(distinct));
          starts[i] = text.length();
          text.append(values[i]).append(' ');
        }

        final LiteralScan scan = new LiteralScan(text.toString());
        for (int i = 0; i < size; i++)
          scan.add(types[i], starts[i], starts[i] + values[i].length(), -1);

        assertThat(scan.size()).isEqualTo(size);
        for (int i = 0; i < size; i++) {
          int expected = -1;
          for (int j = 0; j < i && expected < 0; j++)
            if (types[j] == types[i] && values[j].equals(values[i]))
              expected = j;
          assertThat(scan.getDuplicateOf(i)).as("literal %d of %d, %d distinct", i, size, distinct).isEqualTo(expected);
        }
      }
    }
  }

  @Test
  void literalsWrittenToShareTheHashOfAStringAreToldApart() {
    // "Aa" and "BB" have the same String.hashCode(), so do all the texts made of the same number of them: 2^11 of them in all
    final int blocks = 11;
    final int size = 1 << blocks;
    final String[] values = new String[size];
    final StringBuilder text = new StringBuilder();
    final int[] starts = new int[size];
    for (int i = 0; i < size; i++) {
      final StringBuilder value = new StringBuilder();
      for (int b = 0; b < blocks; b++)
        value.append((i & (1 << b)) == 0 ? "Aa" : "BB");
      values[i] = value.toString();
      starts[i] = text.length();
      text.append(values[i]).append(' ');
    }
    assertThat(values[0].hashCode()).isEqualTo(values[size - 1].hashCode()).isEqualTo(values[size / 3].hashCode());

    final LiteralScan scan = new LiteralScan(text.toString());
    // every one twice: the second one is the duplicate of the first, and of no other
    for (int round = 0; round < 2; round++)
      for (int i = 0; i < size; i++)
        scan.add(1, starts[i], starts[i] + values[i].length(), -1);

    assertThat(scan.size()).isEqualTo(2 * size);
    assertThat(scan.isBulk()).isFalse();
    for (int i = 0; i < size; i++)
      assertThat(scan.getDuplicateOf(i)).isEqualTo(-1);
    assertThat(scan.getDuplicateOf(size)).isZero();
    assertThat(scan.getDuplicateOf(size + 5)).isEqualTo(5);
  }

  @Test
  void aTextIsNotRecordedPastTheFirstLiteralOverTheLimit() {
    final int size = LiteralParameterizer.MAX_LITERALS + 50;
    final StringBuilder text = new StringBuilder();
    final int[] starts = new int[size];
    for (int i = 0; i < size; i++) {
      starts[i] = text.length();
      text.append(i).append(' ');
    }

    final LiteralScan scan = new LiteralScan(text.toString());
    for (int i = 0; i < size; i++)
      scan.add(1, starts[i], text.indexOf(" ", starts[i]), -1);

    assertThat(scan.isBulk()).isTrue();
    assertThat(scan.size()).as("one over the limit: the text is bulk, and no more than that is known of it")
        .isEqualTo(LiteralParameterizer.MAX_LITERALS + 1);

    final LiteralScan atTheLimit = new LiteralScan(text.toString());
    for (int i = 0; i < LiteralParameterizer.MAX_LITERALS; i++)
      atTheLimit.add(1, starts[i], text.indexOf(" ", starts[i]), -1);
    assertThat(atTheLimit.isBulk()).isFalse();
    assertThat(atTheLimit.size()).isEqualTo(LiteralParameterizer.MAX_LITERALS);
  }

  @Test
  void aScanOfABulkTextRecordsNothingAndCarriesWhatWasLexed() {
    final Object lexed = new Object();
    final LiteralScan scan = LiteralScan.bulk("SELECT 1", lexed);

    assertThat(scan.isBulk()).isTrue();
    assertThat(scan.size()).isZero();
    assertThat(scan.getLexed()).isSameAs(lexed);
    assertThat(scan.getText()).isEqualTo("SELECT 1");

    final LiteralScan plain = new LiteralScan("SELECT 1");
    assertThat(plain.isBulk()).isFalse();
    assertThat(plain.getLexed()).isNull();
    plain.keepLexed(lexed);
    assertThat(plain.getLexed()).isSameAs(lexed);
  }

  @Test
  void aLongListOfLiteralsIsRecordedWithoutAllocatingForEachOne() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled(),
        "this JVM does not count the bytes a thread allocates");

    final int size = 4000;
    final StringBuilder text = new StringBuilder();
    final int[] starts = new int[size];
    final int[] ends = new int[size];
    for (int i = 0; i < size; i++) {
      starts[i] = text.length();
      text.append(i % 3000);
      ends[i] = text.length();
      text.append(',');
    }
    final String list = text.toString();

    final long thread = Thread.currentThread().threadId();
    long bytes = 0;
    final int rounds = 5;
    for (int round = 0; round < rounds + 3; round++) {
      final LiteralScan scan = new LiteralScan(list);
      final long before = threads.getThreadAllocatedBytes(thread);
      for (int i = 0; i < size; i++)
        scan.add(1, starts[i], ends[i], -1);
      if (round >= 3)
        bytes += threads.getThreadAllocatedBytes(thread) - before;
      assertThat(scan.getDuplicateOf(3500)).isEqualTo(500);
    }

    // the five arrays of positions, doubled up to the size of the list, and the table of the first literals of each text: a string
    // key and a map entry for each of the 4,000 literals alone cost 180 bytes each
    assertThat(bytes / rounds / size).as("bytes allocated to record a literal of a list of %d", size).isLessThan(100);
  }
}
