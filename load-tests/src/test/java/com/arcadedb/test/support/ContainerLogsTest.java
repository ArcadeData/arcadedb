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
package com.arcadedb.test.support;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The streams the container logs go through (issue #16106). No Docker needed: {@link ContainerLogsIT} reads a real container.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ContainerLogsTest {

  @Test
  void aLogWithinTheLimitIsWrittenWhole() throws IOException {
    assertThat(headAndTail(4, 4, "")).isEmpty();
    assertThat(headAndTail(4, 4, "abc")).isEqualTo("abc");
    assertThat(headAndTail(4, 4, "abcd")).isEqualTo("abcd");
    assertThat(headAndTail(4, 4, "abcdef")).isEqualTo("abcdef");
    assertThat(headAndTail(4, 4, "abc", "def", "gh")).isEqualTo("abcdefgh");
  }

  @Test
  void aLogOverTheLimitKeepsItsStartAndItsEnd() throws IOException {
    assertThat(headAndTail(4, 4, "abcdefghi")).isEqualTo("abcd\n... 1 bytes left out ...\nfghi");
    assertThat(headAndTail(4, 4, "ab", "cdefg", "h", "ijklmn")).isEqualTo("abcd\n... 6 bytes left out ...\nklmn");
    // one write that goes round the ring more than once
    assertThat(headAndTail(2, 3, "abcdefghijklmnopqrstuvwxyz")).isEqualTo("ab\n... 21 bytes left out ...\nxyz");
  }

  @Test
  void linesAreFoundAcrossWrites() {
    assertThat(lines(100, "one\ntw", "o\n\nthr", "ee")).containsExactly("one", "two", "", "three");
    assertThat(lines(100, "one\n")).containsExactly("one");
    assertThat(lines(100)).isEmpty();
  }

  /** The character is cut by the end of a frame, not by the reader. */
  @Test
  void aCharacterSplitBetweenTwoWritesIsDecoded() {
    final List<String> found = new ArrayList<>();
    final byte[] bytes = "caffè\n".getBytes(StandardCharsets.UTF_8);
    try (final ContainerLogs.Lines lines = new ContainerLogs.Lines(found::add, 100)) {
      lines.write(bytes, 0, 5);
      lines.write(bytes, 5, bytes.length - 5);
    }
    assertThat(found).containsExactly("caffè");
  }

  @Test
  void aLineOverTheLimitComesInPieces() {
    assertThat(lines(4, "abcdefghij\nkl\n")).containsExactly("abcd", "efgh", "ij", "kl");
    assertThat(lines(4, "abcd\nefgh")).containsExactly("abcd", "efgh");
  }

  @Test
  void everyOccurrenceOfEveryMarkerIsCounted() {
    final int[] counts = new int[3];
    final String[] markers = { "gap", "SEVER", "absent" };
    ContainerLogs.addOccurrences("SEVER gap gap", markers, counts);
    ContainerLogs.addOccurrences("a gap", markers, counts);
    assertThat(counts).containsExactly(3, 1, 0);
  }

  private static String headAndTail(final int head, final int tail, final String... writes) throws IOException {
    final ByteArrayOutputStream written = new ByteArrayOutputStream();
    try (final ContainerLogs.HeadAndTail out = new ContainerLogs.HeadAndTail(written, head, tail)) {
      for (final String write : writes)
        out.write(write.getBytes(StandardCharsets.UTF_8));
    }
    return written.toString(StandardCharsets.UTF_8);
  }

  private static List<String> lines(final int maxLineBytes, final String... writes) {
    final List<String> found = new ArrayList<>();
    try (final ContainerLogs.Lines lines = new ContainerLogs.Lines(found::add, maxLineBytes)) {
      for (final String write : writes) {
        final byte[] bytes = write.getBytes(StandardCharsets.UTF_8);
        lines.write(bytes, 0, bytes.length);
      }
    }
    return found;
  }
}
