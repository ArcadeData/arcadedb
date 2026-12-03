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
package com.arcadedb.server.grpc;

import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How a text that comes with a gRPC call is written in a log record.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcLogTextTest {
  private static final String MARK = "... (truncated)";

  @Test
  void aShortTextOfOneLineIsTheSameInstance() {
    final String text = "Database 'Beer' not found";
    assertThat(GrpcLogText.clean(text)).isSameAs(text);

    final String atTheLimit = "x".repeat(GrpcLogText.MAX_LENGTH);
    assertThat(GrpcLogText.clean(atTheLimit)).isSameAs(atTheLimit);
    assertThat(GrpcLogText.clean(null)).isNull();
  }

  @Test
  void aTextOfMoreLinesIsWrittenOnOne() {
    assertThat(GrpcLogText.clean("first\r\nsecond\nthird\rfourth fifth\u001B[0m")).isEqualTo(
        "first  second third fourth fifth [0m");
  }

  @Test
  void aLongTextIsCutAndMarked() {
    final String shown = GrpcLogText.clean("first\nsecond " + "x".repeat(100_000));

    assertThat(shown).startsWith("first second xxx").endsWith(MARK).doesNotContain("\n");
    assertThat(shown).hasSize(GrpcLogText.MAX_LENGTH + MARK.length());
  }

  @Test
  void theCutNeverSplitsASurrogatePair() {
    // A 1-char prefix shifts the pairs, so the cut falls between the two halves of one
    final String shown = GrpcLogText.clean("x" + "😀".repeat(GrpcLogText.MAX_LENGTH));

    final String kept = shown.substring(0, shown.length() - MARK.length());
    assertThat(kept).hasSize(GrpcLogText.MAX_LENGTH - 1);
    assertThat(Character.isLowSurrogate(kept.charAt(kept.length() - 1))).isTrue();
  }

  @Test
  void aThrowableKeepsItsClassesAndFramesWithEachMessageCleaned() {
    final IllegalStateException cause = new IllegalStateException("inner\nsecond line " + "y".repeat(10_000));
    final IllegalArgumentException failure = new IllegalArgumentException("outer\nsecond line", cause);

    final String trace = traceOf(GrpcLogText.forLog(failure));

    assertThat(trace).startsWith("java.lang.IllegalArgumentException: outer second line");
    assertThat(trace).contains("Caused by: java.lang.IllegalStateException: inner second line yyy");
    assertThat(trace).contains("at " + GrpcLogTextTest.class.getName() + ".aThrowableKeepsItsClassesAndFramesWithEachMessageCleaned");
    assertThat(trace).contains(MARK).doesNotContain("y".repeat(GrpcLogText.MAX_LENGTH + 1));
  }

  @Test
  void aThrowableWithoutAMessageIsNamedByItsClass() {
    assertThat(GrpcLogText.forLog(new UnsupportedOperationException())).hasToString("java.lang.UnsupportedOperationException");
    assertThat(GrpcLogText.forLog(null)).isNull();
  }

  @Test
  void aCauseChainThatLoopsIsCut() {
    final RuntimeException first = new RuntimeException("first");
    final RuntimeException second = new RuntimeException("second", first);
    first.initCause(second);

    int length = 0;
    for (Throwable current = GrpcLogText.forLog(first); current != null; current = current.getCause())
      length++;

    // The throwable itself and the causes that are copied
    assertThat(length).isEqualTo(GrpcLogText.MAX_CAUSES + 1);
  }

  private static String traceOf(final Throwable throwable) {
    final StringWriter writer = new StringWriter();
    throwable.printStackTrace(new PrintWriter(writer, true));
    return writer.toString();
  }
}
