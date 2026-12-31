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

import io.undertow.server.RequestTooBigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14079: the body of an HTTP request was read through a scratch buffer of 8 KB whatever its size, so a query
 * of 39 bytes cost 8 KB of garbage. {@link AbstractServerHttpHandler#readBody} reads a body that declares its length
 * straight into an array of that length.
 * <p>
 * The stream of these tests records the largest read it was asked for, which is the size of the buffer the reader
 * allocated: a deterministic statement of the defect, where an allocation budget measured on a live server moves with
 * the JDK and the collector.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class HttpRequestBodyReadTest {
  private static final long NO_CAP = 0;

  @ParameterizedTest
  @ValueSource(ints = { 1, 39, 511, 512, 513, 8191, 8192, 8193, 100_000, 1024 * 1024, 1024 * 1024 + 5 })
  void aBodyOfTheDeclaredLengthArrivesIntact(final int length) throws IOException {
    final byte[] body = body(length);

    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, Integer.MAX_VALUE), length, NO_CAP)).isEqualTo(body);
    // In several reads, none of them aligned with a buffer
    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, 7), length, NO_CAP)).isEqualTo(body);
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 1, 39, 512, 8192, 8193, 100_000 })
  void aBodyThatDeclaresNoLengthArrivesIntact(final int length) throws IOException {
    final byte[] body = body(length);

    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, Integer.MAX_VALUE), -1, NO_CAP)).isEqualTo(body);
    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, 7), -1, NO_CAP)).isEqualTo(body);
  }

  /** The regression of issue #14079: on the code before the fix the stream is asked for 8192 bytes. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 39, 512, 4000 })
  void aSmallDeclaredBodyIsNotReadThroughALargerBuffer(final int length) throws IOException {
    final RecordingStream in = new RecordingStream(body(length), Integer.MAX_VALUE);

    AbstractServerHttpHandler.readBody(in, length, NO_CAP);

    assertThat(in.largestReadAskedFor).as("the largest buffer a body of %d bytes was read into", length).isLessThanOrEqualTo(length);
  }

  @Test
  void aBodyLongerThanItDeclaresIsNotTruncated() throws IOException {
    for (final int actual : new int[] { 11, 40, 5000, 100_000 }) {
      final byte[] body = body(actual);

      assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, Integer.MAX_VALUE), 10, NO_CAP)).isEqualTo(body);
      assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, 7), 10, NO_CAP)).isEqualTo(body);
    }
  }

  @Test
  void aBodyShorterThanItDeclaresIsHandedBackAtItsRealLength() throws IOException {
    final byte[] body = body(10);

    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(body, Integer.MAX_VALUE), 5000, NO_CAP)).isEqualTo(body);
    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(new byte[0], Integer.MAX_VALUE), 5000, NO_CAP)).isEmpty();
  }

  @Test
  void aBodyAtTheCapIsServedAndOneByteMoreIsRefused() throws IOException {
    final int cap = 1024;
    final byte[] atTheCap = body(cap);

    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(atTheCap, Integer.MAX_VALUE), cap, cap)).isEqualTo(atTheCap);
    assertThat(AbstractServerHttpHandler.readBody(new RecordingStream(atTheCap, Integer.MAX_VALUE), -1, cap)).isEqualTo(atTheCap);

    // Declared honestly, not declared at all, and understated so that the body starts on the exact-length path
    assertRefused(body(cap + 1), cap + 1, cap);
    assertRefused(body(cap + 1), -1, cap);
    assertRefused(body(cap + 1), cap, cap);
    assertRefused(body(cap * 20), 39, cap);
  }

  @Test
  void aDeclaredLengthOverTheCapIsRefused() {
    // A cap under one read buffer: the declared length is within the pre-size ceiling and over the cap, so it must
    // not take the exact-length path, which would answer the body without ever asking the cap
    final RecordingStream in = new RecordingStream(body(4000), Integer.MAX_VALUE);

    assertThatThrownBy(() -> AbstractServerHttpHandler.readBody(in, 4000, 1024)).isInstanceOf(UncheckedIOException.class)
        .hasCauseInstanceOf(RequestTooBigException.class);
  }

  private static void assertRefused(final byte[] body, final long declaredLength, final long cap) {
    for (final int perRead : new int[] { Integer.MAX_VALUE, 7 })
      assertThatThrownBy(() -> AbstractServerHttpHandler.readBody(new RecordingStream(body, perRead), declaredLength, cap))
          .isInstanceOf(UncheckedIOException.class)
          .hasCauseInstanceOf(RequestTooBigException.class)
          .hasMessageContaining("arcadedb.server.httpBodyContentMaxSize");
  }

  private static byte[] body(final int length) {
    final byte[] body = new byte[length];
    for (int i = 0; i < length; i++)
      body[i] = (byte) (i * 31 + 7);
    return body;
  }

  /** Serves {@code content} at most {@code perRead} bytes at a time and remembers the largest read it was asked for. */
  private static final class RecordingStream extends InputStream {
    private final byte[] content;
    private final int    perRead;
    private       int    position;
    private       int    largestReadAskedFor;

    private RecordingStream(final byte[] content, final int perRead) {
      this.content = content;
      this.perRead = perRead;
    }

    @Override
    public int read() {
      largestReadAskedFor = Math.max(largestReadAskedFor, 1);
      return position < content.length ? content[position++] & 0xFF : -1;
    }

    @Override
    public int read(final byte[] buffer, final int offset, final int length) {
      largestReadAskedFor = Math.max(largestReadAskedFor, length);
      if (position >= content.length)
        return -1;
      final int served = Math.min(Math.min(length, perRead), content.length - position);
      System.arraycopy(content, position, buffer, offset, served);
      position += served;
      return served;
    }
  }
}
