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

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * How the batch record streams read the request body as text: UTF-8, and strictly. {@code new InputStreamReader(input, UTF_8)}
 * replaces every malformed byte sequence with U+FFFD, so a body written in another encoding was loaded as a success with
 * replacement characters where the text had been.
 * <p>
 * The reader still replaces rather than reports, but with a character a valid body cannot produce, and the line holding it is
 * the one refused. A reporting decoder ({@code CodingErrorAction.REPORT}) throws from the read that meets the sequence and
 * discards what that read had already decoded, up to a whole buffer of valid lines before it: the records on them were never
 * loaded, the line named in the refusal was the first of that buffer rather than the offending one, and how many records
 * preceded the refusal depended on how the body happened to be chunked on the wire. Marking the sequence keeps every line
 * before it, names the exact line, and makes the partial-commit counters of the 400 a function of the payload alone.
 */
final class BatchInput {
  /**
   * What a malformed sequence is decoded to: a low surrogate. The UTF-8 decoder refuses an encoded surrogate and emits a low
   * one only as the second half of a pair, so this character with no high surrogate before it can only be the replacement. A
   * U+FFFD cannot play that part, because a client may really have sent one.
   */
  private static final char   MALFORMED        = '\uDC00';
  private static final String MALFORMED_STRING = String.valueOf(MALFORMED);

  private BatchInput() {
  }

  static BufferedReader strictUtf8Reader(final InputStream input) {
    return new BufferedReader(new InputStreamReader(input,
        StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPLACE)
            .onUnmappableCharacter(CodingErrorAction.REPLACE).replaceWith(MALFORMED_STRING)), 65536);
  }

  /**
   * Refuses a line read from {@link #strictUtf8Reader} that holds a byte sequence which is not UTF-8.
   * <p>
   * A {@link MalformedBatchRecordException}, not a plain {@link IllegalArgumentException}: these are bytes that did not form a
   * record, and an upload cut inside a multi-byte character ends in exactly such a sequence, so the handler has to check for
   * a truncated body before it blames the line on the client (issue #5470).
   *
   * @param lineNumber the line just read, for the refusal
   *
   * @throws MalformedBatchRecordException when the line is not valid UTF-8, mapped to a 400 like every other refusal of a record
   */
  static void requireValidUtf8(final String line, final int lineNumber) {
    for (int i = line.indexOf(MALFORMED); i >= 0; i = line.indexOf(MALFORMED, i + 1))
      if (i == 0 || !Character.isHighSurrogate(line.charAt(i - 1)))
        throw new MalformedBatchRecordException(
            "The request body is not valid UTF-8 at line " + lineNumber + ": send the batch as UTF-8");
  }
}
