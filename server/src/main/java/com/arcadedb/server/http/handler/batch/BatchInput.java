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
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * How the batch record streams read the request body as text: UTF-8, and strictly. {@code new InputStreamReader(input, UTF_8)}
 * replaces every malformed byte sequence with U+FFFD, so a body written in another encoding was loaded as a success with
 * replacement characters where the text had been.
 */
final class BatchInput {
  private BatchInput() {
  }

  static BufferedReader strictUtf8Reader(final InputStream input) {
    return new BufferedReader(new InputStreamReader(input,
        StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)), 65536);
  }

  /**
   * @param lineNumber the line being read, for the refusal: the reader decodes ahead of the line it returns, so the byte
   *                   sequence is at or after it
   *
   * @throws IllegalArgumentException when the body is not valid UTF-8, mapped to a 400 like every other refusal of a record
   */
  static String readLine(final BufferedReader reader, final int lineNumber) throws IOException {
    try {
      return reader.readLine();
    } catch (final CharacterCodingException error) {
      throw new IllegalArgumentException(
          "The request body is not valid UTF-8 at or after line " + lineNumber + " (" + error.getMessage() + "): send the batch as UTF-8",
          error);
    }
  }
}
