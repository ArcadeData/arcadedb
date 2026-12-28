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
package com.arcadedb.query.opencypher.executor.steps;

import java.io.Closeable;
import java.io.IOException;
import java.io.Reader;

/**
 * Splits a character stream into lines as {@link java.io.BufferedReader#readLine()} does ({@code \n}, {@code \r} or
 * {@code \r\n}, none of them part of the line), building no more of a line than its caller accepts.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class CsvLineReader implements Closeable {
  private static final char BYTE_ORDER_MARK = '\uFEFF';

  private final Reader  in;
  private final char[]  buffer = new char[8192];
  private       int     position;
  private       int     end;
  // The last line ended with '\r': a '\n' right after it belongs to the same terminator. Looked at with the next line, so
  // a source that pauses after '\r' does not hold back the line it ended
  private       boolean skipLineFeed;

  CsvLineReader(final Reader in) {
    this.in = in;
  }

  /** Consumes the byte order mark the source may start with. To be called before the first line is read. */
  void skipByteOrderMark() throws IOException {
    if ((position < end || fill()) && buffer[position] == BYTE_ORDER_MARK)
      position++;
  }

  /**
   * Reads the next line.
   *
   * @param maxLength longest line the caller accepts, zero or more. A longer one is returned cut at {@code maxLength + 1}
   *                  characters, which is how the caller tells, and the rest of it is left unread
   *
   * @return the line, {@code null} at the end of the source
   */
  String readLine(final int maxLength) throws IOException {
    StringBuilder line = null;
    while (true) {
      if (position == end && !fill())
        return line != null ? line.toString() : null;

      if (skipLineFeed) {
        skipLineFeed = false;
        if (buffer[position] == '\n') {
          position++;
          continue;
        }
      }

      final int start = position;
      int i = start;
      while (i < end && buffer[i] != '\n' && buffer[i] != '\r')
        i++;

      final int length = i - start;
      final int room = maxLength - (line != null ? line.length() : 0);
      if (length > room) {
        position = start + room + 1;
        return complete(line, start, room + 1);
      }
      if (i < end) {
        skipLineFeed = buffer[i] == '\r';
        position = i + 1;
        return complete(line, start, length);
      }

      // The line goes on past what has been read so far
      if (line == null)
        line = new StringBuilder(length * 2);
      line.append(buffer, start, length);
      position = end;
    }
  }

  private String complete(final StringBuilder line, final int start, final int length) {
    return line == null ? new String(buffer, start, length) : line.append(buffer, start, length).toString();
  }

  @Override
  public void close() throws IOException {
    in.close();
  }

  private boolean fill() throws IOException {
    int read;
    do
      read = in.read(buffer, 0, buffer.length);
    while (read == 0);

    position = 0;
    end = Math.max(read, 0);
    return read > 0;
  }
}
