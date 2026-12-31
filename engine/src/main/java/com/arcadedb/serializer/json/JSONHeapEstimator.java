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
package com.arcadedb.serializer.json;

/**
 * Estimates the heap the tree of a JSON text takes once parsed by {@link JSONObject} or {@link JSONArray}, with one pass over the
 * text and no allocation. The parser is lenient, so the pass reads what the lenient grammar reads: single quoted and unquoted
 * names and values, the three kinds of comments, {@code ;} as a separator, {@code =} and {@code =>} between a name and its value,
 * and the {@code null} of a missing array item. The result is an estimate from the size of each kind of node, not an exact measure.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class JSONHeapEstimator {
  private static final int OBJECT_BYTES  = 128;
  private static final int ARRAY_BYTES   = 104;
  /** A member costs its node, plus its name, which is counted as a value. */
  private static final int MEMBER_BYTES  = 56;
  private static final int VALUE_BYTES   = 88;
  private static final int BOOLEAN_BYTES = 24;
  private static final int NULL_BYTES    = 8;

  private JSONHeapEstimator() {
  }

  public static long estimateBytes(final String json) {
    final int length = json.length();
    long bytes = 0;
    // True right after '[' or a separator, where the next separator or ']' stands for a missing item
    boolean itemExpected = false;

    int i = 0;
    if (length > 0 && json.charAt(0) == '\uFEFF')
      i = 1;
    // The prefix the lenient reader skips
    if (json.startsWith(")]}'", i))
      i += 4;

    while (i < length) {
      final char c = json.charAt(i);
      switch (c) {
      case ' ', '\t', '\r', '\n', '\f' -> i++;
      case '{' -> {
        bytes += OBJECT_BYTES;
        itemExpected = false;
        i++;
      }
      case '[' -> {
        bytes += ARRAY_BYTES;
        itemExpected = true;
        i++;
      }
      case '}' -> {
        itemExpected = false;
        i++;
      }
      case ']' -> {
        if (itemExpected && i > 0 && json.charAt(i - 1) != '[')
          bytes += NULL_BYTES;
        itemExpected = false;
        i++;
      }
      case ',', ';' -> {
        if (itemExpected)
          bytes += NULL_BYTES;
        itemExpected = true;
        i++;
      }
      case ':', '=' -> {
        bytes += MEMBER_BYTES;
        itemExpected = false;
        i++;
        if (c == '=' && i < length && json.charAt(i) == '>')
          i++;
      }
      case '"', '\'' -> {
        int end = i + 1;
        boolean wide = false;
        while (end < length) {
          final char s = json.charAt(end);
          if (s == c)
            break;
          if (s == '\\')
            end++;
          else if (s > 0xFF)
            wide = true;
          end++;
        }
        final long chars = Math.min(end, length) - i - 1;
        bytes += VALUE_BYTES + (wide ? chars * 2 : chars);
        itemExpected = false;
        i = end + 1;
      }
      case '/', '#' -> {
        if (c == '/' && i + 1 < length && json.charAt(i + 1) == '*') {
          final int end = json.indexOf("*/", i + 2);
          i = end < 0 ? length : end + 2;
        } else if (c == '#' || (i + 1 < length && json.charAt(i + 1) == '/')) {
          while (i < length && json.charAt(i) != '\n' && json.charAt(i) != '\r')
            i++;
        } else
          i++;
      }
      default -> {
        int end = i + 1;
        while (end < length && !endsLiteral(json.charAt(end)))
          end++;
        final int chars = end - i;
        if (chars == 4 && json.regionMatches(true, i, "null", 0, 4))
          bytes += NULL_BYTES;
        else if ((chars == 4 && json.regionMatches(true, i, "true", 0, 4)) || (chars == 5 && json.regionMatches(true, i, "false", 0, 5)))
          bytes += BOOLEAN_BYTES;
        else
          bytes += VALUE_BYTES + chars;
        itemExpected = false;
        i = end;
      }
      }
    }
    return bytes;
  }

  private static boolean endsLiteral(final char c) {
    return switch (c) {
      case '{', '}', '[', ']', ':', ',', ';', '=', ' ', '\t', '\f', '\r', '\n', '/', '\\', '#' -> true;
      default -> false;
    };
  }
}
