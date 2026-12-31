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
package com.arcadedb.schema;

import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONObject;

import java.util.Collections;

/**
 * How many bytes a value kept in the schema takes in {@code schema.json}, and the limit on one value: a custom value of a type or
 * of a property (its key included) and the default value of a property. The whole document is written again by every schema change.
 * <p>
 * A value a database already holds is loaded whatever its size, and can be replaced by one that is not larger.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class SchemaValueSize {
  /** The largest value accepted, in bytes of its JSON form. */
  static final int MAX_SIZE = 1024 * 1024;

  private SchemaValueSize() {
  }

  /**
   * Refuses {@code value} when it takes more than {@link #MAX_SIZE} and more than {@code previous}, the value it replaces.
   *
   * @param key  the key the value is kept under, or {@code null}
   * @param what names the value, as in "the default value of property 'T.p'"
   */
  static void requireWithinLimit(final String what, final String key, final Object value, final Object previous) {
    final long size = ofEntry(key, value);
    if (size > MAX_SIZE && size > ofEntry(key, previous))
      throw new SchemaException(
          "Cannot set " + what + ": the value takes " + size + " bytes in the schema, above the maximum of " + MAX_SIZE + " bytes");
  }

  /** The size of a member of a JSON object, zero for a {@code null} value, which stands for no member. */
  static long ofEntry(final String key, final Object value) {
    if (value == null)
      return 0L;
    // the colon and the comma
    return (key == null ? 0L : of(key) + 2L) + of(value);
  }

  /** The size of the JSON form of {@code value}, zero for {@code null} and for one nested too deep, which is refused for that. */
  static long of(final Object value) {
    return switch (value) {
      case null -> 0L;
      case String text -> of(text);
      case Number number -> number.toString().length();
      case Boolean ignored -> 5L;
      // {"v":...}
      default -> SchemaValueNesting.isTooDeep(value) ?
          0L :
          rawLength(new JSONObject(Collections.singletonMap("v", value)).toString()) - 6L;
    };
  }

  /** The size of {@code text} as a JSON string: UTF-8, quoted and escaped as the JSON writer does. Zero for {@code null}. */
  static long of(final String text) {
    if (text == null)
      return 0L;
    long size = 2L;
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c >= 0x20 && c < 0x80)
        size += c == '"' || c == '\\' ? 2 : 1;
      else if (c < 0x20)
        size += c == '\n' || c == '\r' || c == '\t' || c == '\b' || c == '\f' ? 2 : 6;
      else if (c == '\u2028' || c == '\u2029')
        size += 6;
      else
        size += utf8Length(c);
    }
    return size;
  }

  /** The UTF-8 length of {@code text} as it is. */
  static long rawLength(final String text) {
    long size = 0L;
    for (int i = 0; i < text.length(); i++)
      size += utf8Length(text.charAt(i));
    return size;
  }

  /** The bytes a character takes in UTF-8. The two of a surrogate pair take four together. */
  private static int utf8Length(final char c) {
    if (c < 0x80)
      return 1;
    return c < 0x800 || Character.isSurrogate(c) ? 2 : 3;
  }
}
