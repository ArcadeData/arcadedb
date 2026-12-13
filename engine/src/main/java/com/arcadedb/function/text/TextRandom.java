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
package com.arcadedb.function.text;

import com.arcadedb.query.sql.executor.CommandContext;

import java.util.concurrent.ThreadLocalRandom;

/**
 * text.random(length, [chars]) - Generate random string. The ranges {@code A-Z}, {@code a-z} and {@code 0-9} in {@code chars} stand
 * for their whole alphabets, as in APOC.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class TextRandom extends AbstractTextFunction {
  private static final String UPPER         = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  private static final String LOWER         = "abcdefghijklmnopqrstuvwxyz";
  private static final String DIGITS        = "0123456789";
  private static final String DEFAULT_CHARS = UPPER + LOWER + DIGITS;

  @Override
  protected String getSimpleName() {
    return "random";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Generate a random string of the specified length using optional character set";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final int length = asInt(args[0], 0, "length");
    if (length <= 0)
      return "";

    // A length is a few characters of query text: past the ceiling it is refused, not allocated (issue #12727)
    if (length > MAX_RESULT_LENGTH)
      throw new IllegalArgumentException("Length exceeds maximum allowed (" + MAX_RESULT_LENGTH + "): " + length);

    final String chars = args.length > 1 ? asString(args[1]) : DEFAULT_CHARS;
    final String charSet = chars != null && !chars.isEmpty() ? expandRanges(chars) : DEFAULT_CHARS;

    final ThreadLocalRandom random = ThreadLocalRandom.current();
    final StringBuilder result = new StringBuilder(length);

    // The characters of the set are code points (issue #10484): drawing a UTF-16 unit out of a set holding an emoji handed back
    // half of it. The set is walked only when it holds a surrogate, so the default and any BMP set keep the constant-time draw.
    if (charSet.codePointCount(0, charSet.length()) == charSet.length()) {
      for (int i = 0; i < length; i++)
        result.append(charSet.charAt(random.nextInt(charSet.length())));
    } else {
      final int[] codePoints = charSet.codePoints().toArray();
      for (int i = 0; i < length; i++)
        result.appendCodePoint(codePoints[random.nextInt(codePoints.length)]);
    }

    return result.toString();
  }

  /**
   * The three ranges APOC's {@code Strings.random} expands before drawing, and only those: {@code A-Z}, {@code a-z} and
   * {@code 0-9} stand for their whole alphabets (its own default is {@code A-Za-z0-9}), any other {@code -} is a literal
   * character (issue #14799).
   */
  private static String expandRanges(final String chars) {
    if (chars.indexOf('-') < 0)
      return chars;
    return chars.replace("A-Z", UPPER).replace("a-z", LOWER).replace("0-9", DIGITS);
  }
}
