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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.ast.*;

/**
 * Reads a literal from its text: null, a boolean, a string, an integer in decimal, hexadecimal or octal, a float.
 * <p>
 * Split out of {@link CypherExpressionBuilder}, which decides what an expression is and builds it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class LiteralParser {
  private LiteralParser() {
  }

  /**
   * Try to parse text as a literal value (number, string, boolean, null).
   */
  static Object tryParseLiteral(final String text) {
    // Null
    if ("null".equalsIgnoreCase(text)) {
      return null; // Return null as a marker that we found a literal
    }

    // Boolean
    if ("true".equalsIgnoreCase(text)) {
      return Boolean.TRUE;
    }
    if ("false".equalsIgnoreCase(text)) {
      return Boolean.FALSE;
    }

    // String (quoted) - strip quotes and decode escape sequences
    if (text.startsWith("'") && text.endsWith("'") && text.length() >= 2) {
      return CypherASTBuilder.decodeStringLiteral(text.substring(1, text.length() - 1));
    }
    if (text.startsWith("\"") && text.endsWith("\"") && text.length() >= 2) {
      return CypherASTBuilder.decodeStringLiteral(text.substring(1, text.length() - 1));
    }

    // Number
    final String number = stripDigitSeparators(text);
    try {
      // Handle floats without integer part (.1, .5e-3, etc.)
      if (number.startsWith(".") && number.length() > 1 && Character.isDigit(number.charAt(1)))
        return parseDoubleChecked(number);
      if (number.startsWith("-.") && number.length() > 2 && Character.isDigit(number.charAt(2)))
        return parseDoubleChecked(number);

      // Handle negative numbers
      if (number.startsWith("-") || number.startsWith("+") || Character.isDigit(number.charAt(0))) {
        // Check hex/octal BEFORE float detection because hex digits can contain 'e'/'E'
        if (number.startsWith("0x") || number.startsWith("0X") ||
            number.startsWith("-0x") || number.startsWith("-0X")) {
          final String hexPart = number.startsWith("-") ? number.substring(3) : number.substring(2);
          return parseSignedHexOrOctal(hexPart, 16, number.startsWith("-"), text);
        } else if (number.startsWith("0o") || number.startsWith("0O") ||
            number.startsWith("-0o") || number.startsWith("-0O")) {
          final String octPart = number.startsWith("-") ? number.substring(3) : number.substring(2);
          return parseSignedHexOrOctal(octPart, 8, number.startsWith("-"), text);
        } else if (number.contains(".") || number.contains("e") || number.contains("E")) {
          return parseDoubleChecked(number);
        } else {
          return Long.parseLong(number);
        }
      }
    } catch (final NumberFormatException e) {
      // Check if it looks like a number but overflowed or is invalid
      final String numText = text.startsWith("-") || text.startsWith("+") ? text.substring(1) : text;
      if (numText.startsWith("0x") || numText.startsWith("0X") ||
          numText.startsWith("0o") || numText.startsWith("0O"))
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + text);
      final boolean startsWithDigit = !numText.isEmpty() && Character.isDigit(numText.charAt(0));
      // a float written without its integer part (.5x) is a malformed number as well: it used to fall through to the
      // "not a literal" null below, which the caller reads as the literal null (issue #13858)
      if (startsWithDigit || (numText.length() > 1 && numText.charAt(0) == '.' && Character.isDigit(numText.charAt(1)))) {
        if (startsWithDigit && numText.chars().allMatch(c -> Character.isDigit(c)))
          throw new CommandParsingException("IntegerOverflow: Integer literal is too large: " + text);
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + text);
      }
    }

    return null; // Not a literal
  }

  /**
   * The text of a number without its digit separators. The grammar lets one underscore stand before any digit
   * ({@code INTEGER_PART} of the lexer, the first digit after the {@code 0x} / {@code 0o} prefix included) and Neo4j reads
   * {@code 1_000} as 1000 (issue #13858). Any other placement ({@code 1_}, {@code 1__0}, {@code 1_.5}, {@code 0x1F_}) and any text
   * that is not a number is returned as it is, so it is refused the way it always was.
   */
  private static String stripDigitSeparators(final String text) {
    if (text.indexOf('_') < 0)
      return text;
    final int start = text.charAt(0) == '-' || text.charAt(0) == '+' ? 1 : 0;
    if (start >= text.length())
      return text;
    final char first = text.charAt(start);
    if (!Character.isDigit(first) && !(first == '.' && start + 1 < text.length() && Character.isDigit(text.charAt(start + 1))))
      return text;
    final boolean hex = text.startsWith("0x", start);
    final StringBuilder stripped = new StringBuilder(text.length());
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c != '_') {
        stripped.append(c);
        continue;
      }
      final char previous = text.charAt(i - 1);
      final boolean afterDigit = hex ? Character.digit(previous, 16) >= 0 : Character.isDigit(previous);
      final boolean afterPrefix = i == start + 2 && (hex || text.startsWith("0o", start));
      final boolean beforeDigit = i + 1 < text.length() && (hex ? Character.digit(text.charAt(i + 1), 16) >= 0 : Character.isDigit(text.charAt(i + 1)));
      if (!beforeDigit || !(afterDigit || afterPrefix))
        return text;
    }
    return stripped.toString();
  }

  private static double parseDoubleChecked(final String text) {
    final double d = Double.parseDouble(text);
    if (Double.isInfinite(d))
      throw new CommandParsingException("FloatingPointOverflow: Floating point number is too large: " + text);
    return d;
  }

  private static long parseSignedHexOrOctal(final String digits, final int radix,
      final boolean negative, final String originalText) {
    final long val;
    try {
      val = Long.parseUnsignedLong(digits, radix);
    } catch (final NumberFormatException e) {
      // a digit the radix does not have (0x1G, 0x1F_) is a malformed literal, only a run of valid digits is too large
      if (digits.isEmpty() || digits.chars().anyMatch(c -> Character.digit(c, radix) < 0))
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + originalText);
      throw new CommandParsingException("IntegerOverflow: Integer literal is too large: " + originalText);
    }
    if (negative) {
      // -0x8000000000000000 is Long.MIN_VALUE, anything more negative overflows
      if (val == Long.MIN_VALUE)
        return Long.MIN_VALUE; // -(-2^63) would overflow, but -val wraps correctly for MIN_VALUE
      if (val < 0) // unsigned value > Long.MAX_VALUE (bit 63 set), so magnitude > 2^63
        throw new CommandParsingException("IntegerOverflow: Integer literal is too large: " + originalText);
      return -val;
    } else {
      if (val < 0) // unsigned value > Long.MAX_VALUE (bit 63 set)
        throw new CommandParsingException("IntegerOverflow: Integer literal is too large: " + originalText);
      return val;
    }
  }
}
