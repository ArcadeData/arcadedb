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
 * Reads a literal from its text: null, a boolean, a string, an integer in decimal, hexadecimal or octal, a float. A number may
 * carry digit separators ({@code 1_000}).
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
    try {
      // Handle floats without integer part (.1, .5e-3, etc.)
      if (text.startsWith(".") && text.length() > 1 && Character.isDigit(text.charAt(1)))
        return parseDecimalFloat(text);
      if (text.startsWith("-.") && text.length() > 2 && Character.isDigit(text.charAt(2)))
        return parseDecimalFloat(text);

      // Handle negative numbers
      if (text.startsWith("-") || text.startsWith("+") || Character.isDigit(text.charAt(0))) {
        // Check hex/octal BEFORE float detection because hex digits can contain 'e'/'E'
        if (text.startsWith("0x") || text.startsWith("0X") ||
            text.startsWith("-0x") || text.startsWith("-0X")) {
          final String hexPart = text.startsWith("-") ? text.substring(3) : text.substring(2);
          return parseSignedHexOrOctal(hexPart, 16, text.startsWith("-"), text);
        } else if (text.startsWith("0o") || text.startsWith("0O") ||
            text.startsWith("-0o") || text.startsWith("-0O")) {
          final String octPart = text.startsWith("-") ? text.substring(3) : text.substring(2);
          return parseSignedHexOrOctal(octPart, 8, text.startsWith("-"), text);
        } else if (text.contains(".") || text.contains("e") || text.contains("E")) {
          return parseDecimalFloat(text);
        } else {
          return parseDecimalInteger(text);
        }
      }
    } catch (final NumberFormatException e) {
      // Check if it looks like a number but overflowed or is invalid
      final String numText = text.startsWith("-") || text.startsWith("+") ? text.substring(1) : text;
      if (numText.startsWith("0x") || numText.startsWith("0X") ||
          numText.startsWith("0o") || numText.startsWith("0O"))
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + text);
      if (!numText.isEmpty() && Character.isDigit(numText.charAt(0))) {
        if (numText.chars().allMatch(c -> c >= '0' && c <= '9'))
          throw new CommandParsingException("IntegerOverflow: Integer literal is too large: " + text);
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + text);
      }
      // A malformed number starting with a dot (.5x, .5e) is no literal null: the null returned below is that marker (issue #13858)
      if (numText.length() > 1 && numText.charAt(0) == '.' && Character.isDigit(numText.charAt(1)))
        throw new CommandParsingException("InvalidNumberLiteral: Invalid number literal: " + text);
    }

    return null; // Not a literal
  }

  /**
   * Reads a decimal integer with its digit separators removed. Only ASCII digits are digits: {@link Long#parseLong} would read
   * any Unicode digit the lexer lets trail a number as a digit of it.
   */
  private static long parseDecimalInteger(final String text) {
    final String plain = stripDigitSeparators(text, 10);
    for (int i = plain.charAt(0) == '-' || plain.charAt(0) == '+' ? 1 : 0; i < plain.length(); i++)
      if (!isDigit(plain.charAt(i), 10))
        throw new NumberFormatException(text);
    return Long.parseLong(plain);
  }

  /**
   * Reads a decimal float written as the grammar spells one: digits, an optional fraction, an optional exponent, with the digit
   * separators removed. Anything else, a suffix {@link Double#parseDouble} would accept ({@code 1.5d}, {@code .5f}) included, is
   * a {@link NumberFormatException} (issue #13858).
   */
  private static double parseDecimalFloat(final String text) {
    final String plain = stripDigitSeparators(text, 10);
    final int length = plain.length();
    int i = plain.charAt(0) == '-' || plain.charAt(0) == '+' ? 1 : 0;
    int mantissaDigits = 0;
    while (i < length && isDigit(plain.charAt(i), 10)) {
      ++i;
      ++mantissaDigits;
    }
    if (i < length && plain.charAt(i) == '.') {
      ++i;
      while (i < length && isDigit(plain.charAt(i), 10)) {
        ++i;
        ++mantissaDigits;
      }
    }
    if (mantissaDigits == 0)
      throw new NumberFormatException(text);
    if (i < length && (plain.charAt(i) == 'e' || plain.charAt(i) == 'E')) {
      ++i;
      if (i < length && (plain.charAt(i) == '-' || plain.charAt(i) == '+'))
        ++i;
      final int exponentStart = i;
      while (i < length && isDigit(plain.charAt(i), 10))
        ++i;
      if (i == exponentStart)
        throw new NumberFormatException(text);
    }
    if (i != length)
      throw new NumberFormatException(text);

    final double d = Double.parseDouble(plain);
    if (Double.isInfinite(d))
      throw new CommandParsingException("FloatingPointOverflow: Floating point number is too large: " + text);
    return d;
  }

  /**
   * Removes the digit separators of a number literal ({@code 1_000}, {@code 0x_FF}), which the lexer lets stand right before a
   * digit. A separator is valid only between a digit and a digit, at the start of the digits of a hexadecimal or octal literal
   * (after its prefix), or at the start of an exponent; any other placement ({@code 1__0}, {@code 1_}, {@code 0x1F_}) is a
   * {@link NumberFormatException}. Only ASCII digits are digits here (issue #13858).
   *
   * @param digits the literal for radix 10 (sign and exponent included), the digits after the prefix for radix 16 and 8
   */
  private static String stripDigitSeparators(final String digits, final int radix) {
    if (digits.indexOf('_') < 0)
      return digits;
    final StringBuilder plain = new StringBuilder(digits.length());
    for (int i = 0; i < digits.length(); i++) {
      final char c = digits.charAt(i);
      if (c != '_') {
        plain.append(c);
        continue;
      }
      if (i + 1 >= digits.length() || !isDigit(digits.charAt(i + 1), radix))
        throw new NumberFormatException(digits);
      if (i == 0) {
        if (radix == 10)
          throw new NumberFormatException(digits);
        continue;
      }
      final char previous = digits.charAt(i - 1);
      if (!isDigit(previous, radix) && !(radix == 10 && isExponentStart(digits, i - 1)))
        throw new NumberFormatException(digits);
    }
    return plain.toString();
  }

  /** Whether the character at {@code index} opens the digits of an exponent: the {@code e} itself, or the sign right after it. */
  private static boolean isExponentStart(final String text, final int index) {
    final char c = text.charAt(index);
    if (c == 'e' || c == 'E')
      return index > 0 && isDigit(text.charAt(index - 1), 10);
    return (c == '-' || c == '+') && index > 1 && (text.charAt(index - 1) == 'e' || text.charAt(index - 1) == 'E')
        && isDigit(text.charAt(index - 2), 10);
  }

  private static boolean isDigit(final char c, final int radix) {
    return switch (radix) {
      case 16 -> (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
      case 8 -> c >= '0' && c <= '7';
      default -> c >= '0' && c <= '9';
    };
  }

  private static long parseSignedHexOrOctal(final String digits, final int radix,
      final boolean negative, final String originalText) {
    // a misplaced separator is a NumberFormatException, read by the caller as an invalid literal rather than an overflow
    final String plain = stripDigitSeparators(digits, radix);
    // the lexer takes any letter after 0x / 0o into the token: a digit of another radix (0x1G, 0o18) or no digit at all is an
    // invalid literal, not an overflow
    if (plain.isEmpty())
      throw new NumberFormatException(originalText);
    for (int i = 0; i < plain.length(); i++)
      if (!isDigit(plain.charAt(i), radix))
        throw new NumberFormatException(originalText);
    final long val;
    try {
      val = Long.parseUnsignedLong(plain, radix);
    } catch (final NumberFormatException e) {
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
