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
package com.arcadedb.query;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The rule behind {@link RunningQuery#maskCredentials}: hides the value that follows a keyword introducing a credential.
 * <p>
 * A pattern finds the keyword only. What stands between it and its value (a quoted key, comments, operators, an authentication
 * scheme) is walked by hand: a pattern reading all of it recurses once per comment, and the length of a text must not bound the
 * stack. The walk is linear in the text.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class CredentialMask {
  private static final Pattern KEYWORD             =
      Pattern.compile("(?i)\\b(?:identified|password|passwd|pwd|token|secret|api[_-]?key|authorization|bearer)\\b");
  /** The longest run of comments and blanks walked between two words: past it everything that follows is masked. */
  private static final int     MAX_COMMENTED_GAP   = 256;
  /** The longest unquoted value looked into for a keyword: short, so that no text is walked over more than a few times. */
  private static final int     MAX_REEXAMINED_WORD = 32;

  private CredentialMask() {
  }

  static String mask(final String text) {
    final Matcher keyword = KEYWORD.matcher(text);
    final int length = text.length();
    StringBuilder masked = null;
    int copied = 0;
    // A keyword inside a hidden value is not looked at again, unless the value is a short unquoted word, which may be one itself:
    // "-- reset the password" followed by password = 'x' on the next line
    for (int next = 0; next < length && keyword.find(next); ) {
      next = keyword.end();
      final int introduced = introducerEnd(text, keyword.start(), next);
      if (introduced < 0)
        continue;
      int start = valueStart(text, introduced);

      // PASSWORD FROM 'old' TO 'new' hides two values. A literal or a parameter has to follow FROM: SELECT password FROM User
      boolean change = false;
      final int first = skipGap(text, start);
      if (first >= 0 && Character.toLowerCase(text.charAt(keyword.start())) == 'p' && isWord(text, first, "from")) {
        final int literal = skipGap(text, first + 4);
        change = literal < 0 || literal < length && (isQuote(text.charAt(literal)) || text.charAt(literal) == '$');
        if (change)
          start = skipBlanks(text, first + 4);
      }

      // The same text read with no backtick, operator or comment taken for syntax: password=<'x'y is one unquoted value
      int plain = change ? -1 : plainValueStart(text, introduced);
      while (start >= 0) {
        final int value = skipGap(text, start);
        int end = value < 0 ? length : valueEnd(text, value);
        if (plain >= 0) {
          // Whatever either reading takes for the value is hidden, only the punctuation in front of it stays
          final int plainEnd = valueEnd(text, plain);
          if (hasLetterOrDigit(text, plain, Math.min(start, plainEnd)))
            start = plain;
          if (plainEnd > start)
            end = Math.max(end, plainEnd);
          plain = -1;
        }
        if (end > start && end > copied) {
          if (masked == null)
            masked = new StringBuilder(length);
          // A value starting inside what is already hidden only moves its end
          if (start >= copied)
            masked.append(text, copied, start).append("***");
          copied = end;
          final boolean mayBeKeyword =
              value >= 0 && value < length && end - value <= MAX_REEXAMINED_WORD && !isQuote(text.charAt(value));
          next = mayBeKeyword ? Math.max(next, value) : end;
        }
        start = change ? newValueStart(text, end) : -1;
        change = false;
      }
    }
    return masked == null ? text : masked.append(text, copied, length).toString();
  }

  /**
   * Where what a credential keyword introduces is read from: right after it, or after the {@code BY} of {@code IDENTIFIED BY}.
   *
   * @return {@code -1} when the keyword introduces nothing ({@code identified} without {@code by})
   */
  private static int introducerEnd(final String text, final int keywordStart, final int keywordEnd) {
    if (!text.regionMatches(true, keywordStart, "identified", 0, 10))
      return keywordEnd;
    final int by = skipGap(text, keywordEnd);
    if (by < 0)
      return keywordEnd;
    return by > keywordEnd && isWord(text, by, "by") ? by + 2 : -1;
  }

  /** The value as the next word: past the closing quote of a key, one {@code =} or {@code :} and the authentication scheme. */
  private static int plainValueStart(final String text, final int introduced) {
    final int length = text.length();
    int position = introduced;
    if (position < length && isQuote(text.charAt(position)))
      position++;
    position = skipBlanks(text, position);
    if (position < length && (text.charAt(position) == '=' || text.charAt(position) == ':')) {
      final int after = skipBlanks(text, position + 1);
      if (isValueAt(text, after))
        position = after;
    }
    final int schemeLength = isWord(text, position, "bearer") ? 6 : isWord(text, position, "basic") ? 5 : 0;
    if (schemeLength > 0) {
      final int after = skipBlanks(text, position + schemeLength);
      if (after > position + schemeLength && isValueAt(text, after))
        position = after;
    }
    return position;
  }

  /**
   * Where the part to hide begins when the closing quote of a quoted key, the operator, the comments and the authentication scheme
   * are read as such. It is before any comment in front of the value, which is hidden with it.
   */
  private static int valueStart(final String text, final int introduced) {
    final int length = text.length();
    int position = introduced;

    // "password": x, `password` = x, u['password'] = x
    if (position < length && "'\"`".indexOf(text.charAt(position)) >= 0) {
      position++;
      if (position < length && text.charAt(position) == ']') {
        final int after = skipGap(text, position + 1);
        if (after < 0 || after < length && isOperator(text.charAt(after)))
          position++;
      }
    }

    final int operator = skipGap(text, position);
    if (operator >= 0) {
      int after = operator;
      while (after < length && isOperator(text.charAt(after)))
        after++;
      if (after > operator) {
        if (after < length && (isBlank(text.charAt(after)) || "'\"$/".indexOf(text.charAt(after)) >= 0))
          position = after;
        else if (text.charAt(operator) == '=' || text.charAt(operator) == ':')
          // Anything else glued to the first character belongs to the value: password=!x
          position = operator + 1;
      }
    }

    // Authorization: Bearer x - the scheme word is not the credential
    final int start = skipBlanks(text, position);
    final int scheme = skipGap(text, start);
    if (scheme >= 0) {
      final int schemeLength = isWord(text, scheme, "bearer") ? 6 : isWord(text, scheme, "basic") ? 5 : 0;
      if (schemeLength > 0) {
        final int end = scheme + schemeLength;
        final int token = skipBlanks(text, end);
        if (skipGap(text, end) != end && token < length)
          return token;
      }
    }
    return start;
  }

  /** Where the second value of a password change begins, after the {@code TO} that follows the first; {@code -1} without one. */
  private static int newValueStart(final String text, final int currentValueEnd) {
    final int to = skipGap(text, currentValueEnd);
    if (to < 0)
      return skipBlanks(text, currentValueEnd);
    return isWord(text, to, "to") ? skipBlanks(text, to + 2) : -1;
  }

  /**
   * Where the value starting at {@code from} ends: a quoted one at its closing quote (a backslash, or the quote doubled, keeps it
   * going) or at the end of the text when never closed, any other at the next delimiter.
   */
  private static int valueEnd(final String text, final int from) {
    final int length = text.length();
    if (from >= length)
      return length;

    final char quote = text.charAt(from);
    if (isQuote(quote)) {
      for (int i = from + 1; i < length; i++) {
        final char c = text.charAt(i);
        if (c == '\\')
          i++;
        else if (c == quote) {
          if (i + 1 >= length || text.charAt(i + 1) != quote)
            return i + 1;
          i++;
        }
      }
      return length;
    }

    int end = from;
    while (end < length && !isDelimiter(text.charAt(end)))
      end++;
    return end;
  }

  private static int skipBlanks(final String text, final int from) {
    int position = from;
    while (position < text.length() && isBlank(text.charAt(position)))
      position++;
    return position;
  }

  /**
   * The position past the blanks and the comments ({@code /* *}{@code /}, {@code //}, {@code -- }) at {@code from}.
   *
   * @return {@code -1} when they go on for more than {@link #MAX_COMMENTED_GAP} characters from the first comment. Walking no
   * further keeps the mask linear however many keywords lead into the same comments
   */
  private static int skipGap(final String text, final int from) {
    final int length = text.length();
    int comment = -1;
    int position = from;
    while (position < length) {
      if (isBlank(text.charAt(position)))
        position++;
      else if (text.startsWith("/*", position)) {
        comment = comment < 0 ? position : comment;
        position += 2;
        while (position < length && position - comment <= MAX_COMMENTED_GAP && !text.startsWith("*/", position))
          position++;
        position = Math.min(position + 2, length);
      } else if (text.startsWith("//", position) || text.startsWith("-- ", position)) {
        comment = comment < 0 ? position : comment;
        while (position < length && position - comment <= MAX_COMMENTED_GAP && text.charAt(position) != '\n' && text.charAt(position) != '\r')
          position++;
      } else
        break;

      if (comment >= 0 && position - comment > MAX_COMMENTED_GAP)
        return -1;
    }
    return position;
  }

  private static boolean isWord(final String text, final int from, final String word) {
    final int end = from + word.length();
    return text.regionMatches(true, from, word, 0, word.length()) && (end == text.length() || !(Character.isLetterOrDigit(text.charAt(end))
        || text.charAt(end) == '_'));
  }

  private static boolean hasLetterOrDigit(final String text, final int from, final int to) {
    for (int i = from; i < to; i++)
      if (Character.isLetterOrDigit(text.charAt(i)))
        return true;
    return false;
  }

  /** Whether an unquoted or quoted value, at least one character of it, starts at {@code position}. */
  private static boolean isValueAt(final String text, final int position) {
    return position < text.length() && !isDelimiter(text.charAt(position));
  }

  private static boolean isQuote(final char c) {
    return c == '\'' || c == '"';
  }

  private static boolean isDelimiter(final char c) {
    return " \t\n\u000B\f\r,;)}]".indexOf(c) >= 0;
  }

  private static boolean isBlank(final char c) {
    return Character.isWhitespace(c) || Character.isSpaceChar(c);
  }

  private static boolean isOperator(final char c) {
    return "=:<>!+~".indexOf(c) >= 0;
  }
}
