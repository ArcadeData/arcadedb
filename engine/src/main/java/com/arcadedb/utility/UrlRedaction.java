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
package com.arcadedb.utility;

/**
 * The form of a URL, or of a text holding URLs, that a report, a log line or an error message carries: the user information
 * ({@code scheme://user:password@host}) and the query string or fragment, which is where access tokens and signatures travel,
 * are replaced by {@value #MASK}. Scheme, host, port and path are kept, so the source can still be recognised.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class UrlRedaction {
  private static final String   MASK     = "*****";
  /** What follows a ',' when the next startup command of a default database starts there, ending the URL before it. */
  private static final String[] COMMANDS = { "import:", "restore:" };

  private UrlRedaction() {
  }

  /**
   * @return {@code text} with the user information, query string and fragment of every URL in it masked; {@code text} itself,
   * with nothing allocated, when it holds no URL
   */
  public static String redact(final String text) {
    return redact(text, false);
  }

  /**
   * {@link #redact(String)} for the startup commands of a default database ({@code import:url,restore:url}), where a ',' followed
   * by the next command ends the URL before it, so that command is kept too. Not for a URL on its own, which may hold that text.
   */
  public static String redactStartupCommands(final String text) {
    return redact(text, true);
  }

  private static String redact(final String text, final boolean commands) {
    if (text == null)
      return null;
    int scheme = text.indexOf("://");
    if (scheme < 0)
      return text;

    final int length = text.length();
    final StringBuilder redacted = new StringBuilder(length);
    int copied = 0;
    while (scheme >= 0) {
      final char quote = openingQuote(text, scheme);
      final int authorityBegin = scheme + 3;

      int position = authorityBegin;
      int userInfoEnd = -1;
      for (; position < length; ++position) {
        final char c = text.charAt(position);
        if (c == '/' || c == '?' || c == '#' || endsUrl(text, position, quote, commands))
          break;
        if (c == '@')
          userInfoEnd = position;
      }
      // a ':' with no port number after it: the authority was cut inside a password holding a '/', '?' or '#'
      if (userInfoEnd < 0 && !isHostAndPort(text, authorityBegin, position))
        for (int ahead = position; ahead < length && !endsUrl(text, ahead, quote, commands); ++ahead)
          if (text.charAt(ahead) == '@') {
            userInfoEnd = ahead;
            position = ahead;
          }
      if (userInfoEnd > authorityBegin) {
        redacted.append(text, copied, authorityBegin).append(MASK);
        copied = userInfoEnd;
      }

      // THE PATH, KEPT, UP TO WHERE THE QUERY STRING OR THE FRAGMENT STARTS
      while (position < length && text.charAt(position) != '?' && text.charAt(position) != '#' && !endsUrl(text, position, quote, commands))
        ++position;

      if (position < length && (text.charAt(position) == '?' || text.charAt(position) == '#')) {
        final int valueBegin = position + 1;
        position = valueBegin;
        while (position < length && !endsUrl(text, position, quote, commands))
          ++position;
        if (position > valueBegin) {
          redacted.append(text, copied, valueBegin).append(MASK);
          copied = position;
        }
      }
      scheme = text.indexOf("://", position);
    }
    return redacted.append(text, copied, length).toString();
  }

  /** False when what follows the last ':' of the authority in {@code [begin, end)} is not a port number. */
  private static boolean isHostAndPort(final String text, final int begin, final int end) {
    if (begin >= end || text.charAt(begin) == '[')
      return true;
    final int colon = text.lastIndexOf(':', end - 1);
    if (colon < begin)
      return true;
    for (int i = colon + 1; i < end; ++i)
      if (!Character.isDigit(text.charAt(i)))
        return false;
    return colon + 1 < end;
  }

  /** The quote the URL whose "://" is at {@code scheme} is written in, or 0: only that one ends it, a query may hold others. */
  private static char openingQuote(final String text, final int scheme) {
    int begin = scheme;
    while (begin > 0) {
      final char c = text.charAt(begin - 1);
      if (!Character.isLetterOrDigit(c) && c != '+' && c != '-' && c != '.')
        break;
      --begin;
    }
    if (begin == 0)
      return 0;
    final char before = text.charAt(begin - 1);
    return before == '\'' || before == '"' || before == '`' ? before : 0;
  }

  private static boolean endsUrl(final String text, final int position, final char quote, final boolean commands) {
    final char c = text.charAt(position);
    if (Character.isWhitespace(c) || c == '}' || (quote != 0 && c == quote))
      return true;
    if (!commands || c != ',')
      return false;
    for (final String command : COMMANDS)
      if (text.regionMatches(true, position + 1, command, 0, command.length()))
        return true;
    return false;
  }
}
