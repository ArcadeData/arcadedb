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
package com.arcadedb.exception;

/**
 * A command the parser could not accept.
 * <p>
 * A failure of the grammar (the two ANTLR error listeners of SQL and OpenCypher) also says where it is, as numbers, so a
 * client can mark the failing token without reading it out of the message text, and a server that conceals the message
 * (production mode) can still send the position, which names nothing but a place in the caller's own text:
 * <ul>
 *   <li>{@link #getLine()}: 1-based;</li>
 *   <li>{@link #getColumn()}: 0-based, counted in code points of that line (the parser's own unit, not UTF-16 chars);</li>
 *   <li>{@link #getLength()}: the code points of the offending token, 0 at the end of the input.</li>
 * </ul>
 * Any other parsing failure (a statement that parsed and was then refused) has no position: {@link #hasPosition()} is
 * what tells a syntax error from the rest.
 * <p>
 * The position is where the PARSER saw the failure, in the text it was given, and that is not always the text the caller
 * typed: the server trims the command and the Cypher engine strips comments, {@code EXPLAIN} / {@code PROFILE} and the
 * {@code CYPHER} preparser before it parses; and a statement a procedure runs from a string, or a fragment the engine
 * parses on its own, has a position in that string. So the exception remembers the text it refers to, and
 * {@link #rebaseTo(String)} is what a caller that holds the text the user typed calls: it moves the position onto that
 * text, or drops it when the position names no place in it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CommandParsingException extends ArcadeDBException {
  private String parsedText;
  private int    line   = -1;
  private int    column = -1;
  private int    length = 0;

  public CommandParsingException(final String message) {
    super(message);
  }

  public CommandParsingException(final String message, final Throwable cause) {
    super(message, cause);
  }

  public CommandParsingException(final Throwable cause) {
    super(cause);
  }

  /**
   * Records where the grammar failed.
   *
   * @param parsedText the text the parser was given, which the position refers to; without it the position can never be
   *                   moved onto another text, so {@link #rebaseTo(String)} drops it
   * @param line       1-based line
   * @param column     0-based column, in code points
   * @param length     code points of the offending token, 0 at the end of the input
   */
  public CommandParsingException setPosition(final String parsedText, final int line, final int column, final int length) {
    this.parsedText = parsedText;
    this.line = line;
    this.column = column;
    this.length = Math.max(0, length);
    return this;
  }

  /**
   * Whether the grammar said where it failed, which is what makes a parsing failure a syntax error.
   */
  public boolean hasPosition() {
    return line > 0 && column >= 0;
  }

  /**
   * The 1-based line of the failure, -1 when unknown.
   */
  public int getLine() {
    return line;
  }

  /**
   * The 0-based column of the failure in code points, -1 when unknown.
   */
  public int getColumn() {
    return column;
  }

  /**
   * The code points of the offending token, 0 at the end of the input or when unknown.
   */
  public int getLength() {
    return length;
  }

  /**
   * Moves the position onto {@code text}, the command as the caller typed it, or drops it when it names no place in it.
   * <p>
   * The parser saw {@code text} without what the engine strips in front of a statement (blank lines, comments,
   * {@code EXPLAIN}, {@code PROFILE}, the {@code CYPHER} preparser) and without the trailing blanks and semicolon, so a
   * position that refers to the text of the caller is one whose parsed text is the TAIL of {@code text}: the line and
   * the column are then moved by what was in front of it. Anything else (a statement a procedure runs from a string, a
   * fragment parsed on its own, no text to compare with) is a place in some other text, and marking it in {@code text}
   * would point at the wrong token, so the position is dropped and the failure is reported without one. The same text can
   * also be the tail of the caller's text without being what failed (a nested statement repeated in a trailing comment, or in
   * a string), so a tail that starts inside a comment or a string literal is no statement and the position is dropped too.
   * <p>
   * The parsed text may also carry what the server adds to a script, a closing semicolon the caller did not type: it is
   * matched without it, the positions before it do not move, and a failure AT that semicolon, or after it, is at the end
   * of the caller's text, with no token of its own.
   * <p>
   * Idempotent: once rebased, the exception refers to {@code text} and rebasing onto it again changes nothing.
   *
   * @param text the command as the caller typed it, null when it is not known
   */
  public void rebaseTo(final String text) {
    if (!hasPosition())
      return;

    if (parsedText == null || text == null) {
      clearPosition();
      return;
    }

    if (parsedText.equals(text))
      return;

    // The text as it is, then without the blanks and the semicolon the engine strips from its end
    int end = text.length();
    int offset = tailOffset(text, end);
    if (offset < 0) {
      while (end > 0 && (text.charAt(end - 1) <= ' ' || text.charAt(end - 1) == ';'))
        --end;
      offset = tailOffset(text, end);
    }
    if (offset < 0 || startsInsideCommentOrString(text, offset)) {
      clearPosition();
      return;
    }

    // the semicolon was added: a failure on it, or after it (the end of the input), is at the end of the caller's text
    if (!text.startsWith(parsedText, offset)) {
      final int terminatorColumn = terminatorColumnIfReached();
      if (terminatorColumn >= 0) {
        column = terminatorColumn;
        length = 0;
      }
    }

    // what is in front of the parsed text: the lines it adds, and on the first line the code points before the text
    int addedLines = 0;
    int lastLineStart = 0;
    for (int i = 0; i < offset; i++)
      if (text.charAt(i) == '\n') {
        ++addedLines;
        lastLineStart = i + 1;
      }

    if (line == 1)
      column += text.codePointCount(lastLineStart, offset);
    line += addedLines;
    parsedText = text;
  }

  /**
   * Where the parsed text starts in {@code text} when it is what ends at {@code end}, or -1. A closing semicolon of the parsed
   * text that {@code text} does not have there is the one the server adds to a script: the rest is compared without it.
   */
  private int tailOffset(final String text, final int end) {
    int offset = end - parsedText.length();
    if (offset >= 0 && text.startsWith(parsedText, offset))
      return offset;

    final int core = parsedText.length() - 1;
    if (core > 0 && parsedText.charAt(core) == ';') {
      offset = end - core;
      if (offset >= 0 && text.regionMatches(offset, parsedText, 0, core))
        return offset;
    }
    return -1;
  }

  /**
   * Whether {@code offset} is inside a line or block comment, or a string literal, of {@code text}: what starts there is no
   * statement, whatever it says. What the engines strip in front of a statement holds comments and keywords only, so the
   * statement the caller typed is never in one. One pass over what precedes the offset, which is empty for most failures.
   */
  private static boolean startsInsideCommentOrString(final String text, final int offset) {
    char quote = 0;
    for (int i = 0; i < offset; i++) {
      final char c = text.charAt(i);
      final char next = i + 1 < text.length() ? text.charAt(i + 1) : 0;
      if (quote != 0) {
        if (c == '\\')
          ++i;
        else if (c == quote)
          quote = 0;
      } else if (c == '\'' || c == '"' || c == '`')
        quote = c;
      else if (c == '/' && next == '/' || c == '-' && next == '-') {
        int end = i;
        while (end < text.length() && text.charAt(end) != '\n' && text.charAt(end) != '\r')
          ++end;
        if (end >= offset)
          return true;
        i = end;
      } else if (c == '/' && next == '*') {
        final int end = text.indexOf("*/", i + 2);
        if (end < 0 || end + 1 >= offset)
          return true;
        i = end + 1;
      }
    }
    return quote != 0;
  }

  /**
   * The column of the last character of the parsed text, in the code points of the parser, when the failure starts on it or
   * after it on its line, else -1.
   */
  private int terminatorColumnIfReached() {
    final int last = parsedText.length() - 1;
    int lastLine = 1;
    int lineStart = 0;
    for (int i = 0; i < last; i++)
      if (parsedText.charAt(i) == '\n') {
        ++lastLine;
        lineStart = i + 1;
      }
    final int lastColumn = parsedText.codePointCount(lineStart, last);
    return line == lastLine && column >= lastColumn ? lastColumn : -1;
  }

  private void clearPosition() {
    parsedText = null;
    line = -1;
    column = -1;
    length = 0;
  }
}
