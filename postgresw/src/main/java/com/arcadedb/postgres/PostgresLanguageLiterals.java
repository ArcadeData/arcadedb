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
package com.arcadedb.postgres;

import com.arcadedb.exception.CommandParsingException;

import java.util.Locale;
import java.util.Set;

/**
 * Reads the single-quoted literals of a statement in Cypher, Gremlin or the MongoDB language with PostgreSQL's rules, as
 * {@link PostgresQuotedIdentifierRewriter#toEngineLiterals} does for SQL.
 * <p>
 * A client that writes its values into the statement text (psycopg2, pgjdbc with {@code preferQueryMode=simple}) writes each
 * as a PostgreSQL literal whatever the language of the statement: a quote is doubled, a backslash is an ordinary character while
 * {@code standard_conforming_strings} is on, and {@code E'...'} processes escapes. The three languages have no doubling, always
 * process backslash escapes and have no {@code E'...'}, so each literal is written back in the escaped form their lexers decode to
 * the value PostgreSQL reads. A hand-written escape is spelled {@code E'\n'}, or in a double-quoted string, on this protocol.
 * <p>
 * Every other token that may hold a quote is the language's own and is copied as it is: a double-quoted string, a comment, a
 * back-tick name of Cypher, a slashy string of Groovy. Gremlin is read by two lexers, gremlin-lang and Groovy
 * ({@code arcadedb.gremlin.engine}); a text where the end of such a token depends on more than its characters is refused when a
 * quote follows, rather than guessed.
 * <p>
 * GraphQL has no single-quoted literal: its lexer refuses a quote outside a double-quoted string or a comment.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class PostgresLanguageLiterals {
  private enum Dialect {CYPHER, GREMLIN, MONGO}

  /** What {@link #scan} runs to: the end of the text. */
  private static final char END_OF_TEXT = 0;

  /** The words of Groovy after which a {@code /} is not a division, or may not be one. */
  private static final Set<String> GROOVY_KEYWORDS = Set.of("abstract", "as", "assert", "boolean", "break", "byte", "case", "catch",
      "char", "class", "const", "continue", "def", "default", "do", "double", "else", "enum", "extends", "final", "finally", "float",
      "for", "goto", "if", "implements", "import", "in", "instanceof", "int", "interface", "long", "native", "new", "non", "package",
      "permits", "private", "protected", "public", "record", "return", "sealed", "short", "static", "strictfp", "super", "switch",
      "synchronized", "threadsafe", "throw", "throws", "trait", "transient", "try", "var", "void", "volatile", "while", "yield");

  private PostgresLanguageLiterals() {
  }

  /** Whether the literals of a statement in {@code language} are read by this class. */
  static boolean handles(final String language) {
    return dialectOf(language) != null;
  }

  /**
   * {@code text} with every single-quoted literal written in the form the lexer of {@code language} decodes to the value
   * PostgreSQL reads; the same instance when it holds none, or when the language is not one of this class.
   *
   * @throws CommandParsingException for a literal that is not terminated
   */
  static String toEngineLiterals(final String language, final String text, final boolean standardConformingStrings) {
    final Dialect dialect = text == null ? null : dialectOf(language);
    final int lastQuote = dialect == null ? -1 : text.lastIndexOf('\'');
    if (lastQuote < 0)
      return text;
    final StringBuilder out = new StringBuilder(text.length() + 8);
    scan(dialect, text, 0, lastQuote, standardConformingStrings, out, END_OF_TEXT);
    return out.toString();
  }

  /**
   * The index of the {@code ;} ending the statement in {@code language} that starts at {@code from}, or the length of the text:
   * the first one outside a token, a map and a list, each read as {@link #toEngineLiterals} reads it.
   *
   * @param lastQuote the index of the last single quote of the text, which the caller finds once for all its statements
   */
  static int endOfStatement(final String language, final String text, final int from, final int lastQuote,
      final boolean standardConformingStrings) {
    return scan(dialectOf(language), text, from, lastQuote, standardConformingStrings, null, ';');
  }

  /** The index of the {@code )} closing the {@code (} at {@code open}, or -1, reading the text between as {@link #toEngineLiterals}. */
  static int closingParenthesis(final String language, final String text, final int open, final boolean standardConformingStrings) {
    final int close = scan(dialectOf(language), text, open, text.lastIndexOf('\''), standardConformingStrings, null, ')');
    return close < text.length() ? close : -1;
  }

  private static Dialect dialectOf(final String language) {
    return language == null ? null : switch (language.toLowerCase(Locale.ENGLISH)) {
      case "cypher", "opencypher" -> Dialect.CYPHER;
      case "gremlin" -> Dialect.GREMLIN;
      case "mongo" -> Dialect.MONGO;
      default -> null;
    };
  }

  /**
   * The one pass behind the three operations above, so they cannot disagree on where a token ends. Returns the index it stopped
   * at: the {@code stop} character outside any token at the outer level, or the length of the text.
   *
   * @param lastQuote the index of the last single quote of the text, or -1: whether one follows a token is asked for many of them
   * @param out       receives the text with its literals translated, null when only the end is asked for
   */
  private static int scan(final Dialect dialect, final String text, final int from, final int lastQuote,
      final boolean standardConformingStrings, final StringBuilder out, final char stop) {
    final int len = text.length();
    int depth = 0;
    int parentheses = 0;
    // What precedes the current position, blanks apart: the index of its last character, whether it is a string, and whether a line
    // break or a comment follows it. They tell a division from a slashy string
    int last = -1;
    boolean lastIsString = false;
    boolean brokenSince = false;

    int i = from;
    while (i < len) {
      final char c = text.charAt(i);
      int end = i + 1;
      boolean string = false;
      switch (c) {
      case '\'' -> {
        final boolean escapeString = PostgresQuotedIdentifierRewriter.isEscapeStringPrefix(text, i);
        if (dialect == Dialect.MONGO)
          checkStartsAValue(text, escapeString ? i - 1 : i, from);
        end = PostgresQuotedIdentifierRewriter.endOfStringLiteral(text, i, len, escapeString || !standardConformingStrings);
        if (end < 0)
          throw new CommandParsingException("unterminated quoted string: on this protocol a quote inside a '...' literal is written ''"
              + ", and a backslash is an escape only in an E'...' literal or with standard_conforming_strings off");
        if (out != null) {
          if (escapeString)
            // A BLANK, NOT NOTHING: THE LITERAL MUST NOT BE JOINED TO THE TOKEN BEFORE THE E
            out.setCharAt(out.length() - 1, ' ');
          PostgresQuotedIdentifierRewriter.translateStringLiteral(text, i, len, out, escapeString || !standardConformingStrings, false);
        }
        i = end;
        last = end - 1;
        lastIsString = true;
        brokenSince = false;
        continue;
      }
      case '"' -> {
        if (dialect == Dialect.MONGO)
          checkStartsAValue(text, i, from);
        end = dialect == Dialect.GREMLIN ? endOfGroovyString(text, i, len, lastQuote) : endOfBackslashQuoted(text, i, len);
        string = true;
      }
      case '`' -> {
        if (dialect == Dialect.CYPHER) {
          // A DOUBLED BACK-TICK CLOSES THE NAME AND OPENS IT AGAIN: THE SAME EXTENT
          final int close = text.indexOf('`', i + 1);
          end = close < 0 ? unterminated("quoted name") : close + 1;
        }
      }
      case '/' -> {
        final char next = i + 1 < len ? text.charAt(i + 1) : 0;
        if (next == '/') {
          i = copy(text, i, endOfLine(text, i, len), out);
          brokenSince = true;
          continue;
        }
        if (next == '*') {
          final int close = text.indexOf("*/", i + 2);
          i = copy(text, i, close < 0 ? unterminated("comment") : close + 2, out);
          brokenSince = true;
          continue;
        }
        if (dialect == Dialect.GREMLIN && opensSlashyString(text, i, last, lastIsString, brokenSince, lastQuote)) {
          end = endOfGroovyDelimited(text, i + 1, len, "/", lastQuote);
          string = true;
        }
      }
      case '#' -> {
        // Groovy skips a first line starting with #!
        if (dialect == Dialect.MONGO || dialect == Dialect.GREMLIN && last < 0 && text.startsWith("#!", i)) {
          i = copy(text, i, endOfLine(text, i, len), out);
          continue;
        }
      }
      case '$' -> {
        if (dialect == Dialect.GREMLIN && i + 1 < len && text.charAt(i + 1) == '/' && (i == 0 || !Character.isJavaIdentifierPart(
            text.charAt(i - 1)))) {
          refuseBeforeAQuote(i, lastQuote, "a dollar-slashy string");
          end = endOfDollarSlashy(text, i, len);
          string = true;
        }
      }
      case '{', '[' -> depth++;
      case '}', ']' -> {
        if (depth > 0)
          depth--;
      }
      case '(' -> parentheses++;
      case ')' -> {
        if (--parentheses == 0 && stop == ')')
          return i;
      }
      case ';' -> {
        if (stop == ';' && depth == 0)
          return i;
      }
      default -> {
        if (Character.isWhitespace(c)) {
          if (c == '\n' || c == '\r')
            brokenSince = true;
          i = copy(text, i, end, out);
          continue;
        }
      }
      }
      i = copy(text, i, end, out);
      last = i - 1;
      lastIsString = string;
      brokenSince = false;
    }
    return len;
  }

  private static int copy(final String text, final int start, final int end, final StringBuilder out) {
    if (out != null)
      out.append(text, start, end);
    return end;
  }

  private static int endOfLine(final String text, final int start, final int len) {
    int i = start;
    while (i < len && text.charAt(i) != '\n' && text.charAt(i) != '\r')
      i++;
    return i;
  }

  private static int endOfBackslashQuoted(final String text, final int start, final int len) {
    final char quote = text.charAt(start);
    int i = start + 1;
    while (i < len) {
      final char c = text.charAt(i);
      if (c == quote)
        return i + 1;
      i += c == '\\' ? 2 : 1;
    }
    return unterminated("double-quoted string");
  }

  /** The index after the {@code "..."} or {@code """..."""} string opened at {@code start}. */
  private static int endOfGroovyString(final String text, final int start, final int len, final int lastQuote) {
    if (!text.startsWith("\"\"\"", start))
      return endOfGroovyDelimited(text, start + 1, len, "\"", lastQuote);
    final int end = endOfGroovyDelimited(text, start + 3, len, "\"\"\"", lastQuote);
    if (end < len && text.charAt(end) == '"')
      // THE STRING MAY END WITH A QUOTE OF ITS OWN OR BE FOLLOWED BY ANOTHER STRING
      refuseBeforeAQuote(end, lastQuote, "a \"\"\" string ending with a double quote");
    return end;
  }

  /**
   * The index after the {@code delimiter} closing the string whose content starts at {@code from}. A backslash escapes any
   * character, only the delimiter in a slashy string. An interpolated {@code ${expression}} is part of the string for both
   * lexers as long as the expression holds nothing that quotes or nests.
   */
  private static int endOfGroovyDelimited(final String text, final int from, final int len, final String delimiter, final int lastQuote) {
    final boolean slashy = "/".equals(delimiter);
    int i = from;
    while (i < len) {
      final char c = text.charAt(i);
      if (c == '\\')
        i += slashy && (i + 1 >= len || text.charAt(i + 1) != '/') ? 1 : 2;
      else if (text.startsWith(delimiter, i))
        return i + delimiter.length();
      else if (c == '$' && i + 1 < len && text.charAt(i + 1) == '{') {
        int k = i + 2;
        while (k < len && "}'\"/{$\\`\n\r".indexOf(text.charAt(k)) < 0)
          k++;
        if (k >= len || text.charAt(k) != '}')
          refuseBeforeAQuote(i, lastQuote, "a string or a block inside a ${...} expression");
        i += 2;
      } else
        i++;
    }
    return unterminated(slashy ? "slashy string" : "double-quoted string");
  }

  /** The index after the {@code $/.../$} string opened at {@code start}, where a dollar escapes a dollar and a slash. */
  private static int endOfDollarSlashy(final String text, final int start, final int len) {
    int i = start + 2;
    while (i + 1 < len) {
      final char c = text.charAt(i);
      final char next = text.charAt(i + 1);
      if (c == '/' && next == '$')
        return i + 2;
      // $/$ is one escape: its last dollar does not open another one
      i += c == '$' && next == '/' && i + 2 < len && text.charAt(i + 2) == '$' ? 3 : c == '$' && (next == '$' || next == '/') ? 2 : 1;
    }
    return unterminated("dollar-slashy string");
  }

  /**
   * Whether the {@code /} at {@code i} opens a slashy string for the Groovy lexer, which decides on the token before it: a value,
   * a name or a closing bracket makes it a division.
   */
  private static boolean opensSlashyString(final String text, final int i, final int last, final boolean lastIsString,
      final boolean brokenSince, final int lastQuote) {
    if (last < 0)
      return true;
    final char c = text.charAt(last);
    final boolean word = !lastIsString && Character.isJavaIdentifierPart(c);
    boolean unclear = !lastIsString && last > 0 && (c == '+' || c == '-') && text.charAt(last - 1) == c;
    if (!unclear) {
      if (!word && !lastIsString && c != ')' && c != ']' && c != '}')
        return true;
      unclear = brokenSince || word && GROOVY_KEYWORDS.contains(wordEndingAt(text, last));
    }
    if (unclear)
      refuseBeforeAQuote(i, lastQuote, "a '/' that is either a division or a slashy string");
    return false;
  }

  private static String wordEndingAt(final String text, final int last) {
    int start = last;
    while (start > 0 && Character.isJavaIdentifierPart(text.charAt(start - 1)))
      start--;
    return text.substring(start, last + 1);
  }

  /**
   * The lenient JSON of the MongoDB language accepts a value without quotes, where a quote is an ordinary character: only one that
   * follows a separator opens a string.
   */
  private static void checkStartsAValue(final String text, final int i, final int from) {
    if (i > from && "{[(,:;=/ \t\r\n".indexOf(text.charAt(i - 1)) < 0)
      throw new CommandParsingException("a quote inside a value without quotes is not supported on this protocol: quote the value");
  }

  private static void refuseBeforeAQuote(final int i, final int lastQuote, final String what) {
    if (lastQuote >= i)
      throw new CommandParsingException(what + " cannot be followed by a '...' literal on this protocol: use a \"...\" string or a "
          + "bind parameter");
  }

  private static int unterminated(final String token) {
    throw new CommandParsingException("unterminated " + token);
  }
}
