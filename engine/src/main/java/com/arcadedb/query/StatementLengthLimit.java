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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Map;
import java.util.function.Supplier;

/**
 * The maximum length of a statement ({@link GlobalConfiguration#QUERY_MAX_STATEMENT_LENGTH}). The SQL and the openCypher parsers
 * ask it before they read a text, so a statement over the limit is refused whichever way it came, without being lexed or parsed.
 * A text found in a statement cache was parsed before, so the path of a cached statement never gets here.
 * <p>
 * The texts the engine takes from the database itself are not refused: the definitions read with the schema, the body of a function
 * or of a trigger, the defining query of a view, the commands of an import. The code that parses one says so with
 * {@link #allow(long)} or one of the methods built on it, which raises the limit of the calling thread to the length of that text
 * and no further.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class StatementLengthLimit {
  /** The length the engine asked to accept on this thread, whatever the setting says. 0 for none. One array per thread, never removed. */
  private static final ThreadLocal<long[]> ALLOWED = ThreadLocal.withInitial(() -> new long[1]);

  private StatementLengthLimit() {
  }

  /**
   * Refuses a SQL text (a statement, a script, an expression or a condition) longer than the limit.
   *
   * @param database the database the text is parsed for, or null to follow the JVM-wide setting
   */
  public static void checkSql(final Database database, final String text) {
    if (exceeds(database, text)) {
      final CommandSQLParsingException refusal = new CommandSQLParsingException(message(database, text));
      refusal.setCompiledStatement(text);
      throw refusal;
    }
  }

  /** As {@link #checkSql}, for an openCypher text. */
  public static void checkCypher(final Database database, final String text) {
    if (exceeds(database, text)) {
      final CommandParsingException refusal = new CommandParsingException(message(database, text));
      refusal.setCompiledStatement(text);
      throw refusal;
    }
  }

  /**
   * Accepts texts up to {@code length} characters on the calling thread, until {@link #restore}.
   * <p>
   * Where the scope covers the execution of a body and not its parsing only (a function, a trigger), a statement the body runs from
   * a text of its own is held to the longer of the two: the limit and the length of the body.
   *
   * @return what to give back to {@link #restore}, in a {@code finally}
   */
  public static long allow(final long length) {
    final long[] allowed = ALLOWED.get();
    final long outer = allowed[0];
    if (length > outer)
      allowed[0] = length;
    return outer;
  }

  /** Ends what {@link #allow} started. */
  public static void restore(final long outer) {
    ALLOWED.get()[0] = outer;
  }

  /** Runs {@code action}, which parses {@code text}, a text the engine holds already. */
  public static <T> T allowing(final String text, final Supplier<T> action) {
    final long outer = allow(text.length());
    try {
      return action.get();
    } finally {
      restore(outer);
    }
  }

  /** Runs a query the engine holds already. The text is parsed before this returns. */
  public static ResultSet query(final Database database, final String language, final String text,
      final Map<String, Object> parameters) {
    return allowing(text, () -> parameters == null ? database.query(language, text) : database.query(language, text, parameters));
  }

  private static boolean exceeds(final Database database, final String text) {
    final long max = maxLength(database);
    return max > 0 && text.length() > max && text.length() > ALLOWED.get()[0];
  }

  private static long maxLength(final Database database) {
    return database == null ?
        GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.getValueAsLong() :
        database.getConfiguration().getValueAsLong(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH);
  }

  private static String message(final Database database, final String text) {
    return "The statement is " + text.length() + " characters long, over the maximum of " + maxLength(database) + " ("
        + GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH.getKey()
        + "). Pass the values as parameters, split the statement, or raise the setting";
  }
}
