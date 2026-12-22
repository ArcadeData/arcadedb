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
package com.arcadedb.function.util;

import com.arcadedb.exception.ProcedureCallFailedException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.utility.StringUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.Locale;

/**
 * util.validate(predicate, message[, params]) - Throws an exception carrying {@code message} if the predicate is TRUE, as
 * APOC's {@code apoc.util.validate} does: the predicate states the condition that must abort the query, so a guard reads
 * {@code CALL apoc.util.validate(n IS NULL, 'node %s not found', [$id])}. When {@code params} is a non-empty list its values
 * fill the {@code %s} placeholders of {@code message}, and only then is the message formatted, so a plain message can
 * carry a literal {@code %}. Answers {@code true} otherwise in expression position, while a {@code CALL} of it answers no row, as
 * the void procedure of APOC does (issue #13798).
 * <p>
 * Before issue #11114 it took two arguments and raised when the predicate was FALSE, so every call written for APOC was
 * refused for its arity, and a call that passed it would have aborted exactly the writes the guard was there to let
 * through.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class UtilValidate extends AbstractUtilFunction {
  private static final int MAX_FORMAT_WIDTH = 1_000;

  @Override
  protected String getSimpleName() {
    return "validate";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Throws an exception with the given message, formatted with the optional params, if the predicate is true";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (isTrue(args[0]))
      throw new ProcedureCallFailedException(isFunctionForm(), "apoc." + getName(), message(args[1], args.length > 2 ? args[2] : null));
    return true;
  }

  /** Whether this is APOC's function form, {@code apoc.util.validatePredicate}, whose failures Neo4j words as a function's. */
  protected boolean isFunctionForm() {
    return false;
  }

  /**
   * APOC's {@code apoc.util.validate} is a void procedure: a {@code CALL} of it answers no row, and leaves the rows around it alone
   * (issue #13798). Only the function form, {@code apoc.util.validatePredicate}, answers {@code true}.
   */
  @Override
  public boolean isVoidProcedure() {
    return !isFunctionForm();
  }

  private static boolean isTrue(final Object predicate) {
    if (predicate == null)
      return false;
    if (predicate instanceof Boolean b)
      return b;
    if (predicate instanceof String str)
      return !str.isEmpty() && !"false".equalsIgnoreCase(str) && !"0".equals(str);
    // signum, not doubleValue(): 1E-400 is not zero, though its double is
    if (predicate instanceof BigDecimal d)
      return d.signum() != 0;
    if (predicate instanceof BigInteger i)
      return i.signum() != 0;
    if (predicate instanceof Number n)
      return n.doubleValue() != 0.0;
    return true;
  }

  private static String message(final Object message, final Object params) {
    final String text = message != null ? message.toString() : "Validation failed";
    final Object[] values;
    if (params instanceof Collection<?> list && !list.isEmpty())
      values = list.toArray();
    else if (params instanceof Object[] array && array.length > 0)
      values = array;
    // A numeric list nested in a parameter arrives as a primitive array (long[], double[]): its values fill the placeholders
    // as the list's would (issue #11582)
    else if (MultiValue.isSequenceArray(params) && MultiValue.getSize(params) > 0)
      values = MultiValue.getMultiValueAsList(params).toArray();
    else
      return text;

    // '%999999999s' would pad the message to a gigabyte: a width or precision beyond any real message is not formatted
    if (hasOversizedSpecifier(text))
      return text + " " + Arrays.toString(values);

    try {
      // Through the shared guard and not String.format directly: '%f' spells a decimal like 1E+999999999 out in plain
      // digits, which is an OutOfMemoryError and not a long message (issue #12837)
      return StringUtils.format("util.validate", Locale.getDefault(Locale.Category.FORMAT), text, values);
    } catch (final IllegalArgumentException e) {
      // A message the params do not fit ('%d' given a string, a placeholder too many, a decimal too large to spell
      // out): the query still aborts, and with the text it chose rather than with a complaint about the format
      return text + " " + Arrays.toString(values);
    }
  }

  /**
   * Whether a format specifier of {@code text} asks for a width or precision above {@link #MAX_FORMAT_WIDTH}. Every run of
   * digits after a {@code %} and before its conversion character is measured: argument index, width and precision alike,
   * which only errs towards not formatting a message no real guard writes.
   */
  private static boolean hasOversizedSpecifier(final String text) {
    final int length = text.length();
    for (int i = text.indexOf('%'); i >= 0 && i < length; i = text.indexOf('%', i + 1)) {
      // '%%' is a literal percent, not a specifier: step over both
      if (i + 1 < length && text.charAt(i + 1) == '%') {
        ++i;
        continue;
      }
      long number = 0;
      for (int j = i + 1; j < length; j++) {
        final char c = text.charAt(j);
        if (c >= '0' && c <= '9') {
          number = number * 10 + (c - '0');
          if (number > MAX_FORMAT_WIDTH)
            return true;
        } else if (c == '.' || c == '$' || c == '<' || c == '-' || c == '#' || c == '+' || c == ' ' || c == ',' || c == '(')
          number = 0;
        else
          break;
      }
    }
    return false;
  }
}
