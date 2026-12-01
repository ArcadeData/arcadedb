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
package com.arcadedb.query.opencypher.tck;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * The procedure a TCK scenario declares with {@code there exists a procedure test.my.proc(in :: INTEGER?) :: (out :: STRING?):}
 * followed by a table: the input columns, then the output columns, one row per case. Called with arguments, it answers the rows
 * whose input cells equal them, each as the output cells.
 * <p>
 * The declared argument types are checked as the TCK defines them: {@code INTEGER} takes an integer, {@code FLOAT} takes a float or
 * an integer (read as a float), {@code NUMBER} either, {@code STRING} and {@code BOOLEAN} their own type, and {@code ANY} anything;
 * the {@code ?} suffix admits null. An argument of another type is refused.
 */
final class TCKProcedure implements CypherProcedure {
  private static final Pattern SIGNATURE = Pattern.compile("^([A-Za-z0-9_.]+)\\((.*)\\) :: \\((.*)\\) ?:$");
  private static final Pattern PARAMETER = Pattern.compile("^\\s*(\\w+) :: (\\w+)(\\?)?\\s*$");

  private final String             name;
  private final List<String>       inputNames  = new ArrayList<>();
  private final List<String>       inputTypes  = new ArrayList<>();
  private final List<Boolean>      nullable    = new ArrayList<>();
  private final List<String>       outputNames = new ArrayList<>();
  private final List<List<Object>> rows        = new ArrayList<>();

  /**
   * @param signature the step text after {@code there exists a procedure }
   * @param table     the table of the step: the header names the inputs then the outputs, the rows hold their values
   */
  TCKProcedure(final String signature, final List<List<String>> table) {
    final Matcher m = SIGNATURE.matcher(signature.trim());
    if (!m.matches())
      throw new IllegalArgumentException("Not a TCK procedure signature: " + signature);
    name = m.group(1);
    parseParameters(m.group(2), true);
    parseParameters(m.group(3), false);
    for (int i = 1; i < table.size(); i++) {
      final List<Object> row = new ArrayList<>();
      for (final String cell : table.get(i))
        row.add(TCKValueParser.parse(cell));
      rows.add(row);
    }
  }

  private void parseParameters(final String list, final boolean inputs) {
    if (list.isBlank())
      return;
    for (final String part : list.split(",")) {
      final Matcher p = PARAMETER.matcher(part);
      if (!p.matches())
        throw new IllegalArgumentException("Not a TCK procedure parameter: " + part);
      if (inputs) {
        inputNames.add(p.group(1));
        inputTypes.add(p.group(2));
        nullable.add(p.group(3) != null);
      } else
        outputNames.add(p.group(1));
    }
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public int getMinArgs() {
    return inputNames.size();
  }

  @Override
  public int getMaxArgs() {
    return inputNames.size();
  }

  @Override
  public String getDescription() {
    return "TCK test procedure " + name;
  }

  @Override
  public List<String> getYieldFields() {
    return outputNames;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    checkArity(args);
    final Object[] coerced = new Object[args.length];
    for (int i = 0; i < args.length; i++)
      coerced[i] = coerce(i, args[i]);

    final List<Result> out = new ArrayList<>();
    for (final List<Object> row : rows) {
      boolean matches = true;
      for (int i = 0; i < coerced.length && matches; i++)
        matches = sameValue(coerced[i], i < row.size() ? row.get(i) : null);
      if (!matches)
        continue;
      final ResultInternal result = new ResultInternal();
      for (int o = 0; o < outputNames.size(); o++) {
        final int column = inputNames.size() + o;
        result.setProperty(outputNames.get(o), column < row.size() ? row.get(column) : null);
      }
      out.add(result);
    }
    return out.stream();
  }

  private Object coerce(final int index, final Object value) {
    final String type = inputTypes.get(index);
    if (value == null) {
      if (!nullable.get(index))
        throw new CommandExecutionException("InvalidArgumentType: " + name + " does not take null for " + inputNames.get(index));
      return null;
    }
    final boolean integer = isIntegral(value);
    final boolean valid = switch (type) {
      case "INTEGER" -> integer;
      case "FLOAT", "NUMBER" -> value instanceof Number;
      case "STRING" -> value instanceof String;
      case "BOOLEAN" -> value instanceof Boolean;
      default -> true;
    };
    if (!valid)
      throw new CommandExecutionException(
          "InvalidArgumentType: " + name + " takes " + type + " for " + inputNames.get(index) + ", got " + value.getClass().getSimpleName());
    return "FLOAT".equals(type) ? ((Number) value).doubleValue() : value;
  }

  private static boolean sameValue(final Object argument, final Object cell) {
    if (argument == null || cell == null)
      return argument == cell;
    if (argument instanceof Number a && cell instanceof Number c)
      // Two integers are compared as integers: above 2^53 distinct ones round to the same double
      return isIntegral(a) && isIntegral(c) ? a.longValue() == c.longValue() : a.doubleValue() == c.doubleValue();
    return argument.equals(cell);
  }

  private static boolean isIntegral(final Object value) {
    return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
  }
}
