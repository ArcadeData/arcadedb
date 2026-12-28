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

import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Table-backed procedure declared by the TCK step {@code there exists a procedure name(in :: T?, ...) :: (out :: T?, ...):}. The data table holds one
 * column per declared input then one per declared output: a call yields the output columns of every row whose input columns equal the arguments.
 */
final class TCKProcedure implements CypherProcedure {
  private final String       name;
  private final int          inputCount;
  private final List<String> outputs;
  private final List<Object[]> rows = new ArrayList<>();

  /**
   * @param signature the step text after "there exists a procedure ", e.g. {@code test.my.proc(a :: STRING?) :: (b :: INTEGER?):}
   * @param table     the data table rows, header first
   */
  TCKProcedure(final String signature, final List<List<String>> table) {
    final int open = signature.indexOf('(');
    name = signature.substring(0, open).trim();
    final int close = signature.indexOf(')', open);
    inputCount = declaredNames(signature.substring(open + 1, close)).size();
    final int outOpen = signature.indexOf('(', close);
    outputs = declaredNames(signature.substring(outOpen + 1, signature.lastIndexOf(')')));

    for (int r = 1; r < table.size(); r++) {
      final List<String> cells = table.get(r);
      final Object[] row = new Object[inputCount + outputs.size()];
      for (int c = 0; c < row.length; c++)
        row[c] = TCKValueParser.parse(cells.get(c).trim());
      rows.add(row);
    }
  }

  private static List<String> declaredNames(final String declaration) {
    final List<String> names = new ArrayList<>();
    if (declaration.isBlank())
      return names;
    for (final String part : declaration.split(","))
      names.add(part.split("::")[0].trim());
    return names;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public int getMinArgs() {
    return inputCount;
  }

  @Override
  public int getMaxArgs() {
    return inputCount;
  }

  @Override
  public String getDescription() {
    return "TCK test procedure";
  }

  @Override
  public List<String> getYieldFields() {
    return outputs;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    final List<Result> results = new ArrayList<>();
    for (final Object[] row : rows) {
      boolean match = true;
      for (int i = 0; i < inputCount && match; i++)
        match = same(row[i], args[i]);
      if (!match)
        continue;
      final ResultInternal result = new ResultInternal();
      for (int o = 0; o < outputs.size(); o++)
        result.setProperty(outputs.get(o), row[inputCount + o]);
      results.add(result);
    }
    return results.stream();
  }

  private static boolean same(final Object expected, final Object actual) {
    if (expected instanceof Number e && actual instanceof Number a)
      return e.doubleValue() == a.doubleValue();
    return Objects.equals(expected, actual);
  }
}
