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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher.procedures.coll;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.function.DistinctNumericKey;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * coll.split: The parts of a list between the occurrences of a value, the empty parts left out (issue #13803)
 */
public class CollSplit implements CypherProcedure {
  public static final String NAME = "coll.split";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "The parts of a list between the occurrences of a value, the empty parts left out";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final List<Object> list = CypherFunctionHelper.requireListArgument(args[0], NAME);
    if (list == null || list.isEmpty())
      return Stream.empty();

    final Object separator = DistinctNumericKey.canonicalize(args[1]);
    final List<Result> rows = new ArrayList<>();
    List<Object> part = new ArrayList<>();
    for (final Object element : list) {
      if (Objects.equals(DistinctNumericKey.canonicalize(element), separator)) {
        if (!part.isEmpty())
          rows.add(row("value", part));
        part = new ArrayList<>();
      } else
        part.add(element);
    }
    if (!part.isEmpty())
      rows.add(row("value", part));
    return rows.stream();
  }

  private static Result row(final String column, final Object value) {
    final ResultInternal row = new ResultInternal();
    row.setProperty(column, value);
    return row;
  }
}
