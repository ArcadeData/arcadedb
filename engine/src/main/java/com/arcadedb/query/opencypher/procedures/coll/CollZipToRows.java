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
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * coll.zipToRows: One row per value of the first list, paired with the value of the second at the same position (issue #13803)
 */
public class CollZipToRows implements CypherProcedure {
  public static final String NAME = "coll.zipToRows";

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
    return "One row per value of the first list, paired with the value of the second at the same position";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final List<Object> first = CypherFunctionHelper.requireListArgument(args[0], NAME);
    final List<Object> second = CypherFunctionHelper.requireListArgument(args[1], NAME);
    if (first == null || second == null || first.isEmpty())
      return Stream.empty();
    return IntStream.range(0, first.size())
        .mapToObj(i -> row("value", Arrays.asList(first.get(i), i < second.size() ? second.get(i) : null)));
  }

  private static Result row(final String column, final Object value) {
    final ResultInternal row = new ResultInternal();
    row.setProperty(column, value);
    return row;
  }
}
