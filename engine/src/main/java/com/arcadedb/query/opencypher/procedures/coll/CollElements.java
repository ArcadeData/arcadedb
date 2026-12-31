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

import java.util.List;
import java.util.stream.Stream;

/**
 * coll.elements: The first values of a list, one column each (_1 to _10), and how many there are (issue #13803)
 */
public class CollElements implements CypherProcedure {
  public static final String NAME = "coll.elements";
  private static final int MAX_ELEMENTS = 10;
  private static final List<String> YIELD_FIELDS = List.of("_1", "_2", "_3", "_4", "_5", "_6", "_7", "_8", "_9", "_10", "elements");

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "The first values of a list, one column each (_1 to _10), and how many there are";
  }

  @Override
  public List<String> getYieldFields() {
    return YIELD_FIELDS;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final List<Object> list = CypherFunctionHelper.requireListArgument(args[0], NAME);
    if (list == null)
      return Stream.empty();
    final long limit = args.length > 1 && args[1] != null ? CypherFunctionHelper.requireWholeNumberArgument(args[1], NAME, "limit") : -1L;
    final long offset = Math.max(0L, args.length > 2 && args[2] != null ? CypherFunctionHelper.requireWholeNumberArgument(args[2], NAME, "offset") : 0L);

    final long available = Math.max(0L, list.size() - offset);
    final int count = Math.toIntExact(Math.min(MAX_ELEMENTS, limit < 0 ? available : Math.min(limit, available)));
    final ResultInternal row = new ResultInternal();
    for (int i = 0; i < MAX_ELEMENTS; i++)
      row.setProperty("_" + (i + 1), i < count ? list.get(Math.toIntExact(offset) + i) : null);
    row.setProperty("elements", (long) count);
    return Stream.of(row);
  }

  private static Result row(final String column, final Object value) {
    final ResultInternal row = new ResultInternal();
    row.setProperty(column, value);
    return row;
  }
}
