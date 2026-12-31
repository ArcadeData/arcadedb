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
package com.arcadedb.function.misc;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * nullIf() function - returns null if two values are equal, otherwise returns the first value.
 * Cypher signature: nullIf(value1, value2)
 * <p>
 * It is {@code CASE WHEN value1 = value2 THEN null ELSE value1 END}: the values are equal when the Cypher {@code =} answers true.
 * That compares numbers by value across types (a node property stored as Integer equals the Long-typed literal {@code 1}, issue
 * #5207), is false for {@code NaN = NaN} and is null, not true, when a list or a map holds a null (issue #14030).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class NullIfFunction implements StatelessFunction {
  // One comparator for every call: the executor is shared by the workers of a parallel scan and holds no instance state, and the
  // memos of the comparator are volatile pairs made for that sharing (issue #14030)
  private static final ComparisonExpression EQUALITY = ComparisonExpression.valueComparator(ComparisonExpression.Operator.EQUALS);

  @Override
  public String getName() {
    return "nullIf";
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
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (Boolean.TRUE.equals(EQUALITY.evaluateWithValues(args[0], args[1])))
      return null;
    return args[0];
  }
}
