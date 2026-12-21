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
package com.arcadedb.function.bitwise;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * bitwise.op(a, operator, b) - Apply a bitwise operator ({@code &}, {@code |}, {@code ^}, {@code ~}, {@code <<}, {@code >>}, {@code >>>}) to two
 * integers, as APOC does: a null first operand or operator answers null, so does a null second operand except for the unary {@code ~}, which
 * ignores it; the shifts take the count modulo 64; an unknown operator is refused.
 */
public class BitwiseOp implements StatelessFunction {
  @Override
  public String getName() {
    return "bitwise.op";
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Apply a bitwise operator (&, |, ^, ~, <<, >>, >>>) to two integers";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null || args[1] == null)
      return null;
    final String operator = args[1].toString();
    final long a = CypherFunctionHelper.requireWholeNumberArgument(args[0], "bitwise.op", "a");
    if ("~".equals(operator))
      return ~a;
    if (args[2] == null)
      return null;
    final long b = CypherFunctionHelper.requireWholeNumberArgument(args[2], "bitwise.op", "b");
    return switch (operator) {
      case "&" -> a & b;
      case "|" -> a | b;
      case "^" -> a ^ b;
      case "<<" -> a << b;
      case ">>" -> a >> b;
      case ">>>" -> a >>> b;
      default -> throw new InvalidArgumentException("bitwise.op() does not know the operator '" + operator + "': use one of &, |, ^, ~, <<, >>, >>>");
    };
  }
}
