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
package com.arcadedb.function.number;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * number.exact.toExact - An integer, exactly as it is (null stays null)
 */
public class NumberExactToExact extends AbstractNumberExactFunction {
  @Override
  protected String getSimpleName() {
    return "toExact";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "An integer, exactly as it is (null stays null)";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    // APOC declares the argument an INTEGER: an integer is answered as one, anything else is refused instead of passed through
    return switch (args[0]) {
      case null -> null;
      case Long value -> value;
      case Integer value -> value.longValue();
      case Short value -> value.longValue();
      case Byte value -> value.longValue();
      default -> throw new InvalidArgumentException(
          getName() + "() takes an INTEGER, not a " + CypherFunctionHelper.cypherTypeName(args[0]));
    };
  }
}
