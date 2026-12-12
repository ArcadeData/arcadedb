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
package com.arcadedb.function.convert;

import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * toFloat() function - converts a value to a float.
 */
public class ToFloatFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "toFloat";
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
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;
    if (args[0] instanceof Number)
      return ((Number) args[0]).doubleValue();
    if (args[0] instanceof String) {
      final String trimmed = ((String) args[0]).trim();
      // the hexadecimal form the reference reads: '0x10' is 16.0 (issue #14084)
      final Long hexadecimal = ToIntegerFunction.parseHexadecimal(trimmed);
      if (hexadecimal != null)
        return hexadecimal.doubleValue();
      try {
        return Double.parseDouble(trimmed);
      } catch (final NumberFormatException e) {
        return null;
      }
    }
    // Unsupported types: Boolean, List, Map, Node, Relationship, Path. Neo4j's toFloat() accepts only
    // STRING, INTEGER and FLOAT (unlike toInteger(), which also converts BOOLEAN), so a boolean argument is
    // a client-side type error here. Throw a TypeMismatchException so every protocol reports it as a client error
    // (HTTP 400, Neo4j's Statement.TypeError over Bolt, issue #13726) with the descriptive message, not a 500
    // transaction-commit failure. Same pattern as toString() (see issue #5203). See issue #5294.
    throw new TypeMismatchException("TypeError: InvalidArgumentValue - toFloat() cannot convert " + args[0].getClass().getSimpleName());
  }
}
