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
package com.arcadedb.function.text;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * left() function - returns the leftmost n characters of a string.
 */
public class LeftFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "left";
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
    // Issue #11692: the sliced argument is STRING-typed, so any other value is a client type error rather than its
    // toString() sliced as text (left([1, 2], 1) answered "["). Checked before a null length decides the answer, as
    // replace() does (#5798).
    final String str = CypherFunctionHelper.requireStringArgument(args[0], getName());
    if (str == null || args[1] == null)
      return null;
    // Issue #6609: a value outside INTEGER | FLOAT (e.g. a LIST) is a client-facing type error, not the unchecked
    // cast's ClassCastException, which used to escape as HTTP 500. Same treatment as the numeric family (#5484).
    // Issue #10850: a whole number or a type error - intValue() read 2.9 as 2 and 3000000000 as a negative length
    final long length = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "length");
    // Issue #14089: every slice of the empty text is the empty text, so a negative length is refused only on a text with content,
    // as Neo4j does (right() refuses it on any text, as Neo4j does too)
    if (str.isEmpty())
      return str;
    if (length < 0)
      // Invalid user-supplied argument value: surface as a client error (HTTP 400), matching Neo4j/Memgraph.
      // CommandSemanticException extends CommandParsingException, which the HTTP handler maps to 400. See issue #5296.
      throw new CommandSemanticException("left(): negative length is not supported: " + length);
    // a string is never longer than the int range, so a longer length is the whole string
    return CypherFunctionHelper.leftCodePoints(str, (int) Math.min(length, Integer.MAX_VALUE));
  }
}
