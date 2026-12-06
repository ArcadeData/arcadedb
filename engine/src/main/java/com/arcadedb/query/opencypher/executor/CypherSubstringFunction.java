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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * Cypher substring() function - returns a substring of the original string.
 * Cypher uses 0-based indexing and raises error for negative start/length.
 */
public class CypherSubstringFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "substring";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    // Issue #11692: the sliced argument is STRING-typed, so any other value is a client type error rather than its
    // toString() sliced as text (substring(1, 0) answered "1"). Checked before a null start decides the answer, as
    // replace() does (#5798).
    final String str = CypherFunctionHelper.requireStringArgument(args[0], getName());
    if (str == null || args[1] == null)
      return null;
    // Issue #6609: a value outside INTEGER | FLOAT (e.g. a LIST) is a client-facing type error, not the unchecked
    // cast's ClassCastException, which used to escape as HTTP 500. Same treatment as the numeric family (#5484).
    // Issue #10850: a whole number or a type error - intValue() read 1.9 as 1 and 3000000000 as a negative start
    final long start = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "start");
    // Issue #5193/#5809: an explicitly supplied null length propagates null (as Neo4j does), it must not be
    // treated as an omitted argument. This check must run before the start-past-the-end short-circuit below,
    // otherwise null propagation silently stops once start reaches the length of the string.
    if (CypherFunctionHelper.isExplicitNull(args, 2))
      return null;
    // The length is read before the text is looked at, so that a length of the wrong type is refused whatever the text
    // is, the way the reference implementation refuses it (issue #14089)
    final Long length = args.length == 3 ?
        CypherFunctionHelper.requireWholeNumberArgument(args[2], getName(), "length") : null;
    if (str.isEmpty())
      // There is nothing to slice: the reference implementation answers the empty text, whatever the start and the
      // length are (issue #14089)
      return "";
    if (start < 0)
      // Invalid user-supplied argument value: surface as a client error (HTTP 400), matching left()/right().
      // CommandSemanticException extends CommandParsingException, which the HTTP handler maps to 400. See issue #5793/#5296.
      throw new CommandSemanticException("substring(): negative start index is not supported: " + start);
    if (length != null) {
      if (length < 0)
        throw new CommandSemanticException("substring(): negative length is not supported: " + length);
      return CypherFunctionHelper.substringCodePoints(str, startCodePoint(start), length);
    }
    return CypherFunctionHelper.substringCodePoints(str, startCodePoint(start), Long.MAX_VALUE);
  }

  /** A start past the int range is past the end of any string, which the int range covers: clamping keeps that answer. */
  private static int startCodePoint(final long start) {
    return (int) Math.min(start, Integer.MAX_VALUE);
  }
}
