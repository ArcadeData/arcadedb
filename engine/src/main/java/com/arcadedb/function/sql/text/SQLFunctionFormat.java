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
package com.arcadedb.function.sql.text;

import com.arcadedb.database.Identifiable;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.method.conversion.SQLMethodAsString;
import com.arcadedb.utility.StringUtils;

/**
 * Formats content.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionFormat extends SQLFunctionAbstract {
  public static final String NAME = "format";

  public SQLFunctionFormat() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    if (params[0] == null)
      return null;

    // An array argument has no text of its own: its toString() is the JVM identity, so it is read as asString() reads it
    // (issue #14950). Any other argument stays typed, so %d and %f still see the number.
    final Object[] args = new Object[params.length - 1];
    for (int i = 0; i < args.length; i++) {
      final Object arg = params[i + 1];
      args[i] = arg != null && arg.getClass().isArray() ? SQLMethodAsString.toText(arg) : arg;
    }

    long length = 0;
    for (final Object arg : args)
      length += ExpressionHeapLimit.textLength(context, arg);
    ExpressionHeapLimit.checkText(context, "format()", length);

    // A pattern that does not match its arguments is a mistake in the query, so it answers a typed error rather than
    // the raw java.util.Formatter exception it used to leak (issue #6389).
    return StringUtils.format(NAME, params[0].toString(), args);
  }

  public String getSyntax() {
    return "format(<format>, <arg1> [,<argN>]*)";
  }

  // Not marked isDeterministic(): java.lang.String#format resolves grouping/decimal separators and similar
  // conversions against the JVM's default Locale, which is process-wide mutable state outside the arguments
  // (issue #6190). A caller relying on locale-sensitive conversions across a `Locale.setDefault()` change must
  // not have a stale value baked into a cached plan.
}
