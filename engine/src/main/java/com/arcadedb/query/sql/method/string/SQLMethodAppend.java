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
package com.arcadedb.query.sql.method.string;

import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.query.sql.method.conversion.SQLMethodAsString;

/**
 * Appends strings. Acts as a concatenation.
 *
 * @author Johann Sorel (Geomatys)
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodAppend extends AbstractSQLMethod {

  public static final String NAME = "append";

  public SQLMethodAppend() {
    super(NAME, 1, -1);
  }

  @Override
  public String getSyntax() {
    return "append([<value|expression|field>]*)";
  }

  @Override
  public Object execute( final Object value, final Identifiable currentRecord, final CommandContext context,
      final Object[] params) {
    if (value == null)
      return null;
    if (params == null)
      return value;

    // A null argument is skipped, wherever it appears. A leading null used to return the receiver untouched, dropping
    // every argument after it - so 'x'.append(null, 'A', 'B') answered "x" while 'x'.append('A', null, 'B') answered
    // "xAB" (issue #7028).
    long length = ExpressionHeapLimit.textLength(context, value);
    for (final Object param : params)
      if (param != null)
        length += ExpressionHeapLimit.textLength(context, param);
    ExpressionHeapLimit.checkText(context, "append()", length);

    final StringBuilder buffer = new StringBuilder(SQLMethodAsString.toText(value));
    for (int i = 0; i < params.length; ++i)
      if (params[i] != null)
        buffer.append(SQLMethodAsString.toText(params[i]));

    return buffer.toString();
  }

}
