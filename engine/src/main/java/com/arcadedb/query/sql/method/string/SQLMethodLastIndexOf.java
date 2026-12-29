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
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.query.sql.method.conversion.SQLMethodAsString;

/**
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodLastIndexOf extends AbstractSQLMethod {

  public static final String NAME = "lastindexof";

  public SQLMethodLastIndexOf() {
    super(NAME, 1, 2);
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context, final Object[] params) {
    // Same guards as the sibling indexOf(), which had them and this one did not (issue #6389).
    if (value == null || params[0] == null)
      return null;

    // The text searched for is read as the receiver is: a BINARY argument is its text, not "[B@..." (issue #14950)
    final String toFind = SQLMethodAsString.toText(params[0]);
    // The result and the start index count Unicode code points, and a match never begins or ends inside a surrogate pair (issue #10248)
    return CypherFunctionHelper.lastIndexOfCodePoints(SQLMethodAsString.toText(value), toFind,
        params.length > 1 ? indexArgument(params[1], "from-index") : Integer.MAX_VALUE);
  }
}
