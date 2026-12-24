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
 * Replaces all the occurrences.
 *
 * @author Johann Sorel (Geomatys)
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodReplace extends AbstractSQLMethod {

  public static final String NAME = "replace";

  public SQLMethodReplace() {
    super(NAME, 2, 2);
  }

  @Override
  public String getSyntax() {
    return "replace(<to-find>, <to-replace>)";
  }

  @Override
  public Object execute( final Object value, final Identifiable currentRecord,
      final CommandContext context, final Object[] params) {
    // NULL in, NULL out, as SQL's REPLACE(): returning the search string here wrote it into rows that held no value
    // (issue #10193)
    if (value == null || params[0] == null || params[1] == null)
      return null;

    // The one replace of the engine (issue #10485): an empty search puts the replacement between characters, never inside a pair
    // The search and the replacement are read as the receiver is: a BINARY argument is its text, not "[B@..." (issue #14950)
    return CypherFunctionHelper.replaceLiteral(SQLMethodAsString.toText(value), SQLMethodAsString.toText(params[0]),
        SQLMethodAsString.toText(params[1]), context);
  }
}
