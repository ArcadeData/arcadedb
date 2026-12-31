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
package com.arcadedb.function.sql.math;

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ReadOnlyScope;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.SQLLibraryFunctionWrites;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.parser.WhereClause;

/**
 * Evaluates a complex expression.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionEval extends SQLFunctionMathAbstract {
  public static final String NAME = "eval";

  private WhereClause predicate;

  public SQLFunctionEval() {
    super(NAME);
  }

  /**
   * The declared arity is the contract the parse-time gate enforces (issue #11927): it used to be checked only inside
   * execute(), and a second argument was ignored without a word.
   */
  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  public Object execute(Object self, final Identifiable record, final Object currentResult, final Object[] params, CommandContext context) {
    checkArity(params);

    if (predicate == null) {
      final WhereClause parsed;
      try {
        parsed = new SQLAntlrParser(context.getDatabase()).parseCondition(params[0].toString());
      } catch (final CommandSQLParsingException e) {
        throw e;
      } catch (final Exception e) {
        throw new CommandSQLParsingException("Error on parsing expression for the eval()", e);
      }
      // The text is parsed here, after the statement around it was classified, so what it holds was never part of that
      // classification: a condition only reads, whatever statements it nests and whatever library functions it calls
      if (SQLLibraryFunctionWrites.mayWrite(context.getDatabase(), parsed))
        throw new CommandSQLParsingException("eval() expression cannot contain a statement that writes");
      predicate = parsed;
    }
    // The condition only reads, so a script that it calls runs as one called by a query does
    final int outer = ReadOnlyScope.enter();
    try {
      return predicate.matchesFilters(record, context);
    } finally {
      ReadOnlyScope.exit(outer);
    }
  }

  public boolean aggregateResults() {
    return false;
  }

  public String getSyntax() {
    return "eval(<expression>)";
  }

  @Override
  public Object getResult() {
    return null;
  }
}
