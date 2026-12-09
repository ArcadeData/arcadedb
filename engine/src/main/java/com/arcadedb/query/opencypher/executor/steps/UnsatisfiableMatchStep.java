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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultSet;

/**
 * The step a MATCH clause plans to when its pattern cannot match by its semantics, whatever the graph holds: a clause
 * that names the same relationship variable in two of its patterns (issue #13867, see
 * {@code MatchClause.unsatisfiableRepeatedRelationshipVariable()}). No scan or
 * expansion of the clause is built, and the step answers no row.
 * <p>
 * Its input is still read to the end before it answers: a clause before it (a CREATE, a SET, a CALL) runs once per
 * row it hands on, and must run for every row whether or not anything follows. Under OPTIONAL MATCH the step is the
 * whole optional chain, so every input row comes out once, with the clause's variables null.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class UnsatisfiableMatchStep extends AbstractExecutionStep {
  private final String repeatedVariable;

  public UnsatisfiableMatchStep(final String repeatedVariable, final CommandContext context) {
    super(context);
    this.repeatedVariable = repeatedVariable;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    if (prev != null) {
      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      try {
        while (true) {
          final ResultSet input = prev.syncPull(context, nRecords);
          if (!input.hasNext()) {
            input.close();
            break;
          }
          while (input.hasNext())
            input.next();
          input.close();
        }
      } finally {
        if (context.isProfiling())
          cost += System.nanoTime() - begin;
      }
    }
    return new InternalResultSet();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    result.append("  ".repeat(Math.max(0, depth * indent))).append("+ NO MATCH (relationship variable ").append(repeatedVariable)
        .append(" repeated in one clause)");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }
}
