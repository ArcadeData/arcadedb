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
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.security.SecurityHelper;

import java.util.List;

/**
 * The step a MATCH clause plans to when its pattern cannot match by its semantics, whatever the graph holds: a clause
 * that names the same relationship variable in two of its patterns (issue #13867, see
 * {@code MatchClause.unsatisfiableRepeatedRelationshipVariable()}), or whose WHERE has a conjunct of literals that is never
 * true, {@code WHERE false} (issue #15432). No scan or expansion of the clause is built, and the step answers no row.
 * <p>
 * Its input is still read to the end before it answers: a clause before it (a CREATE, a SET, a CALL) runs once per
 * row it hands on, and must run for every row whether or not anything follows. Under OPTIONAL MATCH the step is the
 * whole optional chain, so every input row comes out once, with the clause's variables null.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class UnsatisfiableMatchStep extends AbstractExecutionStep {
  private final String       reason;
  private final List<String> labels;
  private       boolean      readAccessChecked = false;

  /**
   * @param reason what makes the clause unsatisfiable, for the plan
   * @param labels the labels of the clause, which the user running it must be allowed to read: the scan this step stands for refuses
   *               a user who may not read the type, and the clause does not answer an empty result where it would have been refused
   */
  public UnsatisfiableMatchStep(final String reason, final List<String> labels, final CommandContext context) {
    super(context);
    this.reason = reason;
    this.labels = labels;
  }

  /** The clause names the relationship variable {@code variable} in two of its patterns (issue #13867). */
  public static UnsatisfiableMatchStep repeatedRelationshipVariable(final String variable, final CommandContext context) {
    return new UnsatisfiableMatchStep("relationship variable " + variable + " repeated in one clause", List.of(), context);
  }

  /** The WHERE of the clause has a conjunct of literals that is never true (issue #15432). */
  public static UnsatisfiableMatchStep whereNeverHolds(final List<String> labels, final CommandContext context) {
    return new UnsatisfiableMatchStep("the WHERE has a conjunct no row satisfies", labels, context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    if (!readAccessChecked) {
      for (final String label : labels)
        SecurityHelper.checkReadOnTypeAndSubTypes(context.getDatabase(), context.getDatabase().getSchema().getTypeOrNull(label));
      // Once the check passed, and not before, so a refused label is refused again: the step lives for one execution, whose user cannot
      // change, and under OPTIONAL MATCH it is pulled once per input row
      readAccessChecked = true;
    }
    if (prev != null) {
      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      // Pulled once: the result set covers the whole input, and a second pull of a step like WITH starts it over, writes included
      // (issue #15851). The drain is one region the statement-level deadline check cannot reach (issue #6266)
      final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      try (final ResultSet input = prev.syncPull(context, nRecords)) {
        while (input.hasNext()) {
          guard.check();
          input.next();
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
    result.append("  ".repeat(Math.max(0, depth * indent))).append("+ NO MATCH (").append(reason).append(")");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }
}
