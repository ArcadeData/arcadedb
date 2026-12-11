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
package com.arcadedb.query.sql.executor;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.Statement;

import java.util.Iterator;
import java.util.List;

/**
 * Created by luigidellaquila on 19/09/16.
 */
public class ForEachStep extends AbstractExecutionStep {
  private final Identifier            loopVariable;
  private final Expression            source;
  public final  List<Statement>       body;
  private       Iterator              iterator;
  private       ExecutionStepInternal finalResult = null;
  private       boolean               initiated   = false;
  private       boolean               returned    = false;

  public ForEachStep(final Identifier loopVariable, final Expression oExpression, final List<Statement> statements,
      final CommandContext context) {
    super(context);
    this.loopVariable = loopVariable;
    this.source = oExpression;
    this.body = statements;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious();

    prev.syncPull(context, nRecords);
    if (finalResult != null)
      return finalResult.syncPull(context, nRecords);

    init(context);
    final String variable = localName(loopVariable.getStringValue());
    // ISSUE #14409: ONLY THE ENTRY OF THIS CONTEXT IS SAVED. getVariable() ALSO ANSWERS FROM THE PARENTS AND THE DATABASE GLOBALS, AND
    // WRITING THAT VALUE BACK WOULD COPY IT HERE, WHERE IT SHADOWS THE ORIGINAL FOR THE REST OF THE SCRIPT. A LOCAL ENTRY IS NEVER NULL
    final Object outerValue = context.getContextDeclaredVariable(variable) == context ? context.getVariable(variable) : null;
    boolean keepLoopValue = false;
    try {
      while (iterator != null && iterator.hasNext()) {
        context.setVariable(variable, iterator.next());
        final ScriptExecutionPlan plan = initPlan(context);
        final ExecutionStepInternal result = plan.executeFull();

        if (result != null) {
          this.finalResult = result;
          this.returned = !(result instanceof BreakStep);
          // A BREAK KEEPS THE ITEM IT STOPPED ON, AS IT ALWAYS DID: `FOREACH ($x IN list) { IF (...) { BREAK } } RETURN $x` IS A SEARCH.
          // A RETURN ENDS THE SCRIPT, SO NOTHING READS THE VARIABLE AFTER IT
          keepLoopValue = true;
          return result.syncPull(context, nRecords);
        }
      }
    } finally {
      // THE LOOP RAN OUT OF ITEMS OR FAILED: A VARIABLE OF THE SAME NAME OUTSIDE THE LOOP IS WHAT IT WAS, AND NONE IS LEFT OTHERWISE
      if (!keepLoopValue)
        context.setVariable(variable, outerValue);
    }

    finalResult = new EmptyStep(context);
    return finalResult.syncPull(context, nRecords);
  }

  private static String localName(final String name) {
    return name != null && name.startsWith("$") ? name.substring(1) : name;
  }

  /**
   * True once the loop has run and stopped on a {@code RETURN} executed in its body, false while it has not run, when it ran out
   * of items or when it stopped on a {@code BREAK}. A script line holding the loop ends the script only in the first case.
   */
  public boolean executedReturn() {
    return returned;
  }

  protected void init(final CommandContext context) {
    if (!this.initiated) {
      final Object val = source.execute(new ResultInternal(context.getDatabase()), context);
      this.iterator = MultiValue.getMultiValueIterator(val);
      this.initiated = true;
    }
  }

  public ScriptExecutionPlan initPlan(final CommandContext context) {
    final BasicCommandContext subCtx1 = new BasicCommandContext();
    subCtx1.setParent(context);
    final ScriptExecutionPlan plan = new ScriptExecutionPlan(subCtx1);
    for (final Statement stm : body)
      plan.chain(stm.createExecutionPlan(subCtx1));

    return plan;
  }

  public boolean containsReturn() {
    return Statement.anyContainsReturn(body);
  }
}
