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
import com.arcadedb.query.sql.executor.ResultSet;

/**
 * Pulls its input one row at a time, whatever the step above it asks for. Every step below it buffers as many rows as it is
 * asked for, so planted in front of a write clause it makes each row reach that clause before the step below writes the next
 * row: a SET that hands its rows out one at a time and a FOREACH after it, with a WITH between them, run row after row in the
 * order of the rows, as in Neo4j (issue #13120).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class RowAtATimeStep extends AbstractExecutionStep {
  public RowAtATimeStep(final CommandContext context) {
    super(context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("RowAtATimeStep requires a previous step");
    return prev.syncPull(context, 1);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    return ind + "+ ONE ROW AT A TIME";
  }
}
