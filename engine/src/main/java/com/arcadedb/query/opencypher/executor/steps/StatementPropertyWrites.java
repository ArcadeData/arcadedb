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

import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.planner.CypherEagernessAnalyzer;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.List;

/**
 * What the statement a step belongs to writes, asked by a step before it walks a range of an index: a write of a column of the index
 * moves entries along the range while the step walks it (issues #15815 and #15858). The writes of a subquery body are its own
 * statement's: a body that only reads is run to its end before a clause of the enclosing statement writes.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class StatementPropertyWrites {
  private final CommandContext          context;
  // Worked out on the first index asked about by a statement that writes
  private       CypherEagernessAnalyzer writes;

  StatementPropertyWrites(final CommandContext context) {
    this.context = context;
  }

  /** Whether the statement is known to write nothing. */
  boolean isReadOnly() {
    return Boolean.TRUE.equals(context.getVariable(MatchNodeStep.READ_ONLY_STATEMENT_KEY));
  }

  /** Whether the statement can write a property {@code index} is on. True when it cannot be told. */
  boolean writesAColumnOf(final Index index) {
    if (isReadOnly())
      return false;
    if (writes == null) {
      if (!(context.getVariable(MatchNodeStep.STATEMENT_KEY) instanceof CypherStatement statement)
          || statement instanceof UnionStatement)
        return true;
      writes = CypherEagernessAnalyzer.ofPropertyWrites(statement.getClausesInOrder());
    }
    final List<String> indexProperties = index instanceof TypeIndex typeIndex ? typeIndex.getPropertyNamesIfExactKeyLookup() : null;
    return indexProperties == null || writes.writesAnyPropertyOf(indexProperties);
  }
}
