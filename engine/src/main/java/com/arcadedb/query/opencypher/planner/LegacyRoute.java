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
package com.arcadedb.query.opencypher.planner;

/**
 * Why the optimizer gate ({@link CypherExecutionPlanner}) sends a statement's MATCH clauses to the legacy step path, one constant per
 * branch of the gate (#15724). The PR that moves a shape to the optimizer deletes its constant together with its branch (#15593).
 */
public enum LegacyRoute {
  /** The statement has no MATCH clause. */
  NO_MATCH,
  /** One of several MATCH clauses has no path pattern. */
  MATCH_WITHOUT_PATTERN,
  /**
   * Patterns of several hops of one clause share no node, and the run of MATCH clauses goes on after it: {@code MATCH (a)-->(b),
   * (c)-->(d) MATCH (b)-->(e)}. A run ends before a clause whose patterns share none with the clauses before it (#15593).
   */
  DISCONNECTED_MULTI_HOP,
  /** The WHERE of a MATCH clause reads a name only a later MATCH clause binds (#14180). */
  NAME_BOUND_BY_LATER_CLAUSE,
  /** Disconnected patterns of one clause with an inline relationship predicate. */
  DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE,
  /**
   * A name of a quantified group names something else of the run too, or a column of its input rows: {@code MATCH (a)((m)-[r]->(n))+(b)
   * MATCH (b)((m)-[r]->(n))+(c)}. The second binds it anew, so a WHERE and a RETURN read the one of the clause before them, and a plan walks
   * the groups in an order of its own (#15593).
   */
  GROUP_NAME_BOUND_TWICE,
  /** The property map or the WHERE of a relationship reads a name another part of the pattern binds (#15593). */
  RELATIONSHIP_FILTER_READS_THE_PATTERN,
  /**
   * A filter that reads a named path and a pattern that shares no node with it: {@code MATCH p = (a)-->(b), (d:B {id: length(p)})}. A
   * plan reads the path above the product of the two, where the steps look the other nodes up for each path (#15593).
   */
  FILTER_JOINS_ON_A_PATH,
  /**
   * A write after a clause that introduces or reshapes rows (WITH, UNWIND, LOAD CSV, ...). Planned by its runs of MATCH clauses, as
   * {@link #MATCH_AFTER_NON_MATCH} is (#15799).
   */
  WRITE_AFTER_ROW_SOURCE,
  /**
   * A MATCH after any clause that is not a MATCH, or an OPTIONAL MATCH. The statement is planned by its runs of MATCH clauses instead (#15769, #15799), each
   * run routed on its own: it keeps this route only when the optimizer plans none of them.
   */
  MATCH_AFTER_NON_MATCH,
  /**
   * A CALL, of a procedure or of a subquery, or a FOREACH. The statement is planned by its runs of MATCH clauses instead (#15593), as
   * one with {@link #MATCH_AFTER_NON_MATCH} is.
   */
  CALL_OR_FOREACH,
  /**
   * More than one MERGE, or a MERGE together with a DELETE. The statement is planned by its runs of MATCH clauses instead (#15593), as
   * one with {@link #MATCH_AFTER_NON_MATCH} is.
   */
  SEVERAL_MERGES_OR_MERGE_WITH_DELETE,
  /**
   * A run of MATCH clauses after a CALL { } IN TRANSACTIONS that writes (#15593): each batch commits before the run reads for its
   * rows, and the steps read for each of them what its batch left.
   */
  MATCH_AFTER_COMMITTED_BATCHES,
  /**
   * A run of MATCH clauses of a statement that calls a user-defined function, in any clause (#15593). The function may write, or answer
   * another value at each call, and how often a plan calls it, and which rows it reads before the next call, are the plan's own. A call
   * after the run counts too: it can change what the run reads for the next row, and the steps read a batch of rows ahead of it.
   */
  FUNCTION_THAT_MAY_WRITE,
  /**
   * A run of MATCH clauses after a CALL whose columns only the run knows (#15593): a {@code YIELD *}, or no YIELD, of a function or
   * of a procedure the engine does not know. A name of the pattern may be one of them.
   */
  UNKNOWN_COLUMNS_OF_A_CALL,
  /**
   * A run of MATCH clauses whose pattern names a path or a variable-length relationship an earlier clause bound (#15769), or a shortest
   * path with the name of anything else, or its relationship.
   */
  RELATIONSHIP_BOUND_BEFORE,
  /**
   * A run of MATCH clauses with a part of its pattern that holds no node of the input rows, bounded by a range or a
   * {@code STARTS WITH} whose value the input row gives, on a property an ordered index covers:
   * {@code UNWIND $rows AS lo MATCH (n:T) WHERE n.id > lo}. The steps read the range in the index for each input row (#15778). It
   * is the only route of a part that holds no node of the input rows: every other such part is joined onto them by the optimizer.
   */
  RANGE_FROM_THE_INPUT_ROW,
  /**
   * A run of MATCH clauses that calls {@code linenumber()} or {@code file()} (#15593). They answer for the row of the LOAD CSV and name no
   * variable of it, so a plan takes a filter with one for a filter that reads no row, and tests it where the row is not at hand.
   */
  LINE_OF_A_CSV
}
