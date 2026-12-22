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
package com.arcadedb.query.opencypher.paths;

/** Why shadow mode did not compare a statement that writes (#15799): it could change the test it rides on, or could not tell the answer. */
enum WriteSkip {
  /** The transaction of the test already holds changes: a transaction of the comparison would not read them. */
  OPEN_TRANSACTION_WITH_CHANGES,
  /** A listener or a trigger hears each write at once, and may act on it outside the transaction. */
  LISTENER_OR_TRIGGER,
  /** A procedure may commit, or do anything a rollback does not take back. */
  PROCEDURE_CALL,
  /** The statement commits batches of its own. */
  IN_TRANSACTIONS,
  /** A record object of the test, handed over as a parameter, would be written to. */
  RECORD_IN_A_PARAMETER,
  /** The statement needs a type the schema does not have: no rollback takes a type back. */
  CREATES_A_TYPE,
  /** The graph is larger than the comparison can afford, before the statement or after it on both paths. */
  GRAPH_TOO_LARGE,
  /**
   * The graph was another one after the comparison than before it. Another thread of the test writes to the database, or a path left
   * something behind: the comparison cannot tell which, so the finding holds what changed and what the paths compared as. Or a record
   * changed while the graph was being read: there is no graph to compare then, and the finding holds only the message of the
   * {@code ConcurrentModificationException}.
   */
  GRAPH_CHANGED_MEANWHILE,
  /** Too many created nodes of the same content are linked to each other to compare the graphs. */
  TIED_NODES,
  /** A row holds one of several created records the graph does not tell apart. */
  ROW_HOLDS_ONE_OF_EQUAL_RECORDS
}
