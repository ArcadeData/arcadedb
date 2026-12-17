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
package com.arcadedb.query.opencypher.procedures;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.procedure.Procedure;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.ast.Expression;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Interface for namespaced Cypher procedures (e.g., merge.relationship, algo.dijkstra).
 * <p>
 * Procedures differ from functions in that they:
 * <ul>
 *   <li>Can return multiple rows (via Stream)</li>
 *   <li>Support the YIELD clause for selecting output fields</li>
 *   <li>Can modify the database (create nodes, relationships, etc.)</li>
 *   <li>Can access the input row context for per-row execution</li>
 * </ul>
 * </p>
 * <p>
 * This interface extends {@link Procedure} making all Cypher procedures available
 * in the unified {@link com.arcadedb.function.procedure.ProcedureRegistry}.
 * </p>
 * <p>
 * Example Cypher usage:
 * <pre>
 * CALL merge.relationship(a, 'KNOWS', {}, {since: 2020}, b) YIELD rel
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 * @see Procedure
 * @see com.arcadedb.function.procedure.ProcedureRegistry
 */
public interface CypherProcedure extends Procedure {
  /**
   * Whether this procedure changes the schema, as a SQL DDL statement does (issue #11438: the {@code db.analyticalView.*}
   * write procedures). A statement that calls one is analyzed as DDL with the {@link com.arcadedb.query.OperationType#SCHEMA}
   * operation type, exactly as its SQL counterpart: an HA replica forwards it to the leader even inside a client transaction
   * (a replica cannot write the schema), and an operation-type gate asks for the schema permission. Implies
   * {@link #isWriteProcedure()}.
   */
  default boolean isSchemaProcedure() {
    return false;
  }

  /**
   * Adds to {@code operations} the kinds of operation one call of this write procedure can run, for the operation-type gates (see
   * {@link com.arcadedb.query.opencypher.ast.CypherStatement#collectWriteOperations}). Asked only for a call that is a write
   * ({@link #isWriteProcedure()} and {@link #isWriteProcedure(Object[])}) of a procedure that is not a schema one.
   * <p>
   * What a procedure does is not narrowed by default: every data write. A procedure that runs a statement taken from its own
   * arguments ({@code apoc.do.when}) overrides it to declare what that statement runs, whatever the kind.
   *
   * @param arguments  the arguments as written at the call site
   * @param operations the set the operation types are added to
   */
  default void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    operations.add(OperationType.CREATE);
    operations.add(OperationType.UPDATE);
    operations.add(OperationType.DELETE);
  }

  /**
   * {@link #optionalMapArg} whose refusal is a {@link CommandSemanticException}: an {@code OPTIONAL CALL} answers a null row for an {@link IllegalArgumentException},
   * which would hide a wrong argument behind a result that looks legitimately empty, and rethrows a {@link CommandSemanticException}.
   */
  default Map<String, Object> optionalMapArgOrRefuse(final Object[] args, final int index, final String paramName) {
    final Object value = argOrDefault(args, index, null);
    if (value != null && !(value instanceof Map))
      throw new CommandSemanticException(getName() + "(): " + paramName + " must be a map, got " + value.getClass().getSimpleName());
    return optionalMapArg(args, index, paramName);
  }
}
