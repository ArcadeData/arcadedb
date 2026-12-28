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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;

import java.util.List;

/**
 * The record a value read from the input row names as the id of a node, {@code WHERE id(n) = row.rid} or
 * {@code elementId(n) = rid} (issue #3864): shared by the per-row lookup of {@code MatchNodeStep} and the optimizer's
 * {@link com.arcadedb.query.opencypher.executor.operators.IdNestedLoopJoin} (#15778), so that both answer one value alike.
 */
public final class RowIdLookup {
  private RowIdLookup() {
  }

  /**
   * The record {@code id} names when its type carries the labels of the pattern, or null: a record of the database, a number
   * {@code id()} answered, or a text spelling a record id ({@code elementId()}, {@code '#3:0'}). A lookup by id reaches a record of
   * ANY type, so the type is read from the bucket of the id and a record of another type is not loaded (issue #13156). Null too for
   * a null value, a text that spells no record id, and an id with no record behind it.
   *
   * @param labels           the labels written on the pattern, none for a node without a label
   * @param labelDisjunction whether the labels were written as alternatives ({@code A|B})
   */
  public static Identifiable vertexOf(final Object id, final List<String> labels, final boolean labelDisjunction,
      final Database database) {
    if (id == null)
      return null;
    final String text;
    if (id instanceof Identifiable identifiable)
      text = identifiable.getIdentity().toString();
    else if (id instanceof Number number && !IdFunction.isRecordId(database, number.longValue()))
      return null;
    else if (id instanceof Number number)
      text = IdFunction.decodeLongToRidString(number.longValue());
    else
      text = id.toString();
    try {
      final RID rid = database.newRID(text);
      if (!Labels.matches(DatabaseLinks.typeOf(database, rid, labels), labels, labelDisjunction))
        return null;
      return database.lookupByRID(rid, true);
    } catch (final DatabaseLinkException e) {
      // The linked database cannot be read: whether the node exists is not known
      throw e;
    } catch (final Exception e) {
      // Not a record id, or no record at that address: no node has that id
      return null;
    }
  }

  /** Whether {@code expression} is {@code id(variable)} or {@code elementId(variable)}. */
  public static boolean isIdOf(final Expression expression, final String variable) {
    if (!(expression instanceof FunctionCallExpression function) || function.getArguments().size() != 1)
      return false;
    final String name = function.getFunctionName();
    if (!"id".equalsIgnoreCase(name) && !"elementid".equalsIgnoreCase(name))
      return false;
    return function.getArguments().getFirst() instanceof VariableExpression argument && variable.equals(argument.getVariableName());
  }
}
