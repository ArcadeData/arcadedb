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
package com.arcadedb.function.coll;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.insert(list, index, value) - Returns a new list with value inserted at the given index.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollInsert extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "insert";
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Returns a new list with value inserted at the given index";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;
    if (args[1] == null)
      return null;
    // Issue #10850: a whole number or a type error - intValue() read 1.9 as 1 and 4294967297 as 1
    final long index = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "index");
    if (index < 0 || index > list.size())
      return indexOutOfRange(list, index);
    ExpressionHeapLimit.checkElements(context, getName() + "()", list.size() + 1L);
    final List<Object> result = new ArrayList<>(list);
    result.add((int) index, args[2]);
    return result;
  }

  /**
   * The answer for an index outside the list ({@code index < 0} or {@code index > size}): coll.insert refuses it (issue #6403),
   * apoc.coll.insert answers the list unchanged ({@link ApocCollInsert}, issue #13795).
   */
  protected Object indexOutOfRange(final List<Object> list, final long index) {
    if (index < 0)
      throw new CommandSemanticException(getName() + "() does not support negative index: " + index);
    throw new CommandSemanticException(getName() + "() index " + index + " is out of range for list of size " + list.size());
  }
}
