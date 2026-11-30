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

import java.util.ArrayList;
import java.util.List;

/**
 * coll.runningTotal - the running totals of the list, a total that is a whole number as an integer and any other as a float; null for a null or empty list (issue #13803)
 */
public class CollRunningTotal extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "runningTotal";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "The running totals of a list of numbers";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null || list.isEmpty())
      return null;
    double sum = 0.0;
    final List<Object> result = new ArrayList<>(list.size());
    for (final Number number : numbers(list)) {
      sum += number.doubleValue();
      result.add(sum == (long) sum ? (Object) (long) sum : (Object) sum);
    }
    return result;
  }

  /** The numbers of a list; a null element is refused, as APOC does. */
  private List<Number> numbers(final List<Object> list) {
    final List<Number> numbers = new ArrayList<>(list.size());
    for (final Object item : list) {
      if (item == null)
        throw new CommandSemanticException(getName() + "(): the list cannot hold null");
      numbers.add(CypherFunctionHelper.requireNumberArgument(item, getName()));
    }
    return numbers;
  }
}
