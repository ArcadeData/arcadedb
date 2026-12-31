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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.coll;

import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.insertAll - a copy of the list with the values inserted at the index; the list as it is for an index outside it or no values (issue #13803)
 */
public class CollInsertAll extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "insertAll";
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
    return "Inserts the values of a list at an index";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    final long index = requireLong(args[1], "index");
    final List<Object> values = asList(args[2]);
    if (list == null || index < 0 || values == null || values.isEmpty() || index > list.size())
      return list;
    ExpressionHeapLimit.checkElements(context, getName() + "()", (long) list.size() + values.size());
    final List<Object> result = new ArrayList<>(list);
    result.addAll((int) index, values);
    return result;
  }
}
