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

import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * coll.removeAll - the list without any value of the second list, duplicates of the rest kept (issue #13803)
 */
public class CollRemoveAll extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "removeAll";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Removes every occurrence of the values of the second list";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;
    final List<Object> removed = asList(args[1]);
    if (removed == null)
      return list;
    final Set<Object> keys = keysOf(removed);
    final List<Object> result = new ArrayList<>(list.size());
    for (final Object item : list)
      if (!keys.contains(DistinctNumericKey.canonicalize(item)))
        result.add(item);
    return result;
  }
}
