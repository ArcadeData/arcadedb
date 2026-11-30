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

import java.util.List;

/**
 * coll.containsAll(list1, list2) - Whether the first list holds every value of the second, as
 * {@code apoc.coll.containsAll} does (issue #13803).  An empty first list holds nothing, not even
 * the values of an empty second list.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollContainsAll extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "containsAll";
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
    return "Whether the first list holds every value of the second";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list1 = asList(args[0]);
    final List<Object> list2 = asList(args[1]);
    if (list1 == null || list2 == null)
      return null;
    // An empty first list holds nothing
    if (list1.isEmpty())
      return false;

    for (final Object wanted : list2) {
      if (wanted == null)
        continue;
      final Object key = DistinctNumericKey.canonicalize(wanted);
      boolean found = false;
      for (final Object item : list1)
        if (key.equals(DistinctNumericKey.canonicalize(item))) {
          found = true;
          break;
        }
      if (!found)
        return false;
    }
    return true;
  }
}
