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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * coll.duplicatesWithCount(list) - The values the list holds more than once, each with the number
 * of times it is held, as {@code apoc.coll.duplicatesWithCount} does (issue #13803): a list of
 * maps with an {@code item} and a {@code count}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollDuplicatesWithCount extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "duplicatesWithCount";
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
    return "The values the list holds more than once, each with the number of times";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;

    final Map<Object, Object[]> counts = new LinkedHashMap<>();
    for (final Object item : list) {
      final Object key = DistinctNumericKey.canonicalize(item);
      final Object[] entry = counts.get(key);
      if (entry == null)
        counts.put(key, new Object[] { item, 1L });
      else
        entry[1] = ((Long) entry[1]) + 1L;
    }

    final List<Object> result = new ArrayList<>();
    for (final Object[] entry : counts.values())
      if ((Long) entry[1] > 1L) {
        final Map<String, Object> item = new LinkedHashMap<>();
        item.put("item", entry[0]);
        item.put("count", entry[1]);
        result.add(item);
      }
    return result;
  }
}
