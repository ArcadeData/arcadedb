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
 * coll.disjunction - the distinct values held by one list and not the other, the first list's before the second's (APOC orders them by hash); the other list when one is null (issue #13803)
 */
public class CollDisjunction extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "disjunction";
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
    return "The distinct values only one of the two lists holds";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> first = asList(args[0]);
    final List<Object> second = asList(args[1]);
    if (first == null)
      return second;
    if (second == null)
      return first;
    final Set<Object> firstKeys = keysOf(first);
    final Set<Object> secondKeys = keysOf(second);
    final List<Object> result = new ArrayList<>();
    final Set<Object> seen = new HashSet<>();
    for (final Object item : first) {
      final Object key = DistinctNumericKey.canonicalize(item);
      if (!secondKeys.contains(key) && seen.add(key))
        result.add(item);
    }
    for (final Object item : second) {
      final Object key = DistinctNumericKey.canonicalize(item);
      if (!firstKeys.contains(key) && seen.add(key))
        result.add(item);
    }
    return result;
  }
}
