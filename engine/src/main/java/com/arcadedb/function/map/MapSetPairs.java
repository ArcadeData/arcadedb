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
package com.arcadedb.function.map;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * map.setPairs (issue #14015)
 */
public class MapSetPairs extends AbstractMapFunction {
  @Override
  protected String getSimpleName() {
    return "setPairs";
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
    return "The map with the [key, value] pairs of a list set";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final Map<String, Object> result = copyOf(asMap(args[0]));
    for (final Object pair : requireList(args[1], "pairs")) {
      // converted once: a one-shot iterator would be drained by a second conversion
      final List<Object> entry = pair == null ? null : CypherFunctionHelper.asListOrNull(pair);
      if (entry == null)
        throw new IllegalArgumentException(getName() + "() every pair must be a list [key, value]");
      // an empty pair is skipped, as in APOC
      if (entry.isEmpty())
        continue;
      put(result, entry.get(0), entry.size() > 1 ? entry.get(1) : null);
    }
    return result;
  }
}
