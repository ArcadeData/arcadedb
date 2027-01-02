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
package com.arcadedb.function.map;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * map.fromPairs(pairs) - Create map from list of [key, value] pairs.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class MapFromPairs extends AbstractMapFunction {
  @Override
  protected String getSimpleName() {
    return "fromPairs";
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
    return "Create a map from a list of [key, value] pairs";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    // A list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array, and is the same LIST to every list function (issue #11582)
    final List<Object> pairs = CypherFunctionHelper.asListOrNull(args[0]);
    if (pairs == null) {
      throw new IllegalArgumentException("map.fromPairs() requires a list of pairs");
    }

    final Map<String, Object> result = new LinkedHashMap<>();

    // As in APOC, a pair holding only a key maps it to null
    for (final Object pair : pairs) {
      // A null pair, or one that is not a list, is refused as in APOC and not skipped (issue #14101)
      if (pair == null)
        throw new InvalidArgumentException(getName() + "(): the list cannot hold null");
      final List<Object> p = CypherFunctionHelper.asListOrNull(pair);
      if (p == null)
        throw CypherFunctionHelper.typeMismatch(getName(), "a LIST [key, value]", pair);
      if (!p.isEmpty() && p.get(0) != null)
        result.put(p.get(0).toString(), p.size() > 1 ? p.get(1) : null);
    }

    return result;
  }
}
