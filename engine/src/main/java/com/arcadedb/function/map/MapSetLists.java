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
 * map.setLists (issue #14015)
 */
public class MapSetLists extends AbstractMapFunction {
  @Override
  protected String getSimpleName() {
    return "setLists";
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
    return "The map with the keys of a list set to the values of another";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final Map<String, Object> result = copyOf(asMap(args[0]));
    final List<Object> keys = requireList(args[1], "keys");
    final List<Object> values = requireList(args[2], "values");
    if (keys.size() != values.size())
      throw new IllegalArgumentException(getName() + "() keys and values must have the same size, got " + keys.size() + " and " + values.size());
    for (int i = 0; i < keys.size(); i++)
      put(result, requireKey(keys.get(i)), values.get(i));
    return result;
  }
}
