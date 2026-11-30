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

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * map.mget (issue #14015)
 */
public class MapMget extends AbstractMapFunction {
  @Override
  protected String getSimpleName() {
    return "mget";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "The values of a list of keys, with defaults by position";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final Map<String, Object> map = asMap(args[0]);
    final List<Object> keys = CypherFunctionHelper.asListOrNull(args[1]);
    if (map == null || keys == null)
      return null;
    final List<Object> defaults = args.length > 2 ? CypherFunctionHelper.asListOrNull(args[2]) : null;
    final boolean fail = args.length > 3 ? requireBoolean(args[3]) : true;
    final List<Object> result = new ArrayList<>(keys.size());
    for (int i = 0; i < keys.size(); i++) {
      if (keys.get(i) == null)
        throw new IllegalArgumentException(getName() + "() a key cannot be null");
      result.add(get(map, String.valueOf(keys.get(i)), defaults != null && i < defaults.size() ? defaults.get(i) : null, fail));
    }
    return result;
  }
}
