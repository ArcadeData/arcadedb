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
package com.arcadedb.function.meta;

import com.arcadedb.database.Document;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * meta.cypher.types(map | node | relationship) - the Cypher type name of each property, as APOC's {@code apoc.meta.cypher.types}
 * spells it (issue #13718): {@code {name: 'STRING', age: 'INTEGER', tags: 'LIST OF STRING'}}. Anything else, null included,
 * has no properties: the empty map.
 */
public class MetaCypherTypes implements StatelessFunction {
  @Override
  public String getName() {
    return "meta.cypher.types";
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
    return "Returns the Cypher type name of each property of a map, node or relationship";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final Map<String, Object> types = new LinkedHashMap<>();
    if (args[0] instanceof Document document) {
      for (final String name : document.getPropertyNames())
        types.put(name, MetaCypherTypeNames.of(document.get(name)));
    } else if (args[0] instanceof Map<?, ?> map) {
      for (final Map.Entry<?, ?> entry : map.entrySet())
        types.put(String.valueOf(entry.getKey()), entry.getValue() == null ? "NULL" : MetaCypherTypeNames.of(entry.getValue()));
    }
    return types;
  }
}
