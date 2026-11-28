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
package com.arcadedb.function.any;

import com.arcadedb.database.Document;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.Map;

/**
 * {@code any.property(thing, key)} (APOC's {@code apoc.any.property}): the property {@code key} of a node, a relationship or a
 * map, null when {@code thing} has none or is none of them. neo4j-graphrag reads the {@code type} and {@code count} of the
 * relationships {@code meta.graph} answers through it.
 */
public class AnyProperty implements StatelessFunction {
  @Override
  public String getName() {
    return "any.property";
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
    return "Returns the property of a node, relationship or map under a key, null when there is none";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null || args[1] == null)
      return null;
    final String key = args[1].toString();
    if (args[0] instanceof Document document)
      return document.has(key) ? document.get(key) : null;
    if (args[0] instanceof Result result)
      return result.getProperty(key);
    if (args[0] instanceof Map<?, ?> map)
      return map.get(key);
    return null;
  }
}
