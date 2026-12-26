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

import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * coll.frequencies - a list of {item, count} maps, one per distinct value in order of first appearance (issue #13803)
 */
public class CollFrequencies extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "frequencies";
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
    return "How many times each distinct value appears";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    final List<Object> result = new ArrayList<>();
    if (list == null || list.isEmpty())
      return result;
    for (final Map.Entry<Object, Object[]> entry : frequencyOf(list).entrySet()) {
      final Map<String, Object> row = new LinkedHashMap<>(2);
      row.put("item", entry.getValue()[0]);
      row.put("count", entry.getValue()[1]);
      result.add(row);
    }
    return result;
  }
}
