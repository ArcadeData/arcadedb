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

import com.arcadedb.exception.CommandSemanticException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * coll.frequenciesAsMap - a map from the text of each distinct value to the number of times it appears; a null value is keyed NO_VALUE (issue #13803)
 */
public class CollFrequenciesAsMap extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "frequenciesAsMap";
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
    return "How many times each distinct value appears, as a map";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    final Map<String, Object> result = new LinkedHashMap<>();
    if (list == null || list.isEmpty())
      return result;
    for (final Object[] entry : frequencyOf(list).values()) {
      final String key = entry[0] == null ? "NO_VALUE" : String.valueOf(entry[0]);
      // Two distinct values can read as the same text (1 and '1'); APOC's Collectors.toMap fails there, overwriting would lose a count
      if (result.put(key, entry[1]) != null)
        throw new CommandSemanticException(getName() + "(): two distinct values are keyed by the same text: " + key);
    }
    return result;
  }
}
