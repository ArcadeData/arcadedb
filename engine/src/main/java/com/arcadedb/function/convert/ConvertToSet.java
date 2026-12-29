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
package com.arcadedb.function.convert;

import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * convert.toSet(list) - Convert list to set (remove duplicates).
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class ConvertToSet extends AbstractConvertFunction {
  @Override
  protected String getSimpleName() {
    return "toSet";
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
    return "Convert a list to a set (removes duplicates, preserves order)";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      return null;

    // A list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array, and is the same LIST to every list function (issue #11582)
    final List<Object> source = CypherFunctionHelper.asListOrNull(args[0]);
    // Any other single value (a scalar, a map, a node) is the one-element list, as APOC and convert.toList() read it (issue #13988)
    if (source == null)
      return List.of(args[0]);

    // Values equal under Cypher's '=' (1 and 1.0) are one member, the first one met is kept (same as coll.toSet, issue #8933)
    final Set<Object> seen = new HashSet<>();
    final List<Object> result = new ArrayList<>(source.size());
    for (final Object element : source)
      if (seen.add(DistinctNumericKey.canonicalize(element)))
        result.add(element);
    return result;
  }
}
