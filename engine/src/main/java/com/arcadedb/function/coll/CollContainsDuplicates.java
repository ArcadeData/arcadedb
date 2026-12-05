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

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * coll.containsDuplicates(list) - Whether the list holds a value twice, as
 * {@code apoc.coll.containsDuplicates} does (issue #13803).  The values are compared the way
 * Cypher's {@code =} does, so {@code 1} and {@code 1.0} are the same value.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollContainsDuplicates extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "containsDuplicates";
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
    return "Whether the list holds a value twice";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;

    final Set<Object> seen = new HashSet<>();
    for (final Object item : list)
      if (!seen.add(DistinctNumericKey.canonicalize(item)))
        return true;
    return false;
  }
}
