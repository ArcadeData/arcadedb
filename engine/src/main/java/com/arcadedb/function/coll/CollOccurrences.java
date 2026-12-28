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

import java.util.List;

/**
 * coll.occurrences(list, item) - How many times the list holds the item, as
 * {@code apoc.coll.occurrences} does (issue #13803).  The item is compared the way Cypher's
 * {@code =} does, so {@code 1} is found in a list that holds {@code 1.0}.  A null item is never
 * counted.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollOccurrences extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "occurrences";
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
    return "How many times the list holds the item";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    // As APOC: a null list holds nothing
    if (list == null)
      return 0L;
    // A null item is never counted, as in APOC
    if (args[1] == null)
      return 0L;

    final Object wanted = DistinctNumericKey.canonicalize(args[1]);
    long count = 0;
    for (final Object item : list)
      if (wanted.equals(DistinctNumericKey.canonicalize(item)))
        count++;
    return count;
  }
}
