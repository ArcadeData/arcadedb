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
 * coll.contains(list, value) - Whether the list holds the value, as {@code apoc.coll.contains}
 * does (issue #13803): the value is compared the way Cypher's {@code =} does, so {@code 1} is
 * in a list that holds {@code 1.0}.  A null value is never found.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollContains extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "contains";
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
    return "Whether the list holds the value";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;
    // A null value is never in the list, as in APOC
    if (args[1] == null)
      return false;

    final Object wanted = DistinctNumericKey.canonicalize(args[1]);
    for (final Object item : list)
      if (wanted.equals(DistinctNumericKey.canonicalize(item)))
        return true;
    return false;
  }
}
