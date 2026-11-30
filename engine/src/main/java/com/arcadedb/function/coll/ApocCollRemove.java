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
package com.arcadedb.function.coll;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.List;

/**
 * apoc.coll.remove(list, index, [count]), as APOC answers it (issues #13795, #12106): an index outside the list ({@code index < 0} or
 * {@code index >= size}) is ignored and the list is answered unchanged. ArcadeDB's own {@code coll.remove} refuses such an index and keeps
 * doing so (issue #6403).
 */
public class ApocCollRemove extends CollRemove {
  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list != null && args[1] != null) {
      final long index = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "index");
      if (index < 0 || index >= list.size())
        return list;
    }
    return super.execute(args, context);
  }
}
