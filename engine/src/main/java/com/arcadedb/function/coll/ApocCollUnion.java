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

import com.arcadedb.query.sql.executor.CommandContext;

/**
 * apoc.coll.union(list1, list2), as APOC answers it (issue #14101): with a null list the answer is the other one as it is,
 * duplicates included, so it is null when both are. ArcadeDB's own {@code coll.union} reads a null list as an empty one and keeps
 * doing so.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class ApocCollUnion extends CollUnion {
  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return asList(args[1]);
    if (args[1] == null)
      return asList(args[0]);
    return super.execute(args, context);
  }
}
