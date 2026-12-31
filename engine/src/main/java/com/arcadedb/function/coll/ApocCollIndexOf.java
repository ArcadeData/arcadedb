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

/**
 * apoc.coll.indexOf(list, value), as APOC answers it (issues #13814, #12106): a null list or a null value is a value that is not in
 * the list, so the answer is -1, never null. ArcadeDB's own {@code coll.indexOf} answers null for them (issue #3445) and keeps it.
 */
public class ApocCollIndexOf extends CollIndexOf {
  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null || args[1] == null)
      return -1L;
    return super.execute(args, context);
  }
}
