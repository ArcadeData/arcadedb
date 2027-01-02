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

import java.util.List;

/**
 * apoc.coll.sum(list), as APOC answers it (issues #13797, #12106): the sum of an empty list is null, as {@code apoc.coll.avg},
 * {@code apoc.coll.max} and {@code apoc.coll.min} answer it, and a null element is refused (issue #14101). ArcadeDB's own
 * {@code coll.sum} answers 0.0 for an empty list, skips a null element and keeps doing so.
 */
public class ApocCollSum extends CollSum {
  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list != null && list.isEmpty())
      return null;
    return super.execute(args, context);
  }

  @Override
  protected Number numberOf(final Object item) {
    return requireNumber(item);
  }
}
