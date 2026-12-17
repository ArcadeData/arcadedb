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

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.pairWithOffset - each value paired with the value offset positions after it (null outside the list); the offset cannot be 0 for a non-empty list (issue #13803)
 */
public class CollPairWithOffset extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "pairWithOffset";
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
    return "Pairs every value with the one the offset away";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;
    final long offset = requireLong(args[1], "offset");
    if (offset == 0 && !list.isEmpty())
      throw new CommandSemanticException(getName() + "(): the offset cannot be 0");
    final List<Object> result = new ArrayList<>(list.size());
    for (int i = 0; i < list.size(); i++) {
      final long other = i + offset;
      final List<Object> pair = new ArrayList<>(2);
      pair.add(list.get(i));
      pair.add(other >= 0 && other < list.size() ? list.get((int) other) : null);
      result.add(pair);
    }
    return result;
  }
}
