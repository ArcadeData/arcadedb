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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.fill - a list holding the item count times; a negative count is an error (issue #13803)
 */
public class CollFill extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "fill";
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
    return "A list of count copies of the item";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] != null && !(args[0] instanceof String))
      throw new CommandSemanticException(getName() + "(): the item must be a STRING or null, got " + args[0].getClass().getSimpleName());
    final long count = requireLong(args[1], "count");
    if (count < 0)
      throw new CommandSemanticException(getName() + "(): the count cannot be negative: " + count);
    if (count > Integer.MAX_VALUE)
      throw new CommandSemanticException(getName() + "(): the count is too large: " + count);
    // The cap range() has: a count the query could not otherwise materialise is refused before the list is allocated
    final long maxAllowed = RangeFunction.maxRangeSize(context);
    if (maxAllowed >= 0 && count > maxAllowed)
      throw new CommandSemanticException(getName() + "(): the count " + count + " exceeds the maximum of " + maxAllowed + " allowed by the setting `"
          + GlobalConfiguration.QUERY_MAX_RANGE_SIZE.getKey() + "`: use a smaller count or raise the limit (a negative value disables it)");
    final List<Object> result = new ArrayList<>((int) count);
    for (long i = 0; i < count; i++)
      result.add(args[0]);
    return result;
  }
}
