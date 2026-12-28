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
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * coll.randomItems: Random values of a list, optionally the same value more than once (issue #13803)
 */
public class CollRandomItems extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "randomItems";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Random values of a list, optionally the same value more than once";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    final long count = requireLong(args[1], "itemCount");
    final boolean repick;
    if (args.length < 3 || args[2] == null)
      repick = false;
    else if (args[2] instanceof Boolean flag)
      repick = flag;
    else
      throw CypherFunctionHelper.typeMismatch(getName(), "a BOOLEAN", args[2]);

    if (list == null || list.isEmpty() || count <= 0)
      return new ArrayList<>();

    final Random random = ThreadLocalRandom.current();
    if (!repick && count >= list.size()) {
      final List<Object> all = new ArrayList<>(list);
      Collections.shuffle(all, random);
      return all;
    }

    // a count is a few characters of query text and must not become a heap-sized list
    final long maxAllowed = RangeFunction.maxRangeSize(context);
    if (count > Integer.MAX_VALUE - 8 || maxAllowed >= 0 && count > maxAllowed)
      throw new CommandSemanticException(getName() + "(): " + count + " items is more than the " + maxAllowed
          + " allowed by the setting `arcadedb.queryMaxRangeSize`");

    final int wanted = Math.toIntExact(count);
    final List<Object> picked = new ArrayList<>(wanted);
    if (repick) {
      for (int i = 0; i < wanted; i++)
        picked.add(list.get(random.nextInt(list.size())));
      return picked;
    }
    // fewer than the list holds, each value once: the first `wanted` places of a partial shuffle
    final List<Object> pool = new ArrayList<>(list);
    for (int i = 0; i < wanted; i++) {
      Collections.swap(pool, i, i + random.nextInt(pool.size() - i));
      picked.add(pool.get(i));
    }
    return picked;
  }
}
