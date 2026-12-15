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
package com.arcadedb.function.text;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;

/**
 * text.indexesOf: Every position a text is found at, in the text or between from and to (issue #13802)
 */
public class TextIndexesOf extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "indexesOf";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Every position a text is found at, in the text or between from and to";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String str = requireString(args[0]);
    if (str == null)
      return null;
    final List<Object> result = new ArrayList<>();
    final String lookup = requireString(args[1]);
    if (lookup == null)
      return result;

    final int from = Math.max(0, args.length > 2 ? asInt(args[2], 0, "from") : 0);
    final int to = args.length > 3 ? asInt(args[3], -1, "to") : -1;
    // positions are characters, not UTF-16 units, as in text.indexOf (issue #10378)
    final int limit = to == -1 ? str.codePointCount(0, str.length()) : to;
    int previous = from - 1;
    while (true) {
      final int found = CypherFunctionHelper.indexOfCodePoints(str, lookup, previous + 1);
      // a position that does not move on (an empty lookup at the end) ends the walk
      if (found == -1 || found >= limit || found <= previous)
        return result;
      result.add((long) found);
      previous = found;
    }
  }
}
