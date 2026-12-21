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

    final int total = str.codePointCount(0, str.length());
    final int from = Math.min(total, Math.max(0, args.length > 2 ? asInt(args[2], 0, "from") : 0));
    final int to = args.length > 3 ? asInt(args[3], -1, "to") : -1;
    // positions are characters, not UTF-16 units, as in text.indexOf (issue #10378): both the UTF-16 offset and the character count of the
    // last match are carried on, so a match costs the distance from the previous one and not from the start of the text
    final int limit = to == -1 ? total : to;
    int searchFrom = str.offsetByCodePoints(0, from);
    int countedChars = 0;
    int countedPoints = 0;
    while (true) {
      final int found = str.indexOf(lookup, searchFrom);
      if (found < 0)
        return result;
      // a match never starts or ends inside a surrogate pair
      if (splitsSurrogatePair(str, found, found + lookup.length())) {
        searchFrom = found + 1;
        continue;
      }
      countedPoints += str.codePointCount(countedChars, found);
      countedChars = found;
      if (countedPoints >= limit)
        return result;
      result.add((long) countedPoints);
      if (found >= str.length())
        return result;
      searchFrom = found + Character.charCount(str.codePointAt(found));
    }
  }
}
