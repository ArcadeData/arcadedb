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
package com.arcadedb.function.text;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;

import java.util.List;
import java.util.StringJoiner;

/**
 * text.join(list, delimiter) - Join list elements into a string, as {@code apoc.text.join} does ({@code String.join}, issue #12104):
 * a null element is written as {@code null}, and a null delimiter answers null.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class TextJoin extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "join";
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
    return "Join list elements into a string with the specified delimiter, a null element written as null";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null || args[1] == null)
      return null;

    // A list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array, and is the same LIST to every list function (issue #11582)
    final List<Object> list = CypherFunctionHelper.asListOrNull(args[0]);
    if (list == null)
      throw new IllegalArgumentException("text.join() first argument must be a list");

    final String delimiter = requireString(args[1]);
    // Only strings are counted: any other element is refused below
    long length = (long) delimiter.length() * list.size();
    for (final Object item : list)
      if (item instanceof String text)
        length += text.length();
    ExpressionHeapLimit.checkText(context, getName() + "()", length);

    final StringJoiner joined = new StringJoiner(delimiter);
    // An element that is not a STRING is a type mismatch, as Neo4j refuses it (issue #13812); a null one is written as null
    for (final Object item : list)
      joined.add(String.valueOf(requireString(item)));
    return joined.toString();
  }
}
