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

/**
 * text.compareCleaned: Whether two texts are equal once cleaned (issue #13802)
 */
public class TextCompareCleaned extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "compareCleaned";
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
    return "Whether two texts are equal once cleaned";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String first = requireString(args[0]);
    final String second = requireString(args[1]);
    // As APOC: a null text is no text to compare
    if (first == null || second == null)
      return false;
    return TextClean.cleaned(first).equals(TextClean.cleaned(second));
  }
}
