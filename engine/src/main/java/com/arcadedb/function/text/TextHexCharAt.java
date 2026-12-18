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
 * text.hexCharAt: The hexadecimal value of the character at an index (issue #13802)
 */
public class TextHexCharAt extends AbstractTextFunction {
  private static final TextCharAt  CHAR_AT   = new TextCharAt();
  private static final TextHexValue HEX_VALUE = new TextHexValue();

  @Override
  protected String getSimpleName() {
    return "hexCharAt";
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
    return "The hexadecimal value of the character at an index";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    // a number is no text to take a character of: refused here, as text.charAt reads whatever it is given as text
    requireString(args[0]);
    final Object character = CHAR_AT.execute(args, context);
    return character == null ? null : HEX_VALUE.execute(new Object[] { character }, context);
  }
}
