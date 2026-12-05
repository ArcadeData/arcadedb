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

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * text.base64UrlEncode(text) - Encode the text in the URL-safe Base64 alphabet, as
 * {@code apoc.text.base64UrlEncode} does (issue #13802): the UTF-8 bytes of the text, with
 * {@code '-'} and {@code '_'} in place of {@code '+'} and {@code '/'}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TextBase64UrlEncode extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "base64UrlEncode";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "Encode the text in the URL-safe Base64 alphabet";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = asString(args[0]);
    if (text == null)
      return null;

    return Base64.getUrlEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
  }
}
