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
 * text.base64UrlDecode(text) - Decode the URL-safe Base64 text, as
 * {@code apoc.text.base64UrlDecode} does (issue #13802): the bytes of the text read back as
 * UTF-8, with {@code '-'} and {@code '_'} read as {@code '+'} and {@code '/'}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TextBase64UrlDecode extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "base64UrlDecode";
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
    return "Decode the URL-safe Base64 text";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = asString(args[0]);
    if (text == null)
      return null;

    return new String(Base64.getUrlDecoder().decode(text), StandardCharsets.UTF_8);
  }
}
