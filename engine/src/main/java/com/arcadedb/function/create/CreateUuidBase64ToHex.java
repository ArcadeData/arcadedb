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
package com.arcadedb.function.create;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.CommandContext;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.UUID;

/**
 * create.uuidBase64ToHex(base64) - The hexadecimal form of a UUID given as Base64 (standard alphabet, padded or not), as APOC does; a null
 * or malformed value is refused.
 */
public class CreateUuidBase64ToHex extends AbstractCreateFunction {
  @Override
  protected String getSimpleName() {
    return "uuidBase64ToHex";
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
    return "Convert a UUID in Base64 form to hexadecimal";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      throw new InvalidArgumentException("create.uuidBase64ToHex() does not take a null value");
    final byte[] bytes;
    try {
      bytes = Base64.getDecoder().decode(args[0].toString());
    } catch (final IllegalArgumentException e) {
      throw new InvalidArgumentException("create.uuidBase64ToHex() does not take '" + InvalidArgumentException.quote(args[0]) + "': it is not Base64", e);
    }
    if (bytes.length != 16)
      throw new InvalidArgumentException("create.uuidBase64ToHex() does not take '" + InvalidArgumentException.quote(args[0]) + "': a UUID is 16 bytes");
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    return new UUID(buffer.getLong(), buffer.getLong()).toString();
  }
}
