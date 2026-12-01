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
 * create.uuidHexToBase64(uuid) - The Base64 text (standard alphabet, no padding) of a UUID given in its hexadecimal form, as APOC does; a null or
 * malformed UUID is refused.
 */
public class CreateUuidHexToBase64 extends AbstractCreateFunction {
  @Override
  protected String getSimpleName() {
    return "uuidHexToBase64";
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
    return "Convert a UUID in hexadecimal form to Base64";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      throw new InvalidArgumentException("create.uuidHexToBase64() does not take a null UUID");
    final UUID uuid;
    try {
      uuid = UUID.fromString(args[0].toString());
    } catch (final IllegalArgumentException e) {
      throw new InvalidArgumentException("create.uuidHexToBase64() does not take '" + InvalidArgumentException.quote(args[0]) + "': it is not a UUID", e);
    }
    final ByteBuffer buffer = ByteBuffer.allocate(16);
    buffer.putLong(uuid.getMostSignificantBits());
    buffer.putLong(uuid.getLeastSignificantBits());
    return Base64.getEncoder().withoutPadding().encodeToString(buffer.array());
  }
}
