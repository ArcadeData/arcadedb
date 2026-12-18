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
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.partition - the list split into consecutive lists of the given size, the last one possibly shorter; a size of 0 is an error for a non-empty list, a negative size gives no list (issue #13803)
 */
public class CollPartition extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "partition";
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
    return "Splits a list into lists of the given size";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    final long size = requireLong(args[1], "size");
    final List<Object> result = new ArrayList<>();
    if (list == null || list.isEmpty())
      return result;
    if (size == 0)
      throw new CommandSemanticException(getName() + "(): the size cannot be 0");
    if (size < 0)
      return result;
    for (long from = 0; from < list.size(); from += size)
      result.add(new ArrayList<>(list.subList((int) from, (int) Math.min(from + size, list.size()))));
    return result;
  }
}
