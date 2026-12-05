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
package com.arcadedb.function.meta;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * meta.cypher.type(value) - the Cypher type name of a value, as APOC's {@code apoc.meta.cypher.type} spells it (issue #13718):
 * {@code INTEGER}, {@code STRING}, {@code DATE_TIME}, {@code LIST OF INTEGER}, ... and {@code NULL} for null.
 */
public class MetaCypherType implements StatelessFunction {
  @Override
  public String getName() {
    return "meta.cypher.type";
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
    return "Returns the Cypher type name of a value (INTEGER, STRING, DATE_TIME, LIST OF INTEGER, ...)";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    return MetaCypherTypeNames.of(args[0]);
  }
}
