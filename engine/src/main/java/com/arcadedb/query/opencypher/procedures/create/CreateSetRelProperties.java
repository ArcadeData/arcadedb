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
package com.arcadedb.query.opencypher.procedures.create;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: create.setRelProperties(relationships, keys, values) (issue #13995)
 */
public class CreateSetRelProperties extends AbstractCreateProcedure {
  public static final String NAME = "create.setRelProperties";

  public CreateSetRelProperties() {
    super(NAME, 3, 3, "Sets the properties of the given relationships from a list of keys and a list of values", "rel");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final List<String> keys = strings(args[1], "keys");
    final List<?> values = args[2] instanceof Collection<?> collection ? new ArrayList<>(collection) : args[2] == null ? List.of() : List.of(args[2]);
    if (keys.size() != values.size())
      throw new CommandSemanticException(NAME + "(): keys and values must have the same size, got " + keys.size() + " and " + values.size());
    final Map<String, Object> properties = new LinkedHashMap<>();
    for (int i = 0; i < keys.size(); i++)
      properties.put(keys.get(i), values.get(i));
    final List<Object> written = new ArrayList<>();
    for (final Document target : targets(args[0], database, true))
      written.add(write(target, properties, List.of(), inputRow));
    context.getStatistics().addPropertiesSet(properties.size() * written.size());
    return rows("rel", written);
  }
}
