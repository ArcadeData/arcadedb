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
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: create.setRelProperty(relationships, key, value) (issue #13995)
 */
public class CreateSetRelProperty extends AbstractCreateProcedure {
  public static final String NAME = "create.setRelProperty";

  public CreateSetRelProperty() {
    super(NAME, 3, 3, "Sets one property on the given relationships", "rel");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final String key = string(args[1], "key");
    final List<Object> written = new ArrayList<>();
    for (final Document target : targets(args[0], database, true))
      written.add(write(target, java.util.Collections.singletonMap(key, args[2]), List.of(), inputRow));
    context.getStatistics().addPropertiesSet(written.size());
    return rows("rel", written);
  }
}
