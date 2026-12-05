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
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.LabelWrites;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: create.setLabels(nodes, labels) (issue #13995)
 */
public class CreateSetLabels extends AbstractCreateProcedure {
  public static final String NAME = "create.setLabels";

  public CreateSetLabels() {
    super(NAME, 2, 2, "Makes the given labels the labels of the given nodes", "node");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final List<String> labels = strings(args[1], "labels");
    final List<Object> relabelled = new ArrayList<>();
    for (final Document target : targets(args[0], database, false))
      relabelled.add(LabelWrites.setLabels(context, (Vertex) target, labels, inputRow));
    return rows("node", relabelled);
  }
}
