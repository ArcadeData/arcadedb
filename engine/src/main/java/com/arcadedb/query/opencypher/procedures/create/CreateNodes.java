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
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: create.nodes(labels, props) (issue #13995)
 */
public class CreateNodes extends AbstractCreateProcedure {
  public static final String NAME = "create.nodes";

  public CreateNodes() {
    super(NAME, 2, 2, "Creates a node with the given labels for each map of properties", "node");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final List<String> labels = strings(args[0], "labels");
    Labels.requireUsableLabelNames(labels, "a label of " + NAME);
    final List<Object> nodes = new ArrayList<>();
    if (args[1] instanceof Collection<?> collection) {
      for (final Object properties : collection) {
        final Object node = createNode(database, labels, map(properties, "props"), context);
        if (node != null)
          nodes.add(node);
      }
    } else if (args[1] != null)
      throw new CommandSemanticException(NAME + "(): props must be a list of maps, got " + args[1].getClass().getSimpleName());
    return rows("node", nodes);
  }
}
