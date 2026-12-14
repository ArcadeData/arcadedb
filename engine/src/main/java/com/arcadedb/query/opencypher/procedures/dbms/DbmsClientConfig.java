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
package com.arcadedb.query.opencypher.procedures.dbms;

import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.List;
import java.util.stream.Stream;

/**
 * Neo4j-compatible procedure: {@code dbms.clientConfig()}
 * <p>
 * The settings Neo4j Browser reads from the server (its own {@code browser.*} and {@code client.*} keys), under the fields
 * {@code name}, {@code description}, {@code value}, {@code dynamic}, {@code defaultValue}, {@code startupValue},
 * {@code explicitlySet} and {@code validValues}. ArcadeDB has no such settings, so it declares the fields and answers no row,
 * which is what it already answered as a standalone statement over Bolt; as a registry procedure it now does so wherever a
 * {@code CALL} is allowed (issue #13719).
 * </p>
 */
public class DbmsClientConfig implements CypherProcedure {
  public static final String NAME = "dbms.clientConfig";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 0;
  }

  @Override
  public int getMaxArgs() {
    return 0;
  }

  @Override
  public String getDescription() {
    return "Returns the configuration settings that are visible to clients (Neo4j-compatible: ArcadeDB has none)";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("name", "description", "value", "dynamic", "defaultValue", "startupValue", "explicitlySet", "validValues");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    return Stream.empty();
  }
}
