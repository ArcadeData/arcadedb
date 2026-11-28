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
package com.arcadedb.query.opencypher.procedures.db;

import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.List;
import java.util.stream.Stream;

/**
 * Neo4j-compatible procedure: {@code db.ping()}
 * <p>
 * The availability probe Neo4j drivers and health checks send: one row, {@code success = true}, when the database the statement
 * runs on is reachable. A registry procedure so it answers wherever a {@code CALL} is allowed and over every protocol, not only
 * as a standalone statement on a Bolt connection (issue #13719).
 * </p>
 */
public class DbPing implements CypherProcedure {
  public static final String NAME = "db.ping";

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
    return "Checks that the database is available (Neo4j-compatible)";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("success");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final ResultInternal result = new ResultInternal();
    result.setProperty("success", true);
    return Stream.of(result);
  }
}
