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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.List;
import java.util.stream.Stream;

/**
 * Neo4j-compatible procedure: {@code dbms.info()}
 * <p>
 * One row about the server: {@code id} ({@code arcadedb-<server name>}), {@code name} (the server name) and {@code creationDate}
 * (empty, ArcadeDB does not record when a server was created). Neo4j answers it with the identity of its {@code system}
 * database, which ArcadeDB does not have; the server is the closest thing. A registry procedure so it answers wherever a
 * {@code CALL} is allowed and over every protocol (issue #13719).
 * </p>
 */
public class DbmsInfo implements CypherProcedure {
  public static final String NAME = "dbms.info";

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
    return "Provides information regarding the DBMS (Neo4j-compatible: the server)";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("id", "name", "creationDate");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final String serverName = context.getDatabase().getConfiguration().getValueAsString(GlobalConfiguration.SERVER_NAME);
    final ResultInternal result = new ResultInternal();
    result.setProperty("id", "arcadedb-" + serverName);
    result.setProperty("name", serverName);
    result.setProperty("creationDate", "");
    return Stream.of(result);
  }
}
