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
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.List;
import java.util.stream.Stream;

/**
 * Neo4j-compatible procedure: {@code dbms.components()}
 * <p>
 * Returns the one component Neo4j clients read the server version from - {@code Neo4j Kernel}, in the community edition and at
 * the Neo4j version ArcadeDB's Bolt endpoint advertises ({@link #NEO4J_COMPATIBLE_VERSION}) - under the fields {@code name},
 * {@code versions} and {@code edition}. Spring Data Neo4j, neo4j-graphrag, Neo4j-OGM and neo4j-migrations call it to pick the
 * Cypher dialect, so it answers wherever a {@code CALL} is allowed and over every protocol, not only as a standalone statement
 * on a Bolt connection (issue #13719).
 * </p>
 */
public class DbmsComponents implements CypherProcedure {
  public static final String NAME                      = "dbms.components";
  /** The Neo4j release ArcadeDB's Bolt endpoint presents itself as; also the {@code server} of the Bolt HELLO answer. */
  public static final String NEO4J_COMPATIBLE_VERSION = "5.26.0";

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
    return "List DBMS components and their versions (Neo4j-compatible: the Neo4j release ArcadeDB is compatible with)";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("name", "versions", "edition");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final ResultInternal result = new ResultInternal();
    result.setProperty("name", "Neo4j Kernel");
    result.setProperty("versions", List.of(NEO4J_COMPATIBLE_VERSION));
    result.setProperty("edition", "community");
    return Stream.of(result);
  }
}
