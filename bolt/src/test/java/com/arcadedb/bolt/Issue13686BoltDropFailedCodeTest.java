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
package com.arcadedb.bolt;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SchemaObjectNotFoundException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13686: {@code DROP INDEX x} / {@code DROP CONSTRAINT x} of a name nothing holds reached a Bolt client as
 * {@code Neo.ClientError.Statement.SemanticError}. Neo4j 5.26.33 answers {@code Neo.DatabaseError.Schema.IndexDropFailed} /
 * {@code Neo.DatabaseError.Schema.ConstraintDropFailed} with {@code Unable to drop index called `vector`. There is no such index.}
 * and {@code Unable to drop constraint `nothing`: No such constraint nothing.}; langchain-neo4j's {@code Neo4jVector} catches
 * the {@code DatabaseError} that code becomes to tell "the index was not there" from any other failure.
 */
class Issue13686BoltDropFailedCodeTest {

  @Test
  void aMissingIndexIsIndexDropFailedWithNeo4jsText() {
    final Throwable error = new SchemaObjectNotFoundException(SchemaObjectNotFoundException.Kind.INDEX, "vector");
    final String code = BoltNetworkExecutor.classifyExecutionError(error, BoltErrorCodes.DATABASE_ERROR);
    assertThat(code).isEqualTo("Neo.DatabaseError.Schema.IndexDropFailed");
    assertThat(BoltNetworkExecutor.dropFailedText(code, "engine text", error))
        .isEqualTo("Unable to drop index called `vector`. There is no such index.");
  }

  @Test
  void aMissingConstraintIsConstraintDropFailedWithNeo4jsText() {
    final Throwable error = new SchemaObjectNotFoundException(SchemaObjectNotFoundException.Kind.CONSTRAINT, "nothing");
    final String code = BoltNetworkExecutor.classifyExecutionError(error, BoltErrorCodes.DATABASE_ERROR);
    assertThat(code).isEqualTo("Neo.DatabaseError.Schema.ConstraintDropFailed");
    assertThat(BoltNetworkExecutor.dropFailedText(code, "engine text", error))
        .isEqualTo("Unable to drop constraint `nothing`: No such constraint nothing.");
  }

  @Test
  void theCodeSurvivesTheWrapperTheQueryEngineAddsAndEveryOtherSchemaErrorKeepsItsOwn() {
    final String wrapped = BoltNetworkExecutor.classifyExecutionError(new CommandExecutionException("Error executing Cypher command",
        new SchemaObjectNotFoundException(SchemaObjectNotFoundException.Kind.INDEX, "vector")), BoltErrorCodes.DATABASE_ERROR);
    assertThat(wrapped).isEqualTo("Neo.DatabaseError.Schema.IndexDropFailed");
    assertThat(BoltNetworkExecutor.classifyExecutionError(new SchemaException("Type 'X' was not found"), BoltErrorCodes.DATABASE_ERROR))
        .isEqualTo(BoltErrorCodes.SEMANTIC_ERROR);
    // the text of any other code is left alone
    assertThat(BoltNetworkExecutor.dropFailedText(BoltErrorCodes.SEMANTIC_ERROR, "text", new SchemaException("x"))).isEqualTo("text");
  }
}
