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

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.exceptions.DatabaseException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #13686 over the wire: the Java driver raises Neo4j's {@code Neo.DatabaseError.*} codes as {@link DatabaseException}, the class
 * langchain-neo4j's {@code Neo4jVector} catches around its {@code DROP INDEX} of an index that may not exist yet.
 */
public class Issue13686BoltDropMissingIndexIT extends BaseBoltServerTest {

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void dropOfAMissingIndexIsADatabaseException() {
    try (final Driver driver = GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build()); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final DatabaseException index = catchThrowableOfType(DatabaseException.class, () -> session.run("DROP INDEX vector").consume());
      assertThat(index).isNotNull();
      assertThat(index.code()).isEqualTo("Neo.DatabaseError.Schema.IndexDropFailed");
      assertThat(index.getMessage()).isEqualTo("Unable to drop index called `vector`. There is no such index.");

      final DatabaseException constraint = catchThrowableOfType(DatabaseException.class, () -> session.run("DROP CONSTRAINT nothing").consume());
      assertThat(constraint).isNotNull();
      assertThat(constraint.code()).isEqualTo("Neo.DatabaseError.Schema.ConstraintDropFailed");
      assertThat(constraint.getMessage()).isEqualTo("Unable to drop constraint `nothing`: No such constraint nothing.");

      // IF EXISTS stays a no-op, and an index that exists is dropped
      session.run("DROP INDEX vector IF EXISTS").consume();
      session.run("CREATE INDEX vector FOR (n:A) ON (n.p)").consume();
      session.run("DROP INDEX vector").consume();
      assertThat(catchThrowableOfType(DatabaseException.class, () -> session.run("DROP INDEX vector").consume())).isNotNull();
    }
  }
}
