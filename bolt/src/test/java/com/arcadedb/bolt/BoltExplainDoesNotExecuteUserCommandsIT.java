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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13927: an EXPLAIN of a user or schema command answers a plan and executes nothing, as in Neo4j: {@code EXPLAIN CREATE USER bob} created bob,
 * {@code EXPLAIN DROP USER alice} dropped alice and {@code EXPLAIN CREATE INDEX} created the index.
 */
public class BoltExplainDoesNotExecuteUserCommandsIT extends BaseBoltServerTest {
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
  void anExplainOfAUserOrSchemaCommandAnswersAPlanAndChangesNothing() {
    try (final Driver driver = GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build()); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      session.run("CREATE USER alice SET PASSWORD 'alice-pw-1234' CHANGE NOT REQUIRED").consume();
      try {
        session.run("CREATE INDEX keep_ix FOR (n:Keep) ON (n.a)").consume();

        for (final String statement : new String[] { "EXPLAIN CREATE USER bob SET PASSWORD 'bob-pw-12345' CHANGE NOT REQUIRED", "EXPLAIN DROP USER alice",
            "EXPLAIN CREATE OR REPLACE USER alice SET PASSWORD 'other-pw-1234' CHANGE NOT REQUIRED", "EXPLAIN CREATE INDEX new_ix FOR (n:Fresh) ON (n.a)",
            "EXPLAIN DROP INDEX keep_ix" })
          assertThat(session.run(statement).consume().hasPlan()).as(statement).isTrue();

        assertThat(names(session, "SHOW USERS YIELD user RETURN user AS n")).contains("alice").doesNotContain("bob");
        assertThat(names(session, "SHOW INDEXES YIELD name RETURN name AS n")).contains("keep_ix").doesNotContain("new_ix");
      } finally {
        // The users outlive the database of the test: dropped whatever the assertions above answered
        session.run("DROP USER alice IF EXISTS").consume();
        session.run("DROP USER bob IF EXISTS").consume();
      }
    }
  }

  private static List<String> names(final Session session, final String query) {
    final List<String> names = new ArrayList<>();
    session.run(query).forEachRemaining(r -> names.add(r.get("n").asString()));
    return names;
  }
}
