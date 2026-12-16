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
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.summary.QueryType;
import org.neo4j.driver.summary.ResultSummary;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14355: EXPLAIN and PROFILE followed by a newline, a tab or a CRLF, as the Neo4j manual writes them on a line of their own,
 * are recognised over Bolt: the statement runs instead of being a syntax error, and the summary carries the plan or the profile and
 * the query type of the statement the keyword wraps.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue14355BoltPlanKeywordWhitespaceIT extends BaseBoltServerTest {
  private static final String[] SEPARATORS = { "\n", "\t", "\r\n" };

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
  void profileOnALineOfItsOwnRunsAndProfiles() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      for (final String separator : SEPARATORS)
        for (final String text : new String[] { "PROFILE" + separator + "RETURN 1 AS x", "CYPHER 5\nPROFILE" + separator + "RETURN 1 AS x" }) {
          final Result result = session.run(text);
          assertThat(result.single().get("x").asLong()).as(text).isEqualTo(1L);
          final ResultSummary summary = result.consume();
          assertThat(summary.hasProfile()).as(text).isTrue();
          assertThat(summary.queryType()).as(text).isEqualTo(QueryType.READ_ONLY);
        }
    }
  }

  @Test
  void explainOnALineOfItsOwnPlansWithoutRunning() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE (:A14355 {x: 1})").consume();
      for (final String separator : SEPARATORS) {
        final ResultSummary read = session.run("EXPLAIN" + separator + "MATCH (n:A14355) RETURN n.x AS x").consume();
        assertThat(read.hasPlan()).as(separator).isTrue();
        assertThat(read.queryType()).as(separator).isEqualTo(QueryType.READ_ONLY);

        final ResultSummary write = session.run("EXPLAIN" + separator + "CREATE (:A14355 {x: 9})").consume();
        assertThat(write.hasPlan()).as(separator).isTrue();
        assertThat(write.queryType()).as(separator).isEqualTo(QueryType.WRITE_ONLY);
      }
      assertThat(session.run("MATCH (n:A14355) RETURN count(n) AS c").single().get("c").asLong()).isEqualTo(1L);
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().withMaxTransactionRetryTime(0, TimeUnit.MILLISECONDS).build());
  }

  private Session session(final Driver driver) {
    return driver.session(SessionConfig.forDatabase(getDatabaseName()));
  }
}
