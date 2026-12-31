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
import org.neo4j.driver.summary.Plan;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13874: the plan of an EXPLAIN is a tree whose root is {@code ProduceResults}, and that operator's {@code Details} argument names what
 * the statement returns, as in Neo4j. A client such as the neo4j-migrations tool reads it to learn the identifier of a query.
 */
public class BoltExplainPlanDetailsIT extends BaseBoltServerTest {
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
  void theRootIsProduceResultsAndItsDetailsNameTheColumns() {
    assertThat(details("EXPLAIN MATCH (p) RETURN p")).isEqualTo("p");
    assertThat(details("EXPLAIN MATCH (p) RETURN p AS x")).isEqualTo("x");
    assertThat(details("EXPLAIN MATCH (p) RETURN p.name, p.age")).isEqualTo("`p.name`, `p.age`");
    assertThat(details("EXPLAIN RETURN 1 AS n")).isEqualTo("n");
  }

  @Test
  void theRootCarriesTheIdentifiersAndTheEnginePlanIsItsChild() {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final Plan plan = session.run("EXPLAIN MATCH (p) RETURN p AS a, 1 AS b").consume().plan();
      assertThat(plan.operatorType()).startsWith("ProduceResults");
      assertThat(plan.identifiers()).containsExactly("a", "b");
      assertThat(plan.arguments()).containsKey("string-representation");
      assertThat(plan.children()).hasSize(1);
      assertThat(plan.children().get(0).identifiers()).containsExactly("a", "b");
      assertThat(plan.children().get(0).arguments().get("string-representation").asString()).containsIgnoringCase("OpenCypher");
    }
  }

  @Test
  void aProfileHasTheSameRootAndProfileFieldsOnEveryOperator() {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final var profile = session.run("PROFILE RETURN 1 AS n").consume().profile();
      assertThat(profile.operatorType()).startsWith("ProduceResults");
      assertThat(profile.arguments().get("Details").asString()).isEqualTo("n");
      assertThat(profile.children()).hasSize(1);
      assertThat(profile.children().get(0).dbHits()).isZero();
    }
  }

  private String details(final String query) {
    try (Driver driver = driver(); Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      final Plan plan = session.run(query).consume().plan();
      assertThat(plan.operatorType()).startsWith("ProduceResults");
      return plan.arguments().get("Details").asString();
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS), Config.builder().withoutEncryption().build());
  }
}
