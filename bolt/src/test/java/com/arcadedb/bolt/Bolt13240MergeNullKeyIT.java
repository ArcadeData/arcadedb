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
import org.neo4j.driver.exceptions.ClientException;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13240: a MERGE whose key is null or absent is refused over Bolt as it is embedded (Neo4j answers a SemanticError),
 * so the same statement sent twice stores nothing rather than a keyless node per call. This is the behaviour the gRPC
 * InsertStream upsert was aligned with.
 */
public class Bolt13240MergeNullKeyIT extends BaseBoltServerTest {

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

  private Driver getDriver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
  }

  @Test
  void aMergeOnANullOrAbsentKeyIsRefusedAndStoresNothing() {
    try (final Driver driver = getDriver();
        final Session s = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      s.run("CREATE (:T {k: 'a'}), (:T {k: 'b'})").consume();

      final Map<String, Object> nullParam = new HashMap<>();
      nullParam.put("p", null);

      for (int i = 0; i < 2; i++) {
        assertRefused(s, "MERGE (n:T {k: null}) SET n.x = 1", Map.of());
        assertRefused(s, "MERGE (n:T {k: $p}) SET n.x = 1", nullParam);
        assertRefused(s, "UNWIND [{x: 1}] AS row MERGE (n:T {k: row.k}) SET n.x = row.x", Map.of());
        assertRefused(s, "MERGE (n:C {a: 1, b: null})", Map.of());
        assertRefused(s, "MERGE (n:C {a: 1, b: $p})", nullParam);
        assertRefused(s, "MATCH (a:T {k: 'a'}), (b:T {k: 'b'}) MERGE (a)-[:R {k: null}]->(b)", Map.of());
        assertRefused(s, "MATCH (a:T {k: 'a'}), (b:T {k: 'b'}) MERGE (a)-[:R {k: $p}]->(b)", nullParam);
      }

      assertThat(s.run("MATCH (n:T) RETURN count(n) AS c").single().get("c").asLong()).isEqualTo(2L);
      assertThat(s.run("MATCH (n:C) RETURN count(n) AS c").single().get("c").asLong()).isZero();
      assertThat(s.run("MATCH ()-[r:R]->() RETURN count(r) AS c").single().get("c").asLong()).isZero();
    }
  }

  // Issue #13844: Neo4j answers SemanticError whether the null is a literal or arrives at run time, never SyntaxError or ArgumentError
  private static void assertRefused(final Session s, final String cypher, final Map<String, Object> params) {
    assertThatThrownBy(() -> s.run(cypher, params).consume()).as(cypher).isInstanceOf(ClientException.class)
        .hasMessageContaining("MergeReadOwnWrites")
        .satisfies(e -> assertThat(((ClientException) e).code()).as(cypher).isEqualTo(BoltErrorCodes.SEMANTIC_ERROR));
  }
}
