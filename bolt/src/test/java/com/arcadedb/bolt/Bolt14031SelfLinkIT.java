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
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.types.Node;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14031, end to end with a real driver: the statements of the report, which store a node in a property of itself and
 * read the node back in the same statement, answered {@code Neo.DatabaseError.General.UnknownError} "The statement is too
 * deeply nested to be evaluated (stack exhausted)". The property is a link and travels as the text of its RID, in the statement
 * that sets it as in a later one.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class Bolt14031SelfLinkIT extends BaseBoltServerTest {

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
  void aNodeStoredInItsOwnPropertyIsReadBackInTheSameStatement() {
    try (final Driver driver = getDriver(); final Session session = driver.session(SessionConfig.forDatabase(getDatabaseName()))) {
      session.run("CREATE (:NVP14031 {a: 1})").consume();

      // The node itself: every property of it that holds the node is the link
      Node node = session.run("MATCH (n:NVP14031) SET n.z = n RETURN n").single().get("n").asNode();
      final String rid = node.elementId();
      assertThat(node.get("z").asObject()).isEqualTo(rid);

      node = session.run("MATCH (n:NVP14031) SET n += {z2: n} RETURN n").single().get("n").asNode();
      assertThat(node.get("z2").asObject()).isEqualTo(rid);

      node = session.run("MATCH (n:NVP14031) SET n.zs = [n] RETURN n").single().get("n").asNode();
      assertThat(node.get("zs").asObject()).isEqualTo(List.of(rid));

      // The statements of the issue, which return the property: none of them exhausts the stack
      for (final String statement : List.of(//
          "MATCH (n:NVP14031) SET n.z = n RETURN n.z AS z",//
          "MATCH (n:NVP14031) SET n += {z: n} RETURN n.z AS z",//
          "MATCH (n:NVP14031) SET n.z = [n] RETURN n.z AS z")) {
        final Record row = session.run(statement).single();
        assertThat(row.get("z").isNull()).as(statement).isFalse();
      }

      // A later statement reads what was stored
      final Map<String, Object> stored = session.run("MATCH (n:NVP14031) RETURN n").single().get("n").asNode().asMap();
      assertThat(stored.get("z")).isEqualTo(List.of(rid));
      assertThat(stored.get("z2")).isEqualTo(rid);
      assertThat(stored.get("zs")).isEqualTo(List.of(rid));
    }
  }
}
