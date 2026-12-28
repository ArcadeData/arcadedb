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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Values;
import org.neo4j.driver.types.Node;
import org.neo4j.driver.types.Path;
import org.neo4j.driver.types.Relationship;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A Neo4j driver reads the nodes of a linked database, and sends their ids back to name them (issue #15819).
 */
public class CrossDatabaseLinkBoltIT extends BaseBoltServerTest {
  private static final String TARGET = "linkbolttarget";

  private Database target;
  private RID      linked;
  private Driver   driver;
  private Session  session;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @BeforeEach
  void linkDatabases() {
    final Database source = getServerDatabase(0, getDatabaseName());
    target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    target.getSchema().createVertexType("Bike");
    target.getSchema().createEdgeType("Has");
    source.getSchema().createVertexType("Order");
    source.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(source, TARGET);
    target.transaction(() -> {
      final MutableVertex bike = target.newVertex("Bike").set("name", "bike").save();
      bike.newEdge("Has", target.newVertex("Bike").set("name", "wheel").save(), "since", 2020);
      linked = DatabaseLinks.newRID(source, TARGET, bike.getIdentity());
    });
    source.transaction(() -> source.newVertex("Order").save().newEdge("Contains", linked));
    driver = GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().build());
    session = driver.session(SessionConfig.forDatabase(getDatabaseName()));
  }

  @AfterEach
  void dropTarget() {
    if (session != null)
      session.close();
    if (driver != null)
      driver.close();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    if (target != null && target.isOpen())
      ((ServerDatabase) target).getEmbedded().drop();
    getServer(0).removeDatabase(TARGET);
  }

  @Test
  @SuppressWarnings("deprecation")
  void aLinkedNodeIsReturnedAndFoundAgainByItsIds() {
    final var row = session.run("MATCH path = (o:Order)-[r:Contains]->(p) RETURN o, r, p, path, id(p) AS id").single();
    final Node node = row.get("p").asNode();
    final Relationship relationship = row.get("r").asRelationship();
    final Path path = row.get("path").asPath();

    assertThat(node.labels()).containsExactly("Bike");
    assertThat(node.get("name").asString()).isEqualTo("bike");
    assertThat(node.elementId()).isEqualTo(linked.toString());
    assertThat(node.id()).isNegative().isEqualTo(IdFunction.encodeRidAsLong(linked)).isEqualTo(row.get("id").asLong());
    assertThat(row.get("o").asNode().id()).isNotNegative();
    assertThat(relationship.endNodeId()).isEqualTo(node.id());
    assertThat(relationship.endNodeElementId()).isEqualTo(node.elementId());
    assertThat(path.end().elementId()).isEqualTo(node.elementId());

    assertThat(session.run("MATCH (n) WHERE id(n) = $id RETURN n.name AS name", Values.parameters("id", node.id())).single().get("name")
        .asString()).isEqualTo("bike");
    assertThat(session.run("MATCH (n:Bike) WHERE elementId(n) = $id RETURN n.name AS name", Values.parameters("id", node.elementId()))
        .single().get("name").asString()).isEqualTo("bike");
  }

  @Test
  @SuppressWarnings("deprecation")
  void theRelationshipsOfALinkedNodeAreReturnedAndFoundAgainByTheirIds() {
    final var row = session.run("MATCH path = (o:Order)-[:Contains]->(p)-[r]->(q) RETURN p, r, q, path").single();
    final Relationship has = row.get("r").asRelationship();
    assertThat(has.type()).isEqualTo("Has");
    assertThat(has.get("since").asInt()).isEqualTo(2020);
    assertThat(has.id()).isNegative();
    assertThat(has.startNodeElementId()).isEqualTo(row.get("p").asNode().elementId());
    assertThat(has.endNodeId()).isEqualTo(row.get("q").asNode().id());
    assertThat(row.get("path").asPath().length()).isEqualTo(2);

    for (final String condition : new String[] { "id(r) = $id", "elementId(r) = $elementId" })
      assertThat(session.run("MATCH (a)-[r:Has]->(b) WHERE " + condition + " RETURN b.name AS name",
          Values.parameters("id", has.id(), "elementId", has.elementId())).single().get("name").asString()).as(condition).isEqualTo("wheel");
  }
}
