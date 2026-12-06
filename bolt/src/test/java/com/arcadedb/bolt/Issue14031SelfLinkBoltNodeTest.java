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

import com.arcadedb.bolt.structure.BoltNode;
import com.arcadedb.bolt.structure.BoltStructureMapper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14031: a record held in a property of a node (SET n.z = n, which the openCypher write path stores as a LINK) travels as the text of its RID. It was mapped to a nested
 * node, and a record that refers to itself recursed until the stack was exhausted: "The statement is too deeply nested to be evaluated".
 */
class Issue14031SelfLinkBoltNodeTest {
  private static final String DB_PATH = "./target/databases/Issue14031SelfLinkBoltNodeTest";

  private Database db;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    db = factory.create();
    db.getSchema().createVertexType("Self");
  }

  @AfterEach
  void tearDown() {
    if (db != null)
      db.drop();
  }

  @Test
  void aNodeHoldingItselfInAPropertyIsMappedWithItsRid() {
    final MutableVertex[] holder = new MutableVertex[1];
    db.transaction(() -> {
      holder[0] = db.newVertex("Self").set("a", 1);
      holder[0].save();
      holder[0].set("z", holder[0]);
    });

    final BoltNode node = BoltStructureMapper.toNode(holder[0]);

    assertThat(node.getProperties().get("a")).isEqualTo(1L);
    assertThat(node.getProperties().get("z")).isEqualTo(holder[0].getIdentity().toString());
  }

  @Test
  void aNodeAndAListHoldingOtherNodesAreMappedWithTheirRids() {
    final MutableVertex[] vertices = new MutableVertex[2];
    db.transaction(() -> {
      vertices[0] = db.newVertex("Self").set("a", 1);
      vertices[0].save();
      vertices[1] = db.newVertex("Self").set("a", 2);
      vertices[1].save();
      vertices[0].set("other", vertices[1]);
      vertices[0].set("others", List.of(vertices[0], vertices[1]));
    });

    final BoltNode node = BoltStructureMapper.toNode(vertices[0]);

    assertThat(node.getProperties().get("other")).isEqualTo(vertices[1].getIdentity().toString());
    assertThat(node.getProperties().get("others")).isEqualTo(List.of(vertices[0].getIdentity().toString(), vertices[1].getIdentity().toString()));
  }
}
