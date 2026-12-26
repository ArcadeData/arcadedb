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
package com.arcadedb.server.ws;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A change that holds a RID of a linked database is sent only to a subscriber that declared it reads them, as the HTTP answers are
 * (issue #15819). The others are told that a change was not sent, and keep their subscription.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class WebSocketChangeStreamLinkedRidsTest extends BaseGraphServerTest {
  private static final String TARGET  = "linkstreamtarget";
  private static final int    WAIT_MS = 5_000;

  private Database source;
  private Database target;
  private RID      linked;

  @BeforeEach
  void linkDatabases() {
    source = getServerDatabase(0, getDatabaseName());
    target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    target.getSchema().createVertexType("Bike");
    final RID[] bike = new RID[1];
    target.transaction(() -> bike[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity());
    source.getSchema().createDocumentType("Note");
    DatabaseLinks.createUnidirectional(source, TARGET);
    linked = DatabaseLinks.newRID(source, TARGET, bike[0]);
  }

  @AfterEach
  void dropTarget() {
    if (target != null && target.isOpen())
      ((ServerDatabase) target).getEmbedded().drop();
    getServer(0).removeDatabase(TARGET);
  }

  @Test
  void aLinkedRidIsSentOnlyToASubscriberThatDeclaredIt() throws Exception {
    try (final WebSocketClientHelper older = client(); final WebSocketClientHelper current = client()) {
      assertThat(older.send(subscribe(null))).contains("\"ok\"");
      assertThat(current.send(subscribe(true))).contains("\"ok\"");
      // The declaration is of the client: repeating the subscription without it does not take it back
      assertThat(current.send(subscribe(null))).contains("\"ok\"");

      source.transaction(() -> source.newDocument("Note").set("about", linked).save());
      source.transaction(() -> source.newDocument("Note").set("about", "plain").save());

      final String refusal = older.popMessage(WAIT_MS);
      assertThat(refusal).contains("\"error\"").contains("linkedRids").doesNotContain(linked.toString());
      assertThat(older.popMessage(WAIT_MS)).contains("\"plain\"");

      assertThat(current.popMessage(WAIT_MS)).contains("\"" + linked + "\"");
      assertThat(current.popMessage(WAIT_MS)).contains("\"plain\"");
    }
  }

  @Test
  void aDeclarationThatIsNotABooleanIsRefused() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      assertThat(client.send(subscribe("true"))).contains("\"error\"").contains("linkedRids");
    }
  }

  private WebSocketClientHelper client() throws Exception {
    return new WebSocketClientHelper(getServerWsUrl("/ws"), "root", DEFAULT_PASSWORD_FOR_TESTS);
  }

  private String subscribe(final Object declares) {
    final JSONObject message = new JSONObject().put("action", "subscribe").put("database", getDatabaseName());
    if (declares != null)
      message.put("linkedRids", declares);
    return message.toString();
  }
}
