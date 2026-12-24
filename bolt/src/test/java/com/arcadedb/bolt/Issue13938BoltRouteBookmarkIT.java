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
import com.arcadedb.bolt.message.BoltMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13938: ROUTE carries a bookmarks list like BEGIN and an auto-commit RUN, and was the one of the three that accepted a bookmark
 * the server never issued (#13680) and answered a routing table. Neo4j parses the bookmarks of ROUTE with the parser of the other two.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue13938BoltRouteBookmarkIT extends BaseBoltServerTest {
  private static final String INVALID_BOOKMARK = "Neo.ClientError.Transaction.InvalidBookmark";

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

  /** The same foreign bookmark is refused by the three messages that carry bookmarks, and the connection serves again after RESET. */
  @Test
  void aForeignBookmarkIsRefusedOnRouteLikeOnBeginAndRun() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      for (final String foreign : List.of("hi, this is an invalid bookmark", "neo4j:bookmark:v1:tx5", "arcade:tx:", "arcade:tx:12x")) {
        bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "bookmarks", List.of(foreign)));
        assertThat(bolt.readSummary().code()).as("BEGIN with %s", foreign).isEqualTo(INVALID_BOOKMARK);
        reset(bolt);

        bolt.run("RETURN 1 AS x", Map.of("db", getDatabaseName(), "bookmarks", List.of(foreign)));
        assertThat(bolt.readSummary().code()).as("RUN with %s", foreign).isEqualTo(INVALID_BOOKMARK);
        reset(bolt);

        bolt.sendRoute(List.of(foreign), getDatabaseName());
        final BoltWireConnection.Summary route = bolt.readSummary();
        assertThat(route.signature()).as("ROUTE with %s", foreign).isEqualTo(BoltMessage.FAILURE);
        assertThat(route.code()).isEqualTo(INVALID_BOOKMARK);
        assertThat(route.metadata()).doesNotContainKey("rt");

        // the connection is FAILED until the client's RESET, as after the refusal of a BEGIN
        bolt.sendRoute(List.of(), getDatabaseName());
        assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.IGNORED);
        reset(bolt);
      }
    }
  }

  /** One bad bookmark among good ones refuses the lot, and a value that is not a string is no bookmark either. */
  @Test
  void anyBadBookmarkOfTheListRefusesTheRoute() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      for (final List<?> bookmarks : List.of(List.of("arcade:tx:1", "garbage"), List.of(5L), List.of("arcade:tx:1", Map.of("k", "v")))) {
        bolt.sendRoute(bookmarks, getDatabaseName());
        final BoltWireConnection.Summary route = bolt.readSummary();
        assertThat(route.signature()).as("ROUTE with %s", bookmarks).isEqualTo(BoltMessage.FAILURE);
        assertThat(route.code()).isEqualTo(INVALID_BOOKMARK);
        reset(bolt);
      }
    }
  }

  /** What the server issued, none, and an empty one still answer a routing table. */
  @Test
  void aBookmarkTheServerIssuedStillAnswersTheRoutingTable() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      bolt.begin(getDatabaseName());
      bolt.sendNoFields(BoltMessage.COMMIT);
      final Object bookmark = bolt.readSummary().metadata().get("bookmark");
      assertThat(bookmark).isNotNull();

      for (final List<?> bookmarks : List.of(List.of(bookmark), List.of(bookmark, ""), List.of())) {
        bolt.sendRoute(bookmarks, getDatabaseName());
        final BoltWireConnection.Summary route = bolt.readSummary();
        assertThat(route.signature()).as("ROUTE with %s", bookmarks).isEqualTo(BoltMessage.SUCCESS);
        assertThat(route.metadata()).containsKey("rt");
      }
    }
  }

  private static void reset(final BoltWireConnection bolt) throws Exception {
    bolt.sendNoFields(BoltMessage.RESET);
    assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
  }
}
