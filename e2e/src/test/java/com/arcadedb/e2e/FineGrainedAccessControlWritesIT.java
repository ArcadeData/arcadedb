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
package com.arcadedb.e2e;

import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.arcadedb.e2e.FineGrainedAcl.denyProperties;
import static com.arcadedb.e2e.FineGrainedAcl.typeEntry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the rules do to the writes of a transaction, to a GraphQL query, and to a TimeSeries type, which the single-statement
 * classes of {@link FineGrainedAccessControlIT} do not reach. Runs against its own database and group, so a test here can change
 * the group without disturbing the shared member of the other classes.
 */
class FineGrainedAccessControlWritesIT extends ArcadeContainerTemplate {
  private static final String DATABASE = "fgacwrites";
  private static final String GROUP    = "fgacWritesAnalyst";
  private static final String USER     = "fgac-writes-analyst";
  private static final String PASSWORD = "fgacWritesPassword1";
  private static final String AUTH     = FineGrainedAcl.basic(USER, PASSWORD);

  private static FineGrainedAcl acl;

  @BeforeAll
  static void createRestrictedMember() {
    acl = new FineGrainedAcl(ARCADE.getHost(), ARCADE.getMappedPort(2480));
    acl.createDatabase(DATABASE);
    acl.createPeople(DATABASE);
    acl.rootCommand(DATABASE, "sql", "CREATE TIMESERIES TYPE Meter TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    acl.rootCommand(DATABASE, "sql", "CREATE TIMESERIES TYPE Gauge TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    acl.saveGroup(DATABASE, GROUP, types());
    acl.createUser(USER, PASSWORD, DATABASE, GROUP);
  }

  @AfterAll
  static void dropRestrictedMember() {
    if (acl == null)
      return;
    acl.dropUser(USER);
    acl.deleteGroup(DATABASE, GROUP);
    acl.dropDatabase(DATABASE);
  }

  /** The member of {@link FineGrainedAcl#analystTypes}, plus two TimeSeries types: one under a write rule, one under none. */
  private static JSONObject types() {
    return FineGrainedAcl.analystTypes().put("Meter", typeEntry(denyProperties("updateProperty", "host")))
        .put("Gauge", typeEntry());
  }

  private RemoteDatabase remote() {
    final RemoteDatabase database = new RemoteDatabase(ARCADE.getHost(), ARCADE.getMappedPort(2480), DATABASE, USER, PASSWORD);
    database.setTimeout(60_000);
    return database;
  }

  // transactions ----------------------------------------------------------------------------------------------------------------

  @Test
  void aRolledBackTransactionOfTheMemberLeavesNothingBehind() {
    try (final RemoteDatabase database = remote()) {
      database.begin();
      database.command("sql", "UPDATE Person SET nickname = 'rolledback' WHERE name = 'alice'").close();
      database.command("sql", "INSERT INTO Person SET name = 'ghost', secret = false").close();
      database.rollback();
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "nickname")).isNull();
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Person WHERE name = 'ghost'")).isZero();
  }

  @Test
  void aCommittedTransactionOfTheMemberKeepsEveryPropertyItCouldNotSee() {
    try (final RemoteDatabase database = remote()) {
      database.begin();
      database.command("sql", "UPDATE Person SET nickname = 'committed' WHERE name = 'alice'").close();
      database.command("sql", "UPDATE Person SET nickname = 'committed' WHERE name = 'bob'").close();
      database.commit();
    }
    try {
      assertThat(acl.rootPersonProperty(DATABASE, "alice", "nickname")).isEqualTo("committed");
      // the hidden ones were saved back as they were stored
      assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
      assertThat(acl.rootPersonProperty(DATABASE, "bob", "ssn")).isEqualTo("222");
      assertThat(acl.rootPersonProperty(DATABASE, "bob", "salary")).isEqualTo(200);
    } finally {
      acl.rootCommand(DATABASE, "sql", "UPDATE Person REMOVE nickname WHERE name IN ['alice', 'bob']");
    }
  }

  @Test
  void aRefusedWriteInsideATransactionLeavesNoneOfItsOtherWritesAfterARollback() {
    try (final RemoteDatabase database = remote()) {
      database.begin();
      database.command("sql", "UPDATE Person SET nickname = 'first' WHERE name = 'alice'").close();
      assertThatThrownBy(() -> database.command("sql", "UPDATE Person SET ssn = '0' WHERE name = 'alice'"))
          .isInstanceOf(SecurityException.class).hasMessageContaining("ssn");
      database.rollback();
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "nickname")).isNull();
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
  }

  @Test
  void aRefusedCommandInsideATransactionDoomsTheSessionSoACommitStoresNothing() {
    try (final RemoteDatabase database = remote()) {
      database.begin();
      database.command("sql", "UPDATE Person SET nickname = 'allowed' WHERE name = 'alice'").close();
      assertThatThrownBy(() -> database.command("sql", "UPDATE Person SET ssn = '0', level = 'TOP' WHERE name = 'alice'"))
          .isInstanceOf(SecurityException.class);
      // the caller handles the refusal and commits: the server rolled the session back, so the commit says so and stores nothing
      assertThatThrownBy(database::commit).hasStackTraceContaining("was rolled back after a failed command");
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "level")).isEqualTo("PUBLIC");
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "nickname")).isNull();
  }

  @Test
  void aWriteToAHiddenRecordInsideATransactionFindsNothingToWrite() {
    try (final RemoteDatabase database = remote()) {
      database.begin();
      database.command("sql", "UPDATE Person SET nickname = 'x' WHERE name = 'carol'").close();
      database.command("sql", "DELETE FROM Person WHERE name = 'carol'").close();
      database.commit();
    }
    assertThat(acl.rootPersonProperty(DATABASE, "carol", "ssn")).isEqualTo("333");
    assertThat(acl.rootPersonProperty(DATABASE, "carol", "nickname")).isNull();
  }

  // GraphQL ---------------------------------------------------------------------------------------------------------------------

  @Test
  void graphqlReturnsOnlyTheVisibleRecordsAndProperties() {
    acl.rootCommand(DATABASE, "graphql", """
        type Query {
          personByName(name: String): Person
        }

        type Person {
          name: String
          ssn: String
          level: String
        }""");

    final JSONArray alice = graphql("{ personByName(name: \"alice\") { name ssn level } }");
    assertThat(alice.length()).isEqualTo(1);
    assertThat(alice.getJSONObject(0).getString("name")).isEqualTo("alice");
    assertThat(alice.getJSONObject(0).getString("ssn", null)).as("ssn is hidden from the member").isNull();
    assertThat(alice.getJSONObject(0).getString("level")).isEqualTo("PUBLIC");

    // carol is a record the member cannot read: the query finds nothing, as for a name that does not exist
    final JSONArray carol = graphql("{ personByName(name: \"carol\") { name ssn } }");
    assertThat(carol.length()).isZero();
    final JSONArray nobody = graphql("{ personByName(name: \"nobody\") { name ssn } }");
    assertThat(carol.toString()).isEqualTo(nobody.toString());
  }

  private JSONArray graphql(final String query) {
    final FineGrainedAcl.Response response = acl.query(DATABASE, "graphql", query, AUTH);
    assertThat(response.status()).as(response.body()).isEqualTo(200);
    return response.result();
  }

  // TimeSeries ------------------------------------------------------------------------------------------------------------------

  @Test
  void aTimeSeriesTypeUnderAWriteRuleCannotBeAppendedToByTheMember() {
    final FineGrainedAcl.Response refused = acl.command(DATABASE, "sql",
        "INSERT INTO Meter SET ts = 1700000000000, host = 'h1', v = 1.5", AUTH);
    assertThat(refused.status()).as(refused.body()).isEqualTo(403);
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Meter")).isZero();

    // a type under no rule is appended to as before
    final FineGrainedAcl.Response accepted = acl.command(DATABASE, "sql",
        "INSERT INTO Gauge SET ts = 1700000000000, host = 'h1', v = 1.5", AUTH);
    assertThat(accepted.status()).as(accepted.body()).isEqualTo(200);
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Gauge")).isEqualTo(1);
  }

  @Test
  void aTimeSeriesTypeUnderAReadRuleIsNotReadableByTheMember() {
    final JSONObject types = types();
    types.put("Gauge", typeEntry(denyProperties("readProperty", "host")));
    acl.saveGroup(DATABASE, GROUP, types);
    try {
      final FineGrainedAcl.Response response = acl.query(DATABASE, "sql", "SELECT FROM Gauge", AUTH);
      assertThat(response.status()).as(response.body()).isEqualTo(403);
    } finally {
      acl.saveGroup(DATABASE, GROUP, types());
    }
    // the rules are back: readable again
    assertThat(acl.query(DATABASE, "sql", "SELECT FROM Gauge", AUTH).status()).isEqualTo(200);
  }
}
