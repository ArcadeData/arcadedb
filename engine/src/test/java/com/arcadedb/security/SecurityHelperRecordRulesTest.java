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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link SecurityHelper#hasFineGrainedRecordRules} and {@link SecurityHelper#mayBeHiddenByRecordRule}: the questions the graph walks
 * and the index step ask to know whether any record can be hidden, which a property mask alone never does.
 */
class SecurityHelperRecordRulesTest {
  private static final String   PATH = "target/databases/SecurityHelperRecordRulesTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String DENY_SSN    = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("Person").createProperty("secret", Type.BOOLEAN);
    database.getSchema().createVertexType("Other");
    database.getSchema().createEdgeType("Knows");
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    database.drop();
    factory.close();
  }

  private int bucketOf(final String type) {
    return database.getSchema().getType(type).getBuckets(false).getFirst().getFileId();
  }

  @Test
  void onlyARecordRuleCountsAsOne() {
    assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).as("no user").isFalse();

    PolicyTestUser.forDatabase(database).type("Person", ALL).bind();
    assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).as("type grants").isFalse();

    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();
    assertThat(SecurityHelper.hasFineGrainedReadRules(database)).as("a mask is a read rule").isTrue();
    assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).as("but hides no record").isFalse();

    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).bind();
    assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).as("a record rule").isTrue();

    // the engine working on the stored graph for an operation the user may make is not asked through the rules
    final boolean previous = SecurityHelper.suspendReadPolicy(database);
    try {
      assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).as("suspended").isFalse();
    } finally {
      SecurityHelper.restoreReadPolicy(database, previous);
    }
    assertThat(SecurityHelper.hasFineGrainedRecordRules(database)).isTrue();
  }

  @Test
  void aDatabaseWithNoSecurityHoldsNoRecordRuleWhateverIsBound() {
    final DatabaseFactory plain = new DatabaseFactory(PATH + "Plain");
    if (plain.exists())
      plain.open().drop();
    final Database unsecured = plain.create();
    try {
      unsecured.getSchema().createVertexType("Person").createProperty("secret", Type.BOOLEAN);
      PolicyTestUser.forDatabase(unsecured).type("Person", ALL, DENY_SECRET).bind();
      assertThat(SecurityHelper.hasFineGrainedRecordRules(unsecured)).isFalse();
    } finally {
      PolicyTestUser.unbind(unsecured);
      unsecured.drop();
      plain.close();
    }
  }

  @Test
  void aRecordMayBeHiddenOnlyWhenItsTypeHoldsARecordRuleOrItIsAnEdge() {
    final DatabaseInternal internal = (DatabaseInternal) database;
    final PolicyTestUser user = PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).type("Other", ALL, DENY_SSN)
        .bind();

    assertThat(SecurityHelper.mayBeHiddenByRecordRule(internal, user, bucketOf("Person"))).as("a record rule").isTrue();
    assertThat(SecurityHelper.mayBeHiddenByRecordRule(internal, user, bucketOf("Other"))).as("a mask only").isFalse();
    // an edge is hidden when an endpoint is, whatever its own type carries
    assertThat(SecurityHelper.mayBeHiddenByRecordRule(internal, user, bucketOf("Knows"))).as("an edge").isTrue();
  }
}
