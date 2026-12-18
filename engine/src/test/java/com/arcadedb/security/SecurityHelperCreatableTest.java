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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SecurityHelper#requireCreatable}: the one place a new record is judged by the property rules of the user, asked by the save
 * and by every route that probes the stored data on behalf of the record before it saves. And {@link SecurityHelper#writePolicyUser},
 * which tells whose rules apply to a write at all.
 */
class SecurityHelperCreatableTest {
  private static final String   PATH = "target/databases/SecurityHelperCreatableTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SSN    = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";
  private static final String DENY_UPDATE = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"owner\"]}";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    final DocumentType person = database.getSchema().createDocumentType("Person");
    person.createProperty("name", Type.STRING);
    person.createProperty("ssn", Type.STRING);
    person.createProperty("owner", Type.INTEGER);
    database.getSchema().createDocumentType("Open").createProperty("ssn", Type.STRING);
    database.getSchema().createBucket("Person_extra");
    person.addBucket(database.getSchema().getBucketByName("Person_extra"));
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    database.drop();
    factory.close();
  }

  private MutableDocument person(final String property, final Object value) {
    return database.newDocument("Person").set("name", "n").set(property, value);
  }

  @Test
  void aPropertyTheReadRulesHideIsRefusedOnANewRecord() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), null)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("ssn");
    assertThatCode(() -> SecurityHelper.requireCreatable(database, person("owner", 1), null)).doesNotThrowAnyException();
  }

  @Test
  void aPropertyUnderDenyUpdateIsRefusedOnANewRecordWithNoReadRule() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_UPDATE).bind();

    assertThatThrownBy(() -> SecurityHelper.requireCreatable(database, person("owner", 1), null)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("owner");
    assertThatCode(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), null)).doesNotThrowAnyException();
  }

  @Test
  void theBucketTheRecordIsSavedIntoAnswersForTheType() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatThrownBy(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), "Person_extra"))
        .isInstanceOf(SecurityException.class).hasMessageContaining("ssn");
    assertThatCode(() -> SecurityHelper.requireCreatable(database, person("owner", 1), "Person_extra")).doesNotThrowAnyException();
    // a bucket that does not exist is the save's to refuse, not this check's
    assertThatCode(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), "no_such_bucket")).doesNotThrowAnyException();
  }

  @Test
  void aTypeWithNoRuleIsNeverRefused() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();

    assertThatCode(() -> SecurityHelper.requireCreatable(database, database.newDocument("Open").set("ssn", "1"), null))
        .doesNotThrowAnyException();
  }

  @Test
  void noBoundUserMeansNoRule() {
    assertThatCode(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), null)).doesNotThrowAnyException();
    assertThat(SecurityHelper.writePolicyUser(database)).isNull();
  }

  @Test
  void theUserOfAWriteIsTheBoundOneUnlessThePolicyIsSuspended() {
    final PolicyTestUser bound = PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();
    assertThat(SecurityHelper.writePolicyUser(database)).isSameAs(bound);

    final boolean previous = SecurityHelper.suspendReadPolicy(database);
    try {
      assertThat(SecurityHelper.writePolicyUser(database)).isNull();
      // the engine working on the stored graph for an operation the user may make is not judged as the user's own write
      assertThatCode(() -> SecurityHelper.requireCreatable(database, person("ssn", "1"), null)).doesNotThrowAnyException();
    } finally {
      SecurityHelper.restoreReadPolicy(database, previous);
    }
    assertThat(SecurityHelper.writePolicyUser(database)).isSameAs(bound);
  }

  @Test
  void aDatabaseWithNoSecurityHasNoWritePolicyEvenWithAUserBound() {
    final DatabaseFactory plain = new DatabaseFactory(PATH + "Plain");
    if (plain.exists())
      plain.open().drop();
    final Database unsecured = plain.create();
    try {
      unsecured.getSchema().createDocumentType("Person").createProperty("ssn", Type.STRING);
      PolicyTestUser.forDatabase(unsecured).type("Person", ALL, DENY_SSN).bind();
      assertThat(SecurityHelper.writePolicyUser(unsecured)).isNull();
      assertThatCode(() -> SecurityHelper.requireCreatable(unsecured, unsecured.newDocument("Person").set("ssn", "1"), null))
          .doesNotThrowAnyException();
    } finally {
      PolicyTestUser.unbind(unsecured);
      unsecured.drop();
      plain.close();
    }
  }
}
