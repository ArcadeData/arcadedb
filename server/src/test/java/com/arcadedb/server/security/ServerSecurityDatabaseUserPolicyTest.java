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
package com.arcadedb.server.security;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.security.SecurityDatabaseUser.ACCESS;
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The fine-grained {@code privileges} of a group's {@code types.<T>} entry are folded into the permission bits the same entries
 * produce, and published together with a per-file {@link TypeAccessPolicy}.
 */
class ServerSecurityDatabaseUserPolicyTest extends TestHelper {
  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";

  @BeforeEach
  void createTypes() {
    database.getSchema().createDocumentType("Post");
    database.getSchema().createDocumentType("Plain");
  }

  private ServerSecurityDatabaseUser user(final JSONObject groups, final String... groupNames) {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser(database.getName(), "u", groupNames);
    user.refresh((DatabaseInternal) database, groups);
    return user;
  }

  private int fileOf(final String type) {
    return database.getSchema().getType(type).getBuckets(false).getFirst().getFileId();
  }

  @Test
  void unconditionalDenyDeleteClearsTheDeleteBit() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"createRecord\",\"readRecord\",\"updateRecord\",\"deleteRecord\"],"
            + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"deleteRecord\"}]}}}}"), "g");

    final int file = fileOf("Post");
    assertThat(user.requestAccessOnFile(file, ACCESS.DELETE_RECORD)).isFalse();
    assertThat(user.requestAccessOnType("Post", ACCESS.DELETE_RECORD)).isFalse();
    assertThat(user.requestAccessOnFile(file, ACCESS.UPDATE_RECORD)).isTrue();
    assertThat(user.requestAccessOnFile(file, ACCESS.READ_RECORD)).isTrue();
    // an unconditional deny alone leaves nothing to evaluate per record
    assertThat(user.getAccessPolicy(file)).isNull();
    assertThat(user.hasRecordReadPolicies()).isFalse();
  }

  @Test
  void conditionalReadGrantSetsTheReadBitWithoutReadRecordInAccess() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[],\"privileges\":[{\"effect\":\"grant\",\"action\":\"readRecord\","
            + "\"where\":{\"property\":\"level\",\"operator\":\"=\",\"value\":\"PUBLIC\"}}]}}}}"), "g");

    final int file = fileOf("Post");
    assertThat(user.requestAccessOnFile(file, ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("Post", ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnFile(file, ACCESS.UPDATE_RECORD)).isFalse();
    final TypeAccessPolicy policy = user.getAccessPolicy(file);
    assertThat(policy).isNotNull();
    assertThat(policy.hasRecordReadRules()).isTrue();
    assertThat(user.hasRecordReadPolicies()).isTrue();
  }

  @Test
  void denyInOneGroupBeatsGrantInAnother() {
    final JSONObject groups = new JSONObject("{"
        + "\"a\":{\"types\":{\"Post\":{\"access\":[\"readRecord\",\"deleteRecord\"]}}},"
        + "\"b\":{\"types\":{\"Post\":{\"access\":[],\"privileges\":[{\"effect\":\"deny\",\"action\":\"deleteRecord\"},"
        + DENY_SECRET + "]}}}}");
    final ServerSecurityDatabaseUser user = user(groups, "a", "b");

    final int file = fileOf("Post");
    assertThat(user.requestAccessOnFile(file, ACCESS.DELETE_RECORD)).isFalse();
    // the read grant of group a stays, narrowed per record by the deny of group b
    assertThat(user.requestAccessOnFile(file, ACCESS.READ_RECORD)).isTrue();
    assertThat(user.getAccessPolicy(file).hasRecordReadRules()).isTrue();
  }

  @Test
  void entrySelectionFallsBackToTheTypeWildcardOfTheGroup() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"]},\"*\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET
            + "]}}}}"), "g");

    // Post names its own entry: the wildcard (and its privileges) do not apply
    assertThat(user.getAccessPolicy(fileOf("Post"))).isNull();
    // Plain falls back to the wildcard entry
    assertThat(user.getAccessPolicy(fileOf("Plain"))).isNotNull();
  }

  @Test
  void entrySelectionFallsBackToTheDefaultGroup() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"*\":{\"types\":{\"*\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "unknownGroup");

    assertThat(user.requestAccessOnFile(fileOf("Post"), ACCESS.READ_RECORD)).isTrue();
    assertThat(user.getAccessPolicy(fileOf("Post"))).isNotNull();
  }

  @Test
  void malformedPrivilegeMakesTheEntryGrantNothing() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"createRecord\",\"readRecord\",\"updateRecord\",\"deleteRecord\"],"
            + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"explode\"}]}}}}"), "g");

    final int file = fileOf("Post");
    for (final ACCESS access : ACCESS.values())
      assertThat(user.requestAccessOnFile(file, access)).as(access.name()).isFalse();
    assertThat(user.getAccessPolicy(file)).isNull();
  }

  @Test
  void aConditionalRuleKeepsTheGrantedBitsAndTheAccessReadGrantOfTheRecords() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"createRecord\",\"readRecord\",\"updateRecord\",\"deleteRecord\"],\"privileges\":["
            + DENY_SECRET + "]}}}}"), "g");

    final int file = fileOf("Post");
    for (final ACCESS access : ACCESS.values())
      assertThat(user.requestAccessOnFile(file, access)).as(access.name()).isTrue();
    // readRecord in access reads every record the deny does not match
    final TypeAccessPolicy policy = user.getAccessPolicy(file);
    assertThat(policy.canRead(database.newDocument("Post").set("secret", false))).isTrue();
    assertThat(policy.canRead(database.newDocument("Post").set("secret", true))).isFalse();

    // a rule grants no bit the access array does not
    final ServerSecurityDatabaseUser readOnly = user(new JSONObject(
        "{\"r\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "r");
    assertThat(readOnly.requestAccessOnFile(file, ACCESS.READ_RECORD)).isTrue();
    assertThat(readOnly.requestAccessOnFile(file, ACCESS.CREATE_RECORD)).isFalse();
    assertThat(readOnly.requestAccessOnFile(file, ACCESS.UPDATE_RECORD)).isFalse();
    assertThat(readOnly.requestAccessOnFile(file, ACCESS.DELETE_RECORD)).isFalse();

    // an unconditional readRecord deny clears the read bit
    final ServerSecurityDatabaseUser denied = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\",\"updateRecord\"],\"privileges\":[{\"effect\":\"deny\","
            + "\"action\":\"readRecord\"}]}}}}"), "g");
    assertThat(denied.requestAccessOnFile(file, ACCESS.READ_RECORD)).isFalse();
    assertThat(denied.requestAccessOnFile(file, ACCESS.UPDATE_RECORD)).isTrue();
  }

  @Test
  void entriesWithoutTypesOrWithNullPrivilegesStillResolve() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"empty\":{},\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],\"privileges\":null}}}}"), "empty", "g");
    assertThat(user.requestAccessOnFile(fileOf("Post"), ACCESS.READ_RECORD)).isTrue();
    assertThat(user.getAccessPolicy(fileOf("Post"))).isNull();
  }

  @Test
  void theDefaultGroupEntryOfTheTypeWinsOverItsWildcard() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"*\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]},"
            + "\"*\":{\"access\":[\"readRecord\"]}}}}"), "unknownGroup");
    assertThat(user.getAccessPolicy(fileOf("Post"))).isNotNull();
    assertThat(user.getAccessPolicy(fileOf("Plain"))).isNull();
  }

  @Test
  void plainAccessYieldsNoPolicy() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\",\"updateRecord\"]}}}}"), "g");

    assertThat(user.getAccessPolicy(fileOf("Post"))).isNull();
    assertThat(user.getAccessPolicy(fileOf("Plain"))).isNull();
    assertThat(user.hasRecordReadPolicies()).isFalse();
  }

  @Test
  void typeCreatedAfterTheSnapshotGetsItsPolicy() {
    final ServerSecurityDatabaseUser user = user(new JSONObject(
        "{\"g\":{\"types\":{\"*\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "g");

    database.getSchema().createDocumentType("Later");
    assertThat(user.getAccessPolicy(fileOf("Later"))).isNotNull();
  }

  @Test
  void aTimeSeriesTypeUnderAReadRuleIsNotReadable() {
    database.command("sql", "CREATE TIMESERIES TYPE Sensor TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    database.command("sql", "CREATE TIMESERIES TYPE Meter TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    database.command("sql", "CREATE TIMESERIES TYPE Gauge TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final ServerSecurityDatabaseUser user = user(new JSONObject("{\"g\":{\"types\":{"
        + "\"Sensor\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]},"
        + "\"Meter\":{\"access\":[\"readRecord\"],\"privileges\":[{\"effect\":\"deny\",\"action\":\"readProperty\","
        + "\"properties\":[\"host\"]}]},"
        + "\"Gauge\":{\"access\":[\"readRecord\"]}}}}"), "g");

    // a time series owns no bucket for the rule to be attached to: a rule it cannot enforce makes the type unreadable
    assertThat(user.requestAccessOnType("Sensor", ACCESS.READ_RECORD)).isFalse();
    assertThat(user.requestAccessOnType("Meter", ACCESS.READ_RECORD)).isFalse();
    // without a rule it is read as before
    assertThat(user.requestAccessOnType("Gauge", ACCESS.READ_RECORD)).isTrue();
  }
}
