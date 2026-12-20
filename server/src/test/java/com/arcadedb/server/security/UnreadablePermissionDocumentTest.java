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
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Issue #14594: the per-type permission maps and the group list of a user are built from documents that do not only come
 * from the routes that check them. A hand-edited {@code server-groups.json} or {@code server-users.jsonl}, a document stored
 * by a release that did not check it, and one that arrives by replication carry the same shapes, so the place that reads them
 * has to survive what it cannot read: the unreadable part grants nothing, and the rest of the document keeps its meaning.
 * Each of these used to fail every request of the user on the database, on every type and not only on the one misdescribed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UnreadablePermissionDocumentTest extends TestHelper {
  private static final String GROUP = "limited";

  @BeforeEach
  void createTypes() {
    database.getSchema().createDocumentType("Granted");
    database.getSchema().createDocumentType("Broken");
    database.getSchema().createDocumentType("Other");
  }

  @Test
  void typeEntryThatCannotBeReadGrantsNothingAndKeepsTheOthers() {
    for (final String broken : new String[] { "5", "null", "\"readRecord\"", "[\"readRecord\"]", "{}", "{\"access\":null}",
        "{\"access\":\"readRecord\"}", "{\"access\":{\"readRecord\":true}}" }) {
      final ServerSecurityDatabaseUser user = userOf(GROUP);
      final JSONObject groups = new JSONObject("{\"" + GROUP + "\":{\"types\":{"
          + "\"Granted\":{\"access\":[\"readRecord\",\"updateRecord\"]},"
          + "\"Broken\":" + broken + ","
          + "\"*\":{\"access\":[\"readRecord\"]}}}}");

      assertThatCode(() -> user.updateFileAccess((DatabaseInternal) database, groups)).as(broken).doesNotThrowAnyException();

      // THE ENTRY IS THE GROUP'S WORD ON THE TYPE: NOTHING, AND NOT WHAT THE GROUP'S DEFAULT TYPE GRANTS
      for (final ACCESS access : ACCESS.values())
        assertThat(user.requestAccessOnType("Broken", access)).as(broken + " " + access).isFalse();
      assertThat(user.requestAccessOnFile(firstBucketId("Broken"), ACCESS.READ_RECORD)).as(broken).isFalse();

      assertThat(user.requestAccessOnType("Granted", ACCESS.UPDATE_RECORD)).as(broken).isTrue();
      assertThat(user.requestAccessOnType("Granted", ACCESS.DELETE_RECORD)).as(broken).isFalse();
      assertThat(user.requestAccessOnFile(firstBucketId("Granted"), ACCESS.READ_RECORD)).as(broken).isTrue();
      assertThat(user.requestAccessOnType("Other", ACCESS.READ_RECORD)).as(broken).isTrue();
      assertThat(user.requestAccessOnType("Other", ACCESS.UPDATE_RECORD)).as(broken).isFalse();
    }
  }

  @Test
  void accessItemThatIsNotARecordAccessGrantsNothingAndKeepsTheOthers() {
    final ServerSecurityDatabaseUser user = userOf(GROUP);
    final JSONObject groups = new JSONObject("{\"" + GROUP + "\":{\"types\":{\"*\":{\"access\":"
        + "[null,5,{\"name\":\"deleteRecord\"},[\"deleteRecord\"],\"deletedRecord\",\"updateSchema\",\"readRecord\"]}}}}");

    assertThatCode(() -> user.updateFileAccess((DatabaseInternal) database, groups)).doesNotThrowAnyException();

    assertThat(user.requestAccessOnType("Granted", ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("Granted", ACCESS.CREATE_RECORD)).isFalse();
    assertThat(user.requestAccessOnType("Granted", ACCESS.UPDATE_RECORD)).isFalse();
    assertThat(user.requestAccessOnType("Granted", ACCESS.DELETE_RECORD)).isFalse();
  }

  @Test
  void groupWhoseTypesIsNotAnObjectDefinesNoType() {
    for (final String types : new String[] { "5", "null", "[]", "\"*\"" }) {
      final ServerSecurityDatabaseUser user = userOf(GROUP, "second");
      final JSONObject groups = new JSONObject("{\"" + GROUP + "\":{\"types\":" + types + "},"
          + "\"second\":{\"types\":{\"Granted\":{\"access\":[\"readRecord\"]}}}}");

      assertThatCode(() -> user.updateFileAccess((DatabaseInternal) database, groups)).as(types).doesNotThrowAnyException();

      assertThat(user.requestAccessOnType("Granted", ACCESS.READ_RECORD)).as(types).isTrue();
      assertThat(user.requestAccessOnType("Other", ACCESS.READ_RECORD)).as(types).isFalse();
    }
  }

  /**
   * The default group ({@code "*"}) is read for every user of the database, whatever groups the user is in. One that names
   * only some types, that has no types, or that has no {@code types} key at all is a default that grants nothing on the rest.
   */
  @Test
  void defaultGroupWithoutADefaultTypeGrantsNothingOnTheTypesItDoesNotName() {
    for (final String defaultGroup : new String[] { "{\"types\":{}}", "{}", "{\"types\":null}", "{\"types\":7}",
        "{\"types\":{\"*\":5}}", "{\"types\":{\"*\":{}}}", "{\"types\":{\"Granted\":{\"access\":[\"readRecord\"]}}}" }) {
      final ServerSecurityDatabaseUser user = userOf(GROUP);
      final JSONObject groups = new JSONObject("{\"*\":" + defaultGroup + ","
          + "\"" + GROUP + "\":{\"types\":{\"Other\":{\"access\":[\"readRecord\"]}}}}");

      assertThatCode(() -> user.updateFileAccess((DatabaseInternal) database, groups)).as(defaultGroup).doesNotThrowAnyException();

      // THE USER'S OWN GROUP STILL ANSWERS FOR THE TYPE IT NAMES
      assertThat(user.requestAccessOnType("Other", ACCESS.READ_RECORD)).as(defaultGroup).isTrue();
      assertThat(user.requestAccessOnFile(firstBucketId("Other"), ACCESS.READ_RECORD)).as(defaultGroup).isTrue();
      // AND THE DEFAULT GROUP FOR THE REST: ONLY WHAT IT NAMES IN A WAY THAT CAN BE READ
      assertThat(user.requestAccessOnType("Broken", ACCESS.READ_RECORD)).as(defaultGroup).isFalse();
      assertThat(user.requestAccessOnType("Granted", ACCESS.READ_RECORD)).as(defaultGroup)
          .isEqualTo(defaultGroup.contains("Granted"));
      assertThat(user.requestAccessOnType("Granted", ACCESS.UPDATE_RECORD)).as(defaultGroup).isFalse();
    }
  }

  /**
   * The groups of a user are copied into an array of names: an item that is not a name used to raise an
   * {@code ArrayStoreException} at the first request of the user on the database.
   */
  @Test
  void groupListItemThatIsNotANameIsNoGroup() {
    final JSONObject userConfiguration = new JSONObject("{\"name\":\"mixed\",\"databases\":{\"" + database.getName()
        + "\":[5,null,{\"name\":\"" + GROUP + "\"},[\"" + GROUP + "\"],true,\"" + GROUP + "\"]}}");
    final JSONObject groups = new JSONObject(
        "{\"" + GROUP + "\":{\"access\":[],\"types\":{\"Granted\":{\"access\":[\"readRecord\"]}}}}");
    final ServerSecurityUser user = new ServerSecurityUser(null, userConfiguration).withSyntheticGroupConfig(groups);

    final ServerSecurityDatabaseUser[] databaseUser = new ServerSecurityDatabaseUser[1];
    assertThatCode(() -> databaseUser[0] = user.getDatabaseUser(database)).doesNotThrowAnyException();

    assertThat(databaseUser[0].requestAccessOnType("Granted", ACCESS.READ_RECORD)).isTrue();
    assertThat(databaseUser[0].requestAccessOnType("Granted", ACCESS.UPDATE_RECORD)).isFalse();
    assertThat(databaseUser[0].requestAccessOnType("Other", ACCESS.READ_RECORD)).isFalse();
  }

  @Test
  void groupListMadeOfNoNameAtAllLeavesTheUserInNoGroup() {
    final JSONObject userConfiguration = new JSONObject(
        "{\"name\":\"numbers\",\"databases\":{\"" + database.getName() + "\":[1,2]}}");
    final JSONObject groups = new JSONObject(
        "{\"" + GROUP + "\":{\"access\":[],\"types\":{\"*\":{\"access\":[\"readRecord\"]}}}}");
    final ServerSecurityUser user = new ServerSecurityUser(null, userConfiguration).withSyntheticGroupConfig(groups);

    final ServerSecurityDatabaseUser[] databaseUser = new ServerSecurityDatabaseUser[1];
    assertThatCode(() -> databaseUser[0] = user.getDatabaseUser(database)).doesNotThrowAnyException();

    for (final ACCESS access : ACCESS.values())
      assertThat(databaseUser[0].requestAccessOnType("Granted", access)).as(access.toString()).isFalse();
  }

  private ServerSecurityDatabaseUser userOf(final String... groups) {
    return new ServerSecurityDatabaseUser(database.getName(), "limitedUser", groups);
  }

  private int firstBucketId(final String typeName) {
    return database.getSchema().getType(typeName).getBuckets(false).getFirst().getFileId();
  }
}
