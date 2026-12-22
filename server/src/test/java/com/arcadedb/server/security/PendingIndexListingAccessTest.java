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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The definition of an index a truncate dropped and did not create again (issue #14339) is listed by {@code schema:indexes} as the
 * live indexes are: hidden from a user who cannot read the records of its type.
 */
class PendingIndexListingAccessTest extends BaseGraphServerTest {
  private static final String USER     = "pending-index-reader";
  private static final String PASSWORD = "pendingindexreader1";

  @Test
  void aPendingDefinitionIsListedOnlyToAUserWhoCanReadItsType() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    for (final String type : new String[] { "Readable", "Hidden" }) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".k STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (k) UNIQUE");
      database.getSchema().getEmbedded()
          .dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName(type + "[k]"))));
    }

    final ServerSecurity security = getServer(0).getSecurity();
    security.getDatabaseGroupsConfiguration(getDatabaseName()).put("pendingIndexReaders", new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("Readable", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.saveGroups();
    final ServerSecurityUser user = security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("pendingIndexReaders"))));
    try {
      assertThat(DatabaseUserContext.runAs(database, user, () -> listedIndexes(database))).as("the user who reads Readable only")
          .contains("Readable[k]").doesNotContain("Hidden[k]");
      assertThat(listedIndexes(database)).as("root").contains("Readable[k]", "Hidden[k]");
    } finally {
      security.dropUser(USER);
      security.getDatabaseGroupsConfiguration(getDatabaseName()).remove("pendingIndexReaders");
      security.saveGroups();
    }
  }

  /**
   * The failure of a UNIQUE rebuild names the duplicated key and a record: of a subtype, maybe, that the index covers and the reader
   * cannot read. The row shows it only to a user who can read every bucket the definition covers; to the others it says the build
   * failed, with no value. It was shown to whoever could read the declaring type.
   */
  @Test
  void theFailureOfADefinitionIsShownOnlyToAUserWhoCanReadEveryBucketItCovers() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Parent");
    database.command("sql", "CREATE PROPERTY Parent.k STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Secret EXTENDS Parent");
    database.command("sql", "CREATE INDEX ON Parent (k) UNIQUE");
    final LocalSchema schema = database.getSchema().getEmbedded();
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Parent[k]"))));
    database.transaction(() -> {
      database.newDocument("Secret").set("k", "confidential-value").save();
      database.newDocument("Secret").set("k", "confidential-value").save();
    });
    assertThat(schema.rebuildPendingIndexes(definition -> true)).as("the duplicate fails the build").isNotNull();
    assertThat(schema.getPendingIndexRebuild("Parent[k]").failure()).contains("confidential-value");

    final ServerSecurity security = getServer(0).getSecurity();
    security.getDatabaseGroupsConfiguration(getDatabaseName()).put("parentReaders", new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("Parent", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.saveGroups();
    final ServerSecurityUser user = security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("parentReaders"))));
    try {
      final String restricted = DatabaseUserContext.runAs(database, user, () -> upgradeWarningOf(database, "Parent[k]"));
      assertThat(restricted).as("listed to the user who reads Parent").isNotNull().doesNotContain("confidential-value")
          .contains("server log");
      assertThat(upgradeWarningOf(database, "Parent[k]")).as("root reads every bucket").contains("confidential-value");
    } finally {
      security.dropUser(USER);
      security.getDatabaseGroupsConfiguration(getDatabaseName()).remove("parentReaders");
      security.saveGroups();
    }
  }

  /**
   * The row of a definition is no index to a client that reads the listing as the list of the indexes there are: a remote
   * {@code existsIndex} answers false for it, as the embedded one does, and the index lookups of a remote type do not answer it. The
   * row is marked {@code pendingRebuild}, which tells it from an index that is there and not valid.
   */
  @Test
  void aPendingDefinitionIsNoIndexToARemoteClient() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Waiting");
    database.command("sql", "CREATE PROPERTY Waiting.k STRING");
    database.command("sql", "CREATE PROPERTY Waiting.v STRING");
    database.command("sql", "CREATE INDEX ON Waiting (k) UNIQUE");
    database.command("sql", "CREATE INDEX ON Waiting (v) NOTUNIQUE");
    database.getSchema().getEmbedded()
        .dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Waiting[k]"))));
    assertThat(database.getSchema().existsIndex("Waiting[k]")).isFalse();

    try (final RemoteDatabase remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(0), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS)) {
      assertThat(remote.getSchema().existsIndex("Waiting[k]")).as("a definition is no index").isFalse();
      assertThat(remote.getSchema().existsIndex("Waiting[v]")).as("an index is").isTrue();
      assertThat(remote.getSchema().getType("Waiting").getIndexByProperties("k")).isNull();
      assertThat(remote.getSchema().getType("Waiting").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Waiting[v]");

      try (final ResultSet rs = remote.query("sql", "SELECT FROM schema:indexes WHERE name = ?", "Waiting[k]")) {
        final Result row = rs.next();
        assertThat(row.<Boolean>getProperty("valid")).isFalse();
        assertThat(row.<Boolean>getProperty("pendingRebuild")).as("listed, and told from an index").isTrue();
      }
      // the filter the readiness checks of the benchmark workloads ask with
      for (final String name : new String[] { "Waiting[k]", "Waiting[v]" })
        try (final ResultSet rs = remote.query("sql", "SELECT FROM schema:indexes WHERE name = ? AND pendingRebuild IS NULL", name)) {
          assertThat(rs.hasNext()).as(name).isEqualTo(name.equals("Waiting[v]"));
        }
    }
  }

  private static String upgradeWarningOf(final DatabaseInternal database, final String name) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:indexes WHERE name = ?", name)) {
      return rs.hasNext() ? rs.next().getProperty("upgradeWarning") : null;
    }
  }

  private static List<String> listedIndexes(final DatabaseInternal database) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:indexes")) {
      rs.stream().forEach(r -> names.add(r.getProperty("name")));
    }
    return names;
  }
}
