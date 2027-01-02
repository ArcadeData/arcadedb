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
import com.arcadedb.engine.Bucket;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser.ACCESS;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The per-database grants, quotas and per-type bits a {@link ServerSecurityDatabaseUser} resolves from its groups, and the answers it
 * gives for what its snapshot does not cover.
 */
class ServerSecurityDatabaseUserAccessTest extends TestHelper {
  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String FULL        = "[\"createRecord\",\"readRecord\",\"updateRecord\",\"deleteRecord\"]";

  @BeforeEach
  void createTypes() {
    database.getSchema().createDocumentType("Post");
    database.getSchema().createDocumentType("Plain");
  }

  private ServerSecurityDatabaseUser user(final String name, final boolean denyAll, final JSONObject groups, final String... groupNames) {
    final ServerSecurityDatabaseUser user = new ServerSecurityDatabaseUser(database.getName(), name, groupNames, denyAll);
    user.refresh((DatabaseInternal) database, groups);
    return user;
  }

  private int fileOf(final String type) {
    return database.getSchema().getType(type).getBuckets(false).getFirst().getFileId();
  }

  private JSONObject ruled() {
    return new JSONObject("{\"g\":{\"access\":[\"updateSchema\"],\"types\":{\"Post\":{\"access\":" + FULL + ",\"privileges\":["
        + DENY_SECRET + "]},\"*\":{\"access\":" + FULL + "}}}}");
  }

  @Test
  void aDenyAllUserIsDeniedWhateverItsGroupsGrant() {
    final ServerSecurityDatabaseUser denied = user("root", true, ruled(), "g");
    assertThat(denied.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isFalse();
    assertThat(denied.requestAccessOnFile(fileOf("Plain"), ACCESS.READ_RECORD)).isFalse();
    assertThat(denied.requestAccessOnType("Plain", ACCESS.READ_RECORD)).isFalse();
    assertThat(denied.getAccessPolicy(fileOf("Post"))).isNull();
    assertThat(denied.hasRecordReadPolicies()).isFalse();
    assertThat(denied.isServerAdministrator()).isFalse();

    final ServerSecurityDatabaseUser allowed = user("root", false, ruled(), "g");
    assertThat(allowed.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    assertThat(allowed.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SECURITY)).isFalse();
    assertThat(allowed.requestAccessOnFile(fileOf("Plain"), ACCESS.READ_RECORD)).isTrue();
    assertThat(allowed.getAccessPolicy(fileOf("Post"))).isNotNull();
    assertThat(allowed.hasRecordReadPolicies()).isTrue();
    assertThat(allowed.isServerAdministrator()).isTrue();
  }

  @Test
  void aUserNeverConfiguredIsUnrestrictedAndCarriesNoPolicy() {
    final ServerSecurityDatabaseUser fresh = new ServerSecurityDatabaseUser(database.getName(), "u", new String[] { "g" });
    assertThat(fresh.getAccessPolicy(fileOf("Post"))).isNull();
    assertThat(fresh.requestAccessOnFile(fileOf("Post"), ACCESS.DELETE_RECORD)).isTrue();
    assertThat(fresh.requestAccessOnType("Post", ACCESS.DELETE_RECORD)).isTrue();
    assertThat(fresh.hasRecordReadPolicies()).isFalse();
    assertThat(fresh.getName()).isEqualTo("u");
    assertThat(fresh.getDatabaseName()).isEqualTo(database.getName());
    assertThat(fresh.getGroups()).containsExactly("g");

    fresh.addGroup("g");
    assertThat(fresh.getGroups()).containsExactly("g");
    fresh.addGroup("h");
    assertThat(fresh.getGroups()).containsExactlyInAnyOrder("g", "h");
  }

  @Test
  void aFileOrTypeTheSnapshotDoesNotHoldIsResolvedOrAllowedAndReportedOnce() {
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "g");
    final int past = user.currentAccess().fileAccess().length;
    final List<String> logged = new ArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        if (message != null && message.contains("not yet in security configuration"))
          logged.add(message);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        if (message != null && message.contains("not yet in security configuration"))
          logged.add(message);
      }

      @Override
      public void flush() {
      }
    });
    try {
      // a file no type involves, at and past the end of the snapshot: restricted by no type
      assertThat(user.requestAccessOnFile(past, ACCESS.DELETE_RECORD)).isTrue();
      assertThat(user.requestAccessOnFile(past, ACCESS.DELETE_RECORD)).isTrue();
      assertThat(user.getAccessPolicy(past)).isNull();
      assertThat(logged).hasSize(1);
      // a new configuration reports it again
      user.refresh((DatabaseInternal) database, user.currentAccess().configuredGroups());
      assertThat(user.requestAccessOnFile(past, ACCESS.DELETE_RECORD)).isTrue();
      assertThat(logged).hasSize(2);
    } finally {
      LogManager.instance().setLogger(previous);
    }

    // a name the schema does not know: the configuration's default answers it, and Post's entry does not
    assertThat(user.requestAccessOnType("NoSuchType", ACCESS.READ_RECORD)).isFalse();
    assertThat(user.requestAccessOnType("Post", ACCESS.READ_RECORD)).isTrue();
  }

  @Test
  void anAliasOfATypeHasTheTypesAccess() {
    database.command("sql", "ALTER TYPE Post ALIASES PostAlias");
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"]}}}}"), "g");
    assertThat(user.requestAccessOnType("PostAlias", ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("PostAlias", ACCESS.DELETE_RECORD)).isFalse();
  }

  @Test
  void theQuotasAreTheTightestOfTheGroupsAndTheDefaultGroupFillsIn() {
    final ServerSecurityDatabaseUser two = user("u", false, new JSONObject("{"
        + "\"a\":{\"access\":[],\"resultSetLimit\":10,\"readTimeout\":-1,\"types\":{}},"
        + "\"b\":{\"resultSetLimit\":5,\"readTimeout\":300,\"types\":{}},"
        + "\"c\":{\"resultSetLimit\":-1,\"readTimeout\":200,\"types\":{}},"
        + "\"d\":{\"resultSetLimit\":7,\"readTimeout\":250,\"types\":{}}}"), "a", "b", "c", "d");
    assertThat(two.getResultSetLimit()).isEqualTo(5L);
    assertThat(two.getReadTimeout()).isEqualTo(200L);

    final ServerSecurityDatabaseUser equal = user("u", false, new JSONObject("{"
        + "\"a\":{\"resultSetLimit\":5,\"readTimeout\":5,\"types\":{}},\"b\":{\"resultSetLimit\":5,\"readTimeout\":5,\"types\":{}}}"),
        "a", "b");
    assertThat(equal.getResultSetLimit()).isEqualTo(5L);
    assertThat(equal.getReadTimeout()).isEqualTo(5L);

    // no group of the user grants a database access: the default group's grants and quotas apply
    final ServerSecurityDatabaseUser fallback = user("u", false, new JSONObject("{"
        + "\"*\":{\"access\":[\"updateSchema\"],\"resultSetLimit\":3,\"readTimeout\":4,\"types\":{\"*\":{\"access\":[]}}},"
        + "\"a\":{\"resultSetLimit\":9,\"readTimeout\":2,\"types\":{}}}"), "a");
    assertThat(fallback.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    assertThat(fallback.getResultSetLimit()).isEqualTo(3L);
    assertThat(fallback.getReadTimeout()).isEqualTo(2L);

    final ServerSecurityDatabaseUser defaultTighter = user("u", false, new JSONObject("{"
        + "\"*\":{\"resultSetLimit\":20,\"readTimeout\":1,\"types\":{\"*\":{\"access\":[]}}},"
        + "\"a\":{\"resultSetLimit\":9,\"readTimeout\":-1,\"types\":{}}}"), "a");
    assertThat(defaultTighter.getResultSetLimit()).isEqualTo(9L);
    assertThat(defaultTighter.getReadTimeout()).isEqualTo(1L);

    final ServerSecurityDatabaseUser defaultUnlimited = user("u", false, new JSONObject("{"
        + "\"*\":{\"resultSetLimit\":-1,\"readTimeout\":-1,\"types\":{\"*\":{\"access\":[]}}},\"a\":{\"types\":{}}}"), "a");
    assertThat(defaultUnlimited.getResultSetLimit()).isEqualTo(-1L);
    assertThat(defaultUnlimited.getReadTimeout()).isEqualTo(-1L);

    // a configuration taken away leaves no database access and no quota
    fallback.updateDatabaseConfiguration(null);
    assertThat(fallback.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isFalse();
    assertThat(fallback.getResultSetLimit()).isEqualTo(-1L);
    assertThat(fallback.getReadTimeout()).isEqualTo(-1L);
  }

  @Test
  void thePairedExternalBucketFollowsTheUpdateGrantAndCarriesNoPolicy() {
    final LocalDocumentType post = (LocalDocumentType) database.getSchema().getType("Post");
    post.createProperty("blob", Type.STRING).setExternal(true);
    int external = -1;
    for (final Bucket bucket : database.getSchema().getBuckets())
      if (post.isExternalBucket(bucket.getFileId()))
        external = bucket.getFileId();
    assertThat(external).isNotEqualTo(-1);

    final ServerSecurityDatabaseUser updater = user("u", false, new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\",\"updateRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "g");
    assertThat(updater.requestAccessOnFile(external, ACCESS.CREATE_RECORD)).isTrue();
    assertThat(updater.requestAccessOnFile(external, ACCESS.DELETE_RECORD)).isTrue();
    assertThat(updater.requestAccessOnFile(fileOf("Post"), ACCESS.CREATE_RECORD)).isFalse();
    assertThat(updater.getAccessPolicy(external)).isNull();
    assertThat(updater.getAccessPolicy(fileOf("Post"))).isNotNull();

    final ServerSecurityDatabaseUser reader = user("u", false, new JSONObject(
        "{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"]}}}}"), "g");
    assertThat(reader.requestAccessOnFile(external, ACCESS.CREATE_RECORD)).isFalse();
    assertThat(reader.requestAccessOnFile(external, ACCESS.DELETE_RECORD)).isFalse();
    assertThat(reader.requestAccessOnFile(external, ACCESS.READ_RECORD)).isTrue();
  }

  /** Collects the messages of the log lines containing {@code fragment} while {@code body} runs. */
  private static List<String> logged(final String fragment, final Runnable body) {
    final List<String> lines = new ArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      private void keep(final String message) {
        if (message != null && message.contains(fragment))
          lines.add(message);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        keep(message);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        keep(message);
      }

      @Override
      public void flush() {
      }
    });
    try {
      body.run();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    return lines;
  }

  @Test
  void zeroIsALimitAndTheTightestLimitWins() {
    final ServerSecurityDatabaseUser zeroFirst = user("u", false, new JSONObject(
        "{\"a\":{\"resultSetLimit\":0,\"readTimeout\":0,\"types\":{}},\"b\":{\"resultSetLimit\":5,\"readTimeout\":5,\"types\":{}}}"),
        "a", "b");
    assertThat(zeroFirst.getResultSetLimit()).isEqualTo(0L);
    assertThat(zeroFirst.getReadTimeout()).isEqualTo(0L);
    final ServerSecurityDatabaseUser zeroLast = user("u", false, new JSONObject(
        "{\"a\":{\"resultSetLimit\":5,\"readTimeout\":5,\"types\":{}},\"b\":{\"resultSetLimit\":0,\"readTimeout\":0,\"types\":{}}}"),
        "a", "b");
    assertThat(zeroLast.getResultSetLimit()).isEqualTo(0L);
    assertThat(zeroLast.getReadTimeout()).isEqualTo(0L);
  }

  @Test
  void anUnknownDatabaseAccessGrantsNothingAndIsReported() {
    final List<String> lines = logged("Ignoring unknown database access", () -> {
      final ServerSecurityDatabaseUser user = user("u", false, new JSONObject(
          "{\"g\":{\"access\":[\"fly\",\"updateSchema\"],\"types\":{}}}"), "g");
      assertThat(user.requestAccessOnDatabase(DATABASE_ACCESS.UPDATE_SCHEMA)).isTrue();
    });
    assertThat(lines).hasSize(1);
  }

  @Test
  void aMissingFileConfigurationKeepsThePublishedOne() {
    final ServerSecurityDatabaseUser user = user("u", false, ruled(), "g");
    user.updateFileAccess((DatabaseInternal) database, null);
    assertThat(user.getAccessPolicy(fileOf("Post"))).isNotNull();
    // the policy of a file is the one of the snapshot, not one resolved again on every call
    assertThat(user.getAccessPolicy(fileOf("Post"))).isSameAs(user.getAccessPolicy(fileOf("Post")));
  }

  @Test
  void aPropertyReadRuleAloneMakesTheUserCarryReadPolicies() {
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],"
        + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}]}}}}"), "g");
    assertThat(user.hasRecordReadPolicies()).isTrue();

    final ServerSecurityDatabaseUser writeOnly = user("u", false, new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":[\"readRecord\"],"
        + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"ssn\"]}]}}}}"), "g");
    assertThat(writeOnly.getAccessPolicy(fileOf("Post"))).isNotNull();
    assertThat(writeOnly.hasRecordReadPolicies()).isFalse();
  }

  @Test
  void aFileOfNoTypeInsideTheSnapshotIsAllowedWithoutBeingReported() {
    database.getSchema().getType("Post").createProperty("name", Type.STRING);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Post", "name");
    final ServerSecurityDatabaseUser user = user("u", false, ruled(), "g");
    final int indexFile = ((TypeIndex) database.getSchema().getIndexByName("Post[name]")).getIndexesOnBuckets()[0].getFileId();
    assertThat(indexFile).isLessThan(user.currentAccess().fileAccess().length);
    final List<String> lines = logged("not yet in security configuration",
        () -> assertThat(user.requestAccessOnFile(indexFile, ACCESS.DELETE_RECORD)).isTrue());
    assertThat(lines).isEmpty();
  }

  @Test
  void aMalformedEntryAndAnUnenforceableRuleAreReportedOncePerConfiguration() {
    database.command("sql", "CREATE TIMESERIES TYPE Meter TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final JSONObject groups = new JSONObject("{\"g\":{\"types\":{"
        + "\"Post\":{\"access\":[\"readRecord\"],\"privileges\":[{\"effect\":\"deny\",\"action\":\"explode\"}]},"
        + "\"Meter\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}");
    final ServerSecurityDatabaseUser[] user = new ServerSecurityDatabaseUser[1];
    final List<String> malformed = logged("malformed privilege", () -> {
      user[0] = user("u", false, groups, "g");
      user[0].requestAccessOnFile(fileOf("Post"), ACCESS.READ_RECORD);
      user[0].refresh((DatabaseInternal) database, groups);
    });
    // once for the first configuration, once again for the refreshed one
    assertThat(malformed).hasSize(2);

    final List<String> unenforceable = logged("cannot enforce", () -> {
      user[0].refresh((DatabaseInternal) database, groups);
      user[0].refresh((DatabaseInternal) database, groups);
    });
    assertThat(unenforceable).hasSize(2);
  }

  @Test
  void aTimeSeriesTypeWithOnlyAPropertyWriteRuleIsReadable() {
    database.command("sql", "CREATE TIMESERIES TYPE Probe TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{\"Probe\":{\"access\":[\"readRecord\"],"
        + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"host\"]}]}}}}"), "g");
    assertThat(user.requestAccessOnType("Probe", ACCESS.READ_RECORD)).isTrue();
  }

  @Test
  void aTimeSeriesTypeWithAPropertyWriteRuleCannotBeAppendedTo() {
    database.command("sql", "CREATE TIMESERIES TYPE Gauge TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final JSONObject groups = new JSONObject("{\"g\":{\"types\":{\"Gauge\":{\"access\":[\"readRecord\",\"createRecord\"],"
        + "\"privileges\":[{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"host\"]}]},"
        + "\"Quiet\":{\"access\":[\"readRecord\",\"createRecord\"],\"privileges\":[]}}}}");
    database.command("sql", "CREATE TIMESERIES TYPE Quiet TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final ServerSecurityDatabaseUser[] user = new ServerSecurityDatabaseUser[1];
    // a sample is a record created on a type that owns no bucket, which the property rule cannot be attached to: refused rather than
    // appended without the rule, and said once per configuration
    final List<String> lines = logged("cannot enforce", () -> {
      user[0] = user("u", false, groups, "g");
      user[0].requestAccessOnType("Gauge", ACCESS.CREATE_RECORD);
      user[0].requestAccessOnType("Gauge", ACCESS.CREATE_RECORD);
    });
    assertThat(lines).hasSize(1);
    assertThat(user[0].requestAccessOnType("Gauge", ACCESS.CREATE_RECORD)).isFalse();
    // it stays readable, and a time series type with no rule is appended to as before
    assertThat(user[0].requestAccessOnType("Gauge", ACCESS.READ_RECORD)).isTrue();
    assertThat(user[0].requestAccessOnType("Quiet", ACCESS.CREATE_RECORD)).isTrue();
  }

  @Test
  void aRecordRuleIsToldFromAPropertyMaskAndTheAnswerFollowsAGroupChange() {
    final String mask = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";
    final JSONObject masked = new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":" + FULL + ",\"privileges\":[" + mask + "]}}}}");
    final JSONObject ruled = new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":" + FULL + ",\"privileges\":[" + DENY_SECRET + "]}}}}");
    final JSONObject plain = new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":" + FULL + "}}}}");

    final ServerSecurityDatabaseUser user = user("u", false, masked, "g");
    // a mask hides no record: the user holds read policies, and no record rule
    assertThat(user.hasRecordReadPolicies()).isTrue();
    assertThat(user.hasRecordReadRules()).isFalse();

    user.refresh((DatabaseInternal) database, ruled);
    assertThat(user.hasRecordReadPolicies()).isTrue();
    assertThat(user.hasRecordReadRules()).isTrue();

    user.refresh((DatabaseInternal) database, masked);
    assertThat(user.hasRecordReadRules()).isFalse();

    user.refresh((DatabaseInternal) database, plain);
    assertThat(user.hasRecordReadPolicies()).isFalse();
    assertThat(user.hasRecordReadRules()).isFalse();

    // a rule on any one type is enough, and a user denied everything holds none
    assertThat(user("u", false, new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":" + FULL + "},\"Plain\":{\"access\":" + FULL
        + ",\"privileges\":[" + DENY_SECRET + "]}}}}"), "g").hasRecordReadRules()).isTrue();
    assertThat(user("u", true, ruled, "g").hasRecordReadRules()).isFalse();
  }

  @Test
  void everyKindOfRuleOnATimeSeriesTypeClearsExactlyTheBitItCannotEnforce() {
    final String recordRule = DENY_SECRET;
    final String propertyRead = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"host\"]}";
    final String propertyWrite = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"host\"]}";
    // privileges of the entry -> whether the type stays readable, whether a sample can be appended
    final Object[][] cases = { { "[]", true, true }, { "[" + recordRule + "]", false, true }, { "[" + propertyRead + "]", false, true },
        { "[" + propertyWrite + "]", true, false }, { "[" + recordRule + "," + propertyWrite + "]", false, false },
        { "[{\"effect\":\"deny\",\"action\":\"deleteRecord\"}]", true, true } };
    for (final Object[] c : cases) {
      database.command("sql", "DROP TYPE Series IF EXISTS UNSAFE");
      database.command("sql", "CREATE TIMESERIES TYPE Series TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
      final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{\"Series\":{\"access\":" + FULL
          + ",\"privileges\":" + c[0] + "}}}}"), "g");
      assertThat(user.requestAccessOnType("Series", ACCESS.READ_RECORD)).as("read with %s", c[0]).isEqualTo(c[1]);
      assertThat(user.requestAccessOnType("Series", ACCESS.CREATE_RECORD)).as("create with %s", c[0]).isEqualTo(c[2]);
      // no other bit is touched
      assertThat(user.requestAccessOnType("Series", ACCESS.UPDATE_RECORD)).as("update with %s", c[0]).isTrue();
    }
  }

  @Test
  void aTimeSeriesTypeWithNoEntryAtAllIsAppendedToAndRead() {
    database.command("sql", "CREATE TIMESERIES TYPE Bare TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{\"*\":{\"access\":" + FULL + "}}}}"), "g");
    assertThat(user.requestAccessOnType("Bare", ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("Bare", ACCESS.CREATE_RECORD)).isTrue();
  }

  @Test
  void aPropertyWriteRuleOnATypeWithBucketsKeepsItsCreateBit() {
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{\"Post\":{\"access\":" + FULL
        + ",\"privileges\":[{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"ssn\"]}]}}}}"), "g");
    // the rule is enforced per record by the engine, so the type stays creatable
    assertThat(user.requestAccessOnType("Post", ACCESS.CREATE_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("Post", ACCESS.READ_RECORD)).isTrue();
  }

  @Test
  void aTimeSeriesTypeWithoutAReadRuleKeepsItsReadBit() {
    database.command("sql", "CREATE TIMESERIES TYPE Sensor TIMESTAMP ts TAGS (host STRING) FIELDS (v DOUBLE)");
    final ServerSecurityDatabaseUser user = user("u", false, new JSONObject("{\"g\":{\"types\":{"
        + "\"Sensor\":{\"access\":[\"readRecord\",\"deleteRecord\"],\"privileges\":[{\"effect\":\"deny\",\"action\":\"deleteRecord\"}]},"
        + "\"Post\":{\"access\":[\"readRecord\"],\"privileges\":[" + DENY_SECRET + "]}}}}"), "g");
    assertThat(user.requestAccessOnType("Sensor", ACCESS.READ_RECORD)).isTrue();
    assertThat(user.requestAccessOnType("Sensor", ACCESS.DELETE_RECORD)).isFalse();
    // a type with buckets keeps its read bit under a read rule: the rule is enforced per record
    assertThat(user.requestAccessOnType("Post", ACCESS.READ_RECORD)).isTrue();
  }
}
