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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The checks and listings of {@link SecurityHelper} against a user that denies exactly the files and types it names: a type whose
 * buckets disagree, a subtype the supertype's index reaches, a type with no bucket, and a property a read rule may hide.
 */
class SecurityHelperTest {
  private static final String PATH = "target/databases/SecurityHelperTest";

  /** Denies READ on the files and type names it holds, and carries the read policies it is given. */
  private static final class ScriptedUser implements SecurityDatabaseUser {
    final Set<Integer>                   deniedFiles = new HashSet<>();
    final Set<String>                    deniedTypes = new HashSet<>();
    final Map<Integer, TypeAccessPolicy> policies    = new HashMap<>();

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != ACCESS.READ_RECORD || !deniedFiles.contains(fileId);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access != ACCESS.READ_RECORD || !deniedTypes.contains(typeName);
    }

    @Override
    public TypeAccessPolicy getAccessPolicy(final int fileId) {
      return policies.get(fileId);
    }

    @Override
    public boolean hasRecordReadPolicies() {
      return !policies.isEmpty();
    }

    @Override
    public String getName() {
      return "scripted";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }

  private DatabaseFactory  factory;
  private DatabaseInternal database;
  private ScriptedUser     user;
  private int              multiSecondBucket;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (DatabaseInternal) factory.create();
    final Schema schema = database.getSchema();

    final DocumentType open = schema.createDocumentType("Open");
    open.createProperty("name", Type.STRING);
    open.createProperty("secret", Type.STRING);
    schema.createDocumentType("Closed").createProperty("name", Type.STRING);
    schema.createDocumentType("Parent").createProperty("name", Type.STRING);
    schema.buildDocumentType().withName("Child").withSuperType("Parent").create();
    schema.buildDocumentType().withName("NoBuckets").withTotalBuckets(0).create();
    schema.buildDocumentType().withName("Multi").withTotalBuckets(2).create().createProperty("name", Type.STRING);
    final DocumentType ref = schema.createDocumentType("Ref");
    ref.createProperty("plain", Type.STRING);
    ref.createProperty("toClosed", Type.LINK).setOfType("Closed");
    ref.createProperty("toOpen", Type.LINK).setOfType("Open");
    ref.createProperty("tags", Type.LIST).setOfType("STRING");
    ref.createProperty("counts", Type.MAP).setOfType("INTEGER");
    ref.createProperty("opens", Type.LIST).setOfType("Open");
    ref.createProperty("closeds", Type.LIST).setOfType("Closed");

    for (final String typeName : new String[] { "Open", "Closed", "Parent", "Multi" })
      schema.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, typeName, "name");
    schema.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Open", "secret");
    schema.buildManualIndex("manual", new Type[] { Type.STRING }).withType(Schema.INDEX_TYPE.LSM_TREE).create();

    user = new ScriptedUser();
    deny("Closed");
    deny("Child");
    user.deniedTypes.add("NoBuckets");
    final List<Integer> multi = schema.getType("Multi").getBucketIds(false);
    multiSecondBucket = multi.get(1);
    user.deniedFiles.add(multiSecondBucket);
    final TypeAccessPolicy hideSecret = TypeAccessPolicy.of(true,
        List.of(new JSONObject("{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"secret\"]}")));
    for (final int bucketId : schema.getType("Open").getBucketIds(false))
      user.policies.put(bucketId, hideSecret);
  }

  private void deny(final String typeName) {
    user.deniedFiles.addAll(database.getSchema().getType(typeName).getBucketIds(false));
  }

  private void bind(final SecurityDatabaseUser bound) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(bound);
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    bind(null);
    database.drop();
    factory.close();
  }

  private DocumentType type(final String name) {
    return database.getSchema().getType(name);
  }

  private Index index(final String name) {
    return database.getSchema().getIndexByName(name);
  }

  private static final SecurityDatabaseUser.ACCESS READ   = SecurityDatabaseUser.ACCESS.READ_RECORD;
  private static final SecurityDatabaseUser.ACCESS UPDATE = SecurityDatabaseUser.ACCESS.UPDATE_RECORD;

  @Test
  void typeChecksAskTheFirstBucketOrTheTypeName() {
    bind(user);
    SecurityHelper.checkAccessOnType(database, null, READ);
    SecurityHelper.checkAccessOnType(database, type("Open"), READ);
    SecurityHelper.checkAccessOnType(database, type("Closed"), UPDATE);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnType(database, type("Closed"), READ)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnType(database, type("NoBuckets"), READ)).isInstanceOf(SecurityException.class);
    SecurityHelper.checkAccessOnType(database, type("NoBuckets"), UPDATE);
    // the first bucket of Multi is readable
    SecurityHelper.checkAccessOnType(database, type("Multi"), READ);
  }

  @Test
  void aReadOfATypeAsksEveryBucketOfItsSubtypes() {
    bind(user);
    SecurityHelper.checkReadOnTypeAndSubTypes(database, null);
    SecurityHelper.checkReadOnTypeAndSubTypes(database, type("Open"));
    assertThatThrownBy(() -> SecurityHelper.checkReadOnTypeAndSubTypes(database, type("Parent"))).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkReadOnTypeAndSubTypes(database, type("Multi"))).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkReadOnTypeAndSubTypes(database, type("NoBuckets")))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void anIndexedBucketSearchAsksTheBucketsAndTheKeys() {
    bind(user);
    final TypeIndex multi = (TypeIndex) index("Multi[name]");
    SecurityHelper.checkReadOnIndexedBuckets(database, List.of(multi.getIndexesOnBuckets()[0].getAssociatedBucketId() == multiSecondBucket ?
        multi.getIndexesOnBuckets()[1] :
        multi.getIndexesOnBuckets()[0]));
    assertThatThrownBy(() -> SecurityHelper.checkReadOnIndexedBuckets(database, List.of(multi.getIndexesOnBuckets())))
        .isInstanceOf(SecurityException.class);
    // a type index names no bucket: the hierarchy of its type is asked
    SecurityHelper.checkReadOnIndexedBuckets(database, List.of(index("Open[name]")));
    assertThatThrownBy(() -> SecurityHelper.checkReadOnIndexedBuckets(database, List.of(index("Parent[name]"))))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkReadOnIndexedBuckets(database, List.of(index("Open[secret]"))))
        .isInstanceOf(SecurityException.class).hasMessageContaining("secret");
  }

  @Test
  void anIndexCheckAsksItsTypeAndForAReadItsKeys() {
    bind(user);
    SecurityHelper.checkAccessOnIndex(database, index("manual"), READ);
    SecurityHelper.checkAccessOnIndex(database, index("Open[name]"), READ);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndex(database, index("Closed[name]"), READ))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndex(database, index("Open[secret]"), READ))
        .isInstanceOf(SecurityException.class).hasMessageContaining("secret");
    // only a read discloses the keys
    SecurityHelper.checkAccessOnIndex(database, index("Open[secret]"), UPDATE);
  }

  @Test
  void anEntryCheckAsksEveryBucketTheIndexHoldsEntriesOf() {
    bind(user);
    final TypeIndex multi = (TypeIndex) index("Multi[name]");
    SecurityHelper.checkAccessOnIndexEntries(database, index("Open[name]"), READ);
    SecurityHelper.checkAccessOnIndexEntries(database, multi, UPDATE);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndexEntries(database, multi, READ)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndexEntries(database, index("Closed[name]"), READ))
        .isInstanceOf(SecurityException.class);
    // the entries are the stored keys: a key the user may not read refuses them, every bucket readable or not
    assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndexEntries(database, index("Open[secret]"), READ))
        .isInstanceOf(SecurityException.class).hasMessageContaining("secret");
    for (final Index bucketIndex : multi.getIndexesOnBuckets())
      if (bucketIndex.getAssociatedBucketId() == multiSecondBucket)
        assertThatThrownBy(() -> SecurityHelper.checkAccessOnIndexEntries(database, bucketIndex, READ))
            .isInstanceOf(SecurityException.class);
      else
        SecurityHelper.checkAccessOnIndexEntries(database, bucketIndex, READ);
  }

  @Test
  void listingsLeaveOutWhatTheUserMayNotRead() {
    final int every = database.getSchema().getTypes().size();
    assertThat(SecurityHelper.readableTypes(database)).hasSize(every);
    assertThat(SecurityHelper.isReadable(database, type("Closed"))).isTrue();
    assertThat(SecurityHelper.isReadable(database, index("Closed[name]"))).isTrue();
    assertThat(SecurityHelper.canAccessType(database, type("Closed"), READ)).isTrue();

    bind(user);
    assertThat(SecurityHelper.readableTypes(database)).extracting(DocumentType::getName)
        .contains("Open", "Parent", "Multi", "Ref").doesNotContain("Closed", "Child", "NoBuckets");
    assertThat(SecurityHelper.isReadable(database, type("Open"))).isTrue();
    assertThat(SecurityHelper.isReadable(database, type("Closed"))).isFalse();
    assertThat(SecurityHelper.isReadable(database, type("NoBuckets"))).isFalse();
    assertThat(SecurityHelper.isReadable(database, index("Closed[name]"))).isFalse();
    assertThat(SecurityHelper.isReadable(database, index("Open[name]"))).isTrue();
    assertThat(SecurityHelper.isReadable(database, index("manual"))).isTrue();
    assertThat(SecurityHelper.canAccessType(database, type("Closed"), READ)).isFalse();
    assertThat(SecurityHelper.canAccessType(database, type("Multi"), READ)).isTrue();

    assertThat(SecurityHelper.isAnyReadable(database, List.of())).isTrue();
    assertThat(SecurityHelper.isAnyReadable(database, List.of(index("Closed[name]")))).isFalse();
    assertThat(SecurityHelper.isAnyReadable(database, List.of(index("Closed[name]"), index("Open[name]")))).isTrue();
    bind(null);
    assertThat(SecurityHelper.isAnyReadable(database, List.of(index("Closed[name]")))).isTrue();
  }

  @Test
  void namesAndQueriesAreShownOnlyForReadableTypes() {
    final ScriptedUser everything = new ScriptedUser();
    assertThat(SecurityHelper.canReadEveryType(database, null)).isTrue();
    assertThat(SecurityHelper.canReadEveryType(database, everything)).isTrue();
    assertThat(SecurityHelper.canReadEveryType(database, user)).isFalse();

    final Set<String> names = SecurityHelper.readableNames(database, user);
    assertThat(names).contains("Open", "name", "secret", "Ref", "toClosed").doesNotContain("Closed", "Child");

    assertThat(SecurityHelper.readableTypeNames(database, null, List.of("Closed", "Open"))).containsExactly("Closed", "Open");
    assertThat(SecurityHelper.readableTypeNames(database, user, List.of("Closed", "Open", "NoSuchType")))
        .containsExactly("Open", "NoSuchType");

    // a user who reads everything is shown any text, parsed or not
    assertThat(SecurityHelper.canReadQuery(database, everything, "not a query (")).isTrue();
    assertThat(SecurityHelper.canReadQuery(database, user, "SELECT FROM Open")).isTrue();
    assertThat(SecurityHelper.canReadQuery(database, user, "SELECT FROM Open WHERE name IN (SELECT name FROM Closed)")).isFalse();
    assertThat(SecurityHelper.canReadQuery(database, user, "SELECT FROM Closed")).isFalse();
    assertThat(SecurityHelper.canReadQuery(database, user, "not a query (")).isFalse();
  }

  @Test
  void aDeclaredTypeIsShownOnlyWhenReadable() {
    final DocumentType ref = type("Ref");
    assertThat(SecurityHelper.readableOfType(database, ref.getProperty("plain"))).isNull();
    assertThat(SecurityHelper.readableOfType(database, ref.getProperty("toClosed"))).isEqualTo("Closed");
    assertThat(SecurityHelper.readableOfType(database, null, ref.getProperty("toClosed"))).isEqualTo("Closed");

    bind(user);
    assertThat(SecurityHelper.readableOfType(database, ref.getProperty("plain"))).isNull();
    assertThat(SecurityHelper.readableOfType(database, ref.getProperty("toClosed"))).isNull();
    assertThat(SecurityHelper.readableOfType(database, ref.getProperty("toOpen"))).isEqualTo("Open");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("plain"))).isNull();
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("tags"))).isEqualTo("STRING");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("counts"))).isEqualTo("INTEGER");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("opens"))).isEqualTo("Open");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("closeds"))).isNull();

    // a collection of a scalar names no schema type, even when a type the user may not read carries the same name
    database.getSchema().createDocumentType("SHORT");
    user.deniedFiles.addAll(type("SHORT").getBucketIds(false));
    ref.createProperty("shorts", Type.LIST).setOfType("SHORT");
    ref.createProperty("shortMap", Type.MAP).setOfType("SHORT");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("shorts"))).isEqualTo("SHORT");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("shortMap"))).isEqualTo("SHORT");
    ref.createProperty("shortLink", Type.LINK).setOfType("SHORT");
    assertThat(SecurityHelper.readableOfType(database, user, ref.getProperty("shortLink"))).isNull();
  }

  @Test
  void aFileCheckFollowsTheBoundUserOrTheOpenDatabase(@TempDir final Path directory) throws Exception {
    final int closed = type("Closed").getBucketIds(false).getFirst();
    assertThat(SecurityHelper.canAccessFile(database, closed, READ)).isTrue();
    bind(user);
    assertThat(SecurityHelper.canAccessFile(database, closed, READ)).isFalse();
    assertThat(SecurityHelper.canAccessFile(database, closed, UPDATE)).isTrue();
    assertThat(SecurityHelper.currentUser(database)).isSameAs(user);

    // a thread with no context has no user
    final AtomicReference<Object> seen = new AtomicReference<>("unset");
    final Thread fresh = new Thread(() -> seen.set(SecurityHelper.currentUser(database)));
    fresh.start();
    fresh.join();
    assertThat(seen.get()).isNull();

    // a closed database with no bound user answers no
    try (final DatabaseFactory other = new DatabaseFactory(directory.resolve("closed").toString())) {
      final DatabaseInternal db = (DatabaseInternal) other.create();
      final int bucket = db.getSchema().createDocumentType("X").getBucketIds(false).getFirst();
      assertThat(SecurityHelper.canAccessFile(db, bucket, READ)).isTrue();
      db.close();
      assertThat(SecurityHelper.canAccessFile(db, bucket, READ)).isFalse();
    }
  }

  @Test
  void anUnsecuredDatabaseHasNoReadRulesWhoeverIsBound(@TempDir final Path directory) {
    try (final DatabaseFactory other = new DatabaseFactory(directory.resolve("unsecured").toString())) {
      final Database db = other.create();
      try {
        DatabaseContext.INSTANCE.init((DatabaseInternal) db).setCurrentUser(user);
        assertThat(SecurityHelper.hasFineGrainedReadRules(db)).isFalse();
      } finally {
        DatabaseContext.INSTANCE.init((DatabaseInternal) db).setCurrentUser(null);
        db.drop();
      }
    }
  }

  @Test
  void aCandidateIsReadableWithoutALookupForAUserWithoutRules() {
    // no rule to evaluate: the candidate is not loaded, so even an RID with no record passes to the caller, which loads it
    final RID missing = new RID(type("Open").getBucketIds(false).getFirst(), 999_999L);
    assertThat(SecurityHelper.isRecordReadable(database, missing)).isTrue();
    bind(user);
    assertThat(SecurityHelper.isRecordReadable(database, missing)).isFalse();
  }
}
