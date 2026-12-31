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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Every {@code schema:} target answers by the read grants of the bound user, as {@code schema:types}, {@code schema:buckets} and
 * {@code schema:indexes} do: a bucket or an index asked by name that the user may not read is answered as one that does not exist,
 * figures counted over records are given only to a user who may read all of them, and a listing names only what the user may read.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaTargetReadGrantTest {
  private static final String PATH    = "target/databases/SchemaTargetReadGrantTest";
  private static final String CATALOG = "Catalog";
  private static final String LEDGER  = "Ledger";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    // the schema of a database with a security manager attached, as a server database has
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();

    database = factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE " + CATALOG);
    database.command("sql", "CREATE PROPERTY " + CATALOG + ".title STRING");
    database.command("sql", "CREATE INDEX ON " + CATALOG + " (title) UNIQUE");

    database.command("sql", "CREATE DOCUMENT TYPE " + LEDGER);
    database.command("sql", "CREATE PROPERTY " + LEDGER + ".reference STRING");
    database.command("sql", "CREATE INDEX ON " + LEDGER + " (reference) UNIQUE");

    database.transaction(() -> {
      // note and balance are declared by no type: only the records name them
      database.command("sql", "INSERT INTO " + CATALOG + " SET title = 'first', note = 'text'");
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO " + LEDGER + " SET reference = ?, balance = 10", "reference-" + i);
    });
  }

  @AfterEach
  void tearDown() {
    unbindUser();
    database.drop();
    factory.close();
  }

  @Test
  void bucketDetailDescribesOnlyABucketTheUserMayRead() {
    final String ledgerBucket = firstBucketOf(LEDGER);
    final String catalogBucket = firstBucketOf(CATALOG);

    bindUserWithoutReadOn(LEDGER);

    final String unknown = refusalOf("SELECT FROM schema:bucket:Missing_0");
    assertThat(refusalOf("SELECT FROM schema:bucket:" + ledgerBucket)).isEqualTo(unknown.replace("Missing_0", ledgerBucket));
    assertThat(single("SELECT FROM schema:bucket:" + catalogBucket).<Long>getProperty("totalActiveRecords")).isEqualTo(1L);

    unbindUser();
    assertThat(single("SELECT FROM schema:bucket:" + ledgerBucket).<Long>getProperty("totalActiveRecords")).isEqualTo(3L);
  }

  @Test
  void indexDetailDescribesOnlyAnIndexOfATypeTheUserMayRead() {
    final TypeIndex ledgerIndex = database.getSchema().getType(LEDGER).getPolymorphicIndexByProperties("reference");

    bindUserWithoutReadOn(LEDGER);

    final String unknown = refusalOf("SELECT FROM schema:index:Missing");
    // the index of the type and the index of one of its buckets
    for (final String name : List.of(ledgerIndex.getName(), ledgerIndex.getIndexesOnBuckets()[0].getName()))
      assertThat(refusalOf("SELECT FROM schema:index:`" + name + "`")).isEqualTo(unknown.replace("Missing", name));

    assertThat(single("SELECT FROM schema:index:`" + CATALOG + "[title]`").<String>getProperty("typeName")).isEqualTo(CATALOG);

    unbindUser();
    assertThat(single("SELECT FROM schema:index:`" + ledgerIndex.getName() + "`").<String>getProperty("typeName")).isEqualTo(
        LEDGER);
  }

  @Test
  void indexDetailCountsEntriesOnlyForAUserWhoReadsEveryBucketOfTheIndex() {
    database.command("sql", "CREATE DOCUMENT TYPE Asset");
    database.command("sql", "CREATE PROPERTY Asset.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE ReservedAsset EXTENDS Asset");
    database.command("sql", "CREATE INDEX ON Asset (code) UNIQUE_HASH");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Asset SET code = 'a'");
      database.command("sql", "INSERT INTO ReservedAsset SET code = 'b'");
      database.command("sql", "INSERT INTO ReservedAsset SET code = 'c'");
    });
    final String statement = "SELECT FROM schema:index:`Asset[code]`";

    bindUserWithoutReadOn("ReservedAsset");
    final Result restricted = single(statement);
    assertThat(restricted.<String>getProperty("typeName")).isEqualTo("Asset");
    assertThat(restricted.getPropertyNames()).doesNotContain("totalEntries", "globalDepth");

    bindUserWithoutReadOn(LEDGER);
    assertThat(single(statement).getPropertyNames()).contains("totalEntries", "globalDepth");

    unbindUser();
    assertThat(single(statement).getPropertyNames()).contains("totalEntries", "globalDepth");
  }

  @Test
  void dictionaryListsTheNamesOfWhatTheUserMayRead() {
    bindUserWithoutReadOn(LEDGER);

    final Result restricted = single("SELECT FROM schema:dictionary");
    final Map<String, Integer> names = restricted.getProperty("entries");
    assertThat(names).containsKeys(CATALOG, "title").doesNotContainKeys(LEDGER, "reference", "balance", "note");
    assertThat(restricted.<Integer>getProperty("totalEntries")).isEqualTo(names.size());

    // a user who reads every type gets the whole dictionary, the names no type declares included
    bindUserWithoutReadOn();
    assertThat(single("SELECT FROM schema:dictionary").<Map<String, Integer>>getProperty("entries"))
        .containsKeys(CATALOG, "title", "note", LEDGER, "reference", "balance");

    unbindUser();
    assertThat(single("SELECT FROM schema:dictionary").<Map<String, Integer>>getProperty("entries"))
        .containsKeys(CATALOG, "title", "note", LEDGER, "reference", "balance");
  }

  @Test
  void materializedViewsAreListedByTheReadGrantOnTheBackingType() {
    database.command("sql", "CREATE MATERIALIZED VIEW LedgerView AS SELECT reference FROM " + LEDGER);
    database.command("sql", "CREATE MATERIALIZED VIEW CatalogView AS SELECT title FROM " + CATALOG);

    bindUserWithoutReadOn(LEDGER, "LedgerView");
    assertThat(namesIn("schema:materializedViews")).containsExactly("CatalogView");

    unbindUser();
    assertThat(namesIn("schema:materializedViews")).containsExactly("CatalogView", "LedgerView");
  }

  @Test
  void materializedViewQueryIsShownWhenTheUserReadsWhatItNames() {
    database.command("sql", "CREATE MATERIALIZED VIEW LedgerView AS SELECT reference FROM " + LEDGER);
    database.command("sql",
        "CREATE MATERIALIZED VIEW NestedView AS SELECT title FROM " + CATALOG + " WHERE title IN (SELECT reference FROM " + LEDGER
            + ")");
    database.command("sql", "CREATE MATERIALIZED VIEW CatalogView AS SELECT title FROM " + CATALOG);
    // reads a bucket, so no type name in the query says what it reads
    database.command("sql", "CREATE MATERIALIZED VIEW BucketView AS SELECT reference FROM bucket:" + firstBucketOf(LEDGER));

    // the views are readable, one of the types some of them read is not
    bindUserWithoutReadOn(LEDGER);

    final Result ledgerView = viewRow("LedgerView");
    assertThat(ledgerView.getPropertyNames()).doesNotContain("query");
    assertThat(ledgerView.<List<String>>getProperty("sourceTypes")).isEmpty();

    final Result nestedView = viewRow("NestedView");
    assertThat(nestedView.getPropertyNames()).doesNotContain("query");
    assertThat(nestedView.<List<String>>getProperty("sourceTypes")).containsExactly(CATALOG);

    assertThat(viewRow("BucketView").getPropertyNames()).doesNotContain("query");

    final Result catalogView = viewRow("CatalogView");
    assertThat(catalogView.<String>getProperty("query")).isEqualTo("SELECT title FROM " + CATALOG);
    assertThat(catalogView.<List<String>>getProperty("sourceTypes")).containsExactly(CATALOG);

    unbindUser();
    for (final String view : List.of("LedgerView", "NestedView", "BucketView", "CatalogView"))
      assertThat(viewRow(view).<String>getProperty("query")).as(view).isNotBlank();
    assertThat(viewRow("LedgerView").<List<String>>getProperty("sourceTypes")).containsExactly(LEDGER);

    bindUserWithoutReadOn();
    for (final String view : List.of("LedgerView", "NestedView", "BucketView", "CatalogView"))
      assertThat(viewRow(view).<String>getProperty("query")).as(view).isNotBlank();
  }

  @Test
  void materializedViewQueryAsksTheGrantOnATypeItNamesOutsideFrom() {
    database.command("sql", "CREATE VERTEX TYPE Station");
    database.command("sql", "CREATE EDGE TYPE Supply");
    database.command("sql", "CREATE MATERIALIZED VIEW LinkView AS SELECT out('Supply').size() AS links FROM Station");
    database.command("sql", "CREATE MATERIALIZED VIEW IndexNameView AS SELECT '" + LEDGER + "[reference]' AS used FROM Station");
    database.command("sql", "CREATE MATERIALIZED VIEW AnyLinkView AS SELECT out().size() AS links FROM Station");

    bindUserWithoutReadOn("Supply", LEDGER);

    assertThat(viewRow("LinkView").getPropertyNames()).doesNotContain("query");
    assertThat(viewRow("IndexNameView").getPropertyNames()).doesNotContain("query");
    // names no type but the one it reads
    assertThat(viewRow("AnyLinkView").<String>getProperty("query")).contains("out()");

    bindUserWithoutReadOn("Catalog");
    assertThat(viewRow("LinkView").<String>getProperty("query")).contains("Supply");
    assertThat(viewRow("IndexNameView").<String>getProperty("query")).contains(LEDGER);
  }

  @Test
  void aQueryThatDoesNotParseIsShownOnlyToAUserWhoReadsEveryType() {
    final String query = "NOT A QUERY OF " + CATALOG;

    bindUserWithoutReadOn(LEDGER);
    assertThat(SecurityHelper.canReadQuery(database, SecurityHelper.currentUser(database), query)).isFalse();

    bindUserWithoutReadOn();
    assertThat(SecurityHelper.canReadQuery(database, SecurityHelper.currentUser(database), query)).isTrue();

    assertThat(SecurityHelper.canReadQuery(database, null, query)).isTrue();
  }

  @Test
  void continuousAggregatesFollowTheReadGrants() {
    database.command("sql", "CREATE TIMESERIES TYPE LedgerSamples TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE)");
    database.command("sql", "CREATE CONTINUOUS AGGREGATE LedgerHourly AS SELECT ts.timeBucket('1h', ts) AS hr, h, sum(v) AS total "
        + "FROM LedgerSamples GROUP BY hr, h");

    bindUserWithoutReadOn("LedgerSamples", "LedgerHourly");
    assertThat(namesIn("schema:continuousAggregates")).isEmpty();

    // the aggregate is readable, the type it reads is not
    bindUserWithoutReadOn("LedgerSamples");
    final Result restricted = single("SELECT FROM schema:continuousAggregates");
    assertThat(restricted.<String>getProperty("name")).isEqualTo("LedgerHourly");
    assertThat(restricted.getPropertyNames()).doesNotContain("query", "sourceType");

    bindUserWithoutReadOn(LEDGER);
    final Result granted = single("SELECT FROM schema:continuousAggregates");
    assertThat(granted.<String>getProperty("sourceType")).isEqualTo("LedgerSamples");
    assertThat(granted.<String>getProperty("query")).contains("LedgerSamples");

    unbindUser();
    assertThat(single("SELECT FROM schema:continuousAggregates").<String>getProperty("query")).contains("LedgerSamples");
  }

  @Test
  void analyticalViewListingNamesWhatTheUserMayRead() {
    database.command("sql", "CREATE VERTEX TYPE Station");
    database.command("sql", "CREATE PROPERTY Station.label STRING");
    database.command("sql", "CREATE VERTEX TYPE Depot");
    database.command("sql", "CREATE PROPERTY Depot.capacity INTEGER");
    database.command("sql", "CREATE EDGE TYPE Route");
    database.command("sql", "CREATE PROPERTY Route.length INTEGER");
    database.command("sql", "CREATE EDGE TYPE Supply");
    database.command("sql", "CREATE PROPERTY Supply.volume INTEGER");
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW network VERTEX TYPES (Station, Depot) EDGE TYPES (Route, Supply) "
        + "PROPERTIES (label, capacity) EDGE PROPERTIES (length, volume) UPDATE MODE OFF");

    bindUserWithoutReadOn("Depot", "Supply");

    for (final Result row : List.of(single("SELECT FROM schema:graphAnalyticalViews"),
        single("opencypher", "CALL db.analyticalView.list()"))) {
      assertThat(row.<String>getProperty("name")).isEqualTo("network");
      assertThat(row.<List<String>>getProperty("vertexTypes")).containsExactly("Station");
      assertThat(row.<List<String>>getProperty("edgeTypes")).containsExactly("Route");
      assertThat(row.<List<String>>getProperty("propertyFilter")).containsExactly("label");
      assertThat(row.<List<String>>getProperty("edgePropertyFilter")).containsExactly("length");
    }

    unbindUser();
    final Result row = single("SELECT FROM schema:graphAnalyticalViews");
    assertThat(row.<List<String>>getProperty("vertexTypes")).containsExactly("Station", "Depot");
    assertThat(row.<List<String>>getProperty("edgeTypes")).containsExactly("Route", "Supply");
    assertThat(row.<List<String>>getProperty("propertyFilter")).containsExactly("label", "capacity");
    assertThat(row.<List<String>>getProperty("edgePropertyFilter")).containsExactly("length", "volume");
  }

  private String firstBucketOf(final String typeName) {
    return database.getSchema().getType(typeName).getBuckets(false).getFirst().getName();
  }

  private Result single(final String statement) {
    return single("sql", statement);
  }

  private Result single(final String language, final String statement) {
    try (final ResultSet rs = database.query(language, statement)) {
      assertThat(rs.hasNext()).as(statement).isTrue();
      return rs.next();
    }
  }

  private Result viewRow(final String viewName) {
    return single("SELECT FROM schema:materializedViews WHERE name = '" + viewName + "'");
  }

  private List<String> namesIn(final String target) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + target)) {
      rs.forEachRemaining(r -> names.add(r.getProperty("name")));
    }
    return names;
  }

  private String refusalOf(final String statement) {
    final Throwable refusal = catchThrowable(() -> single(statement));
    assertThat(refusal).as(statement).isInstanceOf(SchemaException.class);
    return refusal.getMessage();
  }

  private void unbindUser() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  /** Binds a user who holds every grant on every type but the given ones. */
  private void bindUserWithoutReadOn(final String... typeNames) {
    final Set<String> refusedTypes = Set.of(typeNames);
    final Set<Integer> refusedFiles = new HashSet<>();
    for (final String typeName : refusedTypes)
      refusedFiles.addAll(database.getSchema().getType(typeName).getBucketIds(false));

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !refusedFiles.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return !refusedTypes.contains(typeName);
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }
}
