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
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.vector.RecordPredicateRidSet;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.PredicateRidSet;
import com.arcadedb.query.search.FullTextQuery;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The index consumers a record rule or a property mask must reach: full-text entry points outside a WHERE, more-like-this, the
 * search services, a geo predicate, DELETE FROM INDEX, the schema index detail and the vector predicate listing.
 */
class FineGrainedSearchTest {
  private static final String   PATH        = "target/databases/FineGrainedSearchTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String   DENY_NOTE   = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"note\"]}";
  private static final String   POLYGON     = "geo.geomFromText('POLYGON((9 44, 11 44, 11 46, 9 46, 9 44))')";

  private DatabaseFactory factory;
  private Database        database;
  private RID             visible, hidden;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.name STRING");
    database.command("sql", "CREATE PROPERTY Doc.body STRING");
    database.command("sql", "CREATE PROPERTY Doc.note STRING");
    database.command("sql", "CREATE PROPERTY Doc.secret BOOLEAN");
    database.command("sql", "CREATE PROPERTY Doc.coords STRING");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.command("sql", "CREATE INDEX ON Doc (note) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.command("sql", "CREATE INDEX ON Doc (name) UNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (coords) GEOSPATIAL");

    database.transaction(() -> {
      visible = database.newDocument("Doc").set("name", "v").set("body", "zebra quartz unique").set("note", "zebra quartz")
          .set("secret", false).set("coords", "POINT(10 45)").save().getIdentity();
      hidden = database.newDocument("Doc").set("name", "h").set("body", "zebra quartz unique").set("note", "zebra quartz")
          .set("secret", true).set("coords", "POINT(10.01 45.01)").save().getIdentity();
    });
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private void restrictRecords() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_SECRET).bind();
  }

  private void maskNote() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_NOTE).bind();
  }

  private List<RID> rids(final String sql, final Object... params) {
    final List<RID> rids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        rids.add(r.isElement() ? r.getIdentity().get() : new RID(r.getProperty("@rid").toString()));
      }
    }
    return rids;
  }

  @Test
  void searchIndexOutsideAWhereOmitsTheHiddenRecord() {
    assertThat(rids("SELECT expand(search_index('Doc[body]', 'zebra'))")).containsExactlyInAnyOrder(visible, hidden);
    assertThat(rids("SELECT FROM Doc WHERE search_fields(['body'], 'zebra') = true")).containsExactlyInAnyOrder(visible, hidden);

    restrictRecords();
    assertThat(rids("SELECT expand(search_index('Doc[body]', 'zebra'))")).containsExactly(visible);
    assertThat(rids("SELECT FROM Doc WHERE search_fields(['body'], 'zebra') = true")).containsExactly(visible);
    assertThat(rids("SELECT FROM Doc WHERE search_index('Doc[body]', 'zebra') = true")).containsExactly(visible);
  }

  @Test
  void aLimitedSearchIsNotFilledByTheHiddenRecord() {
    restrictRecords();
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[body]");
    assertThat(FullTextSearch.search(index, "zebra", 1)).containsOnlyKeys(visible);
    assertThat(FullTextSearch.search(List.of(index), "zebra", 1)).containsOnlyKeys(visible);
  }

  @Test
  void aMaskedIndexedPropertyRefusesEveryFullTextEntryPoint() {
    maskNote();
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[note]");
    assertThatThrownBy(() -> FullTextSearch.search(index, "zebra", -1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> FullTextSearch.search(List.of(index), "zebra", -1)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rids("SELECT expand(search_index('Doc[note]', 'zebra'))")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rids("SELECT expand(search_index_more('Doc[note]', [?]))", visible))
        .isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rids("SELECT FROM Doc WHERE search_fields_more(['note'], [?]) = true", visible))
        .isInstanceOf(SecurityException.class);
    // an index over a property that stays readable is still searched
    assertThat(rids("SELECT expand(search_index('Doc[body]', 'zebra'))")).containsExactlyInAnyOrder(visible, hidden);
  }

  @Test
  void moreLikeThisOmitsTheHiddenRecordAndRefusesAHiddenSource() {
    final String more = "SELECT expand(search_index_more('Doc[body]', [?], {minTermFreq: 1, minDocFreq: 1, excludeSource: false}))";
    assertThat(rids(more, visible)).contains(hidden);

    restrictRecords();
    assertThat(rids(more, visible)).containsExactly(visible);
    assertThatThrownBy(() -> rids(more, hidden)).isInstanceOf(RecordNotFoundException.class);

    final String fields =
        "SELECT FROM Doc WHERE search_fields_more(['body'], [?], {minTermFreq: 1, minDocFreq: 1, excludeSource: false}) = true";
    assertThat(rids(fields, visible)).containsExactly(visible);
    assertThatThrownBy(() -> rids(fields, hidden)).isInstanceOf(RecordNotFoundException.class);
  }

  @Test
  void theSearchServiceAnswersNoHiddenHit() {
    final JSONObject args = new JSONObject().put("indexName", "Doc[body]").put("queryText", "zebra").put("limit", 10);
    assertThat(FullTextQuery.search(database, args).getInt("count")).isEqualTo(2);

    restrictRecords();
    final JSONObject answer = FullTextQuery.search(database, args);
    assertThat(answer.getInt("count")).isEqualTo(1);
    assertThat(answer.getJSONArray("results").getJSONObject(0).getString("rid")).isEqualTo(visible.toString());
  }

  @Test
  void aGeoPredicateSkipsTheHiddenRecord() {
    final String sql = "SELECT FROM Doc WHERE geo.within(coords, " + POLYGON + ") = true";
    assertThat(rids(sql)).containsExactlyInAnyOrder(visible, hidden);

    restrictRecords();
    assertThat(rids(sql)).containsExactly(visible);
  }

  @Test
  void aGeoPredicateOverAMaskedPropertyIsRefused() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"coords\"]}").bind();
    assertThatThrownBy(() -> rids("SELECT FROM Doc WHERE geo.within(coords, " + POLYGON + ") = true"))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void deleteFromIndexNeitherCountsNorRemovesAHiddenKey() {
    restrictRecords();
    database.begin();
    try (final ResultSet rs = database.command("sql", "DELETE FROM INDEX:`Doc[name]` WHERE key = 'h'")) {
      assertThat(rs.next().<Number>getProperty("count").intValue()).isZero();
    }
    database.commit();
    PolicyTestUser.unbind(database);
    assertThat(rids("SELECT FROM Doc WHERE name = 'h'")).containsExactly(hidden);
  }

  @Test
  void deleteFromIndexOverAMaskedPropertyIsRefused() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"name\"]}").bind();
    database.begin();
    assertThatThrownBy(() -> database.command("sql", "DELETE FROM INDEX:`Doc[name]` WHERE key = 'h'"))
        .isInstanceOf(SecurityException.class);
    database.rollback();
  }

  @Test
  void deleteFromIndexStillRemovesAReadableKeyAndAnUnrestrictedUserSeesBoth() {
    database.begin();
    try (final ResultSet rs = database.command("sql", "DELETE FROM INDEX:`Doc[name]` WHERE key = 'h'")) {
      assertThat(rs.next().<Number>getProperty("count").intValue()).isEqualTo(1);
    }
    database.rollback();
  }

  @Test
  void theSchemaIndexDetailWithholdsTheCountsFromAUserWithReadRules() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:index:`Doc[body]`")) {
      final Result r = rs.next();
      assertThat(r.hasProperty("bm25")).isTrue();
    }
    restrictRecords();
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:index:`Doc[body]`")) {
      final Result r = rs.next();
      assertThat(r.hasProperty("bm25")).isFalse();
      assertThat(r.hasProperty("totalDocs")).isFalse();
    }
  }

  @Test
  void aVectorPredicateListsOnlyThroughAnIndexOverReadableKeysAndRetestsTheCandidates() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final int bucket = hidden.getBucketId();

    final PredicateRidSet open = (PredicateRidSet) RecordPredicateRidSet.of(Map.of("name", "h"), null, "vector.neighbors", context);
    assertThat(open.listCandidates(bucket, 10).exact()).isTrue();
    assertThat(open.listCandidates(bucket, 10).rids()).containsExactly(hidden);

    // a record rule: the candidate is listed, but only the record decides whether it is a member
    restrictRecords();
    final PredicateRidSet ruled = (PredicateRidSet) RecordPredicateRidSet.of(Map.of("name", "h"), null, "vector.neighbors", context);
    final PredicateRidSet.Candidates candidates = ruled.listCandidates(bucket, 10);
    assertThat(candidates == null || !candidates.exact()).isTrue();
    assertThat(ruled.contains(hidden)).isFalse();

    // a mask over the indexed property: the index is not used to list at all
    PolicyTestUser.forDatabase(database).type("Doc", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"name\"]}").bind();
    final PredicateRidSet masked = (PredicateRidSet) RecordPredicateRidSet.of(Map.of("name", "h"), null, "vector.neighbors", context);
    assertThat(masked.listsCandidates(bucket)).isFalse();
    assertThat(masked.listCandidates(bucket, 10)).isNull();
  }
}
