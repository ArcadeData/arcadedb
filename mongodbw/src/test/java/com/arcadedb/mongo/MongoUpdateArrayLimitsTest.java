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
package com.arcadedb.mongo;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.utility.FileUtils;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The nulls an update pads the arrays of a document with are limited for the whole document, not for each path, and their bytes are
 * counted against the heap budget while the transaction holds them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoUpdateArrayLimitsTest {
  private static final String DB_PATH = "./target/databases/MongoUpdateArrayLimitsTest";

  private Database               database;
  private MongoDBDatabaseWrapper wrapper;

  @BeforeEach
  void beginTest() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    database = new DatabaseFactory(DB_PATH).create();
    wrapper = new MongoDBDatabaseWrapper(database, null, null);
  }

  @AfterEach
  void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    if (database != null) {
      while (database.isTransactionActive())
        database.rollback();
      ((DatabaseInternal) database).getEmbedded().drop();
    }
  }

  @Test
  void thePathsOfADocumentShareOnePaddingLimit() {
    insert(new Document("_id", 1).append("a", new ArrayList<>()).append("b", new ArrayList<>()));

    final Document accepted = update(statement(new Document("_id", 1), new Document("$set", new Document("a.3", 1).append("b.50000", 1))));
    assertThat(accepted.containsKey("writeErrors")).as("%s", accepted).isFalse();
    assertThat(accepted.get("nModified")).isEqualTo(1);
    assertThat(array("a")).containsExactly(null, null, null, 1);
    assertThat(array("b")).hasSize(50_001);

    for (final String operator : List.of("$set", "$inc")) {
      final Document refused = update(
          statement(new Document("_id", 1), new Document(operator, new Document("a.60000", 1).append("b.100000", 1))));
      assertRefused(refused);
    }
    assertThat(array("a")).hasSize(4);
    assertThat(array("b")).hasSize(50_001);
  }

  @Test
  void anUpsertSharesThePaddingLimitBetweenItsPaths() {
    final Document statement = statement(new Document("_id", 7), new Document("$set",
        new Document("a", new ArrayList<>()).append("b", new ArrayList<>())));
    statement.put("upsert", true);
    assertThat(update(statement).containsKey("writeErrors")).isFalse();

    final Document upsert = statement(new Document("_id", 8).append("c", new ArrayList<>()).append("d", new ArrayList<>()),
        new Document("$inc", new Document("c.60000", 1).append("d.60000", 1)));
    upsert.put("upsert", true);
    assertRefused(update(upsert));
  }

  @Test
  void manyPathsIntoOneArrayAreAllApplied() {
    insert(new Document("_id", 1).append("a", new ArrayList<>()).append("o", new Document("l", new ArrayList<>(List.of(1, 2)))));

    final Document set = new Document();
    for (int i = 0; i < 1_000; i++)
      set.put("a." + i, i);
    set.put("o.l.3", 4);
    set.put("o.m.x", 1);
    final Document applied = update(statement(new Document("_id", 1),
        new Document("$set", set).append("$unset", new Document("o.l.0", ""))));

    assertThat(applied.containsKey("writeErrors")).as("%s", applied).isFalse();
    assertThat(applied.get("nModified")).isEqualTo(1);
    assertThat(array("a")).hasSize(1_000).startsWith(0, 1, 2).endsWith(999);
    final Document o = (Document) stored().get("o");
    assertThat((List<?>) o.get("l")).asList().containsExactly(null, 2, null, 4);
    assertThat(o.get("m")).isEqualTo(new Document("x", 1));
  }

  @Test
  void thePaddingOfAllTheDocumentsOfACommandIsCountedAgainstTheHeapBudget() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
    for (int i = 1; i <= 40; i++)
      insert(new Document("_id", i).append("a", new ArrayList<>()));

    // the padding is bytes of the budget, not elements under the cap
    final Document small = statement(new Document(), new Document("$set", new Document("a.1000", 1)));
    small.put("multi", true);
    final long baseline = QueryHeapBudget.getReservedBytes();
    assertThat(update(small).get("nModified")).isEqualTo(40);
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);
    final Document large = statement(new Document(), new Document("$set", new Document("a.90000", 1)));
    large.put("multi", true);
    final long refusals = QueryHeapBudget.getRefusals();
    // 2 is BadValue, what a refusal of the heap limits is answered with
    assertThatThrownBy(() -> update(large)).isInstanceOfSatisfying(MongoServerError.class, e -> assertThat(e.getCode()).isEqualTo(2));
    assertThat(QueryHeapBudget.getRefusals()).isGreaterThan(refusals);
    assertThat(array("a")).hasSize(1001);
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);

    // with room in the budget the same command is applied
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    assertThat(update(large).get("nModified")).isEqualTo(40);
  }

  private void assertRefused(final Document reply) {
    @SuppressWarnings("unchecked")
    final List<Document> errors = (List<Document>) reply.get("writeErrors");
    assertThat(errors).as("%s", reply).hasSize(1);
    assertThat(errors.getFirst().get("codeName")).isEqualTo("BadValue");
    assertThat((String) errors.getFirst().get("errmsg")).contains("padded");
  }

  private void insert(final Document document) {
    wrapper.handleCommand(null, "insert", new Document("insert", "Item").append("documents", List.of(document)), null, null);
  }

  private static Document statement(final Document filter, final Document update) {
    return new Document("q", filter).append("u", update);
  }

  private Document update(final Document statement) {
    return wrapper.handleCommand(null, "update", new Document("update", "Item").append("updates", List.of(statement)), null, null);
  }

  private Document stored() {
    @SuppressWarnings("unchecked")
    final List<Document> found = (List<Document>) ((Document) wrapper.handleCommand(null, "find",
        new Document("find", "Item").append("filter", new Document("_id", 1)), null, null).get("cursor")).get("firstBatch");
    return found.getFirst();
  }

  @SuppressWarnings("unchecked")
  private List<Object> array(final String field) {
    return (List<Object>) stored().get(field);
  }
}
