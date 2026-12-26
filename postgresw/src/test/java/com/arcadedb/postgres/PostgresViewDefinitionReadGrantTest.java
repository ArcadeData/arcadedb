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
package com.arcadedb.postgres;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The PostgreSQL catalog gives the defining query of a materialized view - in {@code pg_matviews}, {@code pg_get_viewdef} and
 * {@code pg_get_ruledef} - to a principal who may read the view and every type its query names, as
 * {@code SELECT FROM schema:materializedViews} does.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresViewDefinitionReadGrantTest {
  private static final String DATABASE_PATH = "./target/databases/PostgresViewDefinitionReadGrantTest";
  private static final String USER          = "reader";

  private static final String LEDGER_QUERY  = "SELECT reference FROM Ledger WHERE reference <> 'literal-of-ledger'";
  private static final String CATALOG_QUERY = "SELECT title FROM Catalog";

  private Database database;

  @BeforeEach
  void createDatabase() {
    final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH);
    if (factory.exists())
      factory.open().drop();

    database = factory.create();
    database.transaction(() -> {
      final Schema schema = database.getSchema();
      schema.createDocumentType("Catalog").createProperty("title", Type.STRING);
      schema.createDocumentType("Ledger").createProperty("reference", Type.STRING);
    });
    database.command("sql", "CREATE MATERIALIZED VIEW LedgerView AS " + LEDGER_QUERY);
    database.command("sql", "CREATE MATERIALIZED VIEW CatalogView AS " + CATALOG_QUERY);
  }

  @AfterEach
  void dropDatabase() {
    if (database != null && database.isOpen()) {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
    }
  }

  @Test
  void viewDefinitionByNameFollowsTheReadGrantOnTheView() {
    assertThat(viewDefinition("'LedgerView'")).isEqualTo(LEDGER_QUERY);

    bindUserWithoutReadOn("Ledger", "LedgerView");

    assertThat(viewDefinition("'LedgerView'")).isNull();
    assertThat(viewDefinition("'CatalogView'")).isEqualTo(CATALOG_QUERY);
  }

  @Test
  void definitionIsGivenWhenThePrincipalReadsWhatItNames() {
    final int ledgerRule = ruleOf("LedgerView");

    // the view is readable, the type its query names is not
    bindUserWithoutReadOn("Ledger");

    assertThat(viewDefinition("'LedgerView'")).isNull();
    assertThat(viewDefinition("(select oid from pg_class where relname = 'LedgerView')")).isNull();
    assertThat(ruleDefinition(ledgerRule)).isNull();

    final String listing = answer("select matviewname, definition from pg_matviews order by matviewname").toString();
    assertThat(listing).contains("LedgerView", "CatalogView", CATALOG_QUERY).doesNotContain("literal-of-ledger");

    assertThat(viewDefinition("'CatalogView'")).isEqualTo(CATALOG_QUERY);

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    assertThat(viewDefinition("'LedgerView'")).isEqualTo(LEDGER_QUERY);
    assertThat((String) ruleDefinition(ledgerRule)).contains(LEDGER_QUERY);
  }

  private Object viewDefinition(final String argument) {
    return functionOverAReadableRelation("pg_get_viewdef(" + argument + ")");
  }

  private Object ruleDefinition(final int rule) {
    return functionOverAReadableRelation("pg_get_ruledef(" + rule + ")");
  }

  private Object functionOverAReadableRelation(final String call) {
    final List<Map<String, Object>> rows = answer("select " + call + " as d from pg_class where relname = 'Catalog'");
    assertThat(rows).hasSize(1);
    return rows.getFirst().get("d");
  }

  private int ruleOf(final String viewName) {
    final List<Map<String, Object>> rows = answer(
        "select r.oid as rule from pg_rewrite r join pg_class c on c.oid = r.ev_class where c.relname = '" + viewName + "'");
    assertThat(rows).hasSize(1);
    return ((Number) rows.getFirst().get("rule")).intValue();
  }

  private List<Map<String, Object>> answer(final String query) {
    final PostgresCatalog.Answer answer = PostgresCatalog.resolve(query, database, USER);
    assertThat(answer).as(query).isNotNull();
    assertThat(answer).as(query).isNotSameAs(PostgresCatalog.DECLINED);
    return answer.rows;
  }

  /** Refuses the buckets of the given types, as the per-type permissions of a server user resolve them. */
  private void bindUserWithoutReadOn(final String... typeNames) {
    final Set<String> refusedTypes = Set.of(typeNames);
    final Set<Integer> refusedFiles = new HashSet<>();
    for (final String typeName : refusedTypes)
      refusedFiles.addAll(database.getSchema().getType(typeName).getBucketIds(false));

    DatabaseContext.INSTANCE.getContext(((DatabaseInternal) database).getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return USER;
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
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    });
  }
}
