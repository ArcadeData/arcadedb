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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15819: the edges into a linked database are not in a JSONL export, which says so, and the file is one the importer loads.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ExportOfALinkedDatabaseTest extends TestHelper {
  private static final String ROOT = "target/databases/issue15819-export/";
  private static final String FILE = "issue15819.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(ROOT));
    new File("exports/" + FILE).delete();
  }

  @Test
  void theEdgesIntoTheLinkedDatabaseAreCountedAndLeftOut() {
    try (final Database products = new DatabaseFactory(ROOT + "products").create();
        final Database orders = new DatabaseFactory(ROOT + "orders").create()) {
      products.command("sql", "CREATE VERTEX TYPE Product");
      orders.command("sql", "CREATE VERTEX TYPE Order");
      orders.command("sql", "CREATE EDGE TYPE Contains UNIDIRECTIONAL");
      orders.command("sql", "CREATE EDGE TYPE Likes UNIDIRECTIONAL LIGHTWEIGHT");
      orders.command("sql", "CREATE DATABASE LINK catalog TO products");
      orders.transaction(() -> orders.newDocument("DatabaseLinkPending").set("database", "products", "time", 0L, "changes", "").save());
      orders.command("sql", "CREATE DOCUMENT TYPE Notes EXTENDS `DatabaseLinkPending`");
      orders.command("sql", "CREATE PROPERTY Notes.pending LIST OF `DatabaseLinkPending`");
      orders.transaction(() -> orders.newDocument("Notes").set("text", "mine").save());
      final RID[] rids = new RID[2];
      products.transaction(() -> rids[0] = products.newVertex("Product").set("name", "bike").save().getIdentity());
      orders.transaction(() -> {
        final RID bike = DatabaseLinks.newRID(orders, "catalog", rids[0]);
        final MutableVertex order = orders.newVertex("Order").set("name", "o1").save();
        rids[1] = order.getIdentity();
        order.newEdge("Contains", bike);
        order.newEdge("Likes", bike);
        order.newEdge("Contains", orders.newVertex("Order").set("name", "o2").save());
      });

      for (final String filter : new String[] { "", ", includeRecords = '" + rids[1] + "'" }) {
        try (final ResultSet rs = orders.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true" + filter)) {
          final Result result = rs.next();
          if (filter.isEmpty()) {
            assertThat(result.<Long>getProperty("linkedEdges")).isEqualTo(2L);
            assertThat(result.<Long>getProperty("edges")).isEqualTo(1L);
          }
          assertThat(result.hasProperty("skippedEdges")).isFalse();
          assertThat(result.hasProperty("skippedRecords")).isFalse();
        }

        try (final Database target = new DatabaseFactory(ROOT + "target").create()) {
          target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath()).close();
          assertThat(target.getSchema().existsType("DatabaseLinkPending")).as("the engine owes nothing to a linked database there").isFalse();
          assertThat(target.getSchema().getType("Notes").getSuperTypes()).isEmpty();
          assertThat(target.getSchema().getType("Notes").getProperty("pending").getOfType()).isNull();
          assertThat(target.countType("Notes", true)).isEqualTo(filter.isEmpty() ? 1 : 0);
          assertThat(target.countType("Order", true)).isEqualTo(filter.isEmpty() ? 2 : 1);
          assertThat(target.countType("Contains", true)).isEqualTo(filter.isEmpty() ? 1 : 0);
          target.drop();
        }
      }
    }
  }
}
