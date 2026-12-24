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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * CREATE DATABASE LINK, DROP DATABASE LINK and schema:databaseLinks (issue #15819).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CrossDatabaseLinkSqlTest {
  private static final String ROOT = "target/databases/crossdblinksql";

  private Database orders;
  private Database products;
  private Database parts;
  private RID      bike;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    parts = new DatabaseFactory(ROOT + "/parts").create();
    products.getSchema().createVertexType("Product");
    products.transaction(() -> bike = products.newVertex("Product").set("name", "bike").save().getIdentity());
    orders.getSchema().createVertexType("Order");
    orders.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
  }

  @AfterEach
  void tearDown() {
    for (final Database db : new Database[] { orders, products, parts })
      if (db != null && db.isOpen())
        db.drop();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void aLinkIsCreatedListedFollowedAndDroppedWithSql() {
    final Result created = one("CREATE DATABASE LINK catalog TO products");
    assertThat(created.<Integer>getProperty("id")).isEqualTo(1);
    assertThat(created.<Boolean>getProperty("created")).isTrue();
    assertThat(one("CREATE DATABASE LINK `spare parts` TO parts").<Integer>getProperty("id")).isEqualTo(2);

    // The number of the answer is what a linked RID starts with
    orders.transaction(() -> {
      final MutableVertex order = orders.newVertex("Order").save();
      orders.command("sql", "CREATE EDGE Contains FROM " + order.getIdentity() + " TO #1:" + bike.getBucketId() + ":" + bike.getPosition());
    });
    assertThat(one("SELECT out('Contains').name[0] AS name FROM Order").<String>getProperty("name")).isEqualTo("bike");

    assertThat(links()).isEqualTo("catalog:1:products:true spare parts:2:parts:true ");
    parts.close();
    assertThat(links()).isEqualTo("catalog:1:products:true spare parts:2:parts:false ");

    assertThat(one("DROP DATABASE LINK `spare parts`").<Boolean>getProperty("dropped")).isTrue();
    assertThat(links()).isEqualTo("catalog:1:products:true ");
  }

  @Test
  void theTargetIsNotChanged() {
    final String before = products.getSchema().getEmbedded().toJSON().toString();
    one("CREATE DATABASE LINK catalog TO products");
    assertThat(products.getSchema().getEmbedded().toJSON().toString()).isEqualTo(before);
  }

  @Test
  void aLinkSurvivesAReopen() {
    one("CREATE DATABASE LINK catalog TO products");
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();
    assertThat(links()).isEqualTo("catalog:1:products:true ");
  }

  /** The edges left behind are the ones of that database: they work again. */
  @Test
  void aLinkToTheSameDatabaseGetsItsNumberBack() {
    one("CREATE DATABASE LINK catalog TO products");
    orders.transaction(() -> orders.newVertex("Order").save().newEdge("Contains", DatabaseLinks.newRID(orders, "catalog", bike)));
    one("DROP DATABASE LINK catalog");
    assertThat(one("CREATE DATABASE LINK parts TO parts").<Integer>getProperty("id")).isEqualTo(2);
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();

    assertThat(one("CREATE DATABASE LINK shop TO products").<Integer>getProperty("id")).isEqualTo(1);
    assertThat(one("SELECT out('Contains').size() AS n, out('Contains')[0].name AS name FROM Order").<String>getProperty("name")).isEqualTo("bike");
    one("DROP DATABASE LINK parts");
    assertThat(one("CREATE DATABASE LINK parts TO parts").<Integer>getProperty("id")).isEqualTo(2);
  }

  @Test
  void theNumberOfADroppedLinkIsNeverGivenToAnotherDatabase() {
    one("CREATE DATABASE LINK catalog TO products");
    orders.transaction(() -> orders.newVertex("Order").save().newEdge("Contains", DatabaseLinks.newRID(orders, "catalog", bike)));
    one("DROP DATABASE LINK catalog");
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();

    // With number 1 given to it, the edge would point to a record of "parts"
    assertThat(one("CREATE DATABASE LINK catalog TO parts").<Integer>getProperty("id")).isEqualTo(2);
    assertThatThrownBy(() -> one("SELECT expand(out('Contains')) FROM Order")).isInstanceOf(DatabaseLinkException.class);

    // The edges left behind can be removed
    orders.transaction(() -> orders.command("sql", "DELETE FROM Contains"));
    assertThat(one("SELECT out('Contains').size() AS n FROM Order").<Integer>getProperty("n")).isZero();
  }

  @Test
  void ifExistsAndIfNotExists() {
    assertThat(one("DROP DATABASE LINK IF EXISTS catalog").<Boolean>getProperty("dropped")).isFalse();
    assertThatThrownBy(() -> one("DROP DATABASE LINK catalog")).isInstanceOf(SchemaException.class);

    one("CREATE DATABASE LINK IF NOT EXISTS catalog TO products");
    final Result again = one("CREATE DATABASE LINK IF NOT EXISTS catalog TO products");
    assertThat(again.<Boolean>getProperty("created")).isFalse();
    assertThat(again.<Integer>getProperty("id")).isEqualTo(1);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK catalog TO products")).isInstanceOf(AlreadyExistsException.class);
    // The name is taken by a link to another database: not what the caller asked for
    assertThatThrownBy(() -> one("CREATE DATABASE LINK IF NOT EXISTS catalog TO parts")).isInstanceOf(AlreadyExistsException.class);
  }

  @Test
  void linksCreatedAtTheSameTimeAreAllThere() throws Exception {
    final List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger created = new AtomicInteger();
    final List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      final String target = i % 2 == 0 ? "products" : "parts";
      final Thread thread = new Thread(() -> {
        try {
          if (one("CREATE DATABASE LINK IF NOT EXISTS to_" + target + " TO " + target).<Boolean>getProperty("created"))
            created.incrementAndGet();
        } catch (final Throwable e) {
          errors.add(e);
        }
      });
      threads.add(thread);
    }
    threads.forEach(Thread::start);
    for (final Thread thread : threads)
      thread.join();
    assertThat(errors).isEmpty();
    assertThat(created.get()).isEqualTo(2);
    assertThat(links()).contains("to_products").contains("to_parts");
    assertThat(DatabaseLinks.list(orders)).extracting(DatabaseLinks.DatabaseLink::id).containsExactly(1, 2);
  }

  @Test
  void ridLiteralsAreReadAsTheirText() {
    one("CREATE DATABASE LINK catalog TO products");
    assertThat(one("SELECT #1:2:-1 AS r").<Object>getProperty("r")).hasToString("#1:2:-1");
    for (final String literal : new String[] { "#4294967297:5:7", "#1:4294967301:7", "#256:1:1" })
      assertThatThrownBy(() -> one("SELECT " + literal + " AS r")).as(literal).isInstanceOf(RuntimeException.class);
  }

  @Test
  void aTargetThatCannotBeLinkedIsRefused() {
    assertThatThrownBy(() -> one("CREATE DATABASE LINK x TO nope")).isInstanceOf(SchemaException.class).hasMessageContaining("nope");
    for (final String name : new String[] { "orders", "../products", "a/b" })
      assertThatThrownBy(() -> one("CREATE DATABASE LINK x TO `" + name + "`")).as(name).isInstanceOf(IllegalArgumentException.class);
    assertThat(links()).isEmpty();
  }

  @Test
  void aDatabaseOfAClusterIsRefused() {
    orders.getConfiguration().setValue(GlobalConfiguration.HA_ENABLED, true);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK catalog TO products")).isInstanceOf(DatabaseLinkException.class)
        .hasMessageContaining("cluster");
    assertThat(links()).isEmpty();
  }

  private Result one(final String sql) {
    try (final ResultSet rs = orders.command("sql", sql)) {
      return rs.next();
    }
  }

  private String links() {
    final StringBuilder text = new StringBuilder();
    try (final ResultSet rs = orders.query("sql", "SELECT FROM schema:databaseLinks")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        text.append(r.<String>getProperty("name")).append(':').append(r.<Integer>getProperty("id")).append(':')
            .append(r.<String>getProperty("database")).append(':').append(r.<Boolean>getProperty("available")).append(' ');
      }
    }
    return text.toString();
  }
}
