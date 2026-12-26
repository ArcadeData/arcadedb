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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
    final Result created = one("CREATE DATABASE LINK TO products");
    assertThat(created.<Integer>getProperty("id")).isEqualTo(1);
    assertThat(created.<Boolean>getProperty("created")).isTrue();
    assertThat(one("CREATE DATABASE LINK TO parts").<Integer>getProperty("id")).isEqualTo(2);

    // The number of the answer is what a linked RID starts with
    orders.transaction(() -> {
      final MutableVertex order = orders.newVertex("Order").save();
      orders.command("sql", "CREATE EDGE Contains FROM " + order.getIdentity() + " TO #1:" + bike.getBucketId() + ":" + bike.getPosition());
    });
    assertThat(one("SELECT out('Contains').name[0] AS name FROM Order").<String>getProperty("name")).isEqualTo("bike");

    assertThat(links()).isEqualTo("1:products:true 2:parts:true ");
    parts.close();
    assertThat(links()).isEqualTo("1:products:true 2:parts:false ");

    assertThat(one("DROP DATABASE LINK TO parts").<Boolean>getProperty("dropped")).isTrue();
    assertThat(links()).isEqualTo("1:products:true ");
  }

  @Test
  void aUnidirectionalLinkDoesNotChangeTheTarget() {
    final String before = products.getSchema().getEmbedded().toJSON().toString();
    one("CREATE DATABASE LINK TO products UNIDIRECTIONAL");
    assertThat(products.getSchema().getEmbedded().toJSON().toString()).isEqualTo(before);
    assertThat(links()).isEqualTo("1:products:true ");
  }

  /** Each database has its own link, with a number of its own, and an ordinary edge needs no other command. */
  @Test
  void bothDatabasesAreLinked() {
    one("CREATE DATABASE LINK TO parts");
    one("CREATE DATABASE LINK TO products");
    assertThat(links()).isEqualTo("1:parts:true 2:products:true ");
    assertThat(DatabaseLinks.list(products)).containsExactly(new DatabaseLinks.DatabaseLink(1, "orders"));
    assertThat(DatabaseLinks.list(parts)).containsExactly(new DatabaseLinks.DatabaseLink(1, "orders"));

    orders.command("sql", "CREATE EDGE TYPE Holds");
    orders.transaction(() -> orders.newVertex("Order").set("name", "first").save().newEdge("Holds", DatabaseLinks.newRID(orders, "products", bike)));
    try (final ResultSet rs = products.command("sql", "SELECT in('Holds').name[0] AS name FROM Product")) {
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("first");
    }
  }

  @Test
  void theLinkTheTargetHasAlreadyIsKept() {
    products.command("sql", "CREATE DATABASE LINK TO parts");
    products.command("sql", "CREATE DATABASE LINK TO orders UNIDIRECTIONAL");
    assertThat(one("CREATE DATABASE LINK TO products").<Boolean>getProperty("created")).isTrue();
    assertThat(DatabaseLinks.list(products)).extracting(DatabaseLinks.DatabaseLink::id).containsExactly(1, 2);
    assertThat(links()).isEqualTo("1:products:true ");
  }

  /** What a crash between the two leaves, or a link that was created in one direction, is completed. */
  @Test
  void theMissingLinkOfThePairIsAdded() {
    one("CREATE DATABASE LINK TO products UNIDIRECTIONAL");
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO products")).isInstanceOf(AlreadyExistsException.class);
    assertThat(DatabaseLinks.list(products)).isEmpty();
    assertThat(one("CREATE DATABASE LINK IF NOT EXISTS TO products UNIDIRECTIONAL").<Boolean>getProperty("created")).isFalse();
    assertThat(DatabaseLinks.list(products)).isEmpty();

    assertThat(one("CREATE DATABASE LINK IF NOT EXISTS TO products").<Boolean>getProperty("created")).isTrue();
    assertThat(DatabaseLinks.list(products)).hasSize(1);
    assertThat(one("CREATE DATABASE LINK IF NOT EXISTS TO products").<Boolean>getProperty("created")).isFalse();
  }

  @Test
  void nothingIsCreatedInOneDatabaseWhenTheOtherRefuses() {
    products.close();
    products = new DatabaseFactory(ROOT + "/products").open(ComponentFile.MODE.READ_ONLY);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO products")).isInstanceOf(RuntimeException.class);
    assertThat(links()).isEmpty();
    one("CREATE DATABASE LINK TO products UNIDIRECTIONAL");
    assertThat(links()).isEqualTo("1:products:true ");
    products.close();
    products = new DatabaseFactory(ROOT + "/products").open();

    parts.getConfiguration().setValue(GlobalConfiguration.HA_ENABLED, true);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO parts")).isInstanceOf(DatabaseLinkException.class).hasMessageContaining("parts");
    assertThat(links()).isEqualTo("1:products:true ");
  }

  @Test
  void droppingALinkKeepsTheOneOfTheOtherDatabase() {
    one("CREATE DATABASE LINK TO products");
    one("DROP DATABASE LINK TO products");
    assertThat(links()).isEmpty();
    assertThat(DatabaseLinks.list(products)).hasSize(1);
    assertThat(one("CREATE DATABASE LINK TO products").<Integer>getProperty("id")).isEqualTo(1);
    assertThat(DatabaseLinks.list(products)).extracting(DatabaseLinks.DatabaseLink::id).containsExactly(1);
  }

  /** Two threads that did it from the two ends would wait for each other, each with the schema of a database locked. */
  @Test
  void aLinkInBothDirectionsIsNotCreatedInsideAnotherSchemaChange() {
    for (final Database outer : new Database[] { orders, products })
      assertThatThrownBy(() -> outer.getSchema().bulkChange(() -> DatabaseLinks.create(orders, "products"))).hasStackTraceContaining(
          "from inside another schema change");
    assertThat(DatabaseLinks.list(orders)).isEmpty();
    assertThat(DatabaseLinks.list(products)).isEmpty();

    orders.getSchema().bulkChange(() -> DatabaseLinks.createUnidirectional(orders, "products"));
    products.getSchema().bulkChange(() -> DatabaseLinks.create(products, "orders"));
    assertThat(DatabaseLinks.list(orders)).hasSize(1);
    assertThat(DatabaseLinks.list(products)).hasSize(1);
  }

  /** The other parts of the schema are published while the links are read. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES) // a hang detector
  void theLinksStayVisibleWhileTheSchemaIsReloaded() throws Exception {
    DatabaseLinks.create(orders, "products");
    final AtomicBoolean done = new AtomicBoolean();
    final AtomicInteger missing = new AtomicInteger();
    final Thread reader = new Thread(() -> {
      while (!done.get())
        if (DatabaseLinks.list(orders).isEmpty())
          missing.incrementAndGet();
    });
    reader.start();
    try {
      for (int i = 0; i < 300; i++)
        orders.getSchema().getEmbedded().load(ComponentFile.MODE.READ_WRITE, true);
    } finally {
      done.set(true);
      reader.join();
    }
    assertThat(missing.get()).isZero();
    assertThat(DatabaseLinks.list(orders)).hasSize(1);
  }

  /** Two that link the same databases from the two ends, in a script too, do not wait for each other. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES) // a hang detector
  void theSameDatabasesAreLinkedFromBothEndsAtTheSameTime() throws Exception {
    final List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
    for (int round = 0; round < 20; round++) {
      final CyclicBarrier start = new CyclicBarrier(2);
      final List<Thread> threads = new ArrayList<>();
      for (final Database database : new Database[] { orders, products }) {
        final String other = database == orders ? "products" : "orders";
        final String type = "Round" + round;
        threads.add(new Thread(() -> {
          try {
            start.await();
            database.command("sqlscript",
                "CREATE DOCUMENT TYPE " + type + "; CREATE DATABASE LINK IF NOT EXISTS TO " + other + "; DROP DATABASE LINK IF EXISTS TO " + other + ";");
          } catch (final Throwable e) {
            errors.add(e);
          }
        }));
      }
      threads.forEach(Thread::start);
      for (final Thread thread : threads)
        thread.join();
    }
    assertThat(errors).isEmpty();
  }

  @Test
  void theStatementsAreWrittenAsTheyAreRead() {
    for (final String sql : new String[] { "CREATE DATABASE LINK TO products", "CREATE DATABASE LINK IF NOT EXISTS TO products UNIDIRECTIONAL",
        "DROP DATABASE LINK IF EXISTS TO products" }) {
      final Statement statement = ((DatabaseInternal) orders).getStatementCache().get(sql);
      assertThat(statement).hasToString(sql);
      assertThat(statement.copy()).isEqualTo(statement).hasToString(sql);
    }
    assertThat(((DatabaseInternal) orders).getStatementCache().get("CREATE DATABASE LINK TO products")).isNotEqualTo(
        ((DatabaseInternal) orders).getStatementCache().get("CREATE DATABASE LINK TO products UNIDIRECTIONAL"));
  }

  @Test
  void aLinkSurvivesAReopen() {
    one("CREATE DATABASE LINK TO products");
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();
    assertThat(links()).isEqualTo("1:products:true ");
  }

  /** The edges left behind are the ones of that database: they work again. */
  @Test
  void aLinkToTheSameDatabaseGetsItsNumberBack() {
    one("CREATE DATABASE LINK TO products");
    orders.transaction(() -> orders.newVertex("Order").save().newEdge("Contains", DatabaseLinks.newRID(orders, "products", bike)));
    one("DROP DATABASE LINK TO products");
    assertThat(one("CREATE DATABASE LINK TO parts").<Integer>getProperty("id")).isEqualTo(2);
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();

    assertThat(one("CREATE DATABASE LINK TO products").<Integer>getProperty("id")).isEqualTo(1);
    assertThat(one("SELECT out('Contains').size() AS n, out('Contains')[0].name AS name FROM Order").<String>getProperty("name")).isEqualTo("bike");
    one("DROP DATABASE LINK TO parts");
    assertThat(one("CREATE DATABASE LINK TO parts").<Integer>getProperty("id")).isEqualTo(2);
  }

  @Test
  void theNumberOfADroppedLinkIsNeverGivenToAnotherDatabase() {
    one("CREATE DATABASE LINK TO products");
    orders.transaction(() -> orders.newVertex("Order").save().newEdge("Contains", DatabaseLinks.newRID(orders, "products", bike)));
    one("DROP DATABASE LINK TO products");
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();

    // With number 1 given to it, the edge would point to a record of "parts"
    assertThat(one("CREATE DATABASE LINK TO parts").<Integer>getProperty("id")).isEqualTo(2);
    assertThatThrownBy(() -> one("SELECT expand(out('Contains')) FROM Order")).isInstanceOf(DatabaseLinkException.class);

    // The edges left behind can be removed
    orders.transaction(() -> orders.command("sql", "DELETE FROM Contains"));
    assertThat(one("SELECT out('Contains').size() AS n FROM Order").<Integer>getProperty("n")).isZero();
  }

  @Test
  void ifExistsAndIfNotExists() {
    assertThat(one("DROP DATABASE LINK IF EXISTS TO products").<Boolean>getProperty("dropped")).isFalse();
    assertThatThrownBy(() -> one("DROP DATABASE LINK TO products")).isInstanceOf(SchemaException.class);

    one("CREATE DATABASE LINK IF NOT EXISTS TO products");
    final Result again = one("CREATE DATABASE LINK IF NOT EXISTS TO products");
    assertThat(again.<Boolean>getProperty("created")).isFalse();
    assertThat(again.<Integer>getProperty("id")).isEqualTo(1);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO products")).isInstanceOf(AlreadyExistsException.class);
    products.close();
    assertThat(one("CREATE DATABASE LINK IF NOT EXISTS TO products UNIDIRECTIONAL").<Boolean>getProperty("created")).isFalse();
    // Whether the link back is there cannot be told
    assertThatThrownBy(() -> one("CREATE DATABASE LINK IF NOT EXISTS TO products")).isInstanceOf(SchemaException.class);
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
          if (one("CREATE DATABASE LINK IF NOT EXISTS TO " + target).<Boolean>getProperty("created"))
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
    // Two commands can share the work, one link of the pair each
    assertThat(created.get()).isBetween(2, 4);
    for (final Database target : new Database[] { products, parts })
      assertThat(DatabaseLinks.list(target)).containsExactly(new DatabaseLinks.DatabaseLink(1, "orders"));
    assertThat(links()).contains("products").contains("parts");
    assertThat(DatabaseLinks.list(orders)).extracting(DatabaseLinks.DatabaseLink::id).containsExactly(1, 2);
  }

  @Test
  void ridLiteralsAreReadAsTheirText() {
    one("CREATE DATABASE LINK TO products");
    assertThat(one("SELECT #1:2:-1 AS r").<Object>getProperty("r")).hasToString("#1:2:-1");
    for (final String literal : new String[] { "#4294967297:5:7", "#1:4294967301:7", "#256:1:1" })
      assertThatThrownBy(() -> one("SELECT " + literal + " AS r")).as(literal).isInstanceOf(RuntimeException.class);
  }

  @Test
  void aTargetThatCannotBeLinkedIsRefused() {
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO nope")).isInstanceOf(SchemaException.class).hasMessageContaining("nope");
    for (final String name : new String[] { "orders", "../products", "a/b" })
      assertThatThrownBy(() -> one("CREATE DATABASE LINK TO `" + name + "`")).as(name).isInstanceOf(IllegalArgumentException.class);
    assertThat(links()).isEmpty();
  }

  @Test
  void aDatabaseOfAClusterIsRefused() {
    orders.getConfiguration().setValue(GlobalConfiguration.HA_ENABLED, true);
    assertThatThrownBy(() -> one("CREATE DATABASE LINK TO products")).isInstanceOf(DatabaseLinkException.class)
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
        text.append(r.<Integer>getProperty("id")).append(':')
            .append(r.<String>getProperty("database")).append(':').append(r.<Boolean>getProperty("available")).append(' ');
      }
    }
    return text.toString();
  }
}
