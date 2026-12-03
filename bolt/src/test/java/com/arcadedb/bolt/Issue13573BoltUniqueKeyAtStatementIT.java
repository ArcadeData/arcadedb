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
package com.arcadedb.bolt;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Transaction;
import org.neo4j.driver.exceptions.Neo4jException;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #13573: a write of a key a committed node holds in a UNIQUE index fails the statement that writes it in an explicit
 * transaction, as in Neo4j 5.26, and not the COMMIT. A driver turns the failure of a statement into the client's unique-constraint
 * error (neomodel's {@code UniqueProperty}) and cannot tell a failed COMMIT from any other failure, and the statements between the
 * write and the COMMIT answered rows that were about to be rolled back.
 */
public class Issue13573BoltUniqueKeyAtStatementIT extends BaseBoltServerTest {
  private static final String CONSTRAINT_FAILED = "Neo.ClientError.Schema.ConstraintValidationFailed";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    FailPoints.disarmAll();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aKeyACommittedNodeHoldsIsRefusedByTheStatementThatWritesIt() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq1 FOR (n:UQOne) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQOne {name: 'Roger'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        tx.run("CREATE (:UQOne {name: 'Jim'})").consume();
        final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
            () -> tx.run("CREATE (:UQOne {name: 'Roger'})").consume());
        assertThat(refused).isNotNull();
        assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
        assertThat(refused.getMessage()).contains("already exists with label `UQOne` and property `name` = 'Roger'");
      }

      // the refused transaction was rolled back whole: neither the refused node nor the one before it is there
      assertThat(session.run("MATCH (n:UQOne) RETURN n.name AS name ORDER BY name").list(r -> r.get("name").asString()))
          .containsExactly("Roger");
    }
  }

  @Test
  void aKeyRewrittenOntoACommittedHoldersKeyIsRefusedByTheStatement() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq2 FOR (n:UQTwo) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQTwo {name: 'Roger'}), (:UQTwo {name: 'Tim'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
            () -> tx.run("MATCH (n:UQTwo {name: 'Tim'}) SET n.name = 'Roger'").consume());
        assertThat(refused).isNotNull();
        assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
      }
    }
  }

  @Test
  void aKeyTheTransactionFreedFirstIsStillAccepted() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq3 FOR (n:UQThree) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQThree {name: 'Roger'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        tx.run("MATCH (n:UQThree {name: 'Roger'}) DELETE n").consume();
        tx.run("CREATE (:UQThree {name: 'Roger'})").consume();
        tx.commit();
      }
      assertThat(session.run("MATCH (n:UQThree) RETURN count(n) AS c").single().get("c").asLong()).isEqualTo(1L);
    }
  }

  /**
   * Verified against Neo4j 5.26.33: langchain-neo4j's entity import. {@code SET n:Label} moves the node to the type of the new label
   * set, which is no second holder of its key; the statement must run and the transaction commit, in a managed transaction as in an open one.
   */
  @Test
  void aNodeThatMovesToAnotherLabelSetKeepsItsKeyInAStatementOfAnExplicitTransaction() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq7 FOR (n:UQSeven) REQUIRE n.id IS UNIQUE").consume();
      final String importRows = "UNWIND $data AS row MERGE (source:UQSeven {id: row.id}) SET source += row.properties "
          + "WITH source, row SET source:$(row.type) WITH source AS node RETURN DISTINCT 'done' AS result";
      final Map<String, Object> parameters = Map.of("data", List.of(
          Map.of("id", "foo", "type", "Foo", "properties", Map.of()),
          Map.of("id", "bar", "type", "Bar", "properties", Map.of())));

      session.executeWrite(tx -> tx.run(importRows, parameters).list());
      try (final Transaction tx = session.beginTransaction()) {
        tx.run("CREATE (n:UQSeven {id: 'baz'}) SET n:Baz").consume();
        tx.commit();
      }
      assertThat(session.run("MATCH (n:UQSeven) RETURN n.id AS id ORDER BY id").list(r -> r.get("id").asString()))
          .containsExactly("bar", "baz", "foo");

      // the key of a committed node is still refused when the node that takes it also changes its labels
      try (final Transaction tx = session.beginTransaction()) {
        final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
            () -> tx.run("CREATE (n:UQSeven {id: 'foo'}) SET n:Another").consume());
        assertThat(refused).isNotNull();
        assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
      }
    }
  }

  /** Verified against Neo4j 5.26.33 with the same statements: both succeed there, and commit. */
  @Test
  void aKeyFreedByTheSameStatementIsAccepted() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq6 FOR (n:UQSix) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQSix {name: 'Tim'}), (:UQSix {name: 'Bob'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        tx.run("MATCH (a:UQSix {name: 'Tim'}) DELETE a WITH 1 AS x CREATE (:UQSix {name: 'Tim'})").consume();
        tx.commit();
      }
      try (final Transaction tx = session.beginTransaction()) {
        tx.run("MATCH (a:UQSix {name: 'Tim'}), (b:UQSix {name: 'Bob'}) SET a.name = 'Zed' SET b.name = 'Tim'").consume();
        tx.commit();
      }
      assertThat(session.run("MATCH (n:UQSix) RETURN n.name AS name ORDER BY name").list(r -> r.get("name").asString()))
          .containsExactly("Tim", "Zed");
    }
  }

  /** Neo4j refuses it too (verified on 5.26.33): the key is taken when the first SET writes it, whatever the next one does. */
  @Test
  void aKeyWrittenAndMovedAwayWithinTheStatementIsRefusedAsNeo4jRefusesIt() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq7 FOR (n:UQSeven) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQSeven {name: 'Tim'}), (:UQSeven {name: 'Bob'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
            () -> tx.run("MATCH (a:UQSeven {name: 'Bob'}) SET a.name = 'Tim' SET a.name = 'Tom'").consume());
        assertThat(refused).isNotNull();
        assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
      }
    }
  }

  /**
   * The key is asked for when it is written, as Neo4j asks: a statement that takes a key while its committed holder still has it is
   * refused, whatever a later clause of the same statement does - gives the key up again and frees the holder's, or swaps the two.
   */
  @Test
  void aKeyTakenBeforeItsHolderGivesItUpIsRefused() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq8 FOR (n:UQEight) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQEight {name: 'Tim'}), (:UQEight {name: 'Bob'})").consume();

      for (final String statement : List.of(
          "MATCH (a:UQEight {name: 'Tim'}), (b:UQEight {name: 'Bob'}) SET b.name = 'Tim' SET b.name = 'Tom' SET a.name = 'Zed'",
          "MATCH (a:UQEight {name: 'Tim'}), (b:UQEight {name: 'Bob'}) SET b.name = 'Tim' SET a.name = 'Bob'"))
        try (final Transaction tx = session.beginTransaction()) {
          final Neo4jException refused = catchThrowableOfType(Neo4jException.class, () -> tx.run(statement).consume());
          assertThat(refused).as(statement).isNotNull();
          assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
        }

      assertThat(session.run("MATCH (n:UQEight) RETURN n.name AS name ORDER BY name").list(r -> r.get("name").asString()))
          .containsExactly("Bob", "Tim");
    }
  }

  @Test
  void aNewKeyAndANullKeyAreAcceptedAndCommit() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq4 FOR (n:UQFour) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQFour {name: 'Roger'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        tx.run("CREATE (:UQFour {name: 'Jim'}), (:UQFour {name: 'Kim'}), (:UQFour {other: 1}), (:UQFour {other: 2})").consume();
        tx.commit();
      }
      assertThat(session.run("MATCH (n:UQFour) RETURN count(n) AS c").single().get("c").asLong()).isEqualTo(5L);
    }
  }

  @Test
  void anAutoCommitStatementIsRefusedAsBefore() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq5 FOR (n:UQFive) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQFive {name: 'Roger'})").consume();

      final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
          () -> session.run("CREATE (:UQFive {name: 'Roger'})").consume());
      assertThat(refused).isNotNull();
      assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
    }
  }

  /**
   * A first write a concurrent transaction refuses is run again by the server in a fresh transaction (issue #12662), which has to
   * ask at the write as the one BEGIN opened did: left unarmed, it would accept the duplicate and fail the COMMIT.
   */
  @Test
  void theFreshTransactionOfARetriedFirstWriteStillRefusesAtTheStatement() {
    try (final Driver driver = driver(); final Session session = session(driver)) {
      session.run("CREATE CONSTRAINT uq6 FOR (n:UQSix) REQUIRE n.name IS UNIQUE").consume();
      session.run("CREATE (:UQSix {name: 'Roger'})").consume();

      try (final Transaction tx = session.beginTransaction()) {
        final AtomicInteger refusals = new AtomicInteger();
        FailPoints.arm(FailPoints.BUCKET_CREATE_RECORD, point -> {
          if (refusals.getAndIncrement() == 0)
            throw new ConcurrentModificationException("injected refusal");
        });
        tx.run("CREATE (:UQSix {name: 'Jim'})").consume();
        // the statement was refused once and ran again: the transaction is the fresh one
        assertThat(refusals.get()).isGreaterThan(1);
        FailPoints.disarmAll();

        final Neo4jException refused = catchThrowableOfType(Neo4jException.class,
            () -> tx.run("CREATE (:UQSix {name: 'Roger'})").consume());
        assertThat(refused).isNotNull();
        assertThat(refused.code()).isEqualTo(CONSTRAINT_FAILED);
      }
    }
  }

  private Driver driver() {
    return GraphDatabase.driver(getServerBoltUrl(), AuthTokens.basic("root", DEFAULT_PASSWORD_FOR_TESTS),
        Config.builder().withoutEncryption().withMaxTransactionRetryTime(0, TimeUnit.MILLISECONDS).build());
  }

  private Session session(final Driver driver) {
    return driver.session(SessionConfig.forDatabase(getDatabaseName()));
  }
}
