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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.LockStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The explicit lock of the remote client is the embedded {@code acquireLock()}: the types it names are locked in the open
 * transaction, whatever they are called. It sends a {@code LOCK} statement, so the names have to reach the server as the names the
 * caller passed, and a call that cannot lock anything has to say so instead of answering as if it had.
 * <p>
 * Each assertion parses what the client sent with the engine's own SQL parser and compares the names the server would resolve, as the
 * identifier-quoting tests of this package do: a string comparison would agree with any escaping scheme. The database is a real
 * {@link RemoteDatabase} whose server is the list of the statements it was sent (no server, no mock); the lock against a running
 * server is {@code RemoteExplicitLockIT} of the server module.
 */
class RemoteTransactionExplicitLockTest {

  /** A database whose server records the statements it is sent, and whose transaction is open when the test says so. */
  private static final class RecordingServer extends RemoteDatabase {
    final List<String> commands = new ArrayList<>();

    RecordingServer() {
      super("localhost", 2480, "issue14223", "root", "unused", new ContextConfiguration());
    }

    @Override
    void requestClusterConfiguration() {
      // NO SERVER
    }

    @Override
    protected ResultSet commandUncounted(final String language, final String command, final Map<String, Object> params) {
      commands.add(command);
      return new InternalResultSet();
    }

    void transactionOpen(final boolean open) {
      setSessionId(open ? "AS-issue14223" : null);
    }
  }

  private RecordingServer database;

  @BeforeEach
  void setUp() {
    database = new RecordingServer();
    database.transactionOpen(true);
  }

  @ParameterizedTest
  @ValueSource(strings = { "my type", "type-1", "select", "back`tick", "a\\b", "1abc", "a`, `b" })
  void aTypeNameThatIsNoBareWordReachesTheServerAsPassed(final String typeName) {
    database.acquireLock().type(typeName).lock();

    final LockStatement statement = parse(commandSent());
    assertThat(statement.mode).isEqualTo("TYPE");
    assertThat(statement.identifiers).extracting(Identifier::getStringValue).containsExactly(typeName);
  }

  @Test
  void severalTypesAndABucketAreEachQuoted() {
    database.acquireLock().type("my type").type("order").lock();
    final LockStatement types = parse(commandSent());
    assertThat(types.mode).isEqualTo("TYPE");
    assertThat(types.identifiers).extracting(Identifier::getStringValue).containsExactlyInAnyOrder("my type", "order");

    database.commands.clear();
    database.acquireLock().bucket("my bucket-0").lock();
    final LockStatement buckets = parse(commandSent());
    assertThat(buckets.mode).isEqualTo("BUCKET");
    assertThat(buckets.identifiers).extracting(Identifier::getStringValue).containsExactly("my bucket-0");
  }

  @Test
  void aLockWithNoTransactionOpenIsRefusedAndSendsNothing() {
    database.transactionOpen(false);

    // The statement auto-commits when no session is open and its lock is released before the answer arrives: the caller would hold
    // nothing and be told it held a lock. The embedded database refuses acquireLock() with the same exception
    assertThatThrownBy(() -> database.acquireLock().type("T").lock())
        .isInstanceOf(TransactionException.class)
        .hasMessageContaining("Transaction not begun");

    assertThat(database.commands).isEmpty();
  }

  @Test
  void aNameLeftByARefusedLockIsNotLockedByTheNextTransaction() {
    // acquireLock() ANSWERS THE SAME OBJECT FOR THE LIFE OF THE CONNECTION
    database.transactionOpen(false);
    assertThatThrownBy(() -> database.acquireLock().type("Left").lock()).isInstanceOf(TransactionException.class);

    database.transactionOpen(true);
    assertThatThrownBy(() -> database.acquireLock().type("LeftType").bucket("LeftBucket").lock())
        .isInstanceOf(UnsupportedOperationException.class);

    database.acquireLock().type("Wanted").lock();

    final LockStatement statement = parse(commandSent());
    assertThat(statement.mode).isEqualTo("TYPE");
    assertThat(statement.identifiers).extracting(Identifier::getStringValue).containsExactly("Wanted");
  }

  @Test
  void aLockNamingNothingSendsNothing() {
    database.acquireLock().lock();

    assertThat(database.commands).isEmpty();
  }

  @Test
  void typesAndBucketsTogetherAreRefusedBeforeAnythingIsSent() {
    // The server's LOCK statement takes either types or buckets: the combined statement the client used to build never parsed
    assertThatThrownBy(() -> database.acquireLock().type("T").bucket("T_0").lock())
        .isInstanceOf(UnsupportedOperationException.class);

    assertThat(database.commands).isEmpty();
  }

  @Test
  void aSecondLockSendsOnlyTheNamesAskedSinceTheFirst() {
    database.acquireLock().type("A").lock();
    database.acquireLock().type("B").lock();

    assertThat(database.commands).hasSize(2);
    assertThat(parse(database.commands.get(0)).identifiers).extracting(Identifier::getStringValue).containsExactly("A");
    assertThat(parse(database.commands.get(1)).identifiers).extracting(Identifier::getStringValue).containsExactly("B");
  }

  private static LockStatement parse(final String command) {
    return (LockStatement) new SQLAntlrParser(null).parse(command);
  }

  private String commandSent() {
    assertThat(database.commands).hasSize(1);
    return database.commands.getFirst();
  }
}
