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

import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.LockStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The explicit lock of the remote client is the embedded {@code acquireLock()}: the types it names are locked in the open
 * transaction, whatever they are called. It sends a {@code LOCK} statement, so the names have to reach the server as the names the
 * caller passed, and a call that cannot lock anything has to say so instead of answering as if it had.
 * <p>
 * Each assertion parses what the client sent with the engine's own SQL parser and compares the names the server would resolve, as the
 * identifier-quoting tests of this package do: a string comparison would agree with any escaping scheme.
 */
class RemoteTransactionExplicitLockTest {

  private RemoteDatabase database;

  @BeforeEach
  void setUp() {
    database = mock(RemoteDatabase.class);
    when(database.isTransactionActive()).thenReturn(true);
    when(database.command(anyString(), anyString())).thenReturn(mock(ResultSet.class));
  }

  @ParameterizedTest
  @ValueSource(strings = { "my type", "type-1", "select", "back`tick", "a\\b", "1abc" })
  void aTypeNameThatIsNoBareWordReachesTheServerAsPassed(final String typeName) {
    new RemoteTransactionExplicitLock(database).type(typeName).lock();

    final LockStatement statement = (LockStatement) new SQLAntlrParser(null).parse(commandSent());
    assertThat(statement.mode).isEqualTo("TYPE");
    assertThat(statement.identifiers).extracting(Identifier::getStringValue).containsExactly(typeName);
  }

  @Test
  void severalTypesAndABucketAreEachQuoted() {
    new RemoteTransactionExplicitLock(database).type("my type").type("order").lock();
    final LockStatement types = (LockStatement) new SQLAntlrParser(null).parse(commandSent());
    assertThat(types.mode).isEqualTo("TYPE");
    assertThat(types.identifiers).extracting(Identifier::getStringValue).containsExactlyInAnyOrder("my type", "order");

    final RemoteDatabase other = mock(RemoteDatabase.class);
    when(other.isTransactionActive()).thenReturn(true);
    when(other.command(anyString(), anyString())).thenReturn(mock(ResultSet.class));
    new RemoteTransactionExplicitLock(other).bucket("my bucket-0").lock();
    final ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(other).command(anyString(), captor.capture());
    final LockStatement buckets = (LockStatement) new SQLAntlrParser(null).parse(captor.getValue());
    assertThat(buckets.mode).isEqualTo("BUCKET");
    assertThat(buckets.identifiers).extracting(Identifier::getStringValue).containsExactly("my bucket-0");
  }

  @Test
  void aLockWithNoTransactionOpenIsRefusedAndSendsNothing() {
    when(database.isTransactionActive()).thenReturn(false);

    // The statement auto-commits when no session is open and its lock is released before the answer arrives: the caller would hold
    // nothing and be told it held a lock. The embedded database refuses acquireLock() with the same exception
    assertThatThrownBy(() -> new RemoteTransactionExplicitLock(database).type("T").lock())
        .isInstanceOf(TransactionException.class)
        .hasMessageContaining("Transaction not begun");

    verify(database, never()).command(anyString(), anyString());
  }

  @Test
  void aNameLeftByARefusedLockIsNotLockedByTheNextTransaction() {
    final RemoteTransactionExplicitLock lock = new RemoteTransactionExplicitLock(database);

    when(database.isTransactionActive()).thenReturn(false);
    assertThatThrownBy(() -> lock.type("Left").lock()).isInstanceOf(TransactionException.class);

    when(database.isTransactionActive()).thenReturn(true);
    lock.type("Wanted").lock();

    final LockStatement statement = (LockStatement) new SQLAntlrParser(null).parse(commandSent());
    assertThat(statement.identifiers).extracting(Identifier::getStringValue).containsExactly("Wanted");
  }

  @Test
  void aLockNamingNothingSendsNothing() {
    new RemoteTransactionExplicitLock(database).lock();

    verify(database, never()).command(anyString(), anyString());
  }

  @Test
  void typesAndBucketsTogetherAreRefusedBeforeAnythingIsSent() {
    // The server's LOCK statement takes either types or buckets: the combined statement the client used to build never parsed
    assertThatThrownBy(() -> new RemoteTransactionExplicitLock(database).type("T").bucket("T_0").lock())
        .isInstanceOf(UnsupportedOperationException.class);

    verify(database, never()).command(anyString(), anyString());
  }

  @Test
  void aSecondLockSendsOnlyTheNamesAskedSinceTheFirst() {
    final RemoteTransactionExplicitLock lock = new RemoteTransactionExplicitLock(database);
    lock.type("A").lock();
    lock.type("B").lock();

    final ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(database, times(2)).command(anyString(), captor.capture());
    final List<String> sent = captor.getAllValues();
    assertThat(((LockStatement) new SQLAntlrParser(null).parse(sent.get(0))).identifiers).extracting(Identifier::getStringValue)
        .containsExactly("A");
    assertThat(((LockStatement) new SQLAntlrParser(null).parse(sent.get(1))).identifiers).extracting(Identifier::getStringValue)
        .containsExactly("B");
  }

  private String commandSent() {
    final ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(database).command(anyString(), captor.capture());
    return captor.getValue();
  }
}
