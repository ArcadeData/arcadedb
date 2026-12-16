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
/* JavaCCOptions:MULTI=true,NODE_USES_PARSER=false,VISITOR=true,TRACK_TOKENS=true,NODE_PREFIX=O,NODE_EXTENDS=,NODE_FACTORY=,SUPPORT_USERTYPE_VISIBILITY_PUBLIC=true */
package com.arcadedb.remote;

import com.arcadedb.database.TransactionExplicitLock;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.parser.Identifier;

import java.util.HashSet;
import java.util.Set;

/**
 * Explicit lock on a transaction to lock buckets and types in pessimistic way. This avoids the retry mechanism of default implicit locking.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class RemoteTransactionExplicitLock implements TransactionExplicitLock {
  private final RemoteDatabase database;
  private final Set<String>    lockedTypeNames   = new HashSet<>();
  private final Set<String>    lockedBucketNames = new HashSet<>();

  public RemoteTransactionExplicitLock(final RemoteDatabase database) {
    this.database = database;
  }

  @Override
  public RemoteTransactionExplicitLock bucket(final String bucketName) {
    lockedBucketNames.add(bucketName);
    return this;
  }

  @Override
  public RemoteTransactionExplicitLock type(final String typeName) {
    lockedTypeNames.add(typeName);
    return this;
  }

  /**
   * Locks the named types or buckets in the open transaction, as the embedded {@code acquireLock()} does: a call with no transaction
   * open is refused ("Transaction not begun"), where the statement it sent used to auto-commit and release its lock before it
   * answered, so the caller believed it held a lock it did not. The names go into the statement as quoted identifiers, so a name that
   * is no bare SQL word (a space, a hyphen, a keyword) reaches the server as the name the caller passed. The server's {@code LOCK}
   * statement takes either types or buckets, so a request naming both is refused up front instead of sending a statement that does
   * not parse. The names collected are cleared whatever the outcome: this object lives as long as the connection, and a name left
   * behind by a refused call would be locked by the next transaction that asks for another.
   */
  @Override
  public void lock() {
    final String command;
    try {
      if (!database.isTransactionActive())
        throw new TransactionException("Transaction not begun");

      if (lockedTypeNames.isEmpty() && lockedBucketNames.isEmpty())
        return;

      if (!lockedTypeNames.isEmpty() && !lockedBucketNames.isEmpty())
        throw new UnsupportedOperationException(
            "The server's LOCK statement locks either types or buckets, so a remote lock cannot name both: lock the types, or the buckets");

      final boolean types = lockedBucketNames.isEmpty();
      final StringBuilder buffer = new StringBuilder(types ? "LOCK TYPE " : "LOCK BUCKET ");
      boolean first = true;
      for (final String name : types ? lockedTypeNames : lockedBucketNames) {
        if (!first)
          buffer.append(", ");
        first = false;
        buffer.append(Identifier.quote(name));
      }
      command = buffer.toString();
    } finally {
      lockedBucketNames.clear();
      lockedTypeNames.clear();
    }

    database.command("sql", command);
  }
}
