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
package com.arcadedb.server.security;

import com.arcadedb.exception.CauseChain;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.server.ErrorConcealment;

import java.util.List;

/**
 * An import of users, groups and API tokens that did not reach its end (issue #15716). Each of the three documents, named
 * {@code groups}, {@code users} and {@code API tokens}, is in exactly one of the lists. The import is idempotent, so running it
 * again completes it.
 */
public class SecurityImportIncompleteException extends RuntimeException {
  private final List<String> applied;
  private final List<String> unconfirmed;
  private final List<String> notApplied;

  public SecurityImportIncompleteException(final List<String> applied, final List<String> unconfirmed,
      final List<String> notApplied, final Throwable cause) {
    super("The import of the security document is incomplete. Applied: " + names(applied)
        + ". Not confirmed, may still be applied: " + names(unconfirmed) + ". Not applied: " + names(notApplied)
        + ". Run the same import again to complete it. Reason: " + describeCause(cause), cause);
    this.applied = List.copyOf(applied);
    this.unconfirmed = List.copyOf(unconfirmed);
    this.notApplied = List.copyOf(notApplied);
  }

  /**
   * The failure behind an import as a client and the log may read it, on one line: the class and the message, or only the class
   * when a failure anywhere in the cause chain quotes a value of the document, which can be a hash: a wrapper's message may
   * repeat it.
   */
  public static String describeCause(final Throwable failure) {
    final String type = failure.getClass().getSimpleName();
    return failure.getMessage() == null || CauseChain.contains(failure, JSONException.class)
        || CauseChain.contains(failure, NumberFormatException.class) ? type :
        type + ": " + ErrorConcealment.singleLine(failure.getMessage());
  }

  /** The documents that are in force. */
  public List<String> applied() {
    return applied;
  }

  /**
   * The documents whose replication failed without an answer, or, on a server that is not in a cluster, whose file could not be
   * saved: they may have been applied, or be applied later.
   */
  public List<String> unconfirmed() {
    return unconfirmed;
  }

  /** The documents that certainly did not change. */
  public List<String> notApplied() {
    return notApplied;
  }

  private static String names(final List<String> documents) {
    return documents.isEmpty() ? "none" : String.join(", ", documents);
  }
}
