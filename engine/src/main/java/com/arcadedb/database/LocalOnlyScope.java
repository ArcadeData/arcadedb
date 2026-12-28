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

import com.arcadedb.exception.QueryNotIdempotentException;

/**
 * Keeps what a request runs inside its database. The statements and steps that read or write a file or a URL named by the caller
 * ({@code LOAD CSV}, {@code BACKUP}, {@code EXPORT} and {@code IMPORT DATABASE}, the Gremlin {@code io()} step) ask
 * {@link #check} before they start and are refused while the calling thread is in the scope, wherever they come from: written in
 * the request, nested in another statement, or put together while it runs. A new operation of that kind asks too. The code of a
 * function the deployment installs in a host language is not covered.
 * <p>
 * The scope is the calling thread's, so an operation that asks must run on it. It is entered by {@code GET /api/v1/query}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class LocalOnlyScope {
  private static final ThreadLocal<boolean[]> ACTIVE = ThreadLocal.withInitial(() -> new boolean[1]);

  /**
   * A {@link QueryNotIdempotentException}, as the refusal of a statement a query cannot run is, so it is answered as the
   * caller's mistake.
   */
  public static class RefusedException extends QueryNotIdempotentException {
    public RefusedException(final String message) {
      super(message);
    }
  }

  private LocalOnlyScope() {
  }

  /**
   * Enters the scope.
   *
   * @return whether the thread was already in it, to give back to {@link #exit} in a {@code finally}
   */
  public static boolean enter() {
    final boolean[] active = ACTIVE.get();
    final boolean outer = active[0];
    active[0] = true;
    return outer;
  }

  /**
   * Leaves the scope {@link #enter} entered.
   *
   * @param outer what {@link #enter} answered
   */
  public static void exit(final boolean outer) {
    ACTIVE.get()[0] = outer;
  }

  /**
   * Refuses an operation on a file or a URL when the calling thread is in the scope.
   *
   * @param operation what is being asked, for the message: "LOAD CSV"
   *
   * @throws RefusedException when the calling thread is in the scope
   */
  public static void check(final String operation) {
    if (ACTIVE.get()[0])
      throw new RefusedException(
          "Cannot run " + operation + " in a GET query, which does not access files or URLs: send the statement with POST");
  }
}
