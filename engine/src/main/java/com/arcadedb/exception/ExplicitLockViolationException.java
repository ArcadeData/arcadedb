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
package com.arcadedb.exception;

/**
 * Thrown at commit when a transaction that took an explicit lock ({@code LOCK TYPE} / {@code LOCK BUCKET},
 * {@code Database.acquireLock()}) modified a resource that lock did not name. The caller's mistake, as the other refusals of an
 * explicit lock are, so it is classified as a client error (issue #14955); still a {@link TransactionException}, as it was.
 */
public class ExplicitLockViolationException extends TransactionException {
  public ExplicitLockViolationException(final String message) {
    super(message);
  }
}
