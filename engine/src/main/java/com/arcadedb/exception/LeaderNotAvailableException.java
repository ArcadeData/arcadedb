/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
 * Thrown when a write a follower has to forward found no elected leader within the wait it is given. Nothing was executed and an
 * election clears the condition, so the caller may retry the request as it is (HTTP 503).
 * <p>
 * Deliberately a {@link TransactionException} and not a {@link NeedRetryException}: the transaction retry loops of the engine retry
 * a {@code NeedRetryException} in place, and each retry of this one would wait for a leader again, multiplying the wait by the
 * number of retries.
 */
public class LeaderNotAvailableException extends TransactionException {
  public LeaderNotAvailableException(final String message) {
    super(message);
  }
}
