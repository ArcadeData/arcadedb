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
 * Thrown when a read that asked for a consistency level could not be confirmed against the cluster: the leader's quorum did not
 * answer for the read index within the wait, leadership moved under the read, or this node did not apply up to the read index in
 * time. Nothing was served and the same read can succeed once the cluster has a reachable quorum again, so it is classified as
 * retryable on every wire (HTTP 503).
 * <p>
 * Deliberately not a {@link NeedRetryException}, like {@link LeaderNotAvailableException}: the transaction retry loops of the
 * engine retry a {@code NeedRetryException} in place, and each retry of this one would wait for the quorum again, multiplying
 * the time the request is held by the number of retries.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class ReadConsistencyNotConfirmedException extends ArcadeDBException {
  public ReadConsistencyNotConfirmedException(final String message) {
    super(message);
  }

  public ReadConsistencyNotConfirmedException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
