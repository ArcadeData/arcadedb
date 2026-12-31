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
 * The transaction IS committed in its database, but its changes to the edges of a linked one failed there: an edge between the two can be seen
 * from one side only until the engine completes the commit, when the link is used again or, in a cluster, by the leader in a moment.
 * <p>
 * <b>Do NOT retry the transaction</b>: its edges would be written a second time.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LinkedCommitIncompleteException extends TransactionCommittedRemotelyException {
  /**
   * With no cause, on purpose: the failure of the linked database can be a retryable one, and what decides whether to retry looks for it in the
   * causes. It is added as a suppressed one.
   */
  public LinkedCommitIncompleteException(final String message) {
    super(message);
  }
}
