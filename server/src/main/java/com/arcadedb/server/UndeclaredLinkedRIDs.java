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
package com.arcadedb.server;

import java.util.concurrent.Callable;

/**
 * Tells, for the command a thread is running, that its client did not declare that it reads the RIDs of linked databases (issue #15819), so
 * a node that forwards the command to the leader does not declare it either: the leader then refuses the answer inside its transaction, where
 * this node could only refuse it after the commit. Not set for a command that has no such client, whose answer is read by this node.
 */
public final class UndeclaredLinkedRIDs {
  private static final ThreadLocal<Boolean> UNDECLARED = new ThreadLocal<>();

  private UndeclaredLinkedRIDs() {
  }

  public static boolean isSet() {
    return UNDECLARED.get() != null;
  }

  /** Runs {@code task} for a client that did not declare them. */
  public static <T> T call(final Callable<T> task) throws Exception {
    final Boolean previous = UNDECLARED.get();
    UNDECLARED.set(Boolean.TRUE);
    try {
      return task.call();
    } finally {
      if (previous == null)
        UNDECLARED.remove();
    }
  }
}
