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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandSemanticException;

/**
 * How deep user code runs inside user code on the calling thread: a user function called from the body of a function, a trigger fired
 * by the write of another trigger or of a function. Each level costs hundreds of stack frames (statement planning and execution), so
 * a function that calls itself, or a trigger that writes a record of its own type, ends in a {@code StackOverflowError} that left the
 * server as an HTTP 500 naming the Error (or as a trigger failure whose message repeats the failure of every level). Entering a level
 * past {@link GlobalConfiguration#USER_CODE_MAX_NESTING} is refused with a {@link UserCodeNestingException} instead.
 * <p>
 * A caller pairs {@link #enter} with {@link #exit} in a {@code finally}, entering outside the {@code try} so that a refused entry is
 * not counted.
 */
public final class UserCodeNesting {
  /** Raised when user code nests deeper than {@link GlobalConfiguration#USER_CODE_MAX_NESTING}. */
  public static class UserCodeNestingException extends CommandSemanticException {
    public UserCodeNestingException(final String message) {
      super(message);
    }
  }

  private static final ThreadLocal<int[]> DEPTH = ThreadLocal.withInitial(() -> new int[1]);

  private UserCodeNesting() {
  }

  /**
   * @param what names the function or trigger being entered, for the message
   *
   * @throws UserCodeNestingException when the thread already runs the maximum number of nested functions and triggers
   */
  public static void enter(final Database database, final String what) {
    final int[] depth = DEPTH.get();
    final int max = database.getConfiguration().getValueAsInteger(GlobalConfiguration.USER_CODE_MAX_NESTING);
    if (max > 0 && depth[0] >= max)
      throw new UserCodeNestingException("Cannot run " + what + ": user functions and triggers are nested " + depth[0]
          + " deep (" + GlobalConfiguration.USER_CODE_MAX_NESTING.getKey() + "). A function that calls itself, or a trigger that writes"
          + " a record of its own type, never ends");
    depth[0]++;
  }

  public static void exit() {
    DEPTH.get()[0]--;
  }
}
