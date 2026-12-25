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
 * not counted, and gives {@link #exit} what {@link #enter} answered: the level restores the depth it found instead of subtracting one,
 * so a level whose {@code exit} never ran (an {@code Error} raised inside the {@code finally} of a thread at the end of its stack)
 * is corrected by the level around it and cannot leave a pooled worker thread one level deeper for good.
 * <p>
 * The counter is a single {@code int[1]} per thread that ever ran user code and is never removed at the outermost {@code exit}:
 * dropping and re-creating it would cost an allocation for every function call and trigger firing, which is what this class
 * avoids on those paths (no string is built until an entry is refused).
 */
public final class UserCodeNesting {
  private static final ThreadLocal<int[]> DEPTH = ThreadLocal.withInitial(() -> new int[1]);

  /** Raised when user code nests deeper than {@link GlobalConfiguration#USER_CODE_MAX_NESTING}. */
  public static class UserCodeNestingException extends CommandSemanticException {
    public UserCodeNestingException(final String message) {
      super(message);
    }
  }

  private UserCodeNesting() {
  }

  /**
   * Enters a level. The description of what is entered is given in two parts, the kind and the name, so that the caller builds no
   * string for a call that is not refused.
   *
   * @param kind what is being entered, for the message: "SQL function", "JavaScript trigger"
   * @param name the name of the function or trigger, for the message
   *
   * @return the depth outside this level, to give back to {@link #exit}
   *
   * @throws UserCodeNestingException when the thread already runs the maximum number of nested functions and triggers
   */
  public static int enter(final Database database, final String kind, final String name) {
    final int[] depth = DEPTH.get();
    final int outer = depth[0];
    // The outermost level is never refused, whatever the bound (it is at least 1): the setting is read for the nested ones only
    if (outer > 0) {
      final int max = database.getConfiguration().getValueAsInteger(GlobalConfiguration.USER_CODE_MAX_NESTING);
      if (max > 0 && outer >= max)
        throw new UserCodeNestingException("Cannot run " + kind + " '" + name + "': user functions and triggers are nested " + outer
            + " deep (" + GlobalConfiguration.USER_CODE_MAX_NESTING.getKey() + "). A function that calls itself, or a trigger that"
            + " writes a record of its own type, never ends");
    }
    depth[0] = outer + 1;
    return outer;
  }

  /** How many functions and triggers the calling thread is running, one inside the other. 0 for none. */
  public static int current() {
    return DEPTH.get()[0];
  }

  /**
   * Continues on the calling thread the nesting of the thread that handed it the work, as {@link #current} answered it there.
   *
   * @return the depth the calling thread had, to give back to {@link #exit}
   */
  public static int resume(final int nesting) {
    final int[] depth = DEPTH.get();
    final int previous = depth[0];
    depth[0] = nesting;
    return previous;
  }

  /**
   * Leaves the level {@link #enter} entered.
   *
   * @param outer what {@link #enter} answered
   */
  public static void exit(final int outer) {
    DEPTH.get()[0] = outer;
  }
}
