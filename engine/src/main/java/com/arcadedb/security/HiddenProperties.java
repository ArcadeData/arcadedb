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
package com.arcadedb.security;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Interns the {@link PropertyMask}s of the read privileges, so a record carries its mask as one {@code char} (id 0 means "no mask")
 * instead of a reference: {@code ImmutableDocument} has exactly two spare bytes of object padding, and a reference would grow every
 * record the engine reads, masked or not.
 * <p>
 * A mask describes the matching rules, not the record, so the number of distinct masks is bounded by the combinations of the rules
 * configured (a handful), whatever property names the records carry. If a configuration ever produced more than {@link #MAX_MASKS},
 * the overflow id {@link #HIDE_ALL} is handed out, which hides every property: the safe direction.
 */
public final class HiddenProperties {
  public static final  char                              HIDE_ALL  = Character.MAX_VALUE;
  private static final int                               MAX_MASKS = Character.MAX_VALUE - 1;
  private static final ConcurrentMap<PropertyMask, Character> IDS  = new ConcurrentHashMap<>();
  private static final Object                            LOCK      = new Object();
  // INDEXED BY ID; SLOT 0 UNUSED. REPLACED, NEVER MUTATED: A READER NEEDS NO LOCK
  private static volatile PropertyMask[]                 masks     = new PropertyMask[1];

  private HiddenProperties() {
  }

  /** The id of {@code mask}. */
  public static char intern(final PropertyMask mask) {
    // a known mask costs one map lookup: computeIfAbsent returns a present mapping without running the function
    return IDS.computeIfAbsent(mask, HiddenProperties::register);
  }

  /** The id of a mask seen for the first time, registered under the lock that replaces {@link #masks}. */
  private static Character register(final PropertyMask mask) {
    synchronized (LOCK) {
      final int slot = masks.length;
      final char id = idFor(slot);
      if (id != HIDE_ALL) {
        final PropertyMask[] grown = Arrays.copyOf(masks, slot + 1);
        grown[slot] = mask;
        masks = grown;
      }
      return id;
    }
  }

  /** The id of the mask registered in slot {@code slot}: {@link #HIDE_ALL} once the ids are used up, never a wrap-around to an id in use. */
  static char idFor(final int slot) {
    return slot > MAX_MASKS ? HIDE_ALL : (char) slot;
  }

  /** Whether the mask with id {@code id} (not 0) hides {@code property}. */
  public static boolean hides(final char id, final String property) {
    return id == HIDE_ALL || masks[id].hides(property);
  }

  /** Removes from {@code map} the properties the mask with id {@code id} (not 0) hides. */
  public static void removeFrom(final char id, final Map<String, Object> map) {
    if (id == HIDE_ALL)
      map.clear();
    else
      masks[id].removeFrom(map);
  }
}
