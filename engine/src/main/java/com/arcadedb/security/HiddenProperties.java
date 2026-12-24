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

import com.arcadedb.log.LogManager;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.logging.Level;

/**
 * Interns the {@link PropertyMask}s of the read privileges, so a record carries its mask as one {@code char} (id 0 means "no mask")
 * instead of a reference: {@code ImmutableDocument} has exactly two spare bytes of object padding, and a reference would grow every
 * record the engine reads, masked or not.
 * <p>
 * A mask describes the matching rules, not the record, so the number of distinct masks is bounded by the combinations of the rules
 * configured (a handful), whatever property names the records carry. If a configuration ever produced more than {@link #MAX_MASKS},
 * the overflow id {@link #HIDE_ALL} is handed out, which hides every property: the safe direction. A mask that overflowed is not
 * retained, so a configuration that keeps producing new ones does not grow the registry past its bound.
 * <p>
 * Registering a mask costs one slot write: the masks live in fixed segments that are never copied, and a reader takes no lock.
 */
public final class HiddenProperties {
  public static final char HIDE_ALL  = Character.MAX_VALUE;
  static final        int  MAX_MASKS = Character.MAX_VALUE - 1;

  private static final Registry GLOBAL = new Registry(MAX_MASKS);

  private HiddenProperties() {
  }

  /** The id of {@code mask}. */
  public static char intern(final PropertyMask mask) {
    return GLOBAL.intern(mask);
  }

  /** Whether the mask with id {@code id} (not 0) hides {@code property}. */
  public static boolean hides(final char id, final String property) {
    return GLOBAL.hides(id, property);
  }

  /** Removes from {@code map} the properties the mask with id {@code id} (not 0) hides. */
  public static void removeFrom(final char id, final Map<String, Object> map) {
    GLOBAL.removeFrom(id, map);
  }

  /** How many distinct masks are registered: the figure to watch against {@link #MAX_MASKS}. */
  public static int maskCount() {
    return GLOBAL.size();
  }

  /** How many times a mask found no free id and was answered {@link #HIDE_ALL}. */
  public static long overflowCount() {
    return GLOBAL.overflows();
  }

  /** The id of the mask registered in slot {@code slot}: {@link #HIDE_ALL} once the ids are used up, never a wrap-around to an id in use. */
  static char idFor(final int slot) {
    return idFor(slot, MAX_MASKS);
  }

  static char idFor(final int slot, final int maxMasks) {
    return slot > maxMasks ? HIDE_ALL : (char) slot;
  }

  /** One registry of masks: the global one, and small ones the tests fill to the bound without using up the ids of everything else. */
  static final class Registry {
    private static final int SEGMENT_BITS = 8;
    private static final int SEGMENT_SIZE = 1 << SEGMENT_BITS;
    private static final int SEGMENT_MASK = SEGMENT_SIZE - 1;

    private final int                                                       maxMasks;
    private final ConcurrentMap<PropertyMask, Character>                    ids = new ConcurrentHashMap<>();
    // INDEXED BY ID; SLOT 0 UNUSED. A SEGMENT IS ALLOCATED ONCE AND ITS SLOTS ARE WRITTEN ONCE, BEFORE THE ID IS HANDED OUT: A READER NEEDS
    // NO LOCK, AND REGISTERING NEVER COPIES WHAT IS ALREADY THERE
    private final AtomicReferenceArray<AtomicReferenceArray<PropertyMask>> segments;
    private       int                                                       next = 1;
    private       long                                                      overflows;

    Registry(final int maxMasks) {
      this.maxMasks = maxMasks;
      this.segments = new AtomicReferenceArray<>((maxMasks >>> SEGMENT_BITS) + 1);
    }

    char intern(final PropertyMask mask) {
      // a known mask costs one map lookup and no lock
      final Character known = ids.get(mask);
      if (known != null)
        return known;
      synchronized (this) {
        final Character again = ids.get(mask);
        if (again != null)
          return again;
        final char id = idFor(next, maxMasks);
        if (id == HIDE_ALL) {
          if (overflows++ == 0)
            LogManager.instance().log(HiddenProperties.class, Level.WARNING,
                "More than %d distinct property masks: the properties of every record of a mask beyond them are hidden", null, maxMasks);
          return HIDE_ALL;
        }
        AtomicReferenceArray<PropertyMask> segment = segments.get(id >>> SEGMENT_BITS);
        if (segment == null) {
          segment = new AtomicReferenceArray<>(SEGMENT_SIZE);
          segments.set(id >>> SEGMENT_BITS, segment);
        }
        segment.set(id & SEGMENT_MASK, mask);
        ++next;
        ids.put(mask, id);
        return id;
      }
    }

    boolean hides(final char id, final String property) {
      return id == HIDE_ALL || maskOf(id).hides(property);
    }

    void removeFrom(final char id, final Map<String, Object> map) {
      if (id == HIDE_ALL)
        map.clear();
      else
        maskOf(id).removeFrom(map);
    }

    int size() {
      return ids.size();
    }

    synchronized long overflows() {
      return overflows;
    }

    private PropertyMask maskOf(final char id) {
      return segments.get(id >>> SEGMENT_BITS).get(id & SEGMENT_MASK);
    }
  }
}
