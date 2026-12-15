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

import java.util.Map;
import java.util.Set;

/**
 * Which properties a read privilege hides from a user on one record, as a description derived from the rules that apply to the record
 * rather than from the record's own property names: the same rules give the same mask for every record, whatever names a schemaless
 * record carries, so the masks in use are bounded by the combinations of the configured rules ({@link HiddenProperties}).
 *
 * @param whitelist whether only the allowed properties are readable (the type has a {@code grant readProperty})
 * @param allowAll  in whitelist mode, whether a matching grant covers every property
 * @param allowed   in whitelist mode, the names the matching grants cover
 * @param denyAll   whether a matching deny covers every property
 * @param denied    the names the matching denies cover
 */
public record PropertyMask(boolean whitelist, boolean allowAll, Set<String> allowed, boolean denyAll, Set<String> denied) {
  /** The mask of the overflow of {@link HiddenProperties}: everything is hidden. */
  static final PropertyMask HIDE_ALL = new PropertyMask(false, false, Set.of(), true, Set.of());

  public boolean hides(final String property) {
    if (denyAll || denied.contains(property))
      return true;
    return whitelist && !allowAll && !allowed.contains(property);
  }

  /** Removes from {@code map} the properties this mask hides. */
  public void removeFrom(final Map<String, Object> map) {
    if (denyAll)
      map.clear();
    else
      map.keySet().removeIf(this::hides);
  }
}
