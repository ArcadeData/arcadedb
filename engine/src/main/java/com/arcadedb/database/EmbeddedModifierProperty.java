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

import java.util.Collection;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;

/**
 * Allows to get the document owner from a property in the parent object.
 *
 * @author Luca Garulli
 */
public class EmbeddedModifierProperty implements EmbeddedModifier {
  private final Document owner;
  private final String   propertyName;

  public EmbeddedModifierProperty(final Document owner, final String propertyName) {
    this.owner = owner;
    this.propertyName = propertyName;
  }

  @Override
  public Document getOwner() {
    return owner;
  }

  @Override
  public EmbeddedDocument getEmbeddedDocument(final EmbeddedDocument current) {
    final Object value = owner.modify().get(propertyName);
    if (value instanceof EmbeddedDocument document)
      return document;
    // AN ELEMENT OF A LIST OR A MAP HELD BY THE PROPERTY (ISSUE #14842): THE ELEMENT ITSELF OR, WHEN IT WAS READ FROM A COPY
    // OF THE OWNER, THE EQUAL ONE. EQUAL ELEMENTS ARE INTERCHANGEABLE: WHICHEVER IS MODIFIED, THE COLLECTION ENDS UP THE SAME
    final Object same = find(value, current, true);
    return (EmbeddedDocument) (same != null ? same : find(value, current, false));
  }

  @Override
  public void setEmbeddedDocument(final EmbeddedDocument current, final EmbeddedDocument replacement) {
    final MutableDocument mutableOwner = owner.modify();
    final Object value = mutableOwner.get(propertyName);
    if (value instanceof List || value instanceof Map) {
      // THE ELEMENT IS REPLACED IN PLACE: SETTING THE COLLECTION AGAIN WOULD CONVERT ITS ELEMENTS AND LOSE THE REPLACEMENT
      if (replace(value, current, replacement))
        mutableOwner.markDirty();
    } else
      mutableOwner.set(propertyName, replacement);
  }

  private static Object find(final Object container, final EmbeddedDocument current, final boolean sameInstance) {
    final Collection<?> items = container instanceof Map<?, ?> map ? map.values() : container instanceof List<?> list ? list : null;
    if (items == null)
      return null;
    for (final Object item : items) {
      if (sameInstance ? item == current : item instanceof EmbeddedDocument && current.equals(item))
        return item;
      final Object found = find(item, current, sameInstance);
      if (found != null)
        return found;
    }
    return null;
  }

  private static boolean replace(final Object container, final EmbeddedDocument current, final EmbeddedDocument replacement) {
    if (container instanceof List<?> list) {
      final ListIterator<Object> it = (ListIterator<Object>) list.listIterator();
      while (it.hasNext()) {
        final Object item = it.next();
        if (item == current) {
          it.set(replacement);
          return true;
        }
        if (replace(item, current, replacement))
          return true;
      }
    } else if (container instanceof Map<?, ?> map)
      for (final Map.Entry<Object, Object> entry : ((Map<Object, Object>) map).entrySet()) {
        if (entry.getValue() == current) {
          entry.setValue(replacement);
          return true;
        }
        if (replace(entry.getValue(), current, replacement))
          return true;
      }
    return false;
  }
}
