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

import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

/**
 * The global variables of a database: what {@code SET GLOBAL} and the accessors of {@link DatabaseInternal} store, and the keys the
 * Redis surfaces keep in the database. Every write, whatever its entry point, goes through this map, which holds two rules.
 * <ul>
 * <li>A write, a removal included, asks the user bound to the thread for createRecord or updateRecord on at least one type of the
 * database (on the default type when the database has none). Reads ask nothing. With no security manager or no bound user
 * (embedded use) nothing is asked.</li>
 * <li>The variables stay in the heap until they are removed or the database is closed, so what they hold is bounded: every name is
 * charged the estimated size of itself and of its value, every element of a collection counted, and a write that would take the
 * total past {@link #MAX_BYTES} is refused and leaves the variable as it was. A removal, or a value that takes no more than the one it
 * replaces, is always accepted. The bound is that of one database, not of the server.</li>
 * </ul>
 * Reads are those of a {@link ConcurrentHashMap}. The views are read-only.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class GlobalVariableStore extends AbstractMap<String, Object> implements ConcurrentMap<String, Object> {
  /** The heap the variables of one database may hold: an eighth of the max heap of the JVM. */
  public static final long MAX_BYTES        = Math.max(1L << 20, Runtime.getRuntime().maxMemory() / 8);
  // The entry of the map and the object that keeps the value with what it is charged
  private static final int ENTRY_BYTES      = HeapEstimator.HASH_ENTRY_BYTES + 24;
  // A Redis key is as long as its client likes: a refusal names the start of it
  private static final int MAX_NAME_IN_TEXT = 64;

  private final    ConcurrentHashMap<String, Charged> values  = new ConcurrentHashMap<>();
  private final    AtomicLong                         charged = new AtomicLong();
  private final    LocalDatabase                      database;
  // The access state of the last user found to hold a write grant: the same instance keeps the same answer
  private volatile Object                             writerState;
  // The type that last granted a write, asked first so that writers taking turns do not walk the types at every write
  private volatile String                             grantingType;

  private record Charged(Object value, long bytes) {
  }

  GlobalVariableStore(final LocalDatabase database) {
    this.database = database;
  }

  /**
   * Refuses the user bound to the thread when it may not write global variables. Every write of this map asks it already: a caller
   * asks it on its own to refuse a command before doing any part of it.
   *
   * @throws SecurityException when the user has neither createRecord nor updateRecord on any type
   */
  public void checkMayWrite() {
    if (database.getSecurity() == null)
      return;
    final SecurityDatabaseUser user = database.getBoundUserIfOpen();
    if (user == null)
      return;

    final Object state = user.getAccessState();
    if (state != null && state == writerState) // NOPMD: by identity, the same instance is what keeps the same answer
      return;

    final String last = grantingType;
    if (last == null || !database.getSchema().existsType(last) || !mayWrite(user, last))
      requireWriteGrant(user);
    writerState = state;
  }

  private void requireWriteGrant(final SecurityDatabaseUser user) {
    final Collection<? extends DocumentType> types = database.getSchema().getTypes();
    if (types.isEmpty() && mayWrite(user, SecurityManager.ANY))
      return;

    for (final DocumentType type : types)
      if (mayWrite(user, type.getName())) {
        grantingType = type.getName();
        return;
      }

    throw new SecurityException("User '" + user.getName()
        + "' is not allowed to write global variables: it needs createRecord or updateRecord on at least one type");
  }

  private static boolean mayWrite(final SecurityDatabaseUser user, final String typeName) {
    return user.requestAccessOnType(typeName, SecurityDatabaseUser.ACCESS.CREATE_RECORD)
        || user.requestAccessOnType(typeName, SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
  }

  /**
   * The bytes storing {@code value} under {@code key} would add to what the variables hold now, 0 when it takes no more than what is
   * there. For a caller that stores later (at the commit of its transaction) and has to refuse when the command runs.
   */
  public long growthOf(final String key, final Object value) {
    final Charged current = values.get(key);
    return Math.max(0L, sizeOf(key, value) - (current != null ? current.bytes : 0L));
  }

  /**
   * @param growth what the caller is about to add, the sum of {@link #growthOf} for every name it has not stored yet
   *
   * @throws HeapLimitExceededException when it does not fit
   */
  public void requireRoom(final String key, final long growth) {
    final long current = charged.get();
    if (growth > 0 && growth > MAX_BYTES - current)
      throw refusal(key, growth, current);
  }

  /**
   * Stores, or removes when {@code value} is null, what a command was already allowed to: the permission and the room were asked
   * when it ran, and its transaction has committed since, so it is not refused now. The value is charged as any other.
   */
  public void publishAccepted(final String key, final Object value) {
    values.compute(key, (k, current) -> charge(k, current, value, false));
  }

  @Override
  public Object get(final Object key) {
    final Charged current = values.get(key);
    return current != null ? current.value : null;
  }

  @Override
  public boolean containsKey(final Object key) {
    return values.containsKey(key);
  }

  @Override
  public int size() {
    return values.size();
  }

  @Override
  public boolean isEmpty() {
    return values.isEmpty();
  }

  @Override
  public Set<Map.Entry<String, Object>> entrySet() {
    return new AbstractSet<>() {
      @Override
      public Iterator<Map.Entry<String, Object>> iterator() {
        final Iterator<Map.Entry<String, Charged>> entries = values.entrySet().iterator();
        return new Iterator<>() {
          @Override
          public boolean hasNext() {
            return entries.hasNext();
          }

          @Override
          public Map.Entry<String, Object> next() {
            final Map.Entry<String, Charged> entry = entries.next();
            return new SimpleImmutableEntry<>(entry.getKey(), entry.getValue().value);
          }
        };
      }

      @Override
      public int size() {
        return values.size();
      }
    };
  }

  @Override
  public Object put(final String key, final Object value) {
    Objects.requireNonNull(value);
    checkMayWrite();
    final Object[] previous = new Object[1];
    values.compute(key, (k, current) -> {
      previous[0] = valueOf(current);
      return charge(k, current, value, true);
    });
    return previous[0];
  }

  @Override
  public Object putIfAbsent(final String key, final Object value) {
    Objects.requireNonNull(value);
    checkMayWrite();
    final Object[] previous = new Object[1];
    values.compute(key, (k, current) -> {
      previous[0] = valueOf(current);
      return current != null ? current : charge(k, null, value, true);
    });
    return previous[0];
  }

  @Override
  public Object replace(final String key, final Object value) {
    Objects.requireNonNull(value);
    checkMayWrite();
    final Object[] previous = new Object[1];
    values.computeIfPresent(key, (k, current) -> {
      previous[0] = current.value;
      return charge(k, current, value, true);
    });
    return previous[0];
  }

  @Override
  public boolean replace(final String key, final Object oldValue, final Object newValue) {
    Objects.requireNonNull(oldValue);
    Objects.requireNonNull(newValue);
    checkMayWrite();
    final boolean[] replaced = new boolean[1];
    values.computeIfPresent(key, (k, current) -> {
      replaced[0] = current.value.equals(oldValue);
      return replaced[0] ? charge(k, current, newValue, true) : current;
    });
    return replaced[0];
  }

  @Override
  public Object remove(final Object key) {
    checkMayWrite();
    // AS A ConcurrentHashMap: A NULL KEY IS REFUSED, A KEY OF ANOTHER CLASS IS NOT THERE
    Objects.requireNonNull(key);
    if (!(key instanceof final String name))
      return null;
    final Object[] previous = new Object[1];
    values.computeIfPresent(name, (k, current) -> {
      previous[0] = current.value;
      return charge(k, current, null, true);
    });
    return previous[0];
  }

  @Override
  public boolean remove(final Object key, final Object value) {
    checkMayWrite();
    Objects.requireNonNull(key);
    if (value == null || !(key instanceof final String name))
      return false;
    final boolean[] removed = new boolean[1];
    values.computeIfPresent(name, (k, current) -> {
      removed[0] = current.value.equals(value);
      return removed[0] ? charge(k, current, null, true) : current;
    });
    return removed[0];
  }

  /** One {@link ConcurrentHashMap#compute}: {@code remapping} runs once, while the map holds the bin of the key (issue #7776). */
  @Override
  public Object compute(final String key, final BiFunction<? super String, ? super Object, ?> remapping) {
    checkMayWrite();
    return valueOf(values.compute(key, (k, current) -> charge(k, current, remapping.apply(k, valueOf(current)), true)));
  }

  @Override
  public Object computeIfPresent(final String key, final BiFunction<? super String, ? super Object, ?> remapping) {
    checkMayWrite();
    return valueOf(values.computeIfPresent(key, (k, current) -> charge(k, current, remapping.apply(k, current.value), true)));
  }

  @Override
  public void clear() {
    checkMayWrite();
    for (final String key : values.keySet())
      remove(key);
  }

  private static Object valueOf(final Charged charged) {
    return charged != null ? charged.value : null;
  }

  private static long sizeOf(final String key, final Object value) {
    return ENTRY_BYTES + HeapEstimator.estimate(key) + HeapEstimator.estimateEveryElement(value, MAX_BYTES);
  }

  /**
   * What the map holds for {@code key} once {@code value} replaces {@code current}, null for a removal. Runs inside the
   * {@code compute} of the key, so what it throws leaves the entry, and the total, untouched.
   */
  private Charged charge(final String key, final Charged current, final Object value, final boolean bounded) {
    final long before = current != null ? current.bytes : 0L;
    if (value == null) {
      charged.addAndGet(-before);
      return null;
    }

    final long bytes = sizeOf(key, value);
    final long growth = bytes - before;
    if (bounded && growth > 0) {
      long total;
      do {
        total = charged.get();
        if (growth > MAX_BYTES - total)
          throw refusal(key, bytes, total);
      } while (!charged.compareAndSet(total, total + growth));
    } else if (growth != 0)
      charged.addAndGet(growth);
    return new Charged(value, bytes);
  }

  private HeapLimitExceededException refusal(final String key, final long bytes, final long total) {
    final String name = key.length() > MAX_NAME_IN_TEXT ? key.substring(0, MAX_NAME_IN_TEXT) + "..." : key;
    return new HeapLimitExceededException(
        "Cannot store the global variable '" + name + "' (about " + bytes + " bytes) in database '" + database.getName()
            + "': its global variables hold " + total + " bytes of the " + MAX_BYTES
            + " allowed. Remove the variables no longer needed or raise the max heap of the server");
  }
}
