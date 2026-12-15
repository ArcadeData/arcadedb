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

import com.arcadedb.database.Document;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntPredicate;

/**
 * The fine-grained privileges (Neo4j-style DENY, property-level and property-value-based record access) one user holds on one type,
 * compiled from the {@code privileges} array of a group's {@code types.<T>} entry. Immutable and thread-safe.
 * <p>
 * Record rules: a record is readable when the type's {@code access} grants {@code readRecord} (or an unconditional {@code grant
 * readRecord} exists) or a conditional grant MATCHes, and no conditional deny MATCHes or is UNKNOWN. Property rules: without any
 * {@code grant readProperty} every property is readable except the denied ones; with at least one, only the granted ones are
 * (whitelist), minus the denied ones.
 */
public final class TypeAccessPolicy {
  private static final int CREATE = 0;
  private static final int READ   = 1;
  private static final int UPDATE = 2;
  private static final int DELETE = 3;

  private enum Action {
    CREATE_RECORD("createRecord", false),
    READ_RECORD("readRecord", false),
    UPDATE_RECORD("updateRecord", false),
    DELETE_RECORD("deleteRecord", false),
    READ_PROPERTY("readProperty", true),
    UPDATE_PROPERTY("updateProperty", true);

    final String  literal;
    final boolean propertyAction;

    Action(final String literal, final boolean propertyAction) {
      this.literal = literal;
      this.propertyAction = propertyAction;
    }

    static Action of(final String literal) {
      if (literal != null)
        for (final Action a : values())
          if (a.literal.equals(literal))
            return a;
      return null;
    }
  }

  /** A compiled property rule: the names it covers and its optional condition. */
  private record PropertyRule(Set<String> names, boolean all, PropertyCondition where) {
    boolean covers(final String name) {
      return all || names.contains(name);
    }
  }

  private final boolean            readByAccess;
  private final boolean[]          unconditionalDenies = new boolean[4];
  private final PropertyCondition[] conditionalReadGrants;
  private final PropertyCondition[] conditionalReadDenies;
  private final PropertyRule[]     propertyReadGrants;
  private final PropertyRule[]     propertyReadDenies;
  private final PropertyRule[]     propertyUpdateDenies;

  /**
   * The mask (and its {@link HiddenProperties} id) the property read rules give for one combination of matching rules, keyed by that
   * combination: bit {@code i} for the {@code i}-th grant, bit {@code grants + j} for the {@code j}-th deny. Only for policies with
   * at most {@link Long#SIZE} property read rules; a null mask has id 0.
   */
  private record MaskEntry(long matches, PropertyMask mask, char id) {
  }

  /** The last combination asked for: records read in a row mostly match the same rules. Immutable entry, so no lock. */
  private volatile MaskEntry lastMask;

  private TypeAccessPolicy(final boolean readByAccess, final boolean[] denies, final List<PropertyCondition> readGrants,
      final List<PropertyCondition> readDenies, final List<PropertyRule> propReadGrants, final List<PropertyRule> propReadDenies,
      final List<PropertyRule> propUpdateDenies) {
    this.readByAccess = readByAccess;
    System.arraycopy(denies, 0, unconditionalDenies, 0, 4);
    this.conditionalReadGrants = readGrants.toArray(new PropertyCondition[0]);
    this.conditionalReadDenies = readDenies.toArray(new PropertyCondition[0]);
    this.propertyReadGrants = propReadGrants.toArray(new PropertyRule[0]);
    this.propertyReadDenies = propReadDenies.toArray(new PropertyRule[0]);
    this.propertyUpdateDenies = propUpdateDenies.toArray(new PropertyRule[0]);
  }

  /**
   * Validates and compiles {@code privileges}.
   *
   * @param readByAccess whether the {@code access} array of the entries the privileges come from grants {@code readRecord}
   * @param privileges   the {@code privileges} entries; null or empty means none
   *
   * @throws IllegalArgumentException naming the offending privilege when one is malformed
   */
  public static TypeAccessPolicy of(final boolean readByAccess, final List<JSONObject> privileges) {
    final boolean[] denies = new boolean[4];
    final List<PropertyCondition> readGrants = new ArrayList<>();
    final List<PropertyCondition> readDenies = new ArrayList<>();
    final List<PropertyRule> propReadGrants = new ArrayList<>();
    final List<PropertyRule> propReadDenies = new ArrayList<>();
    final List<PropertyRule> propUpdateDenies = new ArrayList<>();
    boolean effectiveReadByAccess = readByAccess;

    if (privileges != null)
      for (final JSONObject privilege : privileges) {
        try {
          final String effect = privilege.getString("effect", null);
          final boolean deny;
          if ("deny".equals(effect))
            deny = true;
          else if ("grant".equals(effect))
            deny = false;
          else
            throw new IllegalArgumentException("'effect' must be 'grant' or 'deny' but was '" + effect + "'");

          final Action action = Action.of(privilege.getString("action", null));
          if (action == null)
            throw new IllegalArgumentException("unknown 'action' '" + privilege.getString("action", null) + "'");

          for (final String key : privilege.keySet())
            if (!"effect".equals(key) && !"action".equals(key) && !"properties".equals(key) && !"where".equals(key))
              throw new IllegalArgumentException("unknown key '" + key + "'");

          final boolean readAction = action == Action.READ_RECORD || action == Action.READ_PROPERTY;
          if (!deny && !readAction)
            throw new IllegalArgumentException("'grant' is only allowed for readRecord and readProperty; grant '" + action.literal
                + "' through the 'access' array");

          PropertyRule propertyRule = null;
          if (action.propertyAction) {
            if (!privilege.has("properties") || privilege.isNull("properties"))
              throw new IllegalArgumentException("'" + action.literal + "' needs a 'properties' array");
            final JSONArray array = privilege.getJSONArray("properties");
            if (array.length() == 0)
              throw new IllegalArgumentException("'properties' must not be empty");
            final Set<String> names = new HashSet<>();
            boolean all = false;
            for (int i = 0; i < array.length(); i++) {
              final Object name = array.get(i);
              if (!(name instanceof String s) || s.isEmpty())
                throw new IllegalArgumentException("'properties' must hold non-empty names");
              if ("*".equals(s))
                all = true;
              else
                names.add(s);
            }
            propertyRule = new PropertyRule(Set.copyOf(names), all, null);
          } else if (privilege.has("properties"))
            throw new IllegalArgumentException("'properties' is only allowed for readProperty and updateProperty");

          PropertyCondition where = null;
          if (privilege.has("where")) {
            if (!readAction)
              throw new IllegalArgumentException("'where' is only allowed for readRecord and readProperty");
            if (privilege.isNull("where"))
              throw new IllegalArgumentException("'where' must be an object");
            where = PropertyCondition.fromJSON(privilege.getJSONObject("where"));
          }

          switch (action) {
          case CREATE_RECORD -> denies[CREATE] = true;
          case UPDATE_RECORD -> denies[UPDATE] = true;
          case DELETE_RECORD -> denies[DELETE] = true;
          case READ_RECORD -> {
            if (deny) {
              if (where == null)
                denies[READ] = true;
              else
                readDenies.add(where);
            } else if (where == null)
              effectiveReadByAccess = true;
            else
              readGrants.add(where);
          }
          case READ_PROPERTY -> {
            final PropertyRule rule = new PropertyRule(propertyRule.names(), propertyRule.all(), where);
            if (deny)
              propReadDenies.add(rule);
            else
              propReadGrants.add(rule);
          }
          case UPDATE_PROPERTY -> propUpdateDenies.add(propertyRule);
          }
        } catch (final IllegalArgumentException e) {
          throw new IllegalArgumentException("Invalid privilege " + privilege + ": " + e.getMessage(), e);
        } catch (final RuntimeException e) {
          throw new IllegalArgumentException("Invalid privilege " + privilege + ": " + e, e);
        }
      }

    return new TypeAccessPolicy(effectiveReadByAccess, denies, readGrants, readDenies, propReadGrants, propReadDenies,
        propUpdateDenies);
  }

  /** True when no conditional read rule and no property rule exists, so there is nothing to evaluate per record. */
  public boolean isTrivial() {
    return conditionalReadGrants.length == 0 && conditionalReadDenies.length == 0 && !hasPropertyReadRules()
        && !hasPropertyUpdateRules();
  }

  /** Length 4, in {@link SecurityDatabaseUser.ACCESS} ordinal order (create, read, update, delete). */
  public boolean[] unconditionalDenies() {
    return unconditionalDenies.clone();
  }

  /** Whether any record of the type can be read: through the access array, an unconditional grant, or a conditional grant. */
  public boolean grantsRead() {
    return readByAccess || conditionalReadGrants.length > 0;
  }

  public boolean hasRecordReadRules() {
    return conditionalReadDenies.length > 0 || (!readByAccess && conditionalReadGrants.length > 0);
  }

  public boolean hasPropertyReadRules() {
    return propertyReadGrants.length > 0 || propertyReadDenies.length > 0;
  }

  public boolean hasPropertyUpdateRules() {
    return propertyUpdateDenies.length > 0;
  }

  /** Whether {@code record} is readable. Must be called on an unmasked record. */
  public boolean canRead(final Document record) {
    boolean granted = readByAccess;
    if (!granted)
      for (final PropertyCondition grant : conditionalReadGrants)
        if (grant.evaluate(record) == PropertyCondition.MATCH) {
          granted = true;
          break;
        }
    if (!granted)
      return false;

    // fail closed: a deny whose condition cannot be evaluated denies
    for (final PropertyCondition deny : conditionalReadDenies)
      if (deny.evaluate(record) != PropertyCondition.NO_MATCH)
        return false;
    return true;
  }

  /**
   * The mask of the properties the user may not read on {@code record}, or null when none can be hidden. It is derived from the rules
   * that match the record, not from its property names, so it is the same for every record the same rules match. Must be called
   * before any mask is installed on {@code record}: the conditions read the stored values.
   */
  public PropertyMask maskOf(final Document record) {
    return maskEntry(record).mask();
  }

  /**
   * The {@link HiddenProperties} id of {@link #maskOf}, 0 when nothing is hidden: what a record carries. Same preconditions as
   * {@link #maskOf}.
   */
  public char maskIdOf(final Document record) {
    return maskEntry(record).id();
  }

  /**
   * The mask of {@code record} with its id. Up to {@link Long#SIZE} rules the combination of matching rules is the key of the cached
   * last entry (with no property rule at all that is the null mask, reached without evaluating anything); past it every call
   * evaluates the rules in full.
   */
  private MaskEntry maskEntry(final Document record) {
    if (propertyReadGrants.length + propertyReadDenies.length > Long.SIZE) {
      final PropertyMask mask = buildMask(matchedRules(record));
      return new MaskEntry(0L, mask, mask == null ? 0 : HiddenProperties.intern(mask));
    }

    long matches = 0L;
    for (int i = 0; i < propertyReadGrants.length; i++) {
      final PropertyCondition where = propertyReadGrants[i].where();
      if (where == null || where.evaluate(record) == PropertyCondition.MATCH)
        matches |= 1L << i;
    }
    for (int j = 0, bit = propertyReadGrants.length; j < propertyReadDenies.length; j++, bit++) {
      final PropertyCondition where = propertyReadDenies[j].where();
      // fail closed: a deny whose condition cannot be evaluated denies
      if (where == null || where.evaluate(record) != PropertyCondition.NO_MATCH)
        matches |= 1L << bit;
    }

    final MaskEntry last = lastMask;
    if (last != null && last.matches() == matches)
      return last;

    final long key = matches;
    final PropertyMask mask = buildMask(rule -> (key >>> rule & 1L) != 0L);
    final MaskEntry entry = new MaskEntry(key, mask, mask == null ? 0 : HiddenProperties.intern(mask));
    lastMask = entry;
    return entry;
  }

  /** Whether each property read rule matches {@code record}, grants first then denies; for a policy too large for the cached key. */
  private IntPredicate matchedRules(final Document record) {
    final boolean[] matched = new boolean[propertyReadGrants.length + propertyReadDenies.length];
    for (int i = 0; i < propertyReadGrants.length; i++) {
      final PropertyCondition where = propertyReadGrants[i].where();
      matched[i] = where == null || where.evaluate(record) == PropertyCondition.MATCH;
    }
    for (int j = 0; j < propertyReadDenies.length; j++) {
      final PropertyCondition where = propertyReadDenies[j].where();
      // fail closed: a deny whose condition cannot be evaluated denies
      matched[propertyReadGrants.length + j] = where == null || where.evaluate(record) != PropertyCondition.NO_MATCH;
    }
    return rule -> matched[rule];
  }

  /** The mask the matching rules give, rule {@code i} numbered as in {@link MaskEntry}, or null when nothing can be hidden. */
  private PropertyMask buildMask(final IntPredicate matched) {
    final boolean whitelist = propertyReadGrants.length > 0;
    boolean allowAll = false;
    final Set<String> allowed = new HashSet<>();
    for (int i = 0; i < propertyReadGrants.length; i++) {
      if (!matched.test(i))
        continue;
      final PropertyRule rule = propertyReadGrants[i];
      if (rule.all())
        allowAll = true;
      else
        allowed.addAll(rule.names());
    }

    boolean denyAll = false;
    final Set<String> denied = new HashSet<>();
    for (int j = 0; j < propertyReadDenies.length; j++) {
      if (!matched.test(propertyReadGrants.length + j))
        continue;
      final PropertyRule rule = propertyReadDenies[j];
      if (rule.all())
        denyAll = true;
      else
        denied.addAll(rule.names());
    }

    if (!whitelist && !denyAll && denied.isEmpty())
      return null;
    return new PropertyMask(whitelist, allowAll, Set.copyOf(allowed), denyAll, Set.copyOf(denied));
  }

  /**
   * The names of the properties of {@code stored} the user may not read, or null when none is hidden: for the write checks on the
   * stored unmasked original.
   */
  public Set<String> hiddenNames(final Document stored) {
    final PropertyMask mask = maskOf(stored);
    if (mask == null)
      return null;

    Set<String> hidden = null;
    for (final String name : stored.getPropertyNames())
      if (mask.hides(name)) {
        if (hidden == null)
          hidden = new HashSet<>();
        hidden.add(name);
      }
    return hidden == null ? null : Set.copyOf(hidden);
  }

  /** Whether the user may create, change or remove {@code name}. */
  public boolean canUpdateProperty(final String name) {
    for (final PropertyRule rule : propertyUpdateDenies)
      if (rule.covers(name))
        return false;
    return true;
  }

  /**
   * Whether {@code property} can be hidden on some record, independent of record values: a deny names it (or {@code *}), or the
   * whitelist does not grant it unconditionally. An index over such a property would answer a key lookup from stored values the
   * mask hides.
   */
  public boolean mayHide(final String property) {
    for (final PropertyRule rule : propertyReadDenies)
      if (rule.covers(property))
        return true;
    if (propertyReadGrants.length > 0) {
      for (final PropertyRule rule : propertyReadGrants)
        if (rule.covers(property) && rule.where() == null)
          return false;
      return true;
    }
    return false;
  }
}
