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
package com.arcadedb.query.sql.parser;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * This class is used by the query planner to extract subqueries and move them to LET clause
 * <br>
 * An example:
 * <br>
 * <br>
 * {@literal
 * select from foo where name in (select name from bar)
 * }
 * <br><br>
 * will become
 * <br><br>
 * {@literal
 * select from foo<br>
 * let _$$$SUBQUERY$$_0 = (select name from bar)<br>
 * where name in _$$$SUBQUERY$$_0
 * }
 * <br>
 *
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class SubQueryCollector {

  protected static final String GENERATED_ALIAS_PREFIX = GeneratedAlias.PREFIX + "SUBQUERY$$$_";
  protected              int    nextAliasId            = 0;
  private final          String aliasPrefix;

  protected final Map<Identifier, Statement> subQueries = new LinkedHashMap<>();

  public SubQueryCollector() {
    this("");
  }

  /**
   * @param scope added to the generated aliases, so the LETs of two collectors planned onto one context do not overwrite each
   *              other (the SET of an UPDATE and the WHERE of its source plan, issue #14870)
   */
  public SubQueryCollector(final String scope) {
    this.aliasPrefix = GENERATED_ALIAS_PREFIX + scope;
  }

  /**
   * Tells whether {@code name} is one of the aliases this collector generates when it lifts a sub-query out of an
   * expression and into a LET clause. Such an alias is not a user-visible variable: it holds a value only once the
   * LET step that computes it has run, so a planner that evaluates it earlier than that must not read the resulting
   * {@code null} as "the sub-query returned nothing" (issue #7054).
   */
  public static boolean isGeneratedAlias(final String name) {
    return name != null && name.startsWith(GENERATED_ALIAS_PREFIX);
  }

  protected Identifier getNextAlias() {
    final Identifier result = new Identifier(aliasPrefix + (nextAliasId++));
    result.internalAlias = true;
    return result;
  }

  /**
   * clean the content, but NOT the counter!
   */
  public void reset() {
    this.subQueries.clear();
  }

  public Identifier addStatement(final Identifier alias, final Statement stm) {
    subQueries.put(alias, stm);
    return alias;
  }

  public Identifier addStatement(final Statement stm) {
    final Identifier alias = getNextAlias();
    // A correlated sub-query becomes a per-record LET, computed after the fetch: its alias has no value when the fetch
    // or an earlier filter is planned, so it must not count as early calculated (an index key, issue #12287)
    if (stm.refersToParent())
      alias.internalAlias = false;
    return addStatement(alias, stm);
  }

  /**
   * Marks the alias of a sub-query the planner computes in a per-record LET for a reason the collector cannot see: it reads a
   * variable of the statement's per-record LET (issue #13179). Like the alias of a {@code $parent} sub-query, it has no value
   * before the row is fetched, so it must not count as early calculated: an index lookup of {@code id IN (SELECT ... $a)} ran
   * with it before any row set it and found nothing, and an aggregate would be combined with it after the rows are gone
   * (issue #13378). The alias is a key of {@link #getSubQueries()}, so call this only once the map is no longer looked up.
   */
  public static void computedPerRecord(final Identifier alias) {
    alias.internalAlias = false;
  }

  public Map<Identifier, Statement> getSubQueries() {
    return subQueries;
  }
}
