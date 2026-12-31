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
package com.arcadedb.gremlin;

import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.CollectionUtils;

import java.util.HashMap;
import java.util.Map;

/**
 * Base class for query implementation from Gremlin/Tinkerpop.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */

public abstract class ArcadeQuery {
  protected final ArcadeGraph         graph;
  protected       String              query;
  protected       Map<String, Object> parameters;

  protected ArcadeQuery(final ArcadeGraph graph, final String query) {
    this.graph = graph;
    this.query = query;
  }

  public abstract ResultSet execute();

  public Map<String, Object> getParameters() {
    return CollectionUtils.immutableMap(parameters);
  }

  public ArcadeQuery setParameters(final Map<String, Object> parameters) {
    if (this.parameters == null)
      this.parameters = new HashMap<>();
    this.parameters.putAll(parameters);
    return this;
  }

  public ArcadeQuery setParameters(final Object... parameters) {
    final Map<String, Object> named = namedParameters(parameters);

    if (this.parameters == null)
      this.parameters = new HashMap<>();

    this.parameters.putAll(named);
    return this;
  }

  /**
   * The named parameters of a positional {@code <key>, <value>, <key>, <value>...} list, which is how an HTTP request that sends its
   * {@code params} as a JSON array reaches a query language that binds its parameters by name. A name that is not a String is a
   * mistake of the caller, refused as one: it used to be cast, and a {@link ClassCastException} (or a null key, which the script
   * bindings refuse later) answered HTTP 500.
   */
  public static Map<String, Object> namedParameters(final Object... pairs) {
    if (pairs.length % 2 != 0)
      throw new IllegalArgumentException("Command parameters must be as pairs `<key>, <value>`");

    final Map<String, Object> named = new HashMap<>(pairs.length / 2);
    for (int i = 0; i < pairs.length; i += 2) {
      if (!(pairs[i] instanceof String name))
        throw new IllegalArgumentException("Command parameters must be as pairs `<key>, <value>` where the key is a String name: the key at position "
            + i + " is " + (pairs[i] == null ? "null" : "a " + pairs[i].getClass().getSimpleName()));
      named.put(name, pairs[i + 1]);
    }
    return named;
  }

  public ArcadeQuery setParameter(final String name, final Object value) {
    if (this.parameters == null)
      this.parameters = new HashMap<>();
    this.parameters.put(name, value);
    return this;
  }

  public String getQuery() {
    return query;
  }

}
