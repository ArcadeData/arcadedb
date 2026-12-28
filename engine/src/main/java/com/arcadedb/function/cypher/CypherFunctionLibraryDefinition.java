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
package com.arcadedb.function.cypher;

import com.arcadedb.database.Database;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.FunctionMemberWithCreator;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Library of functions defined using Cypher query language.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CypherFunctionLibraryDefinition extends FunctionMemberWithCreator
    implements FunctionLibraryDefinition<CypherFunctionDefinition> {
  private final String                                   name;
  private final Database                                 database;
  private final Map<String, CypherFunctionDefinition> functions = new ConcurrentHashMap<>();

  public CypherFunctionLibraryDefinition(final Database database, final String name) {
    this.name = name;
    this.database = database;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public String getLanguage() {
    return "opencypher";
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("language", getLanguage());
    writeCreator(json);

    final JSONObject functionsJSON = new JSONObject();
    for (final CypherFunctionDefinition f : new TreeMap<>(functions).values()) {
      final JSONObject fJSON = new JSONObject();
      fJSON.put("code", f.getImplementation());
      fJSON.put("parameters", new JSONArray(f.getParameters()));
      f.writeCreator(fJSON);
      functionsJSON.put(f.getName(), fJSON);
    }
    json.put("functions", functionsJSON);
    return json;
  }

  @Override
  public Iterable<CypherFunctionDefinition> getFunctions() {
    return functions.values();
  }

  @Override
  public CypherFunctionDefinition getFunction(final String functionName) {
    final CypherFunctionDefinition f = functions.get(functionName);
    if (f == null)
      throw new UnknownFunctionException(functionName, "Function '" + functionName + "' not defined");
    return f;
  }

  @Override
  public boolean hasFunction(final String functionName) {
    return functions.containsKey(functionName);
  }

  @Override
  public FunctionLibraryDefinition<CypherFunctionDefinition> registerFunction(final CypherFunctionDefinition function) {
    if (functions.putIfAbsent(function.getName(), function) != null)
      throw new AlreadyExistsException(AlreadyExistsException.Kind.FUNCTION,
          "Function '" + function.getName() + "' already defined in library '" + name + "'");
    return this;
  }

  @Override
  public FunctionLibraryDefinition<CypherFunctionDefinition> unregisterFunction(final String functionName) {
    functions.remove(functionName);
    return this;
  }

  public Database getDatabase() {
    return database;
  }
}
