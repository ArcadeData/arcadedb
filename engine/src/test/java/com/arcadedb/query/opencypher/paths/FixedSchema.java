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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.Schema;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * A view of a database whose schema refuses to change, for the thread that uses it only (#15799): a statement that would create a type
 * is stopped before it does, because a rollback does not take a type back. Everything else goes to the database itself.
 */
final class FixedSchema {
  private FixedSchema() {
  }

  static DatabaseInternal of(final DatabaseInternal database) {
    final Schema schema = proxy(Schema.class, database.getSchema(), (method, args) -> {
      if (changesTheSchema(database.getSchema(), method, args))
        throw new NotComparableException(WriteSkip.CREATES_A_TYPE, "the statement changes the schema: " + method.getName());
      return null;
    });
    return proxy(DatabaseInternal.class, database, (method, args) -> method.getName().equals("getSchema") ? schema : null);
  }

  private static boolean changesTheSchema(final Schema schema, final Method method, final Object[] args) {
    final String name = method.getName();
    // How a write asks for the type of a record: it changes nothing when the type is there
    if (name.equals("getOrCreateVertexType") || name.equals("getOrCreateEdgeType"))
      return !schema.existsType((String) args[0]);
    return name.startsWith("create") || name.startsWith("getOrCreate") || name.startsWith("drop") || name.equals("bulkChange");
  }

  /** What answers a call in the place of the target, null for the target itself. */
  private interface Answer {
    Object to(Method method, Object[] args);
  }

  private static <T> T proxy(final Class<T> type, final T target, final Answer answer) {
    final InvocationHandler handler = (proxy, method, args) -> {
      final Object answered = answer.to(method, args);
      if (answered != null)
        return answered;
      try {
        return method.invoke(target, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    };
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, handler));
  }
}
