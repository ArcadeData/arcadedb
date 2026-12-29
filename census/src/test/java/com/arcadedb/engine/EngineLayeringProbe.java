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
package com.arcadedb.engine;

import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.QueryEngineManager;

import java.util.function.Function;
import java.util.function.Supplier;

/** Probe of {@code PackageLayeringCensusTest}: a class literal, a method reference, a lambda, an anonymous class and an inlined constant. */
final class EngineLayeringProbe {
  byte inlinedConstant() {
    return EdgeSegment.RECORD_TYPE;
  }

  Object classLiteral() {
    return Edge.class;
  }

  Supplier<?> methodReference() {
    return QueryEngineManager::getInstance;
  }

  Function<Object, Boolean> lambda() {
    return value -> value instanceof Vertex;
  }

  Object anonymousClass() {
    return new Object() {
      MutableVertex field;
    };
  }
}
