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
package com.arcadedb.query.sql.executor;

import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;

/**
 * The row of a {@code MOVE VERTEX} between {@link MoveVertexReplacementStep} and {@link MoveVertexStep} (#14552). Its element, the
 * record the {@code SET / REMOVE / MERGE / CONTENT} steps between the two write to, is the record the vertex becomes: a vertex of the
 * target type, not saved yet. {@link #source()} is the vertex that goes, which the move deletes once the replacement holds
 * everything the statement gave it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MovingVertexResult extends UpdatableResult {
  private final Vertex source;

  MovingVertexResult(final Vertex source, final MutableVertex replacement) {
    super(replacement);
    this.source = source;
  }

  /** The vertex that is moved: still stored, and untouched by the operations of the statement. */
  Vertex source() {
    return source;
  }

  /** The record the vertex becomes, in the type it is moved to. */
  MutableVertex replacement() {
    return (MutableVertex) element;
  }
}
