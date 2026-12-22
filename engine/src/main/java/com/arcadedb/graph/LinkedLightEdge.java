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
package com.arcadedb.graph;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;

import java.util.function.UnaryOperator;

/**
 * A lightweight edge of a linked database (issue #15819), with its identity and its endpoints as seen from the source database. Read-only.
 */
public class LinkedLightEdge extends ImmutableLightEdge {
  private final DatabaseInternal source;

  LinkedLightEdge(final DatabaseInternal source, final DatabaseInternal target, final UnaryOperator<RID> linked, final Edge origin) {
    super(target, origin.getType(), new Identity(source, target, linked, (LightEdgeRID) origin.getIdentity()));
    this.source = source;
  }

  /** The database the record is seen from: its RIDs, and the ones it gives, are of that one. */
  @Override
  public Database getDatabase() {
    return source;
  }

  @Override
  public Vertex getOutVertex() {
    return (Vertex) source.lookupByRID(getOut(), true);
  }

  @Override
  public Vertex getInVertex() {
    return (Vertex) source.lookupByRID(getIn(), true);
  }

  @Override
  public Vertex getVertex(final Vertex.DIRECTION direction) {
    return direction == Vertex.DIRECTION.OUT ? getOutVertex() : getInVertex();
  }

  @Override
  public MutableEdge modify() {
    throw DatabaseLinks.readOnly("Modifying", rid);
  }

  @Override
  public void delete() {
    throw DatabaseLinks.readOnly("Deleting", rid);
  }

  /** Tells the edge from its twins as the linked database does, which holds the list it was read from. */
  private static final class Identity extends LightEdgeRID {
    private final DatabaseInternal source;
    private final DatabaseInternal target;
    private final LightEdgeRID     origin;

    private Identity(final DatabaseInternal source, final DatabaseInternal target, final UnaryOperator<RID> linked,
        final LightEdgeRID origin) {
      super(source, linked.apply(origin).getBucketId(), linked.apply(origin.getOutRID()), linked.apply(origin.getInRID()));
      this.source = source;
      this.target = target;
      this.origin = origin;
    }

    @Override
    void resolve() {
      DatabaseLinks.readAsCaller(source, target, () -> {
        numbered(origin.getOccurrence(), origin.getTwinCount());
        return null;
      });
    }
  }
}
