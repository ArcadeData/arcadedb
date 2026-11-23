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
package com.arcadedb.gremlin.io;

import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.DatabaseRID;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.gremlin.io.graphson.EmbeddedDocumentGraphSONModule;
import org.apache.tinkerpop.gremlin.structure.io.AbstractIoRegistry;
import org.apache.tinkerpop.gremlin.structure.io.binary.GraphBinaryIo;
import org.apache.tinkerpop.gremlin.structure.io.graphson.GraphSONIo;

import java.util.Map;

@SuppressWarnings("serial")
public class ArcadeIoRegistry extends AbstractIoRegistry {
  public static final  String           BUCKET_ID       = "bucketId";
  public static final  String           BUCKET_POSITION = "bucketPosition";
  private static final ArcadeIoRegistry INSTANCE        = new ArcadeIoRegistry();

  private final BasicDatabase database;

  public ArcadeIoRegistry() {
    this(null);
  }

  public ArcadeIoRegistry(final BasicDatabase database) {
    this.database = database;

    // REGISTER THE GraphBinary CUSTOM-TYPE SERIALIZER FOR RID SO THAT A TRAVERSAL RESULT CARRYING A RAW RID
    // (E.G. THE VALUE OF A LINK PROPERTY) CAN BE SERIALIZED BY THE GREMLIN SERVER (ISSUE #5309). THE LOOKUP IS
    // BY CONCRETE CLASS, SO REGISTER BOTH RID AND ITS DatabaseRID SUBCLASS.
    final RIDSerializer ridSerializer = new RIDSerializer();
    register(GraphBinaryIo.class, RID.class, ridSerializer);
    register(GraphBinaryIo.class, DatabaseRID.class, ridSerializer);

    // THE SAME FOR AN EMBEDDED DOCUMENT, THE OTHER ARCADEDB-SPECIFIC TYPE A PROPERTY VALUE CARRIES (ISSUE #13043). BY INTERFACE, SO
    // THE IMMUTABLE AND THE MUTABLE IMPLEMENTATIONS ARE BOTH COVERED, AND FOR BOTH WIRE FORMATS: GraphBinary AND GraphSON
    register(GraphBinaryIo.class, EmbeddedDocument.class, new EmbeddedDocumentSerializer());
    register(GraphSONIo.class, EmbeddedDocument.class, new EmbeddedDocumentGraphSONModule());
  }

  public BasicDatabase getDatabase() {
    return database;
  }

  public RID newRID(final Object obj) {
    return newRID(this.database, obj);
  }

  public static RID newRID(final BasicDatabase database, final Object obj) {
    if (obj == null)
      return null;
    if (obj instanceof RID)
      return (RID) obj;
    if (obj instanceof String)
      return RID.create(database, (String) obj);
    if (obj instanceof Map) {
      @SuppressWarnings("unchecked")
      final Map<String, Number> map2 = (Map<String, Number>) obj;
      return RID.create(database, map2.get(BUCKET_ID).intValue(), map2.get(BUCKET_POSITION).longValue());
    }
    throw new IllegalArgumentException("Unable to convert unknown (" + obj.getClass() + ") type to RID");
  }

  public static boolean isRID(final Object result) {
    if (!(result instanceof Map))
      return false;

    @SuppressWarnings("unchecked")
    final Map<String, Number> map = (Map<String, Number>) result;
    return map.containsKey(BUCKET_ID) && map.containsKey(BUCKET_POSITION);
  }

  public static ArcadeIoRegistry instance() {
    return INSTANCE;
  }
}
