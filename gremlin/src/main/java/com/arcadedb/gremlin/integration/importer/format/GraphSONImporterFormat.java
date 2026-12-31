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
package com.arcadedb.gremlin.integration.importer.format;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.gremlin.ArcadeProperty;
import com.arcadedb.gremlin.io.graphson.ArcadeGraphSONValuesModule;
import com.arcadedb.integration.importer.AnalyzedEntity;
import com.arcadedb.integration.importer.AnalyzedSchema;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.integration.importer.ImporterTransactions;
import com.arcadedb.integration.importer.Parser;
import com.arcadedb.integration.importer.SourceSchema;
import com.arcadedb.integration.misc.ValueTypeHints;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CollectionUtils;
import org.apache.tinkerpop.gremlin.structure.io.IoCore;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Imports GraphSON files into ArcadeDB.
 * <p>
 * This importer handles both ArcadeDB-native GraphSON files (with RID-format IDs like #1:0)
 * and standard GraphSON files with custom IDs (like URIs or other string identifiers).
 * <p>
 * For non-RID IDs, the original ID is preserved in a property called {@code @id} to allow
 * querying vertices by their original identifiers.
 */
public class GraphSONImporterFormat extends AbstractTinkerPopImporterFormat {

  /**
   * Property name used to store the original vertex/edge ID when it's not an ArcadeDB RID.
   */
  public static final String ORIGINAL_ID_PROPERTY = "@id";

  @Override
  public void load(final SourceSchema sourceSchema, final AnalyzedEntity.EntityType entityType, final Parser parser, final DatabaseInternal database,
      final ImporterContext context, final ImporterSettings settings) throws ImportException {

    // THE SOURCE IS READ LINE BY LINE, NEVER AS A WHOLE, AND NO FURTHER THAN -parsingLimitEntries LINES WITH CONTENT: THE CAP
    // EVERY OTHER ROW FORMAT HONOURS, WHICH THIS ONE ACCEPTED AND IGNORED (ISSUE #14830)
    final long limit = settings.parsingLimitEntries;

    try (final InputStream is = parser.getInputStream();
        final BufferedReader reader = new BufferedReader(new InputStreamReader(is))) {

      final String firstLine = nextLine(reader);
      if (firstLine == null)
        return; // Empty file

      // Check if the file uses RID-format IDs by examining the first line
      final JSONObject firstVertex = new JSONObject(firstLine);
      final Object firstId = firstVertex.opt("id");
      final boolean usesNonRidIds = firstId != null && !isRidFormat(firstId);

      if (usesNonRidIds) {
        // Use custom import that handles non-RID IDs: each line becomes a vertex as it is read
        importWithIdMapping(firstLine, reader, limit, database, context);
        return;
      }

      // Standard TinkerPop import for RID-format IDs, or a first line with no id at all. Inside a caller-owned
      // transaction the reader must not commit it (issue #9783): see AbstractTinkerPopImporterFormat.
      // TinkerPop's GraphSONReader adds each edge bare and then sets its properties one by one, so on this path an edge type
      // with partitioned bucket selection or a MANDATORY property refuses the edge: unlike createEdges() below (issue #15443).
      // THE LINES ARE KEPT, BECAUSE AN EDGE LISTED IN AN outE ONLY IS COMPLETED ON THE LINE OF ITS TARGET, WHICH CAN BE ANY LINE
      final List<String> lines = new ArrayList<>();
      boolean cutShort = false;
      for (String line = firstLine; line != null; line = nextLine(reader)) {
        if (limit > 0 && lines.size() >= limit) {
          cutShort = true;
          break;
        }
        lines.add(line);
      }

      // THE LINES THAT WERE READ NAME VERTICES THAT WERE NOT: THE READER REFUSES AN EDGE WHOSE SOURCE IT NEVER SAW
      final long droppedEdges = cutShort ? dropEdgesOfMissingVertices(lines) : 0;

      // THE TYPES THE TARGET HAD BEFORE THE IMPORT, WHICH CREATES A TYPE FOR EVERY LABEL IT MEETS
      final Set<String> typesBefore = typeNames(database);
      plainMapsForMissingDocumentTypes(lines, database);
      completeIncomingEdges(lines);

      // The types the export writes (issue #10202), so a Byte, a BigDecimal or a date is read back as one. The reader sets the
      // values it decoded on the vertices and the edges itself, so the embedded documents are built as it sets them (issue #15684)
      readGraph(new LinesInputStream(lines), database, context,
          graph -> graph.io(IoCore.graphson()).reader().mapper(ArcadeGraphSONValuesModule.mapper(graph)).create(), "GraphSON",
          value -> embeddedDocuments(value, database, typesBefore));

      // REPORTED ONCE THE READER IS THROUGH, AS THE OTHER BRANCH REPORTS ITS DROPPED EDGES ONLY FOR A PASS THAT COMMITTED (#12047)
      context.skippedEdges.addAndGet(droppedEdges);

    } catch (final IOException e) {
      throw new ImportException("Error reading GraphSON file", e);
    }
  }

  /** The next line with content, or {@code null} at the end of the source. A blank line is no vertex and counts for nothing. */
  private static String nextLine(final BufferedReader reader) throws IOException {
    String line;
    while ((line = reader.readLine()) != null)
      if (!line.isBlank())
        return line;
    return null;
  }

  /**
   * Removes from the lines of a source that was cut short by {@code -parsingLimitEntries} every edge with an end on a vertex
   * that was not read, and returns how many edges that is (issue #14830).
   * <p>
   * TinkerPop's GraphSON reader creates an edge from the {@code inE} entry of its target and looks its source up among the
   * vertices it read: an entry naming a source past the limit made it fail the whole import ("Could not find outV"). An
   * {@code outE} entry to a target past the limit creates nothing, it is only counted, so the report says how many edges the
   * cut left out, as the branch for a source with its own ids reports them. Only the lines that lose an entry are rewritten.
   */
  static long dropEdgesOfMissingVertices(final List<String> lines) {
    final Set<String> vertices = new HashSet<>();
    for (final String line : lines)
      vertices.add(String.valueOf(new JSONObject(line).opt("id")));

    long dropped = 0;
    for (int n = 0; n < lines.size(); n++) {
      // THE KEYS ARE LOOKED UP IN THE PARSED LINE, NOT IN ITS TEXT: JSON CAN SPELL A NAME WITH A UNICODE ESCAPE, AND AN inE
      // ENTRY THAT IS MISSED HERE FAILS THE WHOLE IMPORT
      final JSONObject vertex = new JSONObject(lines.get(n));

      // AN OUTGOING EDGE TO A VERTEX THAT WAS NOT READ: ITS inE ENTRY WAS NOT READ EITHER, SO IT IS COUNTED HERE ONLY
      final JSONObject outEdges = vertex.getJSONObject("outE", null);
      if (outEdges != null)
        for (final String label : outEdges.keySet()) {
          final JSONArray entries = outEdges.getJSONArray(label, null);
          if (entries != null)
            for (int i = 0; i < entries.length(); i++) {
              final Object target = entries.getJSONObject(i).opt("inV");
              if (target != null && !vertices.contains(String.valueOf(target)))
                ++dropped;
            }
        }

      final JSONObject inEdges = vertex.getJSONObject("inE", null);
      if (inEdges == null)
        continue;

      boolean changed = false;
      // A COPY OF THE LABELS: ONE LEFT WITH NO ENTRY IS REMOVED WHILE THEY ARE WALKED
      for (final String label : new ArrayList<>(inEdges.keySet())) {
        final JSONArray entries = inEdges.getJSONArray(label, null);
        if (entries == null)
          continue;
        for (int i = entries.length() - 1; i >= 0; i--) {
          final Object source = entries.getJSONObject(i).opt("outV");
          if (source != null && !vertices.contains(String.valueOf(source))) {
            entries.remove(i);
            changed = true;
            ++dropped;
          }
        }
        if (entries.isEmpty())
          inEdges.remove(label);
      }
      if (changed) {
        if (inEdges.isEmpty())
          vertex.remove("inE");
        lines.set(n, vertex.toString());
      }
    }
    return dropped;
  }

  /**
   * The lines of the source as the stream TinkerPop's reader takes, one line encoded at a time (issue #14830).
   * <p>
   * The lines used to be joined into one string and that string encoded into one array, two more copies of the whole source
   * next to the list itself. Each line is released as soon as it has been handed over, so what the reader builds from a line
   * replaces it instead of adding to it.
   */
  private static final class LinesInputStream extends InputStream {
    private final List<String> lines;
    private       int          next     = 0;
    private       byte[]       current  = null;
    private       int          position = 0;

    private LinesInputStream(final List<String> lines) {
      this.lines = lines;
    }

    private boolean fill() {
      while (current == null || position >= current.length) {
        if (next >= lines.size())
          return false;
        current = (lines.set(next++, null) + "\n").getBytes(StandardCharsets.UTF_8);
        position = 0;
      }
      return true;
    }

    @Override
    public int read() {
      return fill() ? current[position++] & 0xFF : -1;
    }

    @Override
    public int read(final byte[] buffer, final int offset, final int length) {
      if (length == 0)
        return 0;
      if (!fill())
        return -1;
      final int copied = Math.min(length, current.length - position);
      System.arraycopy(current, position, buffer, offset, copied);
      position += copied;
      return copied;
    }
  }

  /**
   * Adds to the {@code inE} of its target vertex every edge that a line lists in an {@code outE} only (issue #12255).
   * <p>
   * TinkerPop's GraphSON reader creates each edge from the {@code inE} entry of its target, the side it reads once the source
   * is known, and ignores {@code outE}. An adjacency list that names every edge on both sides loses nothing that way, but an
   * edge of a UNIDIRECTIONAL type has no incoming side: the export writes it in the {@code outE} of its source only, so every
   * one of them was dropped by the round trip, silently. Any other producer that leaves an edge out of {@code inE} lost it
   * too. The missing entry is built from the {@code outE} one (its id, the source as {@code outV}, its properties), so the
   * reader creates the edge as it creates every other. The lines that need no entry are left untouched.
   */
  static void completeIncomingEdges(final List<String> lines) {
    // PASS 1: THE IDS OF THE EDGES SOME inE LISTS, AND THE LINE OF EACH VERTEX. EACH LINE IS PARSED AND DROPPED, NO TREE IS KEPT
    final Set<String> incoming = new HashSet<>();
    final Map<String, Integer> lineOfVertex = new HashMap<>();
    for (int n = 0; n < lines.size(); n++) {
      final JSONObject vertex = new JSONObject(lines.get(n));
      lineOfVertex.put(String.valueOf(vertex.opt("id")), n);
      final JSONObject inEdges = vertex.getJSONObject("inE", null);
      if (inEdges != null)
        for (final String label : inEdges.keySet()) {
          final JSONArray entries = inEdges.getJSONArray(label, null);
          if (entries != null)
            for (int i = 0; i < entries.length(); i++)
              incoming.add(String.valueOf(entries.getJSONObject(i).opt("id")));
        }
    }

    // PASS 2: TARGET VERTEX ID -> LABEL -> THE inE ENTRIES IT IS MISSING. ONLY THE MISSING ENTRIES ARE KEPT
    final Map<String, Map<String, JSONArray>> missing = new HashMap<>();
    for (final String line : lines) {
      if (!line.contains("\"outE\""))
        continue;
      final JSONObject vertex = new JSONObject(line);
      final JSONObject outEdges = vertex.getJSONObject("outE", null);
      if (outEdges == null)
        continue;
      for (final String label : outEdges.keySet()) {
        final JSONArray entries = outEdges.getJSONArray(label, null);
        if (entries == null)
          continue;
        for (int i = 0; i < entries.length(); i++) {
          final JSONObject entry = entries.getJSONObject(i);
          final Object edgeId = entry.opt("id");
          final Object target = entry.opt("inV");
          if (edgeId == null || target == null || incoming.contains(String.valueOf(edgeId)))
            continue;
          final JSONObject incomingEntry = new JSONObject().put("id", edgeId).put("outV", vertex.get("id"));
          final JSONObject properties = entry.getJSONObject("properties", null);
          if (properties != null)
            incomingEntry.put("properties", properties);
          missing.computeIfAbsent(String.valueOf(target), k -> new HashMap<>()).computeIfAbsent(label, k -> new JSONArray())
              .put(incomingEntry);
        }
      }
    }
    if (missing.isEmpty())
      return;

    // PASS 3: RE-PARSE ONLY THE LINES OF THE VERTICES THAT ARE THE TARGET OF A MISSING ENTRY
    for (final Map.Entry<String, Map<String, JSONArray>> target : missing.entrySet()) {
      final Integer i = lineOfVertex.get(target.getKey());
      if (i == null)
        continue;
      final JSONObject vertex = new JSONObject(lines.get(i));
      final Map<String, JSONArray> toAdd = target.getValue();
      JSONObject inEdges = vertex.getJSONObject("inE", null);
      if (inEdges == null) {
        inEdges = new JSONObject();
        vertex.put("inE", inEdges);
      }
      for (final Map.Entry<String, JSONArray> byLabel : toAdd.entrySet()) {
        JSONArray entries = inEdges.getJSONArray(byLabel.getKey(), null);
        if (entries == null) {
          entries = new JSONArray();
          inEdges.put(byLabel.getKey(), entries);
        }
        for (int j = 0; j < byLabel.getValue().length(); j++)
          entries.put(byLabel.getValue().getJSONObject(j));
      }
      lines.set(i, vertex.toString());
    }
  }

  /**
   * Drops the {@code @type} and {@code @cat} entries of every embedded document whose type the target database does not have,
   * so it is imported as a plain map, as the GraphML import does (issue #14894).
   * <p>
   * The export writes an embedded document as the map {@code toMap(true)} answers (issue #13043), {@code @type} included, but
   * GraphSON carries no schema. Set on a vertex or an edge, a map with an {@code @type} entry is turned into an embedded document
   * of that type, so a type the target lacks failed the whole import with "Type with name '...' was not found". A map in a list, or
   * the value of a plain map, is stored as it is instead, so the element of a {@code LIST OF} / {@code MAP OF} document type came
   * back with the two entries as ordinary keys (issue #15580): there only a map that carries both, as the export writes them, is
   * taken for a document, and a map the user stored with an {@code @type} key only keeps it (see {@link #plainValue}). A type the
   * target has is left alone here: the map becomes an embedded document of it when its value is set, by the engine at a property
   * value and by {@link #embeddedDocuments} anywhere else (issue #15684). Only the lines that change are written back.
   */
  static void plainMapsForMissingDocumentTypes(final List<String> lines, final DatabaseInternal database) {
    final Predicate<String> typeExists = database.getSchema()::existsType;
    for (int n = 0; n < lines.size(); n++) {
      final String line = lines.get(n);
      if (!mayHoldEmbeddedDocument(line))
        continue;
      final JSONObject element = new JSONObject(line);
      if (plainMapsForMissingDocumentTypes(element, typeExists))
        lines.set(n, element.toString());
    }
  }

  /** {@link #plainMapsForMissingDocumentTypes(List, DatabaseInternal)} for one parsed line. Returns whether it changed. */
  private static boolean plainMapsForMissingDocumentTypes(final JSONObject element, final Predicate<String> typeExists) {
    boolean changed = plainPropertyValues(element.getJSONObject("properties", null), true, typeExists);
    for (final String direction : new String[] { "outE", "inE" }) {
      final JSONObject edges = element.getJSONObject(direction, null);
      if (edges != null)
        for (final String label : edges.keySet()) {
          final JSONArray entries = edges.getJSONArray(label, null);
          if (entries != null)
            for (int i = 0; i < entries.length(); i++)
              if (entries.get(i) instanceof JSONObject edge)
                changed |= plainPropertyValues(edge.getJSONObject("properties", null), false, typeExists);
        }
    }
    return changed;
  }

  /**
   * Whether the text of {@code line} can hold a map with an {@code @type} entry. A typed map writes its {@code "@type"} key as a
   * list item, followed by a comma; an untyped file has no {@code "@value"} wrappers at all.
   */
  private static boolean mayHoldEmbeddedDocument(final String line) {
    return hasTypeKeyAsListItem(line) || (!line.contains("\"@value\"") && line.contains("\"@type\""));
  }

  /** The names and the aliases of the types the database has now. */
  private static Set<String> typeNames(final DatabaseInternal database) {
    final Set<String> names = new HashSet<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      names.add(type.getName());
      names.addAll(type.getAliases());
    }
    return names;
  }

  /**
   * Whether {@code line} holds the text {@code "@type"} followed by a comma, whitespace allowed in between: the key of a typed
   * {@code g:Map}, whose {@code @value} is the flat list of its keys and values. The {@code "@type"} key of a typed value wrapper
   * is followed by a colon instead, so the lines with no typed map are skipped without being parsed, whoever wrote the file.
   */
  static boolean hasTypeKeyAsListItem(final String line) {
    final int length = line.length();
    for (int i = line.indexOf("\"@type\""); i > -1; i = line.indexOf("\"@type\"", i + 1)) {
      int next = i + 7;
      while (next < length && Character.isWhitespace(line.charAt(next)))
        ++next;
      if (next < length && line.charAt(next) == ',')
        return true;
    }
    return false;
  }

  /** A vertex property is a list of {@code {id, value}} entries, an edge property is the value itself. */
  private static boolean plainPropertyValues(final JSONObject properties, final boolean vertex, final Predicate<String> typeExists) {
    if (properties == null)
      return false;
    boolean changed = false;
    for (final String name : properties.keySet()) {
      final Object value = properties.get(name);
      if (vertex && value instanceof JSONArray entries) {
        for (int i = 0; i < entries.length(); i++)
          if (entries.get(i) instanceof JSONObject entry)
            changed |= plainDocument(entry.has("value") ? entry.get("value") : entry, typeExists);
      } else
        changed |= plainDocument(value, typeExists);
    }
    return changed;
  }

  /** {@code value} sits where the engine turns a map with an {@code @type} entry into a document: a property value. */
  private static boolean plainDocument(final Object value, final Predicate<String> typeExists) {
    return plainValue(value, true, typeExists);
  }

  /**
   * Drops the {@code @type} and {@code @cat} entries of the embedded documents of a missing type found in {@code value}, at any
   * depth: a map (a typed {@code g:Map} or, in an untyped file, a JSON object), the elements of a list or a set (a typed
   * {@code g:List} / {@code g:Set} or an untyped JSON array) and the values of a map.
   * <p>
   * {@code asDocument} says whether {@code value} sits where the engine turns a map with an {@code @type} entry into a document: a
   * property value, or a value of such a map. There an {@code @type} entry is enough. Anywhere else (an element of a list or a set,
   * a value of a plain map) the engine stores a map as it is, keys included, so a map the user stored with an {@code @type} key
   * comes back with it: only a map with an {@code @type} entry AND the {@code "@cat": "d"} that {@code toMap(true)} writes next to
   * it is taken for an exported embedded document (issue #15580).
   */
  private static boolean plainValue(final Object value, final boolean asDocument, final Predicate<String> typeExists) {
    if (value instanceof JSONArray elements)
      // UNTYPED: THE ARRAY IS THE LIST
      return plainElements(elements, typeExists);

    if (!(value instanceof JSONObject json))
      return false;

    if (!json.has("@value")) {
      // UNTYPED: THE OBJECT IS THE MAP
      final String typeName = documentTypeName(json.opt("@type"), json.opt("@cat"), asDocument);
      boolean changed = false;
      if (typeName != null && !typeExists.test(typeName)) {
        json.remove("@type");
        json.remove("@cat");
        changed = true;
      }
      final boolean valuesAsDocument = asDocument && typeName != null;
      for (final String key : json.keySet())
        changed |= plainValue(json.get(key), valuesAsDocument, typeExists);
      return changed;
    }

    final Object wrapper = json.opt("@type");
    final Object wrapped = json.opt("@value");
    if (("g:List".equals(wrapper) || "g:Set".equals(wrapper)) && wrapped instanceof JSONArray elements)
      return plainElements(elements, typeExists);

    // TYPED: A g:Map, WHOSE "@value" IS THE FLAT LIST OF ITS KEYS AND VALUES. ANY OTHER TYPED VALUE HOLDS NO MAP
    if (!"g:Map".equals(wrapper) || !(wrapped instanceof JSONArray pairs))
      return false;
    Object type = null;
    Object category = null;
    for (int i = 0; i + 1 < pairs.length(); i += 2)
      if ("@type".equals(pairs.get(i)))
        type = pairs.get(i + 1);
      else if ("@cat".equals(pairs.get(i)))
        category = pairs.get(i + 1);
    final String typeName = documentTypeName(type, category, asDocument);

    boolean changed = false;
    if (typeName != null && !typeExists.test(typeName))
      for (int i = (pairs.length() & ~1) - 2; i >= 0; i -= 2)
        if ("@type".equals(pairs.get(i)) || "@cat".equals(pairs.get(i))) {
          pairs.remove(i + 1);
          pairs.remove(i);
          changed = true;
        }
    final boolean valuesAsDocument = asDocument && typeName != null;
    for (int i = 1; i < pairs.length(); i += 2)
      changed |= plainValue(pairs.get(i), valuesAsDocument, typeExists);
    return changed;
  }

  /** The elements of a list or a set: the engine stores a map there as it is. */
  private static boolean plainElements(final JSONArray elements, final Predicate<String> typeExists) {
    boolean changed = false;
    for (int i = 0; i < elements.length(); i++)
      changed |= plainValue(elements.get(i), false, typeExists);
    return changed;
  }

  /**
   * The embedded document type a map names with its {@code @type} and {@code @cat} entries, or null when the map is not taken for
   * an embedded document: see {@link #plainValue}.
   */
  private static String documentTypeName(final Object type, final Object category, final boolean asDocument) {
    if (!(type instanceof String name))
      return null;
    return asDocument || "d".equals(category) ? name : null;
  }

  /**
   * {@code value}, a property value as the import decoded it, with every map the export wrote an embedded document as turned back
   * into an embedded document of its type, at any depth: the elements of a list or a set, the values of a map, the properties of
   * such a document (issue #15684).
   * <p>
   * The engine turns a map with an {@code @type} entry into a document only where it is a property value, and the elements of a
   * list or the values of a map only for a property declared {@code LIST OF} / {@code MAP OF} a document type. GraphSON carries no
   * schema, so in a target that has the document type and does not declare the property those elements stayed maps, with the
   * {@code @type} and {@code @cat} of the export as ordinary keys, where the GraphML import gives documents. A map is taken for an
   * exported document as {@link #plainValue} takes it anywhere but at a property value: it carries a string {@code @type} AND the
   * {@code "@cat": "d"} that {@code toMap(true)} writes next to it, so a map the user stored with an {@code @type} key keeps it and
   * stays a map. The type must be one the target had before the import (a missing one was already made a plain map, and a label of
   * the file is no document type) and one an embedded document can be of: a map naming a vertex or an edge type, which no export
   * writes, is left as it is rather than failing the import, and so is a map the engine refuses to load as a document of the type
   * (a property holding a map whose {@code @type} names no document type of the target, for one). A map with only an
   * {@code @type} at a property value is still the engine's to convert.
   * <p>
   * The document is loaded as the JSONL import loads an exported record, so a property whose name starts with {@code @} comes back
   * with it.
   *
   * @return {@code value} itself when it holds no such map, otherwise a copy of the lists and maps that hold one
   */
  // The reference comparisons below are the point, not an oversight: a value that holds no such map comes back as itself, and
  // equals() would walk every nested list and map to answer what the identity already says.
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  static Object embeddedDocuments(final Object value, final DatabaseInternal database, final Set<String> typesBefore) {
    if (value instanceof Map<?, ?> map) {
      Map<Object, Object> converted = null;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object element = entry.getValue();
        final Object document = embeddedDocuments(element, database, typesBefore);
        if (document != element) {
          if (converted == null)
            converted = new LinkedHashMap<>(map);
          converted.put(entry.getKey(), document);
        }
      }
      final Map<?, ?> result = converted != null ? converted : map;

      if (!(CollectionUtils.getOrNullIfKeyRefused(map, "@type") instanceof String typeName) || !"d".equals(map.get("@cat"))
          || !typesBefore.contains(typeName) || database.getSchema().getType(typeName).getClass() != LocalDocumentType.class)
        return result;

      final Map<String, Object> properties = new LinkedHashMap<>();
      for (final Map.Entry<?, ?> entry : result.entrySet()) {
        if (!(entry.getKey() instanceof String name))
          // NO DOCUMENT HAS SUCH A PROPERTY: NOT A MAP OF THE EXPORT
          return result;
        if (!"@type".equals(name) && !"@cat".equals(name))
          properties.put(name, entry.getValue());
      }
      try {
        final MutableDocument document = database.newEmbeddedDocument(null, typeName);
        ValueTypeHints.loadExportedProperties(document, properties);
        return document;
      } catch (final RuntimeException e) {
        // THE ENGINE REFUSES ONE OF THE PROPERTIES, WHICH IT CONVERTS AS IT SETS THEM: A MAP WITH AN "@type" THAT NAMES NO DOCUMENT
        // TYPE OF THE TARGET, A VALUE THE DECLARATION OF THE TYPE CANNOT TAKE. NO EXPORT WRITES SUCH A DOCUMENT, SO THE MAP STAYS THE
        // MAP IT WAS STORED AS BEFORE THE DOCUMENTS WERE BUILT HERE, AND THE IMPORT GOES ON AS IT DID
        return result;
      }
    }

    if (value instanceof Collection<?> collection) {
      List<Object> converted = null;
      int i = 0;
      for (final Object element : collection) {
        final Object document = embeddedDocuments(element, database, typesBefore);
        if (document != element) {
          if (converted == null)
            converted = new ArrayList<>(collection);
          converted.set(i, document);
        }
        ++i;
      }
      return converted != null ? converted : value;
    }
    return value;
  }

  /**
   * Custom import method that handles GraphSON files with non-RID vertex IDs.
   * <p>
   * This method:
   * 1. Reads vertices and stores original IDs as properties
   * 2. Builds a mapping from original IDs to new ArcadeDB RIDs
   * 3. Creates edges using the ID mapping
   * <p>
   * The source is read one line at a time, {@code firstLine} first and the rest from {@code reader}: only the id mapping and
   * the edges waiting for their second pass are kept, never the lines (issue #14830).
   */
  private void importWithIdMapping(final String firstLine, final BufferedReader reader, final long limit,
      final DatabaseInternal database, final ImporterContext context) {
    final Map<Object, RID> idMapping = new HashMap<>();
    final List<EdgeData> pendingEdges = new ArrayList<>();
    // The types the target had before the import, which creates a type for every label it meets: an embedded document of a type
    // the target lacks is a plain map on every line, not only on those read before a vertex type took the same name
    final Set<String> typesBefore = typeNames(database);

    // WHETHER THE TRANSACTIONS BELOW ARE THIS IMPORT'S TO BEGIN, COMMIT AND ROLL BACK - SEE
    // ImporterContext#importOwnsTransaction. ASKED ONCE, BEFORE THE FIRST begin(), BECAUSE AFTER THAT A TRANSACTION
    // IS ALWAYS ACTIVE AND THE ANSWER WOULD ALWAYS BE "THE CALLER'S".
    final boolean ownsTransaction = context.importOwnsTransaction(database);

    // First pass: create vertices and collect edge data
    inTransaction(database, ownsTransaction, context,
        () -> createVertices(firstLine, reader, limit, database, idMapping, pendingEdges, context, typesBefore));

    // Second pass: create edges using the ID mapping
    if (!pendingEdges.isEmpty())
      inTransaction(database, ownsTransaction, context,
          () -> createEdges(pendingEdges, database, idMapping, context, typesBefore));
  }

  /**
   * Runs one pass of the import in the transaction it belongs in, and leaves nothing of its own behind when it
   * throws.
   * <p>
   * The two passes used to be a bare {@code database.begin()} ... {@code database.commit()} pair with no
   * {@code try}/{@code finally} and no ownership guard, and several ordinary conditions throw from inside them: a
   * label naming an existing non-vertex/non-edge type, a malformed line, any failure out of {@code save()}. The
   * transaction then stayed pushed on the caller's {@code DatabaseContext} stack - {@code LocalDatabase#begin()}
   * PUSHES an independent level rather than joining the caller's - so the caller's own next {@code commit()} popped
   * and committed the TOP one, the importer's. The failed import's partial work became durable while the caller's
   * own records were eventually rolled back: the two halves swapped (issue #7771).
   * <p>
   * Nothing is begun or committed when the caller already owns a live transaction. That is the other half of the
   * same answer: a nested {@code commit()} is independently durable, so even a SUCCESSFUL import would have
   * published itself on its own schedule, whatever the caller's transaction later decided. Writing into the
   * caller's transaction instead makes the import part of their unit of work, which is what
   * {@code Importer(Database, String)} promises.
   * <p>
   * {@code database.transaction(block, true)} is deliberately not reused for this: its generic {@code catch} rolls
   * back whatever is active even when it JOINED the caller's transaction rather than creating one, which is the very
   * thing this must not do (the #7860 / #7328 mechanism).
   */
  private static void inTransaction(final DatabaseInternal database, final boolean ownsTransaction, final ImporterContext context,
      final Runnable pass) {
    if (!ownsTransaction) {
      pass.run();
      return;
    }

    // THE PASS COUNTS EVERY RECORD AS IT SAVES IT, BUT THE PASS IS ONE ALL-OR-NOTHING TRANSACTION: WHEN IT DOES NOT
    // COMMIT, WHAT THE REPORT CALLS "CREATED" MUST GO BACK TO WHAT IT WAS BEFORE THE PASS, OR A FAILED IMPORT REPORTS
    // EVERY RECORD IT READ AS CREATED (#8160). A FAILED commit() DISCARDS THE PASS TOO, SO IT RESTORES AS WELL. THE EDGES
    // THE PASS DROPPED FOR A MISSING ENDPOINT ARE THE SAME KIND OF COUNT, REPORTED ONLY FOR THE PASSES THAT COMMITTED (#12047)
    final long verticesBefore = context.createdVertices.get();
    final long edgesBefore = context.createdEdges.get();
    final long skippedEdgesBefore = context.skippedEdges.get();
    final long parsedBefore = context.parsed.get();
    boolean committed = false;

    // The level this pass pushed, resolved only through ImporterTransactions, the protocol every importer row loop shares
    // (issue #11388): a commit that popped it leaves the rollback below nothing to reach past (issue #7328), and a commit
    // refused before it starts - a rollback-only transaction, a terminated statement, a server that stopped accepting
    // writes - leaves it active and still the pass's, so the rollback discards it instead of stranding it on the
    // caller's thread (issues #11046, #11271).
    final boolean[] txOpen = { false };
    final TransactionContext[] ownTx = { null };
    ImporterTransactions.beginOwnTransaction(database, txOpen, ownTx);
    try {
      pass.run();
      ImporterTransactions.commitOwnTransaction(database, txOpen, ownTx[0]);
      committed = true;
    } finally {
      ImporterTransactions.rollbackOwnTransaction(database, txOpen, ownTx);
      if (!committed) {
        context.createdVertices.set(verticesBefore);
        context.createdEdges.set(edgesBefore);
        context.skippedEdges.set(skippedEdgesBefore);
        context.parsed.set(parsedBefore);
      }
    }
  }

  /**
   * The vertex pass: one vertex per line, with its outgoing edges collected into {@code pendingEdges}. It stops at the end of
   * the source or once {@code limit} lines have been read, when there is a limit.
   */
  private void createVertices(final String firstLine, final BufferedReader reader, final long limit,
      final DatabaseInternal database, final Map<Object, RID> idMapping, final List<EdgeData> pendingEdges,
      final ImporterContext context, final Set<String> typesBefore) {
    long read = 0;
    for (String line = firstLine; line != null; line = readNextLine(reader)) {
      final JSONObject vertexJson = new JSONObject(line);
      if (mayHoldEmbeddedDocument(line))
        plainMapsForMissingDocumentTypes(vertexJson, typesBefore::contains);
      final Object originalId = vertexJson.get("id");
      final String label = vertexJson.getString("label", "vertex");

      // Ensure vertex type exists
      if (!database.getSchema().existsType(label)) {
        database.getSchema().createVertexType(label);
      } else if (!(database.getSchema().getType(label) instanceof VertexType)) {
        throw new ImportException("Type '" + label + "' is not a vertex type");
      }

      // Create vertex
      final MutableVertex vertex = database.newVertex(label);

      // Store original ID as property
      vertex.set(ORIGINAL_ID_PROPERTY, String.valueOf(originalId));

      // Copy properties
      final JSONObject properties = vertexJson.getJSONObject("properties", null);
      if (properties != null) {
        for (final String propName : properties.keySet()) {
          final Object propValue = extractPropertyValue(properties, propName);
          if (propValue != null) {
            vertex.set(propName, embeddedDocuments(propValue, database, typesBefore));
          }
        }
      }

      vertex.save();
      context.createdVertices.incrementAndGet();
      // Incremented here, after save() succeeds, not at the top of the loop: matching createEdges()'s own
      // placement right after edge.save() so a line that fails before this point (malformed JSON, a label naming
      // a non-vertex type) doesn't count as parsed when nothing was actually created from it (issue #8116 review).
      context.parsed.incrementAndGet();
      final RID newRid = vertex.getIdentity();
      idMapping.put(originalId, newRid);

      // Collect outgoing edges
      final JSONObject outEdges = vertexJson.getJSONObject("outE", null);
      if (outEdges != null) {
        for (final String edgeLabel : outEdges.keySet()) {
          final JSONArray edgeArray = outEdges.getJSONArray(edgeLabel, null);
          if (edgeArray != null) {
            for (int i = 0; i < edgeArray.length(); i++) {
              final JSONObject edgeJson = edgeArray.getJSONObject(i);
              final Object edgeId = edgeJson.opt("id");
              final Object inV = edgeJson.get("inV");
              final JSONObject edgeProps = edgeJson.getJSONObject("properties", null);

              pendingEdges.add(new EdgeData(originalId, inV, edgeLabel, edgeId, edgeProps));
            }
          }
        }
      }

      // SAME CAP AND SAME '>=' AS THE OTHER ROW FORMATS (ISSUE #7482): EXACTLY -parsingLimitEntries LINES, NOT ONE MORE, AND THE
      // SOURCE IS NOT READ PAST THE LINE THAT REACHES IT. COUNTED HERE AND NOT ON context.parsed, WHICH IS IMPORT-WIDE AND CAN
      // ALREADY CARRY WHAT ANOTHER SOURCE OF THE SAME IMPORT PARSED
      if (limit > 0 && ++read >= limit)
        break;
    }
  }

  /** {@link #nextLine} for the vertex pass, which runs as a {@code Runnable} inside its transaction. */
  private static String readNextLine(final BufferedReader reader) {
    try {
      return nextLine(reader);
    } catch (final IOException e) {
      throw new ImportException("Error reading GraphSON file", e);
    }
  }

  /** The edge pass: the edges collected by {@link #createVertices}, resolved through the original-id mapping. */
  private void createEdges(final List<EdgeData> pendingEdges, final DatabaseInternal database,
      final Map<Object, RID> idMapping, final ImporterContext context, final Set<String> typesBefore) {
    for (final EdgeData edgeData : pendingEdges) {
      final RID outRid = idMapping.get(edgeData.outV);
      final RID inRid = idMapping.get(edgeData.inV);

      // A DROPPED EDGE IS COUNTED IN THE REPORT, AS THE CSV, NEO4J AND ORIENTDB ROUTES COUNT IT, NOT ONLY LOGGED (ISSUE #12047)
      if (outRid == null) {
        LogManager.instance().log(this, Level.WARNING,
            "Skipping edge: source vertex with ID '%s' not found", edgeData.outV);
        context.skippedEdges.incrementAndGet();
        continue;
      }

      if (inRid == null) {
        LogManager.instance().log(this, Level.WARNING,
            "Skipping edge: target vertex with ID '%s' not found", edgeData.inV);
        context.skippedEdges.incrementAndGet();
        continue;
      }

      // Ensure edge type exists
      if (!database.getSchema().existsType(edgeData.label)) {
        database.getSchema().createEdgeType(edgeData.label);
      } else if (!(database.getSchema().getType(edgeData.label) instanceof EdgeType)) {
        throw new ImportException("Type '" + edgeData.label + "' is not an edge type");
      }

      // The edge is created with its properties in one save (issue #15443): created bare and then updated, it was refused on a
      // partitioned edge type (the update changes the key of a stored record) and on a MANDATORY property (the create has none)
      final Map<String, Object> edgeProperties = new LinkedHashMap<>();

      // Store original edge ID if present
      if (edgeData.edgeId != null)
        edgeProperties.put(ORIGINAL_ID_PROPERTY, String.valueOf(edgeData.edgeId));

      // Copy edge properties
      if (edgeData.properties != null) {
        for (final String propName : edgeData.properties.keySet()) {
          final Object propValue = extractPropertyValue(edgeData.properties, propName);
          if (propValue != null)
            edgeProperties.put(propName, embeddedDocuments(propValue, database, typesBefore));
        }
      }

      final Vertex outVertex = outRid.asVertex();
      outVertex.newEdge(edgeData.label, inRid.asVertex(), edgeProperties);
      context.createdEdges.incrementAndGet();
      // createVertices() above already counts context.parsed once per vertex actually created, so this pass adds
      // one per edge actually created, matching the TinkerPop-reader route's context.parsed = createdVertices +
      // createdEdges - without this, parsedRecords on this route counted vertices only, understating the report
      // for a source whose lines embed outgoing edges (issue #8116 review).
      context.parsed.incrementAndGet();
    }
  }

  /**
   * Extracts a property value from a GraphSON properties object.
   * Handles both simple values and GraphSON-typed values.
   */
  private Object extractPropertyValue(final JSONObject properties, final String propName) {
    final Object propObj = properties.get(propName);
    // ONE FOR ALL THE VALUES OF THE PROPERTY, WHICH ARE STORED TOGETHER
    final long[] bulkBudget = { ArcadeProperty.MAX_BULK_ELEMENTS };

    if (propObj instanceof JSONArray propArray) {
      // GraphSON format: vertex properties are arrays of {id, value} objects. A list/set cardinality property
      // carries more than one entry and every one of them belongs to the vertex: keeping only element [0] silently
      // discarded the rest (issue #6751).
      final int length = propArray.length();
      if (length == 0)
        return null;

      final List<Object> values = new ArrayList<>(length);
      for (int i = 0; i < length; i++) {
        final Object entry = propArray.get(i);

        final Object value;
        if (entry instanceof JSONObject entryJson) {
          final Object wrapped = entryJson.get("value", null);
          if (wrapped != null)
            value = extractTypedValue(wrapped, bulkBudget);
          else if (entryJson.has("@type") && entryJson.has("@value"))
            // A PRODUCER THAT LISTS THE TYPED VALUES DIRECTLY, WITHOUT THE {id, value} WRAPPER
            value = extractTypedValue(entryJson, bulkBudget);
          else
            continue;
        } else
          value = extractTypedValue(entry, bulkBudget);

        if (value != null)
          values.add(value);
      }

      if (values.isEmpty())
        return null;

      // A single entry is a single-cardinality property: keep it scalar so the property type is not widened to a list.
      return values.size() == 1 ? values.getFirst() : values;
    } else if (propObj instanceof JSONObject propJson) {
      // Check for typed value format
      if (propJson.has("@type") && propJson.has("@value")) {
        return extractTypedValue(propObj, bulkBudget);
      } else if (propJson.has("value")) {
        return extractTypedValue(propJson.get("value"), bulkBudget);
      }
      return propObj.toString();
    } else {
      return extractTypedValue(propObj, bulkBudget);
    }
  }

  /**
   * Extracts a value from GraphSON typed format.
   * Handles formats like {"@type": "g:Int32", "@value": 42}
   */
  private Object extractTypedValue(final Object value, final long[] bulkBudget) {
    if (value instanceof JSONObject json) {
      if (json.has("@type") && json.has("@value")) {
        final String type = json.getString("@type", null);
        final Object innerValue = json.get("@value", null);

        // A JSON null on either side carries nothing to convert, and the conversions below would call toString() on
        // it and abort the whole import. Drop the value instead; the caller already treats null as "no value".
        if (type == null || innerValue == null)
          return null;

        return switch (type) {
          case "g:Int32" -> innerValue instanceof Number ? ((Number) innerValue).intValue() : Integer.parseInt(innerValue.toString());
          case "g:Int64" -> innerValue instanceof Number ? ((Number) innerValue).longValue() : Long.parseLong(innerValue.toString());
          case "g:Float" -> innerValue instanceof Number ? ((Number) innerValue).floatValue() : Float.parseFloat(innerValue.toString());
          case "g:Double" -> innerValue instanceof Number ? ((Number) innerValue).doubleValue() : Double.parseDouble(innerValue.toString());
          case "g:String" -> innerValue.toString();
          // EVERY OTHER TYPED VALUE THROUGH THE SAME TYPES THE EXPORT WRITES (issue #10202): gx:Byte, gx:BigDecimal, the dates...
          default -> ArcadeGraphSONValuesModule.readTypedValue(type, json.toString(), innerValue, bulkBudget);
        };
      }
      return json.toString();
    }
    return value;
  }

  /**
   * Checks if the given ID is in ArcadeDB RID format (#bucket:position).
   */
  private boolean isRidFormat(final Object id) {
    if (id instanceof String s) {
      return RID.is(s);
    } else if (id instanceof Map) {
      @SuppressWarnings("unchecked")
      final Map<String, Object> map = (Map<String, Object>) id;
      return map.containsKey("bucketId") && map.containsKey("bucketPosition");
    }
    return false;
  }

  @Override
  public SourceSchema analyze(final AnalyzedEntity.EntityType entityType, final Parser parser, final ImporterSettings settings, final AnalyzedSchema analyzedSchema)
      throws IOException {
    return new SourceSchema(this, parser.getSource(), analyzedSchema);
  }

  @Override
  public String getFormat() {
    return "graphson";
  }

  /**
   * Holds edge data during import to defer edge creation until all vertices exist.
   */
  private static class EdgeData {
    final Object outV;
    final Object inV;
    final String label;
    final Object edgeId;
    final JSONObject properties;

    EdgeData(final Object outV, final Object inV, final String label, final Object edgeId, final JSONObject properties) {
      this.outV = outV;
      this.inV = inV;
      this.label = label;
      this.edgeId = edgeId;
      this.properties = properties;
    }
  }
}
