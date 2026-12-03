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
package com.arcadedb.graph.olap;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.graph.EdgeListScanner;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.*;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.MultiIterator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Builds per-edge-type CSR adjacency indexes and per-bucket columnar property storage
 * from the OLTP graph in 2 passes.
 * <p>
 * <b>Pass 1</b> (single scan): Iterates all selected buckets and for each vertex:
 * <ul>
 *   <li>Assigns dense IDs per bucket in the {@link NodeIdMapping}</li>
 *   <li>Counts outgoing degrees per edge type</li>
 *   <li>Detects property types and extracts property values into per-bucket {@link ColumnStore}</li>
 * </ul>
 * <b>Pass 2</b> (single scan): Iterates vertices again to fill CSR neighbor arrays
 * using prefix sums computed from Pass 1 degree counts. Each vertex's out-edges are read via
 * {@code outList.entryIterator()}, which walks a promoted (striped) super-node's stripe chains
 * concatenated rather than in any OLTP recency order - but that walk order never reaches a query:
 * every node's neighbor slice is unconditionally sorted ascending by dense node ID in Phase C below,
 * then permuted again by the BFS/RCM reordering in Phase D. The consumption order only affects how
 * warm the OLTP pages are while this scan runs, never what a reader of the finished CSR sees.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CSRBuilder {
  static final int DEFAULT_PROPERTY_SAMPLE_SIZE = 100;

  private final Database database;
  private final Set<String> propertyIncludeSet;  // non-null = include only these properties
  private final Set<String> propertyExcludeSet;  // non-null = include all EXCEPT these properties
  private final Set<String> edgePropertyFilterSet; // null = no edge properties (default)
  private final int propertySampleSize;
  private ScanObserver scanObserver;
  private AtomicLong uncoveredEdgeWrites;

  /**
   * Told which out-edges the scan captured for a vertex whose edges a concurrent transaction is changing, so the
   * changes that commit while the scan runs can be reconciled exactly with what it read (issue #8378).
   */
  interface ScanObserver {
    /** Whether a transaction registered a change to {@code source}'s out-edges before this check. */
    boolean isWatched(RID source);

    /**
     * The out-edges of {@code source} the scan put into the CSR, as parallel lists of edge and target RIDs. The
     * lists are reused for the next vertex: an implementation keeps a copy.
     */
    void observed(RID source, List<RID> edges, List<RID> targets);
  }

  /**
   * Reports each watched vertex's scanned out-edges to {@code observer}. The check follows the read: a vertex found
   * unwatched was therefore read before any transaction registered a change to it, so before that change committed.
   */
  void setScanObserver(final ScanObserver observer) {
    this.scanObserver = observer;
  }

  public CSRBuilder(final Database database) {
    this(database, null, null, DEFAULT_PROPERTY_SAMPLE_SIZE);
  }

  public CSRBuilder(final Database database, final String[] propertyFilter) {
    this(database, propertyFilter, null, DEFAULT_PROPERTY_SAMPLE_SIZE);
  }

  public CSRBuilder(final Database database, final String[] propertyFilter, final int propertySampleSize) {
    this(database, propertyFilter, null, propertySampleSize);
  }

  public CSRBuilder(final Database database, final String[] propertyFilter, final String[] edgePropertyFilter,
      final int propertySampleSize) {
    this.database = database;
    this.edgePropertyFilterSet = edgePropertyFilter != null && edgePropertyFilter.length > 0
        ? new HashSet<>(Arrays.asList(edgePropertyFilter)) : null;
    this.propertySampleSize = propertySampleSize;

    // Parse property filter: entries starting with '!' are exclusions, others are inclusions.
    // All entries must be the same mode (all include or all exclude).
    if (propertyFilter != null) {
      final Set<String> includes = new HashSet<>();
      final Set<String> excludes = new HashSet<>();
      for (final String p : propertyFilter) {
        if (p.startsWith("!"))
          excludes.add(p.substring(1));
        else
          includes.add(p);
      }
      if (!excludes.isEmpty()) {
        propertyExcludeSet = excludes;
        propertyIncludeSet = null;
      } else {
        propertyIncludeSet = includes;
        propertyExcludeSet = null;
      }
    } else {
      propertyIncludeSet = null;
      propertyExcludeSet = null;
    }
  }

  /**
   * Checks whether a property name passes the filter.
   * Returns true if the property should be included in the columnar store.
   */
  private boolean isPropertyIncluded(final String propName) {
    if (propertyExcludeSet != null)
      return !propertyExcludeSet.contains(propName);
    if (propertyIncludeSet != null)
      return propertyIncludeSet.contains(propName);
    return true; // null filter = include all
  }

  /**
   * Builds per-edge-type CSR indexes and columnar property storage.
   *
   * @param vertexTypes vertex type names to include (null or empty = all vertex types)
   * @param edgeTypes   edge type names to include (null or empty = all edge types)
   *
   * @return the result containing per-edge-type CSRs, node ID mapping, and per-bucket column stores
   */
  public CSRResult build(final String[] vertexTypes, final String[] edgeTypes) {
    if (!database.getConfiguration().getValueAsBoolean(GlobalConfiguration.GAV_BUILD_RELEASES_PAGES))
      return buildClean(vertexTypes, edgeTypes, System.currentTimeMillis());

    // The pages read for the view leave the cache with the build: the view answers what they hold (issue #11011)
    final PageManager.BulkScan scan = PageManager.INSTANCE.beginBulkScan();
    try {
      return buildClean(vertexTypes, edgeTypes, System.currentTimeMillis());
    } finally {
      scan.close();
      if (scan.getReleasedPages() > 0)
        LogManager.instance().log(this, Level.FINE, "CSR build released %d pages (%s) it loaded into the page cache",
            scan.getReleasedPages(), FileUtils.getSizeAsString(scan.getReleasedBytes()));
    }
  }

  /**
   * Has the scan tell whether every edge of the database was in the edge types it materialized (issue #9915): the
   * counter of the edges of the other types written since the view started tracking changes, read before the scan
   * starts, is stored in the result when the scan met no entry of another type.
   */
  void setUncoveredEdgeWrites(final AtomicLong uncoveredEdgeWrites) {
    this.uncoveredEdgeWrites = uncoveredEdgeWrites;
  }

  private CSRResult buildClean(final String[] vertexTypes, final String[] edgeTypes, final long startTime) {
    LogManager.instance().log(this, Level.INFO, "CSR build started for vertex types %s, edge types %s...",
        vertexTypes != null ? Arrays.toString(vertexTypes) : "[all]",
        edgeTypes != null ? Arrays.toString(edgeTypes) : "[all]");

    // READ BEFORE THE SCAN: AN EDGE OF ANOTHER TYPE WRITTEN WHILE IT RUNS MOVES THE COUNTER PAST THIS MARK (#9915)
    final long uncoveredMark = uncoveredEdgeWrites != null ? uncoveredEdgeWrites.get() : -1L;
    final Map<Integer, String> bucketToEdgeType = buildBucketToEdgeTypeMap(edgeTypes);
    final Set<String> scannedEdgeTypes = Set.copyOf(bucketToEdgeType.values());
    // WHAT EACH SLICE IS SCANNED FROM: A TYPE OF THE SAME NAME THAT OWNS OTHER BUCKETS LATER IS NOT THE ONE THE SLICE HOLDS (#12507)
    final Map<String, int[]> edgeTypeBuckets = bucketsPerEdgeType(bucketToEdgeType);
    boolean uncoveredEdgesSeen = false;
    // THE BUCKETS OF THE UNCOVERED EDGES MET: A TYPE THAT JOINS THE FILTER LATER HELD EDGES THE CSR DOES NOT HAVE (#10214)
    final IntHashSet uncoveredEdgeBuckets = new IntHashSet();
    final boolean extractProps = propertyIncludeSet == null || !propertyIncludeSet.isEmpty() || propertyExcludeSet != null;

    // --- Phase A: Collect RID positions for node ID mapping ---
    final NodeIdMapping mapping = new NodeIdMapping(16);
    // A listed vertex type brings its sub-types, as an edge type does (issue #10208)
    final Set<String> concreteVertexTypes = concreteVertexTypes(vertexTypes);
    registerVertexBuckets(mapping, concreteVertexTypes);

    collectVertexPositions(mapping, concreteVertexTypes);
    mapping.compact();

    final int nodeCount = mapping.size();
    if (nodeCount == 0) {
      final long elapsedMs = System.currentTimeMillis() - startTime;
      LogManager.instance().log(this, Level.INFO, "CSR built: 0 nodes, 0 edges, 0.0 MB, %d ms", elapsedMs);
      return new CSRResult(new HashMap<>(), mapping, createEmptyBucketColumns(mapping)).withScanCoverage(uncoveredMark,
          scannedEdgeTypes, uncoveredMark, uncoveredEdgeBuckets, edgeTypeBuckets);
    }

    // Detect property types from schema (instant, no scanning needed).
    // Falls back to runtime sampling for schemaless properties, never for a name declared with conflicting types.
    final Set<String> conflictingProperties = new HashSet<>();
    final Map<String, Column.Type> detectedTypes = extractProps ?
        detectPropertyTypesFromSchema(concreteVertexTypes, conflictingProperties) : new HashMap<>();
    final boolean schemaComplete = !detectedTypes.isEmpty();

    // Create per-bucket column stores upfront (columns added as types are discovered)
    final ColumnStore[] bucketColumns = new ColumnStore[mapping.getNumBuckets()];
    for (int bi = 0; bi < mapping.getNumBuckets(); bi++) {
      bucketColumns[bi] = new ColumnStore(mapping.getBucketSize(bi));
      for (final Map.Entry<String, Column.Type> e : detectedTypes.entrySet())
        bucketColumns[bi].createColumn(e.getKey(), e.getValue());
    }

    // Detect edge property types from schema before Phase B (so we can extract inline)
    final Map<String, Column.Type> edgePropTypes = edgePropertyFilterSet != null
        ? detectEdgePropertyTypesFromSchema(edgeTypes) : null;
    final boolean inlineEdgeProps = edgePropTypes != null && !edgePropTypes.isEmpty();

    // --- Phase B: Single scan: out-degrees + targets in visit order + inline edge property extraction ---
    // When edge properties are configured, edge documents are loaded during this scan
    // (when pages are warm from the linked list traversal) and property values are stored
    // in insertion-order growing arrays. This avoids a separate 34M lookupByRID pass later.
    // A vertex's out-edges are read in one go, so each edge type keeps only its targets, in the order the vertices are
    // visited: the source of a target is the vertex whose turn it was, which the visit order and the out-degrees say
    // (issue #11011). A (source, target) pair list in doubling arrays held three times the forward slice at its peak.
    final String[] edgeTypeNames = scannedEdgeTypes.toArray(new String[0]);
    final int[] bucketToEdgeTypeIdx = bucketToEdgeTypeIndex(bucketToEdgeType, edgeTypeNames);
    final TypeScan[] typeScans = new TypeScan[edgeTypeNames.length];
    int[] visitOrder = new int[nodeCount];
    long[] visitedNodes = new long[(nodeCount + 63) >>> 6];
    int visitedCount = 0;
    int propertySampleCount = 0;
    boolean newTypesInLastSample = false;

    final ScanObserver observer = scanObserver;
    final List<RID> scannedEdges = observer != null ? new ArrayList<>() : null;
    final List<RID> scannedTargets = observer != null ? new ArrayList<>() : null;
    // ONE SINK FOR EVERY LIST: THE ENTRIES ARRIVE AS PRIMITIVES, NO RID OR PAIR PER EDGE (issue #11012)
    final OutEntrySink sink = new OutEntrySink(mapping, bucketToEdgeTypeIdx, typeScans, nodeCount, inlineEdgeProps ? edgePropTypes : null,
        uncoveredEdgeBuckets, scannedEdges, scannedTargets);
    final EdgeListScanner edgeScanner = new EdgeListScanner((DatabaseInternal) database);

    // A view that extracts no vertex property needs nothing of a vertex but its out-edges, which the scanner reads from where the
    // vertex record lies: the vertices are walked by the positions Phase A collected, with no record materialized (issue
    // #11012). A schemaless type samples its first records for properties: they are read, and if a property turns up, the
    // vertices not visited yet are read as records by the loop below, which skips the ones visited here
    if (observer == null && !(extractProps && schemaComplete) && !hasReadListeners(concreteVertexTypes)) {
      boolean recordsNeeded = false;
      for (int bucketIdx = 0; bucketIdx < mapping.getNumBuckets() && !recordsNeeded; bucketIdx++) {
        final int bucketId = mapping.getBucketId(bucketIdx);
        final int base = mapping.getBucketBase(bucketIdx);
        final int bucketSize = mapping.getBucketSize(bucketIdx);
        for (int localId = 0; localId < bucketSize; localId++) {
          final int globalId = base + localId;
          final long position = mapping.getPosition(bucketIdx, localId);
          visitedNodes[globalId >>> 6] |= 1L << globalId;
          visitOrder[visitedCount++] = globalId;
          sink.sourceGlobalId = globalId;

          if (extractProps && propertySampleCount < propertySampleSize) {
            final Vertex vertex = loadVertex(bucketId, position);
            if (vertex == null)
              continue;
            newTypesInLastSample |= sampleProperties(vertex, detectedTypes, conflictingProperties, bucketColumns);
            propertySampleCount++;
            if (!detectedTypes.isEmpty()) {
              fillProperties(vertex, bucketColumns[bucketIdx], localId, detectedTypes);
              recordsNeeded = true;
            }
            edgeScanner.scan((VertexInternal) vertex, Vertex.DIRECTION.OUT, sink);
            if (recordsNeeded)
              break;
          } else
            edgeScanner.scan(bucketId, position, Vertex.DIRECTION.OUT, sink);
        }
      }
    }

    final Iterator<Record> mainIter = visitedCount == nodeCount ? Collections.emptyIterator() :
        createVertexIterator(concreteVertexTypes);
    while (mainIter.hasNext()) {
      final Vertex vertex = (Vertex) mainIter.next();
      final RID rid = vertex.getIdentity();
      final int globalId = mapping.getGlobalId(rid);
      if (globalId < 0)
        continue;
      // Each vertex is visited once: its targets are one run in the visit order, which is what places them in the CSR
      if ((visitedNodes[globalId >>> 6] & (1L << globalId)) != 0)
        continue;
      visitedNodes[globalId >>> 6] |= 1L << globalId;
      visitOrder[visitedCount++] = globalId;

      if (observer != null) {
        scannedEdges.clear();
        scannedTargets.clear();
      }

      // For schemaless properties: detect types from sampled records, creating columns lazily
      if (extractProps && !schemaComplete && propertySampleCount < propertySampleSize) {
        newTypesInLastSample |= sampleProperties(vertex, detectedTypes, conflictingProperties, bucketColumns);
        propertySampleCount++;
      }

      // Extract properties into per-bucket column store
      if (extractProps && !detectedTypes.isEmpty()) {
        final long packed = mapping.getBucketIdxAndLocalId(globalId);
        fillProperties(vertex, bucketColumns[NodeIdMapping.unpackBucketIdx(packed)],
            NodeIdMapping.unpackLocalId(packed), detectedTypes);
      }

      // Count degrees and collect the targets, straight from the segments' bytes
      sink.sourceGlobalId = globalId;
      edgeScanner.scan((VertexInternal) vertex, Vertex.DIRECTION.OUT, sink);

      // Asked after the out-edges were read, never before: see setScanObserver()
      if (observer != null && observer.isWatched(rid))
        observer.observed(rid, scannedEdges, scannedTargets);
    }

    uncoveredEdgesSeen |= sink.uncoveredEdgesSeen;

    // Warn if schema sampling stopped while still discovering new property types
    if (!schemaComplete && propertySampleCount >= propertySampleSize && newTypesInLastSample && nodeCount > propertySampleSize)
      LogManager.instance().log(this, Level.WARNING,
          """
          Property type sampling stopped after %d records (of %d total). Properties appearing only beyond this point will be \
          excluded from the columnar store. Use withPropertySampleSize() to increase the sample size or define properties in the schema.""",
          propertySampleSize, nodeCount);

    // --- Phase C: Build the forward slices + remap edge properties to forward CSR order ---
    // Each forward slice is filled straight from the targets the scan collected, releasing them block by block, and
    // sorted in place; the backward slice is its transpose, which comes out sorted. Edge properties extracted in Phase B
    // ride the sort as each edge's insertion position, so a value reaches its slot without a search. The heap held at
    // any point is the slices built so far plus one forward slice, never the edges three times over (issue #11011).
    final Map<String, CSRAdjacencyIndex> csrPerType = new HashMap<>();
    final Map<String, ColumnStore> edgeColumnStores = inlineEdgeProps ? new HashMap<>() : null;
    final Map<String, int[]> bwdToFwdMap = inlineEdgeProps ? new HashMap<>() : null;
    int totalAllEdges = 0;
    boolean anyEdges = false;
    for (final TypeScan typeScan : typeScans)
      anyEdges |= typeScan != null;
    // The reordering below rebuilds every slice, and maps backward to forward positions there
    final boolean reorder = nodeCount > 1 && anyEdges;

    for (int t = 0; t < typeScans.length; t++) {
      final TypeScan typeScan = typeScans[t];
      if (typeScan == null)
        continue;
      typeScans[t] = null;
      final String edgeTypeName = edgeTypeNames[t];
      final int edgeCount = typeScan.targets.size();

      final int[] fwdOffsets = new int[nodeCount + 1];
      for (int i = 0; i < nodeCount; i++)
        fwdOffsets[i + 1] = fwdOffsets[i] + typeScan.outDegrees[i];
      typeScan.outDegrees = null;

      final int[] insertionPositions = typeScan.edgeProperties != null ? new int[edgeCount] : null;
      final int[] fwdNeighbors = typeScan.targets.drainInto(visitOrder, visitedCount, fwdOffsets, insertionPositions);
      sortSlices(fwdOffsets, fwdNeighbors, nodeCount, insertionPositions);

      int[] bwdToFwd = null;
      if (insertionPositions != null) {
        edgeColumnStores.put(edgeTypeName,
            edgePropertiesInForwardOrder(edgeTypeName, typeScan.edgeProperties, edgePropTypes, insertionPositions));
        if (!reorder)
          bwdToFwdMap.put(edgeTypeName, bwdToFwd = new int[edgeCount]);
      }
      csrPerType.put(edgeTypeName, transpose(fwdOffsets, fwdNeighbors, nodeCount, edgeCount, bwdToFwd));
      totalAllEdges += edgeCount;
    }
    visitOrder = null;
    visitedNodes = null;

    // --- Phase D: BFS vertex reordering for cache locality ---
    // Renumber dense IDs using BFS from the highest-degree node so that graph-nearby
    // nodes get nearby IDs. This improves cache locality for ALL subsequent algorithms.
    if (reorder) {
      final int[] oldToNew = computeBfsOrdering(nodeCount, csrPerType);

      // Build inverse mapping
      final int[] newToOld = new int[nodeCount];
      for (int i = 0; i < nodeCount; i++)
        newToOld[oldToNew[i]] = i;

      // Reorder each CSR and remap edge properties + bwdToFwd
      for (final String edgeTypeName : new ArrayList<>(csrPerType.keySet()))
        reorderSlice(csrPerType, edgeTypeName, oldToNew, newToOld, edgeColumnStores, bwdToFwdMap);

      // Apply permutation to NodeIdMapping (transparent to all lookups)
      mapping.applyReordering(oldToNew);
    }

    final long elapsedMs = System.currentTimeMillis() - startTime;
    long totalMemory = 0;
    int totalColumns = 0;
    for (final CSRAdjacencyIndex csr : csrPerType.values())
      totalMemory += csr.getMemoryUsageBytes();
    for (final ColumnStore cs : bucketColumns) {
      totalMemory += cs.getMemoryUsageBytes();
      totalColumns += cs.getColumnCount();
    }
    int edgePropColumns = 0;
    if (edgeColumnStores != null)
      for (final ColumnStore ecs : edgeColumnStores.values()) {
        totalMemory += ecs.getMemoryUsageBytes();
        edgePropColumns += ecs.getColumnCount();
      }
    if (bwdToFwdMap != null)
      for (final int[] bwdToFwd : bwdToFwdMap.values())
        totalMemory += (long) bwdToFwd.length * Integer.BYTES;
    LogManager.instance().log(this, Level.INFO,
        "CSR built: %d nodes (%d buckets), %d edges (%d edge types), %d columns (%d edge prop columns), %.1f MB, %d ms",
        nodeCount, mapping.getNumBuckets(), totalAllEdges, csrPerType.size(), totalColumns, edgePropColumns,
        totalMemory / (1024.0 * 1024.0), elapsedMs);

    return new CSRResult(csrPerType, mapping, bucketColumns, edgeColumnStores, bwdToFwdMap).withScanCoverage(
        uncoveredEdgesSeen ? -1L : uncoveredMark, scannedEdgeTypes, uncoveredMark, uncoveredEdgeBuckets, edgeTypeBuckets);
  }

  private void registerVertexBuckets(final NodeIdMapping mapping, final Set<String> concreteVertexTypes) {
    // Each bucket is attributed to the type that stores its vertices, so a node reports its own type, not the listed one
    for (final String typeName : concreteVertexTypes)
      for (final int bucketId : database.getSchema().getType(typeName).getBucketIds(false))
        mapping.registerBucket(bucketId, typeName, (int) database.countBucket(
            database.getSchema().getBucketById(bucketId).getName()));
  }

  private Map<String, Column.Type> detectPropertyTypesFromSchema(final Set<String> concreteVertexTypes,
      final Set<String> conflicting) {
    return declaredColumnTypes(concreteVertexTypes, this::isPropertyIncluded, conflicting, "Property", "vertex");
  }

  /**
   * The column type of every property the types declare with a type a column holds and {@code included} accepts. A name declared
   * with two column types is left out and added to {@code conflicting}, whatever the types declaring it after the conflict say: a
   * third type declaring the first type again used to bring the name back, and the view then built a column of that type, holding
   * no value for the vertices of the conflicting type and serving the others from it.
   */
  private Map<String, Column.Type> declaredColumnTypes(final Set<String> typeNames, final Predicate<String> included,
      final Set<String> conflicting, final String what, final String kind) {
    final Map<String, Column.Type> result = new HashMap<>();
    for (final String typeName : typeNames)
      for (final Property prop : database.getSchema().getType(typeName).getProperties()) {
        final String name = prop.getName();
        if (!included.test(name) || conflicting.contains(name))
          continue;
        final Column.Type colType = schemaTypeToColumnType(prop.getType());
        if (colType == null)
          continue;
        final Column.Type existing = result.get(name);
        final Column.Type merged = mergeColumnType(existing, colType);
        if (merged != null)
          result.put(name, merged);
        else {
          // Type conflict across the types: removed to prevent ClassCastException, and kept out
          LogManager.instance().log(this, Level.WARNING, "%s '%s' excluded from columnar storage: type conflict (%s vs %s) across %s types",
              what, name, existing, colType, kind);
          result.remove(name);
          conflicting.add(name);
        }
      }
    return result;
  }

  private static Column.Type schemaTypeToColumnType(final Type schemaType) {
    return switch (schemaType) {
      case INTEGER, SHORT, BYTE -> Column.Type.INT;
      case LONG -> Column.Type.LONG;
      case DOUBLE, FLOAT -> Column.Type.DOUBLE;
      case STRING -> Column.Type.STRING;
      default -> null;
    };
  }

  /**
   * Same property name can have different schema types across vertex types (e.g., LONG vs DATETIME_MICROS).
   * When types conflict, drop the property from columnar storage to avoid ClassCastException.
   */
  private static Column.Type mergeColumnType(final Column.Type existing, final Column.Type incoming) {
    if (existing == null)
      return incoming;
    if (incoming == null || existing == incoming)
      return existing;
    // Type conflict — cannot safely store in a single column
    return null;
  }

  private void fillProperties(final Document doc, final ColumnStore store, final int localId,
      final Map<String, Column.Type> detectedTypes) {
    for (final Map.Entry<String, Column.Type> entry : detectedTypes.entrySet()) {
      final String propName = entry.getKey();
      final Object value = doc.get(propName);
      if (value == null)
        continue;

      final Column column = store.getColumn(propName);
      if (column == null)
        continue;

      // Skip values the column cannot hand back as they are (e.g., LocalDateTime in a property detected as LONG from schema
      // or sampling): the column stays null for the node, and a read of it falls back to the record. A schemaless property
      // takes its type from the first values sampled, so a 2.5 in a LONG column read back as 2, a NaN as 0, a FLOAT as its
      // binary double and a number in a STRING column as its text, and every reader through the view, the row pipeline
      // included, compared what the record does not hold (issue #10255)
      if (!roundTrips(entry.getValue(), value))
        continue;

      switch (entry.getValue()) {
      case INT:
        column.setInt(localId, ((Number) value).intValue());
        break;
      case LONG:
        column.setLong(localId, ((Number) value).longValue());
        break;
      case DOUBLE:
        column.setDouble(localId, ((Number) value).doubleValue());
        break;
      case STRING:
        column.setString(localId, value.toString());
        break;
      }
    }
  }

  /** Whether a node column of {@code type} reads {@code value} back as the same Cypher value. */
  static boolean roundTrips(final Column.Type type, final Object value) {
    return switch (type) {
      case INT -> value instanceof Integer || value instanceof Short || value instanceof Byte;
      case LONG -> value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
      case DOUBLE -> value instanceof Double;
      case STRING -> value instanceof String;
    };
  }

  private ColumnStore[] createEmptyBucketColumns(final NodeIdMapping mapping) {
    final ColumnStore[] result = new ColumnStore[mapping.getNumBuckets()];
    for (int i = 0; i < result.length; i++)
      result[i] = new ColumnStore(0);
    return result;
  }

  /**
   * Maps every bucket of the requested edge types to the CONCRETE type that owns it (issue #8426). A requested type
   * brings its sub-types along, because a type answer is polymorphic on the record path, but each bucket is attributed
   * to the type that stores its edges, so no slice depends on the order the types were listed and the edges of a
   * sub-type never end up in its parent's slice (or the other way round).
   */
  private Map<Integer, String> buildBucketToEdgeTypeMap(final String[] edgeTypes) {
    final Map<Integer, String> map = new HashMap<>();
    for (final String name : concreteEdgeTypes(edgeTypes))
      for (final int bucketId : database.getSchema().getType(name).getBucketIds(false))
        map.put(bucketId, name);
    return map;
  }

  /**
   * The buckets of each concrete edge type of {@code bucketToEdgeType}, by the type's name, sorted (issue #12507). A bucket is what
   * a slice is made of, and what tells the type it was scanned from from another that took its name: file ids are not reused, so a
   * type dropped and created again, or one renamed over another, owns other buckets.
   */
  private static Map<String, int[]> bucketsPerEdgeType(final Map<Integer, String> bucketToEdgeType) {
    final Map<String, int[]> buckets = new HashMap<>();
    for (final Map.Entry<Integer, String> entry : bucketToEdgeType.entrySet()) {
      final int[] known = buckets.get(entry.getValue());
      final int[] grown = known == null ? new int[1] : Arrays.copyOf(known, known.length + 1);
      grown[grown.length - 1] = entry.getKey();
      buckets.put(entry.getValue(), grown);
    }
    for (final int[] ids : buckets.values())
      Arrays.sort(ids);
    return buckets;
  }

  /** The requested edge types and all their sub-types, or every edge type of the schema when none is requested. */
  private Set<String> concreteEdgeTypes(final String[] edgeTypes) {
    final Set<String> names = new LinkedHashSet<>();
    if (edgeTypes == null || edgeTypes.length == 0) {
      for (final DocumentType dt : database.getSchema().getTypes())
        if (dt instanceof EdgeType)
          names.add(dt.getName());
    } else
      for (final String edgeType : edgeTypes)
        collectTypeFamily(database.getSchema().getType(edgeType), names);
    return names;
  }

  /** Adds the type and, recursively, its sub-types, the type itself first. */
  static void collectTypeFamily(final DocumentType type, final Set<String> names) {
    if (!names.add(type.getName()))
      return;
    for (final DocumentType subType : type.getSubTypes())
      collectTypeFamily(subType, names);
  }

  /**
   * The requested vertex types and all their sub-types, or every vertex type of the schema when none is requested: a
   * vertex type answers for its sub-types on the record path, and the view holds what a query on the type reads (issue
   * #10208).
   */
  private Set<String> concreteVertexTypes(final String[] vertexTypes) {
    final Set<String> names = new LinkedHashSet<>();
    if (vertexTypes == null || vertexTypes.length == 0) {
      for (final DocumentType dt : database.getSchema().getTypes())
        if (dt instanceof VertexType)
          names.add(dt.getName());
    } else
      for (final String vertexType : vertexTypes)
        collectTypeFamily(database.getSchema().getType(vertexType), names);
    return names;
  }

  private Iterator<Record> createVertexIterator(final Set<String> concreteVertexTypes) {
    if (concreteVertexTypes.size() == 1)
      return database.iterateType(concreteVertexTypes.iterator().next(), false);

    final MultiIterator<Record> multi = new MultiIterator<>();
    for (final String typeName : concreteVertexTypes)
      multi.addIterator(database.iterateType(typeName, false));
    return multi;
  }

  /**
   * Phase A: the positions of the vertices of the view, bucket by bucket. Read from the buckets' record tables, without
   * materializing a vertex (issue #11012), unless a read listener has to see every vertex read: then they are iterated as
   * records, as before.
   */
  private void collectVertexPositions(final NodeIdMapping mapping, final Set<String> concreteVertexTypes) {
    if (hasReadListeners(concreteVertexTypes)) {
      final Iterator<Record> collectIter = createVertexIterator(concreteVertexTypes);
      while (collectIter.hasNext()) {
        final RID rid = collectIter.next().getIdentity();
        final int bucketIdx = mapping.getBucketIdxForBucketId(rid.getBucketId());
        if (bucketIdx >= 0)
          mapping.addNode(bucketIdx, rid.getPosition());
      }
      return;
    }

    for (final String typeName : concreteVertexTypes)
      for (final Bucket bucket : database.getSchema().getType(typeName).getBuckets(false)) {
        final int bucketIdx = mapping.getBucketIdxForBucketId(bucket.getFileId());
        if (bucketIdx >= 0)
          ((LocalBucket) bucket).forEachRecordPosition(position -> mapping.addNode(bucketIdx, position));
      }
  }

  /**
   * Detects the column types of a schemaless vertex's properties, creating the columns of the ones not seen yet.
   *
   * @return true when a new property type was found
   */
  private boolean sampleProperties(final Vertex vertex, final Map<String, Column.Type> detectedTypes,
      final Set<String> conflictingProperties, final ColumnStore[] bucketColumns) {
    boolean newTypes = false;
    for (final String propName : vertex.getPropertyNames()) {
      // A name the schema declares with conflicting types gets no column from a sampled value either
      if (detectedTypes.containsKey(propName) || conflictingProperties.contains(propName))
        continue;
      if (!isPropertyIncluded(propName))
        continue;
      final Object value = vertex.get(propName);
      if (value == null)
        continue;
      final Column.Type colType = detectColumnType(value);
      if (colType != null) {
        detectedTypes.put(propName, colType);
        for (final ColumnStore cs : bucketColumns)
          cs.createColumn(propName, colType);
        newTypes = true;
      }
    }
    return newTypes;
  }

  /** The vertex at the position, or null when the position no longer holds one (deleted since Phase A). */
  private Vertex loadVertex(final int bucketId, final long position) {
    try {
      return database.lookupByRID(new RID(bucketId, position), true) instanceof Vertex vertex ? vertex : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private boolean hasReadListeners(final Set<String> concreteVertexTypes) {
    if (!(database.getEvents() instanceof RecordEventsRegistry registry) || registry.hasBeforeReadListeners()
        || registry.hasAfterReadListeners())
      return true;
    for (final String typeName : concreteVertexTypes)
      if (!(database.getSchema().getType(typeName) instanceof LocalDocumentType type) || type.hasBeforeReadListeners()
          || type.hasAfterReadListeners())
        return true;
    return false;
  }

  private Map<String, Column.Type> detectEdgePropertyTypesFromSchema(final String[] edgeTypes) {
    return declaredColumnTypes(concreteEdgeTypes(edgeTypes),
        name -> edgePropertyFilterSet == null || edgePropertyFilterSet.contains(name), new HashSet<>(), "Edge property", "edge");
  }

  /**
   * The names of the edge property filter a build over {@code edgeTypes} stores no column for, sorted: declared on none of the
   * edge types it covers, declared only with a type no column holds, or declared with types that differ across them. A view
   * holds no value of such a property, and every weighted read of it falls back to the edge records (issue #12177). Edge types
   * the schema does not hold are left out.
   */
  List<String> edgePropertiesWithoutColumn(final String[] edgeTypes) {
    if (edgePropertyFilterSet == null)
      return List.of();
    final boolean allTypes = edgeTypes == null || edgeTypes.length == 0;
    final String[] existing = allTypes ? null :
        Arrays.stream(edgeTypes).filter(database.getSchema()::existsType).toArray(String[]::new);
    if (!allTypes && existing.length == 0)
      return List.of();
    final Map<String, Column.Type> stored = detectEdgePropertyTypesFromSchema(existing);
    final List<String> missing = new ArrayList<>();
    for (final String name : edgePropertyFilterSet)
      if (!stored.containsKey(name))
        missing.add(name);
    Collections.sort(missing);
    return missing;
  }

  /**
   * Maps every edge bucket id the view materializes to the index of its type in {@code edgeTypeNames}, -1 for any other
   * bucket: the scan resolves the type of each edge it reads with one array read instead of a boxed map lookup.
   */
  private static int[] bucketToEdgeTypeIndex(final Map<Integer, String> bucketToEdgeType, final String[] edgeTypeNames) {
    int maxBucketId = -1;
    for (final int bucketId : bucketToEdgeType.keySet())
      maxBucketId = Math.max(maxBucketId, bucketId);
    final int[] result = new int[maxBucketId + 1];
    Arrays.fill(result, -1);
    final Map<String, Integer> typeIndex = new HashMap<>();
    for (int i = 0; i < edgeTypeNames.length; i++)
      typeIndex.put(edgeTypeNames[i], i);
    for (final Map.Entry<Integer, String> entry : bucketToEdgeType.entrySet())
      result[entry.getKey()] = typeIndex.get(entry.getValue());
    return result;
  }

  /**
   * Sorts every slice of {@code neighbors} ascending, a slice already in order costing one pass. With {@code satellite},
   * its entries are permuted with the neighbours, a tie keeping the order it had: the satellite carries each edge's
   * position, which is how its properties follow it. Allocation-free past one scratch buffer as long as the longest slice
   * sorted with a satellite.
   */
  static void sortSlices(final int[] offsets, final int[] neighbors, final int nodeCount, final int[] satellite) {
    long[] scratch = null;
    for (int u = 0; u < nodeCount; u++) {
      final int from = offsets[u];
      final int to = offsets[u + 1];
      if (to - from < 2 || isSorted(neighbors, from, to))
        continue;
      if (satellite == null) {
        Arrays.sort(neighbors, from, to);
        continue;
      }
      if (scratch == null || scratch.length < to - from)
        scratch = new long[Math.max(to - from, scratch == null ? 64 : scratch.length * 2)];
      // A neighbour id and a position are both non-negative ints: the pair sorts as one long, the position breaking ties
      final int length = to - from;
      for (int i = 0; i < length; i++)
        scratch[i] = ((long) neighbors[from + i] << 32) | satellite[from + i];
      Arrays.sort(scratch, 0, length);
      for (int i = 0; i < length; i++) {
        neighbors[from + i] = (int) (scratch[i] >>> 32);
        satellite[from + i] = (int) scratch[i];
      }
    }
  }

  /**
   * Sorts keys[from..to) while applying the same permutation to satellite[from..to).
   * Zero GC pressure: encodes key|index into a primitive long[], sorts, then unpacks.
   */
  static void parallelSort(final int[] keys, final int[] satellite, final int from, final int to) {
    final int len = to - from;
    // Pack key (high 32 bits) | original index (low 32 bits) into long[] for primitive sort
    final long[] encoded = new long[len];
    for (int i = 0; i < len; i++)
      encoded[i] = ((long) keys[from + i] << 32) | (i & 0xFFFFFFFFL);

    Arrays.sort(encoded);

    // Unpack sorted order into both arrays
    final int[] tmpSat = new int[len];
    for (int i = 0; i < len; i++) {
      final int origIdx = (int) encoded[i];
      keys[from + i] = (int) (encoded[i] >>> 32);
      tmpSat[i] = satellite[from + origIdx];
    }
    System.arraycopy(tmpSat, 0, satellite, from, len);
  }

  private static boolean isSorted(final int[] values, final int from, final int to) {
    for (int i = from + 1; i < to; i++)
      if (values[i] < values[i - 1])
        return false;
    return true;
  }

  /**
   * The CSR of a forward slice with its backward slice derived from it: node {@code v}'s incoming neighbours are the
   * nodes whose forward slice holds {@code v}, met in ascending order, so every backward slice comes out sorted with no
   * sort, parallel edges as consecutive entries. With {@code bwdToFwd}, each backward position is mapped to the forward
   * position of the same edge, which is how a backward read finds that edge's properties.
   */
  static CSRAdjacencyIndex transpose(final int[] fwdOffsets, final int[] fwdNeighbors, final int nodeCount, final int edgeCount,
      final int[] bwdToFwd) {
    final int[] bwdOffsets = new int[nodeCount + 1];
    for (int j = 0; j < edgeCount; j++)
      bwdOffsets[fwdNeighbors[j] + 1]++;
    for (int v = 0; v < nodeCount; v++)
      bwdOffsets[v + 1] += bwdOffsets[v];

    final int[] cursors = Arrays.copyOf(bwdOffsets, nodeCount);
    final int[] bwdNeighbors = new int[edgeCount];
    for (int u = 0; u < nodeCount; u++)
      for (int j = fwdOffsets[u], end = fwdOffsets[u + 1]; j < end; j++) {
        final int b = cursors[fwdNeighbors[j]]++;
        bwdNeighbors[b] = u;
        if (bwdToFwd != null)
          bwdToFwd[b] = j;
      }
    return new CSRAdjacencyIndex(fwdOffsets, fwdNeighbors, bwdOffsets, bwdNeighbors, nodeCount, edgeCount);
  }

  /**
   * Copies the edge properties collected in scan order into a store in forward CSR order: {@code insertionPositions[pos]}
   * is the scan position of the edge at forward position {@code pos}. A property whose collected values the column cannot hand back
   * as they are gets no column in this slice (issue #13188): the column type comes from the edge types that declare the property,
   * and a type that does not declare it can hold a 2.5 beside an INTEGER column. Every reader treats a slice without the column as
   * one it cannot price, and reads the edge records.
   */
  private static ColumnStore edgePropertiesInForwardOrder(final String edgeTypeName,
      final Map<String, GrowingPropertyArray> collected, final Map<String, Column.Type> edgePropTypes,
      final int[] insertionPositions) {
    final int edgeCount = insertionPositions.length;
    final ColumnStore store = new ColumnStore(edgeCount);
    for (final Map.Entry<String, Column.Type> pt : edgePropTypes.entrySet()) {
      final GrowingPropertyArray source = collected.get(pt.getKey());
      if (source != null && source.isLossy()) {
        LogManager.instance().log(CSRBuilder.class, Level.WARNING,
            "Edge property '%s' of edge type '%s' has no column: a value of it does not fit the %s column of the types that declare it,"
                + " so the edge records are read instead", pt.getKey(), edgeTypeName, pt.getValue());
        continue;
      }
      store.createColumn(pt.getKey(), pt.getValue());
      final Column column = store.getColumn(pt.getKey());
      if (source == null || column == null)
        continue;
      for (int pos = 0; pos < edgeCount; pos++) {
        final int i = insertionPositions[pos];
        if (source.isNull(i))
          continue;
        switch (pt.getValue()) {
        case INT:
          column.setInt(pos, source.getInt(i));
          break;
        case LONG:
          column.setLong(pos, source.getLong(i));
          break;
        case DOUBLE:
          column.setDouble(pos, source.getDouble(i));
          break;
        case STRING:
          column.setString(pos, source.getString(i));
          break;
        }
      }
    }
    return store;
  }

  /**
   * Computes a Reverse Cuthill-McKee (RCM) vertex renumbering for optimal cache locality.
   * <p>
   * RCM minimizes the <b>bandwidth</b> of the adjacency matrix (the maximum distance between
   * any node and its neighbors in the ID space). This is superior to plain BFS ordering because:
   * <ul>
   *   <li>Root selection: starts from a <b>peripheral node</b> (pseudo-diameter endpoint)
   *       rather than the highest-degree hub, which spreads IDs more evenly</li>
   *   <li>Visit order: within each BFS level, neighbors are visited in <b>ascending degree</b>
   *       order, pushing high-degree hubs toward the middle of the ID space</li>
   *   <li>Reversal: the BFS order is <b>reversed</b>, which provably reduces bandwidth
   *       (Cuthill-McKee theorem)</li>
   * </ul>
   *
   * @return oldToNew mapping: oldToNew[oldId] = newId
   */
  static int[] computeBfsOrdering(final int nodeCount, final Map<String, CSRAdjacencyIndex> csrPerType) {
    if (nodeCount == 0)
      return new int[0];

    // The slices as an array, in the map's order: the walks below visit them once per node they reach, and an iterator of the
    // map per node was the largest allocation of the ordering (issue #11011)
    final CSRAdjacencyIndex[] slices = csrPerType.values().toArray(new CSRAdjacencyIndex[0]);

    // Pre-compute combined degree for all edge types (used for root selection + degree-sorted BFS)
    final int[] degree = new int[nodeCount];
    for (final CSRAdjacencyIndex csr : slices) {
      final int[] fwdOffsets = csr.getForwardOffsets();
      final int[] bwdOffsets = csr.getBackwardOffsets();
      for (int u = 0; u < nodeCount; u++)
        degree[u] += (fwdOffsets[u + 1] - fwdOffsets[u]) + (bwdOffsets[u + 1] - bwdOffsets[u]);
    }

    // --- Step 1: Find a peripheral node (pseudo-diameter endpoint) ---
    // Start from the lowest-degree non-isolated node, BFS to find the farthest node,
    // then BFS again from that node. The endpoint of the second BFS is a good peripheral root.
    int start = 0;
    int minDeg = Integer.MAX_VALUE;
    for (int u = 0; u < nodeCount; u++) {
      if (degree[u] > 0 && degree[u] < minDeg) {
        minDeg = degree[u];
        start = u;
      }
    }
    // Two BFS passes to find pseudo-peripheral node
    for (int pass = 0; pass < 2; pass++)
      start = bfsFarthest(start, nodeCount, slices);

    // --- Step 2: BFS from peripheral root with degree-sorted neighbor visitation ---
    final int[] bfsOrder = new int[nodeCount];
    final boolean[] visited = new boolean[nodeCount];
    int orderSize = 0;

    final int[] queue = new int[nodeCount];
    int head = 0, tail = 0;
    visited[start] = true;
    queue[tail++] = start;
    bfsOrder[orderSize++] = start;

    // Temp buffer for collecting unvisited neighbors before sorting by degree
    int[] neighborBuf = new int[1024];

    while (head < tail) {
      final int u = queue[head++];

      // Collect all unvisited neighbors across all edge types
      int nbCount = 0;
      for (final CSRAdjacencyIndex csr : slices) {
        final int[] fwdOffsets = csr.getForwardOffsets();
        final int[] fwdNeighbors = csr.getForwardNeighbors();
        for (int j = fwdOffsets[u]; j < fwdOffsets[u + 1]; j++) {
          final int v = fwdNeighbors[j];
          if (!visited[v]) {
            visited[v] = true;
            if (nbCount >= neighborBuf.length)
              neighborBuf = Arrays.copyOf(neighborBuf, neighborBuf.length * 2);
            neighborBuf[nbCount++] = v;
          }
        }
        final int[] bwdOffsets = csr.getBackwardOffsets();
        final int[] bwdNeighbors = csr.getBackwardNeighbors();
        for (int j = bwdOffsets[u]; j < bwdOffsets[u + 1]; j++) {
          final int v = bwdNeighbors[j];
          if (!visited[v]) {
            visited[v] = true;
            if (nbCount >= neighborBuf.length)
              neighborBuf = Arrays.copyOf(neighborBuf, neighborBuf.length * 2);
            neighborBuf[nbCount++] = v;
          }
        }
      }

      // Sort neighbors by ascending degree (key RCM optimization: low-degree nodes first)
      if (nbCount > 1)
        sortByDegree(neighborBuf, nbCount, degree);

      // Enqueue sorted neighbors
      for (int i = 0; i < nbCount; i++) {
        final int v = neighborBuf[i];
        queue[tail++] = v;
        bfsOrder[orderSize++] = v;
      }
    }

    // Handle disconnected nodes (not reached by BFS)
    for (int u = 0; u < nodeCount; u++)
      if (!visited[u])
        bfsOrder[orderSize++] = u;

    // --- Step 3: Reverse the BFS order (the "R" in RCM) ---
    // Reversal provably reduces bandwidth (Cuthill-McKee theorem)
    final int[] oldToNew = new int[nodeCount];
    for (int i = 0; i < nodeCount; i++)
      oldToNew[bfsOrder[i]] = nodeCount - 1 - i;

    return oldToNew;
  }

  /**
   * BFS from {@code start}, returns the farthest node reached (last node in last BFS level).
   * Used to find pseudo-peripheral nodes for RCM root selection.
   */
  private static int bfsFarthest(final int start, final int nodeCount, final CSRAdjacencyIndex[] slices) {
    final boolean[] visited = new boolean[nodeCount];
    final int[] queue = new int[nodeCount];
    int head = 0, tail = 0;
    visited[start] = true;
    queue[tail++] = start;
    int farthest = start;
    while (head < tail) {
      farthest = queue[head];
      final int u = queue[head++];
      for (final CSRAdjacencyIndex csr : slices) {
        final int[] fwdOffsets = csr.getForwardOffsets();
        final int[] fwdNeighbors = csr.getForwardNeighbors();
        for (int j = fwdOffsets[u]; j < fwdOffsets[u + 1]; j++) {
          final int v = fwdNeighbors[j];
          if (!visited[v]) { visited[v] = true; queue[tail++] = v; }
        }
        final int[] bwdOffsets = csr.getBackwardOffsets();
        final int[] bwdNeighbors = csr.getBackwardNeighbors();
        for (int j = bwdOffsets[u]; j < bwdOffsets[u + 1]; j++) {
          final int v = bwdNeighbors[j];
          if (!visited[v]) { visited[v] = true; queue[tail++] = v; }
        }
      }
    }
    return farthest;
  }

  /**
   * Insertion-sorts {@code buf[0..count)} by ascending {@code degree[buf[i]]}.
   * Insertion sort is optimal here because neighbor lists are typically small (avg ~50-100)
   * and already partially ordered by CSR adjacency.
   */
  private static void sortByDegree(final int[] buf, final int count, final int[] degree) {
    for (int i = 1; i < count; i++) {
      final int key = buf[i];
      final int keyDeg = degree[key];
      int j = i - 1;
      while (j >= 0 && degree[buf[j]] > keyDeg) {
        buf[j + 1] = buf[j];
        j--;
      }
      buf[j + 1] = key;
    }
  }

  /**
   * Replaces the slice of {@code edgeTypeName} in {@code csrPerType} with the same edges under the renumbering
   * {@code oldToNew}, remapping its edge property columns and mapping its backward positions to forward ones.
   * <p>
   * The backward slice is dropped first and rebuilt as the transpose of the new forward one, and the old forward slice
   * is released as soon as it is copied: the slice is held twice, never three or four times, while it is renumbered
   * (issue #11011).
   *
   * @param oldToNew oldId → newId permutation
   * @param newToOld newId → oldId permutation
   */
  static void reorderSlice(final Map<String, CSRAdjacencyIndex> csrPerType, final String edgeTypeName, final int[] oldToNew,
      final int[] newToOld, final Map<String, ColumnStore> edgeColumnStores, final Map<String, int[]> bwdToFwdMap) {
    final ColumnStore oldColumns = edgeColumnStores != null ? edgeColumnStores.get(edgeTypeName) : null;
    // Taken out of the map and read in a call of its own, so nothing references the old slice once it is copied
    final int[][] renumbered = renumberForward(csrPerType.remove(edgeTypeName), oldToNew, newToOld, oldColumns != null);
    final int[] newFwdOffsets = renumbered[0];
    final int[] newFwdNeighbors = renumbered[1];
    // Satellite array: tracks which old edge position each new position came from, to remap the edge properties
    int[] oldPosAtNewPos = renumbered[2];
    renumbered[2] = null;
    final int nodeCount = newFwdOffsets.length - 1;
    final int edgeCount = newFwdNeighbors.length;
    // Re-sort neighbor lists after ID translation, carrying satellite data along
    sortSlices(newFwdOffsets, newFwdNeighbors, nodeCount, oldPosAtNewPos);

    // Remap edge property ColumnStore if present using satellite array
    if (oldPosAtNewPos != null) {
      final ColumnStore newStore = new ColumnStore(edgeCount);
      for (final String colName : oldColumns.getPropertyNames()) {
        final Column oldCol = oldColumns.getColumn(colName);
        newStore.createColumn(colName, oldCol.getType());
        final Column newCol = newStore.getColumn(colName);
        // oldPosAtNewPos[newPos] = oldPos: copy old value at oldPos to newPos
        for (int newPos = 0; newPos < edgeCount; newPos++) {
          final int oldPos = oldPosAtNewPos[newPos];
          if (oldCol.isNull(oldPos))
            continue;
          switch (oldCol.getType()) {
          case INT:
            newCol.setInt(newPos, oldCol.getInt(oldPos));
            break;
          case LONG:
            newCol.setLong(newPos, oldCol.getLong(oldPos));
            break;
          case DOUBLE:
            newCol.setDouble(newPos, oldCol.getDouble(oldPos));
            break;
          case STRING:
            newCol.setString(newPos, oldCol.getString(oldPos));
            break;
          }
        }
      }
      edgeColumnStores.put(edgeTypeName, newStore);
      oldPosAtNewPos = null;
    }

    final int[] bwdToFwd = oldColumns != null ? new int[edgeCount] : null;
    csrPerType.put(edgeTypeName, transpose(newFwdOffsets, newFwdNeighbors, nodeCount, edgeCount, bwdToFwd));
    if (bwdToFwd != null)
      bwdToFwdMap.put(edgeTypeName, bwdToFwd);
  }

  /**
   * The forward slice of {@code oldCSR} under the renumbering: its offsets, its neighbours (translated, slices not sorted
   * yet) and, with {@code trackOldPositions}, the old position of the edge at each new position.
   */
  private static int[][] renumberForward(final CSRAdjacencyIndex oldCSR, final int[] oldToNew, final int[] newToOld,
      final boolean trackOldPositions) {
    final int nodeCount = oldCSR.getNodeCount();
    final int edgeCount = oldCSR.getEdgeCount();
    final int[] oldFwdOffsets = oldCSR.getForwardOffsets();
    final int[] oldFwdNeighbors = oldCSR.getForwardNeighbors();

    // Build new forward CSR: iterate in new ID order, copy old edges with translated IDs
    final int[] newFwdOffsets = new int[nodeCount + 1];
    for (int newId = 0; newId < nodeCount; newId++) {
      final int oldId = newToOld[newId];
      newFwdOffsets[newId + 1] = newFwdOffsets[newId] + (oldFwdOffsets[oldId + 1] - oldFwdOffsets[oldId]);
    }

    final int[] newFwdNeighbors = new int[edgeCount];
    final int[] oldPosAtNewPos = trackOldPositions && edgeCount > 0 ? new int[edgeCount] : null;
    for (int newId = 0; newId < nodeCount; newId++) {
      final int oldId = newToOld[newId];
      final int oldStart = oldFwdOffsets[oldId];
      final int oldEnd = oldFwdOffsets[oldId + 1];
      final int newStart = newFwdOffsets[newId];
      for (int j = oldStart; j < oldEnd; j++) {
        final int newPos = newStart + (j - oldStart);
        newFwdNeighbors[newPos] = oldToNew[oldFwdNeighbors[j]];
        if (oldPosAtNewPos != null)
          oldPosAtNewPos[newPos] = j;
      }
    }
    return new int[][] { newFwdOffsets, newFwdNeighbors, oldPosAtNewPos };
  }

  static long packRid(final RID rid) {
    return ((long) rid.getBucketId() << 32) | (rid.getPosition() & 0xFFFFFFFFL);
  }

  static RID unpackRid(final long packed) {
    final int bucketId = (int) (packed >>> 32);
    final long position = (int) packed; // sign-extend for lightweight edges (negative positions)
    return new RID(bucketId, position);
  }

  static Column.Type detectColumnType(final Object value) {
    if (value instanceof Integer || value instanceof Short || value instanceof Byte)
      return Column.Type.INT;
    if (value instanceof Long)
      return Column.Type.LONG;
    if (value instanceof Double || value instanceof Float)
      return Column.Type.DOUBLE;
    if (value instanceof String)
      return Column.Type.STRING;
    return null;
  }

  /**
   * What the scan collects for one edge type: the out-degree of every node and the targets in the order the scan met
   * them, with the edge properties in that same order when the view materializes them.
   */
  /**
   * Collects the out-edge entries of the vertex whose turn it is ({@link #sourceGlobalId}) into the per-type scans, as the
   * scanner hands them over: four numbers per entry, no RID unless an edge's properties or a test observer asks for one.
   */
  private final class OutEntrySink implements EdgeListScanner.EntryVisitor {
    private final NodeIdMapping                 mapping;
    private final int[]                         bucketToEdgeTypeIdx;
    private final TypeScan[]                    typeScans;
    private final int                           nodeCount;
    private final Map<String, Column.Type>      edgePropTypes;
    private final IntHashSet                    uncoveredEdgeBuckets;
    private final List<RID>                     scannedEdges;
    private final List<RID>                     scannedTargets;
    int                                         sourceGlobalId;
    boolean                                     uncoveredEdgesSeen;

    private OutEntrySink(final NodeIdMapping mapping, final int[] bucketToEdgeTypeIdx, final TypeScan[] typeScans, final int nodeCount,
        final Map<String, Column.Type> edgePropTypes, final IntHashSet uncoveredEdgeBuckets, final List<RID> scannedEdges,
        final List<RID> scannedTargets) {
      this.mapping = mapping;
      this.bucketToEdgeTypeIdx = bucketToEdgeTypeIdx;
      this.typeScans = typeScans;
      this.nodeCount = nodeCount;
      this.edgePropTypes = edgePropTypes;
      this.uncoveredEdgeBuckets = uncoveredEdgeBuckets;
      this.scannedEdges = scannedEdges;
      this.scannedTargets = scannedTargets;
    }

    @Override
    public void visit(final int edgeBucketId, final long edgePosition, final int vertexBucketId, final long vertexPosition) {
      final int edgeTypeIdx = edgeBucketId >= 0 && edgeBucketId < bucketToEdgeTypeIdx.length ? bucketToEdgeTypeIdx[edgeBucketId] : -1;
      if (edgeTypeIdx < 0) {
        // AN EDGE OF A TYPE THE VIEW DOES NOT MATERIALIZE, LIGHTWEIGHT ONES INCLUDED: NO RECORD COUNT CAN SAY THAT
        uncoveredEdgesSeen = true;
        uncoveredEdgeBuckets.add(edgeBucketId);
        return;
      }
      final int targetGlobalId = mapping.getGlobalId(vertexBucketId, vertexPosition);
      if (targetGlobalId < 0)
        return;

      TypeScan typeScan = typeScans[edgeTypeIdx];
      if (typeScan == null)
        typeScans[edgeTypeIdx] = typeScan = new TypeScan(nodeCount, edgePropTypes);
      typeScan.outDegrees[sourceGlobalId]++;
      typeScan.targets.add(targetGlobalId);
      if (scannedEdges != null) {
        scannedEdges.add(new RID(edgeBucketId, edgePosition));
        scannedTargets.add(new RID(vertexBucketId, vertexPosition));
      }

      // Extract edge properties inline — page is warm from linked list traversal
      if (typeScan.edgeProperties != null) {
        final Map<String, GrowingPropertyArray> propArrays = typeScan.edgeProperties;
        if (edgePosition >= 0) {
          try {
            final Document edgeDoc = (Document) database.lookupByRID(new RID(edgeBucketId, edgePosition), true);
            for (final Map.Entry<String, Column.Type> pt : edgePropTypes.entrySet()) {
              final Object value = edgeDoc.get(pt.getKey());
              propArrays.get(pt.getKey()).add(value);
            }
          } catch (final RecordNotFoundException e) {
            for (final GrowingPropertyArray arr : propArrays.values())
              arr.addNull();
          }
        } else {
          // Lightweight edge — no properties
          for (final GrowingPropertyArray arr : propArrays.values())
            arr.addNull();
        }
      }
    }
  }

  static final class TypeScan {
    int[]                                    outDegrees;
    final IntChunks                          targets = new IntChunks();
    final Map<String, GrowingPropertyArray> edgeProperties;

    TypeScan(final int nodeCount, final Map<String, Column.Type> edgePropTypes) {
      this.outDegrees = new int[nodeCount];
      if (edgePropTypes != null) {
        edgeProperties = new HashMap<>();
        for (final Map.Entry<String, Column.Type> pt : edgePropTypes.entrySet())
          edgeProperties.put(pt.getKey(), new GrowingPropertyArray(pt.getValue()));
      } else
        edgeProperties = null;
    }
  }

  /**
   * An append-only list of ints held in blocks, so it grows without ever copying what it holds: a doubling array holds
   * its contents twice while it grows and up to twice its size once grown, which for the targets of tens of millions of
   * edges is the difference between fitting a heap and not (issue #11011). The first blocks are small, so an edge type
   * with a handful of edges costs a handful of ints; past {@link #MAX_BLOCK} every block is that size.
   */
  static final class IntChunks {
    static final int MAX_BLOCK = 1 << 16;

    private int[][] blocks = new int[8][];
    private int     blockCount;
    private int[]   current;
    private int     fill;
    private int     size;

    void add(final int value) {
      if (current == null || fill == current.length)
        nextBlock();
      current[fill++] = value;
      ++size;
    }

    int size() {
      return size;
    }

    private void nextBlock() {
      final int length = current == null ? 64 : Math.min(MAX_BLOCK, current.length << 1);
      if (blockCount == blocks.length)
        blocks = Arrays.copyOf(blocks, blockCount << 1);
      blocks[blockCount++] = current = new int[length];
      fill = 0;
    }

    /**
     * Moves the values into one array laid out as a CSR slice array: the scan met the nodes in {@code visitOrder}, each
     * contributing {@code offsets[u + 1] - offsets[u]} consecutive values, which go to {@code offsets[u]} onwards. Each
     * block is released once copied, so the values are held about once, not twice, while they move. With
     * {@code insertionPositions}, the position each value had in the list is written at the position it takes.
     * The list is empty afterward.
     */
    int[] drainInto(final int[] visitOrder, final int visitedCount, final int[] offsets, final int[] insertionPositions) {
      final int[] result = new int[size];
      int block = 0;
      int position = 0;
      int consumed = 0;
      for (int k = 0; k < visitedCount; k++) {
        final int node = visitOrder[k];
        int destination = offsets[node];
        int remaining = offsets[node + 1] - destination;
        if (insertionPositions != null)
          for (int r = 0; r < remaining; r++)
            insertionPositions[destination + r] = consumed + r;
        consumed += remaining;
        while (remaining > 0) {
          final int[] source = blocks[block];
          final int filled = block == blockCount - 1 ? fill : source.length;
          final int count = Math.min(filled - position, remaining);
          System.arraycopy(source, position, result, destination, count);
          position += count;
          destination += count;
          remaining -= count;
          if (position == filled) {
            blocks[block++] = null;
            position = 0;
          }
        }
      }
      blocks = new int[8][];
      blockCount = 0;
      current = null;
      fill = 0;
      size = 0;
      return result;
    }
  }

  /**
   * Result of CSR building. Edge properties (if configured) are fully materialized during build.
   */
  public static class CSRResult {
    private final Map<String, CSRAdjacencyIndex> csrPerType;
    private final NodeIdMapping                  mapping;
    private final ColumnStore[]                  bucketColumns;
    private final Map<String, ColumnStore>       edgeColumnStores;
    private final Map<String, int[]>             bwdToFwd;
    // SEE GraphAnalyticalView.Snapshot.uncoveredEdgeFreeAsOf (ISSUE #9915). -1: UNKNOWN, OR THE SCAN MET SUCH AN EDGE
    private       long                           uncoveredEdgeFreeAsOf = -1L;
    private       Set<String>                    scannedEdgeTypes;
    // SEE GraphAnalyticalView.Snapshot.uncoveredWritesMark AND uncoveredEdgeBuckets (ISSUE #10214)
    private       long                           uncoveredWritesMark   = -1L;
    private       IntHashSet                     uncoveredEdgeBuckets;
    // SEE GraphAnalyticalView.Snapshot.edgeTypeBuckets (ISSUE #12507)
    private       Map<String, int[]>             edgeTypeBuckets;

    public CSRResult(final Map<String, CSRAdjacencyIndex> csrPerType, final NodeIdMapping mapping,
        final ColumnStore[] bucketColumns) {
      this(csrPerType, mapping, bucketColumns, null, null);
    }

    public CSRResult(final Map<String, CSRAdjacencyIndex> csrPerType, final NodeIdMapping mapping,
        final ColumnStore[] bucketColumns, final Map<String, ColumnStore> edgeColumnStores,
        final Map<String, int[]> bwdToFwd) {
      this.csrPerType = csrPerType;
      this.mapping = mapping;
      this.bucketColumns = bucketColumns;
      this.edgeColumnStores = edgeColumnStores;
      this.bwdToFwd = bwdToFwd;
    }

    CSRResult withScanCoverage(final long uncoveredEdgeFreeAsOf, final Set<String> scannedEdgeTypes, final long uncoveredWritesMark,
        final IntHashSet uncoveredEdgeBuckets, final Map<String, int[]> edgeTypeBuckets) {
      this.uncoveredEdgeFreeAsOf = uncoveredEdgeFreeAsOf;
      this.scannedEdgeTypes = scannedEdgeTypes;
      this.uncoveredWritesMark = uncoveredWritesMark;
      this.uncoveredEdgeBuckets = uncoveredEdgeBuckets;
      this.edgeTypeBuckets = edgeTypeBuckets;
      return this;
    }

    long getUncoveredEdgeFreeAsOf() { return uncoveredEdgeFreeAsOf; }
    Set<String> getScannedEdgeTypes() { return scannedEdgeTypes; }
    Map<String, int[]> getEdgeTypeBuckets() { return edgeTypeBuckets; }
    long getUncoveredWritesMark() { return uncoveredWritesMark; }
    IntHashSet getUncoveredEdgeBuckets() { return uncoveredEdgeBuckets; }
    public Map<String, CSRAdjacencyIndex> getCsrPerType() { return csrPerType; }
    public NodeIdMapping getMapping() { return mapping; }
    public ColumnStore[] getBucketColumns() { return bucketColumns; }
    public Map<String, ColumnStore> getEdgeColumnStores() { return edgeColumnStores; }
    public Map<String, int[]> getBwdToFwd() { return bwdToFwd; }
  }

  /**
   * Growing typed array for collecting edge property values during Phase B.
   * Uses primitive arrays with doubling growth (like IntPairList) to avoid boxing.
   */
  static final class GrowingPropertyArray {
    private final Column.Type type;
    private int[]    intData;
    private long[]   longData;
    private double[] doubleData;
    private String[] stringData;
    private long[]   nullBitset;
    private int      count;
    private int      capacity;
    private boolean  lossy;

    GrowingPropertyArray(final Column.Type type) {
      this.type = type;
      this.capacity = 256;
      this.nullBitset = new long[(capacity + 63) >>> 6];
      Arrays.fill(nullBitset, ~0L); // all null initially
      switch (type) {
      case INT:
        intData = new int[capacity];
        break;
      case LONG:
        longData = new long[capacity];
        break;
      case DOUBLE:
        doubleData = new double[capacity];
        break;
      case STRING:
        stringData = new String[capacity];
        break;
      }
    }

    void add(final Object value) {
      if (count == capacity)
        grow();
      if (value != null) {
        switch (type) {
        case INT:
          if (value instanceof Number n) {
            final int stored = n.intValue();
            // a 2.5 stored as 2, a NaN as 0, a long past the int range as its low bits: the column would serve another weight
            if ((double) stored != n.doubleValue())
              lossy = true;
            intData[count] = stored;
            clearNull(count);
          }
          break;
        case LONG:
          if (value instanceof Number n) {
            final long stored = n.longValue();
            if ((double) stored != n.doubleValue())
              lossy = true;
            longData[count] = stored;
            clearNull(count);
          }
          break;
        case DOUBLE:
          if (value instanceof Number n) {
            doubleData[count] = n.doubleValue();
            clearNull(count);
          }
          break;
        case STRING:
          // the weight of a STRING column is the default one, so a number in it would be served as if the edge had none
          if (value instanceof Number)
            lossy = true;
          stringData[count] = value.toString();
          clearNull(count);
          break;
        }
      }
      count++;
    }

    /**
     * True when a value added to this array is one its column cannot hand back as the weight the edge record gives (issue #13188):
     * the column type is the one the edge types that declare the property have, and the edges of a type that does not declare it
     * hold whatever was written. A value that is not a number is not lossy: its slot stays empty and weighs the default, as the
     * record's does.
     */
    boolean isLossy() {
      return lossy;
    }

    void addNull() {
      if (count == capacity)
        grow();
      count++; // null bit already set
    }

    boolean isNull(final int idx) {
      return (nullBitset[idx >>> 6] & (1L << (idx & 63))) != 0;
    }

    int getInt(final int idx) { return intData[idx]; }
    long getLong(final int idx) { return longData[idx]; }
    double getDouble(final int idx) { return doubleData[idx]; }
    String getString(final int idx) { return stringData[idx]; }

    private void clearNull(final int idx) {
      nullBitset[idx >>> 6] &= ~(1L << (idx & 63));
    }

    private void grow() {
      final int newCap = capacity * 2;
      nullBitset = Arrays.copyOf(nullBitset, (newCap + 63) >>> 6);
      // Set new bits to null
      for (int i = (capacity + 63) >>> 6; i < nullBitset.length; i++)
        nullBitset[i] = ~0L;
      switch (type) {
      case INT:
        intData = Arrays.copyOf(intData, newCap);
        break;
      case LONG:
        longData = Arrays.copyOf(longData, newCap);
        break;
      case DOUBLE:
        doubleData = Arrays.copyOf(doubleData, newCap);
        break;
      case STRING:
        stringData = Arrays.copyOf(stringData, newCap);
        break;
      }
      capacity = newCap;
    }
  }
}
