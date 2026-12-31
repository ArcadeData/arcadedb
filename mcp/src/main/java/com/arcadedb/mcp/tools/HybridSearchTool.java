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
package com.arcadedb.mcp.tools;

import com.arcadedb.database.Database;
import com.arcadedb.mcp.MCPConfiguration;
import com.arcadedb.mcp.MCPDispatcher;
import com.arcadedb.mcp.MCPRefusalException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.query.search.HybridSearch;
import com.arcadedb.query.search.SearchEvidence;
import com.arcadedb.query.search.SearchScope;
import com.arcadedb.query.search.VectorLeg;

/**
 * MCP {@code hybrid_search} tool: the MCP-shaped wrapper - tool schema, read permission, database resolution -
 * around {@link HybridSearch}, which the HTTP and gRPC hybrid surfaces call too.
 */
public class HybridSearchTool {
  public static final int LEG_OVERFETCH      = HybridSearch.LEG_OVERFETCH;
  public static final int MAX_LEG_CANDIDATES = HybridSearch.MAX_LEG_CANDIDATES;
  public static final int MAX_SEEDS          = HybridSearch.MAX_SEEDS;
  public static final int MAX_EXPANSION      = HybridSearch.MAX_EXPANSION;
  public static final int MAX_DEPTH          = HybridSearch.MAX_DEPTH;

  public static JSONObject getDefinition() {
    return new JSONObject()
        .put("name", "hybrid_search")
        .put("annotations", MCPToolUtils.annotations("Hybrid search", true, false, true, false))
        .put("description",
            """
            Retrieve records by fusing a vector search, an optional full-text search, and an optional \
            graph expansion into one ranked list. The expansion walks outward from the records the other \
            legs found, so a neighbor of a strong match can itself rank. Supply 'fulltextIndexName' with \
            'fulltextQuery' to add the full-text leg, and 'expand' to add the graph leg; with neither, \
            this returns a plain vector search and reports fused=false. Graph expansion is rank-only, so \
            it requires fusionStrategy RRF. Depth is capped at 3 hops server-side. Each result names the \
            legs it came from in 'sources', and expansion-sourced results carry 'depth' and the 'path' \
            back to their seed. Embedding generation is not performed by ArcadeDB.""")
        .put("inputSchema", new JSONObject()
            .put("type", "object")
            .put("properties", new JSONObject()
                .put("database", new JSONObject()
                    .put("type", "string")
                    .put("description", "The name of the database to search"))
                .put("vectorIndexName", new JSONObject()
                    .put("type", "string")
                    .put("description", "Name of an LSM_VECTOR or LSM_SPARSE_VECTOR index"))
                .put("queryVector", new JSONObject()
                    .put("type", "array")
                    .put("items", new JSONObject().put("type", "number"))
                    .put("description",
                        "Dense query vector, or sparse weights corresponding to queryIndices when sparse=true"))
                .put("queryIndices", new JSONObject()
                    .put("type", "array")
                    .put("items", new JSONObject().put("type", "integer").put("minimum", 0))
                    .put("description",
                        "Sparse dimension ids corresponding to queryVector weights; omit to use queryVector positions"))
                .put("k", new JSONObject()
                    .put("type", "integer")
                    .put("minimum", 1)
                    .put("maximum", VectorLeg.MAX_K)
                    .put("default", VectorLeg.DEFAULT_K)
                    .put("description", "Maximum number of results to return after fusion"))
                .put("efSearch", new JSONObject()
                    .put("type", "integer")
                    .put("minimum", 1)
                    .put("maximum", VectorLeg.MAX_EF_SEARCH)
                    .put("description",
                        "Dense-index search beam width; higher values improve recall at higher cost (maximum: "
                            + VectorLeg.MAX_EF_SEARCH + ")"))
                .put("filter", new JSONObject()
                    .put("type", "string")
                    .put("description",
                        "Optional read-only SQL WHERE predicate applied to the vector leg's bounded candidate set"))
                .put("sparse", new JSONObject()
                    .put("type", "boolean")
                    .put("default", false)
                    .put("description", "Use vector.sparseNeighbors against an LSM_SPARSE_VECTOR index"))
                .put("fulltextIndexName", new JSONObject()
                    .put("type", "string")
                    .put("description",
                        "Name of the full-text index, e.g. 'Article[content]'. Must be given together with fulltextQuery"))
                .put("fulltextQuery", new JSONObject()
                    .put("type", "string")
                    .put("description",
                        "Full-text query for the second leg. Must be given together with fulltextIndexName"))
                .put("expand", new JSONObject()
                    .put("type", "object")
                    .put("description", "Graph expansion leg, seeded from the records the other legs found")
                    .put("properties", new JSONObject()
                        .put("edgeTypes", new JSONObject()
                            .put("type", "array")
                            .put("items", new JSONObject().put("type", "string"))
                            .put("description", "Edge types to traverse; omit to traverse every edge type"))
                        .put("direction", new JSONObject()
                            .put("type", "string")
                            .put("enum", new JSONArray().put("out").put("in").put("both"))
                            .put("default", "out")
                            .put("description", "Traversal direction"))
                        .put("maxDepth", new JSONObject()
                            .put("type", "integer")
                            .put("minimum", 1)
                            .put("maximum", MAX_DEPTH)
                            .put("default", 1)
                            .put("description", "Hops to walk; capped at " + MAX_DEPTH + " server-side"))))
                .put("fusionStrategy", new JSONObject()
                    .put("type", "string")
                    .put("enum", new JSONArray().put("RRF").put("DBSF").put("LINEAR"))
                    .put("default", "RRF")
                    .put("description",
                        "Fusion strategy. DBSF and LINEAR need a score on every row, so neither can be combined "
                            + "with the rank-only expansion leg"))
                .put("weights", new JSONObject()
                    .put("type", "object")
                    .put("description",
                        "Per-leg fusion weights. The expansion leg defaults to 0.5 because an arbitrary neighbor "
                            + "should not outrank a direct match. A weight naming a leg the request does not ask for "
                            + "is rejected; a weight for a leg that runs but matches nothing has no effect, and that "
                            + "leg's zero row count is reported under 'legs'.")
                    .put("properties", new JSONObject()
                        .put("vector", new JSONObject().put("type", "number").put("default", 1.0))
                        .put("fulltext", new JSONObject().put("type", "number").put("default", 1.0))
                        .put("expand", new JSONObject().put("type", "number").put("default", 0.5))))
                .put("scope", scopeSchema())
                .put("evidence", evidenceSchema()))
            .put("required", new JSONArray().put("database").put("vectorIndexName").put("queryVector").put("k")));
  }

  private static JSONObject scopeSchema() {
    return new JSONObject()
        .put("type", "object")
        .put("description",
            "Rank only the records a walk from a starting vertex reaches, so a small account is never starved by larger ones whose "
                + "records happen to rank higher. The scope is decided first and exactly, intersected with what the caller may read, "
                + "and every leg ranks only inside it: the vector index tests it on each candidate, the full-text leg drops what is "
                + "outside before scoring, and the expansion keeps only neighbors, and paths, inside it. The vector and full-text "
                + "indexes must be on the same type. A scope that reaches more than maxRecords is refused, never cut short; a scope "
                + "that reaches nothing returns no hits. Membership is exact; the ranking of a large scope by an approximate index is not")
        .put("properties", new JSONObject()
            .put("from", new JSONObject()
                .put("type", "object")
                .put("description",
                    "Where the walk starts: a record id, or a type and the key of an index on it. Give one or the other")
                .put("properties", new JSONObject()
                    .put("rid", new JSONObject().put("type", "string").put("description", "A record id such as #12:0"))
                    .put("type", new JSONObject().put("type", "string").put("description", "A vertex type name"))
                    .put("key", new JSONObject().put("type", "object")
                        .put("description", "property:value pairs of an index on the type, e.g. {\"name\": \"Northstar\"}"))))
            .put("path", new JSONObject()
                .put("type", "array")
                .put("minItems", 1)
                .put("maxItems", SearchScope.MAX_STEPS)
                .put("description", "The hops of the walk, in order. The scope is the set of vertices at its end")
                .put("items", new JSONObject()
                    .put("type", "object")
                    .put("properties", new JSONObject()
                        .put("edgeType", new JSONObject().put("type", "string").put("description", "An edge type name"))
                        .put("direction", new JSONObject()
                            .put("type", "string")
                            .put("enum", new JSONArray(HybridSearch.EXPAND_DIRECTIONS))
                            .put("default", HybridSearch.DIRECTION_OUT)))
                    .put("required", new JSONArray().put("edgeType"))))
            .put("maxRecords", new JSONObject()
                .put("type", "integer")
                .put("minimum", 1)
                .put("maximum", SearchScope.MAX_RECORDS)
                .put("default", SearchScope.MAX_RECORDS)
                .put("description", "The most records any step of the walk may reach before the scope is refused")))
        .put("required", new JSONArray().put("from").put("path"));
  }

  private static JSONObject evidenceSchema() {
    return new JSONObject()
        .put("type", "object")
        .put("description",
            "Return the passages the hits let an answer cite, numbered, with the source and revision each came from. Name where your "
                + "graph keeps them; the response then carries 'evidence' (numbered passages, each with a ready-to-use 'citation' "
                + "line), 'evidenceTruncated', and on each hit the number of its passage. A hit with no passage, no source, more than "
                + "one source or a source the caller may not read gets no number. Passages of one source and revision with the same "
                + "text are one piece of evidence. When no hit has a number the response says 'abstain': answer that the database "
                + "does not contain the answer. Cite only numbers the response carries, and check a draft with check_citations")
        .put("properties", new JSONObject()
            .put("text", new JSONObject().put("type", "string").put("description", "The property of a hit that holds the passage"))
            .put("section", new JSONObject().put("type", "string")
                .put("description", "Optional property of a hit that says where in the source the passage is"))
            .put("source", new JSONObject()
                .put("type", "object")
                .put("description",
                    "Where the source's name and revision are read: off the document one edge away from the hit, or, without "
                        + "edgeType, off the hit itself")
                .put("properties", new JSONObject()
                    .put("edgeType", new JSONObject().put("type", "string")
                        .put("description", "The edge type from the hit to its one source document"))
                    .put("direction", new JSONObject()
                        .put("type", "string")
                        .put("enum", new JSONArray(HybridSearch.EXPAND_DIRECTIONS))
                        .put("default", HybridSearch.DIRECTION_OUT))
                    .put("title", new JSONObject().put("type", "string").put("description", "The property that names the source"))
                    .put("revision", new JSONObject().put("type", "string")
                        .put("description", "Optional property that holds the source's revision")))
                .put("required", new JSONArray().put("title")))
            .put("maxChars", new JSONObject()
                .put("type", "integer")
                .put("minimum", 1)
                .put("maximum", SearchEvidence.MAX_CHARS)
                .put("default", SearchEvidence.DEFAULT_MAX_CHARS)
                .put("description", "Bound on the total passage text; passages that do not fit are not numbered"))
            .put("maxPassageChars", new JSONObject()
                .put("type", "integer")
                .put("minimum", 1)
                .put("maximum", SearchEvidence.MAX_PASSAGE_CHARS)
                .put("default", SearchEvidence.DEFAULT_MAX_PASSAGE_CHARS)
                .put("description", "Bound on one passage's text; a longer one is cut and marked textTruncated")))
        .put("required", new JSONArray().put("text").put("source"));
  }

  /**
   * Rows each retrieval leg fetches before fusion, delegated to {@link HybridSearch#legLimit(int)} so the tool
   * and the shared implementation cannot disagree about the over-fetch.
   */
  public static int legLimit(final int k) {
    return HybridSearch.legLimit(k);
  }

  /** Charges the answer only while it is built: for a caller that does not keep it accounted while it is sent. */
  public static JSONObject execute(final ArcadeDBServer server, final ServerSecurityUser user, final JSONObject args,
      final MCPConfiguration config) {
    try (final ResponseHeap heap = new ResponseHeap(MCPDispatcher.HEAP_OPERATION)) {
      return execute(server, user, args, config, heap);
    }
  }

  /**
   * @param heap what the answer is charged to while it is built, until the caller has sent it
   */
  public static JSONObject execute(final ArcadeDBServer server, final ServerSecurityUser user, final JSONObject args,
      final MCPConfiguration config, final ResponseHeap heap) {
    if (!config.isAllowReads())
      throw new MCPRefusalException("Read operations are not allowed by MCP configuration");

    final String databaseName = MCPToolUtils.requireString(args, "database");
    // Argument faults are reported before the database is resolved, so a malformed request reads the same
    // whether or not the database also resolves, and a rejected request does no I/O. The validator touches no schema,
    // so what it refuses is the MCP layer's to answer in every mode (issue #9772).
    MCPToolUtils.validateArguments(() -> HybridSearch.validateArguments(args));

    final MCPToolUtils.DatabaseAccess access = MCPToolUtils.resolveDatabase(
        server, user, databaseName, config, MCPToolUtils.RequiredAccess.READ);
    final Database database = access.database();

    // The one fault of the request that takes the index to see: a query of all zeros against a COSINE index. The check
    // raises that refusal only, which names no schema object; every other refusal of the search stays the engine's (issue #15496)
    MCPToolUtils.validateArguments(() -> VectorLeg.validateQueryAgainstIndex(database, args, "vectorIndexName"));

    return HybridSearch.search(database, args, heap.encodingBudget(database));
  }
}
