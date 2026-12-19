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
package com.arcadedb.server.http.handler.openapi;

import com.arcadedb.query.search.FullTextQuery;
import com.arcadedb.query.search.HybridSearch;
import com.arcadedb.query.search.SearchEvidence;
import com.arcadedb.query.search.SearchScope;
import com.arcadedb.query.search.VectorLeg;
import com.arcadedb.schema.FullTextIndexMetadata;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;

import java.math.BigDecimal;
import java.util.List;

/**
 * Documents the vector, hybrid and full-text retrieval routes added by issue #7306.
 * <p>
 * Every bound advertised here is read from the implementation constants rather than written out, so the
 * document and the enforcement cannot drift: {@link VectorLeg#MAX_K}, {@link VectorLeg#MAX_EF_SEARCH},
 * {@link FullTextQuery#MAX_LIMIT} and the {@link HybridSearch} expansion caps are the same values the MCP tool
 * schemas advertise and the gRPC RPCs enforce.
 * <p>
 * The closed VALUE SETS are read the same way, for the same reason (issue #7579). {@code fusionStrategy},
 * {@code expand.direction}, a fused hit's {@code sources} and the full-text {@code similarity} are each a fixed
 * vocabulary the server enforces, and each used to be a bare {@code string} whose members appeared only in the
 * description - so a generated client got a {@code String} where it could have had an enum, and a typo was a 400
 * from the server rather than a compile error in the caller. They come from {@link HybridSearch#FUSION_STRATEGIES},
 * {@link HybridSearch#EXPAND_DIRECTIONS}, {@link HybridSearch#LEG_NAMES} and
 * {@link FullTextIndexMetadata#SIMILARITIES}.
 */
public class VectorApiSpec implements OpenApiContributor {

  @Override
  public void contribute(final OpenAPI openAPI) {
    openAPI.getPaths().addPathItem("/api/v1/vector/{database}/search", createSearchPath());
    openAPI.getPaths().addPathItem("/api/v1/vector/{database}/hybrid", createHybridPath());
    openAPI.getPaths().addPathItem("/api/v1/vector/{database}/fulltext", createFullTextPath());

    openAPI.getComponents().addSchemas("VectorSearchRequest", createSearchRequestSchema());
    openAPI.getComponents().addSchemas("VectorSearchResponse", createSearchResponseSchema());
    openAPI.getComponents().addSchemas("HybridSearchRequest", createHybridRequestSchema());
    openAPI.getComponents().addSchemas("HybridSearchResponse", createHybridResponseSchema());
    openAPI.getComponents().addSchemas("FullTextSearchRequest", createFullTextRequestSchema());
    openAPI.getComponents().addSchemas("FullTextSearchResponse", createFullTextResponseSchema());
  }

  private PathItem createSearchPath() {
    final Operation post = SpecBuilders.operation("vectorSearch", "Vector",
        "kNN search over a vector index",
        """
            Returns the nearest neighbors of a pre-computed query vector in a dense LSM_VECTOR or sparse \
            LSM_SPARSE_VECTOR index. ArcadeDB does not generate embeddings: the caller supplies the vector.

            Dense results expose a 'distance' (lower is better); sparse results expose a 'score' (higher is \
            better), and 'scoring' names which of the two the response carries. A filtered search inspects a \
            bounded candidate window whose size is reported as 'candidateLimit', so 'truncated' means the \
            window was filled and more matches may exist - raise 'k' to see them.""");
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.addParametersItem(SpecBuilders.sessionHeaderParam());
    post.setRequestBody(SpecBuilders.jsonBody("Vector search request", "VectorSearchRequest", true));
    post.setResponses(vectorResponses(SpecBuilders.jsonResponse(
        "Ranked neighbors, nearest first", "VectorSearchResponse")));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createHybridPath() {
    final Operation post = SpecBuilders.operation("hybridSearch", "Vector",
        "Fused vector, full-text and graph-expansion search",
        """
            Fuses a vector retrieval leg, an optional full-text retrieval leg and an optional depth-limited \
            graph expansion leg into one ranked list, using the engine's own vector.fuse rather than a \
            re-implementation.

            Fusion needs at least two sources. A request naming only the vector leg reports 'fused': false and \
            returns that leg's native distance or score rather than a fabricated fused one. The expansion leg \
            is ranked by traversal order and carries no score, so it can only be fused with the RRF \
            strategy.""");
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.addParametersItem(SpecBuilders.sessionHeaderParam());
    post.setRequestBody(SpecBuilders.jsonBody("Hybrid search request", "HybridSearchRequest", true));
    post.setResponses(vectorResponses(SpecBuilders.jsonResponse(
        "Fused results, best first, each naming the legs it came from", "HybridSearchResponse")));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createFullTextPath() {
    final Operation post = SpecBuilders.operation("fullTextSearch", "Vector",
        "Full-text search over a FULL_TEXT index",
        """
            Runs a Lucene-syntax query against an ArcadeDB FULL_TEXT index and returns the matching documents \
            ranked by score, highest first.

            Address the index either by 'indexName', or by 'typeName' with optional 'properties'; 'indexName' \
            wins when both are supplied. Because the limit is pushed down per bucket, a hit deleted between \
            the index scan and the record load is skipped rather than back-filled, so a search can \
            legitimately return fewer than 'limit' results.""");
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.addParametersItem(SpecBuilders.sessionHeaderParam());
    post.setRequestBody(SpecBuilders.jsonBody("Full-text search request", "FullTextSearchRequest", true));
    post.setResponses(vectorResponses(SpecBuilders.jsonResponse(
        "Matching documents, highest score first", "FullTextSearchResponse")));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  /**
   * The status codes every search route can answer with. 400 is the interesting one: every bound below is
   * enforced server-side and reported as a client error naming the argument, so a caller never has to guess
   * which limit it crossed.
   */
  private ApiResponses vectorResponses(final ApiResponse success) {
    // These three routes extend DatabaseAbstractHandler with requiresTransaction() false and no override of
    // rejectsUnresolvableSession(), so they honour the session header and DEGRADE on one they cannot resolve,
    // exactly as GET /query and the time-series reads do. The document said nothing about any of it, which
    // reads to a client generator as "this route has nothing to do with transactions" - and left the one signal
    // that says an answer came from outside the caller's transaction invisible here (issue #7714,
    // code review on PR #7730).
    success.addHeaderObject(SpecBuilders.SESSION_HEADER, SpecBuilders.sessionEchoHeader());
    success.addHeaderObject(SpecBuilders.SESSION_EXPIRED_HEADER, SpecBuilders.sessionExpiredHeader());

    final ApiResponses responses = SpecBuilders.standardResponses("200", success,
        "400", "401", "403", "404", "500");
    responses.addApiResponse("404", SpecBuilders.errorResponse(SpecBuilders.READ_STALE_SESSION_DESCRIPTION));
    return responses;
  }

  private Schema<?> createSearchRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("kNN search over a dense or sparse vector index");
    schema.addProperty("indexName", SpecBuilders.string("Name of an LSM_VECTOR or LSM_SPARSE_VECTOR index"));
    schema.addProperty("queryVector", SpecBuilders.arrayOf(SpecBuilders.number(null),
        "Dense query vector, or the sparse weights matching 'queryIndices' when sparse is true"));
    schema.addProperty("queryIndices", SpecBuilders.arrayOf(SpecBuilders.integer(null),
        "Sparse dimension ids matching the 'queryVector' weights; omit to use the vector's own positions. Requires sparse=true"));
    schema.addProperty("k", boundedInteger("Maximum number of results to return", 1, VectorLeg.MAX_K, VectorLeg.DEFAULT_K));
    schema.addProperty("efSearch", boundedInteger(
        "Dense-index search beam width: higher values improve recall at higher cost. Rejected for a sparse index",
        1, VectorLeg.MAX_EF_SEARCH, null));
    schema.addProperty("filter", SpecBuilders.string("""
        Optional read-only SQL WHERE predicate applied to a bounded candidate set. Evaluated against each \
        expanded neighbor row, where record properties are flattened and @rid, @type, record, plus distance \
        (dense) or score (sparse) are available. At most """ + VectorLeg.MAX_FILTER_EXPRESSION + " characters."));
    schema.addProperty("sparse", SpecBuilders.bool("Search an LSM_SPARSE_VECTOR index instead of a dense one"));
    // k is optional: VectorSearch.validateArguments defaults an absent one to VectorLeg.DEFAULT_K.
    schema.setRequired(List.of("indexName", "queryVector"));
    return schema;
  }

  private Schema<?> createSearchResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Ranked neighbors of the query vector");
    schema.addProperty("indexName", SpecBuilders.string("Index that was searched"));
    schema.addProperty("sparse", SpecBuilders.bool("Whether the sparse path was taken"));
    schema.addProperty("scoring", SpecBuilders.string("""
        Which direction is better and how it was computed, e.g. 'distance_lower_is_better:COSINE' or \
        'score_higher_is_better:dot_product'. Read it rather than assuming, because the two paths rank in \
        opposite directions."""));
    schema.addProperty("candidateLimit", SpecBuilders.integer(
        "Size of the candidate window the search inspected, which a filter over-fetches into"));
    schema.addProperty("truncated", SpecBuilders.bool("""
        True when the result window was filled, so further matches may exist. False for a short result: the \
        search already returned every match it could find within 'candidateLimit'."""));
    schema.addProperty("count", SpecBuilders.integer("Number of results returned"));
    schema.addProperty("results", SpecBuilders.arrayOf(hitSchema(), "Hits, nearest or highest-scoring first"));
    // Every one of these is written unconditionally by VectorSearch.search, so a client that has to null-check
    // them is null-checking a case the server cannot produce. 'results' is an empty array on a search that
    // matched nothing, not an absent field.
    schema.setRequired(List.of("indexName", "sparse", "scoring", "candidateLimit", "truncated", "count", "results"));
    return schema;
  }

  private Schema<?> createHybridRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Fused vector, full-text and graph-expansion search");
    schema.addProperty("vectorIndexName", SpecBuilders.string("Name of an LSM_VECTOR or LSM_SPARSE_VECTOR index"));
    schema.addProperty("queryVector", SpecBuilders.arrayOf(SpecBuilders.number(null), "Query vector for the vector leg"));
    schema.addProperty("queryIndices", SpecBuilders.arrayOf(SpecBuilders.integer(null),
        "Sparse dimension ids matching the 'queryVector' weights. Requires sparse=true"));
    schema.addProperty("k", boundedInteger("Maximum number of fused results to return", 1, VectorLeg.MAX_K,
        VectorLeg.DEFAULT_K));
    schema.addProperty("efSearch", boundedInteger("Dense-index search beam width", 1, VectorLeg.MAX_EF_SEARCH, null));
    schema.addProperty("sparse", SpecBuilders.bool("Use the sparse vector path"));
    schema.addProperty("filter", SpecBuilders.string(
        "Optional read-only SQL WHERE predicate applied to the vector leg's candidate window"));
    schema.addProperty("fulltextQuery", SpecBuilders.string("""
        Lucene-syntax query for the full-text leg. Goes together with 'fulltextIndexName': half a leg is \
        refused rather than silently dropped. Omit both to search without a full-text leg."""));
    schema.addProperty("fulltextIndexName", SpecBuilders.string(
        "Full-text index the full-text leg searches. Required whenever 'fulltextQuery' is given, and refused without it"));
    schema.addProperty("fusionStrategy", enumString(
        "How the legs are combined. Matched case-insensitively on input and echoed upper-cased. Only "
            + HybridSearch.STRATEGY_RRF + " can consume the graph expansion leg, which is ranked by traversal "
            + "order and carries no score, so naming another strategy alongside 'expand' is refused. Defaults to "
            + HybridSearch.STRATEGY_RRF + " when omitted",
        HybridSearch.FUSION_STRATEGIES));
    schema.addProperty("weights", weightsSchema());

    final Schema<Object> expand = SpecBuilders.object("""
        Optional graph expansion leg, seeded from the union of the retrieval legs and ranked by breadth-first \
        discovery order.""");
    expand.addProperty("edgeTypes", SpecBuilders.arrayOf(SpecBuilders.string(null), "Edge types to walk"));
    expand.addProperty("direction", enumString("Which way to walk the edges. Defaults to '"
        + HybridSearch.DIRECTION_OUT + "'", HybridSearch.EXPAND_DIRECTIONS));
    expand.addProperty("maxDepth", boundedInteger("Hops to walk from a seed", 1, HybridSearch.MAX_DEPTH, 1));
    schema.addProperty("expand", expand);
    schema.addProperty("scope", scopeRequestSchema());
    schema.addProperty("evidence", evidenceRequestSchema());

    // k is optional here too, defaulted by HybridSearch.validateArguments to VectorLeg.DEFAULT_K.
    schema.setRequired(List.of("vectorIndexName", "queryVector"));
    return schema;
  }

  private Schema<?> createHybridResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Fused results and per-leg accounting");
    schema.addProperty("vectorIndexName", SpecBuilders.string("Vector index that was searched"));
    schema.addProperty("fulltextIndexName", SpecBuilders.string(
        "Full-text index that was searched, present whenever the full-text leg ran - including when it matched nothing"));
    schema.addProperty("sparse", SpecBuilders.bool("Whether the vector leg took the sparse path"));
    schema.addProperty("scoring", SpecBuilders.string("Scoring direction of the vector leg"));
    schema.addProperty("legs", legsSchema());
    schema.addProperty("fused", SpecBuilders.bool("""
        False when only one leg produced rows: fusion needs at least two sources, so the response carries that \
        leg's native distance or score instead of a fused one."""));
    schema.addProperty("fusionStrategy", enumString(
        "Strategy actually applied, upper-cased; absent when 'fused' is false", HybridSearch.FUSION_STRATEGIES));
    schema.addProperty("truncated", SpecBuilders.bool("True when the result window was filled"));
    schema.addProperty("count", SpecBuilders.integer("Number of results returned"));
    schema.addProperty("results", SpecBuilders.arrayOf(fusedHitSchema(), "Fused hits, best first"));
    schema.addProperty("evidence", SpecBuilders.arrayOf(evidencePassageSchema(), """
        The numbered passages the hits let an answer cite, in rank order. Present when the request carried 'evidence'; \
        empty when no hit had a passage and exactly one readable source."""));
    schema.addProperty("evidenceTruncated", SpecBuilders.bool("""
        True when a passage did not fit the 'evidence.maxChars' budget, so the passages after it are not numbered. \
        Present when the request carried 'evidence'."""));
    schema.addProperty("abstain", SpecBuilders.bool("""
        True when the request carried 'evidence' and no passage could be numbered: there is nothing to cite, and an \
        answer should say the database does not contain it. Absent otherwise."""));
    final Schema<Object> scope = SpecBuilders.object("""
        What the request's 'scope' reached. Present when the request carried 'scope'. Not one of 'legs': the scope ranks \
        nothing, it is the set every leg ranked inside.""");
    scope.addProperty("count", SpecBuilders.integer("Records in the scope: what the legs were allowed to return"));
    scope.setRequired(List.of("count"));
    schema.addProperty("scope", scope);
    // 'fulltextIndexName' and 'fusionStrategy' are the two fields this response genuinely may omit - the first
    // when no full-text leg ran, the second when fusion did not happen - so they stay optional. Everything else
    // is written on both the fused and the unfused branch.
    schema.setRequired(
        List.of("vectorIndexName", "sparse", "scoring", "legs", "fused", "truncated", "count", "results"));
    return schema;
  }

  /**
   * The per-leg weights. Spelled out rather than left an untyped map because {@code HybridSearch.validateWeights}
   * accepts exactly these three keys and refuses any other outright, so a generated client can reject locally
   * what the server would reject remotely - the same contract {@link #boundedInteger} carries for the numbers.
   */
  private Schema<?> weightsSchema() {
    final Schema<Object> weights = SpecBuilders.object("""
        Per-leg weight applied to every rank contribution. The only accepted keys are 'vector', 'fulltext' and \
        'expand', and a weight for a leg the request does not ask for is refused rather than ignored.""");
    weights.addProperty("vector", weight("Weight of the vector leg", 1.0f));
    weights.addProperty("fulltext", weight(
        "Weight of the full-text leg. Refused unless the request also carries 'fulltextQuery'/'fulltextIndexName'",
        1.0f));
    weights.addProperty("expand", weight(
        "Weight of the graph expansion leg. Refused unless the request also carries 'expand'", 0.5f));
    weights.setAdditionalProperties(Boolean.FALSE);
    return weights;
  }

  /** One leg weight: a finite number that is not negative, carrying the fallback the server applies. */
  private Schema<?> weight(final String description, final float defaultValue) {
    final Schema<Number> schema = SpecBuilders.number(description);
    schema.setMinimum(BigDecimal.ZERO);
    schema.setDefault(defaultValue);
    return schema;
  }

  /**
   * The per-leg accounting. A fixed set of counters rather than an open map, so a client reads
   * {@code legs.expand.seedsTruncated} through its own type instead of through an untyped lookup.
   */
  private Schema<?> legsSchema() {
    final Schema<Object> legs = SpecBuilders.object("""
        Per-leg accounting: how many rows each leg contributed, and whether the expansion hit its seed or \
        fan-out cap.""");

    final Schema<Object> vector = SpecBuilders.object("The vector leg, which every hybrid search runs");
    vector.addProperty("count", SpecBuilders.integer("Rows the vector leg contributed to fusion"));
    vector.setRequired(List.of("count"));

    final Schema<Object> fullText = SpecBuilders.object(
        "The full-text leg, present whenever it ran - including when it matched nothing");
    fullText.addProperty("indexName", SpecBuilders.string("Full-text index that was searched"));
    fullText.addProperty("similarity", enumString("Similarity function that index scores with",
        FullTextIndexMetadata.SIMILARITIES));
    fullText.addProperty("count", SpecBuilders.integer("Rows the full-text leg contributed to fusion"));
    // Each sub-object is written as one expression, so a leg that is present is present whole: there is no
    // state in which 'fulltext' exists without its index name. Same for 'expand' below.
    fullText.setRequired(List.of("indexName", "similarity", "count"));

    final Schema<Object> expand = SpecBuilders.object(
        "The graph expansion leg, present whenever the request carried 'expand'");
    expand.addProperty("direction", enumString("Direction walked, echoed from the request",
        HybridSearch.EXPAND_DIRECTIONS));
    expand.addProperty("edgeTypes", SpecBuilders.arrayOf(SpecBuilders.string(null),
        "Edge types walked; empty when the request named none, which walks them all"));
    expand.addProperty("maxDepth", SpecBuilders.integer("Hops walked from a seed"));
    expand.addProperty("truncated", SpecBuilders.bool("True when the expansion hit its fan-out cap"));
    expand.addProperty("seedCount", SpecBuilders.integer("Seeds the retrieval legs supplied"));
    expand.addProperty("seedsTruncated", SpecBuilders.bool("""
        True when the seed budget capped the seed list, so a thin neighborhood is the cap's doing rather than \
        the graph's."""));
    expand.addProperty("count", SpecBuilders.integer("Rows the expansion leg contributed to fusion"));
    expand.setRequired(List.of("direction", "edgeTypes", "maxDepth", "truncated", "seedCount", "seedsTruncated",
        "count"));

    legs.addProperty("vector", vector);
    legs.addProperty("fulltext", fullText);
    legs.addProperty("expand", expand);
    legs.setRequired(List.of("vector"));
    return legs;
  }

  private Schema<?> createFullTextRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Full-text search over a FULL_TEXT index");
    schema.addProperty("queryText", SpecBuilders.string("Lucene-syntax query, e.g. 'java' or '+java -python'. Must not be blank"));
    schema.addProperty("indexName", SpecBuilders.string("Full-text index to search; wins over 'typeName' when both are given"));
    schema.addProperty("typeName", SpecBuilders.string(
        "Type whose full-text index to search. Usable alone only when the type carries exactly one"));
    schema.addProperty("properties", SpecBuilders.arrayOf(SpecBuilders.string(null),
        "Indexed properties, to pick between several full-text indexes on the same type"));
    schema.addProperty("limit", boundedInteger("Maximum number of results to return", 1, FullTextQuery.MAX_LIMIT,
        FullTextQuery.DEFAULT_LIMIT));
    schema.setRequired(List.of("queryText"));
    return schema;
  }

  private Schema<?> createFullTextResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Documents matching the full-text query");
    schema.addProperty("indexName", SpecBuilders.string("Index that was searched"));
    schema.addProperty("similarity", enumString("Similarity function the index scores with",
        FullTextIndexMetadata.SIMILARITIES));
    schema.addProperty("count", SpecBuilders.integer("Number of results returned"));
    schema.addProperty("results", SpecBuilders.arrayOf(hitSchema(), "Hits, highest score first"));
    schema.setRequired(List.of("indexName", "similarity", "count", "results"));
    return schema;
  }

  private Schema<?> hitSchema() {
    final Schema<Object> hit = SpecBuilders.object("One hit");
    hit.addProperty("rid", SpecBuilders.string("Record id of the hit"));
    hit.addProperty("distance", SpecBuilders.number("Dense vector distance, lower is better. Absent on a scored hit"));
    hit.addProperty("score", SpecBuilders.number("Sparse or full-text score, higher is better. Absent on a distance hit"));
    hit.addProperty("properties", SpecBuilders.freeFormObject("""
        The record's properties. An open map: besides the type's own properties it carries the record's '@rid' \
        and '@type', which JsonSerializer writes into every serialized document."""));
    // Which of 'distance' and 'score' a hit carries depends on the index, so neither can be required; the record
    // id and the properties are on every hit the two callers of this schema produce.
    hit.setRequired(List.of("rid", "properties"));
    return hit;
  }

  private Schema<?> fusedHitSchema() {
    final Schema<Object> hit = SpecBuilders.object("One fused hit");
    hit.addProperty("rid", SpecBuilders.string("Record id of the hit"));
    hit.addProperty("fusedScore", SpecBuilders.number(
        "Fused score, higher is better. Present when 'fused' is true"));
    hit.addProperty("score", SpecBuilders.number(
        "Sparse or full-text score, present instead of 'fusedScore' on an unfused sparse or full-text response"));
    hit.addProperty("distance", SpecBuilders.number(
        "Vector distance, present instead of 'fusedScore' on an unfused dense response"));
    hit.addProperty("sources", SpecBuilders.arrayOf(enumString(null, HybridSearch.LEG_NAMES),
        "Which legs contributed this hit. Never empty: a hit is in the list because some leg produced it"));
    hit.addProperty("depth", SpecBuilders.integer("Hops from the seed, for a hit the expansion leg contributed"));
    hit.addProperty("path", SpecBuilders.arrayOf(SpecBuilders.string(null),
        "Record ids from the seed to this hit, seed included"));
    hit.addProperty("evidence", SpecBuilders.integer("""
        Number of the passage this hit supports, in the response's 'evidence'. Absent when the hit has none: it had no \
        passage, or no single readable source."""));
    hit.addProperty("properties", SpecBuilders.freeFormObject("""
        The record's properties. An open map: besides the type's own properties it carries the record's '@rid' \
        and '@type', which JsonSerializer writes into every serialized document."""));
    // 'sources' is written on both the fused and the unfused branch. The three score fields are mutually
    // exclusive, and 'depth'/'path' belong to an expansion hit only.
    hit.setRequired(List.of("rid", "sources", "properties"));
    return hit;
  }

  private Schema<?> scopeRequestSchema() {
    final Schema<Object> scope = SpecBuilders.object("""
        Optional scope: rank only the records a walk from a starting vertex reaches, intersected with what the caller may \
        read. Every leg ranks only inside it, and the expansion keeps only neighbors and paths inside it. The vector and \
        full-text indexes must be on the same type. A scope that reaches more than 'maxRecords' is refused rather than cut \
        short; one that reaches nothing returns no hits.""");
    final Schema<Object> from = SpecBuilders.object("Where the walk starts: either 'rid', or 'type' with 'key'");
    from.addProperty("rid", SpecBuilders.string("A record id such as #12:0"));
    from.addProperty("type", SpecBuilders.string("A vertex type name"));
    from.addProperty("key", SpecBuilders.freeFormObject("property:value pairs of an index on the type"));
    scope.addProperty("from", from);

    final Schema<Object> step = SpecBuilders.object("One hop of the walk");
    step.addProperty("edgeType", SpecBuilders.string("An edge type name"));
    step.addProperty("direction", enumString("Which way to walk the edge. Defaults to '" + HybridSearch.DIRECTION_OUT + "'",
        HybridSearch.EXPAND_DIRECTIONS));
    step.setRequired(List.of("edgeType"));
    final Schema<?> path = SpecBuilders.arrayOf(step, "The hops of the walk, in order. The scope is the vertices at its end");
    path.setMinItems(1);
    path.setMaxItems(SearchScope.MAX_STEPS);
    scope.addProperty("path", path);
    scope.addProperty("maxRecords", boundedInteger("The most records any step of the walk may reach before the scope is refused", 1,
        SearchScope.MAX_RECORDS, SearchScope.MAX_RECORDS));
    scope.setRequired(List.of("from", "path"));
    return scope;
  }

  private Schema<?> evidenceRequestSchema() {
    final Schema<Object> evidence = SpecBuilders.object("""
        Optional evidence: number the passages the hits let an answer cite, each with the source and revision it came from. \
        Names where the graph keeps them. A hit with no passage, no source, more than one source or a source the caller may \
        not read gets no number.""");
    evidence.addProperty("text", SpecBuilders.string("The property of a hit that holds the passage"));
    evidence.addProperty("section", SpecBuilders.string("Optional property of a hit that says where in the source the passage is"));

    final Schema<Object> source = SpecBuilders.object("""
        Where the source's name and revision are read: off the one document an edge away from the hit, or, without \
        'edgeType', off the hit itself""");
    source.addProperty("edgeType", SpecBuilders.string("The edge type from the hit to its one source document"));
    source.addProperty("direction", enumString("Which way to walk that edge. Defaults to '" + HybridSearch.DIRECTION_OUT + "'",
        HybridSearch.EXPAND_DIRECTIONS));
    source.addProperty("title", SpecBuilders.string("The property that names the source"));
    source.addProperty("revision", SpecBuilders.string("Optional property that holds the source's revision"));
    source.setRequired(List.of("title"));
    evidence.addProperty("source", source);

    evidence.addProperty("maxChars", boundedInteger("Bound on the total passage text; passages that do not fit are not numbered", 1,
        SearchEvidence.MAX_CHARS, SearchEvidence.DEFAULT_MAX_CHARS));
    evidence.addProperty("maxPassageChars", boundedInteger("Bound on one passage's text; a longer one is cut and marked", 1,
        SearchEvidence.MAX_PASSAGE_CHARS, SearchEvidence.DEFAULT_MAX_PASSAGE_CHARS));
    evidence.setRequired(List.of("text", "source"));
    return evidence;
  }

  private Schema<?> evidencePassageSchema() {
    final Schema<Object> passage = SpecBuilders.object("One numbered passage an answer may cite");
    passage.addProperty("n", SpecBuilders.integer("The number to cite, from 1, in rank order"));
    passage.addProperty("rid", SpecBuilders.string("Record id of the first hit that carried the passage"));
    passage.addProperty("rids", SpecBuilders.arrayOf(SpecBuilders.string(null),
        "Record ids of every hit that carried this passage of this source and revision"));
    passage.addProperty("text", SpecBuilders.string("The passage, cut to 'maxPassageChars'"));
    passage.addProperty("textTruncated", SpecBuilders.bool("True when the passage was cut. Absent otherwise"));
    passage.addProperty("section", SpecBuilders.string("Where in the source the passage is. Absent when the hit has none"));
    final Schema<Object> source = SpecBuilders.object("The one source the passage belongs to");
    source.addProperty("rid", SpecBuilders.string("Record id of the source document. Absent when read off the hit itself"));
    source.addProperty("title", SpecBuilders.string("The source's name"));
    source.addProperty("revision", SpecBuilders.string("The source's revision. Absent when the request names no revision property"));
    source.setRequired(List.of("title"));
    passage.addProperty("source", source);
    passage.addProperty("citation", SpecBuilders.string("""
        A ready-to-use one-line citation: the number, the passage, its source, revision and section, and the hit's record id"""));
    passage.setRequired(List.of("n", "rid", "rids", "text", "source", "citation"));
    return passage;
  }

  /**
   * A string property whose accepted values are a closed set, read from the constant the server enforces it with.
   * <p>
   * The counterpart of {@link #boundedInteger} for a vocabulary rather than a range: a generated client gets an
   * enum instead of a bare {@code String}, so a typo is a compile error in the caller rather than a 400 from the
   * server (issue #7579).
   */
  private Schema<?> enumString(final String description, final List<String> values) {
    final Schema<String> schema = SpecBuilders.string(description);
    // A copy, not the constant itself. Swagger's Schema exposes addEnumItemObject, so handing the document a
    // reference to a shared constant would put one mutable list at several points in it - the same defect class
    // PrometheusApiSpec.samplePair avoids by returning a fresh schema per call.
    schema.setEnum(List.copyOf(values));
    return schema;
  }

  /**
   * An integer property carrying the bound the server actually enforces, so a generated client rejects locally
   * exactly what the server would reject remotely.
   */
  private Schema<?> boundedInteger(final String description, final int minimum, final int maximum,
      final Integer defaultValue) {
    final Schema<Number> schema = SpecBuilders.integer(description);
    schema.setMinimum(BigDecimal.valueOf(minimum));
    schema.setMaximum(BigDecimal.valueOf(maximum));
    if (defaultValue != null)
      schema.setDefault(defaultValue);
    return schema;
  }
}
