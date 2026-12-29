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

/**
 * ANTLR4 Parser Grammar for ArcadeDB SQL
 *
 * Converted from JavaCC SQLGrammar.jjt to ANTLR4
 * Phase 2: Complete statement grammars with full details
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
parser grammar SQLParser;

options {
    tokenVocab = SQLLexer;
}

// ============================================================================
// ROOT RULES (Entry Points)
// ============================================================================

/**
 * Main entry point - parses a single SQL statement, or no statement at all: an empty text, a lone ';' and a text that holds
 * only comments (which the lexer hides) are an empty statement, as they are in PostgreSQL and MySQL
 */
parse
    : statement? SEMICOLON? EOF
    ;

/**
 * Script entry point - parses multiple SQL statements separated by semicolons
 * Uses scriptStatement to allow FOREACH/WHILE which are NOT available in regular SQL
 */
parseScript
    : (scriptStatement SEMICOLON?)* EOF
    ;

/**
 * Expression entry point - parses a standalone expression
 */
parseExpression
    : expression EOF
    ;

/**
 * Condition entry point - parses a WHERE clause condition
 */
parseCondition
    : whereClause EOF
    ;

// ============================================================================
// STATEMENT DISPATCHER
// ============================================================================

/**
 * Top-level statement rule - dispatches to specific statement types
 * Uses labeled alternatives for ANTLR visitor pattern
 */
statement
    // Query Statements
    : selectStatement                                # selectStmt
    | traverseStatement                              # traverseStmt
    | matchStatement                                 # matchStmt

    // DML Statements
    | insertStatement                                # insertStmt
    | updateStatement                                # updateStmt
    | deleteStatement                                # deleteStmt
    | deleteFunctionStatement                        # deleteFunctionStmt
    | moveVertexStatement                            # moveVertexStmt

    // DDL Statements - CREATE variants
    | CREATE DOCUMENT TYPE createTypeBody            # createDocumentTypeStmt
    | CREATE VERTEX TYPE createTypeBody              # createVertexTypeStmt
    | CREATE EDGE TYPE createEdgeTypeBody            # createEdgeTypeStmt
    | CREATE PROPERTY createPropertyBody             # createPropertyStmt
    | CREATE INDEX createIndexBody                   # createIndexStmt
    | CREATE BUCKET createBucketBody                 # createBucketStmt
    | CREATE VERTEX createVertexBody                 # createVertexStmt
    | CREATE EDGE createEdgeBody                     # createEdgeStmt
    | CREATE TRIGGER createTriggerBody               # createTriggerStmt
    | CREATE MATERIALIZED VIEW createMaterializedViewBody   # createMaterializedViewStmt
    | CREATE TIMESERIES TYPE createTimeSeriesTypeBody       # createTimeSeriesTypeStmt
    | CREATE CONTINUOUS AGGREGATE createContinuousAggregateBody  # createContinuousAggregateStmt
    | CREATE GRAPH ANALYTICAL VIEW createGraphAnalyticalViewBody  # createGraphAnalyticalViewStmt
    | CREATE DATABASE LINK createDatabaseLinkBody    # createDatabaseLinkStmt

    // DDL Statements - ALTER variants
    | ALTER TYPE alterTypeBody                       # alterTypeStmt
    | ALTER PROPERTY alterPropertyBody               # alterPropertyStmt
    | ALTER BUCKET alterBucketBody                   # alterBucketStmt
    | ALTER DATABASE alterDatabaseBody               # alterDatabaseStmt
    | ALTER MATERIALIZED VIEW alterMaterializedViewBody     # alterMaterializedViewStmt
    | ALTER TIMESERIES TYPE alterTimeSeriesTypeBody        # alterTimeSeriesTypeStmt
    | ALTER GRAPH ANALYTICAL VIEW alterGraphAnalyticalViewBody  # alterGraphAnalyticalViewStmt

    // DDL Statements - DROP variants
    | DROP TYPE dropTypeBody                         # dropTypeStmt
    | DROP TIMESERIES TYPE dropTypeBody              # dropTimeSeriesTypeStmt
    | DROP PROPERTY dropPropertyBody                 # dropPropertyStmt
    | DROP INDEX dropIndexBody                       # dropIndexStmt
    | DROP BUCKET dropBucketBody                     # dropBucketStmt
    | DROP TRIGGER dropTriggerBody                   # dropTriggerStmt
    | DROP MATERIALIZED VIEW dropMaterializedViewBody       # dropMaterializedViewStmt
    | DROP CONTINUOUS AGGREGATE dropContinuousAggregateBody # dropContinuousAggregateStmt
    | DROP GRAPH ANALYTICAL VIEW dropGraphAnalyticalViewBody   # dropGraphAnalyticalViewStmt
    | DROP DATABASE LINK dropDatabaseLinkBody        # dropDatabaseLinkStmt

    // DDL Statements - TRUNCATE variants
    | TRUNCATE TYPE truncateTypeBody                 # truncateTypeStmt
    | TRUNCATE BUCKET truncateBucketBody             # truncateBucketStmt
    | TRUNCATE RECORD truncateRecordBody             # truncateRecordStmt

    // Search Statements
    | FIND REFERENCES findReferencesBody             # findReferencesStmt

    // Materialized View Refresh
    | REFRESH MATERIALIZED VIEW refreshMaterializedViewBody # refreshMaterializedViewStmt

    // Continuous Aggregate Refresh
    | REFRESH CONTINUOUS AGGREGATE refreshContinuousAggregateBody # refreshContinuousAggregateStmt

    // Graph Analytical View Rebuild
    | REBUILD GRAPH ANALYTICAL VIEW rebuildGraphAnalyticalViewBody # rebuildGraphAnalyticalViewStmt

    // Index Management
    | rebuildIndexStatement                          # rebuildIndexStmt
    | compactIndexStatement                          # compactIndexStmt
    | COMPACT TIMESERIES TYPE identifier             # compactTimeSeriesTypeStmt

    // Type Re-serialisation (e.g. relocate property values after toggling EXTERNAL flag)
    | REBUILD TYPE rebuildTypeBody                   # rebuildTypeStmt

    // Transaction Statements
    | beginStatement                                 # beginStmt
    | commitStatement                                # commitStmt
    | rollbackStatement                              # rollbackStmt

    // Control Flow Statements
    | letStatement                                   # letStmt
    | returnStatement                                # returnStmt
    | ifStatement                                    # ifStmt
    | setGlobalStatement                             # setGlobalStmt

    // Utility Statements
    | explainStatement                               # explainStmt
    | profileStatement                               # profileStmt
    | lockStatement                                  # lockStmt
    | sleepStatement                                 # sleepStmt
    | consoleStatement                               # consoleStmt

    // Database Management
    | importDatabaseStatement                        # importDatabaseStmt
    | exportDatabaseStatement                        # exportDatabaseStmt
    | backupDatabaseStatement                        # backupDatabaseStmt
    | checkDatabaseStatement                         # checkDatabaseStmt
    | alignDatabaseStatement                         # alignDatabaseStmt

    // Emergency record repair (recreate a deleted record at its exact original RID)
    | restoreDocumentStatement                       # restoreDocumentStmt
    | restoreVertexStatement                         # restoreVertexStmt
    | restoreEdgeStatement                           # restoreEdgeStmt

    // Function Management
    | defineFunctionStatement                        # defineFunctionStmt
    ;

/**
 * Script statement rule - includes all regular statements PLUS script-only control flow
 * This rule is ONLY used by parseScript, not by parse (regular SQL)
 * FOREACH, WHILE, BREAK, and function calls are script-only and NOT available in regular SQL
 */
scriptStatement
    : statement                                      # scriptRegularStmt
    | foreachStatement                               # foreachStmt
    | whileStatement                                 # whileStmt
    | breakStatement                                 # breakStmt
    | functionCall                                   # functionStmt
    ;

// ============================================================================
// QUERY STATEMENTS
// ============================================================================

/**
 * SELECT statement
 * SELECT [DISTINCT] [projection] [FROM target] [LET clause] [WHERE condition]
 * [GROUP BY] [ORDER BY] [UNWIND] [SKIP_KW n] [LIMIT n] [TIMEOUT n]
 */
selectStatement
    : SELECT projection?
      (FROM fromClause)?
      letClause?
      (WHERE whereClause)?
      groupBy?
      orderBy?
      unwind?
      facets=facetsClause?
      (
        (
            skip limit?
          | limit skip?
        )
        // only to raise "FACETS must come before SKIP and LIMIT" (SQLASTBuilder): a clear message beats the parser's
        lateFacets=facetsClause?
      )?
      timeout?
      PARALLEL?
    ;

/**
 * TRAVERSE statement
 * TRAVERSE [fields] FROM target [MAXDEPTH n] [WHILE condition]
 * [LIMIT n] [STRATEGY strategy] [TIMEOUT n]
 */
traverseStatement
    : TRAVERSE (traverseProjectionItem (COMMA traverseProjectionItem)*)?
      FROM fromClause
      (MAXDEPTH pInteger)?
      (WHILE whereClause)?
      limit?
      (STRATEGY (DEPTH_FIRST | BREADTH_FIRST))?
      timeout?
    ;

/**
 * MATCH statement
 * MATCH pattern [, pattern]* RETURN [DISTINCT] items
 * [GROUP BY] [ORDER BY] [UNWIND] [SKIP_KW] [LIMIT] [TIMEOUT n]
 */
matchStatement
    : MATCH matchExpression (COMMA (NOT? matchExpression))*
      RETURN DISTINCT? matchReturnItem (COMMA matchReturnItem)*
      groupBy?
      orderBy?
      unwind?
      skip?
      limit?
      timeout?
    ;

matchReturnItem
    : expression nestedProjection? (AS identifier)?
    ;

matchExpression
    : matchPathItem (DOT matchPathItem)*
    ;

matchPathItem
    : matchFilter?
      (matchMethod)*
    ;

matchMethod
    : DOT matchMethodCall matchProperties?                                     // .out('Friend'){as:x}
    | DOT LPAREN nestedMatchPath RPAREN matchProperties?                       // .(out().in(){...}){as:x}
    | (MINUS | ARROW_LEFT) identifier (MINUS | ARROW_RIGHT) matchProperties?  // -Friend->{as:x}
    | DECR GT matchProperties                                                  // -->{as:x} anonymous outgoing (properties required)
    | ARROW_LEFT MINUS matchProperties                                         // <--{as:x} anonymous incoming (properties required)
    | DECR matchProperties?                                                    // --{as:x} anonymous bidirectional
    ;

nestedMatchPath
    : nestedMatchMethod+
    ;

nestedMatchMethod
    : identifier LPAREN (STAR | expression (COMMA expression)*)? RPAREN matchProperties?  // out('X'){...} without method chains
    | DOT identifier LPAREN (STAR | expression (COMMA expression)*)? RPAREN matchProperties?  // .out('X'){...}
    | identifier matchProperties?                                              // methodName{...}
    | (MINUS | ARROW_LEFT) identifier (MINUS | ARROW_RIGHT) matchProperties?  // -Friend->{as:x}
    | DECR GT matchProperties                                                  // -->{as:x} (properties required)
    | ARROW_LEFT MINUS matchProperties                                         // <--{as:x} (properties required)
    | DECR matchProperties?                                                    // --{as:x}
    ;

matchMethodCall
    : functionCall
    | identifier
    ;

matchProperties
    : LBRACE (matchFilterItem (COMMA matchFilterItem)*)? RBRACE
    ;

matchFilter
    : functionCall
    | identifier
    | matchProperties
    ;

matchFilterItem
    : matchFilterItemKey COLON expression
    | BUCKET_IDENTIFIER              // bucket:name (complete token)
    | BUCKET_NUMBER_IDENTIFIER        // bucket:123 (complete token)
    ;

matchFilterItemKey
    : TYPE        // type: Person
    | TYPES       // types: [Person, Company]
    | BUCKET      // bucket: bucketName
    | AS          // as: alias
    | WHERE       // where: (condition)
    | WHILE       // while: (condition)
    | MAXDEPTH    // maxdepth: 3
    | OPTIONAL    // optional: true
    | RID         // rid: #1:1
    | PATH_ALIAS  // pathAlias: varName
    | DEPTH_ALIAS // depthAlias: varName
    ;

traverseProjectionItem
    : expression (AS? identifier)?
    ;

nestedProjection
    : COLON LBRACE nestedProjectionItem (COMMA nestedProjectionItem)* RBRACE
    ;

nestedProjectionItem
    : (STAR | (BANG? expression STAR?) ) nestedProjection? (AS identifier)?
    ;

// ============================================================================
// DML STATEMENTS
// ============================================================================

/**
 * INSERT statement
 * INSERT INTO target [(fields)] VALUES (values) | SET field=value | CONTENT {...} | FROM query
 * [ON DUPLICATE KEY SKIP] [RETURN projection] [UNSAFE] [RETURNING projection]
 *
 * RETURNING (issue #11392) is PostgreSQL's spelling of RETURN, at the end of the statement where PostgreSQL writes it: what
 * pgjdbc appends for RETURN_GENERATED_KEYS, and Hibernate IDENTITY, Spring KeyHolder and jOOQ rely on. The two cannot be combined.
 *
 * ON DUPLICATE KEY SKIP (issue #4918): a record whose unique-index key already exists is silently skipped
 * instead of aborting the whole batch - useful for bulk-inserting a CONTENT array where some rows may already
 * exist. Only unique-key conflicts are swallowed; every other error (a missing mandatory field, a type
 * mismatch, ...) still aborts the command, since silently hiding those would mask real data problems.
 */
insertStatement
    : INSERT INTO (identifier (BUCKET identifier)? | bucketIdentifier)
      insertBody?
      (ON DUPLICATE KEY SKIP_KW)?
      (RETURN projection)?
      (FROM? (selectStatement | LPAREN selectStatement RPAREN))?
      UNSAFE?
      returningClause?
    ;

/**
 * RETURNING projection (issue #11392): PostgreSQL's trailing form of RETURN on INSERT, UPDATE and DELETE. The records as the
 * statement left them for INSERT and UPDATE (RETURN AFTER), as they were before it for DELETE (RETURN BEFORE).
 */
returningClause
    : RETURNING projection
    ;

insertBody
    : LPAREN propertyName (COMMA propertyName)* RPAREN
      VALUES LPAREN expression (COMMA expression)* RPAREN
      (COMMA LPAREN expression (COMMA expression)* RPAREN)*
    | SET insertSetItem (COMMA insertSetItem)*
    | CONTENT (json | jsonArray | inputParameter)
    ;

insertSetItem
    : propertyName EQ expression
    ;

jsonArray
    : LBRACKET (json (COMMA json)*)? RBRACKET
    ;

/**
 * UPDATE statement
 * UPDATE target [SET...] [ADD...] [PUT...] [REMOVE...] [INCREMENT...] [CONTENT...]
 * [UPSERT] [APPLY DEFAULTS] [RETURN BEFORE|AFTER|COUNT projection] [WHERE condition] [LIMIT n] [TIMEOUT n]
 * [RETURNING projection]
 */
updateStatement
    : UPDATE fromClause
      updateOperation+
      UPSERT?
      (APPLY DEFAULTS)?
      (RETURN (BEFORE | AFTER | COUNT) projection?)?
      (WHERE whereClause)?
      limit?
      (BATCH expression)?
      timeout?
      returningClause?
    ;

updateOperation
    : SET updateItem (COMMA updateItem)*
    | ADD updateItem (COMMA updateItem)*
    | PUT updatePutItem (COMMA updatePutItem)*
    | REMOVE updateRemoveItem (COMMA updateRemoveItem)*
    | INCREMENT updateIncrementItem (COMMA updateIncrementItem)*
    | MERGE expression
    | CONTENT (json | jsonArray | inputParameter)
    ;

updateItem
    : propertyName modifier? (EQ | PLUSASSIGN | MINUSASSIGN | STARASSIGN | SLASHASSIGN) expression
    ;

updatePutItem
    : propertyName EQ expression COMMA expression
    ;

updateRemoveItem
    : expression (EQ expression)?
    ;

updateIncrementItem
    : propertyName modifier? EQ expression
    ;

/**
 * DELETE statement
 * DELETE [VERTEX] FROM target [RETURN BEFORE] [WHERE condition] [LIMIT n] [UNSAFE] [RETURNING projection]
 */
deleteStatement
    : DELETE VERTEX?
      FROM fromClause
      (RETURN BEFORE)?
      (WHERE whereClause)?
      limit?
      (BATCH expression)?
      timeout?
      UNSAFE?
      returningClause?
    ;

/**
 * DELETE FUNCTION statement
 * Grammar: DELETE FUNCTION identifier DOT identifier
 */
deleteFunctionStatement
    : DELETE FUNCTION identifier DOT identifier
    ;

/**
 * MOVE VERTEX statement
 * MOVE VERTEX source TO target [SET ...|REMOVE ...|MERGE ...|CONTENT ...] [BATCH n]
 * Supports: MOVE VERTEX expr TO type:TypeName or TO TypeName or TO bucket:name or TO bucket:id
 */
moveVertexStatement
    : MOVE VERTEX expression TO ( TYPE COLON identifier
                               | BUCKET COLON identifier
                               | BUCKET_IDENTIFIER
                               | BUCKET_NUMBER_IDENTIFIER
                               | identifier )
      updateOperation?
      (BATCH expression)?
    ;

// ============================================================================
// DDL STATEMENTS - CREATE
// ============================================================================

/**
 * CREATE TYPE body (common for DOCUMENT, VERTEX, EDGE types)
 */
createTypeBody
    : identifier
      (IF NOT EXISTS)?
      (EXTENDS identifier (COMMA identifier)*)?
      (BUCKET bucketIdentifier (COMMA bucketIdentifier)*)?
      (BUCKETS INTEGER_LITERAL)?
      (PAGESIZE INTEGER_LITERAL)?
      (CUSTOM customMetadataItem (COMMA customMetadataItem)*)?
    ;

/**
 * Inline CUSTOM metadata pair, e.g. `CUSTOM coolness = 10, unit = 'meters'` (issue #5409). Same
 * key/value shape as `ALTER TYPE ... CUSTOM key = value`, so a type or property can carry its
 * metadata straight from the CREATE statement instead of needing a follow-up ALTER.
 */
customMetadataItem
    : identifier EQ expression
    ;

/**
 * CREATE TIMESERIES TYPE body
 * Example: CREATE TIMESERIES TYPE SensorData TIMESTAMP ts PRECISION NANOSECOND TAGS (sensor_id STRING) FIELDS (temperature DOUBLE, humidity DOUBLE) SHARDS 4 RETENTION 90 DAYS COMPACTION_INTERVAL 1 HOURS
 * Example: CREATE TIMESERIES TYPE SensorData TIMESTAMP ts FIELDS (temperature DOUBLE CODEC GORILLA_XOR) DOWNSAMPLING POLICY AFTER 7 DAYS GRANULARITY 1 HOURS
 *
 * The optional CODEC and DOWNSAMPLING POLICY clauses exist so that the whole declaration is ONE statement
 * (issue #7689). Without them, a caller reproducing a TimeSeriesTypeBuilder through DDL - RemoteTimeSeriesTypeBuilder
 * and the JSONL logical restore both do - had to issue a CREATE followed by an ALTER, which leaves the type without
 * its policy when only the first of the two lands, and had no expression at all for a per-column codec.
 */
createTimeSeriesTypeBody
    : identifier
      (IF NOT EXISTS)?
      tsTypeMember*
      (SHARDS INTEGER_LITERAL)?
      (RETENTION INTEGER_LITERAL tsRetentionUnit?)?
      ((COMPACTION_INTERVAL | COMPACTION INTERVAL) INTEGER_LITERAL tsRetentionUnit?)?
      (DOWNSAMPLING POLICY downsamplingTierClause+)?
    ;

tsPrecision
    : NANOSECOND
    | MICROSECOND
    | MILLISECOND
    | SECOND
    ;

tsRetentionUnit
    : DAYS
    | HOURS
    | MINUTES
    | SECONDS
    ;

/**
 * One column declaration of a TIMESERIES type - the TIMESTAMP clause, or a parenthesised run of TAG or FIELD
 * columns - in the position it was written (issue #7702). The type stores its columns in declaration order and that
 * order is its identity, a column index being a position in it and a sample a positional array, so the members are
 * one repeatable list rather than three fixed slots. The TIMESTAMP clause appearing here rather than ahead of them
 * is what lets a declaration whose timestamp is not the first column be spelled at all; the type still has exactly
 * one, which `CreateTimeSeriesTypeStatement` enforces where the rest of the single-timestamp rule lives.
 */
tsTypeMember
    : TIMESTAMP identifier (PRECISION tsPrecision)? tsCodecClause?
    | tsColumnGroup
    ;

/**
 * One parenthesised run of columns sharing a role. REPEATABLE, and in any order (issue #7702): a TIMESERIES type
 * stores its columns in the order they were declared, and that order is the type's identity - a column index is a
 * position in it and a sample is a positional array - so a grammar with exactly one TAGS slot and one FIELDS slot
 * could not spell a type whose roles interleave. `TimeSeriesTypeBuilder.toSQL()` had to regroup such a declaration,
 * which made the same builder body create columns in one order embedded and another remotely, and made a logical
 * restore of an interleaved type through the DDL path refuse rather than round-trip. A run of consecutive columns
 * sharing a role still renders as one group, so every statement written against the old grammar is unchanged.
 */
tsColumnGroup
    : TAGS LPAREN tsTagColumnDef (COMMA tsTagColumnDef)* RPAREN
    | FIELDS LPAREN tsFieldColumnDef (COMMA tsFieldColumnDef)* RPAREN
    ;

tsTagColumnDef
    : identifier identifier tsCodecClause?
    ;

tsFieldColumnDef
    : identifier identifier tsCodecClause?
    ;

/**
 * Per-column compression codec, e.g. `CODEC SIMPLE8B`. The name is one of the TimeSeriesCodec constants; it is
 * spelled as an `identifier` rather than as its own token set so that adding a codec to the enum does not need a
 * grammar change. An unknown name is refused when the statement executes, where the enum can name the valid ones.
 */
tsCodecClause
    : CODEC identifier
    ;

/**
 * ALTER TIMESERIES TYPE body - add or drop downsampling policy
 * Example: ALTER TIMESERIES TYPE SensorData ADD DOWNSAMPLING POLICY AFTER 7 DAYS GRANULARITY 1 HOURS AFTER 30 DAYS GRANULARITY 1 DAYS
 * Example: ALTER TIMESERIES TYPE SensorData ADD DOWNSAMPLING POLICY AFTER 30 DAYS GRANULARITY 1 DAYS OFFSET -8 HOURS  (days start at local midnight in UTC+8, issue #8798)
 * Example: ALTER TIMESERIES TYPE SensorData DROP DOWNSAMPLING POLICY
 * Example: ALTER TIMESERIES TYPE SensorData PRECISION MILLISECOND  (confirms a legacy type's unit, issue #9800)
 */
alterTimeSeriesTypeBody
    : identifier ADD DOWNSAMPLING POLICY downsamplingTierClause+
    | identifier DROP DOWNSAMPLING POLICY
    | identifier PRECISION tsPrecision
    ;

downsamplingTierClause
    : AFTER INTEGER_LITERAL tsTimeUnit GRANULARITY INTEGER_LITERAL tsTimeUnit (OFFSET MINUS? INTEGER_LITERAL tsTimeUnit)?
    ;

tsTimeUnit
    : DAYS
    | HOURS
    | MINUTES
    | SECONDS
    | HOUR
    | MINUTE
    | SECOND
    ;

/**
 * CREATE EDGE TYPE body (supports UNIDIRECTIONAL, LIGHTWEIGHT, UNIQUE)
 */
createEdgeTypeBody
    : identifier
      (IF NOT EXISTS)?
      (EXTENDS identifier (COMMA identifier)*)?
      UNIDIRECTIONAL?
      (LIGHTWEIGHT | UNIQUE)*
      (BUCKET bucketIdentifier (COMMA bucketIdentifier)*)?
      (BUCKETS INTEGER_LITERAL)?
      (PAGESIZE INTEGER_LITERAL)?
      (CUSTOM customMetadataItem (COMMA customMetadataItem)*)?
    ;

/**
 * Bucket identifier - can be integer ID, bucket name, BUCKET:name/BUCKET:id syntax,
 * or BUCKET:parameter for parameterized bucket names
 */
bucketIdentifier
    : INTEGER_LITERAL
    | identifier
    | BUCKET_IDENTIFIER
    | BUCKET_NUMBER_IDENTIFIER
    | BUCKET_NAMED_PARAM
    | BUCKET_POSITIONAL_PARAM
    ;

/**
 * CREATE PROPERTY statement
 * CREATE PROPERTY Type.property [IF NOT EXISTS] propertyType [OF ofType] [(attributes)] [CUSTOM key = value, ...]
 */
createPropertyBody
    : identifier DOT propertyName (IF NOT EXISTS)? propertyType (LPAREN propertyAttributes RPAREN)?
      (CUSTOM customMetadataItem (COMMA customMetadataItem)*)?
    ;

propertyAttributes
    : propertyAttribute (COMMA propertyAttribute)*
    ;

propertyAttribute
    : identifier expression?
    ;

/**
 * Property type specification - supports simple types and complex types like LIST OF INTEGER
 */
propertyType
    : identifier (OF identifier)?
    ;

/**
 * CREATE INDEX statement
 * Named: CREATE INDEX identifier ON TYPE? identifier (properties) [UNIQUE|NOTUNIQUE|FULL_TEXT] [NULL_STRATEGY ...] [ENGINE ...] [METADATA {...}]
 * Unnamed: CREATE INDEX ON identifier (properties) [UNIQUE|NOTUNIQUE|FULL_TEXT] [NULL_STRATEGY ...] [ENGINE ...] [METADATA {...}]
 */
createIndexBody
    : identifier? (IF NOT EXISTS)? ON TYPE? identifier LPAREN indexProperty (COMMA indexProperty)* RPAREN
      indexType?
      (NULL_STRATEGY identifier)?
      (METADATA json)?
      (ENGINE identifier)?
    | QUOTED_IDENTIFIER (IF NOT EXISTS)? indexType (ENGINE identifier | METADATA json | NULL_STRATEGY identifier)*
    ;

indexProperty
    : propertyName (BY (KEY | VALUE | ITEM))? (COLLATE identifier)?
    ;

indexType
    : UNIQUE | NOTUNIQUE | FULL_TEXT | identifier
    ;

/**
 * CREATE BUCKET statement
 */
createBucketBody
    : identifier
      (IF NOT EXISTS)?
    ;

/**
 * CREATE VERTEX statement (instance creation)
 * Supports VALUES, SET, and CONTENT clauses similar to INSERT
 */
createVertexBody
    : (identifier (BUCKET identifier)? | BUCKET_IDENTIFIER | BUCKET_NUMBER_IDENTIFIER)?
      ( LPAREN identifier (COMMA identifier)* RPAREN
        VALUES LPAREN expression (COMMA expression)* RPAREN
        (COMMA LPAREN expression (COMMA expression)* RPAREN)*
      | SET updateItem (COMMA updateItem)*
      | CONTENT (json | jsonArray | inputParameter)
      )?
    ;

/**
 * CREATE EDGE statement (instance creation)
 */
createEdgeBody
    : (identifier (BUCKET identifier)?)?
      FROM fromItem TO fromItem
      (IF NOT EXISTS)?
      (SET updateItem (COMMA updateItem)*)?
      (CONTENT expression)?
      UNIDIRECTIONAL?
      (RETRY INTEGER_LITERAL (WAIT INTEGER_LITERAL)?)?
    ;

// ============================================================================
// DDL STATEMENTS - ALTER
// ============================================================================

alterTypeBody
    : identifier (alterTypeItem (COMMA alterTypeItem)*)? (WITH alterTypeSetting (COMMA alterTypeSetting)*)?
    ;

alterTypeItem
    : NAME identifier
    | SUPERTYPE ((PLUS | MINUS)? identifier (COMMA (PLUS | MINUS)? identifier)*)
    | BUCKETSELECTIONSTRATEGY identifier
    | BUCKET ((PLUS | MINUS) identifier)+
    | CUSTOM identifier EQ expression
    | ALIASES (identifier (COMMA identifier)* | NULL)
    ;

// Trailing settings block. Supports "WITH repartition = true" (#4087) so an ALTER TYPE that
// invalidates the partition mapping can chain a rebuild atomically. Generic so future settings
// (e.g., a quiet-mode flag) drop in without re-touching the grammar.
alterTypeSetting
    // UNIQUE is spelled out because it is its own lexer token (CREATE INDEX ... UNIQUE) and would not
    // otherwise reduce to `identifier`. Listing it here rather than adding it to the identifier keyword
    // set keeps CREATE INDEX unambiguous.
    : (identifier | UNIQUE) EQ expression
    ;

alterPropertyBody
    : identifier DOT propertyName alterPropertyItem (COMMA alterPropertyItem)*
    ;

alterPropertyItem
    : NAME identifier
    | RENAME identifier
    | TYPE propertyType
    | CUSTOM identifier EQ expression
    | identifier expression?  // Property attributes (MANDATORY, READONLY, REGEXP, etc.)
    ;

alterBucketBody
    : identifier STAR? alterBucketItem (COMMA alterBucketItem)*
    ;

alterBucketItem
    : NAME identifier
    | CUSTOM identifier EQ expression
    ;

alterDatabaseBody
    : alterDatabaseItem (COMMA alterDatabaseItem)*
    ;

alterDatabaseItem
    : identifier expression
    ;

// ============================================================================
// DDL STATEMENTS - DROP
// ============================================================================

dropTypeBody
    : (identifier | inputParameter) (IF EXISTS)? UNSAFE?
    ;

dropPropertyBody
    : identifier DOT propertyName (IF EXISTS)? (SYNC FORCE? | FORCE SYNC?)?
    ;

dropIndexBody
    : (identifier | STAR) (IF EXISTS)?
    ;

dropBucketBody
    : (identifier | INTEGER_LITERAL) (IF EXISTS)?
    ;

// ============================================================================
// TRIGGER MANAGEMENT
// ============================================================================

/**
 * CREATE TRIGGER statement
 * Syntax: CREATE TRIGGER [IF NOT EXISTS] name (BEFORE|AFTER) (CREATE|READ|UPDATE|DELETE)
 *         ON [TYPE] typeName (EXECUTE SQL 'statement' | EXECUTE JAVASCRIPT 'code' | EXECUTE JAVA 'className')
 */
createTriggerBody
    : (IF NOT EXISTS)? identifier
      triggerTiming triggerEvent
      ON TYPE? identifier
      triggerAction
    ;

triggerTiming
    : BEFORE
    | AFTER
    ;

triggerEvent
    : CREATE
    | READ
    | UPDATE
    | DELETE
    ;

triggerAction
    : EXECUTE identifier STRING_LITERAL
    ;

/**
 * DROP TRIGGER statement
 * Syntax: DROP TRIGGER [IF EXISTS] name
 */
dropTriggerBody
    : (IF EXISTS)? identifier
    ;

/**
 * CREATE DATABASE LINK statement
 * Syntax: CREATE DATABASE LINK [IF NOT EXISTS] TO database [UNIDIRECTIONAL]
 */
createDatabaseLinkBody
    : (IF NOT EXISTS)? TO identifier UNIDIRECTIONAL?
    ;

/**
 * DROP DATABASE LINK statement
 * Syntax: DROP DATABASE LINK [IF EXISTS] TO database
 */
dropDatabaseLinkBody
    : (IF EXISTS)? TO identifier
    ;

// ============================================================================
// DDL STATEMENTS - MATERIALIZED VIEW
// ============================================================================

/**
 * CREATE MATERIALIZED VIEW statement
 * Syntax: CREATE MATERIALIZED VIEW [IF NOT EXISTS] name AS selectStatement [REFRESH MANUAL|INCREMENTAL|EVERY n SECOND|MINUTE|HOUR] [BUCKETS n] [PAGESIZE n]
 * PAGESIZE (issue #7688) gives the backing type's page size the expression MaterializedViewBuilder.withPageSize() needs
 * to be rendered as DDL by a remote schema.
 */
createMaterializedViewBody
    : (IF NOT EXISTS)? identifier
      AS selectStatement
      materializedViewRefreshClause?
      (BUCKETS bucketCount=INTEGER_LITERAL)?
      (PAGESIZE pageSize=INTEGER_LITERAL)?
    ;

materializedViewRefreshClause
    : REFRESH MANUAL
    | REFRESH INCREMENTAL
    | REFRESH EVERY INTEGER_LITERAL materializedViewTimeUnit
    ;

materializedViewTimeUnit
    : SECOND | MINUTE | HOUR
    ;

/**
 * DROP MATERIALIZED VIEW statement
 * Syntax: DROP MATERIALIZED VIEW [IF EXISTS] name
 */
dropMaterializedViewBody
    : (IF EXISTS)? identifier
    ;

/**
 * REFRESH MATERIALIZED VIEW statement
 * Syntax: REFRESH MATERIALIZED VIEW name
 */
refreshMaterializedViewBody
    : identifier
    ;

/**
 * ALTER MATERIALIZED VIEW statement
 * Syntax: ALTER MATERIALIZED VIEW name REFRESH ...
 */
alterMaterializedViewBody
    : identifier materializedViewRefreshClause
    ;

// ============================================================================
// DDL STATEMENTS - CONTINUOUS AGGREGATE
// ============================================================================

/**
 * CREATE CONTINUOUS AGGREGATE statement
 * Syntax: CREATE CONTINUOUS AGGREGATE [IF NOT EXISTS] name AS selectStatement
 */
createContinuousAggregateBody
    : (IF NOT EXISTS)? identifier
      AS selectStatement
    ;

/**
 * DROP CONTINUOUS AGGREGATE statement
 * Syntax: DROP CONTINUOUS AGGREGATE [IF EXISTS] name
 */
dropContinuousAggregateBody
    : (IF EXISTS)? identifier
    ;

/**
 * REFRESH CONTINUOUS AGGREGATE statement
 * Syntax: REFRESH CONTINUOUS AGGREGATE name
 */
refreshContinuousAggregateBody
    : identifier
    ;

// ============================================================================
// DDL STATEMENTS - GRAPH ANALYTICAL VIEW
// ============================================================================

/**
 * CREATE GRAPH ANALYTICAL VIEW statement
 * Syntax: CREATE GRAPH ANALYTICAL VIEW [IF NOT EXISTS] name
 *         [VERTEX TYPES (type1, type2, ...)]
 *         [EDGE TYPES (type1, type2, ...)]
 *         [PROPERTIES ([prop1, prop2, ...])]     -- an empty list copies no vertex property
 *         [EDGE PROPERTIES (prop1, prop2, ...)]
 *         [UPDATE MODE OFF|SYNCHRONOUS|ASYNCHRONOUS]
 *         [COMPACTION THRESHOLD n]
 *         [CCH (weightProperty, ...)]
 */
createGraphAnalyticalViewBody
    : (IF NOT EXISTS)? viewName=identifier
      (VERTEX TYPES LPAREN vertexTypeList=gavTypeList RPAREN)?
      (EDGE TYPES LPAREN edgeTypeList=gavTypeList RPAREN)?
      (props=PROPERTIES LPAREN propertyList=gavTypeList? RPAREN)?
      (EDGE PROPERTIES LPAREN edgePropertyList=gavTypeList RPAREN)?
      (UPDATE MODE updateModeName=identifier)?
      (COMPACTION THRESHOLD INTEGER_LITERAL)?
      (CCH LPAREN cchWeightList=gavTypeList RPAREN)?
    ;

gavTypeList: identifier (COMMA identifier)*;

/**
 * ALTER GRAPH ANALYTICAL VIEW statement
 * Syntax: ALTER GRAPH ANALYTICAL VIEW name UPDATE MODE OFF|SYNCHRONOUS|ASYNCHRONOUS
 *         ALTER GRAPH ANALYTICAL VIEW name COMPACTION THRESHOLD <n>
 */
alterGraphAnalyticalViewBody
    : identifier (UPDATE MODE identifier | COMPACTION THRESHOLD INTEGER_LITERAL)
    ;

/**
 * DROP GRAPH ANALYTICAL VIEW statement
 * Syntax: DROP GRAPH ANALYTICAL VIEW [IF EXISTS] name
 */
dropGraphAnalyticalViewBody
    : (IF EXISTS)? identifier
    ;

/**
 * REBUILD GRAPH ANALYTICAL VIEW statement
 * Syntax: REBUILD GRAPH ANALYTICAL VIEW name
 */
rebuildGraphAnalyticalViewBody
    : identifier
    ;

// ============================================================================
// DDL STATEMENTS - TRUNCATE
// ============================================================================

truncateTypeBody
    : identifier (POLYMORPHIC | UNSAFE)*
    ;

truncateBucketBody
    : (identifier | INTEGER_LITERAL) UNSAFE?
    ;

truncateRecordBody
    : rid
    | LBRACKET rid (COMMA rid)* RBRACKET
    ;

// ============================================================================
// SEARCH STATEMENTS
// ============================================================================

/**
 * FIND REFERENCES statement (OrientDB-compatible).
 * Searches the database (or a restricted set of types/buckets) for records that contain
 * a link to the given RID(s).
 *
 * Syntax: FIND REFERENCES <rid|(<sub-query>)> [<class-or-bucket-list>]
 *   class-or-bucket-list: '[' <classOrBucket> (',' <classOrBucket>)* ']'
 *   classOrBucket: <className> | bucket:<bucketName>
 *
 * Multi-RID lookup is only supported via subquery (matches OrientDB semantics).
 */
findReferencesBody
    : findReferencesTarget findReferencesClassList?
    ;

findReferencesTarget
    : rid                                        # findReferencesRidTarget
    | LPAREN statement RPAREN                    # findReferencesSubQueryTarget
    ;

findReferencesClassList
    : LBRACKET findReferencesClassItem (COMMA findReferencesClassItem)* RBRACKET
    ;

findReferencesClassItem
    : identifier                                  # findReferencesClassName
    | BUCKET_IDENTIFIER                           # findReferencesBucketName
    ;

// ============================================================================
// INDEX MANAGEMENT
// ============================================================================

rebuildIndexStatement
    : REBUILD INDEX (identifier | STAR) (WITH identifier EQ expression (COMMA identifier EQ expression)*)?
    ;

/**
 * COMPACT INDEX statement (issue #5144)
 * Forces a foreground merge of the index segments (the SQL/HTTP surface for {@code Index.compact()}),
 * so client-server users can settle an index after a bulk load without a full REBUILD.
 * Syntax: COMPACT INDEX indexName | *
 */
compactIndexStatement
    : COMPACT INDEX (identifier | STAR)
    ;

/**
 * REBUILD TYPE statement
 * Re-serialises every record of a type so that schema changes (e.g. toggling a property's EXTERNAL flag) are applied
 * to existing records on disk. POLYMORPHIC additionally walks subtypes.
 * Syntax: REBUILD TYPE typeName [POLYMORPHIC]
 */
rebuildTypeBody
    : typeName=identifier POLYMORPHIC? (WITH settingKey+=identifier EQ settingValue+=expression (COMMA settingKey+=identifier EQ settingValue+=expression)*)?
    ;

// ============================================================================
// CONTROL FLOW STATEMENTS
// ============================================================================

/**
 * LET statement
 * LET $variable = expression
 */
letStatement
    : LET letItem (COMMA letItem)*
    ;

letItem
    : identifier EQ (expression | statement | LPAREN statement RPAREN)
    ;

/**
 * SET GLOBAL statement - sets a database-scoped transient variable
 * SET GLOBAL $varname = expression
 */
setGlobalStatement
    : SET GLOBAL identifier EQ expression
    ;

/**
 * RETURN statement
 */
returnStatement
    : RETURN expression?
    ;

/**
 * IF statement
 * IF (condition) { statements } [ELSE { statements }]
 */
ifStatement
    : IF LPAREN orBlock RPAREN LBRACE (scriptStatement SEMICOLON?)* RBRACE
      (ELSE LBRACE (scriptStatement SEMICOLON?)* RBRACE)?
    ;

/**
 * FOREACH statement (script-only)
 * FOREACH (variable IN expression) { statements }
 */
foreachStatement
    : FOREACH LPAREN identifier IN expression RPAREN LBRACE (scriptStatement SEMICOLON?)* RBRACE
    ;

/**
 * WHILE statement (script-only)
 * WHILE (condition) { statements }
 */
whileStatement
    : WHILE LPAREN orBlock RPAREN LBRACE (scriptStatement SEMICOLON?)* RBRACE
    ;

/**
 * BREAK statement (script-only)
 * Breaks out of a FOREACH or WHILE loop
 */
breakStatement
    : BREAK
    ;

// ============================================================================
// TRANSACTION STATEMENTS
// ============================================================================

/**
 * BEGIN statement
 * BEGIN [ISOLATION isolation_level]
 */
beginStatement
    : BEGIN (ISOLATION identifier)?
    ;

/**
 * COMMIT statement
 * COMMIT [RETRY n [ELSE {statements} [AND] (FAIL|CONTINUE)]]
 */
commitStatement
    : COMMIT (RETRY INTEGER_LITERAL (ELSE (LBRACE (scriptStatement SEMICOLON?)+ RBRACE (AND (FAIL | CONTINUE))? | (FAIL | CONTINUE)))?)?
    ;

/**
 * ROLLBACK statement
 */
rollbackStatement
    : ROLLBACK
    ;

// ============================================================================
// UTILITY STATEMENTS
// ============================================================================

explainStatement
    : EXPLAIN statement
    ;

profileStatement
    : PROFILE statement
    ;

/**
 * LOCK statement
 * LOCK TYPE type1, type2, ...
 * LOCK BUCKET bucket1, bucket2, ...
 */
lockStatement
    : LOCK (TYPE | BUCKET) identifier (COMMA identifier)*
    ;

sleepStatement
    : SLEEP expression
    ;

consoleStatement
    : CONSOLE DOT identifier expression
    ;

// ============================================================================
// DATABASE MANAGEMENT
// ============================================================================

importDatabaseStatement
    : IMPORT DATABASE (url)? (WITH settingList)?
    ;

exportDatabaseStatement
    : EXPORT DATABASE (url)? (WITH settingList)?
    ;

backupDatabaseStatement
    : BACKUP DATABASE (url)? (WITH settingList)?
    ;

checkDatabaseStatement
    : CHECK DATABASE
      (TYPE identifier (COMMA identifier)*)?
      (BUCKET (identifier | INTEGER_LITERAL) (COMMA (identifier | INTEGER_LITERAL))*)?
      (RECORD rid (COMMA rid)*)?
      (FIX)?
      // Issue #6090: opt-in reclaim of ORPHAN EDGE RECORDS (edge records no vertex's edge list references).
      // Deliberately its own clause rather than part of FIX - see DatabaseChecker.setDeleteOrphanEdgeRecords.
      (DELETE ORPHANS)?
      // Issue #7952: opt-in removal of records that do not satisfy their own type's existence constraints.
      // Deliberately its own clause too, and for a sharper reason than the other two - ALTER PROPERTY ... MANDATORY
      // TRUE on a populated type makes every record it holds a finding. See DatabaseChecker.setDeleteInvalidRecords.
      (DELETE INVALID RECORDS)?
      // Issue #6189: opt-in reclaim of files this node holds that no schema component was ever built for.
      // Deliberately its own clause too - see DatabaseChecker.setReclaimUnreferencedFiles.
      (RECLAIM UNREFERENCED FILES)?
      // Issue #6360: the tier of checking that DECODES the data instead of reconciling what describes it. See
      // DatabaseChecker.setDeep.
      (DEEP)?
      (COMPRESS)?
    ;

/**
 * Emergency repair: recreate a deleted DOCUMENT record at the exact RID it used to hold, so existing references to
 * that RID stay valid. Refuses if the slot is occupied by a live record. See LocalBucket.restoreRecordAtPosition.
 */
restoreDocumentStatement
    : RESTORE DOCUMENT identifier RID rid
      ( SET updateItem (COMMA updateItem)*
      | CONTENT (json | jsonArray | inputParameter)
      )?
    ;

/**
 * Emergency repair: recreate a deleted VERTEX record at the exact RID it used to hold, then rebuild its adjacency
 * from every surviving edge that still names it - restoring structure only (the vertex's own property values are
 * not recoverable from its edges; SET/CONTENT lets the caller supply them if known from another source).
 */
restoreVertexStatement
    : RESTORE VERTEX identifier RID rid
      ( SET updateItem (COMMA updateItem)*
      | CONTENT (json | jsonArray | inputParameter)
      )?
    ;

/**
 * Emergency repair: recreate a deleted EDGE record at the exact RID it used to hold, with the given OUT/IN
 * endpoints. If those vertices' adjacency lists still reference this RID (the usual case this repairs), no further
 * reconnection is needed - only the edge record itself was missing.
 */
restoreEdgeStatement
    : RESTORE EDGE identifier RID rid
      FROM rid TO rid
      ( SET updateItem (COMMA updateItem)*
      | CONTENT (json | jsonArray | inputParameter)
      )?
    ;

alignDatabaseStatement
    : ALIGN DATABASE
    ;

// ============================================================================
// FUNCTION MANAGEMENT
// ============================================================================

defineFunctionStatement
    : DEFINE FUNCTION identifier DOT identifier STRING_LITERAL
      (PARAMETERS LBRACKET parameterList RBRACKET)?
      (LANGUAGE identifier)?
    ;

parameterList
    : identifier (COMMA identifier)*
    ;

// ============================================================================
// CLAUSES
// ============================================================================

/**
 * FROM clause - specifies data source(s)
 */
fromClause
    : fromItem
    ;

// The guard on a bare alias: "FROM T FACETS facets: brand TERMS" also reads as the alias FACETS followed by a facet on the
// parameter :brand. That is the only text both readings accept (with any other facet alias X, "alias FACETS, then X :p" dies
// on the facet body, and UNWIND is no identifier), so the guard refuses the alias only for FACETS FACETS ':'. The predicate
// runs whenever the alias alternative is predicted or entered; the decision already used adaptivePredict (WHERE, LIMIT and
// SKIP are identifiers too) and LA(1) != FACETS settles it at once for every other alias
fromItem
    : rid (COMMA rid)*                                               # fromRids
    | LBRACKET RBRACKET                                              # fromEmptyArray
    | LBRACKET rid (COMMA rid)* RBRACKET                            # fromRidArray
    | LBRACKET inputParameter (COMMA inputParameter)* RBRACKET      # fromParamArray
    | inputParameter                                                 # fromParam
    | BUCKET_IDENTIFIER                                             # fromBucket
    | BUCKET_NUMBER_IDENTIFIER                                      # fromBucket
    | BUCKET_NAMED_PARAM                                            # fromBucketParameter
    | BUCKET_POSITIONAL_PARAM                                       # fromBucketParameter
    | bucketList                                                    # fromBucketList
    | indexIdentifier                                               # fromIndex
    | schemaIdentifier                                              # fromSchema
    | LPAREN statement RPAREN (modifier)* ({_input.LA(1) != FACETS || _input.LA(2) != FACETS || _input.LA(3) != COLON}? AS? identifier)?         # fromSubquery
    | functionCall ({_input.LA(1) != FACETS || _input.LA(2) != FACETS || _input.LA(3) != COLON}? AS? identifier)?                                 # fromFunctionCall
    | identifier (modifier)* ({_input.LA(1) != FACETS || _input.LA(2) != FACETS || _input.LA(3) != COLON}? AS? identifier)?                      # fromIdentifier
    ;

bucketList
    : BUCKET COLON LBRACKET identifier (COMMA identifier)* RBRACKET
    ;

indexIdentifier
    : INDEX_COLON identifier
    | INDEXVALUES_IDENTIFIER
    | INDEXVALUESASC_IDENTIFIER
    | INDEXVALUESDESC_IDENTIFIER
    ;

schemaIdentifier
    : SCHEMA_IDENTIFIER
    ;

/**
 * LET clause - defines variables
 */
letClause
    : LET letItem (COMMA letItem)*
    ;

/**
 * WHERE clause - filters records
 */
whereClause
    : orBlock
    ;

orBlock
    : andBlock (OR andBlock)*
    ;

andBlock
    : notBlock (AND notBlock)*
    ;

notBlock
    : NOT? conditionBlock
    ;

conditionBlock
    : TRUE                                                              # trueCondition
    | FALSE                                                             # falseCondition
    | NULL                                                              # nullCondition
    | expression IS NOT? NULL                                           # isNullCondition
    | expression IS NOT? DEFINED                                        # isDefinedCondition
    | expression NOT? IN (LPAREN (expression (COMMA expression)*)? RPAREN | expression) # inCondition
    | expression NOT? BETWEEN expression AND expression                 # betweenCondition
    | expression CONTAINS (LPAREN whereClause RPAREN | expression)      # containsCondition
    | expression CONTAINSALL (LPAREN whereClause RPAREN | expression)   # containsAllCondition
    | expression CONTAINSANY (LPAREN whereClause RPAREN | expression)   # containsAnyCondition
    | expression CONTAINSKEY expression                                 # containsKeyCondition
    | expression CONTAINSVALUE expression                               # containsValueCondition
    | expression CONTAINSTEXT expression                                # containsTextCondition
    | expression NOT? LIKE expression                                    # likeCondition
    | expression NOT? ILIKE expression                                  # ilikeCondition
    | expression MATCHES expression                                     # matchesCondition
    | expression INSTANCEOF (identifier | STRING_LITERAL)               # instanceofCondition
    | expression comparisonOperator expression                          # comparisonCondition
    | functionCall                                                      # functionCallCondition
    | LPAREN whereClause RPAREN                                         # parenthesizedCondition
    ;

comparisonOperator
    : EQ | EQEQ | NE | NEQ | LT | GT | LE | GE | NSEQ
    | NEAR | WITHIN
    ;

/**
 * GROUP BY clause
 */
groupBy
    : GROUP_BY expression (COMMA expression)*
    ;

/**
 * ORDER BY clause
 */
orderBy
    : ORDER_BY orderByItem (COMMA orderByItem)*
    ;

orderByItem
    : LPAREN expression orderDirection? RPAREN    // OrientDB-style: (expr ASC/DESC)
    | expression orderDirection?
    ;

/**
 * Order direction - supports ASC/DESC keywords, TRUE/FALSE boolean alternatives,
 * and input parameters (for parameterized queries).
 * TRUE = ASC (ascending, the default), FALSE = DESC (descending).
 * The boolean/parameter alternatives allow setting sort direction via HTTP API params.
 */
orderDirection
    : ASC | TRUE | DESC | FALSE | inputParameter
    ;

/**
 * UNWIND clause
 */
unwind
    // the FACETS guard of the FROM aliases, see fromItem
    : UNWIND expression ({_input.LA(1) != FACETS || _input.LA(2) != FACETS || _input.LA(3) != COLON}? AS? identifier)?
      (COMMA expression ({_input.LA(1) != FACETS || _input.LA(2) != FACETS || _input.LA(3) != COLON}? AS? identifier)?)*
    ;

/**
 * SKIP_KW clause. OFFSET is the PostgreSQL spelling of the same clause and is accepted as its alias: the Postgres wire
 * protocol speaks PostgreSQL, and OFFSET is a reserved word there, so a client can only write it as this clause
 * (issue #12973). The word stays an identifier as well, so a column named OFFSET is still readable. OFFSET takes the optional
 * ROW / ROWS noise word of SQL:2008 and PostgreSQL (OFFSET n ROWS), the shape ORMs emit in front of FETCH FIRST (issue #13772).
 */
skip
    : SKIP_KW expression
    | OFFSET expression (ROW | ROWS)?
    ;

/**
 * LIMIT clause, in the three spellings PostgreSQL clients and ORMs emit (issue #13772):
 * - LIMIT n
 * - LIMIT ALL, no limit at all: the statement carries no LIMIT. ALL is an identifier too, and this alternative comes first so it
 *   wins the ambiguity; a property named ALL as the row count would have been an error at run time anyway
 * - FETCH { FIRST | NEXT } [n] { ROW | ROWS } ONLY, the SQL:2008 form: LIMIT n, and n defaults to 1. FETCH ... WITH TIES is not
 *   supported. The statement rules accept it wherever they accept LIMIT, in the same position: SELECT takes it before or after
 *   SKIP / OFFSET, MATCH (skip? limit?) only after
 */
limit
    : LIMIT ALL
    | LIMIT expression
    | FETCH (FIRST | NEXT) expression? (ROW | ROWS) ONLY
    ;

/**
 * FACETS clause (columnar faceting), on the outermost SELECT only:
 * FACETS [alias:] expression TERMS|RANGES|HISTOGRAM|HIERARCHY|DISTINCT|STATS options [, ...]
 * facetBody is a labeled-alternative rule so that further facet kinds can be appended as new alternatives.
 */
facetsClause
    : FACETS facetItem (COMMA facetItem)*
    ;

facetItem
    : (identifier COLON)? expression facetBody
    ;

facetBody
    : TERMS facetTermsOption*                                                                     # termsFacet
    | RANGES LPAREN facetRange (COMMA facetRange)* RPAREN (DEFAULT STRING_LITERAL)? facetFilter?    # rangesFacet
    | HISTOGRAM (CALENDAR | FIXED) facetInterval facetHistogramOption*                            # histogramFacet
    | HIERARCHY facetHierarchyOption*                                                             # hierarchyFacet
    | DISTINCT (PRECISION INTEGER_LITERAL)? facetFilter?                                          # distinctFacet
    | STATS facetFilter?                                                                          # statsFacet
    ;

facetTermsOption
    : TOP pInteger
    | MIN_COUNT pInteger
    | ORDER_BY (COUNT | VALUE) (ASC | DESC)?
    | INCLUDE arrayLiteral
    | MISSING
    | AFTER expression
    | facetFilter
    ;

facetHierarchyOption
    : TOP pInteger
    | MIN_COUNT pInteger
    | facetFilter
    ;

facetHistogramOption
    : TIMEZONE STRING_LITERAL
    | OFFSET STRING_LITERAL
    | MIN_COUNT pInteger
    | BOUNDS LBRACKET facetBound COMMA facetBound RBRACKET
    | facetFilter
    ;

facetFilter
    : FILTER whereClause
    ;

// a half-open range [from, to), with an optional key
facetRange
    : LBRACKET facetBound COMMA facetBound RPAREN (AS STRING_LITERAL)?
    ;

// STAR is an unbounded end
facetBound
    : STAR
    | MINUS? (INTEGER_LITERAL | FLOATING_POINT_LITERAL)
    | STRING_LITERAL
    | inputParameter
    ;

facetInterval
    : STRING_LITERAL
    | INTEGER_LITERAL
    | FLOATING_POINT_LITERAL
    ;

/**
 * TIMEOUT clause
 */
timeout
    : TIMEOUT expression (EXCEPTION | RETURN)?
    ;

/**
 * Projection - list of expressions to return. STAR may appear at any position (issue #11570): the builder places every STAR
 * first, which is how Projection.toString renders it, so an explicit item wins over a same-named column of the record.
 */
projection
    : DISTINCT? (STAR | projectionItem) (COMMA (STAR | projectionItem))*
    ;

projectionItem
    : BANG? expression nestedProjection? (AS? identifier)?
    ;

// ============================================================================
// EXPRESSIONS
// ============================================================================

/**
 * Expression hierarchy with left recursion for operator precedence
 * Includes null coalescing operator (??)
 * Note: parenthesizedWhereExpr is placed LAST among non-left-recursive alternatives
 * so ANTLR tries mathExpression first for pure expressions like (1 + 2).
 */
expression
    : expression SC_OR expression                                       # arrayConcat
    | expression NULL_COALESCING expression                             # nullCoalescing
    | mathExpression                                                    # mathExpr
    | NULL                                                              # nullLiteral
    | TRUE                                                              # trueLiteral
    | FALSE                                                             # falseLiteral
    | rid                                                               # ridLiteral
    | json                                                              # jsonLiteral
    | LPAREN whereClause RPAREN                                         # parenthesizedWhereExpr
    ;

/**
 * Math expressions with operator precedence
 * Precedence (highest to lowest):
 * 1. Unary +/-
 * 2. *, /, %
 * 3. +, -
 * 4. <<, >>, >>>
 * 5. &
 * 6. ^
 * 7. |
 * The cast x::type binds tighter than all of them, as in PostgreSQL ('-x::int' is '-(x::int)'). It is two adjacent COLON tokens, not
 * a token of its own, so the lexer reads every existing text as before (bucket::x is still one token, {a::x} still a map entry
 * whose value is the parameter :x): no existing rule can be followed by two colons.
 */
mathExpression
    : mathExpression COLON COLON {_input.LT(-2).getStopIndex() + 1 == _input.LT(-1).getStartIndex()}? identifier
      ({_input.LT(-1).getText().equalsIgnoreCase("DOUBLE") && _input.LT(1).getText().equalsIgnoreCase("PRECISION")}? identifier)? # castSuffix
    | (PLUS | MINUS) mathExpression                                    # unary
    | mathExpression (STAR | SLASH | REM) mathExpression               # multiplicative
    | mathExpression (PLUS | MINUS) mathExpression                     # additive
    | mathExpression (LSHIFT | RSHIFT | RUNSIGNEDSHIFT) mathExpression # shift
    | mathExpression BIT_AND mathExpression                            # bitwiseAnd
    | mathExpression XOR mathExpression                                # bitwiseXor
    | mathExpression BIT_OR mathExpression                             # bitwiseOr
    | baseExpression                                                   # base
    ;

/**
 * Base expressions - literals, identifiers, function calls
 */
baseExpression
    : INTEGER_LITERAL                                                   # integerLiteral
    | FLOATING_POINT_LITERAL                                            # floatLiteral
    | (STRING_LITERAL | RID_STRING) modifier*                          # stringLiteral
    | CHARACTER_LITERAL modifier*                                       # charLiteral
    | INTEGER_RANGE                                                     # integerRange
    | ELLIPSIS_INTEGER_RANGE                                            # ellipsisIntegerRange
    | THIS                                                              # thisLiteral
    | identifier (DOT propertyName)* methodCall* arraySelector* modifier* # identifierChain
    | {_input.LT(1).getText().equalsIgnoreCase("cast") && _input.LA(2) == LPAREN}?
      identifier LPAREN expression AS identifier identifier? RPAREN     # castFunction
    | functionCall                                                      # functionCallExpr
    | inputParameter modifier*                                          # inputParam
    | LPAREN statement RPAREN modifier*                                 # parenthesizedStmt
    | LPAREN expression RPAREN modifier*                                # parenthesizedExpr
    | arrayLiteral modifier*                                            # arrayLit
    | mapLiteral modifier*                                              # mapLit
    | LBRACKET expression FOR identifier IN expression (WHERE whereClause)? RBRACKET # listComprehension
    | caseExpression modifier*                                          # caseExpr
    | extendedCaseExpression modifier*                                  # extendedCaseExpr
    | NULL modifier*                                                    # nullBaseExpr
    ;

/**
 * Simple CASE expression
 * CASE WHEN condition THEN result [WHEN condition THEN result]* [ELSE result] END
 */
caseExpression
    : CASE caseAlternative+ (ELSE expression)? END
    ;

caseAlternative
    : WHEN whereClause THEN expression
    ;

/**
 * Extended CASE expression (with test expression)
 * CASE expression WHEN value THEN result [WHEN value THEN result]* [ELSE result] END
 */
extendedCaseExpression
    : CASE expression extendedCaseAlternative+ (ELSE expression)? END
    ;

extendedCaseAlternative
    : WHEN expression THEN expression
    ;

/**
 * Function call
 * Allows STAR (*) as parameter for aggregate functions like COUNT(*), SUM(*), etc.
 * Allows DISTINCT before the arguments of an aggregate function: COUNT(DISTINCT x), SUM(DISTINCT x), etc. (issue #8889)
 * Supports method call chains: out('Follows').out('Follows')
 * Supports array selectors: someFunc()[0]
 * Supports modifiers: someFunc().asString()
 * Supports nested projections: list({x:1}):{x} (processed before methodCall/arraySelector/modifier)
 */
functionCall
    : identifier LPAREN (STAR | DISTINCT? expression (COMMA expression)*)? RPAREN nestedProjection* methodCall* arraySelector* modifier*
    ;

/**
 * Method call on an expression
 */
methodCall
    : DOT identifier LPAREN (expression (COMMA expression)*)? RPAREN
    ;

/**
 * Array selector [index] or [start..end] or [condition]
 * Supports:
 * - Single index: [0]
 * - Range: [0..5] or [0...5]
 * - Condition filter: [name = 'John']
 * - RID: [#12:0]
 */
arraySelector
    : LBRACKET (expression | rid | inputParameter) (COMMA (expression | rid | inputParameter))+ RBRACKET  # arrayMultiSelector
    | LBRACKET expression? RANGE expression? RBRACKET                         # arrayRangeSelector
    | LBRACKET expression? ELLIPSIS expression? RBRACKET                      # arrayEllipsisSelector
    | LBRACKET whereClause RBRACKET                                           # arrayConditionSelector
    | LBRACKET comparisonOperator expression RBRACKET                         # arrayFilterSelector
    | LBRACKET LIKE expression RBRACKET                                       # arrayLikeSelector
    | LBRACKET ILIKE expression RBRACKET                                      # arrayIlikeSelector
    | LBRACKET IN expression RBRACKET                                         # arrayInSelector
    | LBRACKET NOT IN expression RBRACKET                                     # arrayNotInSelector
    | LBRACKET expression comparisonOperator expression RBRACKET              # arrayBinaryCondSelector
    | LBRACKET (expression | rid | inputParameter) RBRACKET                  # arraySingleSelector
    ;

/**
 * Expression modifier (e.g., .asString(), .size(), .keys())
 * Supports both property access (.identifier) and method calls (.identifier(args))
 */
modifier
    : DOT STAR
    | DOT propertyName (LPAREN (expression (COMMA expression)*)? RPAREN)?
    | arraySelector
    ;

/**
 * Input parameter (?, :name, $1)
 *
 * Any word names a parameter after the colon, the keywords included: nothing else in the grammar puts a keyword right after
 * a colon that begins an expression, and ":before" beside a working ":after" was a syntax error (#12140). The keywords the
 * identifier rule does not take are those of mapKeyword, which a map key admits for the same reason, and MAXDEPTH.
 */
inputParameter
    : HOOK
    | COLON (identifier | MAXDEPTH | mapKeyword)
    | DOLLAR INTEGER_LITERAL
    ;

/**
 * Array literal [1, 2, 3]
 */
arrayLiteral
    : LBRACKET (expression (COMMA expression)*)? RBRACKET
    ;

/**
 * Map literal {key: value, ...}
 */
// "@rid" is lexed as RID_STRING, for the {"@rid": expr} RID form, so a plain map entry cannot spell it, and no map literal
// could carry the key every document read back as JSON has: the MERGE/CONTENT of one failed to parse (#9971). It is admitted
// in a map of two entries or more, which the RID form never is - a single-entry {"@rid": expr} must stay a RID, and an
// expression reaches mapLit (through mathExpr) before ridLiteral. The two alternatives part on the token after the brace, so
// an ordinary map literal costs the prediction nothing more than before
mapLiteral
    : LBRACE (mapEntry (COMMA mapEntryOrRid)*)? RBRACE
    | LBRACE RID_STRING COLON expression (COMMA mapEntryOrRid)+ RBRACE
    ;

mapEntry
    // MAXDEPTH is a keyword of TRAVERSE, not a general identifier (it would be swallowed as a projection alias there),
    // but it is a documented option key of the path functions, so a map key may spell it unquoted (#9148)
    : (identifier | MAXDEPTH | STRING_LITERAL | mapKeyword) COLON expression
    // "index:" is one token (the target of SELECT FROM index:...), so {index: 1} reaches here as that token and the value
    | INDEX_COLON expression
    // so are "bucket:1", "bucket:x" and "schema:x" written without a space: one token holding the key and the value
    | (BUCKET_NUMBER_IDENTIFIER | BUCKET_IDENTIFIER | SCHEMA_IDENTIFIER)
    ;

/**
 * The keywords the identifier rule does not take. Between the brace or comma of a map literal and its colon a word can only be
 * a key, so every keyword is one there: the option bags of the functions are keyed by plain words ({parallel: true} for astar(),
 * {timeout: ...}, {unique: ...}), and a key that happened to be a keyword was a syntax error that only quoting avoided (#10788).
 * MapKeyKeywordsTest walks the lexer's vocabulary, so a keyword added to the lexer and to neither rule fails it.
 */
mapKeyword
    : SELECT | TRAVERSE | MATCH | INSERT | CREATE | DELETE | UPDATE | UPSERT | FROM | INTO | INCREMENT
    | AND | OR | NOT | IS | NULL | TRUE | FALSE | DEFINED | DEFINE | BY | COLLATE | ASC | DESC | TIMEOUT
    | FOR | FOREACH | BREAK | RETURN | CASE | WHEN | THEN | END | BUCKET | PAGESIZE | SCHEMA | POLYMORPHIC
    | NULL_STRATEGY | LET | UNWIND | DEFAULTS | APPLY | UNIQUE | NOTUNIQUE | FULL_TEXT | STRATEGY | DEPTH_FIRST
    | BREADTH_FIRST | BACKUP | WAIT | RETRY | UNSAFE | BEFORE | PARALLEL | COMPRESS | GLOBAL | TRIGGER
    | FIX | BATCH | LIKE | ILIKE | BETWEEN | CONTAINSALL | CONTAINSANY | CONTAINSKEY | CONTAINSVALUE | CONTAINSTEXT
    | MATCHES | INSTANCEOF
    ;

mapEntryOrRid
    : mapEntry
    | RID_STRING COLON expression
    ;

/**
 * JSON literal (for CONTENT clauses, etc.)
 */
json
    : mapLiteral
    ;

// ============================================================================
// BASIC TYPES
// ============================================================================

/**
 * Record ID: #bucket:position, #link:bucket:position for a record of a linked database, or {rid: expression}
 * Supports negative cluster IDs: #-1:-1
 * <p>
 * The two numbers of a RID are tokens of the rule itself, not a rule each: a list of thousands of RIDs is the FROM target of a
 * statement that is parsed on every execution (issue #13239), and a rule context per number is more than the number costs.
 */
rid
    : LBRACE (RID_ATTR | RID_STRING) COLON expression RBRACE
    | HASH? bucketSign=MINUS? bucket=INTEGER_LITERAL COLON positionSign=MINUS? position=INTEGER_LITERAL
    | HASH link=INTEGER_LITERAL COLON bucket=INTEGER_LITERAL COLON positionSign=MINUS? position=INTEGER_LITERAL
    ;

/**
 * Positive integer
 */
pInteger
    : INTEGER_LITERAL
    ;

/**
 * URL - file://, http://, https://, or classpath:// URLs
 */
url
    : FILE_URL
    | HTTP_URL
    | HTTPS_URL
    | CLASSPATH_URL
    | STRING_LITERAL  // Also allow quoted strings as URLs for backward compatibility
    ;

/**
 * Setting list for WITH clause (e.g., WITH key1 = value1, key2 = value2)
 */
settingList
    : setting (COMMA setting)*
    ;

setting
    : identifier EQ expression
    ;

/**
 * Property name - a plain identifier or the reserved keyword FROM (issue #5092).
 * FROM cannot join the general identifier rule: it would make "SELECT FROM Type" (projection-less
 * SELECT) ambiguous. In property-name positions it is unambiguous: always after a DOT
 * (Type.From, chain.From), inside the parenthesized property list of CREATE INDEX, or right
 * after SET/ADD/PUT/INCREMENT and their commas. Bare references (SELECT From, WHERE From = ...)
 * still require back-tick quoting, like any other fully reserved keyword.
 */
propertyName
    : identifier
    | FROM
    ;

/**
 * Identifier - plain or quoted
 */
identifier
    : IDENTIFIER
    | QUOTED_IDENTIFIER
    | THIS
    | RID_ATTR
    | RID_ID_ATTR
    | RID_POS_ATTR
    | PROPS_ATTR
    | CAT_ATTR
    | OUT_ATTR
    | IN_ATTR
    | TYPE_ATTR
    // Allow common keywords as identifiers
    | NAME
    | VALUE
    | VALUES
    | TYPE
    | TYPES
    | STATUS
    | COUNT
    // Allow DISTINCT as a function name (e.g. distinct(*), distinct(field)) for backward compatibility.
    // As the whole projection it is still translated to the DISTINCT clause; nested usage raises a clear error.
    | DISTINCT
    | DATE
    | TIME
    | TIMESTAMP
    | DEFAULT
    | KEY
    | DUPLICATE
    | FORMAT
    | CUSTOM
    | SKIP_KW
    | START
    | CONTENT
    | RID
    | ADD
    | SET
    | IF
    | METADATA
    | VERTEX
    | EDGE
    | LIMIT
    | LINK
    | IN
    | ERROR_KW
    | PROFILE
    | HIDDEN_KW
    | AS
    | WHERE
    | WHILE
    | INDEX
    | LANGUAGE
    | DOCUMENT
    | VIEW
    | REFRESH
    | RESTORE
    | EVERY
    | SECOND
    | MINUTE
    | HOUR
    | MANUAL
    | INCREMENTAL
    | MATERIALIZED
    | CONTINUOUS
    | AGGREGATE
    | TIMESERIES
    | TAGS
    | FIELDS
    | RETENTION
    | COMPACTION_INTERVAL
    | SHARDS
    | DAYS
    | HOURS
    | MINUTES
    | SECONDS
    | PRECISION
    | NANOSECOND
    | MICROSECOND
    | MILLISECOND
    | INTERVAL
    | DOWNSAMPLING
    | POLICY
    | GRANULARITY
    | CODEC
    | CCH
    // Additional keywords allowed as identifiers (matching JavaCC parser)
    | PROPERTY
    | BUCKETS
    | BUCKETSELECTIONSTRATEGY
    | DATABASE
    | SUPERTYPE
    | EXTENDS
    | ENGINE
    | ALTER
    | DROP
    | TRUNCATE
    | REBUILD
    | EXPORT
    | IMPORT
    | CHECK
    | EXPLAIN
    | MOVE
    | BEGIN
    | COMMIT
    | ROLLBACK
    | LOCK
    | SLEEP
    | CONSOLE
    | PUT
    | REMOVE
    | MERGE
    | RECORD
    | TO
    | OF
    | OFFSET
    | FETCH
    | FIRST
    | NEXT
    | ROW
    | ROWS
    | ONLY
    | WITH
    | WITHIN
    | NEAR
    | MINDEPTH
    | ON
    | OFF
    | OPTIONAL
    | EXISTS
    | ELSE
    | CONTINUE
    | FAIL
    | ITEM
    | ALIASES
    | ALIGN
    | EXCEPTION
    | FIND
    | REFERENCES
    | ADDBUCKET
    | REMOVEBUCKET
    | ORPHANS
    | RECLAIM
    | UNREFERENCED
    | FILES
    | INVALID
    | RECORDS
    | DEEP
    | FORCE
    | RENAME
    | SYNC
    | OPTIMIZE
    | INVERSE
    | GRANT
    | REVOKE
    | READ
    | EXECUTE
    | ALL
    | NONE
    | FUNCTION
    | PARAMETERS
    | ISOLATION
    | DEPTH_ALIAS
    | PATH_ALIAS
    | IDENTIFIED
    | SYSTEM
    | UNIDIRECTIONAL
    | LIGHTWEIGHT
    // CONTAINS is allowed as an identifier so that dot-path function calls like geo.contains(...)
    // parse correctly (the parser sees "contains" as the second segment of the identifier chain).
    // Note: this means CONTAINS cannot be used as a reserved infix operator in future SQL extensions
    // (e.g. "WHERE tags CONTAINS 'value'") without introducing a grammar conflict. Any such operator
    // would need a distinct keyword or a separate production rule.
    | CONTAINS
    | MODE
    | GRAPH
    | ANALYTICAL
    | AUTO
    | PROPERTIES
    | COMPACTION
    | COMPACT
    | THRESHOLD
    | OVERWRITE
    // FACETS clause keywords (columnar faceting): still valid property names
    | FACETS
    | TERMS
    | TOP
    | FILTER
    | INCLUDE
    | MIN_COUNT
    | MISSING
    | RANGES
    | HISTOGRAM
    | HIERARCHY
    | STATS
    | AFTER
    | CALENDAR
    | FIXED
    | TIMEZONE
    | BOUNDS
    | RETURNING
    ;
