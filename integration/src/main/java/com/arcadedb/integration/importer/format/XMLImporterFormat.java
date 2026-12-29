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
package com.arcadedb.integration.importer.format;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.integration.importer.AnalyzedEntity;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.integration.importer.AnalyzedSchema;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.integration.importer.ImporterContext;
import com.arcadedb.integration.importer.ImporterSettings;
import com.arcadedb.integration.importer.Parser;
import com.arcadedb.integration.importer.SourceSchema;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FileUtils;

import javax.xml.XMLConstants;
import javax.xml.namespace.QName;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

public class XMLImporterFormat implements FormatImporter {
  @Override
  public void load(final SourceSchema sourceSchema, final AnalyzedEntity.EntityType entityType, final Parser parser,
      final DatabaseInternal database,
      final ImporterContext context, final ImporterSettings settings) throws IOException {
    try {
      final int objectNestLevel = settings.getIntValue("objectNestLevel", 1);

      // THE ROUTE'S -*SkipEntries AND -*PropertiesInclude, RESOLVED ONCE: -vertices READS THE VERTEX ONES, -documents AND THE
      // -url ROUTE (DATABASE, WHICH STORES VERTICES FOR BACKWARD COMPATIBILITY) THE DOCUMENT ONES, AS CSVImporterFormat.skipEntries()
      // MAPS DOCUMENT, DATABASE TO -documentsSkipEntries (ISSUE #14277)
      final boolean vertexRoute = entityType == AnalyzedEntity.EntityType.VERTEX;
      final Long skipEntries = vertexRoute ? settings.verticesSkipEntries : settings.documentsSkipEntries;
      final Set<String> includedProperties = ImporterSettings.includedProperties(
          vertexRoute ? settings.vertexPropertiesInclude : settings.documentPropertiesInclude);

      if (entityType == AnalyzedEntity.EntityType.DATABASE)
        replacePlaceholderTypes(database, context);

      final XMLInputFactory xmlFactory = newXmlInputFactory();
      final XMLStreamReader xmlReader = xmlFactory.createXMLStreamReader(parser.getInputStream());

      int nestLevel = 0;

      String entityName = null;
      String lastName = null;
      String lastContent = null;

      final Map<String, Object> object = new LinkedHashMap<>();

      while (xmlReader.hasNext()) {
        final int eventType = xmlReader.next();

        switch (eventType) {
        case XMLStreamReader.COMMENT:
        case XMLStreamReader.SPACE:
          // IGNORE IT
          break;

        case XMLStreamReader.START_ELEMENT:
          if (nestLevel == objectNestLevel) {
            // Use qualified name (with namespace prefix if present)
            final String qualifiedName = getQualifiedName(xmlReader.getName());
            if (entityType == AnalyzedEntity.EntityType.DOCUMENT) {
              entityName = qualifiedName;  // No v_ prefix for documents
            } else {
              entityName = "v_" + qualifiedName;  // v_ prefix for vertices (including DATABASE for backward compatibility)
            }

            // CLEAR THE MAP FOR THE NEW RECORD
            object.clear();
            lastName = null;
            lastContent = null;

            // GET ELEMENT'S ATTRIBUTES AS PROPERTIES (with namespace prefix if present)
            for (int i = 0; i < xmlReader.getAttributeCount(); ++i)
              object.put(getQualifiedName(xmlReader.getAttributeName(i)), xmlReader.getAttributeValue(i));
          } else if (nestLevel == objectNestLevel + 1) {
            // GET ELEMENT'S SUB-NODES AS PROPERTIES
            if (lastName != null)
              object.put(lastName, emptyWhenNoContent(lastContent));

            lastName = getQualifiedName(xmlReader.getName());
            // A NEW SUB-ELEMENT STARTS WITH NO TEXT OF ITS OWN: WITHOUT THIS, AN EMPTY OR SELF-CLOSING ELEMENT
            // INHERITED THE PREVIOUS SIBLING'S VALUE (ISSUE #6813)
            lastContent = null;
          }

          ++nestLevel;
          break;

        case XMLStreamReader.END_ELEMENT:
          if (lastName != null) {
            object.put(lastName, emptyWhenNoContent(lastContent));
            if (nestLevel == objectNestLevel + 2) {
              // THE PROPERTY ELEMENT ITSELF IS CLOSING (DEEPER ENDS ARE ITS OWN DESCENDANTS, WHOSE TEXT STILL FEEDS
              // THE PROPERTY, SO LEAVE THE STATE ALONE THERE): THE NEXT SIBLING MUST START FROM SCRATCH RATHER THAN
              // INHERIT THIS VALUE (ISSUE #6813)
              lastName = null;
              lastContent = null;
            }
          }

          LogManager.instance().log(this, Level.FINE, "</%s> (nestLevel=%d)", null, xmlReader.getName(), nestLevel);

          --nestLevel;

          if (nestLevel == objectNestLevel) {
            context.parsed.incrementAndGet();

            // -documentsSkipEntries / -verticesSkipEntries DROP THE FIRST N OBJECTS, COUNTED IN skippedRecords. A SKIPPED OBJECT
            // IS STILL PARSED, SO IT COUNTS TOWARDS -parsingLimitEntries BELOW, AS A SKIPPED JSON RECORD DOES. THE break LEAVES
            // ONLY THE switch: THE LIMIT CHECK STILL RUNS, AND THE NEXT OBJECT'S START_ELEMENT CLEARS object AND lastName
            if (skipEntries != null && context.parsed.get() <= skipEntries) {
              context.skippedRecords.incrementAndGet();
              break;
            }
            // IN PLACE: object IS CLEARED AT THE NEXT OBJECT'S START_ELEMENT, AND fromMap() BELOW COPIES IT
            ImporterSettings.retainIncluded(object, includedProperties);

            // Create record based on entityType
            final MutableDocument record;
            if (entityType == AnalyzedEntity.EntityType.DOCUMENT) {
              // Ensure document type exists
              if (!database.getSchema().existsType(entityName))
                database.getSchema().createDocumentType(entityName);

              record = database.newDocument(entityName);
              record.fromMap(object);
              database.async().createRecord(record, newDocument -> context.createdDocuments.incrementAndGet());
            } else if (entityType == AnalyzedEntity.EntityType.VERTEX || entityType == AnalyzedEntity.EntityType.DATABASE) {
              // DATABASE creates vertices for backward compatibility
              if (!database.getSchema().existsType(entityName))
                database.getSchema().createVertexType(entityName);
              else
                checkIsVertexType(database, entityName);

              record = database.newVertex(entityName);
              record.fromMap(object);
              database.async().createRecord(record, newDocument -> context.createdVertices.incrementAndGet());
            } else {
              throw new IllegalArgumentException("XMLImporterFormat only supports DOCUMENT and VERTEX entity types, got: " + entityType);
            }
          }
          break;

        case XMLStreamReader.ATTRIBUTE:
          ++nestLevel;
          LogManager.instance()
              .log(this, Level.FINE, "- attribute %s attributes=%d (nestLevel=%d)", null, xmlReader.getName(),
                  xmlReader.getAttributeCount(), nestLevel);
          break;

        case XMLStreamReader.CHARACTERS:
        case XMLStreamReader.CDATA:
          final String text = xmlReader.getText();
          if (!text.isEmpty() && !"\n".equals(text)) {
            final String trimmedText = text.trim();
            // Only update lastContent if there's actual non-whitespace content
            // This prevents whitespace between elements from erasing previously captured content
            if (!trimmedText.isEmpty()) {
              if (settings.trimText)
                lastContent = trimmedText;
              else
                lastContent = text;
            }
            // If trimmedText is empty (whitespace-only), keep the previous lastContent value
          }
          // Note: We no longer set lastContent to null for empty/newline-only text
          // This preserves content when there's formatting whitespace in the XML
          break;

        default:
          // IGNORE IT
        }

        // '>=' AND NOT '>': context.parsed IS INCREMENTED ONCE PER COMPLETED OBJECT, SO A STRICT COMPARISON ONLY
        // BREAKS ONCE THE COUNT HAS PASSED THE LIMIT - AND THE OBJECT THAT TRIPPED IT HAS ALREADY BEEN HANDED TO
        // database.async().createRecord(). '-parsingLimitEntries N' IMPORTED N+1 ENTRIES, WHILE THE SAME FLAG ON THE
        // VECTOR ROUTE (TextEmbeddingsImporterLSM, THROUGH parser.limit()) STOPPED AT N (ISSUE #7341).
        // -parsingLimitBytes IS THE SAME IDEA MEASURED IN BYTES READ FROM THE SOURCE RATHER THAN OBJECTS PARSED,
        // AND WAS SILENTLY IGNORED HERE LIKE EVERY OTHER FORMAT (ISSUE #7482). xmlReader.getLocation() RATHER THAN
        // parser.getPosition(): THE LATTER IS THE UNDERLYING InputStream'S READ POSITION, WHICH A BUFFERING
        // XMLStreamReader FILLS FAR AHEAD OF THE EVENT IT HAS ACTUALLY HANDED BACK, MAKING THE BYTE BUDGET AS COARSE
        // AS ONE BUFFER FULL. getCharacterOffset() IS THE PARSER'S OWN LOGICAL POSITION IN THE DOCUMENT, THE SAME
        // GRANULARITY CSVImporterFormat.analyze() ALREADY GETS FROM ITS TOKENIZER'S currentChar(). ASSUMES THE
        // FACTORY'S Location TRACKS IT (THE JDK's BUILT-IN STAX IMPLEMENTATION DOES); PER THE XMLStreamReader
        // CONTRACT AN IMPLEMENTATION THAT DOES NOT IS ALLOWED TO ANSWER -1, WHICH WOULD MAKE THIS GUARD A SILENT
        // NO-OP (-1 > limit IS NEVER true) RATHER THAN FAIL LOUDLY.
        if ((settings.parsingLimitEntries > 0 && context.parsed.get() >= settings.parsingLimitEntries)
            || (settings.parsingLimitBytes > 0 && xmlReader.getLocation().getCharacterOffset() > settings.parsingLimitBytes))
          break;
      }

      // WAIT FOR ALL ASYNC OPERATIONS TO COMPLETE
      database.async().waitCompletion();

    } catch (final Exception e) {
      // THE RECORDS ALREADY HANDED TO THE ASYNC WORKERS SETTLE BEFORE THE FAILURE REACHES THE CALLER
      try {
        database.async().waitCompletion();
      } catch (final Exception completionFailure) {
        e.addSuppressed(completionFailure);
      }
      throw new ImportException("Error on importing from source '" + parser.getSource() + "'", e);
    }
  }

  @Override
  public SourceSchema analyze(final AnalyzedEntity.EntityType entityType, final Parser parser, final ImporterSettings settings,
      final AnalyzedSchema analyzedSchema) {
    // `analysisLimitEntries` IS THE ONE REAL SETTING (WITH A DEFAULT OF 10000), SHARED WITH CSVImporterFormat.
    // `analyzingLimitEntries` WAS THIS FORMAT'S OWN MISSPELLED, DEFAULT-LESS COPY: KEPT HERE, IF EXPLICITLY PASSED,
    // AS A DEPRECATED ALIAS SO A SCRIPT THAT SET IT STILL WORKS (ISSUE #7485). getLongValue, NOT getIntValue: THE
    // FIELD IT FALLS BACK TO IS A long, AND THE DEPRECATED ALIAS SHOULD ACCEPT THE SAME RANGE.
    final boolean deprecatedAliasSet = settings.options.containsKey("analyzingLimitEntries");
    final long analyzingLimitEntries = deprecatedAliasSet ?
        settings.getLongValue("analyzingLimitEntries", 0) : settings.analysisLimitEntries;
    if (deprecatedAliasSet && settings.options.containsKey("analysisLimitEntries"))
      LogManager.instance().log(this, Level.WARNING,
          "Both the deprecated -analyzingLimitEntries and the current -analysisLimitEntries were set; using the "
              + "deprecated -analyzingLimitEntries value (%d)", null, analyzingLimitEntries);
    final int objectNestLevel = settings.getIntValue("objectNestLevel", 1);

    long parsedObjects = 0;

    final String currentUnit = parser.isCompressed() ? "uncompressed " : "";
    final String totalUnit = parser.isCompressed() ? "compressed " : "";

    try {
      parser.reset();

      final XMLInputFactory xmlFactory = newXmlInputFactory();

      final XMLStreamReader xmlReader = xmlFactory.createXMLStreamReader(parser.getInputStream());

      int nestLevel = 0;

      boolean parsedStructure = false;

      String entityName = null;
      String lastName = null;
      String lastContent = null;

      while (xmlReader.hasNext()) {
        final int eventType = xmlReader.next();

        switch (eventType) {
        case XMLStreamReader.COMMENT:
        case XMLStreamReader.SPACE:
          // IGNORE IT
          break;

        case XMLStreamReader.START_ELEMENT:
          LogManager.instance()
              .log(this, Level.FINE, "<%s> attributes=%d (nestLevel=%d)", null, xmlReader.getName(), xmlReader.getAttributeCount(),
                  nestLevel);

          if (nestLevel == objectNestLevel) {
            // Use qualified name (with namespace prefix if present), consistent with load method
            final String qualifiedName = getQualifiedName(xmlReader.getName());
            if (entityType == AnalyzedEntity.EntityType.DOCUMENT) {
              entityName = qualifiedName;  // No v_ prefix for documents
            } else {
              entityName = "v_" + qualifiedName;  // v_ prefix for vertices (including DATABASE for backward compatibility)
            }

            // CLEAR THE PER-RECORD STATE, THE SAME WAY load() DOES
            lastName = null;
            lastContent = null;

            // GET ELEMENT'S ATTRIBUTES AS PROPERTIES (with namespace prefix if present)
            for (int i = 0; i < xmlReader.getAttributeCount(); ++i)
              analyzedSchema.getOrCreateEntity(entityName, entityType)
                  .getOrCreateProperty(getQualifiedName(xmlReader.getAttributeName(i)), xmlReader.getAttributeValue(i));
          } else if (nestLevel == objectNestLevel + 1) {
            // GET ELEMENT'S SUB-NODES AS PROPERTIES
            if (lastName != null)
              analyzedSchema.getOrCreateEntity(entityName, entityType).getOrCreateProperty(lastName, emptyWhenNoContent(lastContent));

            lastName = getQualifiedName(xmlReader.getName());
            // SEE THE SAME COMMENT IN load(): THE SCHEMA ANALYSIS INHERITED THE SIBLING'S VALUE TOO (ISSUE #6813)
            lastContent = null;
          }

          ++nestLevel;
          break;

        case XMLStreamReader.END_ELEMENT:
          if (lastName != null) {
            analyzedSchema.getOrCreateEntity(entityName, entityType).getOrCreateProperty(lastName, emptyWhenNoContent(lastContent));
            if (nestLevel == objectNestLevel + 2) {
              // SEE THE SAME COMMENT IN load() (ISSUE #6813)
              lastName = null;
              lastContent = null;
            }
          }

          LogManager.instance().log(this, Level.FINE, "</%s> (nestLevel=%d)", null, xmlReader.getName(), nestLevel);

          --nestLevel;

          if (nestLevel == objectNestLevel) {
            ++parsedObjects;

            if (!parsedStructure)
              parsedStructure = true;

            if (parsedObjects % 10000 == 0) {
              LogManager.instance().log(this, Level.INFO, "- Parsed %d XML objects (%s%s/%s%s)", null, parsedObjects, currentUnit,
                  FileUtils.getSizeAsString(parser.getPosition()), totalUnit, FileUtils.getSizeAsString(parser.getTotal()));
            }
          }
          break;

        case XMLStreamReader.ATTRIBUTE:
          ++nestLevel;
          LogManager.instance()
              .log(this, Level.FINE, "- attribute %s attributes=%d (nestLevel=%d)", null, xmlReader.getName(),
                  xmlReader.getAttributeCount(), nestLevel);
          break;

        case XMLStreamReader.CHARACTERS:
        case XMLStreamReader.CDATA:
          final String text = xmlReader.getText();
          if (!text.isEmpty() && !"\n".equals(text)) {
            final String trimmedText = text.trim();
            // Only update lastContent if there's actual non-whitespace content
            // This prevents whitespace between elements from erasing previously captured content
            if (!trimmedText.isEmpty()) {
              if (settings.trimText)
                lastContent = trimmedText;
              else
                lastContent = text;
            }
            // If trimmedText is empty (whitespace-only), keep the previous lastContent value
          }
          // Note: We no longer set lastContent to null for empty/newline-only text
          // This preserves content when there's formatting whitespace in the XML
          break;

        default:
          // IGNORE IT
        }

        // SAME OFF-BY-ONE AND SAME FIX AS load()'S -parsingLimitEntries ABOVE: parsedObjects IS INCREMENTED ONCE PER
        // COMPLETED OBJECT, SO A STRICT COMPARISON ANALYZED N+1 OF THEM (ISSUE #7341)
        if (analyzingLimitEntries > 0 && parsedObjects >= analyzingLimitEntries)
          break;

        // CSVImporterFormat.analyze() HAS HONOURED analysisLimitBytes SINCE ITS INTRODUCTION; XML HAD NO EQUIVALENT
        // GUARD AT ALL, SO SCHEMA ANALYSIS ON A SOURCE WITH FEW BUT HUGE OBJECTS WAS UNBOUNDED (ISSUE #7485).
        // xmlReader.getLocation().getCharacterOffset() RATHER THAN parser.getPosition(): SEE THE SAME CHOICE IN
        // load()'S -parsingLimitBytes GUARD ABOVE (ISSUE #7482) - THE PARSER'S OWN LOGICAL POSITION, NOT THE
        // UNDERLYING BUFFERED STREAM'S READ-AHEAD POSITION.
        if (settings.analysisLimitBytes > 0 && xmlReader.getLocation().getCharacterOffset() > settings.analysisLimitBytes)
          break;
      }

    } catch (final XMLStreamException e) {
      // IGNORE IT: THE LOAD PASS READS THE SAME DOCUMENT AND REFUSES IT WHEN IT IS MALFORMED

    } catch (final Exception e) {
      // A SOURCE THAT COULD NOT BE READ, AS CSVImporterFormat.analyze() ANSWERS IT: THIS USED TO RETURN null, WHICH ENDED THE
      // IMPORT WITH result OK AND NOTHING LOADED (ISSUE #11309)
      throw new ImportException("Error on importing XML", e);
    }

    // END OF PARSING. THIS DETERMINES THE TYPE
    analyzedSchema.endParsing();

    return new SourceSchema(this, parser.getSource(), analyzedSchema);
  }

  @Override
  public String getFormat() {
    return "XML";
  }

  @Override
  public void checkSchema(final AnalyzedSchema analyzedSchema, final AnalyzedEntity.EntityType entityType, final DatabaseInternal database,
      final ImporterContext context) {
    if (entityType != AnalyzedEntity.EntityType.VERTEX && entityType != AnalyzedEntity.EntityType.DATABASE)
      return;

    // THE ANALYZED SCHEMA IS SHARED BY THE SOURCES OF THE IMPORT: ONLY THE ENTITIES OF THIS ROUTE BECOME VERTICES
    for (final AnalyzedEntity entity : analyzedSchema.getEntities())
      if (entity.getType() == entityType && database.getSchema().existsType(entity.getName()))
        checkIsVertexType(database, entity.getName());
  }

  private static void checkIsVertexType(final DatabaseInternal database, final String typeName) {
    if (!(database.getSchema().getType(typeName) instanceof VertexType))
      throw new ImportException("Type '" + typeName + "' already exists and is not a vertex type");
  }

  /**
   * {@code updateDatabaseSchema()} declares the entities of a {@code DATABASE} source as document types, while this format loads
   * vertices: the ones it has just created, still empty, become vertex types before anything is loaded. All of them, so the types
   * of elements a parsing limit leaves out can be loaded by a later import.
   */
  private static void replacePlaceholderTypes(final DatabaseInternal database, final ImporterContext context) {
    for (final String typeName : context.placeholderTypes) {
      if (!database.getSchema().existsType(typeName))
        continue;

      // ONLY WHAT IS STILL AN EMPTY PLAIN DOCUMENT TYPE, AS IT WAS CREATED
      final DocumentType type = database.getSchema().getType(typeName);
      if (type instanceof VertexType || type instanceof EdgeType || database.countType(typeName, true) > 0)
        continue;

      database.getSchema().dropType(typeName);
      database.getSchema().createVertexType(typeName);
    }
    context.placeholderTypes.clear();
  }

  /**
   * An element that was opened and closed without any character content has the empty string as its text content, not
   * the previous sibling's value (issue #6813) and not {@code null}: {@code <b></b>} and {@code <b/>} both become an
   * empty property rather than a missing or {@code null} one.
   */
  private static String emptyWhenNoContent(final String lastContent) {
    return lastContent != null ? lastContent : "";
  }

  /**
   * Gets the qualified name for an XML element or attribute.
   * If the element has a namespace prefix, returns "prefix_localName".
   * Otherwise, returns just the local name.
   * This is important for RDF imports where namespace prefixes distinguish different vocabularies.
   *
   * @param qName the QName from the XML reader
   * @return the qualified name with prefix if present, or just the local name
   */
  private static String getQualifiedName(final QName qName) {
    final String prefix = qName.getPrefix();
    final String localPart = qName.getLocalPart();
    if (prefix != null && !prefix.isEmpty()) {
      return prefix + "_" + localPart;
    }
    return localPart;
  }

  /**
   * The factory both passes read the source with. Coalescing: without it the JDK parser hands the text of one element over as
   * several events, split at every entity or character reference ({@code &amp;}, {@code &#233;}) and around a CDATA section,
   * and the passes, which keep the text of the last event, stored {@code Al &amp; Bo &lt;3} as {@code 3} (issue #12044). The
   * graph route's {@code XmlRowSource} already coalesces.
   */
  private static XMLInputFactory newXmlInputFactory() {
    final XMLInputFactory xmlFactory = XMLInputFactory.newInstance();
    xmlFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    xmlFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    // DISABLE DTD PROCESSING AND EXTERNAL ENTITIES TO PREVENT XXE AND ENTITY-EXPANSION (BILLION LAUGHS) ATTACKS
    xmlFactory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    xmlFactory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
    xmlFactory.setProperty(XMLInputFactory.IS_COALESCING, true);
    return xmlFactory;
  }
}
