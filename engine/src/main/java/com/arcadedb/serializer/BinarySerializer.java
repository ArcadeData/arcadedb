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
package com.arcadedb.serializer;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.compression.CompressionFactory;
import com.arcadedb.compression.LZ4Compression;
import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DataEncryption;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.EmbeddedModifier;
import com.arcadedb.database.EmbeddedModifierProperty;
import com.arcadedb.database.LinkedBinary;
import com.arcadedb.database.ExternalValueRecord;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.ExternalBucketNotFoundException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripeDirectory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.hash.HashIndexBucket;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.function.sql.geo.GeoUtils;
import com.arcadedb.database.BaseDocument;
import com.arcadedb.database.DocumentInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.Interruptions;

import org.locationtech.spatial4j.context.SpatialContext;
import org.locationtech.spatial4j.io.ShapeWriter;
import org.locationtech.spatial4j.io.SupportedFormats;
import org.locationtech.spatial4j.shape.Circle;
import org.locationtech.spatial4j.shape.Point;
import org.locationtech.spatial4j.shape.Rectangle;
import org.locationtech.spatial4j.shape.Shape;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.LocalDate;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

/**
 * Default serializer implementation.
 * <p>
 * TODO: check on storing all the property ids at the beginning of the buffer, so to partial deserialize values is much more
 * <p>
 * TODO: efficient, because it doesn't need to unmarshall all the values first.
 */
public class BinarySerializer {
  /**
   * Header bytes a property-less record written by {@code GraphBatch} before #7448 is short of: its header end offset
   * points at the property count instead of past it. See {@link #checkPropertyCount}.
   */
  private static final int LEGACY_EMPTY_HEADER_SHORTFALL = -1;

  private final BinaryComparator comparator = new BinaryComparator();
  private       Class<?>         dateImplementation;
  private       Class<?>         dateTimeImplementation;
  // #8158: java.util.Date and java.util.Calendar stop at the millisecond, so a DATETIME_MICROS/DATETIME_NANOS column
  // is materialised as LocalDateTime under them - the class the write side already converts those columns to
  private       Class<?>         subMillisDateTimeImplementation;
  private       DataEncryption   dataEncryption;
  // told when the class a DATE or DATETIME value is held as changes, whichever route changed it (issue #10104)
  private volatile  Runnable         implementationChangeListener;

  // Cached WKT writer for fast Point serialization (avoid recreating writer for each Point)
  private static volatile ShapeWriter cachedWktWriter;

  /**
   * Process-cumulative count of records whose OLD buffer could not be parsed by
   * {@link #findExistingExternalRids}. Each parse failure means the record's external blobs (if any) were
   * NOT discovered and could be left as orphans in the paired bucket. CHECK DATABASE surfaces this counter
   * so an operator can see corruption-driven leaks accumulating without waiting for the next bucket scan.
   * Static so the value survives instance churn and tracks the JVM lifetime.
   */
  private static final AtomicLong externalRidScanFailures = new AtomicLong(0);

  /** Returns the JVM-cumulative count of {@link #findExistingExternalRids} parse failures since process start. */
  public static long getExternalRidScanFailures() {
    return externalRidScanFailures.get();
  }

  /**
   * Issue #7163: no longer declares a checked {@code ClassNotFoundException}. An unresolvable date-implementation
   * class name is a configuration error and is reported as {@link ConfigurationException}, so no caller has to
   * decide what to do with a checked exception that only ever meant "this server is misconfigured".
   */
  public BinarySerializer(final ContextConfiguration configuration) {
    readConfiguration(configuration);
  }

  /**
   * Takes the settings the serializer depends on from {@code configuration}: at construction, and again whenever the database's
   * configuration changes, including the {@code configuration.json} an open loads after the serializer was built.
   */
  public void readConfiguration(final ContextConfiguration configuration) {
    setDateImplementation(configuration.getValue(GlobalConfiguration.DATE_IMPLEMENTATION));
    setDateTimeImplementation(configuration.getValue(GlobalConfiguration.DATE_TIME_IMPLEMENTATION));
    fixedWidthFloatArraysEnabled = configuration.getValueAsBoolean(GlobalConfiguration.SERIALIZER_FIXED_WIDTH_FLOAT_ARRAYS);
  }

  private static final BooleanSupplier ALWAYS = () -> true;

  /**
   * How long the read of an EXTERNAL value waits for a commit caught half published, before it is refused as a conflict: the time a
   * lock is waited for by default. A publication takes microseconds unless the storage stalls under it.
   */
  private static final long EXTERNAL_VALUE_WAIT_NANOS = TimeUnit.SECONDS.toNanos(5);

  /**
   * {@link GlobalConfiguration#SERIALIZER_FIXED_WIDTH_FLOAT_ARRAYS}: false keeps every float and double array in the varint
   * form, whatever {@link #fixedWidthFloatArrays} answers, so the files stay readable by a build before the fixed-width form.
   */
  private volatile boolean fixedWidthFloatArraysEnabled;

  /**
   * Whether a {@code float[]} / {@code double[]} is written in its fixed-width form ({@link BinaryTypes#TYPE_ARRAY_OF_FLOATS_FIXED},
   * {@link BinaryTypes#TYPE_ARRAY_OF_DOUBLES_FIXED}) rather than as varints (issue #10856). Always, unless the database is
   * replicated: a node of a build that predates the form cannot read it, so the HA layer answers "only once every peer
   * advertises that it decodes it", and the varint form, which every build reads, is written until then.
   */
  private volatile BooleanSupplier fixedWidthFloatArrays = ALWAYS;

  /** Sets who decides whether float and double arrays are written in their fixed-width form; {@code null} restores "always". */
  public void setFixedWidthFloatArrays(final BooleanSupplier policy) {
    this.fixedWidthFloatArrays = policy != null ? policy : ALWAYS;
  }

  /**
   * Whether the database is labelled so that no build which cannot decode the fixed-width form opens it (issue #12234). False
   * keeps the varint form. True by default: a serializer that is not a database's own has no files to label. The database sets
   * it when it opens and when its configuration changes, so writing an array costs one more volatile read and never a rename.
   */
  private volatile boolean fixedWidthFloatArraysFenced = true;

  /** Tells the serializer whether its database carries the rollback fence of {@link #fixedWidthFloatArraysFenced}. */
  public void setFixedWidthFloatArraysFenced(final boolean fenced) {
    this.fixedWidthFloatArraysFenced = fenced;
  }

  /**
   * The type byte a value of binary type {@code type} is STORED under in a record: the fixed-width form of a float or double
   * array when {@link #fixedWidthFloatArrays} allows it and {@link #fixedWidthFloatArraysFenced} is set, {@code type} itself
   * otherwise. Only the record's own type bytes go through here; an index key is written under its declared type, so an index
   * page never changes form.
   */
  private byte storageTypeOf(final byte type) {
    if (!fixedWidthFloatArraysEnabled || !fixedWidthFloatArraysFenced)
      return type;
    if (type == BinaryTypes.TYPE_ARRAY_OF_FLOATS)
      return fixedWidthFloatArrays.getAsBoolean() ? BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED : type;
    if (type == BinaryTypes.TYPE_ARRAY_OF_DOUBLES)
      return fixedWidthFloatArrays.getAsBoolean() ? BinaryTypes.TYPE_ARRAY_OF_DOUBLES_FIXED : type;
    return type;
  }

  /** A {@code Float[]} with no null element (a null one makes the value a TYPE_LIST, see BinaryTypes.getTypeFromValue). */
  private static float[] unbox(final Float[] boxed) {
    final float[] values = new float[boxed.length];
    for (int i = 0; i < boxed.length; i++)
      values[i] = boxed[i];
    return values;
  }

  private static double[] unbox(final Double[] boxed) {
    final double[] values = new double[boxed.length];
    for (int i = 0; i < boxed.length; i++)
      values[i] = boxed[i];
    return values;
  }

  public Binary serialize(final DatabaseInternal database, final Record record) {
    return switch (record.getRecordType()) {
      case Document.RECORD_TYPE, EmbeddedDocument.RECORD_TYPE -> serializeDocument(database, (MutableDocument) record);
      case Vertex.RECORD_TYPE -> serializeVertex(database, (MutableVertex) record);
      case Edge.RECORD_TYPE -> serializeEdge(database, (MutableEdge) record);
      case EdgeSegment.RECORD_TYPE -> serializeEdgeContainer((EdgeSegment) record);
      case StripeDirectory.RECORD_TYPE -> ((StripeDirectory) record).getContent();
      case ExternalValueRecord.RECORD_TYPE -> ((ExternalValueRecord) record).getContent();
      default -> throw new IllegalArgumentException("Cannot serialize a record of type=" + record.getRecordType());
    };
  }

  /**
   * Read-only serialization: renders the record into a buffer without touching the paired external bucket. The value
   * of a property flagged EXTERNAL is serialized INLINE (it is already in memory, deserialized by the read that got
   * us here) instead of being written to the external bucket, and the orphan-cleanup pass is skipped entirely.
   * <p>
   * Use it on a read path, where the caller has to materialize a record an {@code AfterRecordReadListener} handed
   * back modified: {@link com.arcadedb.database.ImmutableDocument#checkForLazyLoading()} and
   * {@link com.arcadedb.database.BaseRecord#reload()} are the two such callers. Going through {@link #serialize}
   * there makes a plain read create or update records in the external bucket, and lets orphan cleanup DELETE them,
   * wherever the read happens to be running (issue #5770).
   * <p>
   * The buffer that comes back is complete and self-contained for READING: every value resolves without a second
   * lookup. It carries no TYPE_EXTERNAL pointer though, so it is not a substitute for the stored record: a later
   * update of that same in-memory record cannot recover the RIDs of its external blobs from it and will allocate
   * new ones, leaving the previous blobs to the orphan scan. That is the accepted cost of not writing on a read.
   * <p>
   * Record types that have no properties at all (edge segments, stripe directories, external value records) never
   * reach the external bucket, so they fall through to the normal {@link #serialize} path unchanged.
   *
   * @param database the database
   * @param record   the record to serialize
   *
   * @return a buffer with EXTERNAL property values rendered inline
   */
  public Binary serializeForRead(final DatabaseInternal database, final Record record) {
    return switch (record.getRecordType()) {
      case Document.RECORD_TYPE, EmbeddedDocument.RECORD_TYPE -> serializeDocument(database, (Document) record, true);
      case Vertex.RECORD_TYPE -> serializeVertex(database, (VertexInternal) record, true);
      case Edge.RECORD_TYPE -> serializeEdge(database, (Edge) record, true);
      default -> serialize(database, record);
    };
  }

  public Binary serializeDocument(final DatabaseInternal database, final Document document) {
    return serializeDocument(database, document, false);
  }

  public Binary serializeDocument(final DatabaseInternal database, final Document document, final boolean readOnly) {
    Binary header = ((BaseRecord) document).getBuffer();

    final DatabaseContext.DatabaseContextTL context = database.getContext();

    final boolean serializeProperties;
    if (header == null || (document instanceof MutableDocument mutableDocument && mutableDocument.isDirty())) {
      header = context.getTemporaryBuffer1();
      header.putByte(document.getRecordType()); // RECORD TYPE
      serializeProperties = true;
    } else {
      // COPY THE CONTENT (THE BUFFER IS IMMUTABLE)
      header = header.copyOfContent();
      header.position(Binary.BYTE_SERIALIZED_SIZE);
      serializeProperties = false;
    }

    if (serializeProperties)
      return serializeProperties(database, document, header, context.getTemporaryBuffer2(), readOnly);

    return header;
  }

  public Binary serializeVertex(final DatabaseInternal database, final VertexInternal vertex) {
    return serializeVertex(database, vertex, false);
  }

  public Binary serializeVertex(final DatabaseInternal database, final VertexInternal vertex, final boolean readOnly) {
    Binary header = ((BaseRecord) vertex).getBuffer();

    final DatabaseContext.DatabaseContextTL context = database.getContext();

    final boolean serializeProperties;
    // A vertex whose properties were never decoded has them as its buffer holds them (reading or changing one decodes them first),
    // so what made it dirty is an edge-list head: the serialization copies the buffer and writes the two heads below, instead of
    // decoding the properties of the record (a 1,024-float embedding among them) to encode them again, unchanged
    if (header == null || (vertex instanceof MutableVertex mutableVertex && mutableVertex.isDirty()
        && mutableVertex.arePropertiesLoaded())) {
      header = context.getTemporaryBuffer1();
      header.putByte(vertex.getRecordType()); // RECORD TYPE
      serializeProperties = true;
    } else {
      // COPY THE CONTENT (THE BUFFER IS IMMUTABLE)
      header = header.copyOfContent();
      header.position(Binary.BYTE_SERIALIZED_SIZE);
      serializeProperties = false;
    }

    // WRITE OUT AND IN EDGES POINTER FIRST, THEN SERIALIZE THE VERTEX PROPERTIES (AS A DOCUMENT)
    final RID outEdges = vertex.peekOutEdgesHeadChunk();
    if (outEdges != null) {
      header.putInt(outEdges.getBucketId());
      header.putLong(outEdges.getPosition());
    } else {
      header.putInt(-1);
      header.putLong(-1);
    }

    final RID inEdges = vertex.peekInEdgesHeadChunk();
    if (inEdges != null) {
      header.putInt(inEdges.getBucketId());
      header.putLong(inEdges.getPosition());
    } else {
      header.putInt(-1);
      header.putLong(-1);
    }

    if (serializeProperties)
      return serializeProperties(database, vertex, header, context.getTemporaryBuffer2(), readOnly);

    return header;
  }

  public Binary serializeEdge(final DatabaseInternal database, final Edge edge) {
    return serializeEdge(database, edge, false);
  }

  public Binary serializeEdge(final DatabaseInternal database, final Edge edge, final boolean readOnly) {
    // AN ENDPOINT THAT IS NULL IS NOT WRITTEN AT ALL (serializeValue SKIPS A NULL), SO THE RECORD WOULD START WITH ITS PROPERTIES
    // WHERE THE TWO VERTEX POINTERS ARE READ BACK: AN EDGE POINTING AT ARBITRARY RECORDS THAT CANNOT BE DECODED AGAIN (#12418)
    final RID out = edge.getOut();
    final RID in = edge.getIn();
    if (out == null || in == null)
      throw new SerializationException(
          "Cannot serialize the edge " + edge.getIdentity() + " of type '" + edge.getTypeName() + "' without its " + (out == null ?
              "@out" :
              "@in") + " vertex: an edge is created between two vertices (Vertex.newEdge() or CREATE EDGE)");

    Binary header = ((BaseRecord) edge).getBuffer();

    final DatabaseContext.DatabaseContextTL context = database.getContext();

    final boolean serializeProperties;
    if (header == null || (edge instanceof MutableEdge mutableEdge && mutableEdge.isDirty())) {
      header = context.getTemporaryBuffer1();
      header.putByte(edge.getRecordType()); // RECORD TYPE
      serializeProperties = true;
    } else {
      // COPY THE CONTENT (THE BUFFER IS IMMUTABLE)
      header = header.copyOfContent();
      header.position(Binary.BYTE_SERIALIZED_SIZE);
      serializeProperties = false;
    }

    // WRITE OUT AND IN EDGES POINTER FIRST, THEN SERIALIZE THE VERTEX PROPERTIES (AS A DOCUMENT)
    writeGraphPointer(header, out);
    writeGraphPointer(header, in);

    if (serializeProperties)
      return serializeProperties(database, edge, header, context.getTemporaryBuffer2(), readOnly);

    return header;
  }

  public Binary serializeEdgeContainer(final EdgeSegment record) {
    return record.getContent();
  }

  public Set<String> getPropertyNames(final Database database, final Binary buffer, final RID rid) {
    final Set<String> result = new LinkedHashSet<>();
    try {
      final int initialPosition = buffer.position();
      final int headerEndOffset = buffer.getInt(); // HEADER-SIZE
      final int properties = checkPropertyCount(buffer, headerEndOffset, initialPosition);

      if (properties == 0)
        // EMPTY: NO NAME, AND NO NEED TO REACH THE DICTIONARY
        return result;

      final Dictionary dictionary = dictionaryOf(database);
      for (int i = 0; i < properties; ++i) {
        final int nameId = (int) buffer.getUnsignedNumber();
        buffer.getUnsignedNumber(); //contentPosition
        final String name = dictionary.getNameById(nameId);
        result.add(name);
      }
    } catch (final DatabaseIsClosedException | DatabaseLinkException e) {
      // A CLOSED DATABASE IS NOT A DAMAGED RECORD: LET THE CALLER SEE IT, AS db.query() DOES (SAME AT EVERY CATCH BELOW)
      throw e;
    } catch (Exception e) {
      Interruptions.rethrowIfInterruption(e);
      LogManager.instance().log(this, Level.WARNING, "Possible corrupted record %s, returning %d names read so far", e, rid,
          result.size());
    }
    return result;
  }

  /**
   * @return a NEW, mutable {@link java.util.LinkedHashMap} the caller owns, in the order the record stores its properties, empty when
   * the record has none or cannot be read. Callers rely on it: {@code ImmutableDocument.toMap()} adds its metadata to the result
   * as it is, without a defensive copy (issue #10098), so an answer that was cached or immutable would break them.
   */
  public Map<String, Object> deserializeProperties(final Database database, final Binary buffer,
      final EmbeddedModifier embeddedModifier, final RID rid, final String... fieldNames) {
    return deserializeProperties(database, buffer, embeddedModifier, rid, false, null, fieldNames);
  }

  /**
   * The lenient form of {@link #deserializeProperties}, telling the caller whether it lost anything (issue #10955): the first
   * part of the content that did not decode is described in {@code damage[0]}, which stays null when the whole record decoded.
   * A caller that writes the record back must not do so from a map that lacks what could not be read.
   */
  public Map<String, Object> deserializePropertiesReportingDamage(final Database database, final Binary buffer,
      final EmbeddedModifier embeddedModifier, final RID rid, final String[] damage) {
    return deserializeProperties(database, buffer, embeddedModifier, rid, false, damage);
  }

  /**
   * The strict form of {@link #deserializeProperties}, for the integrity check (CHECK DATABASE DEEP): a header that does
   * not parse or a property that does not decode is thrown instead of being logged and skipped. The lenient form keeps
   * a partly damaged record usable, which is right for every read - and which is also why a record whose content was
   * overwritten reads as a record with a property less, and nothing short of this form can tell.
   *
   * @throws SerializationException on the first part of the content that does not decode
   */
  public Map<String, Object> deserializePropertiesStrict(final Database database, final Binary buffer, final RID rid) {
    return deserializeProperties(database, buffer, null, rid, true, null);
  }

  private Map<String, Object> deserializeProperties(final Database database, final Binary buffer,
      final EmbeddedModifier embeddedModifier, final RID rid, final boolean strict, final String[] damage,
      final String... fieldNames) {
    final Map<String, Object> values = new LinkedHashMap<>();
    try {
      final int initialPosition = buffer.position();
      final int headerEndOffset = buffer.getInt();
      final int properties = checkPropertyCount(buffer, headerEndOffset, initialPosition);

      if (properties == 0)
        // EMPTY: NOT FOUND
        return values;

      final int[] fieldIds = new int[fieldNames.length];

      final Dictionary dictionary = dictionaryOf(database);
      for (int i = 0; i < fieldNames.length; ++i)
        fieldIds[i] = dictionary.getIdByName(fieldNames[i], false);
      // A wide filter (every property of a wide record but the few a projection excludes, issue #12558) is searched, not
      // scanned, so the filter does not cost the number of properties times the number of names
      final boolean searchFilter = fieldIds.length > 8;
      if (searchFilter)
        Arrays.sort(fieldIds);

      // RESOLVED ONCE PER RECORD, NOT PER PROPERTY (#9997): THE OWNER AND THE TYPE THAT DECIDES WHETHER ITS STRINGS ARE
      // CONVERTED (#8572) ARE THE SAME FOR EVERY PROPERTY OF THE RECORD
      final Document owner = embeddedModifier != null ? embeddedModifier.getOwner() : null;
      final DocumentType conversionType = storedStringConversionType(owner);

      for (int i = 0; i < properties; ++i) {
        final int nameId = (int) buffer.getUnsignedNumber();
        final int contentPosition = (int) buffer.getUnsignedNumber();

        final int lastHeaderPosition = buffer.position();

        if (fieldIds.length > 0) {
          final boolean found;
          if (searchFilter)
            found = Arrays.binarySearch(fieldIds, nameId) >= 0;
          else {
            boolean scanned = false;
            // FILTER BY FIELD
            for (final int f : fieldIds)
              if (f == nameId) {
                scanned = true;
                break;
              }
            found = scanned;
          }

          if (!found)
            continue;
        }

        final String propertyName = dictionary.getNameById(nameId);

        // Per-property recovery: if one property's value is corrupted, skip it and keep the rest.
        // The header has been read already, so we can safely jump back and continue.
        try {
          buffer.position(headerEndOffset + contentPosition);

          final byte type = buffer.getByte();

          // ONLY A VALUE THAT CAN HOLD AN EMBEDDED DOCUMENT IS TOLD WHERE IT LIVES, AS IN readPropertyValue(): FOR EVERY
          // OTHER ONE THE MODIFIER WAS AN OBJECT PER PROPERTY READ THAT NOTHING USED
          final EmbeddedModifierProperty propertyModifier = owner != null && (type == BinaryTypes.TYPE_EMBEDDED
              || type == BinaryTypes.TYPE_LIST || type == BinaryTypes.TYPE_MAP || isExternalType(type)) ?
              new EmbeddedModifierProperty(owner, propertyName) :
              null;

          final Object propertyValue;
          if (isExternalType(type)) {
            propertyValue = readExternalPointer((DatabaseInternal) database, buffer, propertyModifier, type);
          } else {
            propertyValue = convertStoredString(database, conversionType, propertyName,
                deserializeValue(database, buffer, type, propertyModifier));
          }

          values.put(propertyName, propertyValue);
        } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
          // NOR IS A VALUE A COMMIT IS CHANGING UNDER THE READ: THE CALLER RETRIES (ISSUE #15897, SAME AT THE CATCHES OF THE OTHER READS).
          // NOR IS ONE WHOSE BUCKET WAS NOT FOUND, WHICH null WOULD HIDE AND A LATER WRITE OF THE RECORD WOULD LOSE (ISSUE #16270)
          throw e;
        } catch (Exception e) {
          Interruptions.rethrowIfInterruption(e);
          if (strict)
            throw new SerializationException("Property '" + propertyName + "' of record " + rid + " cannot be decoded: "
                + e.getMessage(), e);
          if (damage != null && damage[0] == null)
            damage[0] = "property '" + propertyName + "' of record " + rid + " cannot be decoded: " + e.getMessage();
          LogManager.instance().log(this, Level.WARNING,
              "Skipping corrupted property '%s' in record %s: %s", propertyName, rid, e.getMessage());
        }

        buffer.position(lastHeaderPosition);

        if (fieldIds.length > 0 && values.size() >= fieldIds.length)
          // ALL REQUESTED PROPERTIES ALREADY FOUND
          break;
      }
    } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
      throw e;
    } catch (Exception e) {
      Interruptions.rethrowIfInterruption(e);
      if (strict)
        throw e instanceof SerializationException serializationException ?
            serializationException :
            new SerializationException("Record " + rid + " cannot be decoded: " + e.getMessage(), e);
      if (damage != null && damage[0] == null)
        damage[0] = "record " + rid + " cannot be decoded: " + e.getMessage();
      LogManager.instance().log(this, Level.SEVERE, "Possible corrupted record %s, returning %d properties read so far", e, rid,
          values.size());
    }
    return values;
  }

  public boolean hasProperty(final Database database, final Binary buffer, final String fieldName, final RID rid) {
    try {
      final int initialPosition = buffer.position();
      final int headerEndOffset = buffer.getInt();
      final int properties = checkPropertyCount(buffer, headerEndOffset, initialPosition);
      if (properties == 0)
        // EMPTY: NOT FOUND
        return false;

      final int fieldId = dictionaryOf(database).getIdByName(fieldName, false);
      if (fieldId < 0)
        // A PROPERTY NAME IS ALWAYS WRITTEN THROUGH THE DICTIONARY: ONE IT DOES NOT KNOW IS IN NO RECORD
        return false;

      for (int i = 0; i < properties; ++i) {
        if (fieldId == (int) buffer.getUnsignedNumber())
          return true;
        buffer.getUnsignedNumber(); // contentPosition
      }
    } catch (final DatabaseIsClosedException | DatabaseLinkException e) {
      throw e;
    } catch (Exception e) {
      Interruptions.rethrowIfInterruption(e);
      LogManager.instance().log(this, Level.SEVERE, "Possible corrupted record %s", e, rid);
    }

    return false;
  }

  public Object deserializeProperty(final Database database, final Binary buffer, final EmbeddedModifier embeddedModifier,
      final String fieldName, final RID rid) {
    return deserializeProperty(database, buffer, embeddedModifier, fieldName, rid, null);
  }

  /**
   * Deserializes one property in a single pass over the record header, telling a property that is not in the record
   * ({@code absentValue} is returned) from one stored with a {@code null} value ({@code null} is returned). It answers
   * what {@link #hasProperty} followed by {@link #deserializeProperty(Database, Binary, EmbeddedModifier, String, RID)}
   * answered together, including on a corrupted record: a header that cannot be read means absent (as
   * {@link #hasProperty} says), a value that cannot be read after its name matched means {@code null}.
   */
  public Object deserializeProperty(final Database database, final Binary buffer, final EmbeddedModifier embeddedModifier,
      final String fieldName, final RID rid, final Object absentValue) {
    // ONLY THE OWNER OF THE MODIFIER IS USED: THE VALUE GETS A MODIFIER OF ITS OWN, NAMED AFTER ITS PROPERTY
    return deserializePropertyOf(database, buffer, embeddedModifier != null ? embeddedModifier.getOwner() : null, fieldName, rid,
        absentValue);
  }

  /**
   * {@link #deserializeProperty(Database, Binary, EmbeddedModifier, String, RID, Object)} for a property of
   * {@code owner}, the document whose content {@code buffer} is (null for none): an embedded document read from the
   * value is told it lives in that property of {@code owner}. Taking the owner rather than a modifier spares a caller
   * that reads a property per row the modifier it would build for every read, and this method builds one only for a
   * value that can hold an embedded document (issue #9496).
   */
  public Object deserializePropertyOf(final Database database, final Binary buffer, final Document owner, final String fieldName,
      final RID rid, final Object absentValue) {
    boolean found = false;
    try {
      final int initialPosition = buffer.position();
      final int headerEndOffset = buffer.getInt();
      final int properties = checkPropertyCount(buffer, headerEndOffset, initialPosition);

      if (properties == 0)
        // EMPTY: NOT FOUND
        return absentValue;

      final Dictionary dictionary = dictionaryOf(database);
      final int fieldId = dictionary.getIdByName(fieldName, false);
      if (fieldId < 0)
        // A PROPERTY NAME IS ALWAYS WRITTEN THROUGH THE DICTIONARY: ONE IT DOES NOT KNOW IS IN NO RECORD
        return absentValue;

      for (int i = 0; i < properties; ++i) {
        final int nameId = (int) buffer.getUnsignedNumber();
        final int contentPosition = (int) buffer.getUnsignedNumber();

        if (fieldId != nameId)
          continue;

        found = true;
        buffer.position(headerEndOffset + contentPosition);
        return readPropertyValue(database, buffer, owner, fieldName);
      }
    } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
      throw e;
    } catch (final Exception e) {
      Interruptions.rethrowIfInterruption(e);
      LogManager.instance().log(this, Level.SEVERE, "Possible corrupted record %s", e, rid);
      return found ? null : absentValue;
    }
    return absentValue;
  }

  /**
   * Finds, in one pass over the header of the record {@code buffer} holds (positioned at the start of its properties),
   * where the value of each wanted property starts, so a caller reading several properties of the same record walks
   * its header once instead of once per property (issue #9496).
   *
   * @param slotByNameId the index in {@code positions} of every wanted property, by its dictionary id; a negative
   *                     entry, or an id past the end of the array, for a property that is not wanted
   * @param positions    receives, for every wanted property, the position of its value in {@code buffer} - to pass to
   *                     {@link #deserializePropertyAt} - or -1 when the record does not have it
   * @param wanted       how many properties {@code slotByNameId} wants: the walk stops once it has found them all, so it
   *                     never reads more of the header than reading the last of them alone would
   *
   * @return false when the header cannot be read: the caller reads the properties one by one instead, which logs and
   * answers a damaged record the way a single read always did
   */
  public boolean locateProperties(final Binary buffer, final int[] slotByNameId, final int[] positions, final int wanted) {
    Arrays.fill(positions, -1);
    try {
      final int initialPosition = buffer.position();
      final int headerEndOffset = buffer.getInt();
      final int properties = checkPropertyCount(buffer, headerEndOffset, initialPosition);
      int found = 0;
      for (int i = 0; i < properties && found < wanted; ++i) {
        final int nameId = (int) buffer.getUnsignedNumber();
        final int contentPosition = (int) buffer.getUnsignedNumber();
        if (nameId >= 0 && nameId < slotByNameId.length) {
          final int slot = slotByNameId[nameId];
          if (slot >= 0 && positions[slot] < 0) {
            positions[slot] = headerEndOffset + contentPosition;
            ++found;
          }
        }
      }
      return true;
    } catch (final DatabaseIsClosedException | DatabaseLinkException e) {
      throw e;
    } catch (final Exception e) {
      Interruptions.rethrowIfInterruption(e);
      // NOT LOGGED HERE: THE CALLER READS EVERY PROPERTY ON ITS OWN, WHICH LOGS THE DAMAGED RECORD AS A SINGLE READ ALWAYS DID
      return false;
    }
  }

  /**
   * The value of the property {@code fieldName} of {@code owner}, starting at {@code position} of {@code buffer} as
   * {@link #locateProperties} found it: what {@link #deserializePropertyOf} answers for a property the record has.
   */
  public Object deserializePropertyAt(final Database database, final Binary buffer, final Document owner, final String fieldName,
      final RID rid, final int position) {
    try {
      buffer.position(position);
      return readPropertyValue(database, buffer, owner, fieldName);
    } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
      throw e;
    } catch (final Exception e) {
      Interruptions.rethrowIfInterruption(e);
      LogManager.instance().log(this, Level.SEVERE, "Possible corrupted record %s", e, rid);
      return null;
    }
  }

  /** Reads the value of the property {@code fieldName} of {@code owner}, {@code buffer} positioned at its type byte. */
  private Object readPropertyValue(final Database database, final Binary buffer, final Document owner, final String fieldName) {
    final byte type = buffer.getByte();

    // ONLY A VALUE THAT CAN HOLD AN EMBEDDED DOCUMENT IS TOLD WHERE IT LIVES: FOR EVERY OTHER ONE THE MODIFIER WAS AN
    // OBJECT PER PROPERTY READ THAT NOTHING USED. THE LIST IS deserializeValue()'s: IT PASSES THE MODIFIER ON ONLY FOR
    // TYPE_EMBEDDED AND, RECURSIVELY, TYPE_LIST AND TYPE_MAP, AND readExternalValue() HANDS IT TO deserializeValue()
    final EmbeddedModifierProperty propertyModifier = owner != null && (type == BinaryTypes.TYPE_EMBEDDED || type == BinaryTypes.TYPE_LIST
        || type == BinaryTypes.TYPE_MAP || isExternalType(type)) ? new EmbeddedModifierProperty(owner, fieldName) : null;

    if (isExternalType(type))
      return readExternalPointer((DatabaseInternal) database, buffer, propertyModifier, type);

    return convertStoredString(database, owner, fieldName, deserializeValue(database, buffer, type, propertyModifier));
  }

  /**
   * A String stored under a property the schema now declares as a native temporal type (OFFSET_TIME, LOCAL_TIME,
   * ZONED_DATETIME, DURATION) is the value as it was written before the property was declared, or before those types
   * existed: it is converted when read, and saved in the declared type the next time the record is written (issue
   * #8572). A String that cannot be converted is returned as it is, so a read never fails on it.
   */
  private static Object convertStoredString(final Database database, final Document owner, final String propertyName,
      final Object value) {
    if (!(value instanceof String))
      return value;
    return convertStoredString(database, storedStringConversionType(owner), propertyName, value);
  }

  /**
   * The type whose properties decide whether a String read from a record of {@code owner} is converted, or null when none
   * of them can be (issue #9997): the type remembers whether it, or a super type, declares a property of a type that
   * converts a stored String, so a record of a type that declares none pays no property lookup per String it reads.
   */
  private static DocumentType storedStringConversionType(final Document owner) {
    // ANY OTHER DocumentType IMPLEMENTATION HAS NO MEMO TO ASK: IT IS RETURNED AS IT IS AND PAYS THE LOOKUP PER String
    final DocumentType type = owner != null ? owner.getType() : null;
    if (type instanceof LocalDocumentType localType && !localType.mayConvertStoredStrings())
      return null;
    return type;
  }

  private static Object convertStoredString(final Database database, final DocumentType conversionType,
      final String propertyName, final Object value) {
    if (conversionType == null || !(value instanceof String))
      return value;
    final Property property = conversionType.getPolymorphicPropertyIfExists(propertyName);
    if (property == null)
      return value;
    final Type declared = property.getType();
    if (!declared.isConvertedFromStoredString())
      return value;
    try {
      return Type.convert(database, value, declared.getDefaultJavaType(), property);
    } catch (final RuntimeException e) {
      return value;
    }
  }

  /**
   * Refuses a link to a position in a bucket that is no record (issue #11850). The only way to get one is a record that holds
   * itself while it is being created ({@code INSERT INTO D SET me = @this}, {@code doc.set("me", doc)} before its first save):
   * it is serialized under the provisional identity the bucket gives it ({@code #<bucket>:-1}) before its position exists, so
   * the stored link pointed nowhere. Its RID exists once it is saved, so the link is written by an update of it. A RID with no
   * bucket ({@code #-1:-1}, the null link of an edge segment) and a bare RID (an edge list's entries) are written as they are.
   * A record object with no bucket is a virtual element ({@code create.vNode}, {@code create.vRelationship},
   * {@code meta.graph}): it is never stored, so a link to it would dangle (issue #15017).
   */
  private static void checkLinkTarget(final Object value, final RID rid) {
    // only a record OBJECT held by a property: the graph engine writes the RIDs of its edge lists as RIDs, the provisional one
    // of an edge being created included, and resolves them itself
    if (!(value instanceof Document))
      return;
    if (rid.getBucketId() < 0)
      throw new ValidationException("Cannot store a link to " + rid
          + ": it is a virtual element that exists only in a query result and is never stored. Store its properties instead");
    if (rid.getPosition() < 0)
      throw new ValidationException(
          "Cannot store a link to record " + rid + ": the record is being created and has no position yet. A record cannot hold "
              + "a link to itself before it is saved: save it first, then set the link with an update");
  }

  /**
   * Writes a pointer of the graph structure (an entry of an edge list, the {@code @out}/{@code @in} of an edge record): a compressed RID
   * whose bucket may belong to a linked database, written in the short form of {@link RID#toStoredBucketId(int)}. Only these pointers
   * use that form: the negative bucket ids of the generic compressed RID mean something else to the indexes (their deleted entries).
   */
  public static void writeGraphPointer(final Binary content, final RID rid) {
    content.putNumber(RID.toStoredBucketId(rid.getBucketId()));
    content.putNumber(rid.getPosition());
  }

  /** Reads what {@link #writeGraphPointer} wrote. */
  public static RID readGraphPointer(final Database database, final Binary content) {
    return storedRID(database, content, RID.fromStoredBucketId(content.getNumber()), content.getNumber());
  }

  public void serializeValue(final Database database, final Binary serialized, final byte type, Object value) {
    serializeValue(database, serialized, type, value, true);
  }

  public void serializeValue(final Database database, final Binary serialized, final byte type, Object value,
      final boolean applyEncryption) {
    if (value == null)
      return;
    if (value instanceof Result result)
      // COMING FROM A QUERY: BinaryTypes.getTypeFromValue() labelled the Result as the record or the map it stands for, and
      // unwrapping it once here hands every label's branch that thing instead of a Result (issues #10264, #10607)
      value = BinaryTypes.unwrapResult(result);

    final boolean encrypt = applyEncryption && dataEncryption != null;
    Binary content = encrypt ? new Binary() : serialized;

    switch (type) {
    case BinaryTypes.TYPE_NULL:
      break;
    case BinaryTypes.TYPE_COMPRESSED_STRING:
      content.putUnsignedNumber((Integer) value);
      break;
    case BinaryTypes.TYPE_BINARY:
      if (value instanceof byte[] bytes)
        content.putBytes(bytes);
      else if (value instanceof Binary binary)
        content.putBytes(binary.getContent());
      break;
    case BinaryTypes.TYPE_COMPRESSED_GEOMETRY:
      serializeGeometryBinary(content, (Shape) value);
      break;
    case BinaryTypes.TYPE_STRING:
      if (value instanceof byte[] bytes)
        content.putBytes(bytes);
      else if (BinaryTypes.isGeoSpatialShape(value))
        content.putString(convertShapeToWKT(value));
      else
        content.putString(value.toString());
      break;
    case BinaryTypes.TYPE_BYTE:
      content.putByte((Byte) value);
      break;
    case BinaryTypes.TYPE_BOOLEAN:
      content.putByte((byte) ((Boolean) value ? 1 : 0));
      break;
    case BinaryTypes.TYPE_SHORT:
      content.putNumber(((Number) value).shortValue());
      break;
    case BinaryTypes.TYPE_INT:
      content.putNumber(((Number) value).intValue());
      break;
    case BinaryTypes.TYPE_LONG:
      content.putNumber(((Number) value).longValue());
      break;
    case BinaryTypes.TYPE_FLOAT:
      content.putNumber(Float.floatToIntBits(((Number) value).floatValue()));
      break;
    case BinaryTypes.TYPE_DOUBLE:
      content.putNumber(Double.doubleToLongBits(((Number) value).doubleValue()));
      break;
    case BinaryTypes.TYPE_DATE:
      // floorDiv, NOT '/': integer division truncates towards zero, so every instant in the last day before the
      // epoch would land on day 0 (1970-01-01) instead of day -1. LocalDate.toEpochDay() floors, and the two
      // spellings of the same calendar day now share a column - a DATE column under
      // arcadedb.dateImplementation=java.util.Date reaches here holding a Date rather than a LocalDate (#7638) -
      // so they have to agree
      if (value instanceof Date date)
        content.putUnsignedNumber(Math.floorDiv(date.getTime(), DateUtils.MS_IN_A_DAY));
      else if (value instanceof LocalDate date)
        content.putUnsignedNumber(date.toEpochDay());
      else if (value instanceof Calendar calendar)
        // arcadedb.dateImplementation=java.util.Calendar is a supported setting, so a DATE column configured with
        // it reaches here holding a Calendar for the same reason (#7638)
        content.putUnsignedNumber(Math.floorDiv(calendar.getTimeInMillis(), DateUtils.MS_IN_A_DAY));
      else if (value instanceof LocalDateTime dateTime)
        // arcadedb.dateImplementation=java.time.LocalDateTime reads a DATE as midnight of its day (#9324), so the value
        // read must be writable back
        content.putUnsignedNumber(dateTime.toLocalDate().toEpochDay());
      else
        throw new IllegalArgumentException("Cannot serialize " + value.getClass()
            + " as DATE; expected java.util.Date, java.util.Calendar, java.time.LocalDate or java.time.LocalDateTime");
      break;
    case BinaryTypes.TYPE_DATETIME_SECOND:
    case BinaryTypes.TYPE_DATETIME:
    case BinaryTypes.TYPE_DATETIME_MICROS:
    case BinaryTypes.TYPE_DATETIME_NANOS:
      serializeDateTime(database, content, value, type);
      break;
    case BinaryTypes.TYPE_OFFSET_TIME: {
      final OffsetTime time = (OffsetTime) value;
      content.putUnsignedNumber(time.toLocalTime().toNanoOfDay());
      content.putNumber(time.getOffset().getTotalSeconds());
      break;
    }
    case BinaryTypes.TYPE_LOCAL_TIME:
      content.putUnsignedNumber(((LocalTime) value).toNanoOfDay());
      break;
    case BinaryTypes.TYPE_ZONED_DATETIME: {
      final ZonedDateTime zoned = value instanceof OffsetDateTime offsetDateTime ?
          offsetDateTime.toZonedDateTime() :
          (ZonedDateTime) value;
      content.putNumber(zoned.toEpochSecond());
      content.putUnsignedNumber(zoned.getNano());
      // A FIXED OFFSET IS STORED AS ITS SECONDS, A REGION AS ITS ID
      if (zoned.getZone() instanceof ZoneOffset offset) {
        content.putByte((byte) 0);
        content.putNumber(offset.getTotalSeconds());
      } else {
        content.putByte((byte) 1);
        content.putString(zoned.getZone().getId());
      }
      break;
    }
    case BinaryTypes.TYPE_LOCAL_DATETIME: {
      final LocalDateTime dateTime = (LocalDateTime) value;
      content.putNumber(dateTime.toEpochSecond(ZoneOffset.UTC));
      content.putUnsignedNumber(dateTime.getNano());
      break;
    }
    case BinaryTypes.TYPE_DURATION: {
      final CypherDuration duration = toCypherDuration(database, value);
      content.putNumber(duration.getMonths());
      content.putNumber(duration.getDays());
      content.putNumber(duration.getSeconds());
      content.putUnsignedNumber(duration.getNanosAdjustment());
      break;
    }
    case BinaryTypes.TYPE_DECIMAL: {
      final BigDecimal decimal = value instanceof BigInteger bigInteger ? new BigDecimal(bigInteger) : (BigDecimal) value;
      content.putNumber(decimal.scale());
      content.putBytes(decimal.unscaledValue().toByteArray());
      break;
    }
    case BinaryTypes.TYPE_COMPRESSED_RID: {
      final RID rid = ((Identifiable) value).getIdentity();
      checkLinkTarget(value, rid);
      serialized.putNumber(rid.getBucketId());
      serialized.putNumber(rid.getPosition());
      break;
    }
    case BinaryTypes.TYPE_RID: {
      final RID rid = ((Identifiable) value).getIdentity();
      checkLinkTarget(value, rid);
      serialized.putInt(rid.getBucketId());
      serialized.putLong(rid.getPosition());
      break;
    }
    case BinaryTypes.TYPE_UUID: {
      final UUID uuid = (UUID) value;
      content.putNumber(uuid.getMostSignificantBits());
      content.putNumber(uuid.getLeastSignificantBits());
      break;
    }
    case BinaryTypes.TYPE_LIST: {
      switch (value) {
      case Collection<?> list -> serializeListEntries(database, content, list, list.size(), "list", applyEncryption);
      case Object[] array -> serializeListEntries(database, content, Arrays.asList(array), array.length, "array", applyEncryption);
      case Iterable<?> iter -> {
        final List<Object> list = new ArrayList<>();
        for (Object o : iter)
          list.add(o);
        serializeListEntries(database, content, list, list.size(), "iterable", applyEncryption);
      }
      default -> {
        // PRIMITIVE ARRAY (component type not matched by the cases above)
        final int length = Array.getLength(value);
        content.putUnsignedNumber(length);
        for (int i = 0; i < length; ++i) {
          final Object entryValue = Array.get(value, i);
          try {
            byte entryType = BinaryTypes.getTypeFromValueOrUnknown(entryValue, null);
            Object valueToWrite = entryValue;
            if (entryType == -1) {
              LogManager.instance()
                  .log(BinaryTypes.class, Level.WARNING,
                      "Cannot serialize entry in array of type %s, value %s. Stored as null",
                      entryValue.getClass(), entryValue);
              entryType = BinaryTypes.TYPE_NULL;
              valueToWrite = null;
            }
            entryType = storageTypeOf(entryType);
            content.putByte(entryType);
            serializeValue(database, content, entryType, valueToWrite, applyEncryption);
          } catch (Exception e) {
            // The element's own toString() is not a substitute for knowing which nested serializeValue() threw and
            // why, so the cause travels on both paths - the log and the exception (issue #7247).
            LogManager.instance().log(this, Level.SEVERE, "Error on serializing array value for element %d = '%s'", e,
                i, entryValue);
            throw new SerializationException(
                "Error on serializing array value for element " + i + " = '" + entryValue + "'", e);
          }
        }
      }
      }
      break;
    }
    case BinaryTypes.TYPE_MAP: {
      final Dictionary dictionary = database.getSchema().getDictionary();

      if (value instanceof JSONObject object)
        value = object.toMap();

      final Map<Object, Object> map = (Map<Object, Object>) value;
      final int mapSize = map.size();
      // Pre-resolve types so the count matches what is written. A partially-written entry
      // (key without value) desyncs the reader and corrupts the record.
      // An invalid key drops the entry; an invalid value preserves the key and stores null.
      final Object[] keys = new Object[mapSize];
      final Object[] values = new Object[mapSize];
      final byte[] keyTypes = new byte[mapSize];
      final byte[] valueTypes = new byte[mapSize];
      int validCount = 0;
      boolean nonStringTextKey = false;
      boolean nonCypherDurationKey = false;
      for (final Map.Entry<Object, Object> entry : map.entrySet()) {
        try {
          Object entryKey = entry.getKey();
          byte entryKeyType = BinaryTypes.getTypeFromValueOrUnknown(entryKey, null);
          if (entryKeyType == -1) {
            LogManager.instance()
                .log(BinaryTypes.class, Level.WARNING,
                    "Cannot serialize entry key in map of type %s, value %s. The entry will be ignored",
                    entryKey.getClass(), entryKey);
            continue;
          }

          Object entryValue = entry.getValue();
          byte entryValueType = BinaryTypes.getTypeFromValueOrUnknown(entryValue, null);
          if (entryValueType == -1) {
            LogManager.instance()
                .log(BinaryTypes.class, Level.WARNING,
                    "Cannot serialize entry value in map of type %s, value %s. Stored as null",
                    entryValue.getClass(), entryValue);
            entryValueType = BinaryTypes.TYPE_NULL;
            entryValue = null;
          }

          // NOT EVERY KEY LABELLED TYPE_STRING IS A String: A Character AND AN ENUM CONSTANT ARE TOO, AND THEY ARE WRITTEN AS THEIR
          // TEXT (ISSUES #12021, #12624)
          if (entryKeyType == BinaryTypes.TYPE_STRING) {
            if (entryKey instanceof String stringKey) {
              final int id = dictionary.getIdByName(stringKey, false);
              if (id > -1) {
                // COMPRESSED STRING AS MAP KEY
                entryKeyType = BinaryTypes.TYPE_COMPRESSED_STRING;
                entryKey = id;
              }
            } else
              nonStringTextKey = true;
          } else if (entryKeyType == BinaryTypes.TYPE_DURATION && !(entryKey instanceof CypherDuration))
            nonCypherDurationKey = true;

          keys[validCount] = entryKey;
          values[validCount] = entryValue;
          keyTypes[validCount] = entryKeyType;
          valueTypes[validCount] = entryValueType;
          ++validCount;
        } catch (Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on serializing map value for key '%s' = '%s'",
              entry.getKey(), entry.getValue());
          throw new SerializationException(
              "Error on serializing map value for key '" + entry.getKey() + "' = '" + entry.getValue() + "'", e);
        }
      }
      if (nonStringTextKey)
        checkTextKeysDoNotCollide(map);
      if (nonCypherDurationKey)
        checkDurationKeysDoNotCollide(database, map);
      content.putUnsignedNumber(validCount);
      for (int i = 0; i < validCount; ++i) {
        content.putByte(keyTypes[i]);
        serializeValue(database, content, keyTypes[i], keys[i], applyEncryption);
        valueTypes[i] = storageTypeOf(valueTypes[i]);
        content.putByte(valueTypes[i]);
        serializeValue(database, content, valueTypes[i], values[i], applyEncryption);
      }
      break;
    }
    case BinaryTypes.TYPE_EMBEDDED: {
      final Document document = (Document) value;
      // The name the type has now: the document can be older than a rename a follower got from its leader, and under the former name the
      // value reads as null (issue #16329)
      final String typeName = document.getType() instanceof LocalDocumentType local ? local.getCurrent(null).getName() : document.getTypeName();
      final long schemaId = database.getSchema().getDictionary().getIdByName(typeName, false);
      if (schemaId == -1)
        throw new SchemaException("Cannot find type '" + typeName + "' declared in embedded document");
      content.putUnsignedNumber(schemaId);

      final Binary header = new Binary(8192);
      header.setAllocationChunkSize(2048);
      final Binary body = new Binary(8192);
      body.setAllocationChunkSize(2048);

      header.putByte(EmbeddedDocument.RECORD_TYPE);
      serializeProperties(database, document, header, body);

      content.putUnsignedNumber(header.size());
      content.append(header);
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_SHORTS: {
      // `Array.getShort()` is the fast primitive-array path: java.lang.reflect.Array's typed getters reject a boxed
      // Short[] with IllegalArgumentException ("not an array of primitive type"), so a wrapper array - now also
      // classified TYPE_ARRAY_OF_SHORTS, issue #6464 - is unboxed explicitly instead.
      if (value instanceof short[] shorts) {
        content.putUnsignedNumber(shorts.length);
        for (final short v : shorts)
          content.putNumber(v);
      } else {
        final Short[] shorts = (Short[]) value;
        content.putUnsignedNumber(shorts.length);
        for (final Short v : shorts)
          content.putNumber(v);
      }
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_INTEGERS: {
      if (value instanceof int[] ints) {
        content.putUnsignedNumber(ints.length);
        for (final int v : ints)
          content.putNumber(v);
      } else {
        final Integer[] ints = (Integer[]) value;
        content.putUnsignedNumber(ints.length);
        for (final Integer v : ints)
          content.putNumber(v);
      }
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_LONGS: {
      if (value instanceof long[] longs) {
        content.putUnsignedNumber(longs.length);
        for (final long v : longs)
          content.putNumber(v);
      } else {
        final Long[] longs = (Long[]) value;
        content.putUnsignedNumber(longs.length);
        for (final Long v : longs)
          content.putNumber(v);
      }
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_FLOATS: {
      if (value instanceof float[] floats) {
        content.putUnsignedNumber(floats.length);
        for (final float v : floats)
          content.putNumber(Float.floatToIntBits(v));
      } else {
        final Float[] floats = (Float[]) value;
        content.putUnsignedNumber(floats.length);
        for (final Float v : floats)
          content.putNumber(Float.floatToIntBits(v));
      }
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_DOUBLES: {
      if (value instanceof double[] doubles) {
        content.putUnsignedNumber(doubles.length);
        for (final double v : doubles)
          content.putNumber(Double.doubleToLongBits(v));
      } else {
        final Double[] doubles = (Double[]) value;
        content.putUnsignedNumber(doubles.length);
        for (final Double v : doubles)
          content.putNumber(Double.doubleToLongBits(v));
      }
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED: {
      final float[] floats = value instanceof float[] array ? array : unbox((Float[]) value);
      content.putUnsignedNumber(floats.length);
      content.putFloatArray(floats);
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_DOUBLES_FIXED: {
      final double[] doubles = value instanceof double[] array ? array : unbox((Double[]) value);
      content.putUnsignedNumber(doubles.length);
      content.putDoubleArray(doubles);
      break;
    }
    default:
      LogManager.instance().log(this, Level.INFO, "Error on serializing value '%s', type not supported", value);
    }

    if (encrypt) {
      switch (type) {
      case BinaryTypes.TYPE_NULL:
      case BinaryTypes.TYPE_COMPRESSED_RID:
      case BinaryTypes.TYPE_RID:
        break;
      default:
        serialized.putBytes(dataEncryption.encrypt(content.toByteArray()));
      }
    }
  }

  /**
   * A Character or an enum key is stored as its text, the same key a String of that text is: a map holding both would be read
   * back with one of the two values, so it is refused instead of losing one silently (issues #12021, #12624). The same holds
   * for two constants of different enums with the same name. Only a map that has a key of that kind pays this pass, and it
   * never calls {@code containsKey()}, which a sorted map of one key class refuses for the other.
   */
  private static void checkTextKeysDoNotCollide(final Map<Object, Object> map) {
    final Set<String> texts = new HashSet<>();
    for (final Object key : map.keySet())
      if ((key instanceof String || key instanceof Character || key instanceof Enum<?>) && !texts.add(key.toString()))
        throw new SerializationException("Cannot serialize a map with two keys of the same text '" + key
            + "': a Character or an enum key is stored as its text, as a String key is");
  }

  /**
   * A java.time.Duration or Period key is stored as the CypherDuration it converts to (issue #13935), so it can be the same key
   * as another one of the map ({@code Duration.ZERO} and {@code Period.ZERO}, {@code Period.ofYears(1)} and
   * {@code Period.ofMonths(12)}): the map is refused, as for two keys of the same text, instead of coming back with one value.
   * Only a map that has a key of that kind pays this pass.
   */
  private static void checkDurationKeysDoNotCollide(final Database database, final Map<Object, Object> map) {
    final Set<CypherDuration> durations = new HashSet<>();
    for (final Object key : map.keySet())
      if ((key instanceof CypherDuration || key instanceof Duration || key instanceof Period) && !durations.add(
          toCypherDuration(database, key)))
        throw new SerializationException("Cannot serialize a map with two keys of the same duration '" + key
            + "': a java.time.Duration or Period key is stored as a duration");
  }

  /** A java.time.Duration or Period is stored as the CypherDuration a declared DURATION property converts it to (issue #13935). */
  private static CypherDuration toCypherDuration(final Database database, final Object value) {
    return value instanceof CypherDuration duration ? duration : (CypherDuration) Type.convert(database, value, CypherDuration.class);
  }

  /**
   * Serialize an ordered sequence of entries as a list. Preserves positions: entries whose type can't
   * be determined are written as TYPE_NULL (and logged) so the deserialized list keeps the same size
   * and index layout.
   */
  private void serializeListEntries(final Database database, final Binary content, final Iterable<?> entries,
      final int expectedSize, final String kind, final boolean applyEncryption) {
    content.putUnsignedNumber(expectedSize);
    for (final Object entryValue : entries) {
      byte entryType = BinaryTypes.getTypeFromValueOrUnknown(entryValue, null);
      Object valueToWrite = entryValue;
      if (entryType == -1) {
        LogManager.instance()
            .log(BinaryTypes.class, Level.WARNING,
                "Cannot serialize entry in " + kind + " of type %s, value %s. Stored as null",
                entryValue.getClass(), entryValue);
        entryType = BinaryTypes.TYPE_NULL;
        valueToWrite = null;
      }
      entryType = storageTypeOf(entryType);
      content.putByte(entryType);
      serializeValue(database, content, entryType, valueToWrite, applyEncryption);
    }
  }

  public Object deserializeValue(final Database database, final Binary deserialized, final byte type,
      final EmbeddedModifier embeddedModifier) {
    return deserializeValue(database, deserialized, type, embeddedModifier, true);
  }

  public Object deserializeValue(final Database database, final Binary deserialized, final byte type,
      final EmbeddedModifier embeddedModifier, final boolean applyEncryption) {
    final Binary content = applyEncryption && dataEncryption != null &&
        type != BinaryTypes.TYPE_NULL &&
        type != BinaryTypes.TYPE_COMPRESSED_RID &&
        type != BinaryTypes.TYPE_RID ? decrypted(deserialized) : deserialized;

    final Object value;
    switch (type) {
    case BinaryTypes.TYPE_NULL:
      value = null;
      break;
    case BinaryTypes.TYPE_STRING:
      // A string reads back as the string that was written, always. This used to sniff the first characters and return
      // a spatial4j Shape when they looked like the head of a WKT geometry, which broke the identity of a declared
      // STRING property and mangled any free text starting with POINT/POLYGON/... (issue #5600). Databases written
      // before 26.2.1 - where shapes were stored as WKT text under TYPE_STRING - keep working because every geometry
      // consumer accepts WKT: see GeoUtils.parseGeometry(), GeoUtils.parseJtsGeometry() and LSMTreeGeoIndex.toShape().
      value = content.getString();
      break;
    case BinaryTypes.TYPE_COMPRESSED_STRING:
      value = dictionaryOf(database).getNameById((int) content.getUnsignedNumber());
      break;
    case BinaryTypes.TYPE_BINARY:
      value = content.getBytes();
      break;
    case BinaryTypes.TYPE_COMPRESSED_GEOMETRY:
      value = deserializeGeometryBinary(content);
      break;
    case BinaryTypes.TYPE_BYTE:
      value = content.getByte();
      break;
    case BinaryTypes.TYPE_BOOLEAN:
      value = content.getByte() == 1;
      break;
    case BinaryTypes.TYPE_SHORT:
      value = (short) content.getNumber();
      break;
    case BinaryTypes.TYPE_INT:
      value = (int) content.getNumber();
      break;
    case BinaryTypes.TYPE_LONG:
      value = content.getNumber();
      break;
    case BinaryTypes.TYPE_FLOAT:
      value = Float.intBitsToFloat((int) content.getNumber());
      break;
    case BinaryTypes.TYPE_DOUBLE:
      value = Double.longBitsToDouble(content.getNumber());
      break;
    case BinaryTypes.TYPE_DATE, BinaryTypes.TYPE_DATETIME_SECOND, BinaryTypes.TYPE_DATETIME, BinaryTypes.TYPE_DATETIME_MICROS,
         BinaryTypes.TYPE_DATETIME_NANOS:
      value = deserializeTemporal(database, content.getUnsignedNumber(), type);
      break;
    case BinaryTypes.TYPE_OFFSET_TIME: {
      final long nanoOfDay = content.getUnsignedNumber();
      value = OffsetTime.of(LocalTime.ofNanoOfDay(nanoOfDay), ZoneOffset.ofTotalSeconds((int) content.getNumber()));
      break;
    }
    case BinaryTypes.TYPE_LOCAL_TIME:
      value = LocalTime.ofNanoOfDay(content.getUnsignedNumber());
      break;
    case BinaryTypes.TYPE_ZONED_DATETIME: {
      final long epochSecond = content.getNumber();
      final int nano = (int) content.getUnsignedNumber();
      final ZoneId zone = content.getByte() == 0 ?
          ZoneOffset.ofTotalSeconds((int) content.getNumber()) :
          ZoneId.of(content.getString());
      value = ZonedDateTime.ofInstant(Instant.ofEpochSecond(epochSecond, nano), zone);
      break;
    }
    case BinaryTypes.TYPE_LOCAL_DATETIME: {
      final long epochSecond = content.getNumber();
      value = LocalDateTime.ofEpochSecond(epochSecond, (int) content.getUnsignedNumber(), ZoneOffset.UTC);
      break;
    }
    case BinaryTypes.TYPE_DURATION: {
      final long months = content.getNumber();
      final long days = content.getNumber();
      final long seconds = content.getNumber();
      value = new CypherDuration(months, days, seconds, content.getUnsignedNumber());
      break;
    }
    case BinaryTypes.TYPE_DECIMAL:
      final int scale = (int) content.getNumber();
      final byte[] unscaledValue = content.getBytes();
      value = new BigDecimal(new BigInteger(unscaledValue), scale);
      break;
    case BinaryTypes.TYPE_COMPRESSED_RID:
      value = storedRID(database, deserialized, (int) deserialized.getNumber(), deserialized.getNumber());
      break;
    case BinaryTypes.TYPE_RID:
      value = storedRID(database, deserialized, deserialized.getInt(), deserialized.getLong());
      break;
    case BinaryTypes.TYPE_UUID:
      value = new UUID(content.getNumber(), content.getNumber());
      break;
    case BinaryTypes.TYPE_LIST: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final List<Object> list = new ArrayList<>(count);
      for (int i = 0; i < count; ++i) {
        final byte entryType = content.getByte();
        list.add(deserializeValue(database, content, entryType, embeddedModifier, applyEncryption));
      }
      value = list;
      break;
    }
    case BinaryTypes.TYPE_MAP: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final Map<Object, Object> map = new LinkedHashMap<>(count);
      for (int i = 0; i < count; ++i) {
        final byte entryKeyType = content.getByte();
        final Object entryKey = deserializeValue(database, content, entryKeyType, embeddedModifier, applyEncryption);

        final byte entryValueType = content.getByte();
        final Object entryValue = deserializeValue(database, content, entryValueType, embeddedModifier, applyEncryption);

        map.put(entryKey, entryValue);
      }
      value = map;
      break;
    }
    case BinaryTypes.TYPE_EMBEDDED: {
      final String typeName = dictionaryOf(database).getNameById((int) content.getUnsignedNumber());

      final int embeddedObjectSize = (int) content.getUnsignedNumber();

      final Binary embeddedBuffer = content.slice(content.position(), embeddedObjectSize);

      value = ((DatabaseInternal) database).getRecordFactory()
          .newImmutableRecord(database, database.getSchema().getType(typeName), null, embeddedBuffer, embeddedModifier);

      content.position(content.position() + embeddedObjectSize);
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_SHORTS: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final short[] array = new short[count];
      for (int i = 0; i < count; ++i)
        array[i] = (short) content.getNumber();
      value = array;
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_INTEGERS: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final int[] array = new int[count];
      for (int i = 0; i < count; ++i)
        array[i] = (int) content.getNumber();
      value = array;
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_LONGS: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final long[] array = new long[count];
      for (int i = 0; i < count; ++i)
        array[i] = content.getNumber();
      value = array;
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_FLOATS: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final float[] array = new float[count];
      for (int i = 0; i < count; ++i)
        array[i] = Float.intBitsToFloat((int) content.getNumber());
      value = array;
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_DOUBLES: {
      final int count = checkDeserializedCount(content.getUnsignedNumber(), content);
      final double[] array = new double[count];
      for (int i = 0; i < count; ++i)
        array[i] = Double.longBitsToDouble(content.getNumber());
      value = array;
      break;
    }
    case BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED:
      value = content.getFloatArray(checkDeserializedCount(content.getUnsignedNumber(), content));
      break;
    case BinaryTypes.TYPE_ARRAY_OF_DOUBLES_FIXED:
      value = content.getDoubleArray(checkDeserializedCount(content.getUnsignedNumber(), content));
      break;

    default:
      throw new SerializationException("Error on deserializing value of unknown type " + type);
    }
    return value;
  }

  /**
   * Validates an element count/length decoded from a (possibly corrupted) record buffer. A misaligned or corrupted
   * varint can decode to a value larger than {@link Integer#MAX_VALUE} that wraps to a negative int, producing a cryptic
   * {@link NegativeArraySizeException} (or an oversized allocation) on the following collection/array creation. Convert
   * it to a clear, actionable error instead (issue #4420). Every collection element consumes at least one byte, so a
   * count exceeding the total buffer size is always corruption and this check never rejects valid data.
   */
  private static int checkDeserializedCount(final long count, final Binary buffer) {
    if (count < 0L || count > Integer.MAX_VALUE || count > buffer.size())
      throw new SerializationException("Invalid element count " + count + " in buffer of size " + buffer.size()
          + " (corrupted record or misaligned read)");
    return (int) count;
  }

  /**
   * The dictionary a read resolves property names through, by {@link DatabaseInternal#getDictionary()}: asked once or more
   * per property read, so it must not cost the transaction-context lookup {@code getSchema()} makes (#12356).
   */
  private static Dictionary dictionaryOf(final Database database) {
    return database instanceof DatabaseInternal internal ? internal.getDictionary() : database.getSchema().getDictionary();
  }

  /**
   * Reads the property count that follows the header end offset in a record header, validating both against the
   * buffer and against each other.
   * <p>
   * A misaligned read - a buffer positioned even one byte away from the properties section - decodes garbage as a
   * header, and the per-property loop cannot tell the difference: it resolves the invented name ids against the
   * dictionary and hands the caller property names the record never had, or an empty map indistinguishable from a
   * record that genuinely has none. The header is self-describing enough to reject that. Every property contributes
   * exactly two varints to it (the name id and the content position), each at least one byte, and all of them live
   * between the count and {@code headerEndOffset}. A count that cannot fit in the header bytes left before the
   * header ends is therefore always corruption, and this check never rejects a well-formed record.
   *
   * @param buffer          buffer positioned right after the header end offset
   * @param headerEndOffset absolute offset in {@code buffer} where the property header ends and the values begin
   * @param initialPosition position the header started at, reported in the error to locate the misalignment
   *
   * @return the validated number of properties in the header
   */
  private static int checkPropertyCount(final Binary buffer, final int headerEndOffset, final int initialPosition) {
    if (headerEndOffset < 0 || headerEndOffset > buffer.size())
      throw new SerializationException(
          "Error on deserialize record. It may be corrupted (headerEndOffset=" + headerEndOffset + " at position "
              + initialPosition + ", buffer size=" + buffer.size() + ")");

    final int properties = checkDeserializedCount(buffer.getUnsignedNumber(), buffer);

    final int headerBytesLeft = headerEndOffset - buffer.position();
    if (headerBytesLeft < properties * 2L) {
      // Property-less edges written by GraphBatch before #7448 carry a header end offset that points AT the count byte
      // rather than past it: exactly one byte short, with exactly zero properties. Nothing is read past the count of
      // such a record, so it is well-formed for every purpose but this check, and databases bulk-loaded before the fix
      // keep that layout on disk. Accept that one shape; any other shortfall is still corruption
      if (properties == 0 && headerBytesLeft == LEGACY_EMPTY_HEADER_SHORTFALL)
        return 0;

      throw new SerializationException(
          "Error on deserialize record. It may be corrupted (properties=" + properties + " do not fit in the "
              + headerBytesLeft + " header bytes before headerEndOffset=" + headerEndOffset + " at position " + initialPosition
              + ")");
    }

    return properties;
  }

  /**
   * The type whose schema governs how a record is STORED: the type that owns the record's bucket. This may differ from
   * {@code record.getType()}: a polymorphic scan ({@code scanType} with polymorphic=true) tags every record with the queried
   * parent type even when it physically lives in a subtype's bucket, and that parent knows neither the subtype's own
   * EXTERNAL properties nor its paired external buckets (issue #9683). A record without a bucket (embedded, or not yet
   * placed) falls back to its own type. A type without subtypes can only be tagged on its own records, so it answers
   * without the (boxing) bucket-map lookup: that is the common case on the write path.
   */
  private static DocumentType getStorageType(final Database database, final Document record) {
    final DocumentType recordType = record.getType();
    if (recordType instanceof LocalDocumentType localType && !localType.hasSubTypes())
      return recordType;
    final RID identity = record.getIdentity();
    if (identity != null && identity.getBucketId() > -1) {
      final DocumentType ownerType = database.getSchema().getTypeByBucketId(identity.getBucketId());
      if (ownerType != null)
        return ownerType;
    }
    return recordType;
  }

  public Binary serializeProperties(final Database database, final Document record, final Binary header, final Binary content) {
    return serializeProperties(database, record, header, content, false);
  }

  /**
   * @param readOnly when true the record is being rendered for a READ ({@link #serializeForRead}): EXTERNAL properties
   *                 are serialized inline and no record in the paired external bucket is created, updated or deleted.
   */
  private Binary serializeProperties(final Database database, final Document record, final Binary header,
      final Binary content, final boolean readOnly) {
    final int headerSizePosition = header.position();
    header.putInt(0); // TEMPORARY PLACEHOLDER FOR HEADER SIZE

    // THE WHOLE CONTENT: A MASK THAT HIDES PROPERTIES FROM THE USER MUST NOT TAKE THEM OUT OF THE STORED RECORD
    final Map<String, Object> properties =
        record instanceof MutableDocument mutable ? mutable.propertiesAsMapForStorage() : record.propertiesAsMap();
    final Dictionary dictionary = database.getSchema().getDictionary();
    final DocumentType documentType = getStorageType(database, record);
    // An embedded document has no bucket of its own, so it has no paired external bucket either: its values are always
    // written inline, inside the owner record (which may itself keep the whole embedded value in ITS external bucket)
    final boolean externalize = !readOnly && !(record instanceof EmbeddedDocument);

    // In read-only mode no external bucket interactions occur, so we skip the old-buffer scan entirely.
    final Map<String, RID> existingExternalRids = readOnly ?
        Collections.emptyMap() :
        findExistingExternalRids(database, record, documentType);
    // Track which existing external RIDs we re-used (kept) so we can delete the rest as orphans below. An entry is
    // orphaned when the property is no longer EXTERNAL (toggled off via ALTER), was renamed, or was dropped entirely.
    final Set<String> consumedExternalProperties = existingExternalRids.isEmpty() ? null : new HashSet<>();

    // Pre-resolve types so the property count matches what is actually written.
    // Skipping an invalid property after writing its nameId would desync the header on read.
    final int propertiesSize = properties.size();
    final String[] validNames = new String[propertiesSize];
    final Object[] validValues = new Object[propertiesSize];
    final byte[] validTypes = new byte[propertiesSize];
    final Property[] validDefs = new Property[propertiesSize];
    int validCount = 0;

    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final String propertyName = entry.getKey();
      final Object value = entry.getValue();
      // POLYMORPHIC: AN EXTERNAL OR COMPRESSED PROPERTY DECLARED ON A SUPERTYPE APPLIES TO THE SUBTYPE TOO (ISSUE #9683)
      final Property propertyType = documentType.getPolymorphicPropertyIfExists(propertyName);
      final byte type = BinaryTypes.getTypeFromValue(value, propertyType);
      if (type == -1) {
        // INVALID: SKIP IT
        LogManager.instance()
            .log(BinaryTypes.class, Level.WARNING,
                "Cannot serialize property '%s' of type %s, value %s. The property will be ignored",
                propertyName, value.getClass(), value);
        continue;
      }
      validNames[validCount] = propertyName;
      validValues[validCount] = value;
      validTypes[validCount] = type;
      validDefs[validCount] = propertyType;
      ++validCount;
    }

    header.putUnsignedNumber(validCount);

    for (int i = 0; i < validCount; i++) {
      final String propertyName = validNames[i];
      Object value = validValues[i];
      // INLINE AND EXTERNAL ALIKE: THE EXTERNAL BLOB CARRIES THE SAME TYPE BYTE (issue #10856)
      byte type = storageTypeOf(validTypes[i]);

      // WRITE PROPERTY ID FROM THE DICTIONARY
      header.putUnsignedNumber(dictionary.getIdByNameForRecord(propertyName));

      final int startContentPosition = content.position();

      final Property propertyDef = validDefs[i];
      // ON A READ (readOnly) THE VALUE IS WRITTEN INLINE BY THE else BRANCH BELOW: THE EXTERNAL BUCKET IS NEVER TOUCHED
      if (externalize && propertyDef != null && propertyDef.isExternal()) {
        // NULL is not externalised. set("field", null) is treated semantically the same as remove("field")
        // for storage purposes: we write a TYPE_NULL byte INLINE in the main record and let the orphan-
        // cleanup pass at the end of this method delete any pre-existing external blob (the property is
        // intentionally NOT added to consumedExternalProperties below, so orphan cleanup runs). This keeps
        // user mental model intuitive (null means "no payload") and avoids charging external-bucket space
        // for null markers, which on a paired-bucket layout would otherwise force one external record per
        // null-valued record.
        if (value == null) {
          content.putByte(BinaryTypes.TYPE_NULL);
        } else {
          // Externalised property: write the value to the paired external bucket and put a TYPE_EXTERNAL marker (with
          // the external RID) in the main record's content. The main record stays small and traversal-only reads never
          // hit the external bucket. See LocalDocumentType.getExternalBucketIdFor.
          final RID identity = record.getIdentity();
          if (identity == null)
            throw new SerializationException(
                "Cannot serialize EXTERNAL property '" + propertyName + "' on type '" + documentType.getName()
                    + "': record has no target bucket. The bucket layer must set a provisional identity before serialize.");
          final int primaryBucketId = identity.getBucketId();
          // documentType is the type that owns the primary bucket (see getStorageType), so its map pairs that bucket
          final Integer extBucketId = documentType instanceof LocalDocumentType localType ?
              localType.getExternalBucketIdFor(primaryBucketId) :
              null;
          final String missingBucket = extBucketId == null && documentType instanceof LocalDocumentType localType ?
              localType.getMissingExternalBucketFor(primaryBucketId) :
              null;
          if (missingBucket != null)
            throw new ExternalBucketNotFoundException(
                "Cannot write EXTERNAL property '" + propertyName + "' on type '" + documentType.getName() + "': external bucket '"
                    + missingBucket + "' was not found when the database was opened. If the bucket was tiered to a secondary path, set '"
                    + GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.getKey()
                    + "' to the same value used at creation time and reopen the database.");
          if (extBucketId == null)
            throw new SerializationException(
                "Cannot serialize EXTERNAL property '" + propertyName + "' on type '" + documentType.getName()
                    + "': no external bucket is paired with primary bucket " + primaryBucketId);

          final RID existingExtRid = existingExternalRids.get(propertyName);
          if (consumedExternalProperties != null && existingExtRid != null)
            consumedExternalProperties.add(propertyName);

          final ExternalWriteResult written = writeExternalPropertyValue((DatabaseInternal) database, extBucketId,
              existingExtRid, type, value, propertyDef.getCompression());

          // The persisted type byte tells the reader which decoder to use. Bucket id and position are varints,
          // mirroring TYPE_COMPRESSED_RID, so each pointer averages 3-7 bytes vs 12 fixed.
          content.putByte(written.typeByte);
          content.putNumber(written.rid.getBucketId());
          content.putNumber(written.rid.getPosition());
          // The slot of the blob is kept across updates, so without this the main record would hold the same bytes whatever the
          // value is, and no check that compares them could see that a concurrent transaction changed it (issue #15897). A
          // decoder finds each property by its offset in the header, so a version that does not know the fingerprint skips it
          content.putByte(BinaryTypes.EXTERNAL_FINGERPRINT_MARKER);
          content.putLong(written.fingerprint);
        }
      } else {
        if (value instanceof String stringValue && type == BinaryTypes.TYPE_STRING) {
          final int id = dictionary.getIdByName(stringValue, false);
          if (id > -1) {
            // WRITE THE COMPRESSED STRING
            type = BinaryTypes.TYPE_COMPRESSED_STRING;
            value = id;
          }
        }

        content.putByte(type);
        serializeValue(database, content, type, value);
      }

      // WRITE PROPERTY CONTENT POSITION
      header.putUnsignedNumber(startContentPosition);
    }

    content.flip();

    final int headerEndOffset = header.position();

    // UPDATE HEADER SIZE
    header.putInt(headerSizePosition, headerEndOffset);

    header.append(content);
    header.flip();

    // Orphan cleanup: any existing external RID that was NOT re-used (property no longer EXTERNAL, was renamed, or was
    // dropped) must be deleted from the external bucket so we don't leak storage. Same transaction as the primary write.
    if (consumedExternalProperties != null) {
      for (final Map.Entry<String, RID> entry : existingExternalRids.entrySet()) {
        if (consumedExternalProperties.contains(entry.getKey()))
          continue;
        final RID orphanRid = entry.getValue();
        final LocalBucket externalBucket = database.getSchema().getEmbedded().getBucketById(orphanRid.getBucketId(), false);
        if (externalBucket != null) {
          externalBucket.deleteRecord(orphanRid);
          ((DatabaseInternal) database).getTransaction().trackExternalValueWrite(orphanRid);
          ((DatabaseInternal) database).getTransaction().updateBucketRecordDelta(externalBucket.getFileId(), -1);
        }
      }
    }

    return header;
  }

  /**
   * Holder for {@link #writeExternalPropertyValue}: the RID where the value blob lives, the type byte and the fingerprint
   * of the blob the caller should embed in the main record. Package-private along with the writer; tests reach it via
   * {@code BinarySerializerTestHelper}.
   */
  static final class ExternalWriteResult {
    final RID  rid;
    final byte typeByte;
    final long fingerprint;

    ExternalWriteResult(final RID rid, final byte typeByte, final long fingerprint) {
      this.rid = rid;
      this.typeByte = typeByte;
      this.fingerprint = fingerprint;
    }
  }

  /** True for any of TYPE_EXTERNAL, TYPE_EXTERNAL_COMPRESSED_FAST, TYPE_EXTERNAL_COMPRESSED_MAX. */
  private static boolean isExternalType(final byte type) {
    return type == BinaryTypes.TYPE_EXTERNAL
        || type == BinaryTypes.TYPE_EXTERNAL_COMPRESSED_FAST
        || type == BinaryTypes.TYPE_EXTERNAL_COMPRESSED_MAX;
  }

  /**
   * True only for the compressed external types. LZ4 fast and LZ4 HC share the same byte format, so the read
   * path needs only the compressed/raw distinction; both compressed types decode through the same
   * {@code LZ4Compression.decompress} call.
   */
  private static boolean isExternalCompressedType(final byte type) {
    return type == BinaryTypes.TYPE_EXTERNAL_COMPRESSED_FAST
        || type == BinaryTypes.TYPE_EXTERNAL_COMPRESSED_MAX;
  }

  /**
   * Serialises an EXTERNAL property value per the property's compression policy, writes the resulting blob to
   * the paired external bucket, and returns the type byte the caller should put in the main record.
   * <p>
   * Policy values:
   * <ul>
   *   <li>{@code none} (or null/empty) - store raw, type byte = TYPE_EXTERNAL.</li>
   *   <li>{@code fast} - LZ4 fast encoder, type byte = TYPE_EXTERNAL_COMPRESSED_FAST.</li>
   *   <li>{@code max}  - LZ4 HC encoder (slower compress, ~10pp smaller), type byte = TYPE_EXTERNAL_COMPRESSED_MAX.</li>
   *   <li>{@code auto} - try LZ4 fast; keep only when it saves more than 10% of bytes, otherwise store raw.</li>
   * </ul>
   * The decision is per-record, so a single property may mix compressed and uncompressed records freely.
   * Made package-private; tests reach it through {@code BinarySerializerTestHelper}.
   */
  ExternalWriteResult writeExternalPropertyValue(final DatabaseInternal database, final int externalBucketId,
      final RID existingExternalRid, final byte valueType, final Object value, final String compressionPolicy) {
    if (existingExternalRid != null && existingExternalRid.getBucketId() != externalBucketId)
      throw new SerializationException(
          "Existing external RID " + existingExternalRid + " does not match the paired external bucket id "
              + externalBucketId + " for this record. The schema's external bucket mapping is inconsistent.");

    // The "lz4" legacy alias is normalised to "fast" by LocalProperty.setCompression(), so by the time the
    // policy reaches us it's already one of: null, "none", "fast", "max", "auto". No second alias check.
    final boolean fastMode = "fast".equalsIgnoreCase(compressionPolicy);
    final boolean maxMode = "max".equalsIgnoreCase(compressionPolicy);
    final boolean autoMode = "auto".equalsIgnoreCase(compressionPolicy);
    final boolean tryCompress = fastMode || maxMode || autoMode;

    final Binary blob = new Binary();

    if (!tryCompress) {
      // Fast path (no compression policy): serialise straight into the blob. Avoids the extra Binary buffer +
      // toByteArray() roundtrip the compressed path needs. This is the dense-vector default (compression is a
      // loss for embeddings) and the throughput-critical case for write-heavy workloads.
      blob.putByte(ExternalValueRecord.RECORD_TYPE);
      blob.putByte(valueType);
      serializeValue(database, blob, valueType, value);
      blob.flip();
      return finalizeExternalWrite(database, externalBucketId, existingExternalRid, blob, BinaryTypes.TYPE_EXTERNAL);
    }

    // Compressed path: we need the raw bytes both to compress and to fall back on auto-mode no-win, so this is
    // the one case where the intermediate Binary is unavoidable.
    //
    // AUTO-MODE OVERHEAD (accepted, not optimised). When auto-mode picks the no-win branch the work done is:
    //   1. serializeValue once into rawValueBytes      (always paid)
    //   2. rawValueBytes.toByteArray() byte[] copy     (paid even when we end up not keeping the compressed form)
    //   3. lz4.compress() call                          (CPU spent for nothing)
    //   4. blob.append(rawValueBytes) byte copy         (effectively a third copy of the raw bytes)
    // versus the non-compress fast path's single serialise-straight-into-blob. The serialise itself runs once,
    // not twice; the cost is the extra byte[] copy + the discarded compress call. For workloads that actually
    // tip into the no-win branch routinely (e.g. dense float32 embeddings), use {@code none} explicitly. Auto
    // is correct for mixed workloads where most records benefit and the throughput hit on the minority is
    // acceptable. We do not memoise the compressor output across calls because it is per-record state.
    final Binary rawValueBytes = new Binary();
    serializeValue(database, rawValueBytes, valueType, value);
    rawValueBytes.flip();

    byte typeByte = BinaryTypes.TYPE_EXTERNAL;
    byte[] compressedPayload = null;
    int uncompressedSize = 0;

    if (rawValueBytes.size() > 0) {
      final byte[] raw = rawValueBytes.toByteArray();
      final LZ4Compression lz4 = CompressionFactory.getLZ4();
      final byte[] compressed = maxMode ? lz4.compressMax(raw) : lz4.compress(raw);
      // In auto mode skip compression unless it saves >10%. In fast/max mode always keep the compressed form
      // (the user explicitly asked to compress, even if a particular record happens not to gain much).
      if (!autoMode || compressed.length < raw.length * 0.9) {
        typeByte = maxMode ? BinaryTypes.TYPE_EXTERNAL_COMPRESSED_MAX : BinaryTypes.TYPE_EXTERNAL_COMPRESSED_FAST;
        compressedPayload = compressed;
        uncompressedSize = raw.length;
      }
    }

    blob.putByte(ExternalValueRecord.RECORD_TYPE);
    blob.putByte(valueType);
    if (isExternalCompressedType(typeByte)) {
      blob.putUnsignedNumber(uncompressedSize);
      // Length-prefixed payload (Binary.putBytes writes a varint length followed by the bytes). The earlier
      // version used putByteArray and reconstructed the length from buffer.size() - position(), which tied
      // the format to "compressed bytes fill the rest of the record". Storing the length explicitly costs
      // 1-4 bytes per record and lets future versions append fields (checksum, footer, etc.) without
      // requiring a one-shot data migration on every external bucket.
      blob.putBytes(compressedPayload);
    } else {
      blob.append(rawValueBytes);
    }
    blob.flip();
    return finalizeExternalWrite(database, externalBucketId, existingExternalRid, blob, typeByte);
  }

  /**
   * Inserts or updates the given blob in the paired external bucket and returns the type byte, the RID and the fingerprint of
   * the blob for the caller to embed in the main record. The fingerprint is of the bytes as stored, so of an encrypted value it
   * tells nothing about the plain one. An update keeps the slot, on purpose: a reader holding an older image of the main record
   * resolves the value through it, and a slot freed under that reader may hold the value of another record (issue #15897).
   * Extracted from {@link #writeExternalPropertyValue} to keep the two write paths (raw / compressed) short and to avoid
   * duplicating the bucket-side accounting.
   */
  private ExternalWriteResult finalizeExternalWrite(final DatabaseInternal database, final int externalBucketId,
      final RID existingExternalRid, final Binary blob, final byte typeByte) {
    final LocalBucket externalBucket = resolveExternalBucket(database, externalBucketId, "write");
    final RID rid;
    if (existingExternalRid == null) {
      final ExternalValueRecord rec = new ExternalValueRecord(database, null, blob);
      rid = externalBucket.createRecord(rec, true);
      database.getTransaction().updateBucketRecordDelta(externalBucket.getFileId(), +1);
    } else {
      // Identity already passed to the constructor (BaseRecord stores it). No need to call setIdentity again.
      final ExternalValueRecord rec = new ExternalValueRecord(database, existingExternalRid, blob);
      externalBucket.updateRecord(rec, true);
      rid = existingExternalRid;
    }
    database.getTransaction().trackExternalValueWrite(rid);
    // AFTER THE WRITE, WHICH CAN PAD THE BLOB TO THE MINIMUM SIZE OF A RECORD: THE FINGERPRINT IS OF THE BYTES A READ GETS BACK
    return new ExternalWriteResult(rid, typeByte, fingerprintOf(blob));
  }

  /**
   * Resolves the paired external bucket, or explains why it is missing. Both the read and the write path go through
   * here so a tiered bucket that was not loaded produces the same actionable message on either side (#5636): the
   * write path used to raise a bare {@code SchemaException} while the read path carried the guidance.
   * <p>
   * Uses {@link com.arcadedb.schema.Schema#getBucketByIdIfExists(int)} deliberately. The throwing
   * {@code getBucketById(int)} raises in exactly the case tested for here, which would make the message below
   * unreachable.
   */
  private LocalBucket resolveExternalBucket(final DatabaseInternal database, final int externalBucketId,
      final String operation) {
    final LocalBucket externalBucket = database.getSchema().getEmbedded().getBucketByIdIfExists(externalBucketId);
    if (externalBucket == null)
      // Typical cause: the paired external bucket was created on a tiered path (configured via
      // arcadedb.externalPropertyBucketPath) and the database was reopened with that config unset or
      // pointing elsewhere, so FileManager's secondary scan never picked the file up. The schema still
      // references the old bucket id, but the file isn't loaded -> we'd otherwise NPE on getRecord.
      throw new ExternalBucketNotFoundException(
          "Cannot " + operation + " EXTERNAL property: external bucket id=" + externalBucketId + " is not loaded. "
              + "If the bucket was tiered to a secondary path, set 'arcadedb.externalPropertyBucketPath' "
              + "to the same value used at creation time and reopen the database.");
    return externalBucket;
  }

  /** A RID stored in a record: one of a record read through a database link is translated to what the source database sees. */
  private static RID storedRID(final Database database, final Binary content, final int bucketId, final long position) {
    return content instanceof LinkedBinary linked ? linked.rid(bucketId, position) : RID.create(database, bucketId, position);
  }

  private Binary decrypted(final Binary encrypted) {
    final Binary content = new Binary(dataEncryption.decrypt(encrypted.getBytes()));
    return encrypted instanceof LinkedBinary linked ? linked.wrap(content) : content;
  }

  public Object readExternalValue(final DatabaseInternal database, final int externalBucketId, final long position,
      final EmbeddedModifier embeddedModifier) {
    return readExternalValue(database, externalBucketId, position, embeddedModifier, false);
  }

  /**
   * Reads the value blob at the given external RID. When {@code compressed} is true, the blob's value-bytes are
   * LZ4-compressed and prefixed by an uncompressed-size varint. The compression flag is supplied by the caller -
   * usually derived from the main record's type byte. LZ4 fast and LZ4 HC share the same byte format, so this
   * method does not need to know which encoder produced the bytes.
   */
  public Object readExternalValue(final DatabaseInternal database, final int externalBucketId, final long position,
      final EmbeddedModifier embeddedModifier, final boolean compressed) {
    return decodeExternalValue(database, readExternalBlob(database, externalBucketId, position), embeddedModifier, compressed, null);
  }

  private Binary readExternalBlob(final DatabaseInternal database, final int externalBucketId, final long position) {
    return resolveExternalBucket(database, externalBucketId, "read").getRecord(RID.create(database, externalBucketId, position))
        .copyOfContent();
  }

  private static long fingerprintOf(final Binary blob) {
    return HashIndexBucket.murmurHash64(blob.getContent(), blob.getContentBeginOffset(), blob.size());
  }

  /**
   * Reads the value of an EXTERNAL property, {@code buffer} positioned right after its type byte.
   * <p>
   * The pages of a commit become visible one by one: read into that, the blob can be the one BEFORE the main record that led here,
   * and an update computed from it would find the main record unchanged at its commit (issue #15897). With no publication open when
   * the blob is read, it is at least as recent as the main record. With one open the fingerprint tells whether it is the blob the
   * main record was written with, and only one that is not waits for the publication to end and is read again: a replica under
   * write load has a publication open almost all the time. A blob that still differs once no publication is open is newer than the
   * main record the caller holds, which its write is refused for.
   * <p>
   * A {@code REPEATABLE_READ} transaction can hold the page of the blob since it read ANOTHER value on it, and the main record only
   * from now: the two are of different commits with no publication involved. The fingerprint tells that too, and the committed blob
   * is answered when it is the one the main record names ({@link #committedBlobOf}). When it is not, another commit replaced it:
   * the value of the main record is nowhere to be read, and the transaction was promised no mix of the two.
   * <p>
   * A main record without fingerprint was written before it existed, so no commit under way wrote it, and is read as it always was.
   *
   * @throws ConcurrentModificationException when the publication does not end in time, or under {@code REPEATABLE_READ} when the
   *                                         value the main record was written with was replaced since
   */
  private Object readExternalPointer(final DatabaseInternal database, final Binary buffer, final EmbeddedModifier embeddedModifier,
      final byte type) {
    final LinkedBinary linked = buffer instanceof LinkedBinary linkedBuffer ? linkedBuffer : null;
    final Binary blob = linked != null ? linked.readAsCaller(() -> readPointedBlob(database, buffer)) : readPointedBlob(database, buffer);
    return decodeExternalValue(database, blob, embeddedModifier, isExternalCompressedType(type), linked);
  }

  private Binary readPointedBlob(final DatabaseInternal database, final Binary buffer) {
    final int externalBucketId = (int) buffer.getNumber();
    final long position = buffer.getNumber();

    final TransactionContext tx = database.getTransactionIfExists();
    final boolean repeatableRead = tx != null && tx.isRepeatableRead();
    final boolean publishing = (database.getPageManager().getPublicationSequence() & 1) != 0;
    // UNDER READ_COMMITTED TOO, WHEN THE TRANSACTION WROTE ANOTHER VALUE ON THE PAGE AND READS IT FROM ITS OWN COPY SINCE
    final boolean canBeHeld = repeatableRead || tx != null && tx.holdsPages() && isBlobPageHeld(database, tx, externalBucketId, position);
    if (!publishing && !canBeHeld)
      return readExternalBlob(database, externalBucketId, position);

    if (buffer.size() - buffer.position() < Binary.BYTE_SERIALIZED_SIZE + Binary.LONG_SERIALIZED_SIZE
        || buffer.getByte() != BinaryTypes.EXTERNAL_FINGERPRINT_MARKER)
      return readExternalBlob(database, externalBucketId, position);
    final long fingerprint = buffer.getLong();

    // THE FIRST READ PINS THE PAGES OF THE BLOB UNDER REPEATABLE_READ, AND THE SECOND ONE WOULD GET THEM BACK
    final int mark = repeatableRead ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      Binary blob = readExternalBlobIfExists(database, externalBucketId, position);
      if (blob == null && !resolveExternalBucket(database, externalBucketId, "read").fireBeforeReadEvents(
          RID.create(database, externalBucketId, position)))
        // HIDDEN BY A LISTENER, NOT MISSING: IT STAYS HIDDEN, THE COMMITTED PAGE BELOW IS READ WITHOUT ASKING THE LISTENERS
        throw new RecordNotFoundException("External value #" + externalBucketId + ":" + position + " not found",
            RID.create(database, externalBucketId, position));
      if (publishing && !isBlobOf(blob, fingerprint)) {
        awaitNoPublication(database, externalBucketId, position);
        if (repeatableRead)
          tx.releasePinsSince(mark);
        blob = readExternalBlobIfExists(database, externalBucketId, position);
      }
      if (canBeHeld && !isBlobOf(blob, fingerprint)) {
        final Binary committed = committedBlobOf(database, tx, externalBucketId, position, fingerprint);
        if (committed != null)
          blob = committed;
        else if (repeatableRead && tx.getStatus() == TransactionContext.STATUS.BEGUN
            && !tx.isSlotWrittenInTransaction(RID.create(database, externalBucketId, position)))
          // NOT THE TRANSACTION'S OWN WRITE. THE ONES OF ITS COMMIT ARE NOT TRACKED, AND THE COMMIT CHECKS WHAT IT WRITES
          throw new ConcurrentModificationException("The external value #" + externalBucketId + ":" + position
              + " was changed by a concurrent transaction after its record was read. Please retry the operation");
      }
      if (blob == null)
        throw new RecordNotFoundException("External value #" + externalBucketId + ":" + position + " not found",
            RID.create(database, externalBucketId, position));
      return blob;
    } finally {
      if (repeatableRead)
        tx.endPinRecording(mark);
    }
  }

  /**
   * The committed blob the main record was written with, for a transaction that holds an older page of it, or null when the
   * committed one is not that either. Under {@code REPEATABLE_READ} it is kept in the transaction, as the content of a multi-page
   * record served the same way is (#9620), so every later read answers it. The older page stays held: the value it was pinned for
   * repeats, and an update of this one is refused.
   */
  private static Binary committedBlobOf(final DatabaseInternal database, final TransactionContext tx, final int externalBucketId,
      final long position, final long fingerprint) {
    final RID rid = RID.create(database, externalBucketId, position);
    final LocalBucket externalBucket = database.getSchema().getEmbedded().getBucketByIdIfExists(externalBucketId);
    final byte[] served = tx.getSnapshotRecordContent(rid);
    if (served != null) {
      final Binary blob = new Binary(served);
      if (isBlobOf(blob, fingerprint))
        return blob;
    }
    final Binary committed = externalBucket != null ? externalBucket.getRecordFromCommittedPage(rid) : null;
    if (committed == null)
      return null;
    final Binary blob = committed.copyOfContent();
    if (!isBlobOf(blob, fingerprint))
      return null;
    if (tx.isRepeatableRead())
      tx.setSnapshotRecordContent(rid, blob.toByteArray());
    return blob;
  }

  private static boolean isBlobPageHeld(final DatabaseInternal database, final TransactionContext tx, final int externalBucketId,
      final long position) {
    final LocalBucket externalBucket = database.getSchema().getEmbedded().getBucketByIdIfExists(externalBucketId);
    return externalBucket != null && externalBucket.isPageHeldInTransaction(tx, position);
  }

  private static boolean isBlobOf(final Binary blob, final long fingerprint) {
    return blob != null && fingerprintOf(blob) == fingerprint;
  }

  /** The blob, or null when there is none: during a publication, the one of a value the commit creates is not visible yet. */
  private Binary readExternalBlobIfExists(final DatabaseInternal database, final int externalBucketId, final long position) {
    try {
      return readExternalBlob(database, externalBucketId, position);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * Returns after an instant with no publication open. One that is open is waited out; publications that overlap each other, as on a
   * replica under write load, can keep one open for as long as they come, so the next ones are then held off for that instant.
   */
  private static void awaitNoPublication(final DatabaseInternal database, final int externalBucketId, final long position) {
    final PageManager pageManager = database.getPageManager();
    if ((pageManager.awaitPublicationEnd(ConsistentKeyLookup.PUBLICATION_WAIT_NANOS) & 1) == 0)
      return;
    try {
      if (pageManager.callWithPublicationsHeld(EXTERNAL_VALUE_WAIT_NANOS, () -> Boolean.TRUE) != null)
        return;
    } catch (final Exception e) {
      throw new DatabaseOperationException("Error on reading the external value #" + externalBucketId + ":" + position, e);
    }
    throw new ConcurrentModificationException("The external value #" + externalBucketId + ":" + position
        + " is being changed by a concurrent transaction. Please retry the operation");
  }

  /** @param linked the record the value belongs to when it was read through a database link, whose mark the value takes, or null */
  private Object decodeExternalValue(final DatabaseInternal database, final Binary stored, final EmbeddedModifier embeddedModifier,
      final boolean compressed, final LinkedBinary linked) {
    final Binary buffer = linked != null ? linked.wrap(stored) : stored;
    buffer.position(Binary.BYTE_SERIALIZED_SIZE); // SKIP RECORD TYPE BYTE
    final byte valueType = buffer.getByte();
    if (!compressed)
      return deserializeValue(database, buffer, valueType, embeddedModifier);

    final int uncompressedSize = (int) buffer.getUnsignedNumber();
    // Length-prefixed payload (Binary.getBytes reads varint length + the bytes). Trailing space (if any) is
    // ignored, leaving the format extensible to a future footer/checksum without a migration.
    final byte[] compressedBytes = buffer.getBytes();
    final byte[] decompressed = CompressionFactory.getLZ4().decompress(compressedBytes, uncompressedSize);
    final Binary value = new Binary(decompressed);
    return deserializeValue(database, linked != null ? linked.wrap(value) : value, valueType, embeddedModifier);
  }

  /**
   * Reused by cascade-delete and the orphan-cleanup-on-update path inside {@link #serializeProperties}: scans
   * the OLD buffer for TYPE_EXTERNAL pointers, keyed by property name.
   * <p>
   * <b>Gating check: {@code hasExternalBuckets()}, not {@code hasExternalProperties()}.</b>
   * The two are different and the distinction is load-bearing:
   * <ul>
   *   <li>{@code hasExternalProperties()} reflects the CURRENT schema (count of properties currently flagged
   *       EXTERNAL). It flips to false the instant {@code setExternal(false)} commits, before any record has
   *       been re-serialised. Using it as the gate would skip orphan-cleanup during the EXTERNAL→inline
   *       migration window and leak external blobs.</li>
   *   <li>{@code hasExternalBuckets()} reflects the lifetime of the paired-bucket mapping
   *       ({@code externalBucketIdByPrimaryBucketId} non-empty). It stays true through the entire migration
   *       window: schema flag flipped → REBUILD TYPE re-serialises every record → orphan-cleanup empties the
   *       paired buckets → {@code reclaimEmptyExternalBuckets()} drops them and clears the map. Only at that
   *       point does it return false, and by then no record can carry a stale TYPE_EXTERNAL pointer.</li>
   * </ul>
   * Types that have never used the EXTERNAL feature have an empty map, so this fast-exit pays for itself on
   * the (very common) update hot path of plain-vanilla types.
   */
  public Map<String, RID> findExistingExternalRids(final Database database, final Document record) {
    return findExistingExternalRids(database, record, getStorageType(database, record));
  }

  /** @param storageType the type owning the record's bucket, as {@link #getStorageType} resolves it */
  private Map<String, RID> findExistingExternalRids(final Database database, final Document record,
      final DocumentType storageType) {
    final RID identity = record.getIdentity();
    if (identity == null)
      return Collections.emptyMap();
    if (!(record instanceof BaseDocument))
      return Collections.emptyMap();
    if (!(storageType instanceof LocalDocumentType ldt) || !ldt.hasExternalBuckets())
      return Collections.emptyMap();
    final Binary buf = ((BaseRecord) record).getBuffer();
    if (buf == null)
      return Collections.emptyMap();

    // Scan the record's own buffer in place (no copy). The buffer is the read-side of the record's content,
    // which by the time serializeProperties reaches us has finished its own reads (it pulls the property map
    // first via propertiesAsMap, which deserialises and caches into a Map, then calls us). Cascade-delete and
    // CHECK DATABASE both call us outside any other buffer iteration. We still save/restore the position so
    // a future caller mid-iteration would not be disturbed - cheap insurance for a hot update path.
    final int savedPosition = buf.position();
    try {
      buf.position(((DocumentInternal) record).getPropertiesStartingPosition());

      final int headerEndOffset = buf.getInt();
      final int properties = (int) buf.getUnsignedNumber();
      if (properties <= 0)
        return Collections.emptyMap();

      final Dictionary dictionary = database.getSchema().getDictionary();
      Map<String, RID> result = null;

      for (int i = 0; i < properties; i++) {
        final int nameId = (int) buf.getUnsignedNumber();
        final int contentPosition = (int) buf.getUnsignedNumber();
        final int afterHeader = buf.position();

        buf.position(headerEndOffset + contentPosition);
        final byte type = buf.getByte();
        // All three external type bytes carry the same [bucketIdVarint][positionVarint] RID; only the blob
        // decoder differs (raw / LZ4 fast / LZ4 HC). Cascade-delete and orphan cleanup only need the RID.
        if (isExternalType(type)) {
          final int extBucketId = (int) buf.getNumber();
          final long extPosition = buf.getNumber();
          if (result == null)
            result = new HashMap<>();
          result.put(dictionary.getNameById(nameId), RID.create(database, extBucketId, extPosition));
        }

        buf.position(afterHeader);
      }
      return result == null ? Collections.emptyMap() : result;
    } catch (Exception e) {
      // Bump the JVM-cumulative counter so CHECK DATABASE surfaces the leak rate without waiting for the
      // next paired-bucket scan. The orphan blob (if any) will eventually be caught by the orphan scan,
      // but counting failures gives an early signal that something is corrupting record buffers.
      externalRidScanFailures.incrementAndGet();
      LogManager.instance().log(this, Level.WARNING,
          """
          Could not parse old buffer to recover external RIDs for record %s: %s. External records linked to this \
          record may be orphaned in the paired bucket. (cumulative scan failures since process start: %d)""",
          e, identity, e.getMessage(), externalRidScanFailures.get());
      return Collections.emptyMap();
    } finally {
      buf.position(savedPosition);
    }
  }

  public Class<?> getDateImplementation() {
    return dateImplementation;
  }

  /**
   * Points the serializer at the class dates deserialize into, given either the {@link Class} itself or its name.
   * <p>
   * Issue #7163: no longer a CHECKED {@code ClassNotFoundException}. Every caller that holds a name got it from a
   * setting, and a setting's value now passes through {@code GlobalConfiguration.coerce}, which resolves and
   * refuses a class name where it enters - so the callers left here either hold a resolved {@link Class} already
   * (and were writing a catch block that could not fire) or hold a name that has been validated once. A name
   * that still fails to resolve is a configuration error, and this reports it as one.
   * <p>
   * Deliberately ONE method taking {@link Object} rather than an {@code Object}/{@code Class} overload pair:
   * {@code ContextConfiguration.getValue} is generic in its return type, so at an overloaded call site Java
   * infers {@code Class<?>} and inserts a cast that fails on the perfectly legal stored class NAME.
   */
  public void setDateImplementation(final Object dateImplementation) {
    final Class<?> previous = this.dateImplementation;
    this.dateImplementation = toClass(dateImplementation);
    if (previous != null && previous != this.dateImplementation)
      implementationChanged();
  }

  /**
   * Registers who is told, after the fact, that the class DATE or DATETIME values are held as has changed (issue #10104). The
   * REGEXP of such a property is matched against the text of that class, so a change can leave a pattern that no value satisfies;
   * a statement that changes the class can refuse that change beforehand, but this setter is also reached by routes that cannot
   * (the configuration an open reads, a replicated setting, any other caller), and the owner of the database registers here so
   * that none of them is silent. Not told when the class is set to the one already in force. The listener runs after the class has
   * changed, so an exception it throws is logged and not rethrown: the caller of the setter could not undo the change anyway.
   */
  public void setImplementationChangeListener(final Runnable listener) {
    this.implementationChangeListener = listener;
  }

  private void implementationChanged() {
    final Runnable listener = implementationChangeListener;
    if (listener == null)
      return;
    try {
      listener.run();
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "A listener of the date implementation change failed", e);
    }
  }

  public Class<?> getDateTimeImplementation() {
    return dateTimeImplementation;
  }

  /**
   * The class a {@code DATETIME_MICROS} / {@code DATETIME_NANOS} value is read back as: the configured datetime
   * implementation, or {@code LocalDateTime} when that one stops at the millisecond (issue #8158).
   */
  public Class<?> getSubMillisDateTimeImplementation() {
    return subMillisDateTimeImplementation;
  }

  /** See {@link #setDateImplementation(Object)}. */
  public void setDateTimeImplementation(final Object dateTimeImplementation) {
    final Class<?> previous = this.dateTimeImplementation;
    this.dateTimeImplementation = toClass(dateTimeImplementation);
    this.subMillisDateTimeImplementation = subMillisDateTimeImplementation(this.dateTimeImplementation);
    if (previous != null && previous != this.dateTimeImplementation)
      implementationChanged();
  }

  /**
   * The class a DATETIME_MICROS or DATETIME_NANOS value is held as when DATETIME is held as {@code dateTimeImplementation}:
   * the same one, unless it cannot carry sub-millisecond precision.
   */
  public static Class<?> subMillisDateTimeImplementation(final Class<?> dateTimeImplementation) {
    return dateTimeImplementation.equals(Date.class) || dateTimeImplementation.equals(Calendar.class) ?
        LocalDateTime.class :
        dateTimeImplementation;
  }

  private static Class<?> toClass(final Object implementation) {
    if (implementation instanceof Class<?> c)
      return c;
    try {
      // not initialized: naming a class in a setting must not run its static initializer
      return Class.forName(implementation.toString(), false, BinarySerializer.class.getClassLoader());
    } catch (final ClassNotFoundException e) {
      throw new ConfigurationException("Date implementation '" + implementation + "' not found", e);
    } catch (final LinkageError e) {
      throw new ConfigurationException("Date implementation '" + implementation + "' cannot be loaded");
    }
  }

  /**
   * The object a stored DATE or DATETIME value of the given binary type reads back as: an epoch count in the type's own unit
   * (days for a DATE) turned into the implementation class the database is configured with. The one definition, shared by a
   * document property and a TimeSeries column of the same declared type (issue #9725), so the two cannot hand back
   * different objects for the same instant.
   */
  public Object deserializeTemporal(final Database database, final long epoch, final byte type) {
    return switch (type) {
      case BinaryTypes.TYPE_DATE -> DateUtils.date(database, epoch, dateImplementation);
      case BinaryTypes.TYPE_DATETIME_SECOND -> DateUtils.dateTime(database, epoch, ChronoUnit.SECONDS, dateTimeImplementation, ChronoUnit.SECONDS);
      case BinaryTypes.TYPE_DATETIME -> DateUtils.dateTime(database, epoch, ChronoUnit.MILLIS, dateTimeImplementation, ChronoUnit.MILLIS);
      case BinaryTypes.TYPE_DATETIME_MICROS ->
          DateUtils.dateTime(database, epoch, ChronoUnit.MICROS, subMillisDateTimeImplementation, ChronoUnit.MICROS);
      case BinaryTypes.TYPE_DATETIME_NANOS ->
          DateUtils.dateTime(database, epoch, ChronoUnit.NANOS, subMillisDateTimeImplementation, ChronoUnit.NANOS);
      default -> throw new IllegalArgumentException("Binary type " + type + " is not a date or a datetime");
    };
  }

  public BinaryComparator getComparator() {
    return comparator;
  }

  private void serializeDateTime(final Database database, final Binary content, final Object value, final byte type) {
    // Stored, so an instant the precision cannot hold is refused instead of saturated into a different one (issue #9725)
    content.putUnsignedNumber(DateUtils.dateTimeToTimestampExact(database, value, DateUtils.getPrecisionFromBinaryType(type)));
  }

  public void setDataEncryption(final DataEncryption dataEncryption) {
    this.dataEncryption = dataEncryption;
  }

  public DataEncryption getDataEncryption() {
    return dataEncryption;
  }

  /**
   * Converts a spatial4j Shape object to WKT (Well-Known Text) format.
   * Optimized with cached WKT writer to avoid creating a new writer for each Point.
   * This eliminates all reflection overhead from the previous implementation.
   */
  private String convertShapeToWKT(final Object shape) {
    try {
      // Cast to Shape interface (direct - no reflection!)
      final Shape spatialShape = (Shape) shape;

      // Initialize cached WKT writer on first use (thread-safe via volatile)
      if (cachedWktWriter == null) {
        synchronized (BinarySerializer.class) {
          if (cachedWktWriter == null) {
            final SpatialContext spatialContext = spatialShape.getContext();
            final SupportedFormats formats = spatialContext.getFormats();
            cachedWktWriter = formats.getWktWriter();
          }
        }
      }

      // Convert shape to WKT using cached writer (fast - no reflection, no object creation!)
      return cachedWktWriter.toString(spatialShape);

    } catch (Exception e) {
      // Fallback to toString() if WKT conversion fails
      LogManager.instance().log(this, Level.WARNING, "Failed to convert shape to WKT, using toString(): %s", e, e.getMessage());
      return shape.toString();
    }
  }

  /**
   * Serializes a spatial4j Shape to binary format.
   * Format: subtype(1 byte) + shape-specific data
   * - Point: x(double) + y(double) = 17 bytes total
   * - Circle: x(double) + y(double) + radius(double) = 25 bytes total
   * - Rectangle: minX + minY + maxX + maxY = 33 bytes total
   * This is much more efficient than WKT strings (e.g., "POINT(48.856 2.352)" = 20+ chars).
   */
  private void serializeGeometryBinary(final Binary content, final Shape shape) {
    if (shape instanceof Point point) {
      // Point: 1 byte subtype + 16 bytes (2 doubles)
      content.putByte(BinaryTypes.GEOMETRY_SUBTYPE_POINT);
      content.putNumber(Double.doubleToLongBits(point.getX()));
      content.putNumber(Double.doubleToLongBits(point.getY()));

    } else if (shape instanceof Circle circle) {
      // Circle: 1 byte subtype + 24 bytes (3 doubles)
      content.putByte(BinaryTypes.GEOMETRY_SUBTYPE_CIRCLE);
      content.putNumber(Double.doubleToLongBits(circle.getCenter().getX()));
      content.putNumber(Double.doubleToLongBits(circle.getCenter().getY()));
      content.putNumber(Double.doubleToLongBits(circle.getRadius()));

    } else if (shape instanceof Rectangle rect) {
      // Rectangle: 1 byte subtype + 32 bytes (4 doubles)
      content.putByte(BinaryTypes.GEOMETRY_SUBTYPE_RECTANGLE);
      content.putNumber(Double.doubleToLongBits(rect.getMinX()));
      content.putNumber(Double.doubleToLongBits(rect.getMinY()));
      content.putNumber(Double.doubleToLongBits(rect.getMaxX()));
      content.putNumber(Double.doubleToLongBits(rect.getMaxY()));

    } else {
      // Unknown shape type - fall back to WKT string for compatibility
      LogManager.instance().log(this, Level.WARNING,
          "Unknown shape type %s, falling back to WKT string serialization", shape.getClass().getName());
      // Write a special subtype 0 to indicate WKT fallback
      content.putByte((byte) 0);
      content.putString(convertShapeToWKT(shape));
    }
  }

  /**
   * Deserializes a binary geometry back to a spatial4j Shape object.
   * Reads subtype byte and reconstructs the appropriate shape.
   */
  private Shape deserializeGeometryBinary(final Binary content) {
    final byte subtype = content.getByte();
    final SpatialContext ctx = GeoUtils.getSpatialContext();

    return switch (subtype) {
      case BinaryTypes.GEOMETRY_SUBTYPE_POINT -> {
        final double x = Double.longBitsToDouble(content.getNumber());
        final double y = Double.longBitsToDouble(content.getNumber());
        yield ctx.getShapeFactory().pointXY(x, y);
      }
      case BinaryTypes.GEOMETRY_SUBTYPE_CIRCLE -> {
        final double x = Double.longBitsToDouble(content.getNumber());
        final double y = Double.longBitsToDouble(content.getNumber());
        final double radius = Double.longBitsToDouble(content.getNumber());
        final Point center = ctx.getShapeFactory().pointXY(x, y);
        yield ctx.getShapeFactory().circle(center, radius);
      }
      case BinaryTypes.GEOMETRY_SUBTYPE_RECTANGLE -> {
        final double minX = Double.longBitsToDouble(content.getNumber());
        final double minY = Double.longBitsToDouble(content.getNumber());
        final double maxX = Double.longBitsToDouble(content.getNumber());
        final double maxY = Double.longBitsToDouble(content.getNumber());
        yield ctx.getShapeFactory().rect(minX, maxX, minY, maxY);
      }
      case 0 -> {
        // WKT fallback format
        final String wkt = content.getString();
        try {
          yield ctx.getFormats().getWktReader().read(wkt);
        } catch (Exception e) {
          throw new SerializationException("Failed to parse WKT geometry: " + wkt, e);
        }
      }
      default -> throw new SerializationException("Unknown geometry subtype: " + subtype);
    };
  }

}
