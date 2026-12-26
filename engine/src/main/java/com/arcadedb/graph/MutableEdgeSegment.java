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

import com.arcadedb.database.*;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.RidLongHashMap;

import java.util.concurrent.atomic.AtomicInteger;

import static com.arcadedb.schema.Property.RID_PROPERTY;

public class MutableEdgeSegment extends BaseRecord implements EdgeSegment, RecordInternal {
  public static final byte RECORD_TYPE = 3;
  public static final int CONTENT_START_POSITION =
          Binary.BYTE_SERIALIZED_SIZE + Binary.INT_SERIALIZED_SIZE + BinaryTypes.getTypeSize(BinaryTypes.TYPE_RID);
  /** How many times a walk re-reads the committed image of a segment whose previous one a concurrent commit deleted (#11713). */
  private static final int MAX_CHAIN_RESYNC_ATTEMPTS = 3;
  private final RID NULL_RID;

  private int bufferSize;

  public MutableEdgeSegment(final Database database, final RID rid) {
    super(database, rid, null);
    NULL_RID = new RID(-1, -1);
    this.buffer = null;
  }

  public MutableEdgeSegment(final Database database, final RID rid, final Binary buffer) {
    super(database, rid, buffer);
    NULL_RID = new RID(-1, -1);
    this.buffer = buffer;
    if (buffer != null) {
      this.buffer.setAutoResizable(false);
      this.bufferSize = buffer.size();
    }
  }

  public MutableEdgeSegment(final DatabaseInternal database, final int bufferSize) {
    super(database, null, new Binary(bufferSize));
    NULL_RID = new RID(-1, -1);
    this.buffer.setAutoResizable(false);
    this.bufferSize = bufferSize;
    buffer.putByte(0, RECORD_TYPE);
    buffer.putInt(Binary.BYTE_SERIALIZED_SIZE, CONTENT_START_POSITION);
    buffer.position(Binary.BYTE_SERIALIZED_SIZE + Binary.INT_SERIALIZED_SIZE);
    database.getSerializer().serializeValue(database, buffer, BinaryTypes.TYPE_RID, NULL_RID); // NEXT
  }

  @Override
  public EdgeSegment copy() {
    return new MutableEdgeSegment(database, rid, buffer.copyOfContent());
  }

  /** A copy of what this segment holds, to give back with {@link #restoreContent} (issue #10346). */
  public Binary snapshotContent() {
    return buffer.copyOfContent();
  }

  /**
   * Gives this segment back, in place, the content {@link #snapshotContent} copied: a statement that appended to the object the
   * transaction queued for its commit, and was taken back, leaves it holding edges that exist no more.
   */
  public void restoreContent(final Binary snapshot) {
    final Binary restored = snapshot.copyOfContent();
    restored.setAutoResizable(false);
    this.buffer = restored;
  }

  @Override
  public byte getRecordType() {
    return RECORD_TYPE;
  }

  /**
   * If there is room in the current segment, adds the RID at the beginning of the list. This allows to maintain the list of edges always ordered
   * by descending insertion time.
   *
   * @param edgeRID
   * @param vertexRID
   * @return
   */
  @Override
  public boolean add(final RID edgeRID, final RID vertexRID) {
    final Binary ridSerialized = database.getContext().getTemporaryBuffer1();
    BinarySerializer.writeGraphPointer(ridSerialized, edgeRID);
    BinarySerializer.writeGraphPointer(ridSerialized, vertexRID);

    final int used = getUsed();

    final int ridSerializedSize = ridSerialized.size();

    if (used + ridSerializedSize <= bufferSize) {
      // APPEND AT THE BEGINNING OF THE CURRENT CHUNK
      buffer.move(CONTENT_START_POSITION, CONTENT_START_POSITION + ridSerializedSize, used - CONTENT_START_POSITION);

      buffer.putByteArray(CONTENT_START_POSITION, ridSerialized.getContent(), ridSerialized.getContentBeginOffset(),
              ridSerializedSize);

      // UPDATE USED BYTES
      setUsed(used + ridSerializedSize);

      return true;
    }

    // NO ROOM
    return false;
  }

  /**
   * {@link #add} for the commit-time replay of this transaction's appends onto a chunk that concurrent appends filled meanwhile
   * (issue #11498): an entry that does not fit makes the chunk grow by the bytes it needs, up to {@code maxSize}, instead of
   * being refused. Growing keeps the chunk where it is, so the vertex's edge list, and the vertex, are not touched.
   *
   * @return false when the chunk would have to grow past {@code maxSize}
   */
  public boolean addGrowingUpTo(final RID edgeRID, final RID vertexRID, final int maxSize) {
    if (add(edgeRID, vertexRID))
      return true;

    final Binary ridSerialized = database.getContext().getTemporaryBuffer1();
    BinarySerializer.writeGraphPointer(ridSerialized, edgeRID);
    BinarySerializer.writeGraphPointer(ridSerialized, vertexRID);

    final int used = getUsed();
    final int needed = used + ridSerialized.size();
    if (needed > maxSize)
      return false;

    final byte[] grown = new byte[needed];
    buffer.getByteArray(0, grown, 0, used);
    final Binary grownBuffer = new Binary(grown);
    grownBuffer.setAutoResizable(false);
    this.buffer = grownBuffer;
    this.bufferSize = needed;
    return add(edgeRID, vertexRID);
  }

  /**
   * Appends the edge at the end of the segment in O(1) without shifting existing content.
   * Ideal for bulk import where insertion order within a segment is irrelevant.
   */
  @Override
  public boolean addAtEnd(final RID edgeRID, final RID vertexRID) {
    final Binary ridSerialized = database.getContext().getTemporaryBuffer1();
    BinarySerializer.writeGraphPointer(ridSerialized, edgeRID);
    BinarySerializer.writeGraphPointer(ridSerialized, vertexRID);

    final int used = getUsed();
    final int ridSerializedSize = ridSerialized.size();

    if (used + ridSerializedSize <= bufferSize) {
      // APPEND AT THE END (NO SHIFT NEEDED)
      buffer.putByteArray(used, ridSerialized.getContent(), ridSerialized.getContentBeginOffset(), ridSerializedSize);
      setUsed(used + ridSerializedSize);
      return true;
    }

    // NO ROOM
    return false;
  }

  /**
   * Fast path for bulk import: writes 4 zigzag+VLQ encoded numbers directly into the segment buffer
   * without creating RID objects, temporary buffers, or going through the serializer dispatch.
   * Typically 3-5x faster than addAtEnd(RID, RID) for the encoding step.
   */
  @Override
  public boolean addAtEndDirect(final int edgeBucketId, final long edgePosition,
      final int vertexBucketId, final long vertexPosition) {
    // Pre-calculate total bytes needed (avoids writing then rolling back if no room)
    final int bytesNeeded = Binary.getNumberSpace(edgeBucketId)
        + Binary.getNumberSpace(edgePosition)
        + Binary.getNumberSpace(RID.toStoredBucketId(vertexBucketId))
        + Binary.getNumberSpace(vertexPosition);

    final int used = getUsed();
    if (used + bytesNeeded > bufferSize)
      return false;

    // Write directly at the end position using inlined VLQ encoding
    buffer.position(used);
    buffer.putNumber(edgeBucketId);
    buffer.putNumber(edgePosition);
    buffer.putNumber(RID.toStoredBucketId(vertexBucketId));
    buffer.putNumber(vertexPosition);
    setUsed(used + bytesNeeded);

    return true;
  }

  @Override
  public int addManyAtEndDirect(final int[] edgeBucketIds, final long[] edgePositions,
      final int[] vertexBucketIds, final long[] vertexPositions, final int from, final int to) {
    int used = getUsed();
    final int limit = bufferSize;
    int written = 0;

    for (int i = from; i < to; i++) {
      final int bytesNeeded = Binary.getNumberSpace(edgeBucketIds[i])
          + Binary.getNumberSpace(edgePositions[i])
          + Binary.getNumberSpace(RID.toStoredBucketId(vertexBucketIds[i]))
          + Binary.getNumberSpace(vertexPositions[i]);

      if (used + bytesNeeded > limit)
        break;

      buffer.position(used);
      buffer.putNumber(edgeBucketIds[i]);
      buffer.putNumber(edgePositions[i]);
      buffer.putNumber(RID.toStoredBucketId(vertexBucketIds[i]));
      buffer.putNumber(vertexPositions[i]);
      used += bytesNeeded;
      written++;
    }

    if (written > 0)
      setUsed(used);

    return written;
  }

  @Override
  public boolean containsEdge(final RID rid) {
    final int used = getUsed();
    if (used == 0)
      return false;

    // AS IT IS STORED, SO NO ENTRY IS CONVERTED TO BE COMPARED
    final long bucketId = RID.toStoredBucketId(rid.getBucketId());
    final long position = rid.getPosition();

    buffer.position(CONTENT_START_POSITION);

    while (buffer.position() < used) {
      final long currEdgeBucketId = buffer.getNumber();
      final long currEdgePosition = buffer.getNumber();
      if (currEdgeBucketId == bucketId && currEdgePosition == position)
        return true;

      // SKIP VERTEX RID
      buffer.getNumber();
      buffer.getNumber();
    }

    return false;
  }

  @Override
  public int recordEdgesTo(final RidLongHashMap target, final long value) {
    final int used = getUsed();
    if (used == 0)
      return 0;

    int recorded = 0;
    buffer.position(CONTENT_START_POSITION);
    while (buffer.position() < used) {
      final int edgeBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long edgePosition = buffer.getNumber();
      // SKIP VERTEX RID
      buffer.skipNumber();
      buffer.skipNumber();
      // A LIGHTWEIGHT EDGE HAS NO RECORD: ITS ENTRY IS LOCATED BY (TYPE, NEIGHBOUR), NEVER BY ITS RID
      if (edgePosition > -1) {
        target.put(edgeBucketId, edgePosition, value);
        ++recorded;
      }
    }
    return recorded;
  }

  @Override
  public RID getFirstEdgeConnectedToVertex(final RID rid, final int[] edgeBucketFilter) {
    final int used = getUsed();
    if (used == 0)
      return null;

    final int bucketId = rid.getBucketId();
    final long position = rid.getPosition();

    buffer.position(CONTENT_START_POSITION);

    while (buffer.position() < used) {
      final int currEdgeBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currEdgePositionInBucket = buffer.getNumber();

      final int currVertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currVertexPosition = buffer.getNumber();
      if (currVertexBucketId == bucketId && currVertexPosition == position) {
        if (edgeBucketFilter != null) {
          // FILTER BY EDGE BUCKETS
          for (int i = 0; i < edgeBucketFilter.length; i++) {
            if (currEdgeBucketId == edgeBucketFilter[i])
              return new RID(currEdgeBucketId, currEdgePositionInBucket);
          }
        } else
          return new RID(currEdgeBucketId, currEdgePositionInBucket);
      }
    }

    return null;
  }

  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    final JSONObject json = new JSONObject();
    final RID identity = getIdentity();
    if (includeMetadata && identity != null)
      json.put(RID_PROPERTY, identity.toString());
    final int used = getUsed();
    if (used > 0) {
      final JSONArray entries = new JSONArray();

      buffer.position(CONTENT_START_POSITION);
      while (buffer.position() < used) {
        // The operands of + are evaluated left to right, which is the order the four numbers were written in
        final String edge = new RID(RID.fromStoredBucketId(buffer.getNumber()), buffer.getNumber()).toString();
        final String vertex = new RID(RID.fromStoredBucketId(buffer.getNumber()), buffer.getNumber()).toString();
        entries.put(new JSONObject().put("edge", edge).put("vertex", vertex));
      }

      if (!entries.isEmpty())
        json.put("entries", entries);
    }
    return json;
  }

  @Override
  public boolean removeEntry(final int currentPosition, final int nextItemPosition) {
    int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return false;

    if (currentPosition > used)
      return false;

    if (used - nextItemPosition < 0) {
      // CORRUPTION, UPDATE THE BOUNDARIES
      setUsed(currentPosition);
      buffer.position(currentPosition);
      return false;
    }

    if (used - nextItemPosition > 0)
      // MOVE THE ENTIRE BUFFER FROM THE NEXT ITEM TO THE CURRENT ONE
      buffer.move(nextItemPosition, currentPosition, used - nextItemPosition);

    used -= nextItemPosition - currentPosition;
    setUsed(used);

    buffer.position(currentPosition);

    return true;
  }

  @Override
  public int removeEdge(final RID rid) {
    int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return 0;

    // AS IT IS STORED, SO NO ENTRY IS CONVERTED TO BE COMPARED
    final long bucketId = RID.toStoredBucketId(rid.getBucketId());
    final long position = rid.getPosition();

    buffer.position(CONTENT_START_POSITION);

    int found = 0;
    while (buffer.position() < used) {
      final int lastPos = buffer.position();

      final long currEdgeBucketId = buffer.getNumber();
      final long currEdgePosition = buffer.getNumber();

      buffer.getNumber();
      buffer.getNumber();

      if (currEdgeBucketId == bucketId && currEdgePosition == position) {
        // FOUND MOVE THE ENTIRE BUFFER FROM THE NEXT ITEM TO THE CURRENT ONE
        buffer.move(buffer.position(), lastPos, used - buffer.position());

        used -= buffer.position() - lastPos;
        setUsed(used);

        buffer.position(lastPos);
        ++found;
        break;
      }
    }

    return found;
  }

  @Override
  public int removeVertex(final RID rid) {
    int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return 0;

    final int bucketId = rid.getBucketId();
    final long position = rid.getPosition();

    buffer.position(CONTENT_START_POSITION);

    int found = 0;
    while (buffer.position() < used) {
      final int lastPos = buffer.position();

      buffer.getNumber();
      buffer.getNumber();

      final int currVertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currVertexPosition = buffer.getNumber();

      if (currVertexBucketId == bucketId && currVertexPosition == position) {
        // FOUND MOVE THE ENTIRE BUFFER FROM THE NEXT ITEM TO THE CURRENT ONE
        buffer.move(buffer.position(), lastPos, used - buffer.position());

        used -= buffer.position() - lastPos;
        setUsed(used);

        buffer.position(lastPos);
        ++found;
        break;
      }
    }

    return found;
  }

  @Override
  public boolean containsLightEdge(final int edgeTypeBucketId, final RID vertexRID) {
    final int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return false;

    final int vertexBucketId = vertexRID.getBucketId();
    final long vertexPosition = vertexRID.getPosition();

    buffer.position(CONTENT_START_POSITION);

    while (buffer.position() < used) {
      final int currEdgeBucketId = (int) buffer.getNumber();
      final long currEdgePosition = buffer.getNumber();
      final int currVertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currVertexPosition = buffer.getNumber();

      if (currEdgeBucketId == edgeTypeBucketId && currEdgePosition < 0 && currVertexBucketId == vertexBucketId
          && currVertexPosition == vertexPosition)
        return true;
    }

    return false;
  }

  @Override
  public int countLightEdges(final int edgeTypeBucketId, final RID vertexRID) {
    final int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return 0;

    final int vertexBucketId = vertexRID.getBucketId();
    final long vertexPosition = vertexRID.getPosition();

    int count = 0;
    buffer.position(CONTENT_START_POSITION);
    while (buffer.position() < used) {
      final int currEdgeBucketId = (int) buffer.getNumber();
      final long currEdgePosition = buffer.getNumber();
      final int currVertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currVertexPosition = buffer.getNumber();

      if (currEdgeBucketId == edgeTypeBucketId && currEdgePosition < 0 && currVertexBucketId == vertexBucketId
          && currVertexPosition == vertexPosition)
        ++count;
    }
    return count;
  }

  @Override
  public int removeLightEdge(final int edgeTypeBucketId, final RID vertexRID) {
    int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return 0;

    final int vertexBucketId = vertexRID.getBucketId();
    final long vertexPosition = vertexRID.getPosition();

    buffer.position(CONTENT_START_POSITION);

    while (buffer.position() < used) {
      final int lastPos = buffer.position();

      final int currEdgeBucketId = (int) buffer.getNumber();
      final long currEdgePosition = buffer.getNumber();
      final int currVertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final long currVertexPosition = buffer.getNumber();

      if (currEdgeBucketId == edgeTypeBucketId && currEdgePosition < 0 && currVertexBucketId == vertexBucketId
          && currVertexPosition == vertexPosition) {
        // FOUND MOVE THE ENTIRE BUFFER FROM THE NEXT ITEM TO THE CURRENT ONE
        buffer.move(buffer.position(), lastPos, used - buffer.position());

        used -= buffer.position() - lastPos;
        setUsed(used);

        buffer.position(lastPos);
        return 1;
      }
    }

    return 0;
  }

  @Override
  public long count(final EdgeBucketMask edgeMask) {
    long total = 0;

    final int used = getUsed();
    if (used > 0) {
      buffer.position(CONTENT_START_POSITION);

      while (buffer.position() < used) {
        final long edgeBucketId = buffer.getNumber();
        // SKIP EDGE RID POSITION AND VERTEX RID
        buffer.skipNumber();
        buffer.skipNumber();
        buffer.skipNumber();

        if (edgeMask == null || edgeMask.matches(edgeBucketId))
          ++total;
      }
    }

    return total;
  }

  @Override
  public void countInto(final EdgeBucketMask[] edgeMasks, final EdgeBucketMask[] neighborMasks, final boolean[] skipSelfLoops,
      final RID owner, final long[] counts) {
    // A FLAG WITHOUT ITS OWNER WOULD SILENTLY COUNT THE SELF LOOPS IT ASKS TO LEAVE OUT
    if (skipSelfLoops != null && owner == null)
      throw new IllegalArgumentException("Self loops cannot be left out of the count without the vertex owning the list");

    final int used = getUsed();
    if (used <= CONTENT_START_POSITION)
      return;

    final int filters = edgeMasks.length;
    // THE POSITION OF THE FAR END IS DECODED ONLY WHEN A FILTER HAS TO TELL A SELF LOOP APART
    final boolean checkSelfLoops = skipSelfLoops != null;
    final long ownerBucketId = checkSelfLoops ? owner.getBucketId() : -1;
    final long ownerPosition = checkSelfLoops ? owner.getPosition() : -1;
    // AN ENTRY IS FOUR NUMBERS, IN THE ORDER add() WRITES THEM: EDGE BUCKET, EDGE POSITION, VERTEX BUCKET, VERTEX POSITION
    buffer.position(CONTENT_START_POSITION);
    while (buffer.position() < used) {
      final long edgeBucketId = buffer.getNumber();
      buffer.skipNumber(); // EDGE POSITION: NEGATIVE FOR A LIGHT EDGE, IRRELEVANT TO THE COUNT
      final long vertexBucketId = RID.fromStoredBucketId(buffer.getNumber());
      final boolean selfLoop;
      if (checkSelfLoops)
        selfLoop = buffer.getNumber() == ownerPosition && vertexBucketId == ownerBucketId;
      else {
        buffer.skipNumber(); // VERTEX POSITION
        selfLoop = false;
      }

      for (int i = 0; i < filters; i++)
        if ((edgeMasks[i] == null || edgeMasks[i].matches(edgeBucketId))
            && (neighborMasks[i] == null || neighborMasks[i].matches(vertexBucketId)) && !(selfLoop && skipSelfLoops[i]))
          ++counts[i];
    }
  }

  /**
   * Hands every entry of this segment to {@code visitor} as the four numbers it is stored as, newest first like every walk,
   * decoding no RID (issue #11012).
   */
  public void forEachEntry(final EdgeListScanner.EntryVisitor visitor) {
    final int used = getUsed();
    int position = CONTENT_START_POSITION;
    while (position < used) {
      final long edgeBucketId = buffer.getNumberAt(position);
      position += buffer.getNumberSizeAt(position);
      final long edgePosition = buffer.getNumberAt(position);
      position += buffer.getNumberSizeAt(position);
      final long vertexBucketId = buffer.getNumberAt(position);
      position += buffer.getNumberSizeAt(position);
      final long vertexPosition = buffer.getNumberAt(position);
      position += buffer.getNumberSizeAt(position);
      visitor.visit(RID.fromStoredBucketId(edgeBucketId), edgePosition, RID.fromStoredBucketId(vertexBucketId), vertexPosition);
    }
  }

  /**
   * The segment before this one in the chain as the open transaction has it NOW, which is not always the one the pointer of this
   * instance names (issue #11234). A walk reads a segment as it stood when it reached it, and the transaction can then delete the
   * segment it points at: a removal that empties a segment deletes it and relinks the one in front around it, on the transaction's
   * copy of that one, not on the walk's. The pointer then names a segment that is gone, and the walk goes on with the one the chain
   * was relinked to, or ends when the transaction deleted the whole list (see {@link TransactionContext#edgeSegmentDeleted}).
   */
  @Override
  public EdgeSegment getPrevious() {
    return getPrevious((char) 0);
  }

  /**
   * @param walkMark the mark of the walk ({@link DatabaseInternal#graphWalkMark()}), or 0 for a caller with none, which then takes
   *                 one when it needs it
   */
  @Override
  public EdgeSegment getPrevious(final char walkMark) {
    final RID previousRID = previousRIDInTransaction(this);
    if (previousRID == null)
      return null;
    try {
      return (EdgeSegment) database.lookupByRID(previousRID, true);
    } catch (final RecordNotFoundException e) {
      return previousOfCommittedImage(previousRID, e, walkMark);
    }
  }

  /**
   * The segment before this one as the newest committed image of this segment names it, for a walk whose image of this segment is
   * older than a commit that deleted the segment it points at (issue #11713). A walk reads a segment as it stood when it reached
   * it: a transaction that commits in between can empty the segment behind it, delete it, and relink the committed image of this
   * one around it. The pointer of the walk's image then names a segment that is gone, and the walk goes on from the one the chain
   * was relinked to: the entries of the deleted segment were removed by that same commit, so none is lost.
   * <p>
   * Three answers that are not a segment:
   * <ul>
   * <li>the image read again still names the missing segment: with no commit in flight or published since the walk began the
   * chain itself is broken, not raced, and the {@link RecordNotFoundException} is reported as it always was (CHECK DATABASE
   * repairs it); otherwise the image is one that predates the delete or is only half published, and the conflict is answered
   * (see {@link ImmutableDocument#missingGraphRecord});</li>
   * <li>this segment was deleted too, or the newest image keeps naming segments that disappear before they are read: the walk has
   * lost its place in the chain, which is a conflict with a concurrent writer and is answered with the retryable
   * {@link ConcurrentModificationException};</li>
   * <li>the committed image is the end of the chain.</li>
   * </ul>
   * Under REPEATABLE_READ the image a lookup answers is the one the transaction pinned, and a segment the transaction wrote is its
   * own copy: both can still name the missing segment, and both get the conflict when a commit was published since the walk
   * began, since the chain they began on cannot be served.
   */
  private EdgeSegment previousOfCommittedImage(final RID missingPrevious, final RecordNotFoundException notFound,
      final char walkMark) {
    final RID self = getIdentity();
    if (self == null)
      throw notFound;

    RID missing = missingPrevious;
    for (int attempt = 0; attempt < MAX_CHAIN_RESYNC_ATTEMPTS; ++attempt) {
      final EdgeSegment committed;
      try {
        committed = (EdgeSegment) database.lookupByRID(self, true);
      } catch (final RecordNotFoundException selfGone) {
        throw new ConcurrentModificationException(
            "Edge segment " + self + " was deleted by a concurrent transaction while it was walked: retry the operation", selfGone);
      }

      final RID previous = previousRIDInTransaction(committed);
      if (previous == null)
        return null;
      if (previous.equals(missing))
        // THE IMAGE READ AGAIN STILL NAMES THE MISSING SEGMENT. THAT IS A BROKEN CHAIN ONLY WHEN NO COMMIT WAS IN FLIGHT OR PUBLISHED
        // SINCE THE WALK BEGAN: THE IMAGE CAN BE THE TRANSACTION'S OWN COPY, A PAGE IT PINNED (REPEATABLE_READ), OR THE PAGE OF A
        // COMMIT THAT HAS PUBLISHED THE DELETE BUT NOT YET THE RELINK, AND THEN IT IS A CONFLICT TO RETRY
        throw ImmutableDocument.missingGraphRecord(database, missing, walkMark != 0 ? walkMark : database.graphWalkMark(), notFound);

      try {
        return (EdgeSegment) database.lookupByRID(previous, true);
      } catch (final RecordNotFoundException goneAgain) {
        // ANOTHER COMMIT DELETED THE SEGMENT THE NEWEST IMAGE NAMED BEFORE IT COULD BE READ: LOOK AGAIN
        missing = previous;
      }
    }
    throw new ConcurrentModificationException("Edge segments behind " + self
        + " keep being deleted by concurrent transactions while they are walked: retry the operation", notFound);
  }

  /** The pointer of {@code segment} resolved through the segments the open transaction deleted, see {@link #getPrevious()}. */
  private RID previousRIDInTransaction(final EdgeSegment segment) {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null ? tx.resolveDeletedEdgeSegment(segment.getPreviousRID()) : segment.getPreviousRID();
  }

  @Override
  public RID getPreviousRID() {
    // NOTE: the on-disk pointer is historically labelled "NEXT" but it links to the PREVIOUS chunk in list
    // order (the list is stored head-first, newest chunk first). Side-effect: moves the buffer position.
    buffer.position(Binary.BYTE_SERIALIZED_SIZE + Binary.INT_SERIALIZED_SIZE);

    final RID previousRID = (RID) database.getSerializer().deserializeValue(database, buffer, BinaryTypes.TYPE_RID, null);

    if (previousRID.getBucketId() == -1 && previousRID.getPosition() == -1)
      return null;

    return previousRID;
  }

  @Override
  public void setPrevious(final EdgeSegment previous) {
    setPrevious(previous.getIdentity());
  }

  /**
   * Links to the previous chunk by its RID alone, for a caller that knows it without having the chunk loaded (GraphBatch, #9575).
   */
  public void setPrevious(final RID previous) {
    if (previous == null)
      throw new IllegalArgumentException("Previous chunk is not persistent");
    buffer.position(Binary.BYTE_SERIALIZED_SIZE + Binary.INT_SERIALIZED_SIZE);
    database.getSerializer().serializeValue(database, buffer, BinaryTypes.TYPE_RID, previous); // PREVIOUS
  }

  @Override
  public Binary getContent() {
    buffer.position(bufferSize);
    buffer.flip();
    return buffer;
  }

  @Override
  public int getUsed() {
    return buffer.getInt(Binary.BYTE_SERIALIZED_SIZE);
  }

  private void setUsed(final int size) {
    buffer.putInt(Binary.BYTE_SERIALIZED_SIZE, size);
  }

  @Override
  public RID getRID(final AtomicInteger currentPosition) {
    buffer.position(currentPosition.get());
    final RID next = BinarySerializer.readGraphPointer(database, buffer); // NEXT
    currentPosition.set(buffer.position());
    return next;
  }

  @Override
  public int nextEntryInBuckets(final int position, final EdgeBucketMask bucketMask) {
    final int used = getUsed();
    int entryStart = position;

    buffer.position(entryStart);
    while (entryStart < used) {
      if (bucketMask.matches(buffer.getNumber()))
        return entryStart;

      // SKIP EDGE POSITION AND VERTEX RID
      buffer.getNumber();
      buffer.getNumber();
      buffer.getNumber();
      entryStart = buffer.position();
    }

    return used;
  }

  @Override
  public void skipRID(final AtomicInteger currentPosition) {
    buffer.position(currentPosition.get());
    buffer.getNumber();
    buffer.getNumber();
    currentPosition.set(buffer.position());
  }

  @Override
  public int getRecordSize() {
    return buffer.size();
  }

  @Override
  public void setIdentity(final RID rid) {
    this.rid = rid;
  }

  @Override
  public void unsetDirty() {
    // IGNORE THIS FLAG
  }

  public boolean isEmpty() {
    return getUsed() <= CONTENT_START_POSITION;
  }
}
