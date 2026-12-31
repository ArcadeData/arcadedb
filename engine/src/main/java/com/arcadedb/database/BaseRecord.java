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
package com.arcadedb.database;

import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;

public abstract class BaseRecord implements Record {
  protected final DatabaseInternal database;
  protected       RID              rid;
  protected       Binary           buffer;

  protected BaseRecord(final Database database, final RID rid, final Binary buffer) {
    this.database = (DatabaseInternal) database;
    this.rid = upgradeRID(rid);
    this.buffer = buffer;
  }

  @Override
  public RID getIdentity() {
    return rid;
  }

  /**
   * Ensures the stored RID is a {@link DatabaseRID} bound to this record's database so that callers of {@link #getIdentity()} always receive a RID that
   * resolves against the owning database regardless of thread-local state. The 8-byte overhead vs a bare {@link RID} is negligible compared to the rest of
   * the record (binary buffer, schema pointers, property maps).
   */
  protected RID upgradeRID(final RID rid) {
    if (rid == null || rid instanceof DatabaseRID || database == null)
      return rid;
    return new DatabaseRID(database, rid.getBucketId(), rid.getPosition());
  }

  @Override
  public Record getRecord() {
    return this;
  }

  @Override
  public Record getRecord(final boolean loadContent) {
    return this;
  }

  @Override
  public int size() {
    Binary current = buffer;
    if (current == null) {
      reload();
      current = buffer;
    }
    return current != null ? current.size() : -1;
  }

  /**
   * The bytes of content this record holds in memory right now, or 0 for a record handed out without its content that
   * nothing has read yet. Unlike {@link #size()} it never loads the record: it is for a caller that keeps records and has
   * to know what they weigh.
   */
  public int getLoadedSize() {
    final Binary current = buffer;
    return current != null ? current.size() : 0;
  }

  /**
   * Returns the record content, or fails with a message that says WHICH record and WHY instead of letting the caller
   * dereference a {@code null} buffer.
   * <p>
   * A record legitimately reaches an accessor unmaterialised. An {@code AFTER READ} listener can filter it away, in
   * which case {@code ImmutableDocument.checkForLazyLoading()} leaves the buffer {@code null} and returns
   * {@code false}; {@link #reload()} leaves it {@code null} for a record deleted in the meanwhile, because it swallows
   * the {@link RecordNotFoundException} the bucket raised; and a record instance shared between threads - which the API
   * does not allow, but applications still do - can have it nulled by a concurrent {@link #reload()} between the
   * lazy-load and the dereference. All three used to arrive as
   * {@code Cannot invoke "com.arcadedb.database.Binary.rewind()" because "this.buffer" is null}, which names no
   * record, no operation and no reason, or - on the read path, one frame deeper - as an NPE the serializer swallowed
   * and logged as "Possible corrupted record", a diagnosis pointing at corruption that is not there.
   * <p>
   * The field is read ONCE and handed back for the caller to use: re-reading it after the null check is precisely what
   * lets a concurrent {@link #reload()} null it in between and reintroduce the NPE this method exists to replace.
   *
   * @param operation what the caller was about to do, rendered as "Cannot &lt;operation&gt; record #x:y". Pass a
   *                  constant - the message is only built on the failure path, so it costs nothing on the hot path
   *
   * @return the record content, never {@code null}
   *
   * @throws RecordNotFoundException if the record content is not available
   */
  protected Binary requireBuffer(final String operation) {
    final Binary current = buffer;
    if (current == null)
      throw new RecordNotFoundException("Cannot " + operation + " record " + rid
          + ": the record content is not available (deleted, filtered by an after-read event, or unloaded concurrently"
          + " - a record instance must not be shared between threads)", rid);
    return current;
  }

  /**
   * Reloads the record content from the page, re-applying the after-read events.
   * <p>
   * The buffer this installs is NOT positioned at the record's properties: positioning is the subclass's job, because
   * only the subclass knows how long its fixed prefix is. {@link BaseDocument#reload()} seeks to
   * {@code propertiesStartingPosition} after calling this, and every document/vertex/edge shape funnels through it. A
   * future direct subclass that does not override this method inherits an unpositioned buffer.
   */
  @Override
  public void reload() {
    if (rid != null && database.isOpen()) {
      try {
        final Binary read = database.getSchema().getBucketById(rid.getBucketId()).getRecord(rid);
        buffer = read;

        final Record loaded = database.invokeAfterReadEvents(this);
        if (loaded == null) {
          buffer = null;
        } else if (loaded != this) {
          // A LISTENER THAT MODIFIES THE RECORD RELOADS IT ITSELF (NOTHING FIRES THEN), SO THE IMAGE LOADED LAST IS THE ONE THE RETURNED
          // RECORD WAS BUILT FROM
          final Binary stored = buffer != null ? buffer : read;
          // CREATE A BUFFER FROM THE MODIFIED RECORD, THE SAME WAY ImmutableDocument.checkForLazyLoading() DOES.
          // TAKING getBuffer() INSTEAD WOULD DISCARD WHAT THE LISTENER DID: ON A DIRTY MutableDocument THAT BUFFER
          // STILL HOLDS THE PRE-MODIFICATION CONTENT, AND IT IS null OUTRIGHT FOR A RECORD BUILT FROM SCRATCH.
          // serializeForRead() INSTEAD OF serialize(): THIS IS A READ, SO AN EXTERNAL PROPERTY MUST BE RENDERED INLINE
          // INSTEAD OF BEING WRITTEN TO (OR DELETED FROM) THE PAIRED EXTERNAL BUCKET (ISSUE #5770).
          // getNotReusable() IS MANDATORY: FOR A DIRTY RECORD THE SERIALIZER RETURNS THE PER-THREAD SCRATCH BUFFER.
          // THE STORED IMAGE IS KEPT WITH IT (ISSUE #12579): A WRITE OR A DELETE OF THIS RECORD COMPARES THAT ONE WITH THE SLOT
          buffer = ListenerRewrittenBinary.of(database.getSerializer().serializeForRead(database, loaded).getNotReusable(),
              stored.copyOfContent());
        }

      } catch (final RecordNotFoundException e) {
        // IGNORE IT
      }
    }
  }

  @Override
  public void delete() {
    database.deleteRecord(this);
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (!(o instanceof Identifiable))
      return false;

    final RID pRID = ((Identifiable) o).getIdentity();
    if (rid != null || pRID != null)
      return rid != null && rid.equals(pRID);

    // NEITHER HAS AN IDENTITY: AN EMBEDDED DOCUMENT, OR A COPY OF ONE, IS EQUAL BY CONTENT TO ANOTHER ONE, AS ITS CONTENT HASH CODE SAYS.
    // ANY OTHER RECORD (A NEW DOCUMENT, VERTEX OR EDGE, ONE WHOSE CREATION WAS ROLLED BACK, A DETACHED COPY OF A RECORD NEVER SAVED) IS EQUAL
    // TO ITSELF ONLY, AS ITS IDENTITY HASH CODE SAYS. TWO NULL IDENTITIES USED TO MAKE ANY TWO OF THEM EQUAL, WHATEVER THEIR TYPE AND
    // CONTENT, WITH DIFFERENT HASH CODES (ISSUES #14363 AND #15280)
    return isEmbeddedContent() && o instanceof BaseRecord other && other.isEmbeddedContent()
        && ImmutableEmbeddedDocument.sameContent((Document) this, (Document) other);
  }

  /**
   * Whether this record is an embedded document or a copy of one (a detached copy, the copy a remote client builds), which has no
   * identity of its own and is therefore equal by content to another one, with a hash code taken from its content.
   */
  protected boolean isEmbeddedContent() {
    return false;
  }

  @Override
  public int hashCode() {
    if (rid != null)
      return rid.hashCode();
    return isEmbeddedContent() ? ImmutableEmbeddedDocument.contentHashCode((Document) this) : super.hashCode();
  }

  @Override
  public String toString() {
    return rid != null ? rid.toString() : "#?:?";
  }

  @Override
  public Database getDatabase() {
    return database;
  }

  public Binary getBuffer() {
    return buffer;
  }

  /**
   * The image of this record as its bucket held it when it was read: {@link #getBuffer()}, except for a record whose content an
   * after-read listener replaced (a decryption, for instance), which keeps the image it was read as (issue #12579). The one to
   * compare with the record's slot, to find out whether another transaction changed the record since it was read, and to clean the
   * indexes up from: the listener's content is what the record answers, not what is stored.
   */
  public Binary getStoredBuffer() {
    final Binary current = buffer;
    return current instanceof ListenerRewrittenBinary rewritten ? rewritten.getStoredImage() : current;
  }

  /** Whether {@link #getBuffer()} holds the content an after-read listener returned instead of the stored image. */
  boolean isContentRewrittenByListener() {
    return buffer instanceof ListenerRewrittenBinary;
  }

  /**
   * A copy of this record's content for the {@link MutableDocument} {@code modify()} builds over it: the stored image goes along when
   * a listener rewrote the content, so the copy is saved and deleted against the image its original was read as (issue #12579).
   */
  protected static Binary copyOfContentForModify(final Binary content) {
    return ListenerRewrittenBinary.copyOf(content);
  }

  public void setBuffer(final Binary buffer) {
    this.buffer = buffer;
  }

  @Override
  public Document asDocument() {
    if (this instanceof Edge)
      throw new ClassCastException("Cannot cast an edge to a document");
    if (this instanceof Vertex)
      throw new ClassCastException("Cannot cast a vertex to a document");
    throw new ClassCastException("Current record is not a document");
  }

  @Override
  public Document asDocument(final boolean loadContent) {
    if (this instanceof Edge)
      throw new ClassCastException("Cannot cast the edge " + getIdentity() + " to a document");
    if (this instanceof Vertex)
      throw new ClassCastException("Cannot cast the vertex " + getIdentity() + " to a document");
    throw new ClassCastException("Current record is not a document");
  }

  @Override
  public Vertex asVertex() {
    if (this instanceof Edge)
      throw new ClassCastException("Cannot cast the edge " + getIdentity() + " to a vertex");
    if (this instanceof Document)
      throw new ClassCastException("Cannot cast the document " + getIdentity() + " to a vertex");
    throw new ClassCastException("Current record is not a vertex");
  }

  @Override
  public Vertex asVertex(final boolean loadContent) {
    if (this instanceof Edge)
      throw new ClassCastException("Cannot cast the edge " + getIdentity() + " to a vertex");
    if (this instanceof Document)
      throw new ClassCastException("Cannot cast the document " + getIdentity() + " to a vertex");
    throw new ClassCastException("Current record is not a vertex");
  }

  @Override
  public Edge asEdge() {
    if (this instanceof Vertex)
      throw new ClassCastException("Cannot cast the vertex " + getIdentity() + " to an edge");
    if (this instanceof Document)
      throw new ClassCastException("Cannot cast the document " + getIdentity() + " to an edge");
    throw new ClassCastException("Current record is not a edge");
  }

  @Override
  public Edge asEdge(final boolean loadContent) {
    if (this instanceof Vertex)
      throw new ClassCastException("Cannot cast the vertex " + getIdentity() + " to an edge");
    if (this instanceof Document)
      throw new ClassCastException("Cannot cast the document " + getIdentity() + " to an edge");
    throw new ClassCastException("Current record is not a edge");
  }
}
