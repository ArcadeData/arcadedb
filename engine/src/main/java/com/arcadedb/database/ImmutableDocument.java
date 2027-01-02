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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.BasePage;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.ExternalBucketNotFoundException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.security.HiddenProperties;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.Interruptions;

import java.io.IOException;
import java.lang.reflect.Array;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

/**
 * Immutable document implementation. To modify the record, you need to get the mutable representation by calling {@link #modify()}. This implementation keeps the
 * information in a byte[] to reduce the amount of objects to be managed by the Garbage Collector. For recurrent access to the record property you could evaluate
 * to return the mutable version of it that is backed by an internal map where the record properties are cached in RAM.
 *
 * @author Luca Garulli
 */
public class ImmutableDocument extends BaseDocument {
  // #8610: a read that went stale is kept as STALE_READ - id, in place of the id of the transaction it was read in (one
  // field, not two), so the mark still names that transaction
  private static final int STALE_READ = -2;
  // #16124: in place of the version of the page the content was read from, for content read from none: see markNotStoredContent()
  private static final long NOT_STORED = Long.MAX_VALUE;

  /**
   * Version of the page this record's content was read from, when it was read straight from its own page by a scan
   * (issue #8312), -1 when unknown. It lets {@link #pinPageAndReloadIfStale()} skip the reload of a record whose page
   * has not changed since: same page version, same bytes.
   */
  private long contentPageVersion = -1;
  // #8610: the transaction this record was read in (see readTransactionId()), -1 when unknown, or STALE_READ - that id
  // once the reload modify() performs found the content changed since that read. The mark stays for the rest of that
  // transaction: every later modify() of this instance gets the same page without reloading, so a value computed from
  // the read before would otherwise slip through a second modify(). A later transaction reusing the instance holds it
  // across transactions, and gets the silent refresh. An int, not a long: 8 more bytes pushed a vertex into a larger
  // allocation size and cost ~10% of a vertex scan. Written without synchronization like the rest of the record state:
  // an instance shared by threads can at worst gain or miss one retryable conflict.
  private int readInTransaction = -1;
  // ISSUE #11713: 0, OR THE COMMITS PUBLISHED (SEE commitMark()) WHEN THE WALK THAT HANDED THIS RECORD OUT FROM A GRAPH REFERENCE
  // - AN ADJACENCY ENTRY, THE ENDPOINT OF AN EDGE - WITHOUT READING IT BEGAN: A LAZY LOAD THAT FINDS IT GONE AFTER A COMMIT MET A
  // CONCURRENT DELETE (SEE readContentOfLazyRecord()). TWO BYTES OF THE FOUR OF PADDING THIS CLASS ENDS WITH: NEITHER THIS CLASS,
  // NOR ImmutableVertex, NOR ImmutableEdge GROWS BY IT (48, 56 AND 56 BYTES WITH COMPRESSED POINTERS)
  private char reachedAtCommit;
  // THE ID (see HiddenProperties) OF THE SET OF PROPERTIES A READ PRIVILEGE HIDES FROM THE USER THIS RECORD WAS READ FOR, 0 WHEN
  // NONE. THE OTHER TWO SPARE BYTES OF PADDING, SO MASKING COSTS A RECORD NO MEMORY
  private char hiddenSet;

  protected ImmutableDocument(final Database graph, final DocumentType type, final RID rid, final Binary buffer) {
    super(graph, type, rid, buffer);
  }

  @Override
  public boolean has(final String propertyName) {
    if (propertyName == null)
      return false;

    checkForLazyLoading();
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, propertyName))
      return false;
    return database.getSerializer().hasProperty(database, requireBuffer("check a property of"), propertyName, rid);
  }

  @Override
  public Object get(final String propertyName) {
    if (propertyName == null)
      return null;

    checkForLazyLoading();
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, propertyName))
      return null;
    // OUTSIDE THE try: A MISSING CONTENT IS NOT A DESERIALIZATION ERROR TO BE LOGGED AND ANSWERED WITH null. THE
    // SERIALIZER SWALLOWS THE NPE A null BUFFER RAISES AND LOGS IT AS "Possible corrupted record", SO A FILTERED OR
    // CONCURRENTLY UNLOADED RECORD USED TO BE INDISTINGUISHABLE FROM ONE WITHOUT THAT PROPERTY
    final Binary content = requireBuffer("read a property of");
    try {
      return database.getSerializer().deserializePropertyOf(database, content, this, propertyName, rid, null);
    } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
      // A CLOSED DATABASE IS NOT A DAMAGED RECORD: LET THE CALLER SEE IT, AS db.query() DOES (SAME AT EVERY CATCH BELOW). NOR IS AN
      // EXTERNAL VALUE A CONCURRENT TRANSACTION CHANGED: THE CALLER RETRIES (ISSUE #15897)
      throw e;
    } catch (Exception e) {
      Interruptions.rethrowIfInterruption(e);
      LogManager.instance().log(this, Level.SEVERE, "Error on loading property '%s' from record %s", e, propertyName, rid);
      return null;
    }
  }

  /**
   * One pass over the record header instead of the two {@link #has(String)} and {@link #get(String)} take (issue #8266).
   */
  @Override
  public Object getIfPresent(final String propertyName, final Object absentValue) {
    if (propertyName == null)
      return absentValue;

    checkForLazyLoading();
    if (hiddenSet != 0 && HiddenProperties.hides(hiddenSet, propertyName))
      return absentValue;
    final Binary content = requireBuffer("read a property of");
    try {
      return database.getSerializer().deserializePropertyOf(database, content, this, propertyName, rid, absentValue);
    } catch (final DatabaseIsClosedException | DatabaseLinkException | ConcurrentModificationException | ExternalBucketNotFoundException e) {
      throw e;
    } catch (Exception e) {
      Interruptions.rethrowIfInterruption(e);
      // deserializeProperty() ALREADY CATCHES EVERYTHING ITSELF (SAME "Possible corrupted record" LOG) AND ANSWERS
      // absentValue/null PER ITS DOCUMENTED FOUND-VS-NOT-FOUND CONTRACT, SO THIS CATCH IS DEAD TODAY. absentValue,
      // NOT null, IS STILL THE RIGHT ANSWER IF IT EVER DOES FIRE: null WOULD SILENTLY BREAK THE "TELL ABSENT FROM
      // NULL" CONTRACT THIS METHOD EXISTS FOR.
      LogManager.instance().log(this, Level.SEVERE, "Error on loading property '%s' from record %s", e, propertyName, rid);
      return absentValue;
    }
  }

  /**
   * Finds in one pass over this record's header where the value of each wanted property starts, for a caller that reads
   * several properties of the record and would otherwise walk the header once per property (issue #9496). The values
   * are then read with {@link #getPropertyAt}.
   *
   * @param slotByNameId the index in {@code positions} of every wanted property, by its dictionary id (negative for a
   *                     property that is not wanted)
   * @param positions    receives where each wanted property's value starts, or -1 when the record does not have it
   * @param wanted       how many properties {@code slotByNameId} wants
   *
   * @return the content the positions refer to, to hand back to {@link #getPropertyAt}, or null when the properties
   * must be read one by one with {@link #getIfPresent}: the record was filtered away by an after-read event, or its
   * header does not read. The positions are valid only while this record holds that content, and only for the thread
   * that walked it - a record instance is not shared between threads
   */
  public Binary locateProperties(final int[] slotByNameId, final int[] positions, final int wanted) {
    checkForLazyLoading();
    // THE POSITIONS WOULD LEAD TO THE HIDDEN PROPERTIES TOO: THE CALLER READS ONE BY ONE THROUGH THE MASKED getIfPresent()
    if (hiddenSet != 0)
      return null;
    final Binary content = buffer;
    if (content == null || !database.getSerializer().locateProperties(content, slotByNameId, positions, wanted))
      return null;
    return content;
  }

  /**
   * The value of the property {@code propertyName}, which {@link #locateProperties} found starting at {@code position}
   * of {@code located}: what {@link #getIfPresent} answers for a property the record has. When this record's content is
   * not {@code located} any longer - reloaded since - the property is looked up again.
   */
  public Object getPropertyAt(final Binary located, final String propertyName, final int position, final Object absentValue) {
    if (located != buffer)
      return getIfPresent(propertyName, absentValue);
    return database.getSerializer().deserializePropertyAt(database, located, this, propertyName, rid, position);
  }

  /**
   * Loads the record content now instead of on the first property access. The parallel scan calls it on its producer
   * threads, so the load (and the after-read events) run there and not on the single thread consuming the scan
   * (issue #8265). A record already loaded is left as it is.
   *
   * @return {@code false} if an after-read event filtered the record away, {@code true} otherwise
   */
  public boolean loadContent() {
    checkForLazyLoading();
    return buffer != null;
  }

  /**
   * Records the version of the page the content of this record was read from. Only for content read whole from the
   * record's own page (not through a placeholder, not a multi-page record), which is the page {@link #modify()} pins.
   */
  public void setContentPageVersion(final long pageVersion) {
    this.contentPageVersion = pageVersion;
  }

  /**
   * Marks the content of this record as the one of a {@link MutableDocument#snapshot()}: it answers what the record held then, and a
   * {@link #modify()} the transaction has no working copy for reads the record again instead of building on it.
   */
  void markNotStoredContent() {
    contentPageVersion = NOT_STORED;
  }

  /**
   * This record, or a {@link MutableDocument#snapshot()} of it when its type keeps values in a paired external bucket: a record decodes
   * those when they are asked for, so a later write of the transaction would be read through it (issue #16124).
   */
  public ImmutableDocument withExternalValues() {
    if (contentPageVersion == NOT_STORED || rid == null || rid.getPosition() < 0 || !(type instanceof LocalDocumentType localType)
        || !localType.hasExternalProperties() || !loadContent())
      return this;
    final Binary content = copyOfContentForModify(requireBuffer("copy"));
    final MutableDocument copy = (MutableDocument) database.getRecordFactory().newMutableRecord(database, type);
    copy.setIdentity(rid);
    copy.restoreContent(content, false, false);
    return copy.snapshot();
  }

  @Override
  public void reload() {
    // THE RELOADED CONTENT COMES FROM THE BUCKET, NOT FROM A PAGE WHOSE VERSION THIS RECORD KNOWS
    contentPageVersion = -1;
    // #12642: a reload reads the content again, from the transaction's own image of the page when it holds the page modified, and
    // the record that tracks such reads must know it the same way it does for a lazy load (see readContentOfLazyRecord())
    final TransactionContext tx = tracksReadsFromOwnImage() ? ((DatabaseInternal) database).getTransactionIfExists() : null;
    final long ownImageReads = tx != null ? tx.getOwnImageReads() : 0L;
    super.reload();
    if (tx != null && tx.getOwnImageReads() != ownImageReads)
      contentReadFromOwnImage();
  }

  /**
   * Gets this record ready to be turned into a mutable one.
   * <p>
   * If the transaction already holds the record, that is returned and must be used. A record of a kind that pins its
   * page on modify ({@link #pinsPageOnModify()}, a vertex) inside a transaction whose page image does not hold that page
   * yet has it pinned, and its content refreshed if the page moved on ({@link #pinPageAndReloadIfStale()}). Any other
   * record keeps the content it was read with, as it always did, unless a scan read that content straight from the page
   * and the page moved on since ({@link #reloadIfPageMoved()}): before issue #8312 a scan handed out lazy records that
   * were only loaded here, so a commit landing between the scan and the modify() was always seen, and still must be.
   *
   * @param kind the record kind, for the error message
   *
   * @return the record the transaction already holds, or {@code null}
   */
  protected Record prepareForModify(final String kind) {
    if (rid == null)
      return null;

    // THE RECORD'S BUCKET BELONGS TO NO TYPE ANY MORE (ALTER TYPE ... BUCKET -x LEAVES ITS RECORDS IN PLACE). THERE IS NO SCHEMA
    // TO CONVERT, VALIDATE OR INDEX A WRITE AGAINST, AND EVERY ONE OF THOSE STEPS READ THE TYPE WITHOUT A CHECK: SET, CONTENT,
    // MERGE, REMOVE AND A BARE save() EACH ENDED ON A NullPointerException. REFUSED HERE, THE ONE PLACE A PERSISTENT RECORD
    // BECOMES WRITABLE, SO NO WRITE PATH CAN REACH THEM (ISSUE #11335)
    if (type == null)
      throw new SchemaException("Cannot modify " + kind + " " + rid + ": bucket '" + database.getSchema().getBucketById(rid.getBucketId())
          .getName() + "' belongs to no type. Attach it to a type with ALTER TYPE ... BUCKET + to update the record, or delete it");

    final TransactionContext transaction = database.getTransaction();
    final Record recordInCache = transaction.getRecordFromCache(rid);
    if (recordInCache instanceof MutableDocument)
      return recordInCache;

    try {
      if (recordInCache != null) {
        // THE RECORD IS NOT IN TX, SO IT MUST HAVE BEEN LOADED WITHOUT A TX OR PASSED FROM ANOTHER TX
        if (!transaction.hasPageForRecord(rid.getPageId(database)))
          pinPageAndReloadIfStale();
      } else if (pinsPageOnModify() && transaction.isActive() && !transaction.hasPageForRecord(rid.getPageId(database)))
        // With no transaction open there is no page image to pin the record to: the write that follows opens its own
        // implicit transaction (auto-transaction mode) and verifies there that the record is still the one read (#6950),
        // so modifying outside a transaction is legitimate for a vertex, as it already was for a document (issue #7096).
        pinPageAndReloadIfStale();
      else if (contentPageVersion != NOT_STORED)
        reloadIfPageMoved();

      // What a snapshot answers is never what a write builds on (#16124): read again, unless one of the above did
      if (contentPageVersion == NOT_STORED)
        reload();
    } catch (final IOException e) {
      throw new DatabaseOperationException("Error on reloading " + kind + " " + rid, e);
    }
    return null;
  }

  /**
   * Whether {@link #modify()} pins the record's page in the transaction. A vertex does (its edge lists make the page the
   * unit a concurrent change is detected on); a document and an edge keep detecting it on save, against the image they
   * read.
   */
  protected boolean pinsPageOnModify() {
    return false;
  }

  /**
   * Reloads the content if a scan read it straight from the page (issue #8312) and that page has changed since. Content
   * of unknown origin is left as it is: that is what the caller read, and what a later save is checked against.
   */
  protected void reloadIfPageMoved() throws IOException {
    final long readFromVersion = contentPageVersion;
    if (readFromVersion < 0)
      return;
    final BasePage page = database.getTransaction()
        .getPage(rid.getPageId(database), ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getPageSize());
    if (page.getVersion() != readFromVersion) {
      final Binary readImage = buffer;
      reload();
      onReloadedForModify(readImage);
    }
  }

  /**
   * Pins the record's page in the current transaction, so the commit checks it for concurrent changes, and reloads the
   * content unless it was read from that very page version: then the reload would read back the same bytes and only
   * notify the read listeners a second time for a record the caller read once (issue #8312). A page changed since the
   * content was read still reloads, or the modification would write back stale content over a concurrent commit.
   * <p>
   * The page is pinned BEFORE the reload to avoid a loop with triggers (encryption).
   * <p>
   * The reload must REPLACE the buffer, never refresh it in place: the openCypher SET clause detects a reload by the
   * buffer changing identity and re-evaluates its right-hand sides only then (issue #8538, pinned by a contract test in
   * CypherConcurrentWriteTest.Issue8538MergeOnMatchLostUpdate). Refreshing in place would silently bring the lost update back.
   */
  protected void pinPageAndReloadIfStale() throws IOException {
    final BasePage page = database.getTransaction()
        .getPageToModify(rid.getPageId(database), ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getPageSize(),
            false);
    final long readFromVersion = contentPageVersion;
    if (readFromVersion < 0 || buffer == null || page.getVersion() != readFromVersion) {
      final Binary readImage = buffer;
      reload();
      onReloadedForModify(readImage);
    }
  }

  /**
   * Whether this record's content was read from its bucket by the transaction that began with {@code transactionBeginSequence}
   * (issue #8984). A record that was only referenced (not yet loaded) proves nothing about the bucket, so it does not count.
   * <p>
   * Public for {@code GraphEngine}, which draws the same line for an edge found deleted at its delete (issue #10263). It
   * answers a question about one transaction only: it is not a staleness check of the record against the bucket.
   */
  public boolean wasLoadedInTransaction(final long transactionBeginSequence) {
    return buffer != null && readInTransaction >= 0 && readInTransaction == readTransactionId(transactionBeginSequence);
  }

  /**
   * Records the transaction this record was read in (issue #8610), so {@link #modify()} can tell a read made in the
   * current transaction, which a property write may be computed from, from a record held across transactions, which it
   * keeps refreshing silently. Set by the load paths that hold the transaction anyway; left unset (-1) elsewhere, where
   * the refresh stays silent.
   */
  public void setReadInTransaction(final long transactionBeginSequence) {
    this.readInTransaction = readTransactionId(transactionBeginSequence);
  }

  /**
   * The id a record keeps of the transaction it was read in: the 30 low bits of its begin sequence, never negative,
   * because a negative value means "unknown" (-1, which switches the check off) or a stale read ({@link #STALE_READ} - id,
   * which the 30 bits keep inside an int). A plain int cast turned half of all sequences negative once 2^31 transactions
   * had begun. The id repeats every 2^30 transactions, so a record held across exactly that many is taken for one read in
   * the current transaction: the worst that can do is a retryable conflict, never a lost update.
   *
   * @param transactionBeginSequence {@link TransactionContext#getBeginSequence()}, -1 outside a transaction
   */
  static int readTransactionId(final long transactionBeginSequence) {
    return transactionBeginSequence < 0 ? -1 : (int) (transactionBeginSequence & 0x3FFFFFFF);
  }

  /**
   * Whether this record's content was read by the current transaction, stale or not (issue #8610's marker), checked before
   * {@link #prepareForModify} reloads it. A record stamped but not loaded ({@code lookupByRID(rid, false)} in READ_COMMITTED)
   * read nothing from the bucket, so it does not count; the stale marker is only set after a read, so it does.
   */
  protected boolean readInCurrentTransaction() {
    // THE FIELD FIRST: modify() IS A HOT PATH OF A BULK UPDATE, AND A RECORD NOBODY STAMPED NEEDS NO TRANSACTION LOOKUP
    final int stamp = readInTransaction;
    if (stamp == -1)
      return false;
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    if (tx == null)
      return false;
    final int id = readTransactionId(tx.getBeginSequence());
    return id >= 0 && ((stamp == id && buffer != null) || stamp == STALE_READ - id);
  }

  /**
   * The lazy load {@code modify()} ends with, after {@link #prepareForModify} pinned the record's page and reloaded its
   * content. When the record is gone from its bucket although this transaction read it, a concurrent transaction deleted it
   * after that read and committed: the conflict a write after a concurrent delete is, answered as the retryable
   * {@link ConcurrentModificationException} the commit-time check gives a document in the same race, as a delete of such a
   * record already does (issue #8984). It answered {@link RecordNotFoundException}, which reaches an HTTP client as a 404 it
   * cannot tell from a wrong RID, and which a retry loop does not retry: a Cypher SET or a SQL UPDATE of a vertex whose MATCH
   * or WHERE read it moments before failed so. A record not read in this transaction keeps the not-found.
   * <p>
   * For the kind whose reload drops the content it read ({@code ImmutableVertex}, to force the reload): the reload of a
   * document or an edge that finds its record gone keeps the content it had, so their {@code modify()} never reaches a
   * not-found here, and the conflict is raised by the check at commit.
   *
   * @param readHere {@link #readInCurrentTransaction()}, taken before the reload
   */
  protected void loadForModify(final boolean readHere) {
    try {
      checkForLazyLoading();
    } catch (final RecordNotFoundException e) {
      if (!readHere || !rid.equals(e.getRID()))
        throw e;
      final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
      if (tx != null && tx.isDeletedInTransaction(rid.getBucketId(), rid.getPosition()))
        throw e;
      throw new ConcurrentModificationException(
          "Record " + rid + " was deleted by a concurrent transaction after it was read in this transaction. Please retry the operation",
          e);
    }
  }

  /**
   * #8610: called after {@code modify()} replaced the content with the latest committed one, with the content read
   * before ({@code null} for a record loaded lazily). When that read was made in the current transaction and the content
   * changed, the record {@code modify()} builds is marked, so a property write computed from the older read is refused at
   * save ({@code TransactionContext.addUpdatedRecord}) instead of overwriting the concurrent change. Marked whether or not
   * {@link GlobalConfiguration#TX_STALE_READ_CHECK} is on: that setting is about the refusal at save, while the openCypher writes
   * read the mark to evaluate the predicates that selected the record again (issue #15831).
   */
  protected void onReloadedForModify(final Binary readImage) {
    if (readImage == null || readInTransaction < 0)
      return;
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    if (readTransactionId(tx.getBeginSequence()) != readInTransaction)
      return;
    final Binary reloaded = buffer;
    if (reloaded == null)
      return;
    if (!hasSameContent(readImage, reloaded))
      readInTransaction = STALE_READ - readInTransaction;
  }

  /**
   * Marks {@code copy}, the copy of this record the transaction wrote, as based on a stale read when this instance was read in the
   * same transaction and holds other content than the one the copy was built from: a concurrent commit changed the record between
   * the two reads (issue #15831). The mark {@code modify()} leaves tells only about the instance the copy was made of. Nothing to
   * mark once the transaction assigned a property to the copy: the write that did it looked at the content it built on.
   */
  public void markCopyBuiltOnNewerRead(final MutableDocument copy) {
    if (copy.isBasedOnStaleRead() || copy.arePropertiesAssigned() || !readInCurrentTransaction())
      return;
    final Binary read = buffer;
    final Binary base = copy.getBuffer();
    if (read != null && base != null && read != base && !hasSameContent(read, base))
      copy.markBasedOnStaleRead();
  }

  /** Whether the two images hold the same content a write may be computed from, see {@link #contentChangeOffset()}. */
  private boolean hasSameContent(final Binary a, final Binary b) {
    final int offset = contentChangeOffset();
    final int length = a.size() - offset;
    return length == b.size() - offset && a.isSameRegionAs(offset, b, offset, length);
  }

  /**
   * Where the content a write may be computed from starts: past the record type byte. A vertex starts it past its
   * edge-list heads.
   */
  protected int contentChangeOffset() {
    return Binary.BYTE_SERIALIZED_SIZE;
  }

  /**
   * Marks {@code mutable}, the record {@code modify()} is handing back, as built on a read that went stale (issue #8610),
   * when the reload found the content changed since.
   */
  protected <T extends MutableDocument> T markIfReadWentStale(final T mutable) {
    if (readInTransaction <= STALE_READ) {
      if (readTransactionId(((DatabaseInternal) database).getTransaction().getBeginSequence()) == STALE_READ - readInTransaction)
        mutable.markBasedOnStaleRead();
      else
        // Marked in another transaction: this one holds the instance across transactions, and modify() reloaded it
        readInTransaction = -1;
    }
    return mutable;
  }

  @Override
  public MutableDocument modify() {
    if (prepareForModify("document") instanceof MutableDocument fromCache)
      return maskHidden(fromCache);

    checkForLazyLoading();
    final Binary content = requireBuffer("modify");
    content.rewind();
    return maskHidden(markIfReadWentStale(new MutableDocument(database, type, rid, copyOfContentForModify(content))));
  }

  @Override
  public JSONObject toJSON(final boolean includeMetadata) {
    checkForLazyLoading();
    final Map<String, Object> map = database.getSerializer()
        .deserializeProperties(database, requireBuffer("serialize to JSON"), new EmbeddedModifierObject(this), rid);
    removeHidden(map);
    final JSONObject result = new JsonSerializer(database).map2json(map, type, includeMetadata);
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      if (type != null)
        result.put(TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  /**
   * Lazy-loads before reading, like every other accessor on this class ({@link #get}, {@link #has},
   * {@link #getPropertyNames}, {@link #toJSON}). Without it a record that had not been materialised yet - which is
   * every record handed out by {@code iterateType()} / {@code scanBucket()} - answered an EMPTY map instead of its
   * properties, silently. That is what made {@code copyType()} copy the right NUMBER of records and none of their
   * content (issue #5723), and what left {@link DetachedDocument} empty when detaching a record straight off a scan.
   * <p>
   * The empty map remains the answer for a record that genuinely cannot be materialised: no database, no RID to load
   * from, or an after-read event that filtered the record away.
   */
  @Override
  public Map<String, Object> propertiesAsMap() {
    if (database == null || (buffer == null && rid == null))
      return Collections.emptyMap();
    checkForLazyLoading();
    // READ THE FIELD ONCE: A CONCURRENT reload() NULLING IT BETWEEN THE CHECK AND THE USE IS EXACTLY THE NPE THAT
    // requireBuffer() EXISTS TO REPLACE, AND HERE THE ANSWER IS THE DOCUMENTED EMPTY MAP RATHER THAN AN EXCEPTION
    final Binary content = buffer;
    if (content == null)
      return Collections.emptyMap();
    // BELT AND BRACES: checkForLazyLoading() already guarantees this position (see its Javadoc), but the failure mode
    // of getting it wrong here is a SILENTLY empty map - which is how #5723 made copyType() copy empty records
    content.position(propertiesStartingPosition);
    final Map<String, Object> map = database.getSerializer()
        .deserializeProperties(database, content, new EmbeddedModifierObject(this), rid);
    removeHidden(map);
    return map;
  }

  /**
   * Returns only the specified properties as a map, using selective deserialization.
   * This avoids deserializing all properties when only a few are needed (OLAP optimization).
   *
   * @param fieldNames the property names to deserialize
   *
   * @return map of property name to value for the requested fields only
   */
  public Map<String, Object> propertiesAsMap(final String... fieldNames) {
    if (database == null || (buffer == null && rid == null))
      return Collections.emptyMap();
    if (fieldNames == null || fieldNames.length == 0)
      return propertiesAsMap();
    checkForLazyLoading();
    final Binary content = buffer;
    if (content == null)
      return Collections.emptyMap();
    content.position(propertiesStartingPosition);
    final Map<String, Object> map = database.getSerializer()
        .deserializeProperties(database, content, new EmbeddedModifierObject(this), rid, fieldNames);
    removeHidden(map);
    return map;
  }

  @Override
  public Map<String, Object> toMap() {
    return toMap(true);
  }

  @Override
  public Map<String, Object> toMap(final boolean includeMetadata) {
    checkForLazyLoading();
    final Binary content = requireBuffer("convert to a map");
    // THE SERIALIZER ALWAYS ANSWERS A NEW LinkedHashMap OF ITS OWN (EVEN FOR A RECORD WITHOUT PROPERTIES): COPYING IT AGAIN COST A
    // SECOND MAP PER RECORD ON EVERY toMap() (issue #10098)
    final Map<String, Object> result = database.getSerializer()
        .deserializeProperties(database, content, new EmbeddedModifierObject(this), rid);
    removeHidden(result);
    if (includeMetadata) {
      result.put(CAT_PROPERTY, "d");
      if (type != null)
        result.put(TYPE_PROPERTY, type.getName());
      if (getIdentity() != null)
        result.put(RID_PROPERTY, getIdentity().toString());
    }
    return result;
  }

  /**
   * {@link #toMap(boolean) toMap(false)}, telling the caller whether it lost anything: the first part of the content that did not
   * decode is described in {@code damage[0]}, which stays null when the whole record decoded. A consumer that needs the names of the
   * record as well (a row serializer: a property that does not decode is still a column, with a null value) learns from it that
   * the values it was handed are every property the record holds, and skips the second pass over the header that listing the names
   * costs (issue #12979).
   * <p>
   * It reads the stored content directly, which a subclass may not answer its map and its names from (a remote record holds the map
   * the server sent, and no content), so {@code ResultInternal.propertiesOf} reads a record through this method only when its class
   * is one of the engine's own record classes or declares this method itself, matching its own {@code toMap(false)}.
   *
   * @return a NEW, mutable map the caller owns
   */
  public Map<String, Object> toMapReportingDamage(final String[] damage) {
    checkForLazyLoading();
    final Binary content = requireBuffer("convert to a map");
    final Map<String, Object> result = database.getSerializer()
        .deserializePropertiesReportingDamage(database, content, new EmbeddedModifierObject(this), rid, damage);
    removeHidden(result);
    return result;
  }

  @Override
  public String toString() {
    final StringBuilder output = new StringBuilder(256);
    if (rid != null)
      output.append(rid);
    output.append('[');
    final Binary content = buffer;
    if (content == null)
      output.append('?');
    else {
      final int currPosition = content.position();

      try {
        content.position(propertiesStartingPosition);
        final Map<String, Object> map = this.database.getSerializer()
            .deserializeProperties(database, content, new EmbeddedModifierObject(this), rid);
        removeHidden(map);

        content.position(currPosition);

        int i = 0;
        for (final Map.Entry<String, Object> entry : map.entrySet()) {
          if (i > 0)
            output.append(',');

          output.append(entry.getKey());
          output.append('=');

          final Object v = entry.getValue();
          if (v != null && v.getClass().isArray()) {
            output.append('[');
            output.append(Array.getLength(v));
            output.append(']');
          } else
            output.append(v);
          i++;
        }
      } catch (Exception e) {
        output.append("corrupted?");
      }
    }
    output.append(']');
    return output.toString();
  }

  /**
   * {@inheritDoc}
   * <p>
   * Already a snapshot - it is decoded out of the serialized buffer, so there is no live view to leak - but the
   * serializer hands back a plain {@link java.util.LinkedHashSet}, so the wrapper is what makes the second half of
   * {@link Document#getPropertyNames()}'s contract true here as well: a {@code remove()}/{@code clear()} on it fails
   * loudly instead of silently succeeding against a copy the caller may believe is the record. This is the most
   * common path of the three - a plain {@code select} result is an {@code ImmutableDocument} until {@code modify()}
   * or {@code detach()} is called (issue #6818).
   */
  @Override
  public Set<String> getPropertyNames() {
    checkForLazyLoading();
    final Set<String> names = database.getSerializer().getPropertyNames(database, requireBuffer("read the property names of"), rid);
    if (hiddenSet == 0)
      return Collections.unmodifiableSet(names);
    final Set<String> visible = new LinkedHashSet<>(names);
    visible.removeIf(name -> HiddenProperties.hides(hiddenSet, name));
    return Collections.unmodifiableSet(visible);
  }

  /**
   * Installs the {@link HiddenProperties} id of the mask of the properties the user this record was read for may not read (0 for
   * none), see {@code LocalDatabase.applyReadPolicy}. It hides them from every accessor, and {@link #modify()} leaves them out of the
   * mutable copy, so a hidden value can be read neither directly nor through a statement that copies one property into another.
   */
  void setHiddenSet(final char hiddenSet) {
    this.hiddenSet = hiddenSet;
  }

  /** Whether a mask hides some of the properties of this record. */
  public boolean hasHiddenProperties() {
    return hiddenSet != 0;
  }

  private void removeHidden(final Map<String, Object> map) {
    if (hiddenSet != 0)
      HiddenProperties.removeFrom(hiddenSet, map);
  }

  /**
   * Hides from the mutable copy {@code modify()} hands back the properties this record hides, so a statement that updates the record
   * can neither read a value the user cannot read nor copy it elsewhere. The copy keeps the values, which it is saved with.
   */
  protected <T extends MutableDocument> T maskHidden(final T mutable) {
    if (hiddenSet != 0)
      mutable.setHiddenSet(hiddenSet);
    return mutable;
  }

  /**
   * Marks this record as handed out from a graph reference without being read, see {@link DatabaseInternal#lookupThroughGraph}.
   *
   * @param walkMark {@link #commitMark} of the commits published when the walk that read the reference began
   */
  public void markReachedThroughGraph(final char walkMark) {
    reachedAtCommit = walkMark;
  }

  /** The mark {@link #markReachedThroughGraph} set, or 0 for a record not handed out from a graph reference. */
  public char getReachedAtCommit() {
    return reachedAtCommit;
  }

  /**
   * {@code publishedCommits} ({@link com.arcadedb.engine.TransactionManager#getPublishedCommits()}) folded into the 16 bits a
   * record keeps it in, never 0, which means "not marked". After a multiple of 65535 commits a mark reads as none, and a record
   * deleted in between answers that it is not found, as it did before issue #11713.
   */
  public static char commitMark(final long publishedCommits) {
    return (char) (Math.floorMod(publishedCommits, 65535L) + 1);
  }

  /**
   * What a read of a record reached through the graph answers when the record is gone (issue #11713), whether the read is the
   * lazy load of its content or a lookup that reads it at once (under REPEATABLE_READ). A record reached through the graph that is
   * gone was deleted either by a commit published after the walk that read the reference to it began, or before: the delete of a
   * vertex removes the edges to it in the same commit, so only a reference read before that commit can still name it, and one
   * read after it is dangling. The first is a conflict with a concurrent writer and answers the retryable
   * {@link ConcurrentModificationException}; the second, told by as many commits having started publishing now as had finished
   * when the walk began - none was in flight then and none has started since - answers the {@link RecordNotFoundException} it
   * always did, which is what the checks and the walks that skip a dangling entry expect. So does a delete of the open
   * transaction itself, and a record looked up by a caller that named its RID (walkMark 0).
   *
   * @return the exception to throw
   */
  public static RuntimeException missingGraphRecord(final DatabaseInternal database, final RID rid, final char walkMark,
      final RecordNotFoundException notFound) {
    if (walkMark == 0)
      return notFound;
    // A COMMIT NESTED IN THE OPEN TRANSACTION, ON THIS THREAD - A NAME THE DICTIONARY REGISTERED FOR A RECORD IT SAVED - IS NOT A
    // CONCURRENT ONE: IT CANNOT HAVE DELETED A RECORD BEHIND THE WALK'S BACK. COUNTED BY THE OUTERMOST TRANSACTION, THE ONE THE
    // WALK MARK WAS TAKEN FROM, SO THE TWO SHARE ONE BASELINE
    final TransactionContext outermost = database.outermostActiveTransaction();
    final long publishing = database.getTransactionManager().getPublishingCommits() - (outermost != null ?
        outermost.getNestedPublications() :
        0L);
    if (commitMark(publishing) == walkMark)
      return notFound;
    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null && tx.isDeletedInTransaction(rid.getBucketId(), rid.getPosition()))
      return notFound;
    return new ConcurrentModificationException(
        "Record " + rid + " was deleted by a concurrent transaction after it was reached through the graph: retry the operation",
        notFound);
  }

  /** Whether the record wants to know that its lazily read content came from the transaction's own image of its page (#12320). */
  protected boolean tracksReadsFromOwnImage() {
    return false;
  }

  /** Called when the content read lazily came from the transaction's own image of its page, see {@link #tracksReadsFromOwnImage()}. */
  protected void contentReadFromOwnImage() {
    // nothing to do for a document
  }

  /** The content of a record handed out without it, read now: see {@link #missingGraphRecord} for a record that is gone. */
  private Binary readContentOfLazyRecord() {
    try {
      final TransactionContext tx = tracksReadsFromOwnImage() ? ((DatabaseInternal) database).getTransactionIfExists() : null;
      final long ownImageReads = tx != null ? tx.getOwnImageReads() : 0L;
      final Binary content = database.getSchema().getBucketById(rid.getBucketId()).getRecord(rid);
      if (tx != null && tx.getOwnImageReads() != ownImageReads)
        contentReadFromOwnImage();
      return content;
    } catch (final RecordNotFoundException e) {
      throw missingGraphRecord((DatabaseInternal) database, rid, reachedAtCommit, e);
    }
  }

  /**
   * Materialises the record if it has not been loaded yet.
   * <p>
   * <b>Postcondition:</b> on return, either {@code buffer} is {@code null} - the record was filtered away by an
   * after-read event - or it is positioned at {@link #propertiesStartingPosition}, the first byte of the properties
   * section. Every accessor of this class relies on that: {@link #toJSON}, {@link #getPropertyNames}, {@link #toMap},
   * {@link #has} and {@link #get} all read straight from the current position without seeking first.
   * <p>
   * The path that made the postcondition conditional was the one where an after-read listener returns a
   * <i>different</i> record (the encryption hook). The replacement buffer comes from
   * {@code BinarySerializer.serializeDocument()}, which leaves it at position 1 when it could just copy the record's
   * own buffer, but at 0 when it had to re-serialise the properties of a dirty {@link MutableDocument} - the closing
   * {@code header.flip()}. In the second case the record-type byte was still ahead of the read cursor and the next
   * reader consumed it as the first byte of the header size (issue #5755). It stayed invisible because the only
   * in-tree listener of that shape decrypts <i>vertices</i>, and {@code ImmutableVertex.checkForLazyLoading()} re-reads
   * the fixed edge-pointer prefix from position 1 afterwards, repositioning as a side effect. Plain documents have no
   * such second pass.
   * <p>
   * That same branch also hands back {@code DatabaseContext.getTemporaryBuffer1()}, the per-thread scratch buffer the
   * serializer {@code clear()}s and reuses on every call, so the buffer has to be copied out before this record can
   * keep it - otherwise the next unrelated save on the same thread rewrites this record's content underneath it, and
   * the record starts answering with another record's values.
   * <p>
   * A listener that returns this same record can break it too: reading a property moves the position of the buffer, and
   * {@link #reload()} replaces the buffer (issue #15894).
   *
   * @return {@code true} if the record was materialised by this call, {@code false} if it was already loaded or was
   * filtered away by an after-read event
   */
  protected boolean checkForLazyLoading() {
    // READ THE FIELD ONCE PER STEP AND WORK ON THE LOCAL: A CONCURRENT reload() - A RECORD INSTANCE SHARED BETWEEN
    // THREADS, WHICH THE API DOES NOT ALLOW BUT APPLICATIONS STILL DO - CAN NULL IT BETWEEN ANY CHECK AND ITS USE
    Binary content = buffer;
    if (content == null) {
      if (rid == null)
        throw new DatabaseOperationException("Document cannot be loaded because RID is null");

      content = readContentOfLazyRecord();
      // PUBLISH BEFORE FIRING THE EVENTS: A LISTENER READS THIS RECORD'S PROPERTIES OFF THE FIELD
      buffer = content;
      content.position(propertiesStartingPosition);

      final Record loaded = database.invokeAfterReadEvents(this);
      if (loaded == null) {
        buffer = null;
        return false;
      } else if (loaded != this) {
        // CREATE A BUFFER FROM THE MODIFIED RECORD. THIS IS NEEDED FOR ENCRYPTION THAT UPDATE THE RECORD WITH A MUTABLE.
        // serializeForRead() INSTEAD OF serialize(): THIS IS A READ, SO AN EXTERNAL PROPERTY MUST BE RENDERED INLINE
        // INSTEAD OF BEING WRITTEN TO (OR DELETED FROM) THE PAIRED EXTERNAL BUCKET (ISSUE #5770).
        // getNotReusable() IS MANDATORY: FOR A DIRTY RECORD THE SERIALIZER RETURNS THE PER-THREAD SCRATCH BUFFER, WHICH
        // IT COPIES OUT, WHILE THE ALREADY-PRIVATE BUFFER OF THE OTHER BRANCH IS KEPT AS IS.
        // THE STORED IMAGE IS KEPT WITH IT (ISSUE #12579): A WRITE OR A DELETE OF THIS RECORD COMPARES THAT ONE WITH THE SLOT, NOT
        // THE CONTENT THE LISTENER RETURNED. A LISTENER THAT MODIFIES THE RECORD RELOADS IT ITSELF (NOTHING FIRES THEN), SO THE
        // IMAGE LOADED LAST IS THE ONE THE RETURNED RECORD WAS BUILT FROM
        final Binary stored = buffer != null ? buffer : content;
        content = ListenerRewrittenBinary.of(database.getSerializer().serializeForRead(database, loaded).getNotReusable(),
            stored.copyOfContent());
        buffer = content;
        // THE SERIALIZER HANDS THE BUFFER BACK AT 0 OR AT 1 DEPENDING ON THE BRANCH IT TOOK: NORMALISE IT SO THE
        // POSTCONDITION OF THIS METHOD HOLDS ON EVERY PATH
        content.position(propertiesStartingPosition);
      } else {
        // THE LISTENER MAY HAVE MOVED THE POSITION BY READING A PROPERTY, OR REPLACED THE BUFFER BY RELOADING (ISSUE #15894)
        content = buffer;
        if (content != null)
          content.position(propertiesStartingPosition);
      }

      return true;
    }

    content.position(propertiesStartingPosition);
    return false;
  }
}
