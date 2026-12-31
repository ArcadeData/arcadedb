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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.LongRangeList;
import com.arcadedb.utility.MultiIterator;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.Temporal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;

/**
 * Estimates the heap a value held by a query buffer takes, for the {@link QueryHeapBudget} (issue #8591).
 * <p>
 * An estimate rather than an exact size: the sizes are those of a 64-bit JVM with compressed references, a string is counted as
 * Latin-1, a record as its serialized buffer plus the objects that wrap it. Every element of a collection, map or array is counted
 * for its own size, at any depth, so a large value counts wherever it is. The walk is as long as the value has parts: a part the
 * value holds more than once is walked and counted once (see {@link Shared}), and the walk does not recurse with the nesting of the
 * value. The keys of a result row or a map are the property names every row shares, so only the entries that hold them are counted,
 * not the names themselves.
 * <p>
 * A record several rows hold is counted once per row, so the estimate errs on the high side for rows that repeat a
 * record (the start node of an expansion); rows of distinct records - the ones that fill a heap - are counted as
 * they are. A large collection, map or array is the exception where the operation that buffers the rows counts through a
 * {@link Shared}, as {@link OperationHeapLimit} does: the one object every row holds is counted once (issue #11812).
 * <p>
 * It reads a value through its ordinary accessors, so a row that is not a {@link ResultInternal} may load its record
 * to answer a property and a lazy collection may count or iterate its elements.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class HeapEstimator {
  /** A reference, plus the slack of the array growth it lives in. */
  public static final int REFERENCE_BYTES  = 8;
  /** An entry of a hash map or a hash set, with its share of the table. */
  public static final int HASH_ENTRY_BYTES = 48;
  /** The smallest object: a header and a field. */
  public static final int OBJECT_BYTES     = 16;

  /** A collection, map or array of more elements than this is remembered by a {@link Shared}. */
  static final         int SMALL_ELEMENTS       = 16;
  /**
   * From this depth a small container that holds more than one element is walked once by one walk, and counted for the size found then
   * wherever it is met again: the parts of a nested value may be shared at every level, and following each reference to them would take a
   * time exponential in the levels. It is counted at each position it takes, as the clauses that read a value read it there.
   */
  static final         int SHARED_DEPTH         = 3;
  /** From this depth every small container is walked from the list of the ones to walk, and counted once: the recursion goes no deeper. */
  static final         int MAX_WALK_DEPTH       = 128;
  // A small container counted for more than this at the positions it takes makes the estimate the largest one: a sum of more could wrap around
  private static final long MAX_NESTED          = 1L << 36;
  // A map that held more nested containers than this in one walk is not kept for the next one
  private static final int NESTED_KEPT          = 32;
  /** What an estimate is capped at (a petabyte): the sizes a value declares could add up to more than a long counts. */
  static final        long MAX_ESTIMATE         = 1L << 50;
  /** A primitive array is remembered by a {@link Shared} from this many bytes: the entry that remembers it must be small beside it. */
  static final         int SHARED_ARRAY_BYTES   = 1024;
  /** A string is remembered from this many characters. */
  static final         int SHARED_STRING_LENGTH = 16 * 1024;
  // A String object and the header of its byte array
  private static final int STRING_BYTES     = 40;
  /** A ResultInternal and the LinkedHashMap it keeps its properties in, with its table and its key set. */
  public static final  int RESULT_BYTES     = 56 + 136;
  // A ResultInternal that only wraps a record, with no map of its own
  private static final int ELEMENT_RESULT_BYTES = 56;
  // A record read from storage: the document or graph element, its RID, the Binary and the ByteBuffer that wrap its bytes
  private static final int RECORD_BYTES     = 176;
  private static final int LIST_BYTES       = 40;
  // A TraverseHops (HEADER, HEAD, ARRAY, FLAG) AND THE Hop IT ADDS (HEADER, PREVIOUS, IDENTITY, SIZE)
  static final         int TRAVERSE_HOPS_BYTES = 24 + 24;
  static final         int MAP_BYTES        = 64;
  private static final int ARRAY_BYTES      = 16;
  /** From this depth the tree of a JSON value is not followed: the stack that wrote it is what bounds it, and the walk must not need more. */
  private static final int MAX_JSON_DEPTH   = 256;
  /** The containers {@link #estimateEveryElement} walks into at once. */
  private static final int MAX_PENDING_CONTAINERS = 100_000;

  private HeapEstimator() {
  }

  /**
   * The large collections, maps, arrays and strings the elements of one buffer hold, so that the elements that share one are
   * charged for it once (issue #11812): a list collected once and carried by every row of an UNWIND was counted again for
   * each row, and an ORDER BY over a few hundred such rows was refused for asking more than the whole budget although it holds the list
   * once. Remembered are the containers above {@link #SMALL_ELEMENTS} elements, the primitive arrays from
   * {@link #SHARED_ARRAY_BYTES} and the strings from {@link #SHARED_STRING_LENGTH}: the small ones are cheap to count again, and the
   * large ones are what an overcount is made of.
   * <p>
   * Each container is remembered with the number of its holders, the elements and the other remembered containers that refer to it,
   * and with the bytes charged for it alone. A buffer that lets an element go ({@link #remove}) gives back a container with its last
   * holder, and forgets it then: what is walked again is the element and the containers that go with it. A container that changed while
   * an element held it can therefore give back a different amount than it was charged (the operation never gives back more than it
   * charged), so a buffer is not to change a container it holds. Containers that hold each other in a cycle always have a holder, and
   * are given back with everything else when the buffer goes.
   * <p>
   * The containers are held by strong references until the last element holding each is removed or the owner drops this object:
   * whoever owns one must let go of it when its buffer goes (an operation does, in {@link OperationHeapLimit#release()}).
   * <p>
   * Not thread-safe, as the operation that owns it is not.
   */
  public static final class Shared {
    // Null, or where the size of a large container is remembered beyond this object
    private final MeasuredSizes                 sizes;
    // Whether a small container held at many positions is counted once, or at each of them
    private final boolean                       once;
    // Created at the first large container: most operations never meet one
    private       IdentityHashMap<Object, Held> held;
    // The large containers met and not walked yet
    private       ArrayList<Held>               toWalk;
    // The small nested containers met by the walk of the element, or of the large container, being counted, and the ones to walk yet
    private       IdentityHashMap<Object, Long> nested;
    private       ArrayList<Object>             nestedToWalk;
    private       boolean                       releasing;
    private       boolean                       tooLarge;
    // The bytes of the containers whose size was known, or that are given back, in the current call
    private       long                          knownBytes;
    // The elements of the containers walked
    private       long                          walked;

    public Shared() {
      this(null, false);
    }

    /**
     * @param sizes remembers the size of the large containers across the values that are measured one by one, so that one held by many
     *              of them is walked once, or null. Only to {@link #add} to: nothing is removed from a registry made with it. A known size
     *              includes the parts of the container, which are counted again when another value holds them too
     * @param once  whether a small container a value holds at many positions is counted once, for a value an expression builds: it is not
     *              buffered yet
     */
    Shared(final MeasuredSizes sizes, final boolean once) {
      this.sizes = sizes;
      this.once = once;
    }

    /**
     * The estimated heap {@code value} takes, counting a large container an element held already as the reference to it,
     * and remembering the large containers met for the first time.
     */
    public long add(final Object value) {
      if (sizes != null && !sizes.isEmpty() && (value instanceof Collection<?> || value instanceof Map<?, ?>)) {
        final int elements = sizeOf(value);
        final long known = sizes.get(value, elements);
        if (known >= 0L) {
          if (elements < MeasuredSizes.MIN_ELEMENTS)
            // A small value that took a long walk, spared this time: what holds it takes as long, and is worth remembering too
            walked += MeasuredSizes.MIN_ELEMENTS;
          return remembers(value) ? REFERENCE_BYTES : known;
        }
      }
      return total(estimate(value, 0, this));
    }

    /**
     * The estimated heap {@code value} stops taking when the buffer lets it go: what {@link #add(Object)} charged for it,
     * the containers it was the last element to hold included, which are forgotten.
     */
    public long remove(final Object value) {
      releasing = true;
      try {
        return total(estimate(value, 0, this));
      } finally {
        releasing = false;
      }
    }

    /** The number of large containers remembered now, those some element still holds. */
    int containers() {
      return held == null ? 0 : held.size();
    }

    /** The number of elements the containers walked so far hold, or would have been walked if their size was not known. */
    long walkedElements() {
      return walked;
    }

    /** Remembers {@code container}, whose size is known, and answers whether it was remembered already. */
    private boolean remembers(final Object container) {
      if (held == null)
        held = new IdentityHashMap<>();
      return held.put(container, Held.MEASURED) != null;
    }

    /** What {@code own} refers to added to it: the nested containers left to walk, then the large ones met for the first time. */
    private long total(final long own) {
      long bytes = withNested(own);
      if (toWalk != null)
        // Walking a container may add others to the list
        while (!toWalk.isEmpty()) {
          final Held next = toWalk.removeLast();
          final long contents = withNested(contents(next.container, 0, this)) - REFERENCE_BYTES;
          if (!releasing) {
            next.bytes = contents;
            bytes += contents;
          }
        }
      bytes += knownBytes;
      knownBytes = 0L;
      if (tooLarge) {
        tooLarge = false;
        return MAX_ESTIMATE;
      }
      return Math.min(bytes, MAX_ESTIMATE);
    }

    private long withNested(final long own) {
      if (nested == null || nested.isEmpty())
        return own;
      long bytes = own;
      while (nestedToWalk != null && !nestedToWalk.isEmpty())
        bytes += contents(nestedToWalk.removeLast(), 0, this);
      // The next walk counts what it meets on its own: the bytes of a container do not depend on what was walked before it
      if (nested.size() > NESTED_KEPT)
        // Clearing a map takes the time of its table, which never shrinks
        nested = null;
      else
        nested.clear();
      return bytes;
    }

    /** A small container met deep in the value: walked once in the current walk, whatever the number of references to it. */
    private long referNested(final Object container, final int depth) {
      if (nested == null)
        nested = new IdentityHashMap<>();
      // Known before it is walked, for a container that holds itself
      final Long known = nested.putIfAbsent(container, 0L);
      if (known != null)
        return known;

      if (depth >= MAX_WALK_DEPTH) {
        if (nestedToWalk == null)
          nestedToWalk = new ArrayList<>();
        nestedToWalk.add(container);
        return 0L;
      }

      long bytes = contents(container, depth, this);
      if (!once) {
        if (bytes > MAX_NESTED) {
          tooLarge = true;
          bytes = MAX_NESTED;
        }
        nested.put(container, bytes);
      }
      return bytes;
    }

    /** One more reference to {@code container}, or one less: its content is counted with the first, and given back with the last. */
    private long refer(final Object container, final int size) {
      if (releasing)
        dereference(container);
      else {
        if (held == null)
          held = new IdentityHashMap<>();
        final Held known = held.get(container);
        if (known != null) {
          if (known.container != null)
            ++known.holders;
        } else if (sizes != null && size >= MeasuredSizes.MIN_ELEMENTS) {
          held.put(container, Held.MEASURED);
          knownBytes += sizes.measure(container, size) - REFERENCE_BYTES;
        } else {
          final Held first = new Held(container);
          held.put(container, first);
          walkLater(first);
        }
      }
      return REFERENCE_BYTES;
    }

    private void dereference(final Object container) {
      final Held known = held == null ? null : held.get(container);
      if (known == null)
        // Not met when it was added, or forgotten since: it was charged in full
        knownBytes += new Shared().add(container) - REFERENCE_BYTES;
      else if (--known.holders == 0) {
        held.remove(container);
        knownBytes += known.bytes;
        // The containers it holds lose it as a holder
        walkLater(known);
      }
    }

    private void walkLater(final Held container) {
      if (toWalk == null)
        toWalk = new ArrayList<>();
      toWalk.add(container);
    }
  }

  /** A large container a buffer holds, with the bytes charged to it alone and the number of holders. */
  private static final class Held {
    /** Stands for every container whose size came from a {@link MeasuredSizes}, whose holders are not counted. */
    private static final Held MEASURED = new Held(null);

    private final Object container;
    private       int    holders = 1;
    private       long   bytes;

    private Held(final Object container) {
      this.container = container;
    }
  }

  /** The estimated heap {@code value} takes, what it references included, each large part it holds more than once counted once. */
  public static long estimate(final Object value) {
    return isSmallScalar(value) ? estimate(value, 0, null) : new Shared().add(value);
  }

  /** Whether {@code value} holds no other value, so that estimating it needs no registry. */
  static boolean isSmallScalar(final Object value) {
    return value == null || value instanceof Number || value instanceof Boolean || value instanceof String string
        && string.length() < SHARED_STRING_LENGTH;
  }

  /**
   * The estimated heap {@code value} takes with every element it holds counted, for a value that is kept rather than buffered by a
   * running query: a global variable, which stays in the heap for as long as its database is open. {@link #estimate(Object)}
   * extrapolates a collection from its first elements and counts what is nested deep flat, which is right for the rows of a buffer
   * and not for a value whose size is what is being bounded.
   * <p>
   * The walk keeps its own stack and stops as soon as the count passes {@code stopAt}: a value that holds one collection in many
   * places is counted once per place, and the work is bounded by the limit the caller measures for.
   *
   * @return the estimated bytes, or some count above {@code stopAt} when the walk stopped there
   */
  public static long estimateEveryElement(final Object value, final long stopAt) {
    if (value == null || value instanceof String || value instanceof Boolean || value instanceof Integer || value instanceof Long)
      // WHAT A VARIABLE USUALLY IS: NOTHING TO VISIT, NO STACK TO ALLOCATE
      return estimate(value);

    final ArrayDeque<Iterator<?>> pending = new ArrayDeque<>();
    long bytes = estimateHolder(value, pending);
    while (!pending.isEmpty()) {
      if (bytes > stopAt || pending.size() > MAX_PENDING_CONTAINERS)
        // TOO LARGE, OR NESTED PAST ANYTHING A VALUE IS: A CONTAINER THAT HOLDS ITSELF
        return Math.max(bytes, stopAt + 1);
      final Iterator<?> elements = pending.peek();
      if (elements.hasNext())
        bytes += estimateHolder(elements.next(), pending);
      else
        pending.pop();
    }
    return bytes;
  }

  /** What {@code value} takes by itself: the elements it holds are left in {@code pending} for the caller to count. */
  private static long estimateHolder(final Object value, final ArrayDeque<Iterator<?>> pending) {
    if (value instanceof Map<?, ?> map) {
      final int size = map.size();
      if (size > 0) {
        pending.push(map.values().iterator());
        pending.push(map.keySet().iterator());
      }
      return MAP_BYTES + (long) HASH_ENTRY_BYTES * size;
    }
    if (value instanceof Collection<?> collection) {
      final int size = collection.size();
      if (size > 0)
        pending.push(collection.iterator());
      return LIST_BYTES + (long) (collection instanceof Set ? HASH_ENTRY_BYTES : REFERENCE_BYTES) * size;
    }
    if (value instanceof Object[] array) {
      if (array.length > 0)
        pending.push(Arrays.asList(array).iterator());
      return ARRAY_BYTES + (long) REFERENCE_BYTES * array.length;
    }
    if (value instanceof JSONArray array) {
      final int size = array.length();
      if (size > 0)
        pending.push(array.iterator());
      return LIST_BYTES + (long) REFERENCE_BYTES * size;
    }
    if (value instanceof MultiIterator<?> union) {
      // LAZY, BUT IT KEEPS ITS SOURCES FOR AS LONG AS IT IS KEPT
      pending.push(union.getSources().iterator());
      return LIST_BYTES + (long) REFERENCE_BYTES * union.getSources().size();
    }
    if (value instanceof ResultInternal result) {
      long bytes = result.content != null ? RESULT_BYTES : ELEMENT_RESULT_BYTES;
      if (result.content != null)
        // RESULT_BYTES COUNTS THE MAP ITSELF ALREADY
        bytes += estimateHolder(result.content, pending) - MAP_BYTES;
      if (result.temporaryContent != null)
        bytes += estimateHolder(result.temporaryContent, pending);
      if (result.metadata != null)
        bytes += estimateHolder(result.metadata, pending);
      if (result.element != null)
        bytes += estimateHolder(result.element, pending);
      if (result.value != null)
        // Another result, in a chain as long as whoever made it liked: left to the walk, which bounds it
        pending.push(Collections.singletonList(result.value).iterator());
      return bytes;
    }
    if (value instanceof Result result && !result.isElement()) {
      final Set<String> names = result.getPropertyNames();
      if (!names.isEmpty())
        pending.push(names.stream().<Object>map(result::getProperty).iterator());
      return RESULT_BYTES + (long) HASH_ENTRY_BYTES * names.size();
    }
    if (value instanceof TraversalPath path) {
      pending.push(path.getVertices().iterator());
      pending.push(path.getEdges().iterator());
      return OBJECT_BYTES;
    }
    if (value instanceof MutableDocument document)
      // ITS PROPERTIES ARE OBJECTS OF THEIR OWN, BESIDE THE BUFFER IT MAY HAVE
      return estimate(value) + estimateHolder(document.propertiesAsMap(), pending);
    if (value instanceof BigInteger integer)
      return 64L + integer.bitLength() / 8;
    if (value instanceof BigDecimal decimal)
      return 64L + decimal.unscaledValue().bitLength() / 8;
    // NO ELEMENT TO VISIT
    return estimate(value);
  }

  /**
   * The estimated heap the tree of {@code json} takes: a node for each member of an object and each slot of an array, the text of
   * each string and the object that wraps each number. Every value is counted, none is sampled: the tree is already built, so
   * walking it costs a fraction of what building it did, and what a response holds is only known by its content. The keys of the
   * members are the property names every row shares, so they are not counted.
   */
  public static long estimateJson(final JSONObject json) {
    return estimateJson(json.getInternal(), 0);
  }

  /** The estimated heap the tree of {@code json} takes, see {@link #estimateJson(JSONObject)}. */
  public static long estimateJson(final JSONArray json) {
    return estimateJson(json.getInternal(), 0);
  }

  private static long estimateJson(final JsonElement element, final int depth) {
    if (element instanceof JsonPrimitive primitive) {
      if (primitive.isString())
        return OBJECT_BYTES + STRING_BYTES + primitive.getAsString().length();
      // A BOOLEAN IS ONE OF THE TWO SHARED VALUES, A NUMBER IS ONE OBJECT MORE
      return primitive.isBoolean() ? OBJECT_BYTES : OBJECT_BYTES + 24L;
    }
    if (element instanceof JsonObject object) {
      long bytes = MAP_BYTES;
      if (depth >= MAX_JSON_DEPTH)
        // A TREE NESTED THIS DEEP IS NOT FOLLOWED: IT IS CHARGED FOR THE MEMBERS IT HOLDS AT THIS LEVEL
        return bytes + (long) HASH_ENTRY_BYTES * object.size();
      for (final Map.Entry<String, JsonElement> member : object.entrySet())
        bytes += HASH_ENTRY_BYTES + estimateJson(member.getValue(), depth + 1);
      return bytes;
    }
    if (element instanceof JsonArray array) {
      final int size = array.size();
      long bytes = LIST_BYTES + (long) REFERENCE_BYTES * size;
      if (depth >= MAX_JSON_DEPTH)
        return bytes;
      for (int i = 0; i < size; i++)
        bytes += estimateJson(array.get(i), depth + 1);
      return bytes;
    }
    // JsonNull, THE ONE SHARED INSTANCE
    return 0L;
  }

  private static long estimate(final Object value, final int depth, final Shared shared) {
    if (value == null || value instanceof Boolean)
      // NULL, OR ONE OF THE TWO SHARED BOOLEANS
      return 0L;
    if (value instanceof String string) {
      final int length = string.length();
      return length < SHARED_STRING_LENGTH ? STRING_BYTES + length : shared.refer(string, 0);
    }
    if (value instanceof Long || value instanceof Double)
      return 24L;
    if (value instanceof Integer || value instanceof Float || value instanceof Short || value instanceof Byte
        || value instanceof Character)
      return OBJECT_BYTES;

    if (value instanceof ResultInternal result)
      return nested(result, 2, depth, shared);
    if (value instanceof Document document)
      return estimateDocument(document, depth, shared);
    if (value instanceof RID)
      return 24L;
    if (value instanceof Result result)
      return nested(result, 2, depth, shared);
    if (value instanceof JSONObject json)
      return shared.refer(json, json.length());
    if (value instanceof JSONArray json)
      return shared.refer(json, json.length());
    if (value instanceof TraverseHops hops)
      return traverseHopsBytes(hops);
    if (value instanceof RidSet rids)
      return rids.getAllocatedBytes();
    if (value instanceof Collection<?> collection)
      return container(collection, collection.size(), depth, shared);
    if (value instanceof Map<?, ?> map)
      return container(map, map.size(), depth, shared);
    if (value instanceof TraversalPath path)
      // Its two lists, with the content its nodes and relationships loaded. Not remembered by the registry, whatever their size: the
      // path hands out a new view of them at each call
      return OBJECT_BYTES + contents(path.getVertices(), depth, shared) + contents(path.getEdges(), depth, shared);
    if (value instanceof Object[] array)
      return container(array, array.length, depth, shared);
    if (value instanceof byte[] || value instanceof float[] || value instanceof int[] || value instanceof long[]
        || value instanceof double[]) {
      final long bytes = primitiveArrayBytes(value);
      return bytes < SHARED_ARRAY_BYTES ? bytes : shared.refer(value, 0);
    }
    if (value instanceof CharSequence chars)
      return STRING_BYTES + 2L * chars.length();
    if (value instanceof BigDecimal decimal)
      return 64L + decimal.unscaledValue().bitLength() / 8;
    if (value instanceof BigInteger integer)
      return 64L + integer.bitLength() / 8;
    if (value instanceof Temporal || value instanceof Date)
      // A LocalDateTime holds a LocalDate and a LocalTime, a zoned one a zone on top: the common temporals average here
      return 48L;
    return 32L;
  }

  /** A container: counted where it is met when it is small, once for all its holders otherwise. */
  private static long container(final Object container, final int size, final int depth, final Shared shared) {
    return size > SMALL_ELEMENTS ? shared.refer(container, size) : nested(container, size, depth, shared);
  }

  /** A value that holds others, counted where it is met down to the depth where sharing one at every level would add up. */
  private static long nested(final Object value, final int size, final int depth, final Shared shared) {
    return depth >= MAX_WALK_DEPTH || depth >= SHARED_DEPTH && size > 1 ?
        shared.referNested(value, depth) :
        contents(value, depth, shared);
  }

  private static int sizeOf(final Object container) {
    return container instanceof Collection<?> collection ? collection.size() : ((Map<?, ?>) container).size();
  }

  private static long contents(final Object container, final int depth, final Shared shared) {
    if (container instanceof ResultInternal result)
      return estimateResult(result, depth, shared);
    if (container instanceof Document document)
      return estimateProperties(document, depth, shared);
    if (container instanceof Result result)
      return estimateOtherResult(result, depth, shared);
    if (container instanceof JSONObject json)
      return estimateJson(json);
    if (container instanceof JSONArray json)
      return estimateJson(json);
    if (container instanceof Collection<?> collection)
      return estimateCollection(collection, depth, shared);
    if (container instanceof Map<?, ?> map)
      return MAP_BYTES + estimateEntries(map, depth, shared);
    if (container instanceof Object[] array)
      return estimateArray(array, depth, shared);
    if (container instanceof String string)
      return STRING_BYTES + string.length();
    return primitiveArrayBytes(container);
  }

  private static long primitiveArrayBytes(final Object array) {
    if (array instanceof byte[] bytes)
      return ARRAY_BYTES + (long) bytes.length;
    if (array instanceof float[] floats)
      return ARRAY_BYTES + 4L * floats.length;
    if (array instanceof int[] ints)
      return ARRAY_BYTES + 4L * ints.length;
    if (array instanceof long[] longs)
      return ARRAY_BYTES + 8L * longs.length;
    return ARRAY_BYTES + 8L * ((double[]) array).length;
  }

  /**
   * The estimated heap an entry of a TRAVERSE frontier takes (issue #10115): the row, its record, and the {@code $path} and
   * {@code $stack} lists of its metadata, which are counted by their slots only. The identities those lists hold are the
   * records' own, shared by the record they identify and by every other entry whose path runs through them: counting them in
   * full would charge a path of n hops n times over, once per entry it is the prefix of. A {@link TraverseHops} list shares every
   * hop but its last with the row it was reached from (#14292), so it is charged that list and that hop, plus the array it keeps
   * once a caller read it by position.
   */
  static long estimateTraverseEntry(final ResultInternal entry) {
    final Shared shared = new Shared();
    long bytes = shared.total(estimateResultWithoutMetadata(entry, 0, shared));
    if (entry.metadata == null || entry.metadata.isEmpty())
      return bytes;
    bytes += MAP_BYTES + (long) HASH_ENTRY_BYTES * entry.metadata.size();
    for (final Map.Entry<String, Object> metadata : entry.metadata.entrySet()) {
      final String key = metadata.getKey();
      if (metadata.getValue() instanceof TraverseHops hops && ("$path".equals(key) || "$stack".equals(key))) {
        // THE HOPS BEFORE THE LAST ONE ARE THE PARENT ROW'S, SHARED: THE ROW ADDS ITS LIST AND ONE HOP (#14292)
        bytes += traverseHopsBytes(hops);
      } else if (metadata.getValue() instanceof List<?> identities && ("$path".equals(key) || "$stack".equals(key)))
        bytes += LIST_BYTES + (long) REFERENCE_BYTES * identities.size();
      else
        bytes += shared.add(metadata.getValue());
    }
    return bytes;
  }

  /** The list and the hop a row adds, plus the array the list keeps once a caller read it by position. */
  private static long traverseHopsBytes(final TraverseHops hops) {
    final int cached = hops.cachedSlots();
    return cached == 0 ? TRAVERSE_HOPS_BYTES : TRAVERSE_HOPS_BYTES + ARRAY_BYTES + (long) REFERENCE_BYTES * cached;
  }

  private static long estimateResult(final ResultInternal result, final int depth, final Shared shared) {
    long bytes = estimateResultWithoutMetadata(result, depth, shared);
    if (result.metadata != null && !result.metadata.isEmpty())
      bytes += MAP_BYTES + estimateEntries(result.metadata, depth, shared);
    return bytes;
  }

  private static long estimateResultWithoutMetadata(final ResultInternal result, final int depth, final Shared shared) {
    long bytes = result.content != null ? RESULT_BYTES : ELEMENT_RESULT_BYTES;
    if (result.content != null && !result.content.isEmpty())
      bytes += estimateEntries(result.content, depth, shared);
    // A CYPHER ROW OF ONE ENTITY KEEPS IT BOTH AS ITS ELEMENT AND AS A PROPERTY: IT IS HELD ONCE
    if (result.element != null && (result.content == null || !result.content.containsValue(result.element)))
      bytes += estimateDocument(result.element, depth, shared);
    if (result.temporaryContent != null && !result.temporaryContent.isEmpty())
      bytes += MAP_BYTES + estimateEntries(result.temporaryContent, depth, shared);
    if (result.value != null)
      bytes += estimate(result.value, depth + 1, shared);
    return bytes;
  }

  private static long estimateOtherResult(final Result result, final int depth, final Shared shared) {
    if (result.isElement())
      return OBJECT_BYTES + result.getElement().map(document -> estimateDocument(document, depth, shared)).orElse(0L);
    long bytes = OBJECT_BYTES;
    for (final String name : result.getPropertyNames())
      bytes += REFERENCE_BYTES + estimate(result.getProperty(name), depth + 1, shared);
    return bytes;
  }

  private static long estimateDocument(final Document document, final int depth, final Shared shared) {
    if (document instanceof MutableDocument mutable && mutable.getBuffer() == null)
      // A DOCUMENT BUILT IN MEMORY, NOT SERIALIZED YET: ITS PROPERTIES ARE WHAT IT HOLDS
      return nested(mutable, 2, depth, shared);
    if (document instanceof BaseRecord record) {
      final Binary buffer = record.getBuffer();
      return RECORD_BYTES + (buffer != null ? buffer.size() : 0);
    }
    return RECORD_BYTES;
  }

  private static long estimateProperties(final Document document, final int depth, final Shared shared) {
    return RECORD_BYTES + MAP_BYTES + estimateEntries(document.propertiesAsMap(), depth, shared);
  }

  private static long estimateCollection(final Collection<?> collection, final int depth, final Shared shared) {
    final int size = collection.size();
    if (collection instanceof LongRangeList)
      // COMPUTED ON DEMAND, SO THERE IS NOTHING TO WALK: COUNTED AS THE LIST A STEP THAT COPIES IT HOLDS
      return LIST_BYTES + (REFERENCE_BYTES + 24L) * size;
    shared.walked += size;
    // A SET HOLDS EVERY ELEMENT IN A HASH ENTRY, A LIST IN AN ARRAY SLOT
    long bytes = LIST_BYTES + (collection instanceof Set ? (long) HASH_ENTRY_BYTES : REFERENCE_BYTES) * size;
    if (collection instanceof List<?> list && collection instanceof RandomAccess)
      for (int i = 0; i < size; i++) {
        final Object element = list.get(i);
        // A long list is usually one of numbers
        bytes += element instanceof Long || element instanceof Double ? 24L : estimate(element, depth + 1, shared);
      }
    else
      for (final Object element : collection)
        bytes += estimate(element, depth + 1, shared);
    return bytes;
  }

  private static long estimateArray(final Object[] array, final int depth, final Shared shared) {
    shared.walked += array.length;
    long bytes = ARRAY_BYTES + (long) REFERENCE_BYTES * array.length;
    for (final Object element : array)
      bytes += estimate(element, depth + 1, shared);
    return bytes;
  }

  /** The entries of a map and the values they hold; the keys are counted only when they are not strings. */
  private static long estimateEntries(final Map<?, ?> map, final int depth, final Shared shared) {
    final int size = map.size();
    if (size == 0)
      return 0L;
    shared.walked += size;
    long bytes = (long) HASH_ENTRY_BYTES * size;
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final Object key = entry.getKey();
      if (!(key instanceof String))
        bytes += estimate(key, depth + 1, shared);
      bytes += estimate(entry.getValue(), depth + 1, shared);
    }
    return bytes;
  }
}
