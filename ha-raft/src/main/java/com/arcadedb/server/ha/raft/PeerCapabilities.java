/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import java.util.Set;

/**
 * The vocabulary of wire-format capabilities one cluster node advertises to another, and the set THIS build
 * advertises (issue #7219).
 * <p>
 * A Raft log entry carries no version field - the type byte is the whole envelope (see the module's
 * {@code CLAUDE.md}) - so a leader cannot tell from the protocol whether a follower understands an optional
 * section it is about to write. Before this existed, the answer was an operator instruction: "upgrade every node
 * first, then turn {@code arcadedb.ha.schemaDelta} on". Get the order wrong and a pre-delta follower applied an
 * empty schema change and diverged with no signal.
 * <p>
 * A capability is a short, stable token. It names what a receiver can DECODE, never what it prefers or what it is
 * configured to do: the question the leader asks is "would this peer understand the bytes I am about to write",
 * and a peer that can read a section must advertise it whether or not it would ever produce one.
 * <p>
 * <b>Tokens are permanent.</b> A token that has shipped keeps its exact spelling for as long as any supported
 * version might advertise it; renaming one makes every older peer read as incapable, which is safe but silently
 * turns the feature off across a whole cluster.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class PeerCapabilities {

  /**
   * This node decodes the trailing schema-delta section of {@code SCHEMA_ENTRY} (issue #6989).
   * <p>
   * Decoding it has been unconditional since the section existed, so advertising this token is a statement about
   * the BUILD and not about {@code arcadedb.ha.schemaDelta}: a node with the setting off still decodes a delta
   * happily, and must say so, or a cluster could never turn the feature on one node at a time.
   */
  public static final String SCHEMA_DELTA = "schema-delta";

  /**
   * This node reads the compare-and-set precondition section of the three node-scoped security entries - the user
   * list, the group document and the API-token document (issue #7509).
   * <p>
   * Advertising it says this node REFUSES a security document whose precondition no longer matches what is in
   * force. That is what makes the section unsafe to write to a peer without it: such a peer skips the section and
   * installs the document unconditionally, so the losing entry would be refused on the upgraded nodes and applied
   * on the older one - a divergence of the security state, where an ungated pre-#7509 cluster at least lost the
   * same change everywhere. A leader that cannot see this token on every peer therefore writes no precondition and
   * keeps the pre-#7509 behaviour uniformly.
   */
  public static final String SECURITY_PRECONDITION = "security-precondition";

  /**
   * This node decodes {@code SECURITY_GROUPS_ENTRY}, the Raft log entry type (id 7) that replicates the whole
   * {@code server-groups.json} document (issue #7373).
   * <p>
   * Unlike {@link #SCHEMA_DELTA} this token does not guard an OPTIONAL section of an entry a peer can otherwise
   * read - it guards the entry's type byte itself. A peer that lacks it does not misread the entry, it cannot read
   * it at all, and {@code ArcadeStateMachine} halts rather than skip a committed entry (issue #4798). So the
   * consumer of this token refuses the operation instead of degrading it: there is no whole-document fallback to
   * degrade to. See {@link SecurityEntryCapabilityGate} and issue #7511.
   */
  public static final String SECURITY_GROUPS_ENTRY = "security-groups-entry";

  /**
   * This node decodes {@code SECURITY_API_TOKENS_ENTRY}, the Raft log entry type (id 8) that replicates the whole
   * {@code server-api-tokens.json} document (issue #7373). Same contract as {@link #SECURITY_GROUPS_ENTRY}.
   */
  public static final String SECURITY_API_TOKENS_ENTRY = "security-api-tokens-entry";

  /**
   * This node reads the {@code tx-prepared-at-index} extension section of {@code TX_ENTRY} and refuses a transaction
   * prepared before the last schema change it applied (issue #8686).
   * <p>
   * The section itself is framed, so a build with the extension framing (issue #7138) skips it; a build older than that
   * halts on any trailing bytes, which is why a writer emits it only when every peer advertises this token. The
   * token is also what says the LEADER understands the section: an entry stating an index that a leader without the
   * check accepts is harmless, but an originator has no other way to know its transaction will be checked, and the
   * retry that follows a refusal only exists on builds that know the refusal.
   */
  public static final String TX_PREPARED_AT_INDEX = "tx-prepared-at-index";

  /**
   * This node decodes the trailing file-rename section of {@code SCHEMA_ENTRY} and moves the renamed component files
   * before it loads the schema the entry publishes (issue #9762).
   * <p>
   * Like {@link #SECURITY_GROUPS_ENTRY}, its consumer REFUSES rather than degrades: a type rename shipped without its
   * file renames would publish a schema naming bucket files the peer does not have, and the peer would drop the type's
   * buckets on its next reload. So {@code ALTER TYPE ... NAME} is refused, before a single file moves, while any peer
   * has not advertised this token.
   * <p>
   * Deliberately with no operator override (issue #9891), unlike the security entries'
   * {@code arcadedb.ha.securityEntryCapabilityGate}. "Every unknown is a no" makes a DOWN peer refuse a type rename as
   * much as an OLD one, and that is accepted rather than worked around: that override exists because a token revocation
   * can be urgent in the middle of an incident, while a type rename is a refactoring that can wait for the peer to come
   * back; and what an override would buy is a peer that, if it turns out to be old after all, refuses the entry and
   * halts. The refusal says there is no override, so nobody reaches for the security setting instead. A cluster that must
   * rename with a peer permanently gone removes that peer from the Raft configuration first.
   */
  public static final String SCHEMA_FILE_RENAMES = "schema-file-renames";

  /**
   * This node decodes {@code DATABASE_CONFIGURATION_ENTRY}, the Raft log entry type (id 9) that replicates the
   * settings changed in the {@code configuration.json} of one database (issue #9763). Same contract as {@link #SECURITY_GROUPS_ENTRY}: it
   * guards the type byte itself, so a cluster with a peer that lacks it refuses the change instead of degrading it.
   */
  public static final String DATABASE_CONFIGURATION_ENTRY = "database-configuration-entry";

  /**
   * This node reads the {@code tx-fulltext-corpus-deltas} extension section of {@code TX_ENTRY} and applies what it carries to
   * the BM25 corpus counters of its own full-text indexes (issue #10018).
   * <p>
   * The section is framed, so a build with the extension framing (issue #7138) skips it; a build older than that halts on any
   * trailing bytes, which is why a writer emits it only when every peer advertises this token. Withholding it is harmless: the
   * counters of a node that did not receive the deltas are repaired by its own drift check.
   */
  public static final String TX_FULLTEXT_CORPUS_DELTAS = "tx-fulltext-corpus-deltas";

  /**
   * This node reads the fixed-width binary form of a {@code float[]} / {@code double[]} record value
   * ({@code BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED} / {@code TYPE_ARRAY_OF_DOUBLES_FIXED}, issue #10856).
   * <p>
   * Not a Raft entry and not a section: the form lives in the record bytes of the pages a transaction replicates, and a
   * build that predates it applies those pages and then fails every read of the record ("unknown type"). So no node writes
   * the form while any peer has not advertised this token, and the varint form every build reads is written instead.
   * Withholding is harmless: it costs the bytes the fixed form saves, nothing else, and both forms are always read.
   */
  public static final String FIXED_WIDTH_FLOAT_ARRAYS = "fixed-width-float-arrays";

  /**
   * This node reads the {@code restore-fence-term} extension section of a {@code DROP_DATABASE_ENTRY} and an
   * {@code INSTALL_DATABASE_ENTRY} (issue #10974): the Raft term in which the leader running a restore held the database for it.
   * As the leader it refuses such an entry from another node, or in another term, so a restore whose leader lost the leadership
   * cannot drop or install the database over the writes the next leader accepted (the Ratis client resends an entry to whichever
   * node leads now).
   * <p>
   * The section is framed, so a build with the extension framing (issue #7138) skips it; a build older than that halts on any
   * trailing bytes, which is why the leader writes it only when every peer advertises this token. Withholding it leaves the restore
   * fenced by the leadership check made before the swap only.
   */
  public static final String RESTORE_FENCE = "restore-fence";

  /**
   * This node reads the "TSB5" block record of a sealed TimeSeries file, and the format version 5 that says the file may hold one
   * (issue #12669).
   * <p>
   * Not a Raft section: the record lives in the bytes of the {@code .ts.sealed} file the leader ships whole after a compaction or a
   * maintenance pass, and a build that predates it refuses the file at its header, which leaves the type without its engine on that
   * node. So no node writes the record while any peer has not advertised this token; the "TSB4" record is written instead, in a file
   * of version 4. Withholding is harmless: the granularity a block was downsampled to is then known until the next restart only, as
   * before, and the next rewrite of the block records it.
   */
  public static final String TS_DOWNSAMPLED_GRANULARITY = "ts-downsampled-granularity";

  /**
   * This node enforces the {@code privileges} of the {@code types.<T>} entries of a group document and of the
   * {@code permissions.types.<T>} of an API-token document: the DENY, property-value and property-level rules of the fine-grained
   * access control.
   * <p>
   * Unlike the tokens above it does not guard bytes a peer cannot decode. A build that predates it decodes the document without
   * a complaint and enforces the {@code access} arrays it reads, ignoring {@code privileges}: a user on that node would read the
   * records and properties a rule hides on every other node, the same credentials resolving to different access depending on
   * which node answers. So the consumer REFUSES rather than degrades, and with no operator override (unlike
   * {@code arcadedb.ha.securityEntryCapabilityGate}, which exists for a peer that is merely unreachable): a document carrying a
   * privilege is not replicated while any peer has not advertised this token. A document without a privilege is replicated as
   * before. See {@link SecurityEntryCapabilityGate#requireEveryPeerCanEnforcePrivileges}.
   */
  public static final String FINE_GRAINED_PRIVILEGES = "fine-grained-privileges";

  /**
   * This node reads the RID of a record of a linked database (issue #15819), which carries the number of the link in the high bits of its
   * bucket id.
   * <p>
   * Not a Raft section: the RIDs live in the bytes of the edges and of the edge lists, in the pages a transaction replicates, and a build
   * that predates them applies the pages and then takes such a RID for one of a bucket that does not exist. So
   * {@code CREATE DATABASE LINK} is refused while any peer has not advertised this token: without a link no such RID is ever written.
   */
  public static final String DATABASE_LINKS = "database-links";

  /**
   * This node knows the {@code backupDatabase} database permission (issue #11334).
   * <p>
   * Not an entry and not a section: the name lives inside the group and the API-token documents. A build that predates it installs
   * the document, and then either ignores the name or, before issue #14077 was fixed, fails every request of the users it was
   * granted to. So a change that adds a grant of it is refused while any peer has not advertised this token, and so is the
   * seed of a joining peer when the documents in force grant it at all, see
   * {@link SecurityEntryCapabilityGate#requireEveryPeerKnowsThePermissions}. A change that adds none is not affected, whatever
   * the document already grants (issue #15977): a revocation, or the removal of access from a group, must not wait for a peer
   * because another group or token holds the permission.
   */
  public static final String SECURITY_BACKUP_PERMISSION = "security-backup-permission";

  /**
   * This node accepts a cluster token derived from the configured root password only while that password is the root
   * user's.
   * <p>
   * Not an entry and not a section: it is a rule every node has to apply together, because a node that applies it refuses
   * the requests of one that still sends such a token. So no node applies it before every peer has advertised this token;
   * until then the derived token is accepted as before. See {@link ClusterTokenProvider#isTokenInForce()}.
   */
  public static final String DERIVED_TOKEN_CHECK = "derived-token-check";

  /**
   * This node reads the {@code subMillisKeys} marker of an index entry of the schema, and keeps every digit of the DATETIME_MICROS and
   * DATETIME_NANOS keys of an index that carries it (issues #16039 and #16367).
   * <p>
   * Not a Raft section: with {@code arcadedb.dateTimeImplementation} set to a {@code Date} or a {@code Calendar}, a build that predates
   * the marker cuts every such key it writes or looks up to milliseconds, and any node can commit. So under those settings an index is
   * created with the cut keys while any peer has not advertised this token, or its pages would hold both forms. Withholding costs what
   * the cut keys always cost, until a {@code REBUILD INDEX} once every peer is upgraded.
   */
  public static final String SUB_MILLIS_KEYS = "sub-millis-keys";

  /**
   * Everything this build can decode. Immutable, and deliberately a whitelist written out by hand rather than
   * derived from anything: a capability is a promise about the wire format, and the only thing that can make it
   * true is a human having checked that the decoder is present.
   */
  public static final Set<String> LOCAL = Set.of(SCHEMA_DELTA, SECURITY_PRECONDITION, SECURITY_GROUPS_ENTRY,
      SECURITY_API_TOKENS_ENTRY, TX_PREPARED_AT_INDEX, SCHEMA_FILE_RENAMES, DATABASE_CONFIGURATION_ENTRY,
      TX_FULLTEXT_CORPUS_DELTAS, FIXED_WIDTH_FLOAT_ARRAYS, RESTORE_FENCE, TS_DOWNSAMPLED_GRANULARITY,
      SECURITY_BACKUP_PERMISSION, DATABASE_LINKS, DERIVED_TOKEN_CHECK, FINE_GRAINED_PRIVILEGES,
        SUB_MILLIS_KEYS);

  private PeerCapabilities() {
    // utility class
  }
}
