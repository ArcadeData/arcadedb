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
package com.arcadedb.remote;

import com.arcadedb.database.RID;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.BrokenChunkChainException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandScriptException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.exception.ConstraintDropFailedException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.LinkedRecordsNotSupportedException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DatabaseOperationInProgressException;
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.exception.EncryptionException;
import com.arcadedb.exception.EquivalentIndexException;
import com.arcadedb.exception.ExplicitLockViolationException;
import com.arcadedb.exception.ExternalBucketNotFoundException;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.GraphBatchInProgressException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.IndexDropFailedException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.InvalidDatabaseInstanceException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.exception.LeaderNotAvailableException;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.exception.PartialResultTimeoutException;
import com.arcadedb.exception.QueryAdmissionException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.ReadConsistencyNotConfirmedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.exception.TypeAlreadyExistsException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.exception.VertexNotFoundException;
import com.arcadedb.exception.WALVersionGapException;
import com.arcadedb.function.FunctionExecutionException;
import com.arcadedb.index.IndexBuildRefusedException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.InvalidIndexDefinitionException;
import com.arcadedb.index.NullIndexKeyException;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.query.opencypher.parser.FeatureNotImplementedException;
import com.arcadedb.schema.trigger.TriggerExecutionException;
import com.arcadedb.utility.LockException;

import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;

/**
 * Rebuilds, by the class name the server put on the wire, every exception that carries nothing but its message (issue #11045).
 * Both drivers ({@code RemoteHttpComponent} and the gRPC client) map by hand the exceptions that carry more - a RID, a leader
 * address, the parts of a duplicated key, a reason - and each kept its own partial list of the others, answering every name
 * missing from it with an untyped {@link RemoteException} (HTTP) or with the type the status code suggests (gRPC): a
 * {@code CommandSQLParsingException} or a {@code CommandExecutionException} that embedded code catches by its type then
 * escaped the same {@code catch} over the driver. This is that list, complete, in one place both drivers read after their own
 * structured mappings.
 * <p>
 * An explicit table of factories rather than a class looked up by the name the server sent, as the leader-forwarding path of
 * the Raft module chose for the same reason: nothing a response names is ever loaded or instantiated unless it is listed here,
 * and an exception whose {@code (String)} constructor takes something other than its message (a type name, say) is not
 * rebuilt with the wrong argument. {@code Issue11045RemoteExceptionTypeTest} scans the engine's exception package and fails
 * on a class that neither the drivers nor this table rebuild, so a new exception cannot drift out of it unnoticed; a name that
 * still reaches a driver unlisted (a class of a newer server, or of a plugin) is a {@link RemoteException}, which is an
 * {@link ArcadeDBException} too.
 * <p>
 * {@link IllegalArgumentException} is listed as well: the engine raises it for an unknown query language, and an embedded
 * caller catches it as such.
 * <p>
 * Adding an exception: a new class of {@code com.arcadedb.exception} whose {@code (String)} constructor takes its message gets
 * one line here, and the scanning test fails until it has it. A message-only exception that lives in another package of the
 * engine or of the network module ({@code FeatureNotImplementedException}, {@code TriggerExecutionException},
 * {@code QuorumNotReachedException}, ...) is outside the scan, so whoever adds one adds its line here by hand and to the pinned
 * list of {@code theNamesOutsideTheEnginePackageArePinned}, while the census of {@link #names()} (issue #11198) checks that
 * each entry, wherever its class lives, still comes back as itself over both drivers. An exception
 * that carries more than its message gets a structured mapping in the drivers instead, ahead of this table.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class RemoteExceptionRebuilder {
  private static final Map<String, Function<String, RuntimeException>> FACTORIES = Map.ofEntries(
      // A FAILING STATEMENT
      Map.entry(CommandExecutionException.class.getName(), CommandExecutionException::new),
      Map.entry(CommandScriptException.class.getName(), CommandScriptException::new),
      Map.entry(ArithmeticErrorException.class.getName(), ArithmeticErrorException::new),
      Map.entry(CommandParsingException.class.getName(), CommandParsingException::new),
      Map.entry(CommandSQLParsingException.class.getName(), CommandSQLParsingException::new),
      Map.entry(CommandSemanticException.class.getName(), CommandSemanticException::new),
      // ITS CONSTRUCTOR TAKES THE NAMES OF THE MISSING PARAMETERS, NOT A MESSAGE: REBUILT AS THE SEMANTIC ERROR IT IS
      Map.entry(CommandParameterMissingException.class.getName(), CommandSemanticException::new),
      Map.entry(FeatureNotImplementedException.class.getName(), FeatureNotImplementedException::new),
      Map.entry(QueryNotIdempotentException.class.getName(), QueryNotIdempotentException::new),
      Map.entry(FunctionExecutionException.class.getName(), FunctionExecutionException::new),
      Map.entry(TriggerExecutionException.class.getName(), TriggerExecutionException::new),
      Map.entry(InvalidPropertyTypeException.class.getName(), InvalidPropertyTypeException::new),
      Map.entry(TypeMismatchException.class.getName(), TypeMismatchException::new),
      // A STATEMENT REFUSED FOR WHAT THE DATABASE HOLDS NOW: A NON-EMPTY TYPE, AN INDEXED PROPERTY (ISSUE #11803)
      Map.entry(ObjectInUseException.class.getName(), ObjectInUseException::new),
      // A STATEMENT REFUSED FOR THE TRANSACTION THE CALLER HOLDS: CALL { ... } IN TRANSACTIONS (ISSUE #12161)
      Map.entry(ImplicitTransactionRequiredException.class.getName(), ImplicitTransactionRequiredException::new),
      // A WRITE TO A RESOURCE THE EXPLICIT LOCK OF THE TRANSACTION DID NOT NAME (ISSUE #14955): STILL A TransactionException
      Map.entry(ExplicitLockViolationException.class.getName(), ExplicitLockViolationException::new),
      Map.entry(InvalidArgumentException.class.getName(), InvalidArgumentException::new),
      // AN ENTITY THE STATEMENT DELETED ITSELF, AND AN EXTERNAL RESOURCE (A LOAD CSV URL) THAT CANNOT BE READ (ISSUE #11974)
      Map.entry(DeletedEntityException.class.getName(), DeletedEntityException::new),
      Map.entry(ExternalResourceException.class.getName(), ExternalResourceException::new),
      // THE NAME OF THE FUNCTION IS ONLY IN THE MESSAGE ON THE WIRE (ISSUE #11314)
      Map.entry(UnknownFunctionException.class.getName(), message -> new UnknownFunctionException(null, message)),
      // THE SAME FOR THE PROCEDURE OF A CALL (ISSUE #11384)
      Map.entry(UnknownProcedureException.class.getName(), message -> new UnknownProcedureException(null, message)),
      Map.entry(IllegalArgumentException.class.getName(), IllegalArgumentException::new),
      Map.entry(EquivalentIndexException.class.getName(), EquivalentIndexException::new),
      Map.entry(ValueOutOfRangeException.class.getName(), ValueOutOfRangeException::new),
      // A QUERY REFUSED FOR WHAT IT WOULD COST
      Map.entry(HeapLimitExceededException.class.getName(), HeapLimitExceededException::new),
      Map.entry(QueryAdmissionException.class.getName(), QueryAdmissionException::new),
      Map.entry(QueryHeapBudgetExceededException.class.getName(), QueryHeapBudgetExceededException::new),
      Map.entry(VectorGraphBuildRefusedException.class.getName(), VectorGraphBuildRefusedException::new),
      Map.entry(PartialResultTimeoutException.class.getName(), PartialResultTimeoutException::new),
      // A LINK TO ANOTHER DATABASE THAT CANNOT BE FOLLOWED, OR AN ANSWER WITH LINKED RIDS THE CLIENT DID NOT DECLARE (ISSUE #15819)
      Map.entry(DatabaseLinkException.class.getName(), DatabaseLinkException::new),
      Map.entry(LinkedCommitIncompleteException.class.getName(), LinkedCommitIncompleteException::new),
      Map.entry(LinkedRecordsNotSupportedException.class.getName(), LinkedRecordsNotSupportedException::new),
      // RETRYABLE: THE SERVER SENDS THESE WITH 503, AND REBUILT AS THEMSELVES THEY STAY NeedRetryExceptions
      Map.entry(LockTimeoutException.class.getName(), LockTimeoutException::new),
      Map.entry(WALVersionGapException.class.getName(), WALVersionGapException::new),
      // A CLUSTER WITH NO LEADER OR NO QUORUM REFUSED THE REQUEST BEFORE RUNNING IT (ISSUE #14300). THE HTTP SERVER SENDS THESE WITH
      // 503, WHICH THE HTTP DRIVER REBUILDS AS A NeedRetryException: THEY ARE NOT ONE ON THE SERVER ONLY SO THAT ITS OWN TRANSACTION
      // LOOP DOES NOT REPEAT THE WAIT
      Map.entry(LeaderNotAvailableException.class.getName(), LeaderNotAvailableException::new),
      Map.entry(ReadConsistencyNotConfirmedException.class.getName(), ReadConsistencyNotConfirmedException::new),
      // THE STATE OF THE DATABASE OR OF ITS FILES
      Map.entry(DatabaseIsReadOnlyException.class.getName(), DatabaseIsReadOnlyException::new),
      Map.entry(DatabaseIsClosedException.class.getName(), DatabaseIsClosedException::new),
      Map.entry(DatabaseIsReopeningException.class.getName(), DatabaseIsReopeningException::new),
      Map.entry(DatabaseOperationException.class.getName(), DatabaseOperationException::new),
      Map.entry(DatabaseOperationInProgressException.class.getName(), DatabaseOperationInProgressException::new),
      Map.entry(GraphBatchInProgressException.class.getName(), GraphBatchInProgressException::new),
      Map.entry(DatabaseMetadataException.class.getName(), DatabaseMetadataException::new),
      Map.entry(InvalidDatabaseInstanceException.class.getName(), InvalidDatabaseInstanceException::new),
      Map.entry(ConfigurationException.class.getName(), ConfigurationException::new),
      Map.entry(EncryptionException.class.getName(), EncryptionException::new),
      Map.entry(SerializationException.class.getName(), SerializationException::new),
      // A VALUE KEPT IN A BUCKET THE SERVER WAS STARTED WITHOUT (ISSUE #16270)
      Map.entry(ExternalBucketNotFoundException.class.getName(), ExternalBucketNotFoundException::new),
      Map.entry(BrokenChunkChainException.class.getName(), BrokenChunkChainException::new),
      Map.entry(PageSnapshotException.class.getName(), PageSnapshotException::new),
      Map.entry(IndexException.class.getName(), IndexException::new),
      // A READ THE SERVER COULD NOT FINISH ON AN INDEX A CONCURRENT DDL TOOK AWAY (ISSUE #11835): STILL AN IndexException
      Map.entry(StaleIndexException.class.getName(), StaleIndexException::new),
      // AN INDEX BUILD REFUSED FOR ITS DEFINITION OR FOR A KEY (ISSUES #14102, #14115): STILL AN IndexException, AND THE REFUSALS
      // UNDER IT STILL IllegalArgumentExceptions, AS THE NULL KEY OF A WRITE WAS BEFORE IT HAD A TYPE OF ITS OWN
      Map.entry(IndexBuildRefusedException.class.getName(), IndexBuildRefusedException::new),
      Map.entry(InvalidIndexDefinitionException.class.getName(), InvalidIndexDefinitionException::new),
      Map.entry(NullIndexKeyException.class.getName(), NullIndexKeyException::new),
      Map.entry(LockException.class.getName(), LockException::new),
      Map.entry(TransactionOutcomeUnknownException.class.getName(), TransactionOutcomeUnknownException::new),
      // THE ONES THE HTTP DRIVER ALSO MAPS BY HAND, AHEAD OF THIS TABLE AND WHATEVER THE STATUS, WITH THE ISSUE THAT ADDED EACH:
      // LISTED HERE FOR THE gRPC CLIENT, WHOSE OWN TABLE HAD NO ENTRY FOR SEVERAL OF THEM
      Map.entry(TransactionException.class.getName(), TransactionException::new),
      Map.entry(TransactionCommittedRemotelyException.class.getName(), TransactionCommittedRemotelyException::new),
      Map.entry(ConcurrentModificationException.class.getName(), ConcurrentModificationException::new),
      Map.entry(NeedRetryException.class.getName(), NeedRetryException::new),
      Map.entry(QuorumNotReachedException.class.getName(), QuorumNotReachedException::new),
      Map.entry(TimeoutException.class.getName(), TimeoutException::new),
      Map.entry(QueryTerminatedException.class.getName(), QueryTerminatedException::new),
      Map.entry(DatabaseNotFoundException.class.getName(), DatabaseNotFoundException::new),
      // THE HTTP DRIVER REBUILDS IT WITH THE REASON IN exceptionArgs (ISSUE #10872); WITHOUT ONE IT IS 'UNAVAILABLE'
      Map.entry(DatabaseNotAvailableException.class.getName(), DatabaseNotAvailableException::new),
      Map.entry(SchemaException.class.getName(), SchemaException::new),
      // A CYPHER DROP OF AN INDEX OR A CONSTRAINT THAT FAILED (ISSUE #13686): STILL A SchemaException
      Map.entry(IndexDropFailedException.class.getName(), IndexDropFailedException::new),
      Map.entry(ConstraintDropFailedException.class.getName(), ConstraintDropFailedException::new),
      Map.entry(ValidationException.class.getName(), ValidationException::new),
      Map.entry(RecordVetoedException.class.getName(), RecordVetoedException::new),
      Map.entry(SecurityException.class.getName(), SecurityException::new),
      Map.entry(NoSuchElementException.class.getName(), NoSuchElementException::new),
      // THE ROOT ITSELF: A FAILURE THE SERVER RAISED AS A PLAIN ArcadeDBException
      Map.entry(ArcadeDBException.class.getName(), ArcadeDBException::new));

  // THE ONES OF rebuildWithArguments: THEY CARRY MORE THAN A MESSAGE, AND WHAT THEY CARRY IS READ THE SAME WAY BY EVERY READER
  private static final String      RECORD_NOT_FOUND    = RecordNotFoundException.class.getName();
  private static final String      VERTEX_NOT_FOUND    = VertexNotFoundException.class.getName();
  private static final String      ALREADY_EXISTS      = AlreadyExistsException.class.getName();
  private static final String      TYPE_ALREADY_EXISTS = TypeAlreadyExistsException.class.getName();
  private static final Set<String> WITH_ARGUMENTS      = Set.of(RECORD_NOT_FOUND, VERTEX_NOT_FOUND, ALREADY_EXISTS,
      TYPE_ALREADY_EXISTS);

  private RemoteExceptionRebuilder() {
  }

  /**
   * The exception {@code className} names when it is one whose answer carries more than its message, or null for any other
   * name (issue #12931). A missing record ({@link RecordNotFoundException}, and the {@link VertexNotFoundException} of a
   * missing edge endpoint, which keeps its own type) is rebuilt with the RID its message names; a taken schema name
   * ({@link AlreadyExistsException}) with the kind of object that holds it, which travels in {@code exceptionArgs}. A
   * {@link TypeAlreadyExistsException} comes back as the {@link AlreadyExistsException} it extends, of kind
   * {@link AlreadyExistsException.Kind#TYPE} when the server says so: its constructor takes a type name, not a message.
   * <p>
   * One reading for the HTTP driver and for a follower rebuilding the answer of the leader it forwarded a write to: each had
   * its own copy, and the follower's knew neither the missing endpoint nor the type.
   */
  public static RuntimeException rebuildWithArguments(final String className, final String exceptionArgs, final String message) {
    if (className == null)
      return null;
    if (className.equals(RECORD_NOT_FOUND))
      return new RecordNotFoundException(message, ridNamedIn(message));
    if (className.equals(VERTEX_NOT_FOUND))
      return new VertexNotFoundException(message, ridNamedIn(message), null);
    if (className.equals(ALREADY_EXISTS) || className.equals(TYPE_ALREADY_EXISTS))
      return new AlreadyExistsException(AlreadyExistsException.Kind.fromName(exceptionArgs), message);
    return null;
  }

  /**
   * The class names {@link #rebuildWithArguments} rebuilds: with {@link #names()}, everything a reader of this class gets back
   * typed. The census tests enumerate both.
   */
  public static Set<String> namesWithArguments() {
    return WITH_ARGUMENTS;
  }

  /**
   * The RID a message such as "Record #12:7 not found" names: the first token that starts with '#', up to the next space or the
   * end of the message. Null when the message is null, names none, or the token is not a RID (issue #4551): the caller still
   * rebuilds the typed exception, without one. The server writes the RID in the message and nowhere else, so this is the one
   * place that reads it back.
   */
  static RID ridNamedIn(final String message) {
    if (message == null)
      return null;
    final int begin = message.indexOf('#');
    if (begin < 0)
      return null;
    int end = message.indexOf(' ', begin);
    if (end < 0)
      end = message.length();
    try {
      return new RID(message.substring(begin, end));
    } catch (final RuntimeException e) {
      return null;
    }
  }

  /**
   * The exception {@code className} names, carrying {@code message}, or null when it is not one listed here.
   */
  public static RuntimeException rebuild(final String className, final String message) {
    if (className == null)
      return null;
    final Function<String, RuntimeException> factory = FACTORIES.get(className);
    return factory != null ? factory.apply(message) : null;
  }

  /**
   * The class names this table rebuilds, which is the authority the drivers read. The census tests enumerate it rather than a
   * package, so an entry cannot leave the table unseen wherever its class lives (issue #11198).
   */
  public static Set<String> names() {
    return FACTORIES.keySet();
  }
}
