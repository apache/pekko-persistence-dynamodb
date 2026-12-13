/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file is part of the Apache Pekko project, which was derived from Akka.
 */

/**
 * Copyright (C) 2016 Typesafe Inc. <http://www.typesafe.com>
 */

package org.apache.pekko.persistence.dynamodb.journal

import java.util.Collections

import scala.concurrent.duration._
import scala.concurrent.{ ExecutionContext, Future }
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal
import scala.util.{ Failure, Success, Try }

import software.amazon.awssdk.services.dynamodb.model._

import org.apache.pekko
import pekko.Done
import pekko.actor.ExtendedActorSystem
import pekko.annotation.InternalApi
import pekko.pattern.after
import pekko.persistence.dynamodb._
import pekko.persistence.{ AtomicWrite, PersistentRepr, SerializedEvent }
import pekko.serialization.{ AsyncSerializer, Serialization, Serializers }

/**
 * INTERNAL API
 */
@InternalApi
private[dynamodb] object DynamoDBJournalRequests {

  /**
   * The event attribute for the bytes of a [[pekko.persistence.SerializedEvent]] that was persisted
   * as such. The array belongs to the caller, so it is copied when `defensiveCopy` is set.
   */
  def serializedEventData(serializedEvent: SerializedEvent, defensiveCopy: Boolean): AttributeValue =
    if (defensiveCopy) B(serializedEvent.bytes) else unsafeB(serializedEvent.bytes)
}

trait DynamoDBJournalRequests extends DynamoDBRequests {
  this: DynamoDBJournal =>
  import journalSettings._

  /**
   * Write all messages in a sequence of AtomicWrites. Care must be taken to
   * not have concurrent writes happening that touch the highest sequence number.
   * The current implementation is the simplest with this guarantee in that it
   * will run each AtomicWrite in sequence without even batching those that could
   * be batched. The most common case is that there is just one message in total
   * anyway.
   */
  def writeMessages(writes: Seq[AtomicWrite]): Future[List[Try[Unit]]] =
    // optimize the common case
    if (writes.size == 1) {
      writeMessages(writes.head)
        .map(bubbleUpFailures(_) :: Nil)(ExecutionContext.parasitic)
    } else {
      def rec(todo: List[AtomicWrite], acc: List[Try[Unit]]): Future[List[Try[Unit]]] =
        todo match {
          case write :: remainder =>
            writeMessages(write)
              .flatMap(result => rec(remainder, bubbleUpFailures(result) :: acc))
          case Nil => Future.successful(acc.reverse)
        }
      rec(writes.toList, Nil)
    }

  /**
   * Write all PersistentRepr in the AtomicWrite provided
   *
   * If there are any errors serializing (preparing the batch writes), then we must return
   * a Future.success(Failure) as the result.
   *
   * @param atomicWrite Contains a list of persistentRepr that need to be persisted atomically
   * @return a successfully completed Future that contains either a Success or Failure
   */
  def writeMessages(atomicWrite: AtomicWrite): Future[Try[Unit]] =
    // optimize the common case
    if (atomicWrite.size == 1) {
      toMsgItem(atomicWrite.payload.head)
        .flatMap { event =>
          try {
            if (event.get(Sort).n == "0") {
              val hs = toHSItem(atomicWrite.persistenceId, atomicWrite.lowestSequenceNr)
              liftUnit(dynamo.batchWriteItem(batchWriteReq(putReq(event) :: putReq(hs) :: Nil)))
            } else {
              liftUnit(dynamo.putItem(putItem(event)))
            }
          } catch {
            case NonFatal(ex) =>
              log.error(ex, "Failure during message write preparation: {}", ex.getMessage)
              Future.successful(Failure(new DynamoDBJournalRejection("write rejected due to " + ex.getMessage, ex)))
          }
        }
        .recover {
          case NonFatal(ex) =>
            log.error(ex, "Failure during message write preparation: {}", ex.getMessage)
            Failure(new DynamoDBJournalRejection("write rejected due to " + ex.getMessage, ex))
        }

    } else {
      Future
        .sequence(atomicWrite.payload.map(repr => toMsgItem(repr)))
        .flatMap { items =>
          // we created our writes successfully, send them off to DynamoDB
          val low = atomicWrite.lowestSequenceNr
          val high = atomicWrite.highestSequenceNr
          val id = atomicWrite.persistenceId
          val size = N(high - low)

          val writes = items.iterator.zipWithIndex.map {
            case (item, index) =>
              item.put(AtomIndex, N(index))
              item.put(AtomEnd, size)
              putReq(item)
          } ++ (if ((low - 1) / PartitionSize != high / PartitionSize) Some(putReq(toHSItem(id, high))) else None)

          val futures = writes.grouped(MaxBatchWrite).map { batch =>
            dynamo.batchWriteItem(batchWriteReq(batch)).flatMap(r => sendUnprocessedItems(r))
          }

          // Squash all of the futures into a single result
          trySequence(futures).map(seq => Try(seq.foreach(_.get)))
        }
        .recover {
          case NonFatal(e) =>
            log.error(e, "Failure during message batch write preparation: {}", e.getMessage)
            val rej = new DynamoDBJournalRejection(s"AtomicWrite rejected as a whole due to ${e.getMessage}", e)
            Failure(rej)
        }
    }

  def deleteMessages(persistenceId: String, start: Long, end: Long): Future[Done] =
    doBatch(batch => s"execute batch delete $batch", (start to end).map(deleteReq(persistenceId, _)))

  def setHS(persistenceId: String, to: Long): Future[PutItemResponse] = {
    val put = putItem(toHSItem(persistenceId, to))
    dynamo.putItem(put)
  }

  def removeHS(persistenceId: String): Future[Done] =
    doBatch(
      _ => s"remove highest sequence number entry for $persistenceId",
      (0 until SequenceShards).map(deleteHSItem(persistenceId, _)))

  def setLS(persistenceId: String, to: Long): Future[PutItemResponse] = {
    val put = putItem(toLSItem(persistenceId, to))
    dynamo.putItem(put)
  }

  def removeLS(persistenceId: String): Future[Done] =
    doBatch(
      _ => s"remove lowest sequence number entry for $persistenceId",
      (0 until SequenceShards).map(deleteLSItem(persistenceId, _)))

  /*
   * Request and Item construction helpers.
   */

  /**
   * Converts a sequence of PersistentRepr to a single batch write request
   */
  private def toBatchWriteItemRequest(msgs: Seq[PersistentRepr]): Future[BatchWriteItemRequest] = {
    Future
      .traverse(msgs) { repr =>
        for {
          item <- toMsgItem(repr)
        } yield Seq(putReq(item), putReq(toHSItem(repr.persistenceId, repr.sequenceNr)))
      }
      .map { writesSeq =>
        val writes = writesSeq.flatten
        val reqItems = Collections.singletonMap(JournalTable, writes.asJava)
        batchWriteReq(reqItems)
      }
  }

  /**
   * Convert a PersistentRepr into a DynamoDB item, throwing a rejection exception
   * if the MaxItemSize constraint of the database would be violated.
   */
  private def toMsgItem(repr: PersistentRepr): Future[Item] = {
    try {
      repr.payload.asInstanceOf[AnyRef] match {
        case serializedEvent: SerializedEvent =>
          // a SerializedEvent is stored with the bytes, serializer id and manifest that it carries
          Future {
            val eventData = DynamoDBJournalRequests.serializedEventData(serializedEvent, SerializedEventDefensiveCopy)
            msgItem(
              repr,
              eventData,
              serializedEvent.bytes.length,
              serializedEvent.serializerId,
              serializedEvent.serializerManifest)
          }
        case reprPayload =>
          val serializer = serialization.serializerFor(reprPayload.getClass)
          val fut = serializer match {
            case aS: AsyncSerializer =>
              Serialization.withTransportInformation(context.system.asInstanceOf[ExtendedActorSystem]) { () =>
                aS.toBinaryAsync(reprPayload)
              }
            case _ =>
              Future {
                serialization.serialize(reprPayload).get
              }
          }

          fut.map { serialized =>
            msgItem(
              repr,
              unsafeB(serialized),
              serialized.length,
              serializer.identifier,
              Serializers.manifestFor(serializer, reprPayload))
          }
      }
    } catch {
      case NonFatal(e) => Future.failed(e)
    }
  }

  /**
   * Build the DynamoDB item of an event, throwing a rejection exception
   * if the MaxItemSize constraint of the database would be violated.
   */
  private def msgItem(
      repr: PersistentRepr,
      eventData: AttributeValue,
      eventLength: Int,
      serializerIdentifier: Int,
      manifest: String): Item = {
    val serializerId = N(serializerIdentifier)

    val fieldLength = repr.persistenceId.getBytes.length + repr.sequenceNr.toString.getBytes.length +
      repr.writerUuid.getBytes.length + repr.manifest.getBytes.length

    val manifestLength = if (manifest.isEmpty) 0 else manifest.getBytes.length

    val itemSize = keyLength(
      repr.persistenceId,
      repr.sequenceNr) + eventLength + serializerId.n.getBytes.length + manifestLength +
      fieldLength

    if (itemSize > MaxItemSize) {
      throw new DynamoDBJournalRejection(s"MaxItemSize exceeded: $itemSize > $MaxItemSize")
    }
    val item: Item = messageKey(repr.persistenceId, repr.sequenceNr)

    item.put(PersistentId, S(repr.persistenceId))
    item.put(SequenceNr, N(repr.sequenceNr))
    item.put(Event, eventData)
    item.put(WriterUuid, S(repr.writerUuid))
    item.put(SerializerId, serializerId)
    if (repr.manifest.nonEmpty) {
      item.put(Manifest, S(repr.manifest))
    }
    if (manifest.nonEmpty) {
      item.put(SerializerManifest, S(manifest))
    }
    item
  }

  /**
   * Store the highest sequence number for this persistenceId.
   *
   * Note that this number must be rounded down to the next PartitionSize increment,
   * see the implementation of readSequenceNr for details.
   */
  private def toHSItem(persistenceId: String, sequenceNr: Long): Item = {
    val seq = sequenceNr / PartitionSize
    val item: Item = highSeqKey(persistenceId, seq % SequenceShards)
    item.put(SequenceNr, N(seq * PartitionSize))
    item
  }

  /**
   * Deleting a highest sequence number entry is done directly by shard number.
   */
  private def deleteHSItem(persistenceId: String, shard: Int): WriteRequest =
    WriteRequest.builder().deleteRequest(
      DeleteRequest.builder().key(highSeqKey(persistenceId, shard)).build()).build()

  /**
   * Store the lowest sequence number for this persistenceId. This is only done
   * by DeleteMessagesTo, which the user has to use sensibly (i.e. non-concurrently)
   * and which then stores the real sequence number, not rounded to PartitionSize increments
   * because replay must start exactly here.
   */
  private def toLSItem(persistenceId: String, sequenceNr: Long): Item = {
    val seq = sequenceNr / PartitionSize
    val item: Item = lowSeqKey(persistenceId, seq % SequenceShards)
    item.put(SequenceNr, N(sequenceNr))
    item
  }

  /**
   * Deleting a lowest sequence number entry is done directly by shard number.
   */
  private def deleteLSItem(persistenceId: String, shard: Int): WriteRequest =
    WriteRequest.builder().deleteRequest(
      DeleteRequest.builder().key(lowSeqKey(persistenceId, shard)).build()).build()

  private def putReq(item: Item): WriteRequest =
    WriteRequest.builder().putRequest(PutRequest.builder().item(item).build()).build()

  private def deleteReq(persistenceId: String, sequenceNr: Long): WriteRequest =
    WriteRequest.builder().deleteRequest(
      DeleteRequest.builder().key(messageKey(persistenceId, sequenceNr)).build()).build()

  /*
   * Request execution helpers.
   */

  /**
   * Sends the unprocessed batch write items, and sets the back-off.
   * if no more retries remain (number of back-off retries exhausted), we throw a Runtime exception
   *
   * Note: the DynamoDB client supports automatic retries, however a batch will not fail if some of the items in the
   * batch fail; that is why we need our own back-off mechanism here.  If we exhaust OUR retry logic on top of
   * the retries from the client, then we are hosed and cannot continue; that is why we have a RuntimeException here
   */
  private def sendUnprocessedItems(
      result: BatchWriteItemResponse,
      retriesRemaining: Int = 10,
      backoff: FiniteDuration = 1.millis): Future[BatchWriteItemResponse] = {
    val unprocessed: Int = result.unprocessedItems.get(JournalTable) match {
      case null  => 0
      case items => items.size
    }
    if (unprocessed == 0) Future.successful(result)
    else if (retriesRemaining == 0) {
      throw new RuntimeException(
        s"unable to batch write ${result.unprocessedItems.get(JournalTable)} after 10 tries")
    } else {
      val rest = batchWriteReq(result.unprocessedItems)
      after(backoff, context.system.scheduler)(
        dynamo.batchWriteItem(rest).flatMap(r => sendUnprocessedItems(r, retriesRemaining - 1, backoff * 2)))
    }
  }

  private def bubbleUpFailures(t: Try[Unit]): Try[Unit] =
    t match {
      case s @ Success(_)                           => s
      case r @ Failure(_: DynamoDBJournalRejection) => r
      case Failure(other)                           => throw other
    }

}
