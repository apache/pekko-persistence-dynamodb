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

import java.io.IOException
import java.util.concurrent.CompletionException

import scala.concurrent.duration._
import scala.concurrent.{ ExecutionContext, Future }
import scala.jdk.CollectionConverters._
import scala.jdk.FutureConverters._
import scala.util.control.NonFatal

import software.amazon.awssdk.core.exception.{ ApiCallAttemptTimeoutException, SdkClientException }
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model._

import org.apache.pekko
import pekko.actor.{ ActorRef, Scheduler }
import pekko.annotation.InternalApi
import pekko.event.LoggingAdapter
import pekko.pattern.after
import pekko.persistence.dynamodb.{ DynamoDBConfig, Item }

case class LatencyReport(nanos: Long, retries: Int)
private class RetryStateHolder(var retries: Int = 10, var backoff: FiniteDuration = 1.millis)

/**
 * Auxiliary object to help determining whether we should retry on a certain throwable.
 *
 * The AWS SDK client does not retry by default (see `aws-client-config.max-error-retry`), so this also
 * covers the failures that the SDK would otherwise retry itself.
 */
@InternalApi
private[journal] object DynamoRetriableException {

  // the status codes and, besides throttling, the error codes that the AWS SDK retries by default
  private val RetriableStatusCodes = Set(500, 502, 503, 504)
  private val RetriableErrorCodes =
    Set("PriorRequestNotComplete", "RequestTimeout", "RequestTimeoutException", "InternalError")

  private def hasRetriableErrorCode(ex: DynamoDbException): Boolean =
    ex.awsErrorDetails != null && RetriableErrorCodes.contains(ex.awsErrorDetails.errorCode)

  def unapply(ex: Throwable): Option[Throwable] = {
    ex match {
      // 50x network glitches
      case _: InternalServerErrorException =>
        Some(ex)
      case dbe: DynamoDbException if RetriableStatusCodes.contains(dbe.statusCode()) =>
        // retry on more common server errors
        Some(ex)

      // 400 throughput issues
      case _: ProvisionedThroughputExceededException =>
        Some(ex)
      case _: RequestLimitExceededException =>
        // rate of on-demand requests exceeds the allowed account throughput
        // and the table cannot be scaled further
        Some(ex)
      case dbe: DynamoDbException if dbe.isThrottlingException =>
        // rate of AWS requests exceeds the allowed throughput
        Some(ex)

      // errors that are retriable whatever their status, which is often 400
      case dbe: DynamoDbException if dbe.isRetryableException || hasRetriableErrorCode(dbe) =>
        // the AWS SDK marks them as such
        Some(ex)
      case dbe: DynamoDbException if dbe.isClockSkewException =>
        // the AWS SDK corrects its clock offset when it sees this, so that the next attempt is signed correctly
        Some(ex)

      // client-side failures: a single attempt timed out, or the connection failed
      case _: ApiCallAttemptTimeoutException =>
        Some(ex)
      case sce: SdkClientException if sce.retryable() || sce.getCause.isInstanceOf[IOException] =>
        Some(ex)
      case _ =>
        None
    }
  }
}

trait DynamoDBHelper {

  implicit val ec: ExecutionContext
  val scheduler: Scheduler
  val dynamoDB: DynamoDbAsyncClient
  val log: LoggingAdapter
  val settings: DynamoDBConfig
  import settings._

  def shutdown(): Unit = dynamoDB.close()

  private var reporter: ActorRef = null
  def setReporter(ref: ActorRef): Unit = reporter = ref

  private def send[Out](name: => String, call: => Future[Out]): Future[Out] = {

    def sendSingle(): Future[Out] = {
      // the client can also fail while preparing the request, before it returns a future
      val started =
        try call
        catch { case NonFatal(ex) => Future.failed(ex) }

      started.recoverWith {
        case ex =>
          // the SDK completes its CompletableFuture exceptionally, and the conversion to a Scala
          // Future keeps the CompletionException that CompletableFuture wraps the cause in
          val cause = ex match {
            case ce: CompletionException if ce.getCause ne null => ce.getCause
            case _                                              => ex
          }
          cause match {
            case DynamoRetriableException(retriable) =>
              // not logged here: the retry handler logs at WARNING and retries, and logs
              // at ERROR once the retries are exhausted
              Future.failed(retriable)
            case _ =>
              val n = name
              log.error(cause, "failure while executing {}", n)
              Future.failed(new DynamoDBJournalFailure("failure while executing " + n, cause))
          }
      }
    }

    val state = new RetryStateHolder

    lazy val retry: PartialFunction[Throwable, Future[Out]] = {
      case DynamoRetriableException(ex) if state.retries > 0 =>
        val backoff = state.backoff
        state.retries -= 1
        state.backoff *= 2
        log.warning("failure while executing {} but will retry! Message: {}", name, ex.getMessage())
        after(backoff, scheduler)(sendSingle().recoverWith(retry))
      case other: DynamoDBJournalFailure => Future.failed(other)
      case other                         =>
        // only reached when the retries for a retriable failure are exhausted; anything else has
        // already been logged and wrapped by sendSingle
        val n = name
        log.error(other, "failure while executing {}, no retries left", n)
        Future.failed(new DynamoDBJournalFailure("failed retry " + n, other))
    }

    if (Tracing) log.debug("{}", name)
    val start = if (reporter ne null) System.nanoTime else 0L

    // backoff retries when sending too fast
    val f = sendSingle().recoverWith(retry)

    if (reporter ne null) f.onComplete(_ => reporter ! LatencyReport(System.nanoTime - start, 10 - state.retries))

    f
  }

  protected def formatKey(i: Item): String = {
    val key = i.get(Key) match {
      case null => "<none>"
      case x    => x.s
    }
    val sort = i.get(Sort) match {
      case null => "<none>"
      case x    => x.n
    }
    s"[$Key=$key,$Sort=$sort]"
  }

  def listTables(aws: ListTablesRequest): Future[ListTablesResponse] =
    send("ListTablesRequest", dynamoDB.listTables(aws).asScala)

  def describeTable(aws: DescribeTableRequest): Future[DescribeTableResponse] =
    send(s"DescribeTableRequest(${aws.tableName})", dynamoDB.describeTable(aws).asScala)

  def createTable(aws: CreateTableRequest): Future[CreateTableResponse] =
    send(s"CreateTableRequest(${aws.tableName})", dynamoDB.createTable(aws).asScala)

  def updateTable(aws: UpdateTableRequest): Future[UpdateTableResponse] =
    send(s"UpdateTableRequest(${aws.tableName})", dynamoDB.updateTable(aws).asScala)

  def deleteTable(aws: DeleteTableRequest): Future[DeleteTableResponse] =
    send(s"DeleteTableRequest(${aws.tableName})", dynamoDB.deleteTable(aws).asScala)

  def query(aws: QueryRequest): Future[QueryResponse] =
    send(s"QueryRequest(${aws.tableName},${aws.expressionAttributeValues})", dynamoDB.query(aws).asScala)

  def scan(aws: ScanRequest): Future[ScanResponse] =
    send(s"ScanRequest(${aws.tableName})", dynamoDB.scan(aws).asScala)

  def putItem(aws: PutItemRequest): Future[PutItemResponse] =
    send(s"PutItemRequest(${aws.tableName},${formatKey(aws.item)})", dynamoDB.putItem(aws).asScala)

  def getItem(aws: GetItemRequest): Future[GetItemResponse] =
    send(s"GetItemRequest(${aws.tableName})", dynamoDB.getItem(aws).asScala)

  def updateItem(aws: UpdateItemRequest): Future[UpdateItemResponse] =
    send(s"UpdateItemRequest(${aws.tableName})", dynamoDB.updateItem(aws).asScala)

  def deleteItem(aws: DeleteItemRequest): Future[DeleteItemResponse] =
    send(s"DeleteItemRequest(${aws.tableName},${formatKey(aws.key)})", dynamoDB.deleteItem(aws).asScala)

  def batchWriteItem(aws: BatchWriteItemRequest): Future[BatchWriteItemResponse] = {
    // by-name: only formatted when tracing is on or the request fails
    def name = {
      val entry = aws.requestItems.entrySet.iterator.next()
      val keys = entry.getValue.asScala.map { write =>
        if (write.deleteRequest != null) "del" + formatKey(write.deleteRequest.key)
        else "put" + formatKey(write.putRequest.item)
      }
      s"BatchWriteItemRequest(${entry.getKey}, ${keys.mkString("(", ",", ")")})"
    }
    send(name, dynamoDB.batchWriteItem(aws).asScala)
  }

  def batchGetItem(aws: BatchGetItemRequest): Future[BatchGetItemResponse] = {
    // by-name: only formatted when tracing is on or the request fails
    def name = {
      val entry = aws.requestItems.entrySet.iterator.next()
      val keys = entry.getValue.keys.asScala.map(formatKey)
      s"BatchGetItemRequest(${entry.getKey}, ${keys.mkString("(", ",", ")")})"
    }
    send(name, dynamoDB.batchGetItem(aws).asScala)
  }

}
