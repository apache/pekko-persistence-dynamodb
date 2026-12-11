/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.pekko.persistence.dynamodb.journal

import java.io.IOException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger
import java.util.{ Collections, Map => JMap }

import scala.concurrent.duration._
import scala.concurrent.{ Await, ExecutionContext, Future }
import scala.jdk.CollectionConverters._

import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.core.exception.{ ApiCallAttemptTimeoutException, SdkClientException }
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model._

import org.apache.pekko
import pekko.actor.{ ActorSystem, Scheduler }
import pekko.event.{ LoggingAdapter, NoLogging }
import pekko.persistence.dynamodb.{ DynamoDBConfig, Item, N, S }
import pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import com.typesafe.config.ConfigFactory

class DynamoDBRetrySpec extends TestKit(ActorSystem("DynamoDBRetrySpec")) with AnyWordSpecLike with Matchers
    with BeforeAndAfterAll {
  import DynamoDBRecovery.collectUnprocessedItems

  implicit val ec: ExecutionContext = system.dispatcher

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  private val Table = "journal"

  private def item(n: Int): Item = Map(Key -> S("p"), Sort -> N(n)).asJava

  private def keys(ns: Int*): KeysAndAttributes = KeysAndAttributes.builder().keys(ns.map(item): _*).build()

  private def response(items: Seq[Int], unprocessed: Seq[Int]): BatchGetItemResponse = {
    val b = BatchGetItemResponse.builder().responses(Collections.singletonMap(Table, items.map(item).asJava))
    if (unprocessed.nonEmpty) b.unprocessedKeys(Collections.singletonMap(Table, keys(unprocessed: _*)))
    b.build()
  }

  private def itemsOf(r: BatchGetItemResponse): Seq[Int] =
    r.responses.get(Table).asScala.map(_.get(Sort).n.toInt).toSeq

  "collectUnprocessedItems" should {

    "return a fully processed response as it is" in {
      val first = response(Seq(1, 2), Nil)
      val result = collectUnprocessedItems(Table, first, _ => fail("should not fetch"), system.scheduler)
      (Await.result(result, 3.seconds) should be).theSameInstanceAs(first)
    }

    "re-request the unprocessed keys with backoff and merge the items of every round" in {
      val requested = new java.util.concurrent.ConcurrentLinkedQueue[Seq[Int]]
      val rounds = Iterator(response(Seq(3), Seq(4)), response(Seq(4), Nil))
      def fetch(req: JMap[String, KeysAndAttributes]): Future[BatchGetItemResponse] = {
        requested.add(req.get(Table).keys.asScala.map(_.get(Sort).n.toInt).toSeq)
        Future.successful(rounds.next())
      }

      val start = System.nanoTime()
      val result = Await.result(
        collectUnprocessedItems(Table, response(Seq(1, 2), Seq(3, 4)), fetch, system.scheduler,
          initialBackoff = 100.millis),
        3.seconds)
      val elapsed = (System.nanoTime() - start).nanos

      itemsOf(result) shouldBe Seq(1, 2, 3, 4)
      result.unprocessedKeys.isEmpty shouldBe true
      requested.asScala.toSeq shouldBe Seq(Seq(3, 4), Seq(4))
      // 100ms before the first retry, 200ms before the second
      elapsed should be >= 300.millis
    }

    "fail once the retries are exhausted" in {
      val calls = new AtomicInteger
      val result = collectUnprocessedItems(
        Table,
        response(Nil, Seq(1)),
        _ => { calls.incrementAndGet(); Future.successful(response(Nil, Seq(1))) },
        system.scheduler,
        retries = 3)
      val e = the[DynamoDBJournalFailure] thrownBy Await.result(result, 3.seconds)
      e.getMessage should include("after 3 tries")
      calls.get shouldBe 3
    }
  }

  private def serviceError(status: Int, code: String): Throwable =
    DynamoDbException.builder().statusCode(status).message(code)
      .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).errorMessage(code).build()).build()

  /**
   * An offline client whose requests fail with each of `failures` in turn and then succeed.
   */
  private class FakeClient(failures: Throwable*) extends DynamoDbAsyncClient {
    val calls = new AtomicInteger
    override def serviceName: String = "dynamodb"
    override def close(): Unit = ()
    override def getItem(request: GetItemRequest): CompletableFuture[GetItemResponse] = {
      val call = calls.getAndIncrement()
      if (call < failures.size) CompletableFuture.failedFuture(failures(call))
      else CompletableFuture.completedFuture(GetItemResponse.builder().build())
    }
  }

  private class FakeHelper(override val dynamoDB: DynamoDbAsyncClient)(implicit override val ec: ExecutionContext)
      extends DynamoDBHelper {
    override val scheduler: Scheduler = system.scheduler
    override val log: LoggingAdapter = NoLogging
    override val settings: DynamoDBConfig =
      new DynamoDBJournalConfig(ConfigFactory.defaultReference().getConfig("dynamodb-journal"))
  }

  private def getItem(client: DynamoDbAsyncClient): GetItemResponse =
    Await.result(new FakeHelper(client).getItem(GetItemRequest.builder().tableName(Table).build()), 3.seconds)

  "DynamoDBHelper" should {

    "retry requests that fail with retriable service errors" in {
      val client = new FakeClient(
        serviceError(500, "InternalFailure"),
        serviceError(400, "ThrottlingException"),
        ReplicatedWriteConflictException.builder().statusCode(400).message("conflict").build())
      getItem(client)
      client.calls.get shouldBe 4
    }

    "not retry requests that fail with terminal service errors" in {
      for (failure <- Seq(
          serviceError(400, "ValidationException"),
          ConditionalCheckFailedException.builder().statusCode(400).message("no").build())) {
        val client = new FakeClient(failure)
        val e = the[DynamoDBJournalFailure] thrownBy getItem(client)
        e.getCause shouldBe failure
        client.calls.get shouldBe 1
      }
    }
  }

  "DynamoRetriableException" should {

    def retriable(ex: Throwable): Boolean = DynamoRetriableException.unapply(ex).isDefined

    "retry throttling and server errors" in {
      retriable(ProvisionedThroughputExceededException.builder().message("slow down").build()) shouldBe true
      retriable(InternalServerErrorException.builder().message("oops").build()) shouldBe true
      retriable(DynamoDbException.builder().statusCode(503).message("unavailable").build()) shouldBe true
    }

    "retry a generic service error by its status" in {
      for (status <- Seq(429, 500, 502, 503, 504))
        withClue(status)(retriable(serviceError(status, "Unknown")) shouldBe true)
      for (status <- Seq(400, 403, 404, 413, 501, 505))
        withClue(status)(retriable(serviceError(status, "Unknown")) shouldBe false)
    }

    "retry the 400 errors that the AWS SDK retries by default" in {
      retriable(ReplicatedWriteConflictException.builder().statusCode(400).message("conflict").build()) shouldBe true
      for (code <- Seq("ThrottlingException", "Throttling", "ProvisionedThroughputExceededException",
          "RequestLimitExceeded", "TransactionInProgressException", "RequestTimeout", "InternalError",
          "RequestTimeTooSkewed"))
        withClue(code)(retriable(serviceError(400, code)) shouldBe true)
    }

    "not retry terminal 400 errors" in {
      for (code <- Seq("ValidationException", "ConditionalCheckFailedException", "ResourceNotFoundException",
          "AccessDeniedException", "UnrecognizedClientException", "TransactionCanceledException"))
        withClue(code)(retriable(serviceError(400, code)) shouldBe false)
    }

    "retry the transient client failures the AWS SDK no longer retries itself" in {
      retriable(SdkClientException.create("connection reset", new IOException("reset"))) shouldBe true
      retriable(ApiCallAttemptTimeoutException.create(1000L)) shouldBe true
    }

    "not retry client errors" in {
      retriable(ConditionalCheckFailedException.builder().message("no").build()) shouldBe false
      retriable(DynamoDbException.builder().statusCode(400).message("bad request").build()) shouldBe false
      retriable(SdkClientException.create("bad config")) shouldBe false
      retriable(new IllegalStateException("no")) shouldBe false
    }
  }
}
