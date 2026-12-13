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

import scala.concurrent.duration._

import software.amazon.awssdk.services.dynamodb.model._

import org.apache.pekko
import pekko.actor.ActorSystem
import pekko.persistence.JournalProtocol._
import pekko.persistence._
import pekko.persistence.dynamodb._
import pekko.serialization.{ SerializationExtension, Serializers }
import pekko.testkit._

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import com.typesafe.config.{ Config, ConfigFactory }

object PersistSerializedEventSpec {
  val defensiveCopyConfig = ConfigFactory
    .parseString("my-dynamodb-journal.serialized-event-defensive-copy = on")
    .withFallback(PartialAsyncSerializationSpec.config)
}

class PersistSerializedEventSpec extends AbstractPersistSerializedEventSpec(PartialAsyncSerializationSpec.config)

class PersistSerializedEventDefensiveCopySpec
    extends AbstractPersistSerializedEventSpec(PersistSerializedEventSpec.defensiveCopyConfig)

abstract class AbstractPersistSerializedEventSpec(config: Config)
    extends TestKit(ActorSystem("PersistSerializedEventSpec", config))
    with ImplicitSender
    with AnyWordSpecLike
    with BeforeAndAfterAll
    with Matchers
    with ScalaFutures
    with DynamoDBUtils
    with JournalKeys
    with IntegSpec {

  implicit val patience: PatienceConfig = PatienceConfig(5.seconds)

  override def beforeAll(): Unit = {
    super.beforeAll()
    ensureJournalTableExists()
  }

  override def afterAll(): Unit = {
    dynamo.shutdown()
    system.terminate().futureValue
    super.afterAll()
  }

  override val persistenceId = "PersistSerializedEventSpec"
  private lazy val journal = Persistence(system).journalFor("")

  private case class Row(seqNr: Long, serializerId: Int, manifest: String)

  private def serializedEvent(event: AnyRef): SerializedEvent = {
    val serializer = SerializationExtension(system).findSerializerFor(event)
    new SerializedEvent(serializer.toBinary(event), serializer.identifier, Serializers.manifestFor(serializer, event))
  }

  private def readRow(seqNr: Long): Row = {
    val item = dynamo
      .getItem(
        GetItemRequest
          .builder()
          .tableName(journalSettings.JournalTable)
          .key(messageKey(persistenceId, seqNr))
          .consistentRead(true)
          .build())
      .futureValue
      .item
    Row(
      seqNr = item.get(SequenceNr).n.toLong,
      serializerId = item.get(SerializerId).n.toInt,
      // an empty manifest is not stored
      manifest = if (item.containsKey(SerializerManifest)) item.get(SerializerManifest).s else "")
  }

  "DynamoDB Journal (SerializedEvent)" must {

    "store a SerializedEvent with the given serialization information" in {
      // String serialization has no manifest
      val serializedEvent1 = serializedEvent("e1")
      serializedEvent1.serializerManifest shouldBe ""

      // TestSerializer is an async serializer with a manifest
      val serializedEvent2 = serializedEvent(TestAsyncMessage(2))
      serializedEvent2.serializerManifest should not be ""

      val writes = List(serializedEvent1, serializedEvent2).map(e => AtomicWrite(persistentRepr(e)))

      journal ! Purge(persistenceId, testActor)
      expectMsg(Purged(persistenceId))
      journal ! WriteMessages(writes, testActor, 1)
      expectMsg(WriteMessagesSuccessful)
      expectMsgType[WriteMessageSuccess].persistent.sequenceNr shouldBe 1L
      expectMsgType[WriteMessageSuccess].persistent.sequenceNr shouldBe 2L

      // replay returns the events and not the SerializedEvent wrappers
      journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, persistenceId, testActor)
      expectMsgType[ReplayedMessage].persistent.payload shouldBe "e1"
      expectMsgType[ReplayedMessage].persistent.payload shouldBe TestAsyncMessage(2)
      expectMsg(RecoverySuccess(2L))

      List(readRow(1L), readRow(2L)) shouldBe List(
        Row(1L, serializedEvent1.serializerId, serializedEvent1.serializerManifest),
        Row(2L, serializedEvent2.serializerId, serializedEvent2.serializerManifest))
    }

  }

}
