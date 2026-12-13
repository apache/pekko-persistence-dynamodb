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

import java.util.concurrent.{ ConcurrentLinkedQueue, Executors, ThreadFactory }

import scala.concurrent.duration._
import scala.concurrent.{ Future, Promise }
import scala.jdk.CollectionConverters._

import org.scalactic.TypeCheckedTripleEquals

import org.apache.pekko
import pekko.actor.{ ActorSystem, ExtendedActorSystem }
import pekko.persistence.JournalProtocol._
import pekko.persistence._
import pekko.persistence.dynamodb.IntegSpec
import pekko.serialization.{ AsyncSerializerWithStringManifest, JavaSerializer }
import pekko.testkit._

import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import com.typesafe.config.ConfigFactory

trait ManifestThreadRecorded

case class ManifestThreadMessage(sequence: Int) extends ManifestThreadRecorded

object ManifestThreadRecordingSerializer {
  val CompleterThreadName = "manifest-thread-recording-serializer-completer"

  /** the names of the threads that `manifest` was called on */
  val manifestThreads = new ConcurrentLinkedQueue[String]
}

/**
 * An async serializer that completes `toBinaryAsync` on a thread of its own and records the thread
 * that its manifest is looked up on.
 */
class ManifestThreadRecordingSerializer(system: ExtendedActorSystem) extends AsyncSerializerWithStringManifest(system) {
  import ManifestThreadRecordingSerializer._

  private val completer = Executors.newSingleThreadExecutor(new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val thread = new Thread(r, CompleterThreadName)
      thread.setDaemon(true)
      thread
    }
  })

  private val javaSerializer = new JavaSerializer(system)

  override def identifier: Int = 2256

  override def manifest(o: AnyRef): String = {
    manifestThreads.add(Thread.currentThread().getName)
    o.getClass.getName
  }

  override def fromBinaryAsync(bytes: Array[Byte], manifest: String): Future[AnyRef] =
    Future.successful(javaSerializer.fromBinary(bytes, classOf[ManifestThreadMessage]))

  override def toBinaryAsync(obj: AnyRef): Future[Array[Byte]] = {
    val promise = Promise[Array[Byte]]()
    completer.execute(() => promise.success(javaSerializer.toBinary(obj)))
    promise.future
  }
}

object SerializerManifestDispatcherSpec {
  val config = ConfigFactory
    .parseString("""
      |pekko.actor {
      |  allow-java-serialization = on
      |  serializers {
      |    manifest-thread = "org.apache.pekko.persistence.dynamodb.journal.ManifestThreadRecordingSerializer"
      |  }
      |  serialization-bindings {
      |    "org.apache.pekko.persistence.dynamodb.journal.ManifestThreadRecorded" = manifest-thread
      |  }
      |}
    """.stripMargin)
    .withFallback(ConfigFactory.load())
}

class SerializerManifestDispatcherSpec
    extends TestKit(ActorSystem("SerializerManifestDispatcherSpec", SerializerManifestDispatcherSpec.config))
    with ImplicitSender
    with AnyWordSpecLike
    with BeforeAndAfterAll
    with Matchers
    with ScalaFutures
    with TypeCheckedTripleEquals
    with DynamoDBUtils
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

  override val persistenceId = "SerializerManifestDispatcherSpec"
  lazy val journal = Persistence(system).journalFor("")

  "DynamoDB Journal (serializer manifest lookup)" must {

    "look up the manifest of an event on the replay dispatcher" in {
      val messages = 10
      val writes = (1 to messages).map(i => AtomicWrite(persistentRepr(ManifestThreadMessage(i))))

      journal ! Purge(persistenceId, testActor)
      expectMsg(Purged(persistenceId))
      ManifestThreadRecordingSerializer.manifestThreads.clear()

      journal ! WriteMessages(writes, testActor, 1)
      expectMsg(WriteMessagesSuccessful)
      (1 to messages).foreach { i =>
        expectMsgType[WriteMessageSuccess].persistent.sequenceNr.toInt should ===(i)
      }

      val manifestThreads = ManifestThreadRecordingSerializer.manifestThreads.asScala.toList
      manifestThreads should have size messages.toLong
      // neither the thread that completed toBinaryAsync nor the thread that started the write
      all(manifestThreads) should include(journalSettings.ReplayDispatcher)
    }
  }
}
