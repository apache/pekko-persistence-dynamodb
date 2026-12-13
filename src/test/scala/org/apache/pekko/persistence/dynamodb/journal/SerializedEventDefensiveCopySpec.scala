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

import org.apache.pekko
import pekko.persistence.SerializedEvent

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import com.typesafe.config.ConfigFactory

class SerializedEventDefensiveCopySpec extends AnyWordSpec with Matchers {

  private def journalConfig(overrides: String): DynamoDBJournalConfig =
    new DynamoDBJournalConfig(
      ConfigFactory
        .parseString(overrides)
        .withFallback(ConfigFactory.defaultReferenceUnresolved())
        .resolve()
        .getConfig("dynamodb-journal"))

  private def storedBytesAfterModifying(defensiveCopy: Boolean): List[Byte] = {
    val bytes = Array[Byte](1, 2, 3)
    val data = DynamoDBJournalRequests.serializedEventData(new SerializedEvent(bytes, 1, ""), defensiveCopy)
    bytes(0) = 42
    data.b.asByteArray.toList
  }

  "serialized-event-defensive-copy" must {

    "be off by default" in {
      journalConfig("").SerializedEventDefensiveCopy shouldBe false
    }

    "be configurable" in {
      journalConfig("dynamodb-journal.serialized-event-defensive-copy = on").SerializedEventDefensiveCopy shouldBe true
    }

    "not copy the bytes of a SerializedEvent when off" in {
      storedBytesAfterModifying(defensiveCopy = false) shouldBe List[Byte](42, 2, 3)
    }

    "copy the bytes of a SerializedEvent when on" in {
      storedBytesAfterModifying(defensiveCopy = true) shouldBe List[Byte](1, 2, 3)
    }

  }

}
