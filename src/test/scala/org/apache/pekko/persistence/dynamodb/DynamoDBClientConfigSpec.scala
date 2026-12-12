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

package org.apache.pekko.persistence.dynamodb

import java.lang.reflect.{ InvocationHandler, Method, Proxy => JProxy }
import java.net.URI
import java.time.{ Duration => JDuration }

import software.amazon.awssdk.core.client.config.{ ClientOverrideConfiguration, SdkAdvancedClientOption }
import software.amazon.awssdk.http.SdkHttpConfigurationOption
import software.amazon.awssdk.http.nio.netty.{ NettyNioAsyncHttpClient, ProxyConfiguration }
import software.amazon.awssdk.regions.Region

import org.apache.pekko
import pekko.event.NoLogging
import pekko.persistence.dynamodb.journal.DynamoDBJournalConfig
import pekko.persistence.dynamodb.query.DynamoDBReadJournalConfig
import pekko.persistence.dynamodb.snapshot.DynamoDBSnapshotConfig

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import com.typesafe.config.{ Config, ConfigFactory }

class DynamoDBClientConfigSpec extends AnyWordSpec with Matchers {

  private def configWith(overrides: String): Config =
    ConfigFactory.parseString(overrides).withFallback(ConfigFactory.defaultReferenceUnresolved()).resolve()

  private def journalClient(overrides: String): DynamoDBClientConfig =
    new DynamoDBJournalConfig(configWith(overrides).getConfig("dynamodb-journal")).client

  /**
   * What the plugin sets on the HTTP client builder, as the resolved options of the client are not accessible.
   */
  private def httpSettings(awsClientConfig: String): Map[String, AnyRef] = {
    var settings = Map.empty[String, AnyRef]
    val recorder = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        settings += method.getName -> args.head
        proxy
      }
    }
    val builder = JProxy.newProxyInstance(getClass.getClassLoader,
      Array[Class[?]](classOf[NettyNioAsyncHttpClient.Builder]), recorder)
    journalClient(s"dynamodb-journal.aws-client-config { $awsClientConfig }")
      .configure(builder.asInstanceOf[NettyNioAsyncHttpClient.Builder])
    settings
  }

  private def proxySettings(awsClientConfig: String): Option[ProxyConfiguration] =
    httpSettings(awsClientConfig).get("proxyConfiguration").map(_.asInstanceOf[ProxyConfiguration])

  private def withSystemProperties[T](props: (String, String)*)(block: => T): T = {
    val saved = props.map { case (k, _) => k -> Option(System.getProperty(k)) }
    props.foreach { case (k, v) => System.setProperty(k, v) }
    try block
    finally saved.foreach {
        case (k, Some(v)) => System.setProperty(k, v)
        case (k, None)    => System.clearProperty(k)
      }
  }

  "DynamoDBClientConfig" should {

    "leave every AWS SDK default in place with the reference configuration" in {
      val client = journalClient("")
      client.maxConnections shouldBe None
      client.socketTimeout shouldBe None
      client.maxErrorRetry shouldBe None
      client.proxyHost shouldBe None
      client.ignoredSettings shouldBe Nil
      client.toString shouldBe "{}"
    }

    "read the 1.x keys that have an AWS SDK v2 equivalent" in {
      val client = journalClient("""
        dynamodb-journal.aws-client-config {
          max-connections = 200
          connection-timeout = 1500
          socket-timeout = 3000
          client-execution-timeout = 10000
          request-timeout = 2000
          use-tcp-keepalive = true
          max-error-retry = 2
          proxy-host = "proxy.example.com"
          proxy-port = 3128
          proxy-password = "secret"
          user-agent = "my-app"
        }""")
      client.maxConnections shouldBe Some(200)
      client.connectionTimeout shouldBe Some(JDuration.ofMillis(1500))
      client.socketTimeout shouldBe Some(JDuration.ofMillis(3000))
      client.clientExecutionTimeout shouldBe Some(JDuration.ofSeconds(10))
      client.requestTimeout shouldBe Some(JDuration.ofSeconds(2))
      client.useTcpKeepAlive shouldBe Some(true)
      client.maxErrorRetry shouldBe Some(2)
      client.proxyHost shouldBe Some("proxy.example.com")
      client.proxyPort shouldBe Some(3128)
      client.userAgent shouldBe Some("my-app")
      client.ignoredSettings shouldBe Nil
    }

    "never show the proxy password" in {
      val client = journalClient("""dynamodb-journal.aws-client-config.proxy-password = "secret"""")
      client.toString should include("proxy-password:<redacted>")
      (client.toString should not).include("secret")
    }

    "report 1.x keys that have no AWS SDK v2 equivalent" in {
      val client = journalClient("""
        dynamodb-journal.aws-client-config {
          use-gzip = true
          socket-buffer-size-hints = [1024, 1024]
        }""")
      client.ignoredSettings should contain theSameElementsAs Seq("use-gzip", "socket-buffer-size-hints")
    }

    "disable the AWS SDK retries unless max-error-retry is set, so they do not multiply with the plugin's" in {
      journalClient("").configure(
        ClientOverrideConfiguration.builder()).build().retryStrategy().get.maxAttempts shouldBe 1

      val overrides =
        journalClient("""
          dynamodb-journal.aws-client-config {
            max-error-retry = 3
            client-execution-timeout = 10000
            request-timeout = 2000
            user-agent = "my-app"
          }""").configure(ClientOverrideConfiguration.builder()).build()
      overrides.retryStrategy().get.maxAttempts shouldBe 4
      overrides.apiCallTimeout().get shouldBe JDuration.ofSeconds(10)
      overrides.apiCallAttemptTimeout().get shouldBe JDuration.ofSeconds(2)
      overrides.advancedOption(SdkAdvancedClientOption.USER_AGENT_PREFIX).get shouldBe "my-app"
    }

    "leave a timeout unset when it is disabled with 0 or a negative value, as it was in 1.x" in {
      for (disabled <- Seq("0", "-1")) {
        val client = journalClient(s"""
          dynamodb-journal.aws-client-config {
            client-execution-timeout = $disabled
            request-timeout = $disabled
          }""")
        val overrides = client.configure(ClientOverrideConfiguration.builder()).build()
        overrides.apiCallTimeout().isPresent shouldBe false
        overrides.apiCallAttemptTimeout().isPresent shouldBe false
      }
    }

    "build an HTTP client when 1.x values that mean 'no limit' are used" in {
      val client = journalClient("""
        dynamodb-journal.aws-client-config {
          connection-timeout = 0
          socket-timeout = 0
          connection-ttl = -1
          connection-max-idle-millis = 0
        }""")
      client.configure(NettyNioAsyncHttpClient.builder()).build().close()
    }

    "not touch the HTTP client settings, including the proxy, with the reference configuration" in {
      httpSettings("") shouldBe empty
    }

    "combine a proxy port and credentials with a proxy host from the system properties" in {
      withSystemProperties("http.proxyHost" -> "jvm.example.com", "http.proxyPort" -> "8080") {
        val proxy = proxySettings("proxy-port = 3128, proxy-username = user, proxy-password = secret").get
        proxy.host shouldBe "jvm.example.com"
        proxy.port shouldBe 3128
        proxy.username shouldBe "user"
        proxy.password shouldBe "secret"
      }
    }

    "take the proxy port from the system properties when only another proxy setting is given" in {
      withSystemProperties("http.proxyHost" -> "jvm.example.com", "http.proxyPort" -> "8080") {
        val proxy = proxySettings("proxy-username = user").get
        proxy.host shouldBe "jvm.example.com"
        proxy.port shouldBe 8080
        proxy.username shouldBe "user"
      }
    }

    "prefer the configured proxy host" in {
      withSystemProperties("http.proxyHost" -> "jvm.example.com") {
        proxySettings("proxy-host = plugin.example.com, proxy-port = 3128").get.host shouldBe "plugin.example.com"
      }
    }

    "not let the pool cut the connection timeout short" in {
      val settings = httpSettings("connection-timeout = 30000")
      settings("connectionTimeout") shouldBe JDuration.ofSeconds(30)
      settings("connectionAcquisitionTimeout") shouldBe JDuration.ofSeconds(60)
    }

    "not reduce the AWS SDK acquisition timeout for a short connection timeout" in {
      // the limit that the plugin assumes is still the one of the AWS SDK
      SdkHttpConfigurationOption.GLOBAL_HTTP_DEFAULTS.get(
        SdkHttpConfigurationOption.CONNECTION_ACQUIRE_TIMEOUT) shouldBe JDuration.ofSeconds(10)
      for (millis <- Seq(0, 500, 5000)) {
        httpSettings(s"connection-timeout = $millis").get("connectionAcquisitionTimeout") shouldBe None
      }
    }

    "use the configured acquisition timeout" in {
      val settings = httpSettings("connection-timeout = 30000, connection-acquisition-timeout = 45000")
      settings("connectionTimeout") shouldBe JDuration.ofSeconds(30)
      settings("connectionAcquisitionTimeout") shouldBe JDuration.ofSeconds(45)
      httpSettings("connection-acquisition-timeout = 0").get("connectionAcquisitionTimeout") shouldBe None
    }

    "derive the acquisition timeout from the connection timeout when it is not positive" in {
      for (value <- Seq("default", "0", "-1")) {
        val settings = httpSettings(s"connection-timeout = 30000, connection-acquisition-timeout = $value")
        settings("connectionAcquisitionTimeout") shouldBe JDuration.ofSeconds(60)
      }
    }

    "be inherited by the snapshot store and the read journal" in {
      val config = configWith("dynamodb-journal.aws-client-config.max-connections = 200")
      new DynamoDBSnapshotConfig(config.getConfig("dynamodb-snapshot-store")).client.maxConnections shouldBe Some(200)
      new DynamoDBReadJournalConfig(config.getConfig("dynamodb-read-journal")).client.maxConnections shouldBe Some(200)
    }

    "be shown with the region in the logged configuration" in {
      val config = configWith("""
        dynamodb-journal.region = "eu-west-1"
        dynamodb-journal.aws-client-config.max-connections = 200""")
      for (str <- Seq(
          new DynamoDBJournalConfig(config.getConfig("dynamodb-journal")).toString,
          new DynamoDBSnapshotConfig(config.getConfig("dynamodb-snapshot-store")).toString,
          new DynamoDBReadJournalConfig(config.getConfig("dynamodb-read-journal")).toString)) {
        str should include("Region:eu-west-1")
        str should include("max-connections:200")
      }
    }
  }

  "endpointUri" should {
    "use HTTPS for an endpoint without a scheme, as in 1.x" in {
      endpointUri("dynamodb.eu-west-1.amazonaws.com") shouldBe URI.create("https://dynamodb.eu-west-1.amazonaws.com")
      endpointUri("localhost:8000") shouldBe URI.create("https://localhost:8000")
    }

    "keep the scheme of an endpoint that has one" in {
      endpointUri("http://localhost:8000") shouldBe URI.create("http://localhost:8000")
      endpointUri("https://example.com") shouldBe URI.create("https://example.com")
    }
  }

  "the region example in the migration guide" should {
    "set the region of every plugin" in {
      val config = configWith("""dynamodb-journal.region = "eu-west-1"""")
      for (plugin <- Seq("dynamodb-journal", "dynamodb-snapshot-store", "dynamodb-read-journal"))
        config.getString(s"$plugin.region") shouldBe "eu-west-1"
    }
  }

  "resolveRegion" should {
    val noRegion = () => None
    val sdkRegion = () => Some(Region.EU_WEST_1)

    "use the configured region" in {
      resolveRegion("ap-southeast-2", "", sdkRegion, NoLogging) shouldBe Region.AP_SOUTHEAST_2
    }

    "reject a blank-but-not-empty region" in {
      an[IllegalArgumentException] should be thrownBy resolveRegion(" ", "", sdkRegion, NoLogging)
    }

    "accept a region unknown to the AWS SDK, which may be newer than the SDK" in {
      resolveRegion("xx-future-1", "", noRegion, NoLogging) shouldBe Region.of("xx-future-1")
    }

    "use the AWS SDK default region when none is configured, also with a custom endpoint" in {
      resolveRegion("", "", sdkRegion, NoLogging) shouldBe Region.EU_WEST_1
      resolveRegion("", "https://dynamodb.eu-west-1.amazonaws.com", sdkRegion, NoLogging) shouldBe Region.EU_WEST_1
    }

    "fall back to us-east-1 for a custom endpoint when the AWS SDK finds no region" in {
      resolveRegion("", "http://localhost:8000", noRegion, NoLogging) shouldBe Region.US_EAST_1
    }

    "fail with a clear message when no region can be determined at all" in {
      val e = the[IllegalArgumentException] thrownBy resolveRegion("", "", noRegion, NoLogging)
      e.getMessage should include("No AWS region")
    }
  }
}
