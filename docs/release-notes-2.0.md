<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Release Notes (2.0.x)

Apache Pekko Persistence DynamoDB 2.0.x releases support Java 17 and above.

## 2.0.0

> [!WARNING]
> Apache Pekko Persistence DynamoDB 2.0.0 is a new major release. It is not binary compatible with 1.x, it requires
> Pekko 2.0.x and it uses the AWS SDK for Java v2 instead of v1. Some configuration and code may need changes. Please
> read the [Migration Guide](migration-guide-1.x-to-2.x.md) before upgrading.
>
> There were no 2.0.0 milestone releases. Users who built and tested with 2.0.0 snapshot versions may find that the
> 2.0.0 release has further changes, so you should rebuild and retest against 2.0.0.

See the [2.0.0 GitHub milestone](https://github.com/apache/pekko-persistence-dynamodb/milestone/3?closed=1) for a
fuller list of changes.

### Main changes

* The plugin now uses the AWS SDK for Java v2. The AWS SDK for Java v1 reached [end of support on 31 December 2025](https://aws.amazon.com/blogs/developer/announcing-end-of-support-for-aws-sdk-for-java-v1-x-on-december-31-2025/). The journal, the snapshot store and the read journal have all been ported ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* Pekko 2.0.x is required. See the [Pekko 2.0 release notes](https://pekko.apache.org/docs/pekko/current/release-notes/releases-2.0.html) and the [Pekko 1.x to 2.x migration guide](https://pekko.apache.org/docs/pekko/current/migration/migration-guide-1.x-2.x.html) ([PR234](https://github.com/apache/pekko-persistence-dynamodb/pull/234))
* Java 17 is the new minimum version (Java 8 and 11 are no longer supported) ([PR234](https://github.com/apache/pekko-persistence-dynamodb/pull/234))
* Scala 2.12 support has been dropped. The plugin is published for Scala 2.13 and Scala 3 ([PR234](https://github.com/apache/pekko-persistence-dynamodb/pull/234))
* No data migration is needed. The item layout, the table schema and the indexes are the same as in 1.x
* An event that is persisted as a Pekko `SerializedEvent` is stored as it is, without being serialized again ([#383](https://github.com/apache/pekko-persistence-dynamodb/issues/383), [PR399](https://github.com/apache/pekko-persistence-dynamodb/pull/399))

### Upgrade notes

Please read the [Migration Guide](migration-guide-1.x-to-2.x.md) before upgrading. It covers the configuration,
retry and API changes in detail. The points that are most likely to need attention are:

* **Region.** The AWS SDK v2 does not work the region out from the `endpoint` host. Set the new
  `dynamodb-journal.region` setting, or make sure that the AWS SDK default region provider chain can find a region
  (for example with the `AWS_REGION` environment variable). The plugin fails to start if no region can be found and
  no `endpoint` is set.
* **Retries.** The AWS SDK's own retries are now turned off by default, so the plugin's exponential backoff is the
  only retry layer. In 1.x both layers retried and the number of attempts multiplied. Set
  `aws-client-config.max-error-retry` if you want the AWS SDK to retry as well.
* **`aws-client-config`.** The keys that have an AWS SDK v2 equivalent still work. The keys that do not, such as
  `protocol` and `signer-override`, are ignored and a warning is logged at startup for each one that is set. An
  endpoint that relied on `aws-client-config.protocol = HTTP` needs `http://` in the `endpoint` setting instead.
* **Code that uses AWS SDK types.** Code that uses `DynamoDBHelper`, `journal.schema`, a custom `DynamoDBConfig` or
  the AWS SDK v1 model classes needs to change to the AWS SDK v2 types. Code that only uses Pekko Persistence through
  `PersistentActor`, `EventSourcedBehavior` or `PersistenceQuery` needs no changes.
* **Rolling back.** 2.0.0 is expected to read data written by 1.x and vice versa, but the automated tests only cover
  replaying journal events in the 1.x format. If you depend on old snapshots, or on being able to roll back to 1.x,
  try it on a copy of your tables first.

### Additions

* New `region` setting on `dynamodb-journal`, which the snapshot store and the read journal inherit by default. When it is not set, the AWS SDK default region provider chain is used, with a fallback to `us-east-1` when a custom `endpoint`, such as DynamoDB Local, is configured ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* New `aws-client-config.connection-acquisition-timeout` setting, for the time to wait for a connection from the pool. By default it is derived from `connection-timeout` ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* Support for Pekko's `SerializedEvent`. The bytes, serializer id and manifest that it carries are stored as they are, and replay returns the deserialized event ([#383](https://github.com/apache/pekko-persistence-dynamodb/issues/383), [PR399](https://github.com/apache/pekko-persistence-dynamodb/pull/399))
* New `dynamodb-journal.serialized-event-defensive-copy` setting, off by default. When it is on, the byte array of a persisted `SerializedEvent` is copied when the journal prepares the DynamoDB item, so that the array can be reused once the write has completed ([PR399](https://github.com/apache/pekko-persistence-dynamodb/pull/399))
* The `log-config` output now includes the region and the client settings ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))

### Changes

* The plugin's API now exposes AWS SDK v2 types: `DynamoDbAsyncClient` instead of `AmazonDynamoDBAsync`, `XxxResponse` instead of `XxxResult`, `SdkBytes` instead of `ByteBuffer` and the `software.amazon.awssdk.services.dynamodb.model` request types, which are immutable and built with builders ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* `org.apache.pekko.persistence.dynamodb.journal.schema` is now a `CreateTableRequest.Builder` instead of a `CreateTableRequest` ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* `DynamoDBConfig` has two new members, `Region` and `client`, and `DynamoDBClientConfig` exposes the parsed client settings instead of an AWS SDK v1 `ClientConfiguration` ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The `aws-client-config` settings are mapped onto the AWS SDK v2 Netty async HTTP client and client override configuration. `max-connections` now limits only the number of concurrent requests, as the AWS SDK v2 client is non-blocking and has no request thread pool ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The AWS SDK's own retries are turned off unless `aws-client-config.max-error-retry` is set ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The plugin's exponential backoff now also retries transient connection failures, per-attempt timeouts and other service errors that the AWS SDK regards as retryable ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* Batch reads that leave keys unprocessed are now retried with exponential backoff, as batch writes already were ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* An `endpoint` without a scheme is still accepted and `https://` is added to it ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* Deprecated Scala and AWS SDK APIs are no longer used, and the code is forward compatible with newer Scala 3 releases ([PR235](https://github.com/apache/pekko-persistence-dynamodb/pull/235), [PR313](https://github.com/apache/pekko-persistence-dynamodb/pull/313), [PR333](https://github.com/apache/pekko-persistence-dynamodb/pull/333), [PR366](https://github.com/apache/pekko-persistence-dynamodb/pull/366))

### Performance

* A `SerializedEvent` is written without a serialization round trip ([PR399](https://github.com/apache/pekko-persistence-dynamodb/pull/399))
* Freshly serialized payloads are handed to the AWS SDK without a second copy ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))

### Removed

* Support for the AWS SDK for Java v1 ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* Support for Scala 2.12, Java 8 and Java 11 ([PR234](https://github.com/apache/pekko-persistence-dynamodb/pull/234))
* The `ClientConfig` trait and `DynamoDBClientConfig.config` ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* `DynamoDBHelper.Describe` and its implicit instances ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The `aws-client-config` keys that have no AWS SDK v2 equivalent are still accepted but are ignored: `local-address`, `preemptive-basic-proxy-auth`, `protocol`, `proxy-domain`, `proxy-workstation`, `response-metadata-cache-size`, `signer-override`, `socket-buffer-size-hints`, `use-expect-continue` and `use-gzip` ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The unused docker compose setup for running DynamoDB Local. The tests start DynamoDB Local with Testcontainers ([PR401](https://github.com/apache/pekko-persistence-dynamodb/pull/401))

### Dependency Changes

* Java 17 is the minimum supported version
* Scala 2.13.18 and 3.3.9
* Pekko 2.0.0
* AWS SDK for Java v2 2.60.4 (`software.amazon.awssdk:dynamodb` and `software.amazon.awssdk:netty-nio-client`), which replaces `com.amazonaws:aws-java-sdk-core` and `com.amazonaws:aws-java-sdk-dynamodb` 1.12.x ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349), [PR400](https://github.com/apache/pekko-persistence-dynamodb/pull/400))
* The `javax.xml.bind:jaxb-api` dependency has been removed ([PR349](https://github.com/apache/pekko-persistence-dynamodb/pull/349))
* The integration tests run against DynamoDB Local 3.3.2 ([PR401](https://github.com/apache/pekko-persistence-dynamodb/pull/401))

### Known Issues

* Items that were written by persisting a `SerializedEvent` with a 2.0.0 snapshot build from before [PR399](https://github.com/apache/pekko-persistence-dynamodb/pull/399) are not converted, and replaying them still returns a `SerializedEvent`.
* Reading snapshots written by 1.x, and reading data written by 2.0.0 with 1.x, are not covered by the automated tests.
