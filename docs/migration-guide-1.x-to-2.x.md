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

# Migrating from 1.x to 2.x

Apache Pekko Persistence DynamoDB 2.x moves from the AWS SDK for Java v1, which reached
[end of support on 31 December 2025](https://aws.amazon.com/blogs/developer/announcing-end-of-support-for-aws-sdk-for-java-v1-x-on-december-31-2025/),
to the AWS SDK for Java v2. It also moves to Pekko 2.0, so it requires:

- Scala `2.13.x` or `3.3.0+` (Scala 2.12 is no longer supported)
- Pekko `2.0.x+`
- Java `17+`

2.x is not binary compatible with 1.x.

Moving to Pekko 2.0 has its own set of changes, which are described in the
[Pekko 1.x to 2.x migration guide](https://pekko.apache.org/docs/pekko/current/migration/migration-guide-1.x-2.x.html).
See the [release notes](release-notes-2.0.md) for a summary of everything that changed in this plugin.

## Data and table schema

**No data migration is needed.** The journal, snapshot store and read journal store items with the
same layout as in 1.x and use the same table schema and indexes, so 2.x is expected to read data
written by 1.x and vice versa.

The automated tests only cover part of this: they replay journal events in the 1.x format. They do not
read snapshots written by 1.x, or read data written by 2.x with 1.x. If you depend on old snapshots, or
on being able to roll back to 1.x, try it on a copy of your tables first.

### `SerializedEvent`

Pekko 2.0 adds `org.apache.pekko.persistence.SerializedEvent`, which wraps an event that has already been
serialized. When such an event is persisted, 2.x stores the bytes, serializer id and manifest that it carries,
in the same attributes as for any other event, and replay returns the deserialized event. Nothing changes for
events that are not a `SerializedEvent`.

By default the byte array of the `SerializedEvent` is handed to the AWS SDK without copying it, and it is read
asynchronously while the write is in progress. Treat the array as immutable from the point that the event is
submitted for persistence. Alternatively, set `dynamodb-journal.serialized-event-defensive-copy = on` to have the
journal copy the array when it prepares the DynamoDB item. That also happens asynchronously, so the array must
still not be modified until the write has completed, but it may be modified or reused after that.

## Configuration

Most applications only need to check the region (see below) and remove any `aws-client-config`
settings that 2.x ignores.

### `region` (new)

The AWS SDK v2 signs every request for a specific region, and does not work the region out from the
`endpoint` host the way v1 did. There is a new `region` setting on `dynamodb-journal`; the snapshot
store and the read journal inherit it by default.

```hocon
dynamodb-journal.region = "eu-west-1"
```

This also applies to a custom journal section, as long as it includes the defaults. To use a different
region for just one journal, override it there:

```hocon
pekko.persistence.journal.plugin = "my-dynamodb-journal"

my-dynamodb-journal = ${dynamodb-journal} # include the default settings
my-dynamodb-journal {                     # and add some overrides
  region = "eu-west-1"
}
```

The snapshot store and the read journal do not inherit from `my-dynamodb-journal`, so in that case set
their `region` as well.

The region is chosen as follows:

1. The `region` setting, if it is set.
2. Otherwise the AWS SDK
   [default region provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/region-selection.html):
   the `aws.region` system property, the `AWS_REGION` environment variable, the shared AWS config
   file, and instance metadata.
3. If that finds nothing and an `endpoint` is set, `us-east-1`. This is meant for DynamoDB Local and
   other test endpoints, where the region does not matter.
4. Otherwise the plugin fails to start, with an error that says how to configure the region.

If you set `endpoint` to a regional AWS endpoint, such as `https://dynamodb.eu-west-1.amazonaws.com`,
make sure the region matches it, either with `region` or through the environment. Otherwise requests
are signed for the wrong region and DynamoDB rejects them. Leaving `endpoint` empty and setting only
the region is the simplest option.

### `endpoint`

The AWS SDK v1 accepted an `endpoint` without a scheme, and so does 2.x: `https://` is added to it. An
endpoint that relied on `aws-client-config.protocol = HTTP` needs the scheme, as that setting is now
ignored:

```hocon
# 1.x
dynamodb-journal.endpoint = "localhost:8000"
dynamodb-journal.aws-client-config.protocol = "HTTP"

# 2.x
dynamodb-journal.endpoint = "http://localhost:8000"
```

### `aws-client-config`

In 1.x this block was passed straight to the AWS SDK v1 `ClientConfiguration`. In 2.x the keys that
have an AWS SDK v2 equivalent are mapped onto the Netty async HTTP client and the client override
configuration. Every key still defaults to `default`, which keeps the AWS SDK default, except that
the AWS SDK's own retries are turned off (see [Retries](#retries)).

| 1.x key                      | 2.x behaviour                                                      |
|------------------------------|--------------------------------------------------------------------|
| `max-connections`            | Maximum concurrent requests (the Netty client's `maxConcurrency`)  |
| `connection-timeout`         | Time to establish a connection, in milliseconds; see below         |
| `socket-timeout`             | Read and write timeout, in milliseconds                            |
| `client-execution-timeout`   | Timeout for a whole API call (`apiCallTimeout`), in milliseconds   |
| `request-timeout`            | Timeout for one attempt (`apiCallAttemptTimeout`), in milliseconds |
| `connection-ttl`             | Maximum lifetime of a pooled connection, in milliseconds           |
| `connection-max-idle-millis` | Maximum idle time of a pooled connection, in milliseconds          |
| `use-reaper`                 | Close idle connections in the background                           |
| `use-tcp-keepalive`          | TCP keep-alive                                                     |
| `max-error-retry`            | Retries made by the AWS SDK itself; see [Retries](#retries)        |
| `proxy-host`, `proxy-port`, `proxy-username`, `proxy-password` | HTTP proxy                       |
| `user-agent`                 | Prefix for the `User-Agent` header                                 |

The AWS SDK v1 used `connection-timeout` twice: for waiting until the connection pool had room, and then
for establishing the connection. The AWS SDK v2 has a separate timeout for getting a connection from the
pool, and that one includes establishing it. 2.x has a new key for it, `connection-acquisition-timeout`.
When it is not set, or is set to `0` or a negative value, it is twice the `connection-timeout`, which is
the same total as in 1.x, but never less than the AWS SDK default of 10 seconds. For example, with
`connection-timeout = 30000`, `connection-acquisition-timeout` of `default`, `0` or `-1` all give 60
seconds. If you set it to a positive value, make it longer than `connection-timeout`, or it will cut that
short. The AWS SDK default for `connection-timeout` itself is down from 10 seconds in v1
to 2 seconds in v2.

The proxy settings can be set independently of each other. The AWS SDK looks up the missing ones in the
JVM system properties, such as `http.proxyHost`, and in environment variables.

The AWS SDK v1 treated a timeout of `0` (or a negative one) as "no limit"; the AWS SDK v2 rejects such
a value. A configuration that uses one keeps working:

- `client-execution-timeout`, `request-timeout` and `connection-ttl` are left unset, which is still
  "no limit" in the AWS SDK v2.
- `socket-timeout = 0` still disables the read and write timeouts.
- `connection-timeout` and `connection-max-idle-millis` cannot be unlimited in the AWS SDK v2, so they
  fall back to the AWS SDK default.
- `connection-acquisition-timeout` cannot be unlimited either. It is treated as if it were not set, so it
  is derived from `connection-timeout` as described above.

These keys have no AWS SDK v2 equivalent. They are accepted so that existing configuration still
loads, but they are ignored, and a warning is logged at startup for each one that is set:
`local-address`, `preemptive-basic-proxy-auth`, `protocol`, `proxy-domain`, `proxy-workstation`,
`response-metadata-cache-size`, `signer-override`, `socket-buffer-size-hints`,
`use-expect-continue` and `use-gzip`. To use HTTP instead of HTTPS, put the scheme in `endpoint`.

In 1.x, `max-connections` also sized the thread pool that ran the SDK's requests. The v2 client is
non-blocking and has no such thread pool, so the setting now limits only the number of concurrent
requests. The default is still 50.

### Retries

The plugin retries throttling, server errors (HTTP 500, 502-504) and, new in 2.x, other service errors
that the AWS SDK regards as retryable and transient client-side failures (connection errors and
per-attempt timeouts), with its own exponential backoff: up to 10 retries, starting at 1 millisecond and doubling each time. The same backoff now also
applies when a batch read leaves keys unprocessed.

In 1.x the AWS SDK also retried these failures itself, before the plugin did, so the number of
attempts multiplied and a request could stall for a long time under sustained throttling. The AWS SDK v2
would also retry by default, but **2.x overrides that and turns the AWS SDK's retries off**, so the
plugin's backoff is the only retry layer. If you
want the SDK to retry as well, set `aws-client-config.max-error-retry` to the number of retries.

## Code changes

You only need to change code if it uses the AWS SDK types that the plugin exposes, or plugin classes
directly. Code that only uses Pekko Persistence through `PersistentActor`, `EventSourcedBehavior` or
`PersistenceQuery` needs no changes.

### AWS SDK types

Everything that used `com.amazonaws.services.dynamodbv2.model` types now uses the AWS SDK v2
equivalents in `software.amazon.awssdk.services.dynamodb.model`:

- Requests are immutable and built with builders, for example
  `QueryRequest.builder().tableName(...).build()` instead of `new QueryRequest().withTableName(...)`.
- `XxxResult` types are now `XxxResponse`, for example `QueryResult` becomes `QueryResponse`.
  This affects the return types of the `DynamoDBHelper` methods (`query`, `putItem`,
  `batchGetItem`, ...) and `CreatePersistenceIdsIndex.createPersistenceIdsIndex`.
- Getters drop the `get` prefix: `item.get(...).getS` becomes `item.get(...).s`.
- Binary attributes are `SdkBytes` instead of `java.nio.ByteBuffer`.
- `DynamoDBHelper.dynamoDB` is a `DynamoDbAsyncClient` instead of an `AmazonDynamoDBAsync`.

### `schema`

`org.apache.pekko.persistence.dynamodb.journal.schema`, which describes the journal table, was a
`CreateTableRequest` in 1.x and is now a `CreateTableRequest.Builder`, since v2 requests are
immutable. Code that creates the table from it changes from

```scala
val request = schema
  .withTableName("journal")
  .withProvisionedThroughput(new ProvisionedThroughput(10L, 10L))
client.createTable(request)
```

to the following, where `client` is a `DynamoDbAsyncClient`. It returns before the table is created, so
wait until the table is active before using it:

```scala
val request = schema
  .tableName("journal")
  .provisionedThroughput(ProvisionedThroughput.builder().readCapacityUnits(10L).writeCapacityUnits(10L).build())
  .build()
client.createTable(request).join()

val waiter = client.waiter()
try waiter.waitUntilTableExists(DescribeTableRequest.builder().tableName("journal").build()).join()
finally waiter.close()
```

Each call to `schema` returns a new builder, so it is safe to customise.

### `DynamoDBConfig`

If you implement `DynamoDBConfig` yourself, add the two new members:

- `Region: String` - the region, or an empty string to use the default region provider chain.
- `client: DynamoDBClientConfig` - for example `new DynamoDBClientConfig(config)`, where `config`
  is the plugin's configuration section.

The `ClientConfig` trait, and `DynamoDBClientConfig.config` (the v1 `ClientConfiguration`), have been
removed. `DynamoDBClientConfig` now exposes the parsed settings as `Option` values instead.

### Other API changes

- `DynamoDBHelper.Describe` and its implicit instances, which formatted requests for log messages,
  have been removed.
- The `javax.xml.bind:jaxb-api` dependency is no longer pulled in. Add it to your own build if you
  relied on getting it from this plugin.
