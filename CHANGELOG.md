# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

# [0.50.0]
atleon `0.50.0` is a beta release containing updates outlined below

### Additions
* [#648] Kafka/RabbitMQ: Added `EmbeddedKafkaNode` and `EmbeddedAmqpNode` with configurable options, automatic port allocation, and explicit start/stop lifecycle for tests and demos. Deprecated `EmbeddedKafka`, `EmbeddedKafkaConfig`, `EmbeddedAmqp`, and `EmbeddedAmqpConfig` in favor of the new node APIs. Updated tests and demos to start and stop their own embedded nodes, and consolidated reusable test support.

### Updates
* [#647] Updated dependency versions: Kafka 4.2.2, Confluent 8.2.5, AWS SDK 2.46.0, Reactor 3.8.7, Kotlin 2.2.21, Spring 7.0.11, and Spring Boot 4.0.10; Upgraded the LocalStack image used by `AtleonLocalStackContainer` from 0.14.5 to 4.14.0

### Fixes
* [#650] SQS: Avoid treating successful batch delete and visibility-change responses with empty failure lists as errors

# [0.49.0]
atleon `0.49.0` is a beta release containing updates outlined below

### Additions
* [#638] Core: Added `AloFlux::limitThroughput` overloads accepting a fixed `Rate`, with an optional `Scheduler`
* [#642] Kafka: Added `KafkaReceiver::receiveAutoAckWithoutBalance` to consume all partitions of the specified topics without group balancing; `group.id` is optional when using a non-committing offset tracking strategy
* [#642] Kafka: Added `ConsumerListener::seekToTimestampOnce` and `ConsumerListener::seekToEndOnce` to seek each partition on its first assignment; timestamp seeking falls back to the end when no matching offset exists

### Fixes
* [#640] RabbitMQ: Deprecated `AloRabbitMQReceiver::from` and `AloRabbitMQSender::from` in favor of their `create` factory methods
* [#644] Kafka: Deprecated `KafkaBoundedReceiver` in favor of `KafkaReceiver::receiveAutoAckInRanges`, and `OffsetCriteria::consumerGroup` in favor of querying offsets with `ReactiveAdmin` and using `OffsetRangeProvider::usingRawOffsetRanges`

### Removals
* [#638] Core: Removed deprecated `RateLimitingConfig` and the `AloFlux::limitPerSecond` overloads accepting it; use `limitThroughput` instead
* [#640] RabbitMQ: Removed deprecated connection factory methods and legacy message/result accessors, including `AloConnectionFactory::from`, `RabbitMQConfig::buildConnectionFactory`, `RabbitMQConfigSource::createConnectionFactory`/`createConnectionFactoryNow`, `get*` accessors, `isAck`, and `isRedeliver`

# [0.48.0]
atleon `0.48.0` is a beta release containing updates outlined below

### Additions
* [#624] Core: Added `ReactiveCircuitBreaker` and `AloFlux::addAloCircuitBreaking` to suspend processing when a circuit breaker trips and report processing outcomes through `Alo` acknowledgements
* [#627] Core: Refactored throughput limiting into improved, externalizable  `ReactiveThroughputLimiter` API (replacing `ThroughputGrantor` and `DelayAppliators` internal APIs)
* [#627] Resiliency: Added `atleon-resilience4j-circuitbreaker` and `atleon-resilience4j-ratelimiter` modules, providing `R4jCircuitBreaker` and `R4jThroughputLimiter` adapters backed by Resilience4j

### Fixes
* [#622] Core: Propagate completion of finite throughput-limited sources even when the limits publisher remains active
* [#630] Core: Make `AloFlux::groupByRoundRobin` assign elements in strict round-robin order without skipping back-pressured groups; create groups as elements arrive and complete the outer group sequence only when the source completes

# [0.47.1]
atleon `0.47.1` is a beta release containing updates outlined below

### Fixes
* [#595] Kafka: Reduce likelihood of stale transactional commit metadata
* [#597] Kafka: Fix `maxActiveInFlight` honorship when processing is skipped
* [#599] Kafka: Avoid premature commitment, emission, and blocked deactivation on transactional partition revocation/loss
* [#601] Kafka: Avoid exhausting final commit trial when `maxCommitAttempts` is 1
* [#602] Kafka: Honor termination grace period on transactional deactivation
* [#605] Kafka: Avoid double counting of deactivated records in acknowledge-deactivation race
* [#610] Kafka: Ensure stateful poll strategies do not become stale when partitions are assigned during backpressure
* [#613] Kafka: Ignore initial strategic offset for transactional reception

# [0.47.0]
atleon `0.47.0` is a beta release containing updates outlined below

### Additions
* [#589] Added `AloStream::newVirtualThreadScheduler` convenience method for using virtual threads in `AloStream` implementations using JDK 21+

### Updates
* [#586] Replaced dependence on Bucket4j for throughput limiting with simple zero-dependence smooth token-bucketing algorithm

### Removals
* [#588] Removed various old deprecated methods+constants with least intrusiveness

# [0.46.0]
atleon `0.46.0` is a beta release containing updates outlined below

### Additions
* [#577] Micrometer Observation: Added `micrometer-observation` module to facilitate observability integration for Kafka, and further support migration from `reactor-kafka`

# [0.45.0]
atleon `0.45.0` is a beta release containing updates outlined below

### Additions
* [#574] Core: Added convenient `AloFlux::decorateAlo` operator to support `AloDecorator` (re)usage

### Updates
* [#568] Baseline JDK version bumped from 1.8 to 17

# [0.44.0]
atleon `0.44.0` is a beta release containing updates outlined below

### Additions
* [#558] Core: Support `EAGER` upstream demand from `AcknowledgementQueue`
* [#564] Core/Kafka: Added convenience methods for switching to/from high-level `Alo` API from low-level `Flux`/clients

### Fixes
* [#562] Kafka: Guard against erroneous negative ack followed by positive ack tracking

# [0.43.0]
atleon `0.43.0` is a beta release containing updates outlined below

### Additions
* [#544] Kafka: Enable durable "acknowledged-ahead-of-commit" offset tracking via `OffsetTrackingStrategy` 

# [0.42.0]
atleon `0.42.0` is a beta release containing updates outlined below

### Additions
* [#539] Core: Added `AloFlux::groupByWithAutoComplete` operator supporting unbounded grouping cardinality with automatic group completion

# [0.41.1]
atleon `0.41.1` is a beta release containing updates outlined below

### Fixes
* [#529] Core: (Micro)optimize away unnecessary arithmetic in Murmur3

# [0.41.0]
atleon `0.41.0` is a beta release containing updates outlined below

### Fixes
* [#528] Guava RateLimiter-based `limitPerSecond` operator(s) deprecated in favor of Bucket4j-based `limitThroughput` operators
* [#529] Relocated/Implemented optimized Murmur3 hash function into Atleon; Removed dependence on Guava
* [#534] Refactored `AloKafkaBoundedReceiverTest` to use clean group IDs for each verification

# [0.40.0]
atleon `0.40.0` is a beta release containing updates outlined below

### Additions
* [#515] Core: Implemented dynamic non-blocking throughput limitation operator using bucket4j token-based algorithm
* [#523] Core: Emit ON_SUBSCRIBE metrics from `MeteringAloSignalListenerFactory`

### Fixes
* [#511] SQS: Refactor SqsReceiver to use subscription factory convention
* [#512] SNS+SQS: Use fair backpressure in SNS+SQS sender implementations
* [#513] Kafka: Replicate "configurable" client supplier convention for KafkaReceiver and KafkaSender
* [#522] Fix Alo error delegator error suppression

### Removals
* [#514] RabbitMQ: Removed dependence on reactor-rabbitmq in favor of optimized clients
* [#520] Zookeeper: Removed now-unused zookeeper-embedded module

# [0.39.0]
atleon `0.39.0` is a beta release containing updates outlined below

### Additions
* [#506] Opentelemetry: Add support for distributed tracing via Opentelemetry

### Fixes
* [#485] RabbitMQ: Simplify/remove unnecessary wrapping of Alo emissions
* [#507] Kafka: Fix usage of embedded Kafka with Kafka version(s) >= 4.x

# [0.38.0]
atleon `0.38.0` is a beta release containing updates outlined below

### Additions
* [#463] RabbitMQ: Re-implemented Receiver and Sender clients (limited functionality migrated from discontinued reactor-rabbitmq)
* [#466] Added `innerAddAloErrorDelegation` to `GroupFlux` (thanks to @brandy-m)
* [#485] RabbitMQ: Enabled usage of re-implemented "optimized" low-level clients in `Alo` clients
* [#503] SNS/SQS: Adopt "configurable" client supplier convention (copied from RabbitMQ)

### Fixes
* [#354] Optimized GitHub workflows (remove unnecessary PR build checks, activate AI code review, enable CodeQL)
* [#477] Kafka: Simplified contextualization of send invocations
* [#489] Kafka: Address flaky/breaking tests in JDK 21+
* [#491] Bumped Testcontainers version to fix GitHub build
* [#493] Kafka: Proxied consumer instance now indicates partitions that have been explicitly paused
* [#495] Addressed outstanding CodeQL code-quality recommendations
* [#499] Consolidated top-level "base" modules under `base` submodule
* [#501] Split `application` module from `spring` module and consolidated both under `applications` submodule

### Removals
* [#494] Polling: Removed unused `polling` module

# [0.37.0]
atleon `0.37.0` is a beta release containing updates outlined below

### Fixes
* [#450] Replace usage of Jetbrains Annotations with JSpecify (and NullAway)
* [#353] Integrate with Spotless (and Palantir Java Format) and apply

### Removals
* [#468] Eliminated dependence on Reactor Kafka

# [0.36.2]
atleon `0.36.2` is a beta release containing updates outlined below

### Fixes
* [#460] kafka: Detect+Ensure consumer mutex on (`Alo`-specific) reception methods

# [0.36.1]
atleon `0.36.1` is a beta release containing updates outlined below

### Fixes
* [#456] kafka: Ensure sender request to upstream is aggregately capped at `maxInFlight`

# [0.36.0]
atleon `0.36.0` is a beta release containing updates outlined below

### Additions
* [#451] Added typed JSON deserializers

### Fixes
* [#448] kafka: Enforcing timeout on finite reception via revocation grace period
* [#452] kafka: Ensuring idempotency is explicitly set (to `true`) by default

# [0.35.3]
atleon `0.35.3` is a beta release containing updates outlined below

### Fixes
* [#445] Kafka: Removed tolerance of improper partition reactivation; Avoid wakeup re-throw during rebalance

# [0.35.2]
atleon `0.35.2` is a beta release containing updates outlined below

### Additions
* [#442] Kafka: Implemented configurable reception termination grace period

### Fixes
* [#425] Kafka: Re-ordered reception error emission after termination scheduling; downgrade poll wakeup log to DEBUG 

# [0.35.1]
atleon `0.35.1` is a beta release containing updates outlined below

### Fixes
* [#352] Removed transitive JUnit dependency from zookeeper-embedded
* [#439] Kafka: Increase logging visibility on revocation/closure commit timing

# [0.35.0]
atleon `0.35.0` is a beta release containing updates outlined below

### Fixes
* [#385] Kafka: Use optimized clients by default (now supporting Kafka >=4.x)
* [#427] Kafka: Added missing factory methods for Priority Cutoff on Lag poll strategy

# [0.34.0]
atleon `0.34.0` is a beta release containing updates outlined below

### Fixes
* [#425] Kafka: Default revocation grace period reduced from 15s to 5s
* [#429] Relocated all infrastructure modules to `infrastructures` parent module

### Additions
* [#427] Kafka: Enable and implement strategic prioritized polling
* [#430] Kafka: Relocate/Consolidate finite/bounded reception to `KafkaReceiver`

# [0.33.4]
atleon `0.33.4` is a beta release containing updates outlined below

### Fixes
* [#422] Workaround for observed bug where notification of reassignment on paused partitions may be lost

# [0.33.3]
atleon `0.33.3` is a beta release containing updates outlined below

### Fixes
* [#419] Fixed bug where revocation of partitions without any processed messages or revocation of empty partitions caused IllegalArgumentException

# [0.33.2]
atleon `0.33.2` is a beta release containing updates outlined below

### Additions
* [#416] Added explicit+configurable timeout on Kafka offset commits; Refactor encapsulation of async periodic commits

# [0.33.1]
atleon `0.33.1` is a beta release containing updates outlined below

### Fixes
* [#413] Updated Kafka Sender to propagate downstream context to upstream Publisher(s)

# [0.33.0]
atleon `0.33.0` is a beta release containing updates outlined below

### Additions
* [#396] Implemented optimized low-level reactive Kafka receiver and sender
* [#398] Make optimized Kafka clients usable by configuring `kafka.receiver.reception.type` and/or `kafka.sender.sending.type` to `"OPTIMIZED"`

# [0.32.1]
atleon `0.32.1` is a beta release containing updates outlined below

### Fixes
* [#407] Downgraded Kafka from 3.9.1 to 3.7.1

# [0.32.0]
atleon `0.32.0` is a beta release containing updates outlined below

### Additions
* [#396] Refactors and utility code additions to support upcoming migration to optimized Kafka receiver and sender

### Fixes
* [#401] Upgraded Kafka from 3.6.1 to 3.9.1; Addressed associated transitive dependency upgrades

### Removals
* [#402] Removed Embedded Confluent Schema Registry support

# [0.31.6]
atleon `0.31.6` is a beta release containing updates outlined below

### Additions
# [#392] `Scheduler` can now be specified on `limitPerSecond` `GroupFlux` operators

# [0.31.5]
atleon `0.31.5` is a beta release containing updates outlined below

### Additions
# [#392] `Scheduler` can now be specified on `limitPerSecond` `AloFlux` operators

# [0.31.4]
atleon `0.31.4` is a beta release containing updates outlined below

### Fixes
* [#386] Deployment migrated from OSSRH to Maven Central
* [#387] Updated Kafka serializers to correctly handle `null` values
* [#389] Simplified and standardized `deduplication` APIs

# [0.31.3]
atleon `0.31.3` is a beta release containing updates outlined below

### Fixes
* [#382] `software.amazon.awssdk:sts` included as `io.atleon:atleon-aws-util` transitive runtime dependency (thanks to @brandy-m)

# [0.31.2]
atleon `0.31.2` is a beta release containing updates outlined below

### Fixes
* [#379] AWS-backed resources now support configuring `WebIdentityTokenFileCredentialsProvider` (thanks to @brandy-m)

# [0.31.1]
atleon `0.31.1` is a beta release containing updates outlined below

### Fixes
* [#370] `StreamPropertyResolver` interface reworked for consistency among similar project APIs (specifically, consistent usage of `Optional`)

# [0.31.0]
atleon `0.31.0` is a beta release containing updates outlined below

### Additions
* [#370] Added `SpringAloStream` to help bootstrap stream development in Spring with convenient property access
* [#372] `KafkaLagThresholdStarterStopper` updated to allow monitoring multiple consumer groups (thanks to @cmcquin)
* [#374] Overridable `autostart` configuration added to `AloStreamConfig` to configure auto-start/stop enablement 

### Fixes
* [#327] Instance IDs for component streams (of `CompositeAloStream`) now qualified with `i`

# [0.30.3]
atleon `0.30.3` is a beta release containing updates outlined below

### Fixes
* [#359] Prioritized Kafka client IDs now have priority suffix qualified with `p`, and are validated to be non-negative

# [0.30.2]
atleon `0.30.2` is a beta release containing updates outlined below

### Fixes
* [#366] `SingleMachinePartitionAssignor` updated to explicitly return assignments for all member IDs, even if empty

# [0.30.1]
atleon `0.30.1` is a beta release containing updates outlined below

### Additions
* [#357] Added `KafkaConfigSource::withConsumerPartitionAssignor` convenience method

# [0.30.0]
atleon `0.30.0` is a beta release containing updates outlined below

### Additions
* [#357] New `SingleMachinePartitionAssignor` which assigns all Kafka partitions to single "machine" in a consumer group
* [#359] Added `AloKafkaReceiver::receivePrioritizedAloRecords` which allows specifying priority of record consumption based on `TopicPartition`
* [#361] Added `AloFlux::doOnAloAcknowledge` to attach side-effect on execution of emitted data element's positive acknowledgement
* [#363] Added `AloFlux::cast` overload which allows composing type casting with a mapping/extraction
* [#364] Added `AloFlux::doAllFinally` to provide convenience of passing multiple `doFinally` callbacks in a single operator

# [0.29.0]
atleon `0.29.0` is a beta release containing updates outlined below

### Additions
* [#345] Enable KafkaBoundedReceiver to consume Alo records based on configured consumer group and offset reset strategy
* [#347] Allow specifying consumer group as type of OffsetCriteria

# [0.28.4]
atleon `0.28.4` is a beta release containing updates outlined below

### Fixes
* [#349] Bump versions of QPID, Curator, and ZooKeeper

# [0.28.3]
atleon `0.28.3` is a beta release containing updates outlined below

### Fixes
* [#334] Improve grace delay and add javadoc for Kafka Consumer mutex

# [0.28.2]
atleon `0.28.2` is a beta release containing updates outlined below

### Fixes
* [#334] Ensure at most one `Consumer` for any given `AloFlux` is consuming at any moment

# [0.28.1]
atleon `0.28.1` is a beta release containing updates outlined below

### Additions
* [#335] Enable configuring stream instance count via Spring value expression

### Fixes
* [#334] Manually prohibiting interaction with Kafka Consumer after stream closes+close timeout; Avoid orphaned polling consumer

### Removals
* [#336] Removed BLOCK_REQUEST_ON_PARTITION_POSITIONS_CONFIG (`block.request.on.partition.positions`) from `AloKafkaReceiver`

# [0.28.0]
atleon `0.28.0` is a beta release containing updates outlined below

### Additions
* [#327] Implement extensible `SelfConfigurableAloStream` which removes the need to model `AloStreamConfig` separately from `AloStream` in cases where the stream can be managed by DI
* [#329] Implement dynamic `ConfigSource` registration via properties in Spring applications, which removes the need to manually declare `ConfigSource` beans
* [#330] Implement `PropertiesFileConfigProcessor`, which allows loading attributes from `.properties` files into `ConfigSource`

### Removals
* [#322] Remove `loadInstance` from `Config` implementations in favor of primitive loading
* [#325] Removed concept of `ConfigContext` in favor of using native framework utilities

# [0.27.3]
atleon `0.27.3` is a beta release containing updates outlined below

### Additions
* [#322] Enabled loading arbitrary instances from Config objects

# [0.27.2]
atleon `0.27.2` is a beta release containing updates outlined below

### Additions
* [#315] Added `io.atleon.spring.ConfigContext::getProperty(key, clazz, defaultValue)` convenience method

### Fixes
* [#317] Update QPID 7.0.6 -> 9.0.0

# [0.27.1]
atleon `0.27.1` is a beta release containing updates outlined below

### Additions
* [#315] Added `io.atleon.spring.ConfigContext` which simplifies the conventional access of beans and properties in Atleon resources

### Fixes
* [#313] Fixed compatibility with Spring Boot 3.x+
* [#317] Updated dependency versions

# [0.27.0]
atleon `0.27.0` is a beta release containing updates outlined below

### Additions
* [#302] Added reusable/generic Kafka utilities, including `KafkaBoundedReceiver` and `ReactiveAdmin`
* [#306] Implemented convention for configuring dynamic starting and stopping of resources, like `AloStream`; Included implementation of Kafka Lag Threshold-based starter-stopper
* [#308] Implemented ability to encapsulate and configure multiple copied instances of `AloStream`; Integrated into Spring configuration options

### Fixes
* [#304] Fixed `DefaultAloSenderResultSubscriber` to log negative acknowledgement at ERROR level
* [#305] Added static `create` methods to all `Alo*[Sender|Receiver]` types, and aliased existing `from` methods to `create`; Deprecated `AloKafkaReceiver::forValues`

# [0.26.5]
atleon `0.26.5` is a beta release containing updates outlined below

### Additions
* [#299] Add `GroupFlux::limitPerSecond` to allow cumulative rate limit across grouped sequences

# [0.26.4]
atleon `0.26.4` is a beta release containing updates outlined below

### Fixes
* [#295] Fixed type configuration in Protobuf deserializer

# [0.26.3]
atleon `0.26.3` is a beta release containing updates outlined below

### Fixes
* [#295] Protobuf Kafka deserialization can be used for distinct key and value types simultaneously

# [0.26.2]
atleon `0.26.2` is a beta release containing updates outlined below

### Additions
* [#292] "Native" (i.e. non-Atleon) properties can now be loaded from `KafkaConfig`

# [0.26.1]
atleon `0.26.1` is a beta release containing updates outlined below

### Additions
* [#282] `Alo` decoration order is now deterministic via `AloDecorator::order`

### Fixes
* [#287] In-flight error delegations are now canceled after upstream termination signal is received or sent
* [#289] Fixed generic parameter typing on KafkaConfigSource

# [0.26.0]
atleon `0.26.0` is a beta release containing updates outlined below

### Additions
* [#282] `Alo` decoration order is now deterministic via `AloDecorator::order`

### Fixes
* [#129] Revisited Spring Rest management for minor refactoring
* [#284] Dependency versions refreshed

# [0.25.1]
atleon `0.25.1` is a beta release containing updates outlined below

### Additions
* [#279] Added fluent `ErrorDelegator` API to be used with `Alo` error delegation

# [0.25.0]
atleon `0.25.0` is a beta release containing updates outlined below

### Additions
* [#273] `Alo` operations now support a publicly accessible `AloContext` through which metadata can be attached and propagated

### Fixes
* [#276] Removed unnecessary `MeteringAlo` decoration for metric gathering

# [0.24.3]
atleon `0.24.3` is a beta release containing updates outlined below

### Fixes
* [#271] `TracingAlo` now appropriately delegates contextual invocations to its delegate

# [0.24.2]
atleon `0.24.2` is a beta release containing updates outlined below

### Fixes
* [#269] ERROR tag is no longer set at all on successful span completion

# [0.24.1]
atleon `0.24.1` is a beta release containing updates outlined below

### Fixes
* [#266] Opentracing spans are now active in most operations on elements in AloFlux (when enabled)

# [0.24.0]
atleon `0.24.0` is a beta release containing updates outlined below

### Additions
* [#263] AloFlux now supports `doOnDiscard` for filtering operations

# [0.23.1]
atleon `0.23.1` is a beta release containing updates outlined below

### Fixes
* [#260] Fixed conversion of stream config names with consecutive capital characters to kebab-case stream names

# [0.23.0]
atleon `0.23.0` is a beta release containing updates outlined below

### Additions
* [#257] Allow configuration of `prefetch` on `suspendMap`, and `fairBackpressure` on `bufferTimeout`

# [0.22.0]
atleon `0.22.0` is a beta release containing updates outlined below

### Fixes
* [#252] Improved parity between RMQ and other message APIs (replace `new` with `create`)
* [#254] Fixed nullity in `AloFlux` kotlin `suspend` extension functions

# [0.21.0]
atleon `0.21.0` is a beta release containing updates outlined below

### Additions
* [#245] `KafkaConfigSource` now has `unnamed` static constructor
* [#249] `ResubscribingTransformer` now logs stream errors at ERROR level

### Removals
* [#247] `atleon-kafka-avro` and `atleon-kafka-avro-embedded` removed; Replacements are `atleon-schema-registry-confluent` and `atleon-schema-registry-confluent-avro`

# [0.20.1]
atleon `0.20.1` is a beta release containing updates outlined below

### Fixes
* [#243] RabbitMQ message timestamps populated with `new Date()` by default

# [0.20.0]
atleon `0.20.0` is a beta release containing updates outlined below

### Fixes
* [#239] `flatMapCollection` deprecated in favor of `flatMapIterable` (Reactor parity)
* [#240] Added several convenience methods for working with grouping to make it easier to define and convert to concurrent pipelines

# [0.19.3]
atleon `0.19.3` is a beta release containing updates outlined below

### Fixes
* [#232] `AloRabbitMQReceiver` now ensures `Alo` acknowledgement is idempotent
* [#234] Refactor `AcknowledgingPublisher` to use pure state machine, and remove synchronization for efficiency
* [#236] Activity Enforcement now uses System epoch millis rather than `Instant` to avert GC overhead

# [0.19.2]
atleon `0.19.2` is a beta release containing updates outlined below

### Fixes
* [#229] - Avoid acknowledging published Alo after upstream error and downstream acknowledgement

# [0.19.1]
atleon `0.19.1` is a beta release containing updates outlined below

### Fixes
* [#226] - `AcknowledgingPublisher` should not acknowledge source after error emission

# [0.19.0]
atleon `0.19.0` is a beta release containing updates outlined below

### Additions
* [#202] - Acknowledgement queuing (for log-based receiving) now supports "compaction"
* [#212] - Avro SerDes now support `avro.use.logical.type.converters`
* [#216] - Avro SerDes now support `avro.remove.java.properties`
* [#220] - Add `AloFlux::ofType`
* [#223] - Acknowledgement queue mode made configurable for `AloKafkaReceiver`

### Fixes
* [#208] - Re-completions of queued in-flight acknowledgements are now ignored
* [#214] - Avro SerDes now identify types with generic supertypes as themselves generic
* [#218] - Avro SerDes do not attempt to load reader schema when deserializing as generic data (records/maps)

# [0.18.1]
atleon `0.18.1` is a beta release containing updates outlined below

### Fixes
* [#195] - Guard against `null` data on Kafka deserialization for JSON and Protobuf
* [#208] - Setting of `AcknowledgementQueue.InFlight.error` made to be volatile and atomic
* `reactor-kafka` bumped to 1.3.18

# [0.18.0]
atleon `0.18.0` is a beta release containing updates outlined below

### Additions
* [#204] - Implemented fluent `Alo` error delegation; Supports use cases such as deadlettering

### Fixes
* Standardized `Config` creation convention(s)

# [0.17.1]
atleon `0.17.1` is a beta release containing updates outlined below

### Fixes
* [#200] - Loading (including auto-loading) of instances can be overridden to empty lists by providing `null` or empty string

# [0.17.0]
atleon `0.17.0` is a beta release containing updates outlined below

### Additions
* [#191] - Implemented export of metrics concerning `Alo` queueing
* [#192] - Refactored Avro and Confluent Schema Registry integration to make serialization with either/both available for all infrastructures
* [#195] - Added new modules and support for Protobuf and JSON (Jackson) serialization

### Removals
* [#189] - Removed dependency on `io.confluent:kafka-avro-serializer`

# [0.16.1]
atleon `0.16.1` is a beta release containing updates outlined below

### Fixes
* [#186] - Removed usage of `Void` type in Kotlin extensions; Replace `suspendConsume` with `suspendMap`

# [0.16.0]
atleon `0.16.0` is a beta release containing updates outlined below

### Additions
* [#183] - Added `atleon-kotlin` module with extension functions for coroutines and flows

# [0.15.3]
atleon `0.15.3` is a beta release containing updates outlined below

### Fixes
* [#180] - `AloFailureStrategy` is now applied on publishing of `Alo` (i.e. through `concatMap`, `flatMap`, etc.)

# [0.15.2]
atleon `0.15.2` is a beta release containing updates outlined below

### Fixes
* [#104] - Only query presence of span contexts once in Opentracing decoration
* [#177] - Remove `AloFlux` `groupBy` methods where cardinality is not explicitly provided

# [0.15.1]
atleon `0.15.1` is a beta release containing updates outlined below

### Additions
* [#169] - Implement consistent and configurable `AloFailureStrategy` for dealing with errors resulting from `Alo` processing
* [#176] - Indicate when `ReceivedRabbitMQMessage` is a redelivery

### Fixes
* [#167] - Make best effort to successfully emit errors when configured to do so in Receivers
* [#171] - Avoid unbounded resource usage in `SqsReceiver` by not marking "not-in-flight" until reception of terminal response
* [#172] - Encapsulate config for Kafka resources as `KafkaConfig`

# [0.15.0]
atleon `0.15.0` is a beta release containing updates outlined below

### Additions
* [#152] - Allow subscribing to Kafka topics that match a `Pattern`
* [#154] - Provide terminal `consume` operator on `AloFlux`
* [#156] - Nacknowledger behavior now configurable for Kafka

### Fixes
* [#153] - Avoid nacknowledging if error will be emitted anyway
* [#158] - Close RabbitMQ Receiver after every `AloFlux` termination
* [#162] - Always execute queued acknowledgements in order, regardless of positive vs. negative
* [#164] - Remove custom error handling in `AloRabbitMQSender`

# [0.14.2]
atleon `0.14.2` is a beta release containing updates outlined below

### Fixes
* [#149] - Extract raw type from parameterized stream config type

# [0.14.1]
atleon `0.14.1` is a beta release containing updates outlined below

### Fixes
* [#149] - Stream auto configuration now works with parameterized stream configs

# [0.14.0]
atleon `0.14.0` is a beta release containing updates outlined below

### Additions
* [#136], [#146] - Added `AloSignalListenerFactory` and Micrometer instrumentation for Alo pipeline throughput metering

### Fixes
* [#134] - Parameters used only by decorators have moved from consumed messages to configuration
* [#138] - Standardized observation (metrics, tracing) naming
* [#142] - No longer load `noOp` decorators when auto decorators explicitly configured, but none available
* [#144] - Upgrade Reactor to v3.5.3

# [0.13.0]
atleon `0.13.0` is a beta release containing updates outlined below

### Additions
* [#129] - Implemented annotation-based binding of `AloStream` and `AloStreamConfig` to Spring applications

### Fixes
* [#131] - Deprecated `BLACKLIST` and `WHITELIST` in favor of `BLOCKLIST` and `ALLOWLIST`
* Moved more documentation to [GitHub Wiki](../../wiki)

# [0.12.1]
atleon `0.12.1` is a beta release containing updates outlined below

### Fixes
* [#124] - Added `atleon-micrometer-auto` to bom

# [0.12.0]
atleon `0.12.0` is a beta release containing updates outlined below

### Additions
* [#122] - `ReceivedSqsMessage` now indicates the URL of the queue from which it came
* [#124] - `AloDecorator` implemented to add metrics for `Alo` throughput and processing duration

### Fixes
* [#121] - `AloRabbitMQReceiver` now produces `ReceivedRabbitMQMessage` which indicates the queue it came from

# [0.11.0]
atleon `0.11.0` is a beta release containing updates outlined below

### Additions
* [#114] - `AloRabbitMQReceiver` now supports `AcknowledgerFactory` pattern
* [#110] - Nullability and Non-Nullability annotation support added; Makes Kotlin experience better

### Fixes
* [#107] - `AloFactory` loading now centralized to `AloFactoryConfig`
* [#109] - ConfigLoading now avoids unnecessary parsing when config values are already the desired type
* [#112] - Environmentally loaded configs correctly sanitize environment variables
* [#115] - Deduplication concurrency defaults to infinity
* [#117] - Removed unnecessary use of custom Schedulers

# [0.10.1]
atleon `0.10.1` is a beta release containing updates outlined below

### Fixes
* [#104] - Link to active span context when available and its trace ID is equal to the extracted trace ID

# [0.10.0]
atleon `0.10.0` is a beta release containing updates outlined below

### Additions
* [#86] - Added integration with Opentracing

### Fixes
* [#97] - Default to "auto" loading through ServiceLoader when decorators are not explicitly configured
* [#89] - Make SNS+SQS message publishing instrumentation compatible with asynchronous message emission

# [0.9.1]
atleon `0.9.1` is a beta release containing updates outlined below

### Additions
* [#91] - Added ability for `Alo` implementations to distinguish fan-in propagation from regular propagation
* [#97] - Introduced `Alo` decoration pattern through `AloDecorator`

### Fixes
* [#94] - Added `DelegatingAlo` interface and used it to remove unnecessary `Alo::map` from `AloFlux.mapNotNull` and `AloFlux.mapPresent`

### Removals
* [#89] - Removed unused/unnecessary `SendInterceptor` patterns in Senders
* [#92] - Removed redundant implementations of `Alo`
* [#99] - Removed compile dependency on SLF4J from Micrometer module

# [0.9.0]
atleon `0.9.0` is a beta release containing updates outlined below

### Additions
* [#78] - Added new `Contextual` interface extended by `Alo`
* [#78] - Add `KafkaSendInterceptor`

### Fixes
* [#76] - Replace and deprecate `AloExtendedFlux` with `GroupFlux`
* [#81] - Isolate rate limiting on blocking-friendly Scheulder

# [0.8.3]
atleon `0.8.3` is a beta release containing updates outlined below

### Additions
* [#73] - All results produced from `Alo` Senders implement `SenderResult`

# [0.8.2]
atleon `0.8.2` is a beta release containing updates outlined below

### Fixes
* [#70] - `SqsReceiver::Poller` now simply implements `Subscriber`

# [0.8.1]
atleon `0.8.1` is a beta release containing updates outlined below

### Fixes
* [#67] - `AloKafkaReceiver` and `AloKafkaSender` no longer publish on custom Schedulers

# [0.8.0]
atleon `0.8.0` is a beta release containing updates outlined below

### Removals
* [#64] - Removed `AloMono`

### Fixes
* Rename `DrainableQueue` to `SerialQueue`
* Log warning when Alo items emitted in AloFlux are acknowledged by default

# [0.7.2]
atleon `0.7.2` is a beta release containing updates outlined below

### Additions
* [#59] - All Alo Senders now have single-message sending methods

### Fixes
* [#57] - SQS Message deletion is now non-blocking and synchronization-free
* [#61] - Added missing Javadoc for (most) Alo Senders and Receivers

# [0.7.1]
atleon `0.7.1` is a beta release containing updates outlined below

### Changes
* [#43] - SqsReceiver uses long polling by default

### Fixes
* [#43] - SqsReceiver.Poller sets onCancel before onRequest

# [0.7.0]
atleon '0.7.0' is a beta release containing updates outlined below

### Additions
* [#43] - Implemented integration with SQS. Messages can be sent to and received from SQS queues with at-least-once guarantee
* [#44] - Implemented integration with SNS. Messages can be sent to SNS topics with at-least-once guarantee
* [#48] - All AloSender implementations are now `Closeable`
* [#50] - Added Spring examples for SNS sending and SQS receiving

### Changes
* [#45] - `Configurable` interface moved from `rabbitmq` to `util` for reuse among all modules

# [0.6.0]
atleon '0.6.0' is a beta release containing updates outlined below

### Additions
* [#35] - Added RabbitMQ Route Initialization utilities
* [#36] - Added examples for intended usage of RabbitMQ in Spring applications

### Changes
* [#34] - Fixed type erasure of FloFlux subscribe methods that take Consumers
* [#37] - AloExtendedFlux no longer extends FluxOperator

# [0.5.0]

atleon '0.5.0' is a beta release containing updates outlined below

### Additions

* [#31] - Implement `AloFlux::mapNotNull` and `AloFlux::mapPresent`

# [0.4.0]

atleon '0.4.0' is a beta release containing updated outlined below

### Additions

* [#23] - Enable management of Streams when used with Spring
* [NO_ISSUE] - Add single-topic convenience methods to AloKafkaReceiver
* [#28] - Add `AloFlux::groupByNumberHash`

### Changes

* [#26] - AloStreamConfigs now have default naming

# [0.3.0]

atleon '0.3.0' is a beta release containing updates outlined below

### Additions

* Polling module that can be used to reactively define sources of data backed by periodic polling

# [0.2.0]

atleon `0.2.0` is a beta release containing updates outlined below

### Changes

* Kafka version bumped to 2.8.1
* Confluent version bumped to 6.2.2

# [0.0.1]

atleon `0.0.1` is a beta release. It is the first release of the library.
