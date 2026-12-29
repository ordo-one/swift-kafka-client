//===----------------------------------------------------------------------===//
//
// This source file is part of the swift-kafka-client open source project
//
// Copyright (c) 2022 Apple Inc. and the swift-kafka-client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of swift-kafka-client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Atomics
import Crdkafka
import struct Foundation.UUID
@testable import Kafka
@_spi(Internal) import Kafka
import NIOCore
import ServiceLifecycle
import XCTest
import Logging

// For testing locally on Mac, do the following:
//
// 1. Install Kafka and Zookeeper using homebrew
//
// https://medium.com/@Ankitthakur/apache-kafka-installation-on-mac-using-homebrew-a367cdefd273
//
// 2. Start Zookeeper & Kafka Server
//
// (Homebrew - Apple Silicon)
// zookeeper-server-start /opt/homebrew/etc/kafka/zookeeper.properties & kafka-server-start /opt/homebrew/etc/kafka/server.properties
//
// (Homebrew - Intel Mac)
// zookeeper-server-start /usr/local/etc/kafka/zookeeper.properties & kafka-server-start /usr/local/etc/kafka/server.properties

final class KafkaTests: XCTestCase {
    // Read environment variables to get information about the test Kafka server
    let kafkaHost: String = ProcessInfo.processInfo.environment["KAFKA_HOST"] ?? "linux"
    let kafkaPort: Int = .init(ProcessInfo.processInfo.environment["KAFKA_PORT"] ?? "9092")!
    var bootstrapBrokerAddress: KafkaConfiguration.BrokerAddress!
    var producerConfig: KafkaProducerConfiguration!
    var uniqueTestTopic: String!
    var uniqueTestTopic2: String!
    /// Number of partitions in `uniqueTestTopic2` (the shared multi-partition fixture).
    static let uniqueTestTopic2Partitions = 6
    /// Teardowns attempted by `testConsumerTeardownWithAbandonedStream`. High enough to give the
    /// race it hunts a wide margin, low enough to keep the test around three minutes.
    static let teardownIterations = 200

    override func setUpWithError() throws {
        self.bootstrapBrokerAddress = KafkaConfiguration.BrokerAddress(
            host: self.kafkaHost,
            port: self.kafkaPort
        )

        self.producerConfig = KafkaProducerConfiguration(bootstrapBrokerAddresses: [self.bootstrapBrokerAddress])
        self.producerConfig.broker.addressFamily = .v4

        self.uniqueTestTopic = try createUniqueTopic(partitions: 1)
        // `uniqueTestTopic2` is the shared multi-partition fixture (used by the rebalance
        // tests). Kept fresh & unique per test, and deleted in `tearDownWithError`.
        self.uniqueTestTopic2 = try createUniqueTopic(partitions: Int32(Self.uniqueTestTopic2Partitions))
    }

    override func tearDownWithError() throws {
        var basicConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "no-group", topics: []),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        basicConfig.broker.addressFamily = .v4

        // TODO: ok to block here? Problem: Tests may finish before topic is deleted
        let client = try RDKafkaClient.makeClient(
            type: .consumer,
            configDictionary: basicConfig.dictionary,
            events: [],
            logger: .kafkaTest
        )
        if let uniqueTestTopic {
            try client._deleteTopic(uniqueTestTopic, timeout: 10 * 1000)
        }
        if let uniqueTestTopic2 {
            try client._deleteTopic(uniqueTestTopic2, timeout: 10 * 1000)
        }

        self.bootstrapBrokerAddress = nil
        self.producerConfig = nil
        self.uniqueTestTopic = nil
    }

    func testProduceAndConsumeWithConsumerGroup() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "subscription-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer.messages {
                    consumedMessages.append(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].key!), consumedMessage.key)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].value!), consumedMessage.value)
                }
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    func testConsumeWithEventsSequence() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "events-sequence-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        // The initializer subscribes to the topics from `consumptionStrategy`.
        let consumerEvents = try await KafkaConsumerStream(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        // The events sequence is not a `Service`, so only the producer is run in the group.
        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task: drain the single events sequence, extracting records from `.fetch` events.
            group.addTask {
                // `KafkaConsumerStream.Message` is escapable: it keeps the fetch event it points
                // into alive, so the messages can be collected and read after the consume loop.
                var consumedMessages = [KafkaConsumerStream.Message]()

                consumeLoop: while let event = await consumerEvents.nextEvent() {
                    switch event {
                    case let .fetch(fetch):
                        consumedMessages.append(contentsOf: fetch)
                        if consumedMessages.count >= testMessages.count {
                            break consumeLoop
                        }
                    case .rebalance(let action):
                        // With `.rebalance` events enabled, librdkafka no longer assigns
                        // partitions automatically, so the caller must do it here (the default
                        // `range`/`roundrobin` assignors are eager).
                        switch action {
                        case let .assign(_, topics):
                            try await consumerEvents.assign(topics)
                        case .revoke, .error:
                            try await consumerEvents.unassignAll()
                        }
                    case .error(let error):
                        XCTFail("Unexpected error while consuming: \(error)")
                        break consumeLoop
                    default:
                        break // ignore .partitionEOF / health status / other events
                    }
                }

                // Commits the offsets and leaves the consumer group gracefully. The collected
                // messages stay readable afterwards — they own their fetch events.
                try await consumerEvents.close()

                XCTAssertEqual(testMessages.count, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].key!), consumedMessage.key)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].value!), consumedMessage.value)
                }
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    /// `close()` performs the librdkafka close handshake: it answers the final revoke, commits the
    /// offsets and leaves the group, so a replacement consumer gets the partitions without waiting
    /// for the session timeout.
    func testConsumerStreamClose() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        let groupID = UUID().uuidString
        func makeConfig() -> KafkaConsumerConfiguration {
            var config = KafkaConsumerConfiguration(
                consumptionStrategy: .group(id: groupID, topics: [self.uniqueTestTopic]),
                bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
            )
            config.autoOffsetReset = .beginning
            config.broker.addressFamily = .v4
            config.pollInterval = .milliseconds(10)
            return config
        }

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await serviceGroup.run()
            }

            try await Self.sendAndAcknowledgeMessages(
                producer: producer,
                events: events,
                messages: testMessages
            )

            let stream = try await KafkaConsumerStream(configuration: makeConfig(), logger: .kafkaTest)

            var consumedMessages = [KafkaConsumerStream.Message]()
            consumeLoop: while let event = await stream.nextEvent() {
                switch event {
                case let .fetch(fetch):
                    consumedMessages.append(contentsOf: fetch)
                    if consumedMessages.count >= testMessages.count {
                        break consumeLoop
                    }
                case .rebalance(let action):
                    switch action {
                    case let .assign(_, topics):
                        try await stream.assign(topics)
                    case .revoke, .error:
                        try await stream.unassignAll()
                    }
                case .error(let error):
                    XCTFail("Unexpected error while consuming: \(error)")
                    break consumeLoop
                default:
                    break
                }
            }

            try await stream.close()

            // A closed stream has no more events and refuses further assignment changes.
            let eventAfterClose = await stream.nextEvent()
            XCTAssertNil(eventAfterClose)
            do {
                try await stream.unassignAll()
                XCTFail("unassignAll() should throw on a closed stream")
            } catch {
                // Expected.
            }
            let closedPartitions = KafkaTopicList()
            closedPartitions.append(topic: .init(self.uniqueTestTopic, .init(rawValue: 0), .beginning))
            do {
                try await stream.pause(closedPartitions)
                XCTFail("pause() should throw on a closed stream")
            } catch {
                // Expected.
            }
            do {
                try await stream.resume(closedPartitions)
                XCTFail("resume() should throw on a closed stream")
            } catch {
                // Expected.
            }

            // Idempotent.
            try await stream.close()

            // The messages were collected before `close()` and are still readable: they own their
            // fetch events, which the close does not touch.
            XCTAssertEqual(testMessages.count, consumedMessages.count)
            for (index, consumedMessage) in consumedMessages.enumerated() {
                XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
                XCTAssertEqual(ByteBuffer(string: testMessages[index].key!), consumedMessage.key)
                XCTAssertEqual(ByteBuffer(string: testMessages[index].value!), consumedMessage.value)
            }
            // Release them before `stream` goes out of scope: a fetch event outliving the client
            // deadlocks `rd_kafka_destroy`, since `KafkaFetch` does not retain the client.
            consumedMessages.removeAll()

            // Proof that the group was really left: a replacement consumer in the same group is
            // assigned the partition right away. Had the first consumer just stopped polling, the
            // coordinator would still count it as a member and the new one would have to wait for
            // it to be evicted, which takes far longer than the deadline below.
            let assignedToReplacement = ManagedAtomic<Int>(0)
            let replacement = try await KafkaConsumerStream(configuration: makeConfig(), logger: .kafkaTest)
            let replacementTask = Task {
                while let event = await replacement.nextEvent() {
                    guard case let .rebalance(action) = event else {
                        continue
                    }
                    switch action {
                    case let .assign(_, topics):
                        try await replacement.assign(topics)
                        let count = topics.reduce(into: 0) { partial, _ in partial += 1 }
                        assignedToReplacement.wrappingIncrement(by: count, ordering: .relaxed)
                    case .revoke, .error:
                        try await replacement.unassignAll()
                    }
                }
                try await replacement.close()
            }

            let deadline = ContinuousClock().now.advanced(by: .seconds(15))
            while assignedToReplacement.load(ordering: .relaxed) == 0, ContinuousClock().now < deadline {
                try await Task.sleep(for: .milliseconds(100))
            }
            XCTAssertGreaterThan(
                assignedToReplacement.load(ordering: .relaxed),
                0,
                "a replacement consumer should be assigned the partition once the group was left gracefully"
            )
            replacementTask.cancel()
            try await replacementTask.value

            await serviceGroup.triggerGracefulShutdown()
        }
    }

    /// A paused partition delivers nothing new, even while records are produced to it; after
    /// `resume()` the stream picks up exactly where it stopped.
    func testConsumerStreamPauseResume() async throws {
        let firstBatch = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let secondBatch = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        // `_sendAndAcknowledgeMessages` iterates the producer's (unicast) event sequence, so each
        // batch gets its own producer.
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)
        let (producer2, events2) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var config = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(partitions: [
                .init(partition: .init(rawValue: 0), topic: self.uniqueTestTopic, offset: .beginning),
            ]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        config.autoOffsetReset = .beginning
        config.broker.addressFamily = .v4
        config.pollInterval = .milliseconds(10)

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, producer2], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await serviceGroup.run()
            }

            try await Self.sendAndAcknowledgeMessages(producer: producer, events: events, messages: firstBatch)

            let stream = try await KafkaConsumerStream(configuration: config, logger: .kafkaTest)

            var consumed = try await Self.consume(from: stream, count: firstBatch.count)
            XCTAssertEqual(firstBatch.count, consumed.count)

            let partitions = KafkaTopicList()
            partitions.append(topic: .init(self.uniqueTestTopic, .init(rawValue: 0), .beginning))
            try await stream.pause(partitions)

            try await Self.sendAndAcknowledgeMessages(producer: producer2, events: events2, messages: secondBatch)

            // Nothing may arrive while the partition is paused. The first batch was consumed in
            // full beforehand, so no record could have been buffered ahead of the pause.
            let whilePaused = await Self.collectMessages(from: stream, for: .seconds(2))
            XCTAssertEqual(0, whilePaused.count, "a paused partition must not deliver records")

            try await stream.resume(partitions)
            consumed.append(contentsOf: try await Self.consume(from: stream, count: secondBatch.count))

            try await stream.close()

            let expected = firstBatch + secondBatch
            XCTAssertEqual(expected.count, consumed.count)
            for (index, message) in consumed.enumerated() where index < expected.count {
                XCTAssertEqual(ByteBuffer(string: expected[index].key!), message.key)
                XCTAssertEqual(ByteBuffer(string: expected[index].value!), message.value)
            }
            // Release the messages before `stream`: a fetch event outliving the client deadlocks
            // `rd_kafka_destroy`.
            consumed.removeAll()

            await serviceGroup.triggerGracefulShutdown()
        }
    }

    /// librdkafka reports pause/resume failures per partition rather than through the return
    /// value; the wrapper must surface them.
    func testConsumerStreamPauseUnknownPartitionThrows() async throws {
        var config = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(partitions: [
                .init(partition: .init(rawValue: 0), topic: self.uniqueTestTopic, offset: .beginning),
            ]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        config.broker.addressFamily = .v4
        config.pollInterval = .milliseconds(10)

        let stream = try await KafkaConsumerStream(configuration: config, logger: .kafkaTest)

        // Must be a topic the client has never seen: for a known topic librdkafka silently adds
        // any partition number as a "desired" partition, so the lookup never fails.
        let unknown = KafkaTopicList()
        unknown.append(topic: .init("unknown-\(UUID().uuidString)", .init(rawValue: 0), .beginning))
        do {
            try await stream.pause(unknown)
            XCTFail("pausing an unknown partition should throw")
        } catch is KafkaError {
            // Expected.
        }
        do {
            try await stream.resume(unknown)
            XCTFail("resuming an unknown partition should throw")
        } catch is KafkaError {
            // Expected.
        }

        try await stream.close()
    }

    /// Assigning a partition again at another offset must drop the records already polled from the
    /// old position: the next record delivered is the one at the new offset.
    func testConsumerStreamReassignDropsPolledRecords() async throws {
        let messages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 1000)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var config = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(partitions: [
                .init(partition: .init(rawValue: 0), topic: self.uniqueTestTopic, offset: .beginning),
            ]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        config.broker.addressFamily = .v4
        config.pollInterval = .milliseconds(10)

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await serviceGroup.run()
            }

            try await Self.sendAndAcknowledgeMessages(producer: producer, events: events, messages: messages)

            let stream = try await KafkaConsumerStream(configuration: config, logger: .kafkaTest)
            // Let the consumer fetch ahead, so that the first poll buffers far more records than it
            // delivers.
            try await Task.sleep(for: .seconds(1))

            var first = try await Self.consume(from: stream, count: 1)
            XCTAssertEqual(first.first?.offset, KafkaOffset(rawValue: 0))
            first.removeAll()

            let reassignment = KafkaTopicList()
            reassignment.append(topic: .init(self.uniqueTestTopic, .init(rawValue: 0), .init(rawValue: 500)))
            try await stream.assign(reassignment)

            var next = try await Self.consume(from: stream, count: 1)
            XCTAssertEqual(next.first?.offset, KafkaOffset(rawValue: 500), "a record polled before the reassignment was delivered")
            // Release the messages before `stream`: a fetch event outliving the client deadlocks
            // `rd_kafka_destroy`.
            next.removeAll()

            try await stream.close()
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    /// Consume exactly `count` records from a stream whose partitions are assigned up front.
    private static func consume(
        from stream: KafkaConsumerStream,
        count: Int,
        timeout: Duration = .seconds(30)
    ) async throws -> [KafkaConsumerStream.Message] {
        let task = Task { () -> [KafkaConsumerStream.Message] in
            var messages = [KafkaConsumerStream.Message]()
            while messages.count < count, let event = await stream.nextEvent() {
                if case let .fetch(fetch) = event {
                    messages.append(contentsOf: fetch)
                }
            }
            return messages
        }
        let timeoutTask = Task {
            try await Task.sleep(for: timeout)
            task.cancel()
        }
        defer { timeoutTask.cancel() }
        let messages = await task.value
        if messages.count < count {
            XCTFail("timed out after \(timeout): consumed \(messages.count) of \(count) records")
        }
        return messages
    }

    /// Collect whatever records the stream delivers within `duration`.
    private static func collectMessages(
        from stream: KafkaConsumerStream,
        for duration: Duration
    ) async -> [KafkaConsumerStream.Message] {
        let task = Task { () -> [KafkaConsumerStream.Message] in
            var messages = [KafkaConsumerStream.Message]()
            while let event = await stream.nextEvent() {
                if case let .fetch(fetch) = event {
                    messages.append(contentsOf: fetch)
                }
            }
            return messages
        }
        try? await Task.sleep(for: duration)
        task.cancel()
        return await task.value
    }

    /// `close()` must complete even when the task calling it has already been cancelled — that is
    /// the usual shape, since cancellation is what ends the `nextEvent()` loop.
    func testConsumerStreamCloseInCancelledTask() async throws {
        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: UUID().uuidString, topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning
        consumerConfig.broker.addressFamily = .v4
        consumerConfig.pollInterval = .milliseconds(10)

        let stream = try await KafkaConsumerStream(configuration: consumerConfig, logger: .kafkaTest)

        let task = Task {
            while let event = await stream.nextEvent() {
                if case let .rebalance(action) = event {
                    switch action {
                    case let .assign(_, topics):
                        try await stream.assign(topics)
                    case .revoke, .error:
                        try await stream.unassignAll()
                    }
                }
            }
            // The loop ended because the task was cancelled; the close handshake still has to run
            // to completion here.
            try await stream.close()
        }

        // Give the consumer a moment to join the group so the close has real work to do.
        try await Task.sleep(for: .seconds(2))
        task.cancel()

        // Completes only if `close()` returned rather than being cut short by the cancellation.
        try await task.value
    }

    func testRebalanceWithEventsSequence() async throws {
        // `uniqueTestTopic2` is already created in `setUpWithError`.
        let expectedTotal = Self.uniqueTestTopic2Partitions
        let topic = self.uniqueTestTopic2!
        let brokerAddress = self.bootstrapBrokerAddress!

        // Both consumers share a group so the partitions get split between them, and use
        // the cooperative-sticky assignor so rebalances are incremental.
        let groupID = UUID().uuidString
        func makeConfig() -> KafkaConsumerConfiguration {
            var config = KafkaConsumerConfiguration(
                consumptionStrategy: .group(id: groupID, topics: [topic]),
                bootstrapBrokerAddresses: [brokerAddress]
            )
            config.autoOffsetReset = .beginning
            config.broker.addressFamily = .v4
            config.pollInterval = .milliseconds(10)
            config.rebalanceStrategy = "cooperative-sticky"
            // Emit librdkafka debug logs (delivered via `.log` events and forwarded to the
            // `.kafkaTest` logger, which is at `.debug` level). Focused on the group/rebalance
            // machinery; use `[.all]` for everything.

            // config.debugOptions = [.cgrp, .consumer, .broker]
            return config
        }

        // `ready`: consumer 1 owns all partitions (so consumer 2 only joins afterwards).
        // `consumer2HasPartitions`: consumer 2 received its share (so we can stop both).
        let (ready, readyContinuation) = AsyncStream<Void>.makeStream()
        let (consumer2HasPartitions, consumer2Continuation) = AsyncStream<Void>.makeStream()

        // Creating the sequence joins the group (the initializer subscribes to the topics in
        // the configuration), so consumer 2 is deliberately *not* created here — its task
        // creates it only after `ready`, which is what staggers the two joins. Consumer 1 lives in
        // this outer scope so that leaving the group is driven by its explicit `close()` rather
        // than by its task returning and deiniting the client.
        let consumer1Events = try await KafkaConsumerStream(configuration: makeConfig(), logger: .kafkaTest)

        // Each task returns `(consumerId, finalPartitionCount)`.
        let counts = try await withThrowingTaskGroup(of: (Int, Int).self) { group in
            // Consumer 1: joins alone → assigned ALL partitions. Once consumer 2 joins,
            // cooperative-sticky incrementally revokes some of them. Consumer 1 must keep
            // polling to drive the rebalance to completion, so it does not stop on its own —
            // it runs until the group is cancelled (once consumer 2 has its partitions) and
            // reports whatever it holds at that point.
            group.addTask {
                var assigned = 0
                while let event = await consumer1Events.nextEvent() {
                    switch event {
                    case .rebalance(let action):
                        // The caller owns partition (un)assignment (cooperative assignor).
                        switch action {
                        case let .assign(_, topics):
                            try await consumer1Events.incrementalAssign(topics)
                            assigned += topics.reduce(into: 0) { partial, _ in partial += 1 }
                            if assigned == expectedTotal {
                                // Now owns everything — let consumer 2 join.
                                readyContinuation.yield()
                                readyContinuation.finish()
                            }
                        case let .revoke(_, topics):
                            try await consumer1Events.incrementalUnassign(topics)
                            assigned -= topics.reduce(into: 0) { partial, _ in partial += 1 }
                        case .error:
                            try await consumer1Events.unassignAll()
                        }
                    case .error(let error):
                        XCTFail("consumer1 unexpected error: \(error)")
                        return (1, assigned)
                    default:
                        break // ignore .partitionEOF (empty topic) and other events
                    }
                }
                // Cancellation ended the loop; leave the group gracefully. Works from a cancelled
                // task, which is exactly the case here.
                try await consumer1Events.close()
                return (1, assigned)
            }

            // Consumer 2: starts only after consumer 1 owns all partitions, then joins and
            // is incrementally assigned a share. Signals once it holds some partitions, then
            // keeps polling (so consumer 1 stays balanced) until the group is cancelled.
            group.addTask {
                var iterator = ready.makeAsyncIterator()
                _ = await iterator.next()

                // Joins the group here, not at test start.
                let consumer2Events = try await KafkaConsumerStream(configuration: makeConfig(), logger: .kafkaTest)

                var assigned = 0
                var signaled = false
                while let event = await consumer2Events.nextEvent() {
                    switch event {
                    case .rebalance(let action):
                        switch action {
                        case let .assign(_, topics):
                            try await consumer2Events.incrementalAssign(topics)
                            assigned += topics.reduce(into: 0) { partial, _ in partial += 1 }
                            // Cooperative rebalance can deliver an empty initial assign before
                            // the partitions are freed; only signal once we actually own some.
                            if assigned > 0 && !signaled {
                                signaled = true
                                consumer2Continuation.yield()
                                consumer2Continuation.finish()
                            }
                        case let .revoke(_, topics):
                            try await consumer2Events.incrementalUnassign(topics)
                            assigned -= topics.reduce(into: 0) { partial, _ in partial += 1 }
                        case .error:
                            try await consumer2Events.unassignAll()
                        }
                    case .error(let error):
                        XCTFail("consumer2 unexpected error: \(error)")
                        return (2, assigned)
                    default:
                        break // ignore .partitionEOF (empty topic) and other events
                    }
                }
                try await consumer2Events.close()
                return (2, assigned)
            }

            // Once consumer 2 has its partitions the rebalance has settled; stop both
            // consumers (their sequences end on cancellation) and collect the final counts.
            var doneIterator = consumer2HasPartitions.makeAsyncIterator()
            _ = await doneIterator.next()
            group.cancelAll()

            var result = [Int: Int]()
            for try await (id, count) in group {
                result[id] = count
            }
            return result
        }

        let c1 = counts[1] ?? -1
        let c2 = counts[2] ?? -1
        // No even-split assumption: just verify every partition is still assigned exactly
        // once and that both consumers ended up with a share.
        XCTAssertGreaterThan(c1, 0, "consumer1 should keep some partitions after the rebalance")
        XCTAssertGreaterThan(c2, 0, "consumer2 should be assigned some partitions")
        XCTAssertEqual(c1 + c2, expectedTotal, "all partitions should remain assigned across the two consumers")
    }

    #if false
    func testTempNoConsumerGroupLeft() async throws {
        // resources-snapshots-dc-1

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(partitions: [
                .init(partition: .init(rawValue: 0), topic: "xxx-snapshots-dc-1", offset: .init(rawValue: 0))
            ]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4
        consumerConfig.isAutoCommitEnabled = false
        consumerConfig.debugOptions = [.all]

        let logger = {
            var logger = Logger(label: "test")
            logger.logLevel = .info
            return logger
        } ()
        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: logger
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [consumer], gracefulShutdownSignals: [.sigint, .sigterm], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                logger.info("Service task started")
                defer {
                    logger.info("Service task exited")
                }
                try await serviceGroup.run()
            }

            // Consumer Task
            group.addTask {
                logger.info("Consumer task started")
                defer {
                    logger.info("Consumer task exited")
                }

                for try await message in consumer.messages {
                    logger.info("\(message)")
//                    consumer.triggerGracefulShutdown()
//                    return
                }
            }

            try await group.waitForAll()

        }

    }

    func testProduceAndConsumeWithAssignedTopicPartition() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(partitions: [
                .init(partition: .init(rawValue: 0), topic: self.uniqueTestTopic, offset: .init(rawValue: 0))
            ]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )
        
        var cont: AsyncStream<KafkaConsumerMessage>.Continuation!
        let sequenceForAcks = AsyncStream<KafkaConsumerMessage>(
            bufferingPolicy: .bufferingOldest(1_000)) {
            continuation in
            cont = continuation
        }
        let continuation = cont


        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
//            group.addTask {
//                logger1.info("Task for consumer 1 started")
//                var consumedMessages = [KafkaConsumerMessage]()
//                for try await messageResult in consumer.messages {
//                    if !consumerConfig.enableAutoCommit {
//                        try await consumer.commitSync(messageResult)
//                    }
//                    guard case let message = messageResult else {
//                        continue
//                    }
//                    consumedMessages.append(message)
//                    if consumedMessages.count % max(testMessages.count / 10, 1) == 0 {
//                        logger1.info("Got \(consumedMessages.count) out of \(testMessages.count)")
//                    }
//
//                    if consumedMessages.count >= testMessages.count {
//                        break
//                    }
//                }
//
//                logger1.info("Task for consumer 1 finished, fetched \(consumedMessages.count)")
////                XCTAssertEqual(testMessages.count, consumedMessages.count)
////
////                for (index, consumedMessage) in consumedMessages.enumerated() {
////                    XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
////                    XCTAssertEqual(testMessages[index].key, consumedMessage.key)
////                    XCTAssertEqual(testMessages[index].value, consumedMessage.value)
////                }
//            }
//
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer.messages {
                    consumedMessages.append(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                    continuation?.yield(messageResult)
                    aa += 1
                    if aa % max(testMessages.count / 10, 1) == 0 {
                        logger2.info("Got \(aa) out of \(testMessages.count)")
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].key!), consumedMessage.key)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].value), consumedMessage.value)
                }
            }

//            try? await Task.sleep(for: .seconds(5))

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }
    #endif

    /// librdkafka refuses to close a consumer that raised a fatal error, such as a fenced static
    /// member, so a graceful shutdown must not wait for a close that never starts.
    func testGracefulShutdownAfterFatalError() async throws {
        let groupID = UUID().uuidString
        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: groupID, topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.broker.addressFamily = .v4
        consumerConfig.groupInstanceId = groupID + "_instance"
        consumerConfig.listenForRebalance = true

        let (consumer, events) = try KafkaConsumer.makeConsumerWithEvents(
            configuration: consumerConfig,
            logger: .kafkaTest
        )
        let (assigned, assignedContinuation) = AsyncStream<Void>.makeStream()
        let runTask = Task { try await consumer.run() }
        // Rebalance callbacks are served only while messages are polled.
        let messagesTask = Task { for try await _ in consumer.messages {} }
        let eventsTask = Task {
            // With rebalance events enabled, librdkafka waits for the application to answer each one.
            for try await event in events {
                guard case .rebalance(let action) = event else { continue }
                switch action {
                case .assign(.cooperative, let list):
                    try await consumer.incrementalAssign(list)
                    assignedContinuation.yield()
                case .assign(_, let list):
                    try await consumer.assign(list)
                    assignedContinuation.yield()
                case .revoke(.cooperative, let list), .error(.cooperative, let list, _):
                    try await consumer.incrementalUnassign(list)
                case .revoke, .error:
                    try await consumer.assign(nil)
                }
            }
        }

        let shutDown = await withTaskGroup(of: Bool.self) { group in
            group.addTask {
                var assignedIterator = assigned.makeAsyncIterator()
                await assignedIterator.next()
                try? await consumer.withKafkaHandlePointer { handle in
                    _ = rd_kafka_test_fatal_error(handle, RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID, "test")
                }
                consumer.triggerGracefulShutdown()

                _ = await runTask.result
                _ = await eventsTask.result
                _ = await messagesTask.result
                return true
            }
            group.addTask {
                try? await Task.sleep(for: .seconds(10))
                return false
            }
            let first = await group.next()!
            runTask.cancel()
            eventsTask.cancel()
            messagesTask.cancel()
            group.cancelAll()
            return first
        }
        XCTAssertTrue(shutDown, "Consumer did not shut down after a fatal error")
    }

    func testProduceAndConsumeWithScheduleCommit() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "commit-sync-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.isAutoCommitEnabled = false
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Consumer Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer.messages {
                    consumedMessages.append(message)
                    try consumer.scheduleCommit(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    func testProduceAndConsumeWithCommit() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "commit-sync-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.isAutoCommitEnabled = false
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Consumer Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer.messages {
                    consumedMessages.append(message)
                    try await consumer.commit(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    func testProduceAndConsumeWithMessageHeaders() async throws {
        let testMessages = Self.createTestMessages(
            topic: self.uniqueTestTopic,
            headers: [
                KafkaHeader(key: "some.header", value: ByteBuffer(string: "some-header-value")),
                KafkaHeader(key: "some.null.header", value: nil),
            ],
            count: 10
        )

        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "commit-sync-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.isAutoCommitEnabled = false
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await messageResult in consumer.messages {
                    guard case let message = messageResult else {
                        continue
                    }
                    consumedMessages.append(message)
                    try await consumer.commit(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[index].headers, consumedMessage.headers)
                }
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    func testProduceAndConsumeWithMessageTimestamp() async throws {
        var testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        // An hour in the past, so a timestamp the producer clock would have given cannot match.
        let baseTimestamp = Int64(Date().timeIntervalSince1970 * 1000) - 3_600_000
        for index in testMessages.indices {
            // Just under the next millisecond, so the test also checks that the time is rounded down.
            testMessages[index].timestamp = .milliseconds(baseTimestamp + Int64(index)) + .nanoseconds(999_999)
            // Odd messages also carry a header: a timestamp must take the variadic produce path with and without one.
            if index % 2 == 1 {
                testMessages[index].headers = [KafkaHeader(key: "some.header", value: ByteBuffer(string: "value"))]
            }
        }

        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "timestamp-test-group-id", topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
        consumerConfig.broker.addressFamily = .v4

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask { [testMessages] in
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask { [testMessages] in
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer.messages {
                    consumedMessages.append(message)

                    if consumedMessages.count >= testMessages.count {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count, consumedMessages.count)

                for (index, (testMessage, consumedMessage)) in zip(testMessages, consumedMessages).enumerated() {
                    let expected = Date(timeIntervalSince1970: TimeInterval(baseTimestamp + Int64(index)) / 1000.0)
                    XCTAssertEqual(consumedMessage.timestamp, .createTime(expected))
                    XCTAssertEqual(testMessage.headers, consumedMessage.headers)
                }
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    func testNoNewConsumerMessagesAfterGracefulShutdown() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 2)
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        let uniqueGroupID = UUID().uuidString

        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: uniqueGroupID,
                topics: [self.uniqueTestTopic]
            ),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Read topic from beginning

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer, consumer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Wait for Producer Task to complete
            try await group.next()

            // Verify that we receive the first message
            var consumerIterator = consumer.messages.makeAsyncIterator()

            let consumedMessage = try await consumerIterator.next()
            XCTAssertEqual(testMessages.first!.topic, consumedMessage!.topic)
            XCTAssertEqual(ByteBuffer(string: testMessages.first!.key!), consumedMessage!.key)
            XCTAssertEqual(ByteBuffer(string: testMessages.first!.value!), consumedMessage!.value)

            // Trigger a graceful shutdown
            await serviceGroup.triggerGracefulShutdown()

            // Wait to ensure the KafkaConsumer's shutdown handler has
            // been invoked.
            try await Task.sleep(for: .seconds(2))

            // We should not be able to read any new messages after the KafkaConsumer's
            // shutdown handler was invoked
            let stoppedConsumingMessage = try await consumerIterator.next()
            XCTAssertNil(stoppedConsumingMessage)
        }
    }

    func testCommittedOffsetsAreCorrect() async throws {
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
        let firstConsumerOffset = testMessages.count / 2
        let (producer, acks) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        // Important: both consumer must have the same group.id
        let uniqueGroupID = UUID().uuidString

        // MARK: First Consumer

        var consumer1Config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: uniqueGroupID,
                topics: [self.uniqueTestTopic]
            ),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumer1Config.autoOffsetReset = .beginning // Read topic from beginning
        consumer1Config.broker.addressFamily = .v4

        let consumer1 = try KafkaConsumer(
            configuration: consumer1Config,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration1 = ServiceGroupConfiguration(services: [producer, consumer1], logger: .kafkaTest)
        let serviceGroup1 = ServiceGroup(configuration: serviceGroupConfiguration1)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup1.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: acks,
                    messages: testMessages
                )
            }

            // First Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer1.messages {
                    consumedMessages.append(message)

                    // Only read first half of messages
                    if consumedMessages.count >= firstConsumerOffset {
                        break
                    }
                }

                XCTAssertEqual(firstConsumerOffset, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[index].topic, consumedMessage.topic)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].key!), consumedMessage.key)
                    XCTAssertEqual(ByteBuffer(string: testMessages[index].value!), consumedMessage.value)
                }
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            // Wait for a couple of more run loop iterations.
            // We do this to process the remaining 5 messages.
            // These messages shall be discarded and their offsets should not be committed.
            try await Task.sleep(for: .seconds(2))
            // Shutdown the serviceGroup
            await serviceGroup1.triggerGracefulShutdown()
        }

        // MARK: Second Consumer

        // The first consumer has now read the first half of the messages in the test topic.
        // This means our second consumer should be able to read the second
        // half of messages without any problems.

        var consumer2Config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: uniqueGroupID,
                topics: [self.uniqueTestTopic]
            ),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumer2Config.autoOffsetReset = .largest
        consumer2Config.broker.addressFamily = .v4

        let consumer2 = try KafkaConsumer(
            configuration: consumer2Config,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration2 = ServiceGroupConfiguration(services: [consumer2], logger: .kafkaTest)
        let serviceGroup2 = ServiceGroup(configuration: serviceGroupConfiguration2)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup2.run()
            }

            // Second Consumer Task
            group.addTask {
                var consumedMessages = [KafkaConsumerMessage]()
                for try await message in consumer2.messages {
                    consumedMessages.append(message)

                    // Read second half of messages
                    if consumedMessages.count >= (testMessages.count - firstConsumerOffset) {
                        break
                    }
                }

                XCTAssertEqual(testMessages.count - firstConsumerOffset, consumedMessages.count)

                for (index, consumedMessage) in consumedMessages.enumerated() {
                    XCTAssertEqual(testMessages[firstConsumerOffset + index].topic, consumedMessage.topic)
                    XCTAssertEqual(ByteBuffer(string: testMessages[firstConsumerOffset + index].key!), consumedMessage.key)
                    XCTAssertEqual(ByteBuffer(string: testMessages[firstConsumerOffset + index].value!), consumedMessage.value)
                }
            }

            // Wait for second Consumer Task to complete
            try await group.next()
            // Shutdown the serviceGroup
            await serviceGroup2.triggerGracefulShutdown()
        }
    }

    func testClusterIDIsTheSameForSeparateConsumers() async throws {
        var clusterIDs = [String]()
        for _ in 0..<2 {
            var consumerConfig = KafkaConsumerConfiguration(
                consumptionStrategy: .group(id: UUID().uuidString, topics: [self.uniqueTestTopic]),
                bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
            )
            consumerConfig.broker.addressFamily = .v4
            let consumer = try KafkaConsumer(configuration: consumerConfig, logger: .kafkaTest)
            clusterIDs.append(try await consumer.clusterID())
        }

        XCTAssertEqual(clusterIDs[0], clusterIDs[1])
    }

    func testPartitionForKey() async throws {
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        let numberOfPartitions = 6
        let expectedTopic = try createUniqueTopic(partitions: Int32(numberOfPartitions))
        let key = "key"

        let expectedPartition = producer.partitionForKey(key, in: expectedTopic, partitionCount: numberOfPartitions)
        XCTAssertNotNil(expectedPartition)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            let message = KafkaProducerMessage(
                topic: expectedTopic,
                key: key,
                value: "Hello, World!"
            )

            let messageID = try producer.send(message)

            var receivedDeliveryReports = Set<KafkaDeliveryReport>()

            for await event in events {
                switch event {
                case .deliveryReports(let deliveryReports):
                    for deliveryReport in deliveryReports {
                        receivedDeliveryReports.insert(deliveryReport)
                    }
                default:
                    break // Ignore any other events
                }

                if receivedDeliveryReports.count >= 1 {
                    break
                }
            }

            let receivedDeliveryReport = receivedDeliveryReports.first!
            XCTAssertEqual(messageID, receivedDeliveryReport.id)

            guard case .acknowledged(let receivedMessage) = receivedDeliveryReport.status else {
                XCTFail()
                return
            }

            XCTAssertEqual(expectedTopic, receivedMessage.topic)
            XCTAssertEqual(expectedPartition, receivedMessage.partition)
            XCTAssertEqual(ByteBuffer(string: message.key!), receivedMessage.key)
            XCTAssertEqual(ByteBuffer(string: message.value!), receivedMessage.value)

            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }
    
    func testTopicIDsChangeOnlyWhenTopicIsRecreated() async throws {
        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: UUID().uuidString, topics: [self.uniqueTestTopic]),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.broker.addressFamily = .v4
        let consumer = try KafkaConsumer(configuration: consumerConfig, logger: .kafkaTest)
        let topics: [String] = [self.uniqueTestTopic, self.uniqueTestTopic2]

        let created = try await consumer.topicIDs(for: topics)
        XCTAssertEqual(Set(created.keys), Set(topics))
        XCTAssertNotEqual(created[topics[0]], created[topics[1]])
        let unchanged = try await consumer.topicIDs(for: topics)
        XCTAssertEqual(unchanged, created)

        let client = try consumer.client()
        try client._deleteTopic(topics[0], timeout: 10 * 1000)
        // Brokers may apply a deletion or creation to their metadata only after acknowledging it.
        let unknownTopic = KafkaError.RDKafkaCode(rawValue: RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART.rawValue)
        try await Self.waitUntil {
            do {
                _ = try await consumer.topicIDs(for: topics)
                return false
            } catch let error as KafkaError {
                return error.rdKafkaCode == unknownTopic
            }
        }

        try client._createTopic(topicName: topics[0], partitions: 1, timeout: 10 * 1000)
        var recreated = [String: String]()
        try await Self.waitUntil {
            recreated = (try? await consumer.topicIDs(for: topics)) ?? [:]
            return !recreated.isEmpty
        }
        XCTAssertNotEqual(recreated[topics[0]], created[topics[0]])
        XCTAssertEqual(recreated[topics[1]], created[topics[1]])
    }

    func testPartitionEof() async throws {
        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)
        
        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }
            
            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }
            
            try await group.next()

            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
        
        var consumerConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: "test",
                topics: [self.uniqueTestTopic]
            ),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumerConfig.autoOffsetReset = .beginning // Read topic from beginning
        consumerConfig.broker.addressFamily = .v4
        consumerConfig.enablePartitionEof = true

        let consumer = try KafkaConsumer(
            configuration: consumerConfig,
            logger: .kafkaTest
        )
        
        let consumerServiceGroupConfiguration = ServiceGroupConfiguration(services: [consumer], logger: .kafkaTest)
        let consumerServiceGroup = ServiceGroup(configuration: consumerServiceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await consumerServiceGroup.run()
            }
            
            group.addTask {
                var messages = [KafkaConsumerMessage]()
                for try await record in consumer.messages {
                    guard !record.eof else {
                        break
                    }
                    messages.append(record)
                }
                XCTAssertEqual(messages.count, testMessages.count)
            }
            
            try await group.next()
            
            await consumerServiceGroup.triggerGracefulShutdown()
        }
    }

    func testDuplicatedMessagesOnRebalance() async throws {
        // `uniqueTestTopic2` is already created with 12 partitions in `setUpWithError`.
        let topic = self.uniqueTestTopic2!

        let numOfMessages: UInt = 1000
        let testMessages = Self.createTestMessages(topic: topic, count: numOfMessages)
        let (producer, acks) = try KafkaProducer.makeProducerWithEvents(configuration: producerConfig, logger: .kafkaTest)

        let producerServiceGroupConfiguration = ServiceGroupConfiguration(services: [producer], gracefulShutdownSignals: [.sigterm, .sigint], logger: .kafkaTest)
        let producerServiceGroup = ServiceGroup(configuration: producerServiceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await producerServiceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: acks,
                    messages: testMessages,
                    skipConsistencyCheck: true
                )
            }

            // Wait for Producer Task to complete
            try await group.next()
            // Shutdown the serviceGroup
            await producerServiceGroup.triggerGracefulShutdown()
        }

        // MARK: Consumer

        let uniqueGroupID = UUID().uuidString

        var consumer1Config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: uniqueGroupID,
                topics: [topic]
            ),
            bootstrapBrokerAddresses: [bootstrapBrokerAddress]
        )
        consumer1Config.autoOffsetReset = .beginning
        consumer1Config.broker.addressFamily = .v4
        consumer1Config.pollInterval = .milliseconds(1)
        consumer1Config.isAutoCommitEnabled = false

        let consumer1 = try KafkaConsumer(
            configuration: consumer1Config,
            logger: .kafkaTest
        )

        var consumer2Config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: uniqueGroupID,
                topics: [topic]
            ),
            bootstrapBrokerAddresses: [bootstrapBrokerAddress]
        )
        consumer2Config.autoOffsetReset = .beginning
        consumer2Config.broker.addressFamily = .v4
        consumer2Config.pollInterval = .milliseconds(1)
        consumer2Config.isAutoCommitEnabled = false

        let consumer2 = try KafkaConsumer(
            configuration: consumer2Config,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration1 = ServiceGroupConfiguration(services: [consumer1], gracefulShutdownSignals: [.sigterm, .sigint], logger: .kafkaTest)
        let serviceGroup1 = ServiceGroup(configuration: serviceGroupConfiguration1)

        let serviceGroupConfiguration2 = ServiceGroupConfiguration(services: [consumer2], gracefulShutdownSignals: [.sigterm, .sigint], logger: .kafkaTest)
        let serviceGroup2 = ServiceGroup(configuration: serviceGroupConfiguration2)

        let sharedCtr = ManagedAtomic(0)

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task for 1st consumer
            group.addTask {
                try await serviceGroup1.run()
            }
            // Run Task for 2nd consumer
            group.addTask {
                try await Task.sleep(for: .seconds(20)) // wait a bit that first consumer would form a queue
                try await serviceGroup2.run()
            }

            // First Consumer Task
            group.addTask {
                // 6 partitions
                for try await record in consumer1.messages {
                    sharedCtr.wrappingIncrement(ordering: .relaxed)

                    try consumer1.scheduleCommit(record) // commit time to time
                    try await Task.sleep(for: .milliseconds(100)) // don't read all messages before 2nd consumer
                }
            }

            // Second Consumer Task
            group.addTask {
                // 6 partitions
                for try await record in consumer2.messages {
                    sharedCtr.wrappingIncrement(ordering: .relaxed)

                    try consumer2.scheduleCommit(record) // commit time to time
                }
            }

            // Monitoring task
            group.addTask {
                while true {
                    let currentCtr = sharedCtr.load(ordering: .relaxed)
                    guard currentCtr >= numOfMessages else {
                        try await Task.sleep(for: .seconds(5)) // wait if new messages come here
                        continue
                    }
                    try await Task.sleep(for: .seconds(5)) // wait for extra messages
                    await serviceGroup1.triggerGracefulShutdown()
                    await serviceGroup2.triggerGracefulShutdown()
                    break
                }
            }

            try await group.next()
            try await group.next()
            try await group.next()

            // Wait for second Consumer Task to complete
            let totalCtr = sharedCtr.load(ordering: .relaxed)
            XCTAssertEqual(totalCtr, Int(numOfMessages))
        }
    }

    /// A consumer whose message stream is abandoned mid-partition has to keep tearing down.
    ///
    /// `rd_kafka_consumer_close_queue` forwards the group queue onto the queue the event loop
    /// polls, so records the application left queued arrive there as fetch events during the
    /// close. An event the loop drops without freeing pins the decompressed message-set buffer,
    /// every record in that batch holds a broker reference through it, and those references gate
    /// broker-thread exit — so `rd_kafka_destroy` joins a thread that can never finish and the
    /// teardown never returns.
    ///
    /// The records have to arrive compressed for that to bite, and the payload has to actually
    /// compress: librdkafka throws a compressed message set away and sends it uncompressed when
    /// compression did not shrink it, which skips the decompress path the broker reference is
    /// taken on. A payload of random bytes therefore never reproduces this, however many
    /// iterations it runs.
    ///
    /// The teardown is a race, but a lopsided one: without the fix this hangs within the first
    /// handful of teardowns, and the iteration count is generous only to keep the margin wide.
    ///
    /// A wedged teardown is not cancellable, so it is awaited with a deadline from a detached
    /// task — the test has to fail rather than hang the run, and the abandoned task stays blocked.
    func testConsumerTeardownWithAbandonedStream() async throws {
        let partitionCount = Self.uniqueTestTopic2Partitions
        // Resource-sized records: a fetch has to still be in flight, and a batch has to hold more
        // than the single record that gets read, when the stream is abandoned.
        let payload = String(repeating: "x", count: 256 * 1024)
        let messages = (0..<(partitionCount * 16)).map { index in
            KafkaProducerMessage(
                topic: self.uniqueTestTopic2!,
                partition: KafkaPartition(rawValue: index % partitionCount),
                key: "key",
                value: payload
            )
        }

        var producerConfig = self.producerConfig!
        producerConfig.compression = "lz4"
        let (producer, producerEvents) = try KafkaProducer.makeProducerWithEvents(
            configuration: producerConfig,
            logger: .kafkaTest
        )

        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        let assignment = (0..<partitionCount).map { partition in
            KafkaConsumerConfiguration.ConsumptionStrategy.TopicPartition(
                partition: KafkaPartition(rawValue: partition),
                topic: self.uniqueTestTopic2!,
                offset: KafkaOffset(rawValue: 0)
            )
        }
        let groupID = UUID().uuidString

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await serviceGroup.run()
            }

            try await Self.sendAndAcknowledgeMessages(
                producer: producer,
                events: producerEvents,
                messages: messages,
                skipConsistencyCheck: true
            )

            for iteration in 1...Self.teardownIterations {
                var consumerConfig = KafkaConsumerConfiguration(
                    consumptionStrategy: .partitions(groupID: groupID, partitions: assignment),
                    bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
                )
                consumerConfig.autoOffsetReset = .beginning
                consumerConfig.isAutoCommitEnabled = false
                consumerConfig.broker.addressFamily = .v4
                consumerConfig.pollInterval = .milliseconds(10)

                let (consumer, consumerEvents) = try KafkaConsumer.makeConsumerWithEvents(
                    configuration: consumerConfig,
                    logger: .kafkaTest
                )

                // Detached, because this is the task the teardown blocks: a structured child would
                // keep the enclosing group from ever returning.
                let running = Task.detached {
                    try await withThrowingTaskGroup(of: Void.self) { consumerGroup in
                        consumerGroup.addTask {
                            try await consumer.run()
                        }
                        consumerGroup.addTask {
                            for await _ in consumerEvents {}
                        }
                        try await consumerGroup.waitForAll()
                    }
                }

                // Abandon the stream on the first record, with the rest of the topic still queued.
                var read = 0
                for try await _ in consumer.messages {
                    read += 1
                    break
                }
                // A teardown with nothing left queued proves nothing, so an iteration that read
                // no record is a broken test rather than a passing one.
                XCTAssertEqual(read, 1, "Consumer \(iteration) read no record")

                let stopped = ManagedAtomic(false)
                Task.detached {
                    consumer.triggerGracefulShutdown()
                    _ = try? await running.value
                    stopped.store(true, ordering: .relaxed)
                }

                let deadline = ContinuousClock.now.advanced(by: .seconds(10))
                while !stopped.load(ordering: .relaxed), ContinuousClock.now < deadline {
                    try await Task.sleep(for: .milliseconds(20))
                }
                guard stopped.load(ordering: .relaxed) else {
                    XCTFail(
                        """
                        Consumer \(iteration) of \(Self.teardownIterations) did not tear down \
                        within 10s: rd_kafka_destroy is waiting on a broker thread that a leaked \
                        fetch event still holds a reference to.
                        """
                    )
                    await serviceGroup.triggerGracefulShutdown()
                    return
                }
            }

            await serviceGroup.triggerGracefulShutdown()
        }
    }

    /// The configured assignment points at the end of the partition and the caller's at its start,
    /// so the record that arrives also says whose assignment survived: waiting is only correct if
    /// the caller's assignment is applied after the configured one, never before it.
    func testAssignBeforeRunLoopStarts() async throws {
        let topic = self.uniqueTestTopic!
        let messages = Self.createTestMessages(topic: topic, count: 10)

        let (producer, producerEvents) = try KafkaProducer.makeProducerWithEvents(
            configuration: self.producerConfig,
            logger: .kafkaTest
        )
        let serviceGroupConfiguration = ServiceGroupConfiguration(services: [producer], logger: .kafkaTest)
        let serviceGroup = ServiceGroup(configuration: serviceGroupConfiguration)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                try await serviceGroup.run()
            }

            try await Self.sendAndAcknowledgeMessages(
                producer: producer,
                events: producerEvents,
                messages: messages
            )

            var consumerConfig = KafkaConsumerConfiguration(
                consumptionStrategy: .partitions(
                    groupID: UUID().uuidString,
                    partitions: [
                        .init(partition: KafkaPartition(rawValue: 0), topic: topic, offset: .end)
                    ]
                ),
                bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
            )
            consumerConfig.isAutoCommitEnabled = false
            consumerConfig.broker.addressFamily = .v4
            consumerConfig.pollInterval = .milliseconds(10)

            let (consumer, consumerEvents) = try KafkaConsumer.makeConsumerWithEvents(
                configuration: consumerConfig,
                logger: .kafkaTest
            )

            let fromStart = KafkaTopicList()
            fromStart.append(topic: .init(topic, KafkaPartition(rawValue: 0), .beginning))
            let assigning = Task {
                try await consumer.assign(fromStart)
            }
            // Long enough that the assignment is certainly waiting before anything starts the run
            // loop, which is what puts the test in the window this covers.
            try await Task.sleep(for: .milliseconds(200))

            let running = Task {
                try await withThrowingTaskGroup(of: Void.self) { consumerGroup in
                    consumerGroup.addTask {
                        try await consumer.run()
                    }
                    consumerGroup.addTask {
                        for await _ in consumerEvents {}
                    }
                    try await consumerGroup.waitForAll()
                }
            }

            try await assigning.value

            // Only the offset is kept: a retained message pins the response buffer, which pins a
            // broker reference, and `rd_kafka_destroy` waits for the broker thread to exit.
            var receivedOffset: KafkaOffset?
            for try await message in consumer.messages {
                receivedOffset = message.offset
                break
            }
            // Offset 0 is the caller's assignment; the configured one pointed at the end.
            XCTAssertEqual(receivedOffset, KafkaOffset(rawValue: 0))

            consumer.triggerGracefulShutdown()
            _ = try? await running.value
            await serviceGroup.triggerGracefulShutdown()
        }
    }

    // MARK: - Helpers

    func createUniqueTopic(partitions: Int32 = -1 /* default num for cluster */) throws -> String {
        // TODO: ok to block here? How to make setup async?

        var basicConfig = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "no-group", topics: []),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        basicConfig.broker.addressFamily = .v4

        let client = try RDKafkaClient.makeClient(
            type: .consumer,
            configDictionary: basicConfig.dictionary,
            events: [],
            logger: .kafkaTest
        )
        return try client._createUniqueTopic(partitions: partitions, timeout: 10 * 1000)
    }
    
    private static func waitUntil(_ condition: () async throws -> Bool) async throws {
        for _ in 0..<50 {
            if try await condition() { return }
            try await Task.sleep(for: .milliseconds(100))
        }
        XCTFail("Condition not met in time")
    }

    private static func createTestMessages(
        topic: String,
        headers: [KafkaHeader] = [],
        count: UInt
    ) -> [KafkaProducerMessage<String, String>] {
        return _createTestMessages(topic: topic, headers: headers, count: count)
    }

    private static func sendAndAcknowledgeMessages(
        producer: KafkaProducer,
        events: KafkaProducerEvents,
        messages: [KafkaProducerMessage<String, String>],
        skipConsistencyCheck: Bool = false
    ) async throws {
        return try await _sendAndAcknowledgeMessages(producer: producer, events: events, messages: messages, skipConsistencyCheck: skipConsistencyCheck)
    }
/*
    func testProduceAndConsumeWithTransaction() async throws {
        let testMessages = Self.createTestMessages(topic: uniqueTestTopic, count: 10)

        let (producer, events) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)

        let transactionConfigProducer = KafkaTransactionalProducerConfiguration(
            transactionalId: "1234",
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress])

        let transactionalProducer = try await KafkaTransactionalProducer(config: transactionConfigProducer, logger: .kafkaTest)

        let makeConsumerConfig = { (topic: String) -> KafkaConsumerConfiguration in
            var consumerConfig = KafkaConsumerConfiguration(
                consumptionStrategy: .group(id: "subscription-test-group-id", topics: [topic]),
                bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
            )
            consumerConfig.autoOffsetReset = .beginning // Always read topics from beginning
            consumerConfig.broker.addressFamily = .v4
            consumerConfig.isAutoCommitEnabled = false
            return consumerConfig
        }

        let consumer = try KafkaConsumer(
            configuration: makeConsumerConfig(uniqueTestTopic),
            logger: .kafkaTest
        )

        let consumerAfterTransaction = try KafkaConsumer(
            configuration: makeConsumerConfig(uniqueTestTopic2),
            logger: .kafkaTest
        )

        let serviceGroup = ServiceGroup(
            services: [
                producer,
                consumer,
                transactionalProducer,
                consumerAfterTransaction,
            ],
            configuration: ServiceGroupConfiguration(gracefulShutdownSignals: []),
            logger: .kafkaTest
        )

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup.run()
            }

            // Producer Task
            group.addTask {
                try await Self.sendAndAcknowledgeMessages(
                    producer: producer,
                    events: events,
                    messages: testMessages
                )
            }

            // Consumer Task
            group.addTask {
                var count = 0
                for try await messageResult in consumer.messages {
                    guard case let message = messageResult else {
                        continue
                    }
                    count += 1
                    try await transactionalProducer.withTransaction { transaction in
                        let newMessage = KafkaProducerMessage(
                            topic: self.uniqueTestTopic2,
                            value: message.value.description + "_updated"
                        )
                        try transaction.send(newMessage)
                        let partitionlist = RDKafkaTopicPartitionList()
                        partitionlist.setOffset(topic: self.uniqueTestTopic, partition: message.partition, offset: message.offset)
                        try await transaction.send(offsets: partitionlist, forConsumer: consumer)
                    }

                    if count >= testMessages.count {
                        break
                    }
                }
                print("Changed all messages \(count)")
            }

            group.addTask {
                var count = 0
                for try await messageAfterTransaction in consumerAfterTransaction.messages {
                    let value = messageAfterTransaction.value.getString(at: 0, length: messageAfterTransaction.value.readableBytes)
                    XCTAssert(value?.contains("_updated") ?? false)
                    count += 1
                    if count >= testMessages.count || Task.isCancelled {
                        break
                    }
                }
                XCTAssertEqual(count, testMessages.count)
            }

            // Wait for Producer Task and Consumer Task to complete
            try await group.next()
            try await group.next()
            try await group.next()

            // Shutdown the serviceGroup
            await serviceGroup.triggerGracefulShutdown()
        }
    }
    
    
    */
   #if false 
    func testOrdo() async throws {
//        let testMessages = Self.createTestMessages(topic: self.uniqueTestTopic, count: 10)
//        let firstConsumerOffset = testMessages.count / 2
//        let (producer, acks) = try KafkaProducer.makeProducerWithEvents(configuration: self.producerConfig, logger: .kafkaTest)
//
//        // Important: both consumer must have the same group.id
        let uniqueGroupID = UUID().uuidString

        // MARK: First Consumer
        var logger_ = Logger(label: "ordo")
        logger_.logLevel = .debug
        let logger = logger_
        
        logger.info("unique group id \(uniqueGroupID)")

//        let groupID = uniqueGroupID
        let groupID = "test_group_id_1"
        
        var consumer1Config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(
                id: groupID,
                topics: ["transactions-pending-dc-1"] //["transactions-snapshots-dc-1"]
            ),
            bootstrapBrokerAddresses: [self.bootstrapBrokerAddress]
        )
        consumer1Config.isAutoCommitEnabled = false
        consumer1Config.autoOffsetReset = .beginning // Read topic from beginning
        consumer1Config.broker.addressFamily = .v4
//        consumer1Config.debugOptions = [.all]
        consumer1Config.groupInstanceId = groupID + "_instance" //"transactions-pending-dc-1-test-instance-id"
        consumer1Config.statisticsInterval = .value(.milliseconds(250))
        

        let (consumer1, events) = try KafkaConsumer.makeConsumerWithEvents(
            configuration: consumer1Config,
            logger: logger
        )

        let serviceGroup1 = ServiceGroup(
            services: [consumer1],
            configuration: ServiceGroupConfiguration(gracefulShutdownSignals: []),
            logger: logger
        )

        try await withThrowingTaskGroup(of: Void.self) { group in
            // Run Task
            group.addTask {
                try await serviceGroup1.run()
            }

            // First Consumer Task
            group.addTask {
//                try consumer1.subscribeTopics(topics: ["transactions-pending-dc-1"])
                var count = 0
                var totalCount = 0
                var start = Date.now
                var partitions = [Bool]()
                for try await message in consumer1.messages {
                    if message.eof {
                        logger.info("Reached EOF for partition \(message.partition) and topic \(message.topic)! Read \(totalCount)")

                        while partitions.count <= message.partition.rawValue {
                            partitions.append(false)
                        }
                        partitions[message.partition.rawValue] = true
                        let res = partitions.first { $0 == false }
                        if partitions.count == 6 && res == nil {
                            break
                        }

                        continue
                    }
//                    logger.info("Got msg: \(message)")
                    try await consumer1.commitSync(message)
                    count += 1
                    totalCount += 1
                    let now = Date.now
                    if count > 100 && now > start {
                        let diff = -start.timeIntervalSinceNow
                        let rate = Double(count) / diff
                        logger.info("Rate is \(rate) for last \(diff)")
                        count = 0
                        start = now
                        try await consumer1.commitSync(message)
                    }
                }
                logger.info("Finally read \(totalCount)")
            }
            
            group.addTask {
                for try await event in events {
                    switch event {
                    case .statistics(let stat):
//                        logger.info("stats: \(stat)")
                        if let lag = stat.lag, lag == 0 {
                            logger.info("In sync with lag = 0 with stat \(stat)")
                            
//                            await serviceGroup1.triggerGracefulShutdown()
                            return
                        }
                        
                    default:
                        break
                    }
                }
            }
            
            try await group.next()
            
            await serviceGroup1.triggerGracefulShutdown()

        }
    }
#endif
}
