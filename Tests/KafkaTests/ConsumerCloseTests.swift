//===----------------------------------------------------------------------===//
//
// This source file is part of the swift-kafka-client open source project
//
// Copyright (c) 2026 Apple Inc. and the swift-kafka-client project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of swift-kafka-client project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Crdkafka
@_spi(Internal) @testable import Kafka
import Logging
import XCTest

final class ConsumerCloseTests: XCTestCase {
    /// librdkafka used to drop the requests that were still queued when the group ended.
    func testRequestsDuringACloseReturn() throws {
        for _ in 0..<10 {
            let client = try RDKafkaClient.makeClient(
                type: .consumer,
                configDictionary: ["group.id": "group"],
                events: [],
                logger: .kafkaTest,
                singleQueue: true
            )
            let requests = DispatchGroup()
            for _ in 0..<4 {
                DispatchQueue.global().async(group: requests) {
                    while !client.isConsumerClosed {
                        client.withKafkaHandlePointer { _ = rd_kafka_rebalance_protocol($0) }
                    }
                }
            }
            Thread.sleep(forTimeInterval: 0.02)
            try client.consumerClose()
            guard requests.wait(timeout: .now() + 20) == .success else {
                return XCTFail("A request got no answer")
            }
        }
    }

    /// The answer to the assignment lets librdkafka end the group, and leaves the revoke in the queue.
    func testUsingAConsumerWhoseGroupHasEnded() async throws {
        let producer = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["test.mock.num.brokers": "1"],
            events: [],
            logger: .kafkaTest
        )
        let cluster = try XCTUnwrap(producer.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, "topic", 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        rd_kafka_mock_group_initial_rebalance_delay_ms(cluster, 0)

        let consumer = try RDKafkaClient.makeClient(
            type: .consumer,
            configDictionary: [
                "bootstrap.servers": String(cString: rd_kafka_mock_cluster_bootstraps(cluster)),
                "group.id": "group",
                "partition.assignment.strategy": "cooperative-sticky",
            ],
            events: [.rebalance],
            logger: .kafkaTest,
            singleQueue: true
        )
        let subscription = RDKafkaTopicPartitionList()
        subscription.add(topic: "topic", partition: .unassigned)
        try consumer.subscribe(topicPartitionList: subscription)

        let assignment = Self.nextRebalance(of: consumer)
        guard case .assign(.cooperative, let topics) = assignment else {
            return XCTFail("\(String(describing: assignment))")
        }
        try consumer.consumerClose()
        try await consumer.incrementalAssign(topicPartitionList: topics.list)
        for _ in 0..<2000 where !consumer.isConsumerClosed {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertTrue(consumer.isConsumerClosed)

        let revoke = Self.nextRebalance(of: consumer)
        guard case .revoke(.none, _) = revoke else {
            return XCTFail("\(String(describing: revoke))")
        }
        do {
            try await consumer.withKafkaHandlePointer {
                try await producer.send(attempts: 1, offsets: topics.list, forConsumerKafkaHandle: $0, timeout: .seconds(1))
            }
            XCTFail("Offsets of a closed consumer were sent")
        } catch let error as KafkaError {
            XCTAssertEqual(error.code, .shutdown)
        }
    }

    private static func nextRebalance(of consumer: RDKafkaClient) -> RebalanceAction? {
        var events = [RDKafkaClient.KafkaEvent]()
        for _ in 0..<2000 {
            _ = consumer.eventPoll(events: &events, blockingFor: .milliseconds(10))
            for case .rebalance(let action) in events { return action }
        }
        return nil
    }
}
