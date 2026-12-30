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

final class TransactionTests: XCTestCase {
    func testOffsetsCanBeSentAfterAllBrokersWereAway() async throws {
        let producer = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["test.mock.num.brokers": "1", "transactional.id": "transactions"],
            events: [],
            logger: .kafkaTest
        )
        let cluster = try XCTUnwrap(producer.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, "topic", 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        let consumer = try RDKafkaClient.makeClient(
            type: .consumer,
            configDictionary: [
                "bootstrap.servers": String(cString: rd_kafka_mock_cluster_bootstraps(cluster)),
                "group.id": "group",
            ],
            events: [],
            logger: .kafkaTest
        )
        defer { withExtendedLifetime((producer, consumer)) {} }
        let sendOffsets = { @Sendable in
            let offsets = RDKafkaTopicPartitionList()
            offsets.setOffset(topic: "topic", partition: KafkaPartition(rawValue: 0), offset: KafkaOffset(rawValue: 1))
            try producer.beginTransaction()
            producer.withKafkaHandlePointer { kafkaHandle in
                let topic = rd_kafka_topic_new(kafkaHandle, "topic", nil)
                defer { rd_kafka_topic_destroy(topic) }
                var value: UInt8 = 1
                XCTAssertEqual(rd_kafka_produce(topic, 0, RD_KAFKA_MSG_F_COPY, &value, 1, nil, 0, nil), 0)
            }
            // The client has to be connected again, as each change of a connection restarts the request below.
            try await producer.flush(timeoutMilliseconds: 15_000)
            try await consumer.withKafkaHandlePointer {
                try await producer.send(attempts: 1, offsets: offsets, forConsumerKafkaHandle: $0, timeout: .seconds(5))
            }
            try await producer.commitTransaction(attempts: 1, timeout: .seconds(5))
        }
        try await producer.initTransactions(timeout: .seconds(5))
        try await sendOffsets()

        XCTAssertEqual(rd_kafka_mock_broker_set_down(cluster, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        try await Task.sleep(for: .seconds(2))
        XCTAssertEqual(rd_kafka_mock_broker_set_up(cluster, 1), RD_KAFKA_RESP_ERR_NO_ERROR)

        let sent = expectation(description: "the offsets are sent")
        Task {
            do {
                try await sendOffsets()
            } catch {
                XCTFail("\(error)")
            }
            sent.fulfill()
        }
        await fulfillment(of: [sent], timeout: 30)
    }
}
