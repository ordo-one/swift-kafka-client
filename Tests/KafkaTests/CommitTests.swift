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

final class CommitTests: XCTestCase {
    func testACommitReturnsWhenTheConsumerStops() async throws {
        let producer = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["test.mock.num.brokers": "1"],
            events: [],
            logger: .kafkaTest
        )
        defer { withExtendedLifetime(producer) {} }
        let cluster = try XCTUnwrap(producer.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, "topic", 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        rd_kafka_mock_group_initial_rebalance_delay_ms(cluster, 0)
        producer.withKafkaHandlePointer { kafkaHandle in
            let topic = rd_kafka_topic_new(kafkaHandle, "topic", nil)
            defer { rd_kafka_topic_destroy(topic) }
            var value: UInt8 = 1
            XCTAssertEqual(rd_kafka_produce(topic, 0, RD_KAFKA_MSG_F_COPY, &value, 1, nil, 0, nil), 0)
        }
        try await producer.flush(timeoutMilliseconds: 5000)

        let port = String(cString: rd_kafka_mock_cluster_bootstraps(cluster)).split(separator: ":").last.flatMap { Int($0) }
        var config = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "group", topics: ["topic"]),
            bootstrapBrokerAddresses: [.init(host: "127.0.0.1", port: try XCTUnwrap(port))]
        )
        config.isAutoCommitEnabled = false
        config.autoOffsetReset = .beginning
        let consumer = try KafkaConsumer(configuration: config, logger: .kafkaTest)
        let run = Task { try await consumer.run() }
        var messages = consumer.messages.makeAsyncIterator()
        let next = try await messages.next()
        let message = try XCTUnwrap(next)

        rd_kafka_mock_broker_set_rtt(cluster, -1, 500)
        let committed = expectation(description: "the commit returns")
        Task {
            try await consumer.commit(message)
            committed.fulfill()
        }
        run.cancel()
        await fulfillment(of: [committed], timeout: 10)
    }
}
