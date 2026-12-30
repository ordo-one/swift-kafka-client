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

final class ConsumerShutdownTests: XCTestCase {
    func testShuttingDownTwice() async throws {
        let producer = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["test.mock.num.brokers": "1"],
            events: [],
            logger: .kafkaTest
        )
        defer { withExtendedLifetime(producer) {} }
        let cluster = try XCTUnwrap(producer.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, "topic", 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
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
        config.autoOffsetReset = .beginning
        let consumer = try KafkaConsumer(configuration: config, logger: .kafkaTest)
        let run = Task { try await consumer.run() }
        for try await _ in consumer.messages { break }

        rd_kafka_mock_broker_set_rtt(cluster, -1, 300) // the first shutdown is still going on at the second
        consumer.triggerGracefulShutdown()
        consumer.triggerGracefulShutdown()
        try await run.value
    }
}
