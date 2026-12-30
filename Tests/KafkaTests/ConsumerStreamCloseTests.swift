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

/// librdkafka waits for the answer to a rebalance before it closes, also when the stream has polled it but not delivered it.
final class ConsumerStreamCloseTests: XCTestCase {
    func testClosingWithAnUndeliveredRevokeOfLostPartitions() async throws {
        let mock = try makeMockCluster()
        defer { withExtendedLifetime(mock) {} }
        let stream = try await KafkaConsumerStream(configuration: mock.configuration, logger: .kafkaTest)
        while let event = await stream.nextEvent() {
            if case .rebalance(.assign(_, let topics)) = event {
                try await stream.incrementalAssign(topics)
                break
            }
        }

        var error = RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID
        let heartbeat: Int16 = 12
        rd_kafka_mock_push_request_errors_array(mock.cluster, heartbeat, 1, &error)
        while try await stream.withKafkaHandlePointer({ rd_kafka_assignment_lost($0) }) == 0 {
            try await Task.sleep(for: .milliseconds(10))
        }
        try await Task.sleep(for: .milliseconds(300)) // the health status arrives, and the revoke

        try await pollWithoutDeliveringTheRebalance(stream)
        try await stream.close(timeout: .seconds(5))
    }

    func testClosingWithUndeliveredAssignments() async throws {
        let mock = try makeMockCluster()
        defer { withExtendedLifetime(mock) {} }
        // There is one partition, so one of them gets an empty assignment.
        let streams = [
            try await KafkaConsumerStream(configuration: mock.configuration, logger: .kafkaTest),
            try await KafkaConsumerStream(configuration: mock.configuration, logger: .kafkaTest),
        ]
        try await Task.sleep(for: .seconds(4)) // the mock cluster waits 3 s for members to join

        for stream in streams {
            try await pollWithoutDeliveringTheRebalance(stream)
        }
        for stream in streams {
            try await stream.close(timeout: .seconds(5))
        }
    }

    private func pollWithoutDeliveringTheRebalance(_ stream: KafkaConsumerStream) async throws {
        let event = await stream.nextEvent()
        guard case .healthStatus = event else {
            return XCTFail("\(String(describing: event))")
        }
    }

    private func makeMockCluster() throws -> (client: RDKafkaClient, cluster: OpaquePointer, configuration: KafkaConsumerConfiguration) {
        let client = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["test.mock.num.brokers": "1"],
            events: [],
            logger: .kafkaTest
        )
        let cluster = try XCTUnwrap(client.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, "topic", 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        let port = String(cString: rd_kafka_mock_cluster_bootstraps(cluster)).split(separator: ":").last.flatMap { Int($0) }
        var configuration = KafkaConsumerConfiguration(
            consumptionStrategy: .group(id: "group", topics: ["topic"]),
            bootstrapBrokerAddresses: [.init(host: "127.0.0.1", port: try XCTUnwrap(port))]
        )
        configuration.rebalanceStrategy = "cooperative-sticky"
        configuration.heartbeatInterval = .milliseconds(100)
        configuration.healthStatusInterval = .milliseconds(100)
        return (client, cluster, configuration)
    }
}
