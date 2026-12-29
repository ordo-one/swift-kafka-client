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

final class OffsetLookupTests: XCTestCase {
    private let topic = "topic"
    private let logger = Logger(label: "kafka.test.offset-lookup")

    /// A client with a mock cluster of three brokers, whose topic has one record in partition 0 and none in partition 1.
    private func makeClient() async throws -> (client: RDKafkaClient, cluster: OpaquePointer) {
        let client = try RDKafkaClient.makeClient(
            type: .consumer,
            configDictionary: ["test.mock.num.brokers": "3", "group.id": "group"],
            events: [],
            logger: self.logger
        )
        let cluster = try XCTUnwrap(client.withKafkaHandlePointer { rd_kafka_handle_mock_cluster($0) })
        XCTAssertEqual(rd_kafka_mock_topic_create(cluster, self.topic, 2, 3), RD_KAFKA_RESP_ERR_NO_ERROR)
        self.setLeader(1, ofPartition: 0, in: cluster)
        self.setLeader(3, ofPartition: 1, in: cluster)

        // Another client, as a client keeps track of the leaders of a topic that it produces to.
        let producer = try RDKafkaClient.makeClient(
            type: .producer,
            configDictionary: ["bootstrap.servers": String(cString: rd_kafka_mock_cluster_bootstraps(cluster))],
            events: [],
            logger: self.logger
        )
        producer.withKafkaHandlePointer { kafkaHandle in
            let topicHandle = rd_kafka_topic_new(kafkaHandle, self.topic, nil)
            defer { rd_kafka_topic_destroy(topicHandle) }
            XCTAssertEqual(rd_kafka_produce(topicHandle, 0, RD_KAFKA_MSG_F_COPY, nil, 0, nil, 0, nil), 0)
        }
        try await producer.flush(timeoutMilliseconds: 5000)
        return (client, cluster)
    }

    private func setLeader(_ broker: Int32, ofPartition partition: Int32, in cluster: OpaquePointer) {
        XCTAssertEqual(rd_kafka_mock_partition_set_leader(cluster, self.topic, partition, broker), RD_KAFKA_RESP_ERR_NO_ERROR)
    }

    /// The ends of the partitions, looked up as the offsets of a time.
    private func ends(ofPartitions partitions: [Int], _ client: RDKafkaClient) async throws -> [Int] {
        let list = RDKafkaTopicPartitionList()
        for partition in partitions {
            let end = KafkaOffset(rawValue: Int(RD_KAFKA_OFFSET_END))
            list.setOffset(topic: self.topic, partition: KafkaPartition(rawValue: partition), offset: end)
        }
        let resolved = try await client.offsetsForTimes(topicPartitionList: list, timeout: .seconds(4))
        return partitions.indices.compactMap { resolved.getByIdx(idx: $0)?.offset.rawValue }
    }

    private func checkWatermarks(_ client: RDKafkaClient) async throws {
        let watermarks = try await client.queryWatermarkOffsets(
            topic: self.topic, partition: KafkaPartition(rawValue: 0), timeout: .seconds(4)
        )
        XCTAssertEqual(watermarks.low, KafkaOffset(rawValue: 0))
        XCTAssertEqual(watermarks.high, KafkaOffset(rawValue: 1))
    }

    private func checkEnds(_ client: RDKafkaClient) async throws {
        let ends = try await self.ends(ofPartitions: [0, 1], client)
        XCTAssertEqual(ends, [1, 0])
    }

    /// The client remembers the leader from a first lookup, and the partition gets another one before the second.
    private func lookUpAfterLeaderChange(
        oldLeaderIsLost: Bool,
        _ lookup: (RDKafkaClient) async throws -> Void
    ) async throws {
        let (client, cluster) = try await self.makeClient()
        try await lookup(client)

        self.setLeader(2, ofPartition: 0, in: cluster)
        if oldLeaderIsLost {
            XCTAssertEqual(rd_kafka_mock_broker_set_down(cluster, 1), RD_KAFKA_RESP_ERR_NO_ERROR)
        }
        try await lookup(client)
    }

    func testWatermarksAfterTheLeaderIsLost() async throws {
        try await self.lookUpAfterLeaderChange(oldLeaderIsLost: true, self.checkWatermarks)
    }

    func testWatermarksAfterTheLeaderMoved() async throws {
        try await self.lookUpAfterLeaderChange(oldLeaderIsLost: false, self.checkWatermarks)
    }

    func testOffsetsForTimesAfterTheLeaderIsLost() async throws {
        try await self.lookUpAfterLeaderChange(oldLeaderIsLost: true, self.checkEnds)
    }

    func testOffsetsForTimesAfterTheLeaderMoved() async throws {
        try await self.lookUpAfterLeaderChange(oldLeaderIsLost: false, self.checkEnds)
    }

    /// The lookup finds the other partition, and leaves this one its timestamp.
    func testAPartitionWithoutALeaderFailsTheLookup() async throws {
        let (client, cluster) = try await self.makeClient()
        self.setLeader(-1, ofPartition: 0, in: cluster)
        do {
            let ends = try await self.ends(ofPartitions: [0, 1], client)
            XCTFail("\(ends)")
        } catch let error as KafkaError {
            XCTAssertEqual(error.rdKafkaCode?.rawValue, RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE.rawValue)
        }
    }

    func testAFailedLookupLeavesTheConsumerInItsGroup() async throws {
        let (client, cluster) = try await self.makeClient()
        let subscription = RDKafkaTopicPartitionList()
        subscription.add(topic: self.topic, partition: KafkaPartition(rawValue: Int(RD_KAFKA_PARTITION_UA)))
        try client.subscribe(topicPartitionList: subscription)
        var assigned: Int32 = 0
        for _ in 0..<400 where assigned == 0 {
            _ = try client.consumerPoll(for: 50)
            client.withKafkaHandlePointer { kafkaHandle in
                var assignment: UnsafeMutablePointer<rd_kafka_topic_partition_list_t>?
                rd_kafka_assignment(kafkaHandle, &assignment)
                assigned = assignment?.pointee.cnt ?? 0
                assignment.map { rd_kafka_topic_partition_list_destroy($0) }
            }
        }
        XCTAssertEqual(assigned, 2)

        rd_kafka_mock_start_request_tracking(cluster)
        defer { rd_kafka_mock_stop_request_tracking(cluster) }
        do {
            _ = try await self.ends(ofPartitions: [2], client)
            XCTFail("The topic has two partitions")
        } catch {}
        for _ in 0..<20 {
            _ = try client.consumerPoll(for: 50)
        }

        var count = 0
        let requests = try XCTUnwrap(rd_kafka_mock_get_requests(cluster, &count))
        let joinGroupKey: Int16 = 11
        XCTAssertFalse((0..<count).contains { rd_kafka_mock_request_api_key(requests[$0]) == joinGroupKey })
        (0..<count).forEach { rd_kafka_mock_request_destroy(requests[$0]) }
        free(requests)
    }
}
