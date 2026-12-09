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

@testable import Kafka
import Testing

@Suite struct KafkaConsumerConfigurationTests {
    @Test func fetchLimitsAreLeftToLibrdkafkaByDefault() {
        let configuration = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(groupID: nil, partitions: []),
            bootstrapBrokerAddresses: []
        )
        let dictionary = configuration.dictionary
        #expect(dictionary["queued.max.messages.kbytes"] == nil)
        #expect(dictionary["fetch.max.bytes"] == nil)
        #expect(dictionary["max.partition.fetch.bytes"] == nil)
    }

    @Test func librdkafkaAcceptsFetchLimits() throws {
        var configuration = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(groupID: nil, partitions: []),
            bootstrapBrokerAddresses: []
        )
        configuration.maximumQueuedMessageKilobytes = 2048
        configuration.maximumFetchBytes = 4_194_304
        configuration.maximumPartitionFetchBytes = 524_288
        let dictionary = configuration.dictionary
        #expect(dictionary["queued.max.messages.kbytes"] == "2048")
        #expect(dictionary["fetch.max.bytes"] == "4194304")
        #expect(dictionary["max.partition.fetch.bytes"] == "524288")
        // librdkafka rejects an unknown key or a value out of its range when it makes the client.
        _ = try KafkaConsumer(configuration: configuration, logger: .kafkaTest)
    }

    @Test func librdkafkaRejectsFetchBytesBelowMessageSize() {
        var configuration = KafkaConsumerConfiguration(
            consumptionStrategy: .partitions(groupID: nil, partitions: []),
            bootstrapBrokerAddresses: []
        )
        configuration.maximumFetchBytes = configuration.message.maximumBytes - 1
        #expect(throws: KafkaError.self) {
            _ = try KafkaConsumer(configuration: configuration, logger: .kafkaTest)
        }
    }
}
