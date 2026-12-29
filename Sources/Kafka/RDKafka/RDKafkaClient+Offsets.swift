import Crdkafka
import Foundation

/// Offset lookups that need no subscription: what another consumer group has committed and
/// where the partition currently ends. Together they give that group's lag as seen by the broker.
extension RDKafkaClient {
    /// Committed offsets for `group` on the given partitions. An entry's offset is
    /// `RD_KAFKA_OFFSET_INVALID` when the group has never committed to that partition.
    public func listConsumerGroupOffsets(
        group: String,
        topicPartitions: [(topic: String, partition: KafkaPartition)],
        timeout: Duration
    ) async throws -> [TopicPartition] {
        let list = RDKafkaTopicPartitionList(size: Int32(topicPartitions.count))
        for (topic, partition) in topicPartitions {
            list.add(topic: topic, partition: partition)
        }

        return try await performBlockingCall(queue: self.gcdQueue) {
            try self.withKafkaHandlePointer { kafkaHandle in
                let timeoutMs = Int32(max(timeout, .zero).inMilliseconds)

                let adminOptions = rd_kafka_AdminOptions_new(kafkaHandle, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS)
                defer { rd_kafka_AdminOptions_destroy(adminOptions) }

                let errorChars = UnsafeMutablePointer<CChar>.allocate(capacity: RDKafkaClient.stringSize)
                defer { errorChars.deallocate() }
                let optionsError = rd_kafka_AdminOptions_set_request_timeout(adminOptions, timeoutMs, errorChars, RDKafkaClient.stringSize)
                if optionsError != RD_KAFKA_RESP_ERR_NO_ERROR {
                    throw KafkaError.rdKafkaError(wrapping: optionsError, errorMessage: String(cString: errorChars))
                }

                let request = list.withListPointer { rd_kafka_ListConsumerGroupOffsets_new(group, $0) }
                defer { rd_kafka_ListConsumerGroupOffsets_destroy(request) }

                let resultQueue = rd_kafka_queue_new(kafkaHandle)
                defer { rd_kafka_queue_destroy(resultQueue) }

                var requests: [OpaquePointer?] = [request]
                requests.withUnsafeMutableBufferPointer {
                    rd_kafka_ListConsumerGroupOffsets(kafkaHandle, $0.baseAddress, 1, adminOptions, resultQueue)
                }

                guard let resultEvent = rd_kafka_queue_poll(resultQueue, timeoutMs) else {
                    throw KafkaError.rdKafkaError(errorMessage: "rd_kafka_queue_poll() timed out")
                }
                defer { rd_kafka_event_destroy(resultEvent) }

                let eventError = rd_kafka_event_error(resultEvent)
                if eventError != RD_KAFKA_RESP_ERR_NO_ERROR {
                    throw KafkaError.rdKafkaError(wrapping: eventError, errorMessage: String(cString: rd_kafka_event_error_string(resultEvent)))
                }

                var groupCount: size_t = 0
                guard let result = rd_kafka_event_ListConsumerGroupOffsets_result(resultEvent),
                      let groups = rd_kafka_ListConsumerGroupOffsets_result_groups(result, &groupCount),
                      groupCount == 1,
                      let groupResult = groups[0] else {
                    throw KafkaError.rdKafkaError(errorMessage: "ListConsumerGroupOffsets returned no group result")
                }

                if let groupError = rd_kafka_group_result_error(groupResult) {
                    throw KafkaError.rdKafkaError(
                        wrapping: rd_kafka_error_code(groupError),
                        errorMessage: String(cString: rd_kafka_error_string(groupError))
                    )
                }

                guard let partitions = rd_kafka_group_result_partitions(groupResult) else { return [] }
                return (0 ..< Int(partitions.pointee.cnt)).map { index in
                    let element = partitions.pointee.elems[index]
                    return TopicPartition(
                        String(cString: element.topic),
                        KafkaPartition(rawValue: Int(element.partition)),
                        KafkaOffset(rawValue: Int(element.offset))
                    )
                }
            }
        }
    }

    /// Low and high watermarks of one partition as the broker reports them now.
    /// - Parameter timeout: How long to wait in all, as in ``offsetsForTimes(topicPartitionList:timeout:)``.
    public func queryWatermarkOffsets(
        topic: String,
        partition: KafkaPartition,
        timeout: Duration
    ) async throws -> (low: KafkaOffset, high: KafkaOffset) {
        // Not `rd_kafka_query_watermark_offsets`, which can wait for a lost broker for twice its timeout.
        func offset(at position: Int32) async throws -> KafkaOffset {
            let list = RDKafkaTopicPartitionList()
            list.setOffset(topic: topic, partition: partition, offset: KafkaOffset(rawValue: Int(position)))
            let resolved = try await self.offsetsForTimes(topicPartitionList: list, timeout: timeout)
            return resolved.withListPointer { KafkaOffset(rawValue: Int($0.pointee.elems[0].offset)) }
        }
        async let low = offset(at: RD_KAFKA_OFFSET_BEGINNING)
        async let high = offset(at: RD_KAFKA_OFFSET_END)
        return try await (low, high)
    }

    /// Look up offsets by timestamp for the given partitions.
    /// - Parameter topicPartitionList: Each entry's offset must hold the target timestamp in milliseconds.
    /// - Parameter timeout: How long to wait in all. The brokers have half of it to answer, before the leaders are looked up
    ///   again for a second try.
    /// - Returns: The list with the earliest offset whose timestamp is at or after that value, or the end offset if none is
    ///   newer.
    /// - Throws: Also if only one of the partitions does not exist or has no leader.
    func offsetsForTimes(
        topicPartitionList: RDKafkaTopicPartitionList, timeout: Duration
    ) async throws -> RDKafkaTopicPartitionList {
        assert(timeout >= .zero, "Timeout must be positive")

        let deadline = ContinuousClock.now + timeout
        func resolve(within timeout: Duration) async throws -> RDKafkaTopicPartitionList {
            // A copy for each try, since the first one may have replaced some of the timestamps.
            let resolved = topicPartitionList.withListPointer { RDKafkaTopicPartitionList(from: $0) }
            let result = await performBlockingCall(queue: self.gcdQueue) {
                self.withKafkaHandlePointer { kafkaHandle in
                    resolved.withListPointer {
                        rd_kafka_offsets_for_times(kafkaHandle, $0, Int32(max(timeout, .zero).inMilliseconds))
                    }
                }
            }
            if result != RD_KAFKA_RESP_ERR_NO_ERROR {
                throw KafkaError.rdKafkaError(wrapping: result)
            }
            // Such a partition keeps its timestamp, which a caller would take for an offset.
            if let error = resolved.firstPartitionError {
                throw KafkaError.rdKafkaError(wrapping: error)
            }
            return resolved
        }

        do {
            return try await resolve(within: timeout / 2)
        } catch {
            self.logger.debug("Looking up the leaders again after a failed offset lookup: \(error)")
        }
        // librdkafka asks the leaders that it remembers, even one that is gone. A listing of all topics would replace them
        // too, but makes a subscribed consumer rejoin its group.
        for topic in Set((0..<topicPartitionList.count).compactMap({ topicPartitionList.getByIdx(idx: $0)?.topic })) {
            self.withKafkaHandlePointer { swift_kafka_forget_leaders($0, topic) }
        }
        return try await resolve(within: deadline - .now)
    }
}
