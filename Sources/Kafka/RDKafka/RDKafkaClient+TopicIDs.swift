import Crdkafka
import Foundation

extension RDKafkaClient {
    func topicIDs(for topics: [String], timeout: Duration) async throws -> [String: String] {
        try await performBlockingCall(queue: self.gcdQueue) {
            try self.withKafkaHandlePointer { kafkaHandle in
                // librdkafka rejects admin request timeouts above one hour.
                let timeoutMs = Int32(min(max(timeout, .zero), .seconds(3600)).inMilliseconds)

                let adminOptions = rd_kafka_AdminOptions_new(kafkaHandle, RD_KAFKA_ADMIN_OP_DESCRIBETOPICS)
                defer { rd_kafka_AdminOptions_destroy(adminOptions) }

                let errorChars = UnsafeMutablePointer<CChar>.allocate(capacity: RDKafkaClient.stringSize)
                defer { errorChars.deallocate() }
                let optionsError = rd_kafka_AdminOptions_set_request_timeout(adminOptions, timeoutMs, errorChars, RDKafkaClient.stringSize)
                if optionsError != RD_KAFKA_RESP_ERR_NO_ERROR {
                    throw KafkaError.rdKafkaError(wrapping: optionsError, errorMessage: String(cString: errorChars))
                }

                let names = topics.map { strdup($0) }
                defer { names.forEach { free($0) } }
                var namePointers = names.map { UnsafePointer($0) }
                let collection = rd_kafka_TopicCollection_of_topic_names(&namePointers, namePointers.count)
                defer { rd_kafka_TopicCollection_destroy(collection) }

                let resultQueue = rd_kafka_queue_new(kafkaHandle)
                defer { rd_kafka_queue_destroy(resultQueue) }

                rd_kafka_DescribeTopics(kafkaHandle, collection, adminOptions, resultQueue)

                guard let resultEvent = rd_kafka_queue_poll(resultQueue, timeoutMs) else {
                    throw KafkaError.rdKafkaError(errorMessage: "rd_kafka_queue_poll() timed out")
                }
                defer { rd_kafka_event_destroy(resultEvent) }

                let eventError = rd_kafka_event_error(resultEvent)
                if eventError != RD_KAFKA_RESP_ERR_NO_ERROR {
                    throw KafkaError.rdKafkaError(wrapping: eventError, errorMessage: String(cString: rd_kafka_event_error_string(resultEvent)))
                }

                var count: size_t = 0
                let descriptions = rd_kafka_event_DescribeTopics_result(resultEvent)
                    .flatMap { rd_kafka_DescribeTopics_result_topics($0, &count) }

                var topicIDs = [String: String]()
                for index in 0 ..< Int(count) {
                    guard let description = descriptions?[index] else { continue }
                    let topic = String(cString: rd_kafka_TopicDescription_name(description))

                    if let error = rd_kafka_TopicDescription_error(description), rd_kafka_error_code(error) != RD_KAFKA_RESP_ERR_NO_ERROR {
                        throw KafkaError.rdKafkaError(
                            wrapping: rd_kafka_error_code(error),
                            errorMessage: "Topic '\(topic)': \(String(cString: rd_kafka_error_string(error)))"
                        )
                    }

                    // Only zero from Metadata v10 on: for older brokers librdkafka leaves the ID uninitialized.
                    guard let id = rd_kafka_TopicDescription_topic_id(description),
                          rd_kafka_Uuid_most_significant_bits(id) != 0 || rd_kafka_Uuid_least_significant_bits(id) != 0,
                          let base64 = rd_kafka_Uuid_base64str(id) else {
                        throw KafkaError.rdKafkaError(errorMessage: "The broker reported no ID for topic '\(topic)'")
                    }
                    topicIDs[topic] = String(cString: base64)
                }

                if let missing = topics.first(where: { topicIDs[$0] == nil }) {
                    throw KafkaError.rdKafkaError(errorMessage: "The broker did not describe topic '\(missing)'")
                }
                return topicIDs
            }
        }
    }
}
