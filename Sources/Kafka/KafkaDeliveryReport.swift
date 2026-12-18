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

import Crdkafka

/// A delivery report for a message that was sent to the Kafka cluster.
public struct KafkaDeliveryReport: Sendable, Hashable {
    public enum Status: Sendable, Hashable {
        /// The message has been successfully acknowledged by the Kafka cluster.
        case acknowledged(message: KafkaAcknowledgedMessage)
        /// The message failed to be acknowledged by the Kafka cluster and encountered an error.
        case failure(KafkaError)
    }

    /// Whether the Kafka cluster stored the message, as librdkafka's `rd_kafka_message_status()` reports it.
    ///
    /// A failed message may still have been stored, for example when it timed out after it was sent to the broker,
    /// so ``Status/failure(_:)`` alone does not say whether the message is in the topic.
    public struct Persistence: Sendable, Hashable, CustomStringConvertible {
        private let rawValue: UInt8

        /// The message was never sent to the broker, or the broker refused it: retrying it cannot duplicate it.
        public static let notPersisted = Self(rawValue: 0)
        /// The message was sent to the broker, but its acknowledgement never arrived: retrying it may duplicate it.
        public static let possiblyPersisted = Self(rawValue: 1)
        /// The broker acknowledged that it wrote the message; only certain with `acks=all`.
        public static let persisted = Self(rawValue: 2)

        public var description: String {
            switch self {
            case .notPersisted: "notPersisted"
            case .persisted: "persisted"
            default: "possiblyPersisted"
            }
        }

        private init(rawValue: UInt8) {
            self.rawValue = rawValue
        }

        internal init(_ status: rd_kafka_msg_status_t) {
            // A status this version does not know is not taken as proof that a retry cannot duplicate the message.
            switch status {
            case RD_KAFKA_MSG_STATUS_NOT_PERSISTED: self = .notPersisted
            case RD_KAFKA_MSG_STATUS_PERSISTED: self = .persisted
            default: self = .possiblyPersisted
            }
        }
    }

    /// The ``Status`` of a Kafka producer message after attempting to send it.
    public var status: Status

    /// The unique identifier assigned by the ``KafkaProducer`` when the message was sent to Kafka.
    /// The same identifier is returned by ``KafkaProducer/send(_:)`` and can be used to correlate
    /// a sent message with a delivery report.
    public var id: KafkaProducerMessageID

    /// Whether the Kafka cluster stored the message.
    public var persistence: Persistence

    internal init?(messagePointer: UnsafePointer<rd_kafka_message_t>?) {
        guard let messagePointer else {
            return nil
        }

        self.id = KafkaProducerMessageID(rawValue: UInt(bitPattern: messagePointer.pointee._private))
        self.persistence = Persistence(rd_kafka_message_status(messagePointer))

        do {
            let message = try KafkaAcknowledgedMessage(messagePointer: messagePointer)
            self.status = .acknowledged(message: message)
        } catch {
            guard let error = error as? KafkaError else {
                fatalError("Caught error that is not of type \(KafkaError.self)")
            }
            self.status = .failure(error)
        }
    }
}
