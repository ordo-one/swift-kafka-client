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

// Swift sees librdkafka through this one file: a build that already has the module does not notice a new header here.
#include "../librdkafka/src/rdkafka.h"
#include "../librdkafka/src/rdkafka_mock.h"

#ifdef __cplusplus
extern "C" {
#endif

/// Forgets who leads the partitions of the topic, so that the next offset lookup asks the cluster.
/// `rd_kafka_offsets_for_times` otherwise keeps asking the broker that it remembers, even one that is gone.
void swift_kafka_forget_leaders(rd_kafka_t *rk, const char *topic);

#ifdef __cplusplus
}
#endif
