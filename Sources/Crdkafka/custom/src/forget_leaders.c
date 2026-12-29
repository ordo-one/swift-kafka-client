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

#include "rdkafka_int.h"
#include "rdkafka_metadata.h"
#include "../../include/rdkafka.h"

void swift_kafka_forget_leaders(rd_kafka_t *rk, const char *topic) {
        rd_kafka_wrlock(rk);
        rd_kafka_metadata_cache_delete_by_name(rk, topic);
        rd_kafka_wrunlock(rk);
}
