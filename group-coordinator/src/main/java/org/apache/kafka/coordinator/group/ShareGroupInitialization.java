/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.coordinator.group;

import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateParameters;
import org.apache.kafka.server.share.persister.InitializeShareGroupStateResult;

import java.util.HashMap;
import java.util.Map;

/** the persister request and the partition incarnations it was prepared for. */
record ShareGroupInitialization(
    InitializeShareGroupStateParameters request,
    Map<TopicIdPartition, Integer> startLeaderEpochs
) {
    ShareGroupInitialization {
        startLeaderEpochs = Map.copyOf(startLeaderEpochs);
    }

    static ShareGroupInitialization capture(InitializeShareGroupStateParameters request, CoordinatorMetadataImage image) {
        Map<TopicIdPartition, Integer> epochs = new HashMap<>();
        for (var topicData : request.groupTopicPartitionData().topicsData()) {
            var topicMetadata = image.topicMetadata(topicData.topicId()).orElseThrow();
            for (var partition : topicData.partitions()) {
                var id = new TopicIdPartition(topicData.topicId(), partition.partition());
                epochs.put(id, topicMetadata.partitionStartLeaderEpoch(id.partitionId()));
            }
        }
        return new ShareGroupInitialization(request, epochs);
    }

    Map<TopicIdPartition, Integer> completedPartitions(InitializeShareGroupStateResult result) {
        Map<TopicIdPartition, Integer> completed = new HashMap<>();
        for (var topic : result.topicsData()) {
            for (var partition : topic.partitions()) {
                var id = new TopicIdPartition(topic.topicId(), partition.partition());
                Integer epoch = startLeaderEpochs.get(id);
                if (epoch != null) {
                    completed.put(id, epoch);
                }
            }
        }
        return completed;
    }
}
