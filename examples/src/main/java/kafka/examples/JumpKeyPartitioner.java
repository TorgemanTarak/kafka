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
package kafka.examples;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.util.Map;

/** opt-in partitioner for serialized keys and a dense active prefix of partition ids. */
public final class JumpKeyPartitioner implements Partitioner {
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        Integer count = cluster.partitionCountForTopic(topic);
        if (count == null)
            throw new IllegalArgumentException("Missing partition metadata for " + topic);
        return partitionForKey(keyBytes, count);
    }

    static int partitionForKey(byte[] keyBytes, int count) {
        if (keyBytes == null || count < 1)
            throw new IllegalArgumentException("Jump routing requires serialized key bytes and a positive partition count");
        // zero-extend kafka's 32-bit murmur2 of the exact serialized key bytes.
        long state = Integer.toUnsignedLong(Utils.murmur2(keyBytes));
        long candidate = 0;
        int bucket;
        do {
            bucket = (int) candidate;
            // unsigned 64-bit lcg from lamping and veach (overflow is intentional).
            state = state * 2862933555777941757L + 1;
            candidate = ((bucket + 1L) << 31) / ((state >>> 33) + 1);
        } while (candidate < count);
        return bucket;
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public void close() {
    }
}
