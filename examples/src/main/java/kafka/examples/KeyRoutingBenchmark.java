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

import org.apache.kafka.common.utils.Utils;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Locale;

/** deterministic movement and distribution experiment. no brokers required. */
public final class KeyRoutingBenchmark {
    public static void main(String[] args) {
        if (args.length != 3)
            throw new IllegalArgumentException("Usage: KeyRoutingBenchmark <from-count> <to-count> <key-count>");
        int from = Integer.parseInt(args[0]);
        int to = Integer.parseInt(args[1]);
        int keys = Integer.parseInt(args[2]);
        if (from < 1 || to < 1 || keys < 1)
            throw new IllegalArgumentException("Counts must be positive");

        int[] oldModulo = new int[from];
        int[] newModulo = new int[to];
        int[] oldJump = new int[from];
        int[] newJump = new int[to];
        int moduloMoved = 0;
        int jumpMoved = 0;
        int switchMoved = 0;
        ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
        for (int i = 0; i < keys; i++) {
            buffer.putLong(0, i);
            byte[] bytes = buffer.array();
            int hash = Utils.toPositive(Utils.murmur2(bytes));
            int m1 = hash % from;
            int m2 = hash % to;
            int j1 = JumpKeyPartitioner.partitionForKey(bytes, from);
            int j2 = JumpKeyPartitioner.partitionForKey(bytes, to);
            oldModulo[m1]++;
            newModulo[m2]++;
            oldJump[j1]++;
            newJump[j2]++;
            if (m1 != m2)
                moduloMoved++;
            if (m1 != j1)
                switchMoved++;
            if (j1 != j2) {
                if (j1 < to && j2 < from)
                    throw new AssertionError("Jump moved key " + i + " between surviving partitions");
                jumpMoved++;
            }
        }

        System.out.println("Modulo " + from + " " + Arrays.toString(oldModulo));
        System.out.println("Modulo " + to + " " + Arrays.toString(newModulo));
        System.out.println("Jump " + from + " " + Arrays.toString(oldJump));
        System.out.println("Jump " + to + " " + Arrays.toString(newJump));
        report("Modulo resize", moduloMoved, keys);
        report("Jump resize", jumpMoved, keys);
        report("Modulo to Jump at " + from, switchMoved, keys);
    }

    private static void report(String label, int count, int keys) {
        System.out.printf(Locale.ROOT, "%s: %d/%d (%.4f%%)%n", label, count, keys, 100.0 * count / keys);
    }
}
