# Kafka client examples

This module contains some Kafka client examples.

Start a local single-broker Kafka cluster with a plain listener configured on port 9092.

## Producer and consumer demo

This demo uses automatic offset commits.

- Run `examples/bin/java-producer-consumer-demo.sh 10000` to asynchronously send 10k records to `my-topic` and consume them.
- Run `examples/bin/java-producer-consumer-demo.sh 10000 sync` to synchronously send 10k records to `my-topic` and consume them.

## Rebalance listener demo

This demo shows manual offset management with `RebalanceListener` and the callback-scoped `RebalanceConsumer`, which is valid only during a callback.

Create the two-partition topic used by the demo:

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic rebalance-listener-demo --partitions 2
```

Choose a protocol and run the same command in two terminals, starting the second instance after the first reports its assignment:

```bash
# Classic protocol (default)
examples/bin/java-rebalance-listener-demo.sh

# Consumer protocol
examples/bin/java-rebalance-listener-demo.sh consumer
```

Stop either consumer with `Ctrl+C` to observe another rebalance.

A session timeout may cause partitions to be reassigned before the consumer is notified.
This demo logs lost partitions in `onPartitionsLost` without committing their offsets, since the consumer no longer owns them.

To observe this on Linux/macOS, ensure both consumers are running, then suspend one with `Ctrl+Z` after it has received partitions.
Wait for its session to time out and the other consumer to take over its partitions, then run `fg` in the original terminal to resume it.

To compare callback behavior across protocols, stop both instances and restart them with the other protocol.

## Exactly-once demo

This demo uses Kafka transactions to atomically commit output records and consumed offsets, providing exactly-once processing between Kafka topics.

Run `examples/bin/exactly-once-demo.sh 6 3 10000` to create input-topic and output-topic with 6 partitions each, start 3 transactional application instances, and process 10k records.

## Jump routing for keyed records

Add the examples jar to the producer classpath and set
`partitioner.class=kafka.examples.JumpKeyPartitioner`. This opt-in example requires a non-null
serialized key for automatic partition selection. Empty key bytes are valid. An explicit partition
in a producer record bypasses the partitioner.

The seed is Kafka's Murmur2 of the serialized key bytes, interpreted as an unsigned 32-bit
integer and zero-extended to 64 bits. The partitioner applies Lamping and Veach's
[Jump Consistent Hash](https://arxiv.org/abs/1406.2294) to that seed. Keep the serializer,
hash and partitioner consistent across producers. Switching an existing topic from modulo to
Jump changes key placement even at a fixed count.

Jump needs active partition IDs numbered from zero without gaps. On clients implementing the
proposed MetadataResponse v14, the producer must process the topic ID and leader epochs, then
exclude partitions with IsDraining=true from the routing view. An older client can still see
the readable draining tail in its partition count. Leader availability alone cannot identify
that tail. Refreshing metadata changes routing for newly partitioned records. Queued batches
keep their partition and may expire. Consumers can still fetch the old partition, and a consumer
may observe a newer record at its destination before an older record for the same key on the
draining partition.

### Reproduce the routing experiment

With a JDK and curl, run these commands from the repository root in Bash. The experiment uses
the released Kafka client API and needs no running cluster. The first two arguments are explicit
active counts. The third is the number of distinct keys, encoded as eight-byte big-endian integers
starting at zero. The program checks every key for movement between surviving partitions, prints
per-partition counts, and separately measures switching algorithms at the initial count.

```bash
bench=$(mktemp -d)
maven=https://repo.maven.apache.org/maven2
curl -fsSL "$maven/org/apache/kafka/kafka-clients/4.2.0/kafka-clients-4.2.0.jar" -o "$bench/kafka.jar"
curl -fsSL "$maven/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar" -o "$bench/slf4j.jar"
javac --release 11 -cp "$bench/kafka.jar" -d "$bench" examples/src/main/java/kafka/examples/{JumpKeyPartitioner,KeyRoutingBenchmark}.java
java -cp "$bench:$bench/*" kafka.examples.KeyRoutingBenchmark 8 7 1000000
java -cp "$bench:$bench/*" kafka.examples.KeyRoutingBenchmark 7 8 1000000
```
