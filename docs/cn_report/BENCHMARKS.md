# DBP v1 Performance Evaluation

## 1. Experimental Setup

The benchmark runner was executed on Windows with Python 3.12.2 (the project
targets Python 3.11+) and matplotlib 3.10.9. The chat experiment uses two real
ReliableUDPSocket peers communicating over UDP loopback. Each endpoint applies
the configured simulated packet-loss rate. The run sends 30 sequential group
chat messages at each loss level and records delivery latency and the fraction
received before the per-message deadline.

The chat sockets use the DBP v1 settings from src/protocol/constants.py:

| Parameter | Value |
| --- | ---: |
| ACK_TIMEOUT | 0.25 s |
| MAX_RETRIES | 8 retransmissions after the initial send |
| CHUNK_SIZE | 65,536 bytes |
| REPLICATION_FACTOR | 2 distinct peers per chunk |

The throughput and failover sections use controlled-delay chunk-pipeline
models, not UDP socket transfers. Each model uses 64 KiB chunks and adds 15 ms
of serialized service time per source and chunk. Throughput runs transfer a
2 MiB payload, use four worker threads, and report the median duration from
three repetitions. The recovery run repeats the fault-handler wakeup and
survivor selection 20 times. These measurements isolate source parallelism and
failover scheduling; they exclude UDP, packet encoding, ACK traffic, disk I/O,
and operating-system scheduling variability.

Run python scripts/benchmark_runner.py from the repository root to reproduce
the measurements and refresh the figures. The chat values are real loopback
measurements. The modeled results are identified as such in the charts and
should not be interpreted as measured LAN or Internet performance.

## 2. Group Chat Latency and Delivery Ratio

All 30 messages were delivered at each loss setting. Mean latency is the
arithmetic mean over those 30 messages.

| Simulated packet loss | Mean delivery latency | Delivery ratio |
| ---: | ---: | ---: |
| 0% | 0.25 ms | 100% (30/30) |
| 5% | 18.51 ms | 100% (30/30) |
| 10% | 9.03 ms | 100% (30/30) |
| 20% | 60.43 ms | 100% (30/30) |

![Group chat latency and delivery ratio under simulated packet loss](graphs/group_chat_loss.png)

Retransmission preserved delivery in this run, while losses increased the time
to deliver some messages. The 10% sample happened to have lower average
latency than the 5% sample; simulated loss is stochastic, and 30 messages per
setting are not enough to imply a smooth or monotonic latency curve. The 20%
result shows the expected cost of retransmissions more clearly. Repeated runs
or a larger sample are needed for confidence intervals.

## 3. Multi-Source Parallel Download Throughput

The controlled-delay model measured the following median rates for a 2 MiB
payload split into 32 chunks. Rates use decimal megabytes (1 MB = 1,000,000
bytes) to match the requested MB/s unit.

| Concurrent sources | Modeled throughput |
| ---: | ---: |
| 1 | 3.86 MB/s |
| 2 | 7.64 MB/s |
| 3 | 10.82 MB/s |

![Chunk-pipeline throughput with one, two, and three sources](graphs/download_throughput_sources.png)

Under the model's 15 ms per-source service delay, two sources reached about
1.98 times the one-source rate, and three reached about 2.80 times the
one-source rate. This illustrates the benefit of distributing independent
chunk requests across source workers. It is not a measurement of
MultiSourceDownloader over UDP: actual performance will also depend on
datagram loss, ACK/retry traffic, source disk speed, host scheduling, and
network bandwidth.

## 4. Mid-Download Peer Crash Failover and Re-Replication

The controlled failover model measured the time from a peer-left notification
to a chunk becoming available from the next replica. It ran 20 trials with the
same 15 ms survivor chunk-service delay:

| Statistic | Recovery time |
| --- | ---: |
| Median | 15.63 ms |
| 95th percentile | 15.88 ms |

![Modeled recovery-time distribution after a peer crash](graphs/peer_crash_failover.png)

This graph measures the DownloadFaultHandler wakeup and survivor selection
plus the configured service delay. It does not include heartbeat timeout
detection or a real peer process crash. End-to-end recovery in a running swarm
also includes failure-detection time and the reliable request/response path.

The implementation's re-replication path runs after a peer departure. It
removes the departed peer from manifest holder sets, scans chunks below the
replication target, and, when this node has a verified local copy, sends
CHUNK_STORE fragments to an active peer. The new holder is added to the
manifest only after the fragments are acknowledged. This restores R >= 2
when another verified copy and an active destination are available. It adds
network and storage work during recovery; it cannot restore a chunk if no
surviving peer has a valid copy. The timing model above does not measure that
re-replication traffic.

## 5. WP2 Trade-Off: Reliable UDP ARQ and TCP

DBP v1 adds reliability above UDP using sequence numbers, ACKs, retransmission
after ACK_TIMEOUT, and duplicate suppression. This keeps datagram boundaries
and lets the application use its own message types, chunk-fragment envelope,
and peer discovery behavior. Its per-sender chat hold-back queue also preserves
message order when a later message arrives before a missing earlier message.

The design has costs. A lost packet delays later ordered chat from that sender
until retransmission fills the sequence gap. Stop-and-wait reliability and
per-packet ACKs add overhead, and retry exhaustion can still leave a message
undelivered. DBP v1 has no congestion control, so simultaneous senders and
retries can add load when a path is congested.

TCP provides a standardized reliable byte stream with congestion and flow
control, connection state, and broad operating-system support. It is usually
the safer choice for bulk transfer across congested or wide-area networks.
DBP's UDP layer offers control over message framing and peer behavior, but the
application owns more correctness and fairness work. The loopback chat result
shows delivery under the tested loss settings; it does not establish
congestion fairness or Internet-scale performance.
