# Binary uploads on PS5

The PS5 and Linux builds enable the pipelined STOR path. APPE, ASCII,
downloads and the PS4 build keep their existing behavior. Build with
`STOR_PIPELINE=0` after cleaning to select the original loop for comparison.

The connection thread gathers short reads into one eighth of its existing
transfer buffer (128 KiB by default). After one full block, a single writer
drains the slots in order. The maximum queued data is 1 MiB with the default
buffer, including the write in progress. Thread creation adds a thread stack.
Small transfers and failed writer startup use the same block assembly inline.
Writes can lag a slow sender by up to one partially filled block even when
the writer is idle.

The pipelined build also tunes the receive buffer before the data connection
is established. If the OS rejects 4 MiB with ENOBUFS or EINVAL, it tries
2 MiB, then 1 MiB and so on, stopping before the next request would reach
or undershoot the current buffer. The first successful size is kept. This
also applies to the accepted passive socket. A successful request that the
OS silently clamps needs no retry. Control and send buffers keep their
original policy. The serial comparison build disables this fallback too.

The server joins the writer before truncating the destination at the final
offset, closing it and sending the completion reply. A receive error drains
the prefix already received, then fails the transfer. A write error interrupts
the data socket, takes priority over the resulting receive status and fails
the transfer. As with the original server, a clean TCP EOF alone cannot prove
that the client sent the intended file. Check the final size and content.

## Live receiver measurements

Open a second FTP control connection to the same server and send
`SITE STORSTAT`. The uploading connection is busy with STOR. A feature
list containing `SITE STORSTAT` identifies a build with live reporting.
Polling does not reset any counters or open a data connection.

The `211-STORSTAT v1` reply gives the count of active binary uploads and
the number shown. Each pair of indented lines describes one transfer, newest
first, up to eight. With no active uploads the server returns the last data
loop as `state=last`, or zero records if there has been none. The snapshot
contains no filenames, addresses or content. Anyone with control access can
see these counters. The values disappear on server restart.

| Counter | Meaning |
| --- | --- |
| id, offset | Transfer ID within this server process and starting byte position |
| received, written | Bytes returned by recv and bytes in completed writes since the start of this STOR |
| recv_Bps, write_Bps | Average bytes per second since this STOR began, excluding the resume prefix |
| depth, peak | Occupied blocks now and at high water, including the block being written |
| recv_us, write_us | Cumulative time in socket reads and file writes, including operations still in flight |
| recv_calls | Completed recv calls, including EOF, interruptions and errors |
| recv_lock_us, max_recv_lock_us | Total and longest time acquiring the statistics mutex after recv returned, counted at acquisition |
| full_us | Receiver time blocked because all eight slots were occupied |
| empty_us | Writer time waiting for the next filled slot |
| max_recv_us, max_write_us, max_full_us, max_empty_us | Longest individual operation or wait, including the one in progress |

For current rates take two snapshots of the same ID a few seconds apart.
Divide the change in received or written bytes by the change in wall_us
for decimal MB/s. Divide the change in full_us by the change in wall_us
to measure the fraction of the interval lost to a full queue.

The receive timer stops before the reader acquires the statistics mutex.
Scheduling delays can still affect both timers. The write timer includes
the writer's statistics lock acquisition. A live read can finish before its
byte count and lock wait appear in a snapshot. Use the final summary from
`SITE STORSTAT` for complete totals.

If the writer spends most of the interval waiting for data and full_us
stays flat, the receiver is waiting for input. If the queue fills and
full_us climbs alongside write_us, file writes are holding up the reader.
These timers measure application calls and scheduling. They cannot isolate
physical SSD flush time or individual network hops. A small partial block
may remain in the reader until it fills or the client closes its stream.
Use the FTP completion reply and content verification to judge success.

## Compare TCP progress with interface traffic

Use `SITE STORSTAT NET` on a second control connection from the uploader's
IPv4 address. The `211-RXNET3` reply contains the RX fields below, plus
two independent sets of counters. Samples use the observer thread and
duplicate socket. The observer does no I/O under the upload locks.

* `tcp_error=0` means the TCP_INFO query returned enough bytes. Check
  `tcp_len` and compare sustained `next_bytes` progress with the transfer
  byte count before interpreting the fields. On PS5, `next_bytes` is the
  change in the next expected TCP sequence, `ooo` counts out-of-order
  arrivals and `space` is the SDK's advertised receive space. Linux uses
  bytes received and its TCP receive space estimate. The two space fields
  have different semantics. Sequence progress is modulo 2^32.
* `if_error=0` indicates a link-layer statistics record for the interface
  selected by the data socket's local IPv4 address. Require `if_valid=1`
  before using `rx_bytes`, `tx_bytes`, `rx_packets` or `tx_packets`.
  These counters include other sockets. Discard intervals that cross a
  counter reset or wrap. On PS5, `rx_errors` and `rx_drops` are -1
  (unverified). Linux uses native link statistics.
* On the measured PS5, the SDK field labels did not describe the 176-byte
  interface record. RXNET2 calibration compared the public AF_LINK
  counter deltas to independent TCP traces. Across 127,467,440 bytes of
  stream progress, positions D/F/I/J counted 88,469 ingress packets,
  46,019 egress packets, 133,371,528 ingress bytes and 3,692,474 egress
  bytes. Two distinct bursts of 160 and 96 out-of-order segments matched
  the ingress counts and 1,514 bytes per segment. RXNET3 requires that
  record size, an unchanged SDK layout and plausible totals after 1 MiB
  of TCP progress. Check against an independent capture on new firmware.
* Cumulative values start with the first successful NET sample for this
  upload. The response omits IP addresses, interface names and absolute
  TCP sequence numbers. A nonzero error disables just that source for
  the upload. Ignore its numeric fields. A zero return code alone cannot
  establish that a firmware counter is populated or updated promptly.
* `net_us` measures the additional queries after FIONREAD. These are
  sequential snapshots. Inspect sample spacing, and compare stable waits
  with periods of sustained progress before drawing conclusions.

## Observe unread bytes during a receive

While one binary upload runs, issue `SITE STORSTAT RX` from a separate
control connection. An idle server, multiple uploads at entry or a busy
sampler returns 450. The command uses the observer's existing thread. It
duplicates the data socket, takes up to 50 FIONREAD samples about 20 ms
apart, closes the duplicate and then sends the report. It never reads
payload bytes. The extra descriptor can briefly extend socket lifetime.
There is no sampling until the command is requested.

`211-RXQ2` reports the upload ID, sample count and `rx_error`. Unsupported
queries and other sampling failures set a nonzero error and disable further
sampling for this transfer. Discard that report. A transfer ending during
observation can produce a short report. Match the ID to `SITE STORSTAT`.

| Field | Meaning |
| --- | --- |
| wall_us | Query start relative to the start of this upload |
| received, recv_calls | Progress immediately before the socket query |
| unread | Bytes available to read from the data socket |
| age_us | Age at query start of the same outstanding recv observed across the query, or zero if unconfirmed |
| query_us | Elapsed time in the socket query |

Compare successive rows with the same call count and increasing nonzero
age. Repeated zero occupancy during a long wait means no readable bytes
were seen at those instants. Sustained positive occupancy during that same
wait warrants investigating how promptly the reader runs. A single positive
sample can coincide with normal delivery. Check query durations and gaps
in wall_us before interpreting a run. Sampling cannot distinguish every
arrival between observations, isolate the network hop or measure SSD speed.

## End-of-transfer log

Transfers of at least one buffer and failed transfers emit one STOR summary.
No paths or content are logged. The summary covers the data loop through
writer join. Final truncation, close and the FTP reply occur afterwards.

| Field | Meaning |
| --- | --- |
| bytes | Bytes in fully written blocks for this transfer, excluding any REST prefix |
| parallel | 1 when the worker ran, 0 for inline writes |
| rcvbuf | SO_RCVBUF returned by the OS in bytes, or -1 if unavailable |
| wall_us | Elapsed time in microseconds |
| recv_us | Time in recv calls, including time waiting for input |
| full_us | Time waiting for a slot because the entire ring was occupied |
| write_us | Time spent in the file write loop, including short-write retries |
| write_error, recv_error | Saved errno values, zero on success |

Divide bytes by wall_us for decimal MB/s when wall_us is positive. The two
threads overlap, so adding all timings will double count some intervals.
High full_us points to a writer that regularly falls behind. High recv_us
with little full_us points toward arrival rate or sender delays. SO_RCVBUF
is different from the instantaneous TCP receive window.

## Verification

The hosted upload workflow checks fragmented reads, exact boundaries, queue
wraparound, an interrupted transfer, a large resume offset, failed thread
creation and a disk failure while the sender holds its socket open. A gated
first write requires the reader to fill the remaining slots before it can
complete. The Linux integration suite also exercises FTP control and data
connections. A separate step compares the two Linux binaries on the same
runner using 64 MiB uploads over loopback. It alternates the order, checks
the destination bytes after each transfer and reports five samples per
binary after one warm-up. Those timings include the FTP completion reply
and exclude verification. The PS5 build uses the existing PS5 workflow.

For a hardware comparison, keep the client, network path, source bytes,
destination filesystem and number of simultaneous connections fixed. Compare
alternating serial and pipelined transfers with full content verification.
Record median end-to-end MB/s separately from the STOR summary. A passing
hosted build cannot establish PS5 throughput.
