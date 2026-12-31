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

## Interpreting a transfer

Transfers of at least one buffer and failed transfers emit one STOR summary.
No paths or content are logged. The summary covers the data loop through
writer join. Final truncation, close and the FTP reply occur afterwards.

| Field | Meaning |
| --- | --- |
| bytes | Bytes in fully written blocks for this transfer, excluding any REST prefix |
| parallel | 1 when the worker ran, 0 for inline writes |
| rcvbuf | SO_RCVBUF returned by the OS in bytes, or -1 if unavailable |
| wall_us | Elapsed time in microseconds |
| recv_us | Time gathering input blocks, including time waiting on the sender |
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
