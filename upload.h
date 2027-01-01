/* SPDX-License-Identifier: GPL-3.0-or-later */
#pragma once

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

struct upload_timer {
  uint64_t total_us, since_us, longest_us;
};

/* Per binary STOR, excluding bytes before REST. No paths or socket handles. */
struct upload_stats {
  uint64_t id, offset, wall_us, received, written;
  struct upload_timer recv, write, full, empty;
  struct upload_timer recv_lock;
  uint64_t recv_calls;
  unsigned depth, peak, parallel;
  int rcvbuf, recv_error, write_error;
};

/* Copies up to capacity active uploads, newest first. Returns the total
 * active count. When idle, out[0] holds the last data loop (id 0 if none). */
size_t upload_snapshot(struct upload_stats *out, size_t capacity);

/* Fixed-size, opt-in observation from a separate control connection. */
enum { RX_SAMPLES = 50 };
struct rx_sample {
  uint64_t wall_us, received, calls, age_us, query_us;
  int unread;
};

struct rx_report {
  uint64_t id;
  int error;
  size_t count;
  struct rx_sample samples[RX_SAMPLES];
};

/* False if there is no unique active upload or another observer is busy. */
int upload_sample_rx(struct rx_report *report);

/* Optional extension to an RX report. Sequence and interface counters
 * start at the first observation. Never disclose absolute TCP sequences. */
enum { LINK_COUNTERS = 10 };
struct net_sample {
  uint64_t net_us;
  int tcp_error, if_error;
  unsigned tcp_len;
  int64_t next_bytes, ooo, space;
  int64_t rx_bytes, tx_bytes, rx_packets, tx_packets, rx_errors, rx_drops;
  unsigned link_len;
  uint64_t link[LINK_COUNTERS];
};

int upload_sample_net(struct rx_report *report, struct net_sample *net,
                      int observer_fd);

enum upload_result {
  UPLOAD_OK,
  UPLOAD_RECV_ERROR,
  UPLOAD_WRITE_ERROR
};

/* Binary STOR only. The caller owns both descriptors and the reusable buffer.
 * On success, end is the file offset at which to truncate, including REST.
 * On failure, errno identifies the failed operation. Never closes either fd. */
enum upload_result upload_store(int sock, int file, void *buffer, size_t size,
                                off_t *end);
