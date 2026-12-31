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
  unsigned depth, peak, parallel;
  int rcvbuf, recv_error, write_error;
};

/* Copies up to capacity active uploads, newest first. Returns the total
 * active count. When idle, out[0] holds the last data loop (id 0 if none). */
size_t upload_snapshot(struct upload_stats *out, size_t capacity);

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
