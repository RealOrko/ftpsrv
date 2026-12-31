/* SPDX-License-Identifier: GPL-3.0-or-later */
#pragma once

#include <stddef.h>
#include <sys/types.h>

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
