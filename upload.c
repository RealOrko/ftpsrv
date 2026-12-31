/* SPDX-License-Identifier: GPL-3.0-or-later */
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/socket.h>
#include <time.h>

#include "io.h"
#include "log.h"
#include "upload.h"

/* Split the session's existing 1 MiB into eight 128 KiB slots. The reader
 * owns the tail and the writer owns the head. A slot stays occupied through
 * the entire write. Neither blocking system call runs under the queue lock. */
enum { SLOTS = 8 };

struct upload {
  int sock;
  int file;
  char *buf;
  size_t block;
  size_t lengths[SLOTS];
  pthread_t writer;
  pthread_mutex_t lock;
  pthread_cond_t changed;
  size_t occupied;
  bool done;
  int write_error;
  off_t end;
  uint64_t recv_us, full_us, write_us;
};

static uint64_t
now_us(void) {
  struct timespec ts;
  if(clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
    return 0;
  }
  return (uint64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

static uint64_t
elapsed_us(uint64_t start) {
  uint64_t end = now_us();
  return start && end > start ? end - start : 0;
}

/* Coalesce short TCP reads. An interrupted transfer can still have a final
 * partial block to write before reporting the original receive failure. */
static size_t
receive_block(struct upload *u, size_t slot, int *error) {
  char *dst = u->buf + slot * u->block;
  size_t used = 0;
  uint64_t start = now_us();
  while(used < u->block) {
    ssize_t n = recv(u->sock, dst + used, u->block - used, 0);
    if(n == 0) {
      break;
    }
    if(n < 0) {
      if(errno == EINTR) {
        continue;
      }
      *error = errno;
      break;
    }
    used += (size_t)n;
  }
  u->recv_us += elapsed_us(start);
  return used;
}

static int
write_block(struct upload *u, size_t slot, size_t n) {
  off_t next;
  if(__builtin_add_overflow(u->end, (off_t)n, &next)) {
    return EFBIG;
  }
  uint64_t start = now_us();
  int error = io_nwrite(u->file, u->buf + slot * u->block, n) ? errno : 0;
  u->write_us += elapsed_us(start);
  if(!error) {
    u->end = next;
  }
  return error;
}

static void *
write_queue(void *arg) {
  struct upload *u = arg;
  size_t head = 0;
  pthread_mutex_lock(&u->lock);
  for(;;) {
    while(!u->occupied && !u->done) {
      pthread_cond_wait(&u->changed, &u->lock);
    }
    if(!u->occupied) {
      pthread_mutex_unlock(&u->lock);
      return NULL;
    }
    size_t n = u->lengths[head];
    pthread_mutex_unlock(&u->lock);
    int error = write_block(u, head, n);
    pthread_mutex_lock(&u->lock);
    if(error) {
      u->write_error = error;
      pthread_cond_signal(&u->changed);
      pthread_mutex_unlock(&u->lock);
      /* The reader may be waiting for a client that is no longer sending.
       * Only interrupt this transfer's data socket. The owner closes it. */
      shutdown(u->sock, SHUT_RD);
      return NULL;
    }
    head = (head + 1) % SLOTS;
    if(u->occupied-- == SLOTS) {
      pthread_cond_signal(&u->changed);
    }
  }
}

static bool
start_writer(struct upload *u) {
  if(pthread_mutex_init(&u->lock, NULL)) {
    return false;
  }
  if(pthread_cond_init(&u->changed, NULL)) {
    pthread_mutex_destroy(&u->lock);
    return false;
  }
  if(pthread_create(&u->writer, NULL, write_queue, u)) {
    pthread_cond_destroy(&u->changed);
    pthread_mutex_destroy(&u->lock);
    return false;
  }
  return true;
}

/* Publish a complete slot and reserve space for the next read in the same
 * critical section. At most one of the reader and writer can be asleep. */
static bool
publish_block(struct upload *u, size_t slot, size_t n) {
  pthread_mutex_lock(&u->lock);
  if(u->write_error) {
    pthread_mutex_unlock(&u->lock);
    return false;
  }
  u->lengths[slot] = n;
  if(u->occupied++ == 0) {
    pthread_cond_signal(&u->changed);
  }
  if(n == u->block && u->occupied == SLOTS) {
    uint64_t start = now_us();
    while(u->occupied == SLOTS && !u->write_error) {
      pthread_cond_wait(&u->changed, &u->lock);
    }
    u->full_us += elapsed_us(start);
  }
  bool ready = !u->write_error;
  pthread_mutex_unlock(&u->lock);
  return ready;
}

enum upload_result
upload_store(int sock, int file, void *buffer, size_t size, off_t *end) {
  if(!buffer || !size || !end || *end < 0) {
    errno = EINVAL;
    return UPLOAD_WRITE_ERROR;
  }
  struct upload u = {
    .sock = sock, .file = file, .buf = buffer, .end = *end,
    .block = size >= SLOTS ? size / SLOTS : size
  };
  uint64_t start = now_us();
  int recv_error = 0;
  size_t tail = 0;
  size_t n = receive_block(&u, tail, &recv_error);
  /* Small files need no thread. If resources are tight, consume the first
   * block and all subsequent blocks inline without restarting the stream. */
  bool parallel = n == u.block && size >= SLOTS && start_writer(&u);
  while(n) {
    if(parallel) {
      if(!publish_block(&u, tail, n)) {
        break;
      }
      tail = (tail + 1) % SLOTS;
    } else {
      u.write_error = write_block(&u, tail, n);
      if(u.write_error) {
        break;
      }
    }
    if(n < u.block) {
      break;
    }
    n = receive_block(&u, tail, &recv_error);
  }
  if(parallel) {
    pthread_mutex_lock(&u.lock);
    u.done = true;
    pthread_cond_signal(&u.changed);
    pthread_mutex_unlock(&u.lock);
    pthread_join(u.writer, NULL);
    pthread_cond_destroy(&u.changed);
    pthread_mutex_destroy(&u.lock);
  }

  uint64_t bytes = (uint64_t)(u.end - *end);
  if(bytes >= size || u.write_error || recv_error) {
    int rcvbuf = -1;
    socklen_t len = sizeof(rcvbuf);
    uint64_t wall_us = elapsed_us(start);
    if(getsockopt(sock, SOL_SOCKET, SO_RCVBUF, &rcvbuf, &len) || len != sizeof(rcvbuf)) {
      rcvbuf = -1;
    }
    FTP_LOG_PRINTF("STOR bytes=%" PRIu64 " parallel=%d rcvbuf=%d wall_us=%" PRIu64
                   " recv_us=%" PRIu64 " full_us=%" PRIu64 " write_us=%" PRIu64
                   " write_error=%d recv_error=%d\n",
                   bytes, (int)parallel, rcvbuf, wall_us, u.recv_us, u.full_us,
                   u.write_us, u.write_error, recv_error);
  }
  if(u.write_error || recv_error) {
    errno = u.write_error ? u.write_error : recv_error;
    return u.write_error ? UPLOAD_WRITE_ERROR : UPLOAD_RECV_ERROR;
  }
  *end = u.end;
  return UPLOAD_OK;
}
