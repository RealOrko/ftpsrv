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
  struct upload_stats stats;
  uint64_t started;
  struct upload *next;
};

/* Protect only the list and counters. The observer never takes a queue
 * lock, retains a pointer to a live transfer, or does I/O under this lock. */
static pthread_mutex_t stats_lock = PTHREAD_MUTEX_INITIALIZER;
static struct upload *active;
static struct upload_stats last;
static uint64_t next_id;

static uint64_t
now_us(void) {
  struct timespec ts;
  if(clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
    return 0;
  }
  return (uint64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

static void
timer_begin(struct upload_timer *timer) {
  pthread_mutex_lock(&stats_lock);
  timer->since_us = now_us();
  pthread_mutex_unlock(&stats_lock);
}

/* Called under stats_lock. Apply to a copy to include the current wait
 * without changing the counters when an observer polls repeatedly. */
static void
timer_end(struct upload_timer *timer, uint64_t now) {
  if(timer->since_us && now > timer->since_us) {
    uint64_t elapsed = now - timer->since_us;
    timer->total_us += elapsed;
    if(elapsed > timer->longest_us) {
      timer->longest_us = elapsed;
    }
  }
  timer->since_us = 0;
}

static void
end_wait(struct upload_timer *timer) {
  pthread_mutex_lock(&stats_lock);
  timer_end(timer, now_us());
  pthread_mutex_unlock(&stats_lock);
}

static void
register_upload(struct upload *u) {
  socklen_t len = sizeof(u->stats.rcvbuf);
  if(getsockopt(u->sock, SOL_SOCKET, SO_RCVBUF, &u->stats.rcvbuf, &len) ||
     len != sizeof(u->stats.rcvbuf)) {
    u->stats.rcvbuf = -1;
  }
  pthread_mutex_lock(&stats_lock);
  u->started = now_us();
  u->stats.id = ++next_id;
  u->stats.offset = (uint64_t)u->end;
  u->next = active;
  active = u;
  pthread_mutex_unlock(&stats_lock);
}

static void
copy_stats(struct upload_stats *out, const struct upload *u, uint64_t now) {
  *out = u->stats;
  out->wall_us = u->started && now > u->started ? now - u->started : 0;
  timer_end(&out->recv, now);
  timer_end(&out->write, now);
  timer_end(&out->full, now);
  timer_end(&out->empty, now);
}

size_t
upload_snapshot(struct upload_stats *out, size_t capacity) {
  size_t count = 0;
  pthread_mutex_lock(&stats_lock);
  uint64_t now = now_us();
  for(struct upload *u = active; u; u = u->next) {
    if(count < capacity) {
      copy_stats(&out[count], u, now);
    }
    count++;
  }
  if(!count && capacity) {
    out[0] = last;
  }
  pthread_mutex_unlock(&stats_lock);
  return count;
}

static void
unregister_upload(struct upload *u, int recv_error) {
  pthread_mutex_lock(&stats_lock);
  struct upload **link = &active;
  while(*link && *link != u) {
    link = &(*link)->next;
  }
  if(*link) {
    *link = u->next;
  }
  u->stats.recv_error = recv_error;
  u->stats.write_error = u->write_error;
  copy_stats(&last, u, now_us());
  u->stats.wall_us = last.wall_us;
  pthread_mutex_unlock(&stats_lock);
}

/* Coalesce short TCP reads. An interrupted transfer can still have a final
 * partial block to write before reporting the original receive failure. */
static size_t
receive_block(struct upload *u, size_t slot, int *error) {
  char *dst = u->buf + slot * u->block;
  size_t used = 0;
  while(used < u->block) {
    timer_begin(&u->stats.recv);
    ssize_t n = recv(u->sock, dst + used, u->block - used, 0);
    int err = n < 0 ? errno : 0;
    pthread_mutex_lock(&stats_lock);
    timer_end(&u->stats.recv, now_us());
    if(n > 0) {
      u->stats.received += (size_t)n;
    }
    pthread_mutex_unlock(&stats_lock);
    if(n == 0) {
      break;
    }
    if(n < 0) {
      if(err == EINTR) {
        continue;
      }
      *error = err;
      break;
    }
    used += (size_t)n;
  }
  return used;
}

static int
write_block(struct upload *u, size_t slot, size_t n) {
  off_t next;
  if(__builtin_add_overflow(u->end, (off_t)n, &next)) {
    return EFBIG;
  }
  timer_begin(&u->stats.write);
  int error = io_nwrite(u->file, u->buf + slot * u->block, n) ? errno : 0;
  pthread_mutex_lock(&stats_lock);
  timer_end(&u->stats.write, now_us());
  if(!error) {
    u->stats.written += n;
    u->end = next;
  }
  pthread_mutex_unlock(&stats_lock);
  return error;
}

static void *
write_queue(void *arg) {
  struct upload *u = arg;
  size_t head = 0;
  pthread_mutex_lock(&u->lock);
  for(;;) {
    while(!u->occupied && !u->done) {
      timer_begin(&u->stats.empty);
      pthread_cond_wait(&u->changed, &u->lock);
      end_wait(&u->stats.empty);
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
    u->occupied--;
    pthread_mutex_lock(&stats_lock);
    u->stats.depth = u->occupied;
    pthread_mutex_unlock(&stats_lock);
    if(u->occupied == SLOTS - 1) {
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
  u->occupied++;
  pthread_mutex_lock(&stats_lock);
  u->stats.parallel = 1;
  u->stats.depth = u->occupied;
  if(u->stats.depth > u->stats.peak) {
    u->stats.peak = u->stats.depth;
  }
  pthread_mutex_unlock(&stats_lock);
  if(u->occupied == 1) {
    pthread_cond_signal(&u->changed);
  }
  if(n == u->block && u->occupied == SLOTS) {
    timer_begin(&u->stats.full);
    while(u->occupied == SLOTS && !u->write_error) {
      pthread_cond_wait(&u->changed, &u->lock);
    }
    end_wait(&u->stats.full);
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
  register_upload(&u);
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

  unregister_upload(&u, recv_error);
  uint64_t bytes = u.stats.written;
  if(bytes >= size || u.write_error || recv_error) {
    FTP_LOG_PRINTF("STOR bytes=%" PRIu64 " parallel=%d rcvbuf=%d wall_us=%" PRIu64
                   " recv_us=%" PRIu64 " full_us=%" PRIu64 " write_us=%" PRIu64
                   " write_error=%d recv_error=%d\n",
                   bytes, (int)parallel, u.stats.rcvbuf, u.stats.wall_us,
                   u.stats.recv.total_us, u.stats.full.total_us,
                   u.stats.write.total_us, u.write_error, recv_error);
  }
  if(u.write_error || recv_error) {
    errno = u.write_error ? u.write_error : recv_error;
    return u.write_error ? UPLOAD_WRITE_ERROR : UPLOAD_RECV_ERROR;
  }
  *end = u.end;
  return UPLOAD_OK;
}
