/* SPDX-License-Identifier: GPL-3.0-or-later */
#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "io.h"
#include "link-stats.h"
#include "upload.h"

enum { BLOCK = 1024, CAPACITY = 8 * BLOCK, TOTAL = 5 * CAPACITY + 37 };
enum scenario { NORMAL, STALL_WRITER, DISK_FULL, RESET, NO_THREAD, RX_READY, RX_FAIL };
static enum scenario mode;
static unsigned char input[TOTAL], output[TOTAL];
static size_t received, written, writes, attempts;
static bool interrupted, next_read;
static int data_fd;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;

int __real_pthread_create(pthread_t *, const pthread_attr_t *,
                          void *(*)(void *), void *);
int
__wrap_pthread_create(pthread_t *t, const pthread_attr_t *a,
                      void *(*fn)(void *), void *arg) {
  ++attempts;
  return mode == NO_THREAD ? EAGAIN : __real_pthread_create(t, a, fn, arg);
}

ssize_t __real_recv(int, void *, size_t, int);
ssize_t
__wrap_recv(int fd, void *buf, size_t n, int flags) {
  if(!interrupted) {
    interrupted = true;
    errno = EINTR;
    return -1;
  }
  /* Hold a receive open with the whole stream already queued. The
   * observer must see the bytes and leave every one for the upload. */
  if(!received && mode == RX_READY) {
    struct rx_report report;
    assert(upload_sample_rx(&report) && report.id && !report.error);
    assert(report.count == RX_SAMPLES);
    for(size_t i = 0; i < report.count; i++) {
      const struct rx_sample *s = &report.samples[i];
      assert(!s->received && s->calls == 1 && s->unread == TOTAL);
      if(i) {
        assert(s->age_us > report.samples[i - 1].age_us);
      }
    }
  }
  if(mode == RX_FAIL) {
    /* A bad observer descriptor must never turn into an empty reading
     * or interfere with the real transfer. */
    if(!received) {
      struct rx_report report;
      assert(upload_sample_rx(&report) && report.error == EBADF && !report.count);
      assert(upload_sample_rx(&report) && report.error == EBADF && !report.count);
    }
    fd = data_fd;
  }
  pthread_mutex_lock(&lock);
  next_read = received >= BLOCK;
  bool reset = mode == RESET && received == TOTAL;
  pthread_cond_signal(&changed);
  pthread_mutex_unlock(&lock);
  if(reset) {
    errno = ECONNRESET;
    return -1;
  }
  /* Even when the peer sends everything at once, deliver tiny fragments. */
  ssize_t r = __real_recv(fd, buf, n > 73 ? 73 : n, flags);
  if(r > 0) {
    pthread_mutex_lock(&lock);
    received += (size_t)r;
    pthread_cond_signal(&changed);
    pthread_mutex_unlock(&lock);
  }
  return r;
}

/* Test double for the filesystem boundary. The first write cannot complete
 * until the reader fills the entire ring, proving overlap without timing. */
int
io_nwrite(int fd, const void *buf, size_t n) {
  (void)fd;
  pthread_mutex_lock(&lock);
  while((mode == STALL_WRITER && received < CAPACITY) ||
        (mode == DISK_FULL && !next_read)) {
    pthread_cond_wait(&changed, &lock);
  }
  pthread_mutex_unlock(&lock);
  if(mode == DISK_FULL) {
    errno = ENOSPC;
    return -1;
  }
  if(mode == STALL_WRITER && !written) {
    /* The writer is inside io_nwrite. Observe both open timers before
     * allowing this write to finish. alarm() bounds a failed wait. */
    struct upload_stats before, after;
    do {
      usleep(1000);
      assert(upload_snapshot(&before, 1) == 1);
    } while(!before.full.total_us);
    assert(before.depth == 8 && before.peak == 8 && before.parallel);
    assert(before.received == CAPACITY && before.written == 0);
    usleep(5000);
    assert(upload_snapshot(&after, 1) == 1);
    assert(after.id == before.id);
    assert(after.write.total_us > before.write.total_us);
    assert(after.full.total_us > before.full.total_us);
    assert(after.full.longest_us >= 5000);
  }
  assert(n <= BLOCK && written + n <= TOTAL);
  memcpy(output + written, buf, n);
  written += n;
  ++writes;
  return 0;
}

static void
exercise(enum scenario scenario, size_t size) {
  int pair[2];
  unsigned char buffer[CAPACITY];
  const off_t start = (off_t)INT64_C(5000000000);
  off_t end = start;
  mode = scenario;
  received = written = writes = attempts = 0;
  interrupted = next_read = false;
  memset(output, 0, sizeof(output));
  assert(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
  if(size) {
    assert(send(pair[0], input, size, 0) == (ssize_t)size);
  }
  /* Keep the peer open on ENOSPC. Only the writer can wake recv(). */
  if(mode != DISK_FULL) {
    assert(shutdown(pair[0], SHUT_WR) == 0);
  }
  data_fd = pair[1];
  enum upload_result rc = upload_store(mode == RX_FAIL ? -1 : pair[1],
                                       -1, buffer, sizeof(buffer), &end);
  int error = errno;
  struct upload_stats last;
  assert(upload_snapshot(&last, 1) == 0 && last.id);
  assert(last.offset == (uint64_t)start && last.received == size);
  assert(last.written == written);
  assert(last.recv_calls >= 2);
  assert(last.recv.total_us + last.recv_lock.total_us <= last.wall_us);
  assert(last.recv_lock.longest_us <= last.recv_lock.total_us);
  if(mode == RX_READY) {
    assert(last.recv.longest_us >= 900000);
  }
  assert(last.write_error == (mode == DISK_FULL ? ENOSPC : 0));
  assert(last.recv_error == (mode == RESET ? ECONNRESET : 0));
  assert(last.parallel == (size >= BLOCK && mode != NO_THREAD));
  assert(attempts == (size >= BLOCK ? 1u : 0u));
  if(mode == DISK_FULL) {
    assert(rc == UPLOAD_WRITE_ERROR && error == ENOSPC);
    assert(end == start && !written);
  } else {
    if(mode == RESET) {
      assert(rc == UPLOAD_RECV_ERROR && error == ECONNRESET && end == start);
    } else {
      assert(rc == UPLOAD_OK && end == start + (off_t)size);
    }
    assert(written == size && memcmp(input, output, size) == 0);
    assert(writes == (size + BLOCK - 1) / BLOCK);
  }
  assert(close(pair[0]) == 0);
  assert(close(pair[1]) == 0);
}

static void
exercise_link_stats(void) {
  struct net_sample s = {0};
  assert(ps5_link_counters(&s, 152, 0, 0, 0, 0) == EPROTO);
  assert(!ps5_link_counters(&s, 176, 88469, 46019, 133371528, 3692474));
  assert(s.rx_packets == 88469 && s.tx_packets == 46019);
  assert(s.rx_bytes == 133371528 && s.tx_bytes == 3692474);
  assert(!ps5_link_check(&s, 0) && !s.if_valid);
  s.next_bytes = 127467440;
  assert(!ps5_link_check(&s, EINVAL) && !s.if_valid);
  assert(!ps5_link_check(&s, 0) && s.if_valid);
  assert(s.rx_errors == -1 && s.rx_drops == -1);
  s.rx_bytes = 41991;
  assert(ps5_link_check(&s, 0) == EPROTO && !s.if_valid);
  s.rx_bytes = 133371528;
  s.tx_packets = 0;
  assert(ps5_link_check(&s, 0) == EPROTO && !s.if_valid);
  s.rx_packets = -1;
  assert(ps5_link_check(&s, 0) == EPROTO && !s.if_valid);
}

int
main(void) {
  exercise_link_stats();
  alarm(20);
  struct upload_stats initial;
  assert(upload_snapshot(&initial, 1) == 0 && initial.id == 0);
  uint32_t x = 123;
  for(size_t i = 0; i < TOTAL; i++) {
    x = x * 1664525u + 1013904223u;
    input[i] = (unsigned char)(x >> 24);
  }
  exercise(NORMAL, 0);
  exercise(NORMAL, BLOCK - 1);
  exercise(NORMAL, BLOCK);
  exercise(NORMAL, BLOCK + 1);
  exercise(NORMAL, CAPACITY);
  exercise(STALL_WRITER, TOTAL);
  exercise(RESET, TOTAL);
  exercise(DISK_FULL, BLOCK);
  exercise(NO_THREAD, TOTAL);
  exercise(RX_FAIL, TOTAL);
  exercise(RX_READY, TOTAL);
  return 0;
}
