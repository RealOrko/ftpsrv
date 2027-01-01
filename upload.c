/* SPDX-License-Identifier: GPL-3.0-or-later */
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <net/if.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#ifdef __linux__
#include <linux/if_link.h>
#include <linux/tcp.h>
#else
#include <netinet/tcp.h>
#endif
#include <time.h>
#include <unistd.h>

#include "io.h"
#include "log.h"
#include "upload.h"

/* Split the session's existing 1 MiB into eight 128 KiB slots. The reader
 * owns the tail and the writer owns the head. A slot stays occupied through
 * the entire write. Neither blocking system call runs under the queue lock. */
enum { SLOTS = 8 };

struct net_state {
  int tcp_error, if_error;
  bool have_tcp, have_if;
  unsigned tcp_len;
  uint32_t next, ooo;
  struct net_sample base;
};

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
  _Atomic uint64_t recv_started, recv_returned;
  int sample_error;
  struct net_state net;
  uint64_t started;
  struct upload *next;
};

/* Protect only the list and counters. The observer never takes a queue
 * lock, retains a pointer to a live transfer, or does I/O under this lock. */
static pthread_mutex_t stats_lock = PTHREAD_MUTEX_INITIALIZER;
static struct upload *active;
static struct upload_stats last;
static uint64_t next_id;
static bool sampling;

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
  out->recv.since_us = atomic_load(&u->recv_started);
  uint64_t returned = atomic_load(&u->recv_returned);
  timer_end(&out->recv, returned && returned < now ? returned : now);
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

/* These optional queries run on the observer, never on the STOR worker.
 * Remember failures separately so one unsupported API costs one call. */
static int
sample_tcp(int fd, struct net_state *state, struct net_sample *n) {
  struct tcp_info info = {0};
  socklen_t len = sizeof(info);
  if(getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &len)) {
    return errno;
  }
  state->tcp_len = len;
  if(len < offsetof(struct tcp_info, tcpi_rcv_ooopack) + sizeof(info.tcpi_rcv_ooopack)
     || len > sizeof(info)) {
    return EPROTO;
  }
#ifdef __linux__
  uint32_t next = (uint32_t)info.tcpi_bytes_received;
#else
  uint32_t next = info.tcpi_rcv_nxt;
#endif
  if(!state->have_tcp) {
    state->next = next;
    state->ooo = info.tcpi_rcv_ooopack;
    state->have_tcp = true;
  }
  n->next_bytes = (uint32_t)(next - state->next);
  n->ooo = (uint32_t)(info.tcpi_rcv_ooopack - state->ooo);
  n->space = info.tcpi_rcv_space;
  return 0;
}

static int
sample_interface(int fd, struct net_state *state, struct net_sample *n) {
  struct sockaddr_in local = {0};
  socklen_t len = sizeof(local);
  if(getsockname(fd, (struct sockaddr *)&local, &len)) {
    return errno;
  }
  if(len != sizeof(local) || local.sin_family != AF_INET) {
    return EAFNOSUPPORT;
  }
  struct ifaddrs *list = NULL;
  if(getifaddrs(&list)) {
    return errno;
  }
  /* Match the connected data socket's IPv4 address first. The counters
   * are on a different, link-layer entry with the same interface name. */
  const char *name = NULL;
  for(struct ifaddrs *p = list; p; p = p->ifa_next) {
    if(p->ifa_addr && p->ifa_addr->sa_family == AF_INET &&
       ((struct sockaddr_in *)p->ifa_addr)->sin_addr.s_addr == local.sin_addr.s_addr) {
      name = p->ifa_name;
      break;
    }
  }
  int error = ENODEV;
  for(struct ifaddrs *p = list; name && p; p = p->ifa_next) {
    if(!p->ifa_data || !p->ifa_addr || !p->ifa_name || strcmp(name, p->ifa_name)) {
      continue;
    }
    struct net_sample cur = {0};
#ifdef __linux__
    if(p->ifa_addr->sa_family != AF_PACKET) {
      continue;
    }
    const struct rtnl_link_stats *d = p->ifa_data;
    cur.rx_bytes = d->rx_bytes;
    cur.tx_bytes = d->tx_bytes;
    cur.rx_packets = d->rx_packets;
    cur.tx_packets = d->tx_packets;
    cur.rx_errors = d->rx_errors;
    cur.rx_drops = d->rx_dropped;
#else
    if(p->ifa_addr->sa_family != AF_LINK) {
      continue;
    }
    const struct if_data *d = p->ifa_data;
    if(d->ifi_datalen < offsetof(struct if_data, ifi_iqdrops) + sizeof(d->ifi_iqdrops)) {
      error = EPROTO;
      break;
    }
    /* The SDK's labels did not match the device. Compare deltas only
     * for the public counter fields ending at ifi_iqdrops. */
    cur.link_len = d->ifi_datalen;
    cur.link[0] = d->ifi_ipackets;
    cur.link[1] = d->ifi_ierrors;
    cur.link[2] = d->ifi_opackets;
    cur.link[3] = d->ifi_oerrors;
    cur.link[4] = d->ifi_collisions;
    cur.link[5] = d->ifi_ibytes;
    cur.link[6] = d->ifi_obytes;
    cur.link[7] = d->ifi_imcasts;
    cur.link[8] = d->ifi_omcasts;
    cur.link[9] = d->ifi_iqdrops;
#endif
    if(!state->have_if) {
      state->base = cur;
      state->have_if = true;
    }
#ifdef __linux__
    n->rx_bytes = cur.rx_bytes - state->base.rx_bytes;
    n->tx_bytes = cur.tx_bytes - state->base.tx_bytes;
    n->rx_packets = cur.rx_packets - state->base.rx_packets;
    n->tx_packets = cur.tx_packets - state->base.tx_packets;
    n->rx_errors = cur.rx_errors - state->base.rx_errors;
    n->rx_drops = cur.rx_drops - state->base.rx_drops;
#else
    n->link_len = cur.link_len;
    if(cur.link_len != state->base.link_len) {
      error = EPROTO;
      break;
    }
    for(size_t j = 0; j < LINK_COUNTERS; ++j) {
      n->link[j] = cur.link[j] - state->base.link[j];
    }
#endif
    error = 0;
    break;
  }
  freeifaddrs(list);
  return error;
}

static bool
same_peer(int data, int observer) {
  struct sockaddr_in a = {0}, b = {0};
  socklen_t alen = sizeof(a), blen = sizeof(b);
  return !getpeername(data, (struct sockaddr *)&a, &alen) &&
         !getpeername(observer, (struct sockaddr *)&b, &blen) &&
         alen == sizeof(a) && blen == sizeof(b) &&
         a.sin_family == AF_INET && b.sin_family == AF_INET &&
         a.sin_addr.s_addr == b.sin_addr.s_addr;
}

/* One observer, no new worker. Pin the descriptor under stats_lock so it
 * cannot be recycled for an unrelated connection. Never keep a pointer to
 * the upload across unlock, or hold either lock during a query or sleep. */
static int
sample_rx(struct rx_report *report, struct net_sample *net, int observer_fd) {
  *report = (struct rx_report){0};
  pthread_mutex_lock(&stats_lock);
  if(sampling || !active || active->next) {
    pthread_mutex_unlock(&stats_lock);
    return 0;
  }
  report->id = active->stats.id;
  if(active->sample_error) {
    report->error = active->sample_error;
    pthread_mutex_unlock(&stats_lock);
    return 1;
  }
  int fd = dup(active->sock);
  if(fd < 0) {
    report->error = active->sample_error = errno;
    pthread_mutex_unlock(&stats_lock);
    return 1;
  }
  struct net_state state = active->net;
  sampling = true;
  pthread_mutex_unlock(&stats_lock);

  if(net && !same_peer(fd, observer_fd)) {
    close(fd);
    pthread_mutex_lock(&stats_lock);
    sampling = false;
    pthread_mutex_unlock(&stats_lock);
    return 0;
  }
  const struct timespec delay = {.tv_nsec = 20000000};
  while(report->count < RX_SAMPLES) {
    if(report->count && nanosleep(&delay, NULL)) {
      report->error = errno;
      break;
    }
    struct rx_sample *s = &report->samples[report->count];
    pthread_mutex_lock(&stats_lock);
    if(!active || active->stats.id != report->id) {
      pthread_mutex_unlock(&stats_lock);
      break;
    }
    s->received = active->stats.received;
    s->calls = active->stats.recv_calls;
    uint64_t start = atomic_load(&active->recv_started);
    uint64_t origin = active->started;
    pthread_mutex_unlock(&stats_lock);

    uint64_t before = now_us();
    int unread = -1;
    if(ioctl(fd, FIONREAD, &unread) < 0) {
      report->error = errno;
      break;
    }
    uint64_t after = now_us();
    if(unread < 0 || !origin || before < origin || after < before) {
      report->error = EIO;
      break;
    }
    s->wall_us = before - origin;
    s->query_us = after - before;
    s->unread = unread;
    if(net) {
      struct net_sample *n = &net[report->count];
      *n = (struct net_sample){0};
      if(!state.tcp_error) {
        state.tcp_error = sample_tcp(fd, &state, n);
      }
      if(!state.if_error) {
        state.if_error = sample_interface(fd, &state, n);
      }
      n->tcp_error = state.tcp_error;
      n->tcp_len = state.tcp_len;
      n->if_error = state.if_error;
      n->net_us = now_us() - after;
    }
    pthread_mutex_lock(&stats_lock);
    if(!active || active->stats.id != report->id) {
      pthread_mutex_unlock(&stats_lock);
      break;
    }
    /* Only attribute bytes to a wait if the same recv was outstanding
     * across the entire query. A completed call waiting on stats_lock
     * has already published recv_returned. */
    if(start && before > start && active->stats.recv_calls == s->calls &&
       !atomic_load(&active->recv_returned)) {
      s->age_us = before - start;
    }
    pthread_mutex_unlock(&stats_lock);
    report->count++;
  }
  close(fd);
  pthread_mutex_lock(&stats_lock);
  if(net && active && active->stats.id == report->id) {
    active->net = state;
  }
  if(report->error && active && active->stats.id == report->id) {
    active->sample_error = report->error;
  }
  sampling = false;
  pthread_mutex_unlock(&stats_lock);
  return 1;
}

int
upload_sample_rx(struct rx_report *report) {
  return sample_rx(report, NULL, -1);
}

int
upload_sample_net(struct rx_report *report, struct net_sample *net, int observer_fd) {
  return sample_rx(report, net, observer_fd);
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
    uint64_t start = now_us();
    atomic_store(&u->recv_started, start);
    ssize_t n = recv(u->sock, dst + used, u->block - used, 0);
    int err = n < 0 ? errno : 0;
    uint64_t returned = now_us();
    atomic_store(&u->recv_returned, returned);
    uint64_t lock_start = now_us();
    pthread_mutex_lock(&stats_lock);
    uint64_t locked = now_us();
    u->stats.recv_lock.since_us = lock_start;
    timer_end(&u->stats.recv_lock, locked);
    u->stats.recv.since_us = start;
    timer_end(&u->stats.recv, returned);
    u->stats.recv_calls++;
    atomic_store(&u->recv_started, 0);
    atomic_store(&u->recv_returned, 0);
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
