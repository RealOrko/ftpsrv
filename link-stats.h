/* SPDX-License-Identifier: GPL-3.0-or-later */
#pragma once

#include <errno.h>
#include "upload.h"

/* PS5 RXNET2 calibration, 176-byte AF_LINK records only. Counter
 * positions D/F/I/J tracked RX/TX packets and RX/TX bytes respectively.
 * There is no independently verified error or drop field on this layout. */
static inline int
ps5_link_counters(struct net_sample *cur, unsigned length,
                  uint64_t d, uint64_t f, uint64_t i, uint64_t j) {
  if(length != 176 || d > INT64_MAX || f > INT64_MAX ||
     i > INT64_MAX || j > INT64_MAX) {
    return EPROTO;
  }
  cur->link_len = length;
  cur->rx_packets = d;
  cur->tx_packets = f;
  cur->rx_bytes = i;
  cur->tx_bytes = j;
  return 0;
}

/* A size match is insufficient. Check each new transfer against TCP
 * progress before labelling the link readings usable. A small allowance
 * covers the time between queries and driver accounting batches. */
static inline int
ps5_link_check(struct net_sample *n, int tcp_error) {
  n->rx_errors = n->rx_drops = -1;
  n->if_valid = 0;
  if(n->rx_bytes < 0 || n->tx_bytes < 0 ||
     n->rx_packets < 0 || n->tx_packets < 0) {
    return EPROTO;
  }
  if(tcp_error || n->next_bytes < 1024 * 1024) {
    return 0;
  }
  if(!n->rx_packets || !n->tx_packets ||
     n->rx_bytes < n->next_bytes - 256 * 1024 ||
     n->rx_bytes / n->rx_packets < 40 || n->rx_bytes / n->rx_packets > 2048 ||
     n->tx_bytes / n->tx_packets < 40 || n->tx_bytes / n->tx_packets > 2048) {
    return EPROTO;
  }
  n->if_valid = 1;
  return 0;
}
