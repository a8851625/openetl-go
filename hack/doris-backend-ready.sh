#!/bin/sh
# SHOW BACKENDS heartbeat alone precedes the first storage report.
# Read named columns so a live backend with no reported disks is not ready.
doris_backend_ready() {
  awk -F '\t' '
    NR == 1 {
      for (i = 1; i <= NF; i++) {
        if ($i == "Alive") alive = i
        if ($i == "AvailCapacity") avail = i
        if ($i == "TotalCapacity") total = i
      }
      next
    }
    alive && avail && total && tolower($alive) == "true" &&
      ($avail + 0) > 0 && ($total + 0) > 0 { ready = 1 }
    END { exit !ready }
  '
}
