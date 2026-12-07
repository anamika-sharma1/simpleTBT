# TBT (tick-by-tick) feed: broadcast and recovery

A single-file C++17 simulation of how an exchange broadcasts a tick-by-tick market-data
feed and how a low-latency receiver recovers from packet loss. It runs in one process on a
simulated microsecond clock, so every run is deterministic. There are no sockets or threads,
but the data structures and protocol logic are the ones real feed handlers use.

## Build & run

    make
    ./tbt                       # 200,000 msgs, 2% loss per line, 3000-msg outage
    ./tbt <msgs> <loss%> <outage_len>
    ./tbt 100000 30 0           # very lossy, no outage
    ./tbt 50000 10 6000         # long outage -> snapshot recovery

It ends with `RESULT: receiver state IDENTICAL to exchange`, comparing a hash chain over
every message plus per-symbol state. Exit code is 0 on success.

## The flow

    EXCHANGE                                      RECEIVER
    publish(): seq++, store in retx ring, ---A--> first arrival wins
               send on BOTH lines         ---B--> seq == next  apply (fast path)
    heartbeat(last_seq) every 100us               seq >  next  park in reorder ring
                                                  seq <  next  duplicate, drop
    serve retransmit from ring  <-- recovery ---  gap open > 150us -> request retransmit
    serve snapshot              --- channel   --> gap too big / too old -> request snapshot

## Patterns and where they are in the code

| Pattern | Code | Why |
|---|---|---|
| Gap-free sequence numbers | `Msg.seq` | the only way to detect loss, reordering, duplicates |
| Fixed-size POD message (32 B) | `struct Msg` | no parsing or allocation; real feeds are packed binary structs |
| Redundant A/B lines, first arrival wins | `Net::send_line`, `Receiver::on_data` | two independent lines make loss on both at once rare, so recovery is rare |
| Preallocated reorder ring indexed by `seq & mask` | `Receiver::ring` | O(1), no allocation, no hash map |
| Fast path for in-order data | `m.seq == next` branch | the common case is a compare and an apply |
| Heartbeats carrying the last seq | `Exchange::heartbeat` | otherwise a lost *last* message is never noticed |
| Gap timer (`GAP_WAIT`) | `Receiver::poll` | waits out line skew, so reordering is not mistaken for loss |
| Retransmission from a ring on a separate channel | `Exchange::on_retx_req` | fixes small gaps without touching the live feed (real systems use TCP here) |
| Snapshot recovery | `on_snap_req`, `on_snapshot` | for gaps too large to buffer or too old to retransmit |
| Hash-chain checksum | `apply()` | proves nothing was lost, duplicated or reordered |

## What you will see in the demo

- Small gaps (one lost message) get a retransmit request after 150 us.
- Duplicates from the second line, plus injected duplicates, are dropped by the `seq < next` check.
- The outage drops 3000 consecutive messages on both lines. That exceeds the 1024-slot
  reorder window, so the receiver asks for a snapshot and jumps forward. Any hole left
  right after the jump is filled by a normal retransmit.

## Simplifications

- One message per datagram (real feeds pack several per packet and use per-stream sequence numbers).
- One stream, no per-symbol channels, no real UDP multicast, no NIC timestamps or kernel bypass.
- Single-threaded; a real handler pins a thread to a core and busy-polls the socket.
- The state is a few counters per symbol, not a full order book.
  (See the order book project for that part.)
