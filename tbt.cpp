// tbt.cpp - tick-by-tick (TBT) market-data feed: how an exchange broadcasts it and how
// a low-latency receiver survives packet loss.  Single file, no dependencies.
// Everything runs in one process on a simulated microsecond clock so runs are
// deterministic; the data structures are the same ones a real feed handler uses.
//
//   EXCHANGE                                         RECEIVER (feed handler)
//   --------                                         -----------------------
//   publish(): seq++, apply to own state,            on_data(): first-arrival wins
//   store in retransmission ring,   --- line A --->    seq == next  -> apply (fast path)
//   send on BOTH redundant lines    --- line B --->    seq >  next  -> park in reorder ring
//   heartbeat(last_seq) every 100us                    seq <  next  -> duplicate, drop
//                                                    gap open > GAP_WAIT -> ask for retransmit
//   serve_retx(from,to) from ring  <-- recovery ---  gap too big / data too old -> ask for snapshot
//   serve_snapshot()               --- channel --->  load snapshot, jump forward, resume
//
// Patterns used: sequence numbers, fixed-size POD messages, A/B line arbitration,
// preallocated power-of-two ring buffers indexed by (seq & mask), heartbeats to expose
// tail loss, gap timer (reorder vs. loss), retransmission + snapshot recovery, and a
// hash-chain checksum to prove the receiver ended up bit-identical to the exchange.

#include <algorithm>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <queue>
#include <vector>

using u8 = std::uint8_t;  using u16 = std::uint16_t;
using u32 = std::uint32_t; using u64 = std::uint64_t; using i32 = std::int32_t;

// ---------------- configuration (times are simulated microseconds) ----------------
constexpr u32 NSYM          = 8;
constexpr u32 REORDER       = 1024;   // receiver reorder window   (power of two)
constexpr u32 RETX_RING     = 8192;   // exchange retransmit store (power of two)
constexpr u64 GAP_WAIT      = 150;    // wait this long before calling a gap "loss" (> line skew)
constexpr u64 RETX_TIMEOUT  = 500;    // re-ask if a retransmit request produced nothing
constexpr u64 RECOVERY_LEG  = 100;    // one-way latency of the recovery channel
constexpr u64 HEARTBEAT_US  = 100;

// ---------------- wire message: fixed-size POD, no parsing, memcpy-able ----------------
enum MsgType : u8 { NEW = 1, CANCEL = 2, TRADE = 3, HEARTBEAT = 4 };
struct Msg {
    u64 seq;        // gap-free, strictly increasing; 0 = "empty slot"
    u64 order_id;
    i32 price;
    u32 qty;
    u16 symbol;
    u8  type;
    u8  pad[5];
};
static_assert(sizeof(Msg) == 32, "keep messages two-per-cache-line");

// ---------------- application state both sides must agree on ----------------
struct SymState { i32 last_px; i32 open; u64 volume; };
struct State { SymState sym[NSYM]; u64 hash; u64 seq; };   // hash = chain over every msg, in order

static inline void mix(u64& h, u64 x) { h ^= x + 0x9e3779b97f4a7c15ull + (h << 6) + (h >> 2); }
static inline void apply(State& s, const Msg& m) {
    SymState& y = s.sym[m.symbol];
    if (m.type == NEW) ++y.open;
    else if (m.type == CANCEL) --y.open;
    else { y.volume += m.qty; y.last_px = m.price; }
    mix(s.hash, m.seq);
    mix(s.hash, ((u64)m.type << 48) | ((u64)m.symbol << 32) | m.qty);
    mix(s.hash, m.order_id);
    mix(s.hash, (u32)m.price);
    s.seq = m.seq;
}

static void logf(u64 now, const char* fmt, ...) {
    std::printf("[t=%8lluus] ", (unsigned long long)now);
    va_list ap; va_start(ap, fmt); std::vprintf(fmt, ap); va_end(ap);
    std::putchar('\n');
}

// ---------------- simulated network: two lossy multicast lines + a reliable recovery channel ----------------
enum Kind : u8 { DATA, RETX_REQ, RETX_RESP, RETX_REJECT, SNAP_REQ, SNAP_RESP };
struct Event { u64 t, order; Kind kind; u8 line; Msg msg; u64 a, b; u32 snap; };
struct Later { bool operator()(const Event& x, const Event& y) const {
    return x.t != y.t ? x.t > y.t : x.order > y.order; } };

struct Net {
    std::priority_queue<Event, std::vector<Event>, Later> q;
    std::vector<State> snaps;
    u64 counter = 0, rng = 0x9e3779b97f4a7c15ull;
    double loss = 0.02, dup = 0.01;
    u64 base[2] = {50, 60}, jitter = 30;          // jitter => reordering
    u64 outage_lo = 0, outage_hi = 0;             // both lines dead for seq in [lo,hi)
    u64 lost[2] = {0, 0}, outage_drops = 0, dups_sent = 0;

    double rnd() { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return (rng >> 11) * (1.0 / 9007199254740992.0); }
    void push(Event e) { e.order = counter++; q.push(e); }

    void schedule(int line, const Msg& m, u64 now) {
        Event e{}; e.t = now + base[line] + (u64)(rnd() * jitter); e.kind = DATA; e.line = (u8)line; e.msg = m; push(e);
    }
    void send_line(int line, const Msg& m, u64 now) {
        if (m.seq >= outage_lo && m.seq < outage_hi) { ++outage_drops; return; }
        if (rnd() < loss) { ++lost[line]; return; }
        schedule(line, m, now);
        if (rnd() < dup) { ++dups_sent; schedule(line, m, now); }
    }
    void to_exchange(Kind k, u64 a, u64 b, u64 now) { Event e{}; e.t = now + RECOVERY_LEG; e.kind = k; e.a = a; e.b = b; push(e); }
};

// ---------------- the exchange ----------------
class Exchange {
public:
    State st{};
    u64 seq = 0;

    void publish(u64 now, Net& n) {
        Msg m{};
        m.seq = ++seq;
        const u64 r = next_rand();
        m.symbol = (u16)(r % NSYM);
        const u32 k = (u32)((r >> 8) % 10);
        const SymState& y = st.sym[m.symbol];
        if (k < 5 || (k < 8 && y.open <= 0)) { m.type = NEW;   m.order_id = ++order_ctr; }
        else if (k < 8)                      { m.type = CANCEL; m.order_id = 1 + (r >> 20) % order_ctr; }
        else                                 { m.type = TRADE;  m.order_id = 1 + (r >> 20) % order_ctr; }
        m.price = 10000 + (i32)((r >> 16) % 200) - 100;
        m.qty   = 1 + (u32)((r >> 32) % 500);

        apply(st, m);                                  // exchange's own truth
        ring[m.seq & (RETX_RING - 1)] = m;             // retransmission store (overwrites oldest)
        n.send_line(0, m, now);                        // same packet on redundant line A ...
        n.send_line(1, m, now);                        // ... and line B
    }
    void heartbeat(u64 now, Net& n) {                  // carries last seq; lets receivers see tail loss
        Msg h{}; h.type = HEARTBEAT; h.seq = seq;
        n.send_line(0, h, now); n.send_line(1, h, now);
    }
    void on_retx_req(u64 from, u64 to, u64 now, Net& n) {
        to = std::min(to, seq);
        if (seq - from >= RETX_RING) {                 // already overwritten: cannot help
            Event e{}; e.t = now + RECOVERY_LEG; e.kind = RETX_REJECT; n.push(e); return;
        }
        for (u64 s = from; s <= to; ++s) {
            Event e{}; e.t = now + RECOVERY_LEG; e.kind = RETX_RESP; e.line = 2; e.msg = ring[s & (RETX_RING - 1)]; n.push(e);
        }
    }
    void on_snap_req(u64 now, Net& n) {                // copy of current state, tagged with its seq
        n.snaps.push_back(st);
        Event e{}; e.t = now + RECOVERY_LEG; e.kind = SNAP_RESP; e.snap = (u32)(n.snaps.size() - 1); n.push(e);
    }
private:
    Msg ring[RETX_RING]{};
    u64 order_ctr = 0, rng = 88172645463325252ull;
    u64 next_rand() { rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17; return rng; }
};

// ---------------- the receiver (feed handler) ----------------
class Receiver {
public:
    explicit Receiver(Net& n) : net(n) {}
    State st{};
    u64 next = 1;                  // next seq we must apply
    u64 highest = 0;               // highest seq we know exists (data or heartbeat)
    // stats
    u64 delivered = 0, parked = 0, dups = 0, won[3] = {0, 0, 0};
    u64 retx_reqs = 0, snap_reqs = 0, snaps_applied = 0, too_far = 0;

    // Hot path: called for every datagram from line A, line B, or the retransmit stream.
    void on_data(const Msg& m, int src, u64 now) {
        if (m.type == HEARTBEAT) { highest = std::max(highest, m.seq); check_gap(now); return; }
        if (m.seq < next) { ++dups; return; }                    // already applied (other line / retx)
        highest = std::max(highest, m.seq);
        if (m.seq >= next + REORDER) { ++too_far; check_gap(now); return; }   // cannot buffer
        if (m.seq == next) {                                     // FAST PATH: in order
            ++won[src]; apply(st, m); ++next; ++delivered; drain();
        } else {                                                 // early: park in reorder ring
            Msg& slot = ring[m.seq & (REORDER - 1)];
            if (slot.seq == m.seq) { ++dups; return; }
            slot = m; ++won[src]; ++parked;
        }
        check_gap(now);
    }
    void on_reject(u64 now) { request_snapshot(now, "retransmit data too old"); }
    void on_snapshot(const State& s, u64 now) {
        snap_pending = false;
        if (s.seq < next) return;                                // we already got past it
        st = s; next = s.seq + 1; ++snaps_applied;
        for (auto& slot : ring) if (slot.seq && slot.seq <= s.seq) slot.seq = 0;   // drop stale parked msgs
        highest = std::max(highest, s.seq);
        gap_since = 0; retx_until = 0;
        logf(now, "RECEIVER  snapshot applied, jumped to seq %llu", (unsigned long long)s.seq);
        drain(); check_gap(now);
    }
    // Called every tick: the gap timer.
    void poll(u64 now) {
        if (!gap_since || snap_pending || now - gap_since < GAP_WAIT || now < retx_until) return;
        u64 first = next, last = next;                           // request EVERY hole in [next, highest]
        for (u64 s = next; s <= highest; ) {
            if (ring[s & (REORDER - 1)].seq == s) { ++s; continue; }
            u64 e = s;
            while (e + 1 <= highest && ring[(e + 1) & (REORDER - 1)].seq != e + 1) ++e;
            net.to_exchange(RETX_REQ, s, e, now);
            if (s == next) { first = s; last = e; }
            s = e + 1;
        }
        retx_until = now + RETX_TIMEOUT; ++retx_reqs;
        if (retx_log_budget > 0) {
            logf(now, "RECEIVER  gap, asking retransmit [%llu..%llu]%s", (unsigned long long)first,
                 (unsigned long long)last, --retx_log_budget == 0 ? "  (further retransmit logs hidden)" : "");
        }
    }
private:
    Net& net;
    Msg ring[REORDER]{};
    u64 gap_since = 0, gap_next = 0, retx_until = 0;
    bool snap_pending = false;
    int retx_log_budget = 6;

    void drain() {                                               // apply parked msgs that became contiguous
        for (;;) {
            Msg& s = ring[next & (REORDER - 1)];
            if (s.seq != next) break;
            apply(st, s); s.seq = 0; ++next; ++delivered;
        }
    }
    void check_gap(u64 now) {
        if (highest < next) { gap_since = 0; return; }           // nothing missing
        if (highest - next >= REORDER) { request_snapshot(now, "gap exceeds reorder window"); return; }
        if (!gap_since || gap_next != next) { gap_since = now; gap_next = next; }   // new hole: restart timer
    }
    void request_snapshot(u64 now, const char* why) {
        if (snap_pending) return;
        snap_pending = true; ++snap_reqs;
        net.to_exchange(SNAP_REQ, 0, 0, now);
        logf(now, "RECEIVER  asking SNAPSHOT (%s): next=%llu highest=%llu", why,
             (unsigned long long)next, (unsigned long long)highest);
    }
};

int main(int argc, char** argv) {
    const u64 N      = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 200000;
    const double pct = argc > 2 ? std::atof(argv[2]) : 2.0;
    const u64 outage = argc > 3 ? std::strtoull(argv[3], nullptr, 10) : 3000;

    Net net; net.loss = pct / 100.0;
    if (outage) { net.outage_lo = N / 2; net.outage_hi = N / 2 + outage; }
    Exchange ex; Receiver rx(net);
    std::printf("TBT demo: %llu msgs @ 1 msg/us, %.2f%% loss per line, dup 1%%, jitter %lluus, "
                "outage of %llu msgs on both lines at seq %llu\n\n",
                (unsigned long long)N, pct, (unsigned long long)net.jitter, (unsigned long long)outage,
                (unsigned long long)net.outage_lo);

    u64 now = 0;
    while (rx.next <= N && now < N + 5000000) {
        ++now;
        if (ex.seq < N) ex.publish(now, net);                    // exchange emits one msg per us
        if (now % HEARTBEAT_US == 0) ex.heartbeat(now, net);
        while (!net.q.empty() && net.q.top().t <= now) {         // deliver everything due
            Event e = net.q.top(); net.q.pop();
            switch (e.kind) {
                case DATA: case RETX_RESP: rx.on_data(e.msg, e.kind == DATA ? e.line : 2, e.t); break;
                case RETX_REQ:    ex.on_retx_req(e.a, e.b, e.t, net); break;
                case RETX_REJECT: rx.on_reject(e.t); break;
                case SNAP_REQ:    ex.on_snap_req(e.t, net); break;
                case SNAP_RESP:   rx.on_snapshot(net.snaps[e.snap], e.t); break;
            }
        }
        rx.poll(now);
    }

    const bool ok = std::memcmp(&ex.st, &rx.st, sizeof(State)) == 0 && rx.next == N + 1;
    std::printf("\n---- summary ----\n");
    std::printf("published %llu | applied in order: %llu (rest came via snapshot)\n",
                (unsigned long long)N, (unsigned long long)rx.delivered);
    std::printf("lost on wire: lineA=%llu lineB=%llu outage=%llu | dup datagrams sent=%llu\n",
                (unsigned long long)net.lost[0], (unsigned long long)net.lost[1],
                (unsigned long long)net.outage_drops, (unsigned long long)net.dups_sent);
    std::printf("first-arrival wins: A=%llu B=%llu retransmit=%llu | duplicates dropped=%llu | parked out-of-order=%llu\n",
                (unsigned long long)rx.won[0], (unsigned long long)rx.won[1], (unsigned long long)rx.won[2],
                (unsigned long long)rx.dups, (unsigned long long)rx.parked);
    std::printf("recovery: retransmit requests=%llu | snapshot requests=%llu applied=%llu | too-far drops=%llu\n",
                (unsigned long long)rx.retx_reqs, (unsigned long long)rx.snap_reqs,
                (unsigned long long)rx.snaps_applied, (unsigned long long)rx.too_far);
    std::printf("hash exchange=%016llx receiver=%016llx\n", (unsigned long long)ex.st.hash, (unsigned long long)rx.st.hash);
    std::printf("RESULT: %s\n", ok ? "receiver state IDENTICAL to exchange" : "MISMATCH");
    return ok ? 0 : 1;
}
