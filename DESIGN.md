# Design notes

Why these tests are shaped the way they are, and the limits you will hit when
running them. Read this before trusting — or dismissing — a red result.

## Kommander is a library, so the suite ships a server

`Kommander.Server` maps only the inter-node Raft transport
(`/v1/raft/append-logs`, `/request-vote`, `/get-leader/{p}`, …) and runs a demo
`ReplicationService` that replicates `"Hello, World!"` in a loop. There is no
client-facing state machine, so there is nothing for a linearizability checker
to be linearizable *about*.

`harness/` fills that gap: an ASP.NET host that constructs a `RaftManager`,
applies committed entries to a replicated key/value map via
`OnReplicationReceived` / `OnLogRestored`, and exposes read / write / CAS and a
raw per-partition append.

**This means the harness is part of the trusted computing base of every
verdict.** A bug in it produces a red run that is not Kommander's fault. Three
decisions carry that weight, and each is deliberate:

### Reads go through the read-index round

`AmILeader` and `AmILeaderQuick` report *local belief*. A leader partitioned
into a minority keeps believing it leads until it **receives** a higher-term
message, so a read gated on them serves stale state as an authoritative
success — a linearizability violation manufactured by the harness.

Every read therefore gates on `ConfirmLeadershipAsync`, which performs a
same-term quorum ack round and waits for the local applied frontier to cover the
commit index observed at confirmation time (Raft dissertation §6.4). An
unconfirmed read answers `leadership-unconfirmed`, which the client records as
`:fail` — a read that asserts nothing.

### CAS is decided at apply time, not at propose time

The tempting implementation evaluates the comparison on the leader and
replicates the *resolved* absolute write. It is unsound. A leader can read the
current value, be deposed, watch another leader commit a write, be re-elected in
a later term, and only then have its proposal accepted — deciding the comparison
against a value that is no longer current. The resulting history is
non-linearizable because of the harness.

So a CAS is replicated as *condition plus intent* and evaluated identically on
every replica when the entry reaches its log position. The proposer learns the
outcome by waiting for its own apply and reading the recorded result for that
index. This also removes any need for leader-side key locking.

### The harness routes; the client does not

Each Jepsen client is bound to one node for the whole run. A node that does not
lead the key's partition forwards the request to the leader over HTTP rather
than answering "ask someone else" — otherwise most operations in a 5-node
cluster would be `:fail` and the history would be about routing, not consensus.

Forwarding introduces its own indeterminacy: a lost response may still have
committed. That is why a failed forward answers `forward-failed`, mapped to
`:info`, never `:fail`.

**A consequence worth knowing:** forwarding assumes every node serves the client
API on the same port, which is true in the Docker topology (distinct hostnames,
shared ports) and false if you run several harnesses on one host with different
`--http-port` values. In that setup only the leader answers and everything else
reports `not-leader`.

## Error classification is the whole ballgame

`kommander.client/response-class` decides whether a write outcome is definite or
unknown. Getting it wrong in either direction invalidates the analysis: `:fail`
on an operation that later commits produces phantom violations, and `:ok` on one
that never commits hides real ones.

The rule is asymmetric on purpose. A status is `:fail` only when the rejection
provably happened *before* anything could be appended to any log — routing
misses, admission control, membership-layer rejections, and a `cas-mismatch`
(which is a statement about applied state, not an inference). **Everything else
is `:info`.** A wrong `:fail` manufactures violations; a wrong `:info` only
costs search time.

The indeterminate cases that actually show up under a nemesis are
`proposal-timeout`, `replication-failed`, `forward-failed`, and `apply-timeout`
— the last being a CAS that committed but whose *effect* this node had not yet
applied, so whether the comparison held is genuinely unknown.

`NodeIsNotLeader` is classified `:fail` because Kommander checks leadership
before creating the entry. If that ever stops being true, this is the first line
to revisit.

## Transport is plaintext, and TLS is not under test

Kommander defaults to `RequireTls = true` on the inter-node transport. The
harness sets `RequireTls = false` and `GrpcScheme = "http://"` so Raft traffic
is h2c.

This is not laziness. A TLS handshake failure and a network partition are
indistinguishable in a history, and only one of them is the fault under test. A
suite that ran over TLS would attribute certificate problems to consensus. Node
authentication (`SharedSecret`, `MutualTls`) is a separate axis and is left at
its default; testing it would be a different suite.

The client API is on a **different port** (8081) from Raft (8082) for the same
reason: a partition of 8082 breaks replication while client connections survive,
so an operation's outcome is decided by consensus rather than by the test's own
transport dying.

## The harness must not block Kestrel from binding

Under minimal hosting the web host's own hosted service is registered during
`builder.Build()` — **after** anything registered with `AddHostedService`. A
hosted service that blocks in `StartAsync` therefore delays Kestrel from
binding. Since joining a cluster means waiting for peers who are themselves
waiting to bind, every node blocks forever with no port open and no error.

`ClusterService` is a `BackgroundService` for exactly this reason:
`BackgroundService.StartAsync` returns as soon as `ExecuteAsync` first yields.

The consequence for tests is that a node answers `/health` long before it is
useful, so `kommander.db/await-cluster!` waits for a committed **Voter** role,
not for the port. The role alone is not enough: Kommander reports `Voter` for
every node until a roster is committed. The check therefore also requires a
roster version above 0 and a node that has applied the partition map.

## A node must not exit unless the nemesis stops it

A node that boots from static discovery waits in `JoinCluster` for a leader.
Kommander stops that wait after 60 s by default, and the nemesis can keep a
majority down for longer. The harness sets a timeout longer than any run, so a
surviving node does not exit because of a fault on its peers.

If a join does fail, the harness exits immediately. A graceful host shutdown can
take 30 s. During that time the node refuses connections but still sends vote
requests, and `:start` does nothing because the process still exists.

## Partitions are 1..N inclusive; 0 is the system partition

`InitialPartitions = 4` yields application partitions 1, 2, 3 **and** 4, plus
the reserved system partition 0. An exclusive upper bound silently drops the
last partition from the workload's key space, and a proposal to partition 0 is
rejected by Kommander — a run where every append failed for a reason unrelated
to the property under test.

## Log-append checks less than it could, on purpose

**Gaps are legal.** The index space is shared with entries this workload never
wrote: checkpoints, system-partition traffic, promotion barriers, other clients.
A node's applied sequence is expected to skip indices, so a "no gaps" check
would fail every run while testing nothing Kommander claimed.

**Order across partitions is not a property.** Each partition is an independent
Raft group; there is no global order to violate.

What remains are four properties that hold under any interleaving: replica
agreement at an index (Log Matching), presence of every acknowledged entry on
every node that answers, no value applied twice, and monotonic application.

**A node that did not answer the final read cannot lose anything.** It is
excluded rather than treated as empty — otherwise a slow restart becomes a
fabricated durability violation.

**The final read waits for a condition, not a duration.** A re-joined Learner
must be backfilled and promoted before the comparison means anything, and this
used to be bought with a fixed sleep. A constant can only ever be tuned against
one machine, and this one was: 90 s came from a 4-CPU Docker Desktop VM, where
partition-fault runs left a node behind by 53 entries at 30 s and by 5 at 60 s.
On a hosted CI runner it was not enough, and the first nightly turned every
`log-append` job red with losses that were only lag.

The wait now polls every node's applied frontier and ends when each of them has
reached the highest index the cluster *acknowledged* for that partition — the
exact point past which a tail loss is impossible, because an acknowledged entry
missing from a position the node has already applied past is a hole by
definition. Note this is strictly stronger than waiting for the frontiers to
*agree*: five replicas can agree perfectly and still sit below the high-water
mark together, which is precisely the run where every node reports the same
missing tail.

`--recovery-time` is now the deadline on that wait rather than its length, so
raising it costs nothing on a healthy run and the value no longer needs to be
tuned. A run that hits the deadline records `:converged? false` in
`:convergence`, which is what makes the `:tail-losses` count below it readable:
converged, a tail loss is a real missing entry; not converged, the run ran out
of patience and proved nothing. Nodes that are silent or still catching up both
hold the wait open — a silent node cannot produce a false violation, but it is
one more replica to compare against, and four is a weaker check than five.

A partition that holds a storage verdict also holds the wait open, because a
replica can catch up before its quarantine lifts. The first `lost-tail` runs on
Kommander 1.13.1 took the final read about 2 s after the heal and reported a repair
in progress as a stuck verdict. The victim's repair took up to about 8 s. A verdict
that remains at the deadline is in `:quarantined`, and it does not change
`:converged?`.

**A hole is not a truncated tail, and the verdict says which it found.** An
acknowledged entry missing at an index *below* what the node has already applied
is a hole: the node moved past that position without ever applying it, and no
amount of further waiting fills it in. An entry missing *beyond* the node's
frontier is a tail loss, which is exactly what a replica that had not finished
catching up looks like. Both fail the run, but `:holes` is evidence on its own
while a `:tail-losses` count must be read against `:convergence`: with
`:converged? true` the replicas had caught up and the entries really are gone,
and with `:converged? false` the run hit its deadline and the count proves
nothing. Reporting them as one number invites both mistakes: filing a tuning
artifact as a data-loss bug, and dismissing a real one as slowness.

**The harness proves it did not eat the entry itself.** `StateMachine.Apply`
declines payloads it cannot decode, and that path deliberately does *not* advance
the applied frontier — which produces a hole with the same fingerprint as one
Kommander caused. Declined indices are therefore recorded and served as
`undecodable`, and every lost entry is tagged `:harness-dropped`. A non-empty
`:undecodable` fails the run on its own: a harness that silently drops
deliveries makes every other property here vacuous.

**A run with too few appends is `:unknown`, not clean.** Every property above is
trivially satisfied by a history in which nothing was acknowledged, so without a
floor a botched setup reads as a pass.

## Knossos memory is the practical limit

Search cost is driven by per-key concurrency and by the number of
*indeterminate* (`:info`) operations — not by wall-clock time. Turn
`--concurrency-per-key` down before anything else, keep `-Xmx` below the VM's
actual RAM (a heap larger than the machine gets the JVM OOM-killed by the kernel
with no Java stack trace at all, which looks like a mysterious hang), and prefer
a longer run at lower density over a dense one that cannot be checked.

`--concurrency` must be an exact multiple of `--concurrency-per-key`;
`jepsen.independent` asserts at start-up otherwise.

**An unanalyzable history proves nothing.** `:valid? :unknown` is not a pass.

## Durability

Runs fsync the WAL by default. `--disable-wal-sync-writes` turns that off, at
which point a node that is SIGKILLed may legitimately lose acknowledged writes —
a finding about the flag rather than about Kommander. Run it as a separate,
weaker-expectation test rather than mixing the two.

## Membership churn is weaker than it looks when combined

The membership nemesis refuses to act unless the cluster is fully formed, which
a cluster missing a partitioned or killed node is not. Combined with `partition`
or `kill`, most membership operations therefore decline. That is the
conservative choice — churn is only exercised from a healthy state — but it
means you must read the `:leave` values in the history before concluding a
combined run tested membership at all.

The `:removed` field records whether the roster actually shrank, verified
against a *surviving* node. An unverified leave is exactly how a no-op nemesis
passes for a working one.

## Clock skew goes through the harness, not the kernel

Jepsen's `:clock` fault calls `settimeofday`. Every container on a host shares
one kernel clock, so under Docker that fault moves all five nodes together: a
cluster-wide jump, never skew *between* nodes. A run with it enabled can pass
without testing skew at all. It also moves the host's clock, which on Docker
Desktop means the whole VM. `:clock` is therefore not in `all`. Use it only on
separate VMs, with `docker/compose.clock.yml` granting `CAP_SYS_TIME`.

`:skew` is the fault to use. A node started with `--enable-clock-skew` feeds its
hybrid logical clock (HLC) from `SkewedClock`, which adds an offset the nemesis
sets over `/debug/clock`. The offset is per process, so the skew is real and per
node, and it needs no privileges. The nemesis bumps a random subset of nodes by
up to about 262 s either way, strobes some, and resets others, with the same
spread as `jepsen.nemesis.time`.

Only the HLC moves. That covers the same ground as the kernel fault: every
elapsed-time gate in Kommander (election timeouts, heartbeat freshness, the
leadership lease) runs on `Stopwatch` ticks, which `settimeofday` does not move
either.

What skew can break is HLC order, not Raft order, so the register and
log-append verdicts alone would not see it. The log-append checker therefore
also checks, per partition, that stamps strictly increase with the log index
(`:hlc-regressions`) and that every node holds the same stamp for the same entry
(`:hlc-diverged`). `:hlc-checked` counts the stamps it saw; 0 means the harness
build reported none and both checks were vacuous.

Every nemesis operation records each node's `:hlc-lead`: how far its HLC runs
ahead of true time. A node with no offset of its own and a large lead was pulled
forward by a peer. That is the evidence that the skew propagated rather than
staying local to the node that was bumped.

The offset lives in the harness process, so a node killed while skewed restarts
on true time. That is a wall-clock correction across a restart, which is the
case Kommander's persisted HLC floor exists for. `--faults skew,kill` is the
combination that tests it.

## Storage verdicts are checked in every run

Kommander reports a storage verdict for each partition
(`IRaft.GetPartitionStorageHealth`). `kommander.storage` fails a run with no disk
damage if any node reaches a verdict. A false quarantine takes a voter out of
elections, and the other checkers do not see that.

The check has two sources, because each one misses a case:

- **Node logs.** A quarantine that a repair or a restart cleared is on record
  only here. The scan depends on Kommander's message text. If the text changes,
  the scan finds nothing and reports nothing.
- **`/debug/storage` at the final read.** This does not depend on message text,
  but it shows only the state at the end of the run. Only `log-append` takes this
  reading. `:storage-checked` counts the partitions it read, and 0 means this half
  did nothing.

## The lost-tail fault damages a real file

`--faults lost-tail` is one directed sequence, not a random fault. The docstring
in `kommander.nemesis.lost-tail` gives the steps. The cluster acknowledges entries
that only a bare majority holds. The victim in that majority then loses those
entries from its disk, restarts, and decides an election on the other side.

A real truncation also removes the watermark, because the rows and the watermark
share one write batch in one log. Before Kommander 1.13.1 a victim therefore
reported `Healthy`, voted a second time in the same term, and acknowledged entries
were overwritten (Vorpal `a516525b`). Kommander's tests at that time raised the
watermark through the API and did not see this. Only real file damage can test the
detection. Since 1.13.1 a sync ledger and a hard-state ledger outside the log detect
the loss and restore the vote. The fault cuts only the log, and it leaves the
ledgers intact.

After the rejoin, a correct cluster has no leader, because the quarantined victim
refuses to vote. Zero acknowledged appends in that period are the expected result.
The nemesis heals in the middle of the run, so clients also write to the repaired
cluster.

Two checkers give separate answers:

- `kommander.storage` answers "did the victim detect the loss?". `:damage` in its
  verdict lists each partition with a shorter log. `:undetected` is the subset
  that reported `Healthy`.
- The log-append checker answers "what did the loss do to acknowledged entries?".

The victim's verdict is read while the victim has no peers, because a peer can
replicate entries and hide the loss. A run where the victim lost nothing is
`:unknown`, because the test injected no fault.

`--wal-backend solarium` runs the same test on `SolariumWAL`. The adapter comes
from the `SolariumDb.Kommander` package, and the Kommander reference in the harness
satisfies its dependency, so the adapter runs on the Kommander under test. On an
adapter with no watermark (0.1.6 and earlier) the storage checker reports
`:unknown`, because it has no record of what the victim acknowledged. The
log-append checker still fails that run. Set `SolariumVersion` at build time to
choose the adapter.

The fault runs alone, on `log-append` only, and `all` does not include it. Any
other fault can heal or reshape the network in the middle of the sequence.
`--time-limit` must be at least 60 s, or the sequence does not reach the restart
and the verdict is `:unknown`. Use at least 90 s, so that clients write for some
time after the heal at about 66 s.

## Why CI is not a per-PR gate

Jepsen results are nondeterministic, and a slow, contended runner manufactures
indeterminate operations a fast machine would never produce. As a required check
it would go red for reasons unrelated to the change under review, and a check
people learn to ignore is worse than no check.

A red nightly means "download the artifact and look at the history", not "this
PR is broken".
