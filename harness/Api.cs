using System.Net.Http.Json;
using System.Text.Json.Serialization;
using Kommander;
using Kommander.Data;
using Kommander.System;

namespace KommanderJepsen.Harness;

// --------------------------------------------------------------------------
// Wire types. Serialized with ASP.NET's web defaults, so every property below
// is camelCase on the wire.
// --------------------------------------------------------------------------

public sealed class ReadRequest
{
    public string Key { get; set; } = "";
}

public sealed class WriteRequest
{
    public string Key { get; set; } = "";
    public string? Value { get; set; }
}

public sealed class CasRequest
{
    public string Key { get; set; } = "";
    public string? Expected { get; set; }
    public string? Value { get; set; }
}

public sealed class AppendRequest
{
    public int Partition { get; set; }
    public string Value { get; set; } = "";
}

public sealed class OpResponse
{
    /// <summary>
    /// The single field every verdict in this suite hangs off. See
    /// <c>kommander.client/response-class</c> for the ok / fail / info mapping,
    /// and DESIGN.md for why getting it wrong invalidates a run in both
    /// directions.
    /// </summary>
    [JsonPropertyName("status")]
    public string Status { get; set; } = "";

    [JsonPropertyName("value")]
    public string? Value { get; set; }

    [JsonPropertyName("index")]
    public long Index { get; set; }

    [JsonPropertyName("partition")]
    public int Partition { get; set; }

    [JsonPropertyName("node")]
    public string? Node { get; set; }

    /// <summary>Set when the request was answered by a peer this node forwarded to.</summary>
    [JsonPropertyName("forwardedTo")]
    public string? ForwardedTo { get; set; }
}

public sealed class EntriesResponse
{
    public string Status { get; set; } = "";
    public int Partition { get; set; }
    public long AppliedIndex { get; set; }

    /// <summary>
    /// The highest log id Kommander physically holds for this partition, whether or not it has
    /// been delivered to this state machine.
    /// </summary>
    /// <remarks>
    /// Reported so the checker can tell two very different things apart. An acknowledged entry
    /// missing from <see cref="Entries"/> means "this node never got it" only if this index is
    /// below it; if the index is at or above it, the entry is <em>on this node</em> and simply was
    /// never delivered — replication succeeded and the apply path did not.
    ///
    /// Without this the two are indistinguishable in a verdict, and they lead investigations in
    /// opposite directions: one is a replication or backfill question, the other is entirely
    /// inside the consumer delivery path. Run 31747187466 spent its budget on the former while the
    /// evidence, once found, pointed at the latter — a follower whose log reached ~203 had been
    /// delivered 47.
    /// </remarks>
    public long LogIndex { get; set; }

    /// <summary>
    /// Highest id at or above <see cref="AppliedIndex"/> that is contiguously present *and*
    /// committed in this node's log. The frontier the apply path could legitimately reach right
    /// now — so <c>CommittedIndex &gt; AppliedIndex</c> means entries were deliverable and were
    /// not delivered.
    /// </summary>
    public long CommittedIndex { get; set; }

    /// <summary>
    /// First id above <see cref="AppliedIndex"/> that is absent from the log, or -1. A gap here
    /// means nothing above it can be delivered no matter what the apply path does; the entry has
    /// to be re-shipped.
    /// </summary>
    public long FirstGapIndex { get; set; }

    /// <summary>
    /// First id above <see cref="AppliedIndex"/> that is present but not committed, or -1, with
    /// its <see cref="RaftLogType"/> in <see cref="FirstUncommittedType"/>. Withholding at this
    /// point is correct behaviour, not a defect — the question it raises is why the entry never
    /// commits.
    /// </summary>
    public long FirstUncommittedIndex { get; set; }

    /// <summary>Log type of <see cref="FirstUncommittedIndex"/>, when there is one.</summary>
    public string? FirstUncommittedType { get; set; }

    /// <summary>
    /// True when the scan hit its bound before finding a gap or an uncommitted entry, so
    /// <see cref="CommittedIndex"/> is a floor rather than the true frontier.
    /// </summary>
    public bool FrontierScanTruncated { get; set; }

    /// <summary>
    /// This partition's compaction floor on this node. Ids at or below it may be absent
    /// legitimately — compacted by a snapshot, or never present — so an absence is only a gap
    /// above it. Reported so the checker can audit that judgement rather than take it on trust.
    /// </summary>
    public long CheckpointFloor { get; set; }

    /// <summary>
    /// Lowest id at or below <see cref="AppliedIndex"/> whose row is still <c>Proposed</c>, or -1.
    /// The node considers this entry committed and serves it; its log does not say so. A node in
    /// this state reads as healthy on every other measure while starving backfill for the whole
    /// partition — see <see cref="ProposedBelowApplied"/>.
    /// </summary>
    public long FirstProposedBelowApplied { get; set; }

    /// <summary>How many such rows the scan found, bounded by the scan limit.</summary>
    public int ProposedBelowApplied { get; set; }

    /// <summary>
    /// Count of stale <c>Proposed</c> duplicates of already-resolved ids this node refused to write
    /// on this partition <b>since the node last started</b>, or -1 when the partition is not hosted
    /// here.
    /// </summary>
    /// <remarks>
    /// <para>Not a fault count. Duplicates of resolved ids arrive legitimately under partitions — a
    /// deposed leader keeps broadcasting in-flight proposals, and the proposal retry can race its
    /// own commit — so a steady trickle is normal. It is reported because the guard that drops them
    /// is silent per-occurrence and load-bearing for correctness: it is what stops a duplicate from
    /// regressing a resolved row to <c>Proposed</c>, after which the write pipeline's truncation
    /// deletes it and leaves a permanent hole below the node's advertised frontier. A trickle and a
    /// storm point at different causes, and without the count both look the same from the verdict.
    /// </para>
    /// <para><b>Zero does not exonerate the guard under a kill nemesis.</b> Kommander keeps this
    /// count in memory, and <c>:kill</c> restarts the whole harness process, so the count restarts
    /// with it. Measured on run 31811192785: the <c>partition</c> job (no restarts) reported 863
    /// against 57 emitted log lines — the counter winning, as intended — while the kill-driven jobs
    /// reported 7 and 5 against 19 and 16 lines, i.e. BELOW the log. Read it as a floor since the
    /// last restart. Under crash faults the node logs' throttled
    /// <c>"Skipped stale Proposed duplicate"</c> lines are the authoritative record.</para>
    /// </remarks>
    public long StaleProposedSkipped { get; set; }

    /// <summary>Set when the frontier scan itself failed; the rest of the response is unaffected.</summary>
    public string? FrontierError { get; set; }

    /// <summary>
    /// Duplicate or below-frontier deliveries this node saw. Exposed rather
    /// than asserted internally: a non-zero count is a finding about
    /// Kommander's exactly-once apply contract, and the checker should be the
    /// thing that says so.
    /// </summary>
    public long Redeliveries { get; set; }

    /// <summary>
    /// Indices this node was handed but could not decode. An entry missing from
    /// <see cref="Entries"/> means "Kommander never delivered it" only if its
    /// index is absent here too — otherwise the harness dropped it, and the
    /// finding is a different one.
    /// </summary>
    public List<long> Undecodable { get; set; } = [];

    /// <summary>
    /// Deliveries carrying another component's log type. Non-zero is normal.
    /// </summary>
    public long Foreign { get; set; }

    public List<EntryDto> Entries { get; set; } = [];
}

public sealed class EntryDto
{
    public long Index { get; set; }
    public string? Value { get; set; }

    /// <summary>The entry's HLC timestamp. See <see cref="StateMachine.AppliedEntry"/>.</summary>
    public HlcDto? Time { get; set; }
}

public sealed class HlcDto
{
    public int N { get; set; }
    public long L { get; set; }
    public uint C { get; set; }
}

public sealed class MembershipResponse
{
    public string Status { get; set; } = "";
    public long MembershipVersion { get; set; }
    public string LocalRole { get; set; } = "";
    public string LocalEndpoint { get; set; } = "";
    public bool Joined { get; set; }

    /// <summary>
    /// Whether the node has applied the partition map. <see cref="LocalRole"/> does not say so:
    /// Kommander reports Voter from boot until a roster is committed (version 0), and
    /// <see cref="Joined"/> is true as soon as the node has registered with discovery.
    /// </summary>
    public bool Initialized { get; set; }

    public List<MemberDto> Members { get; set; } = [];
}

public sealed class MemberDto
{
    public string Endpoint { get; set; } = "";
    public int NodeId { get; set; }
    public string Role { get; set; } = "";
}

// --------------------------------------------------------------------------
// Handlers
// --------------------------------------------------------------------------

/// <summary>
/// The client API the Jepsen workloads drive: a linearizable register over the
/// replicated key/value state machine, and a raw per-partition log append.
/// </summary>
/// <summary>
/// One partition's storage verdict and the two numbers it turns on. <c>Watermark</c> and
/// <c>LogIndex</c> are reported for every verdict, not only for a quarantine: a node that lost
/// acknowledged entries and reports <c>Healthy</c> is exactly what the lost-tail test looks for, and
/// its verdict alone cannot show that.
/// </summary>
public sealed class PartitionStorageDto
{
    [JsonPropertyName("partition")]
    public int Partition { get; set; }

    /// <summary>A <see cref="RaftPartitionStorageState"/> name, or <c>not-hosted</c>.</summary>
    [JsonPropertyName("state")]
    public string State { get; set; } = "";

    [JsonPropertyName("reason")]
    public string? Reason { get; set; }

    /// <summary>The persisted acknowledged-presence watermark, or -1 when there is none.</summary>
    [JsonPropertyName("watermark")]
    public long Watermark { get; set; } = -1;

    /// <summary>The highest log id the WAL holds, or -1 when the read failed.</summary>
    [JsonPropertyName("logIndex")]
    public long LogIndex { get; set; } = -1;

    /// <summary>The exception type when a WAL read failed. A damaged engine can throw here.</summary>
    [JsonPropertyName("readError")]
    public string? ReadError { get; set; }
}

public sealed class StorageResponse
{
    [JsonPropertyName("status")]
    public string Status { get; set; } = "ok";

    [JsonPropertyName("node")]
    public string? Node { get; set; }

    /// <summary>The engine's message when it fail-stopped on a <c>Corruption</c> status.</summary>
    [JsonPropertyName("failStopReason")]
    public string? FailStopReason { get; set; }

    [JsonPropertyName("partitions")]
    public List<PartitionStorageDto> Partitions { get; set; } = [];
}

public sealed class Api(IRaft raft, StateMachine sm, HarnessOptions options, IHttpClientFactory clients, ILogger<Api> logger)
{
    /// <summary>Marks a request that a peer already forwarded, so forwarding never loops.</summary>
    public const string ForwardedHeader = "X-Jepsen-Forwarded";

    private static readonly TimeSpan ApplyWait = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan LeaderWait = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Kommander's <see cref="RaftOperationStatus"/> as a kebab-case string. The
    /// enum is reproduced on the wire verbatim rather than pre-classified here
    /// so that the ok/fail/info decision lives in exactly one reviewed place —
    /// <c>kommander.client/response-class</c> — instead of being split across
    /// two languages.
    /// </summary>
    private static string Kebab(RaftOperationStatus status) => status switch
    {
        RaftOperationStatus.Success => "success",
        RaftOperationStatus.Errored => "errored",
        RaftOperationStatus.NodeIsNotLeader => "node-is-not-leader",
        RaftOperationStatus.LeaderInOldTerm => "leader-in-old-term",
        RaftOperationStatus.LeaderAlreadyElected => "leader-already-elected",
        RaftOperationStatus.LogsFromAnotherLeader => "logs-from-another-leader",
        RaftOperationStatus.ActiveProposal => "active-proposal",
        RaftOperationStatus.ProposalNotFound => "proposal-not-found",
        RaftOperationStatus.ProposalTimeout => "proposal-timeout",
        RaftOperationStatus.ReplicationFailed => "replication-failed",
        RaftOperationStatus.Pending => "pending",
        RaftOperationStatus.ProposalQueueFull => "proposal-queue-full",
        RaftOperationStatus.RestoreInProgress => "restore-in-progress",
        RaftOperationStatus.PartitionMoved => "partition-moved",
        RaftOperationStatus.StaleMembership => "stale-membership",
        RaftOperationStatus.ConcurrentMembershipChange => "concurrent-membership-change",
        RaftOperationStatus.InsufficientVoters => "insufficient-voters",
        RaftOperationStatus.LogMismatch => "log-mismatch",
        RaftOperationStatus.SnapshotRequired => "snapshot-required",
        RaftOperationStatus.OperationCancelled => "operation-cancelled",
        _ => "unknown-" + (int)status
    };

    private OpResponse Local(string status) =>
        new() { Status = status, Node = raft.GetLocalNodeName() };

    // ----------------------------------------------------------------------
    // Routing
    // ----------------------------------------------------------------------

    /// <summary>
    /// Where should this partition's request be handled?
    /// </summary>
    /// <remarks>
    /// The Jepsen client talks to whichever node its process is bound to and
    /// stays there for the whole run, so the harness has to route. Returning
    /// "ask someone else" instead would turn every non-leader op into a
    /// <c>:fail</c> and the history would be mostly noise about routing rather
    /// than about consensus.
    /// </remarks>
    private async Task<(bool local, string? leader)> Route(int partitionId, CancellationToken ct)
    {
        if (await raft.AmILeaderQuick(partitionId).ConfigureAwait(false))
            return (true, raft.GetLocalEndpoint());

        try
        {
            using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(LeaderWait);

            string leader = await raft.WaitForLeader(partitionId, cts.Token).ConfigureAwait(false);

            if (string.IsNullOrEmpty(leader))
                return (false, null);

            return (string.Equals(leader, raft.GetLocalEndpoint(), StringComparison.Ordinal), leader);
        }
        catch (OperationCanceledException)
        {
            return (false, null);
        }
    }

    /// <summary>
    /// Proxies the request body to the partition leader's harness API.
    /// </summary>
    /// <remarks>
    /// A forward introduces its own indeterminacy: if the response is lost the
    /// proposal may still have committed. That is why a failed forward answers
    /// <c>forward-failed</c> (mapped to <c>:info</c>) and never <c>:fail</c>.
    /// </remarks>
    private async Task<OpResponse> Forward<T>(string leaderEndpoint, string path, T body, CancellationToken ct)
    {
        string host = leaderEndpoint.Split(':')[0];
        string url = $"http://{host}:{options.HttpPort}{path}";

        try
        {
            HttpClient http = clients.CreateClient("forward");

            using HttpRequestMessage request = new(HttpMethod.Post, url)
            {
                Content = JsonContent.Create(body)
            };
            request.Headers.Add(ForwardedHeader, "1");

            using HttpResponseMessage response = await http.SendAsync(request, ct).ConfigureAwait(false);

            if (!response.IsSuccessStatusCode)
                return Local("forward-failed");

            OpResponse? forwarded = await response.Content
                .ReadFromJsonAsync<OpResponse>(ct)
                .ConfigureAwait(false);

            if (forwarded is null)
                return Local("forward-failed");

            forwarded.ForwardedTo = leaderEndpoint;
            return forwarded;
        }
        catch (Exception ex)
        {
            logger.LogWarning("forward to {Leader} failed: {Message}", leaderEndpoint, ex.Message);
            return Local("forward-failed");
        }
    }

    // ----------------------------------------------------------------------
    // Key/value
    // ----------------------------------------------------------------------

    /// <summary>
    /// Which partition owns <paramref name="key"/>, or null if this node cannot
    /// say yet.
    /// </summary>
    /// <remarks>
    /// <c>GetPartitionKey</c> throws until the node has a partition map to
    /// resolve the key's hash range against, which is the normal state for the
    /// first seconds after boot and again while a split or merge is in flight.
    /// Letting that escape would surface as a 500 and be recorded as an
    /// unhandled exception rather than as the routing miss it is.
    /// </remarks>
    private int? PartitionFor(string key)
    {
        try
        {
            return raft.GetPartitionKey(key);
        }
        catch (RaftException)
        {
            return null;
        }
    }

    public async Task<OpResponse> Read(ReadRequest req, bool forwarded, CancellationToken ct)
    {
        if (PartitionFor(req.Key) is not int partitionId)
            return Local("no-partition-map");

        (bool local, string? leader) = await Route(partitionId, ct).ConfigureAwait(false);

        if (!local)
        {
            if (forwarded || leader is null)
                return Local(leader is null ? "no-leader" : "not-leader");

            return await Forward(leader, "/kv/read", req, ct).ConfigureAwait(false);
        }

        // A leader that has been partitioned into a minority keeps believing it
        // leads until it *receives* a higher-term message, so AmILeader alone
        // would happily serve stale state as an authoritative read. This is the
        // Raft read-index round; without it the register workload would report
        // stale reads that are the harness's fault, not Kommander's.
        if (!await raft.ConfirmLeadershipAsync(partitionId, ct).ConfigureAwait(false))
            return Local("leadership-unconfirmed");

        OpResponse response = Local("ok");
        response.Partition = partitionId;
        response.Value = sm.Read(req.Key);
        response.Index = sm.AppliedIndex(partitionId);
        return response;
    }

    public Task<OpResponse> Write(WriteRequest req, bool forwarded, CancellationToken ct) =>
        PartitionFor(req.Key) is int partitionId
            ? Propose(
                partitionId,
                new LogEntry { Op = "set", Key = req.Key, Value = req.Value },
                req, "/kv/write", forwarded, expectOutcome: false, ct)
            : Task.FromResult(Local("no-partition-map"));

    public Task<OpResponse> Cas(CasRequest req, bool forwarded, CancellationToken ct) =>
        PartitionFor(req.Key) is int partitionId
            ? Propose(
                partitionId,
                new LogEntry { Op = "cas", Key = req.Key, Expected = req.Expected, Value = req.Value },
                req, "/kv/cas", forwarded, expectOutcome: true, ct)
            : Task.FromResult(Local("no-partition-map"));

    public Task<OpResponse> Append(AppendRequest req, bool forwarded, CancellationToken ct)
    {
        // Partition 0 is reserved for replicated system configuration; a client
        // proposal there is rejected by Kommander, and silently accepting the
        // request would produce a run where every append failed for a reason
        // that has nothing to do with the property under test.
        //
        // Application partitions are 1..InitialPartitions *inclusive* — the
        // system partition is extra, not one of the N. An exclusive bound here
        // silently drops the last partition from the workload's key space.
        if (req.Partition < 1 || req.Partition > options.InitialClusterPartitions)
            return Task.FromResult(Local("invalid-partition"));

        return Propose(
            req.Partition,
            new LogEntry { Op = "append", Value = req.Value },
            req, "/log/append", forwarded, expectOutcome: false, ct);
    }

    /// <summary>
    /// The single write path: route, replicate, wait for local apply, report.
    /// </summary>
    private async Task<OpResponse> Propose<TRequest>(
        int partitionId,
        LogEntry entry,
        TRequest request,
        string path,
        bool forwarded,
        bool expectOutcome,
        CancellationToken ct)
    {
        (bool local, string? leader) = await Route(partitionId, ct).ConfigureAwait(false);

        if (!local)
        {
            if (forwarded || leader is null)
                return Local(leader is null ? "no-leader" : "not-leader");

            return await Forward(leader, path, request, ct).ConfigureAwait(false);
        }

        RaftReplicationResult result;
        try
        {
            result = await raft
                .ReplicateLogs(partitionId, StateMachine.JepsenLogType, StateMachine.Encode(entry), autoCommit: true, cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The proposal may have been appended and may still commit. There is
            // exactly one safe answer here and it is not ":fail".
            logger.LogWarning("replicate threw on partition {Partition}: {Message}", partitionId, ex.Message);
            return Local("errored");
        }

        OpResponse response = Local(Kebab(result.Status));
        response.Partition = partitionId;
        response.Index = result.LogIndex;

        if (!result.Success)
            return response;

        bool applied = await sm.WaitApplied(partitionId, result.LogIndex, ApplyWait, ct).ConfigureAwait(false);

        if (!expectOutcome)
        {
            // Quorum committed the entry, so it *is* the cluster's state whether
            // or not this node's apply loop has caught up. Reporting :info here
            // would be conservative to the point of dishonesty and would bloat
            // Knossos's search for nothing.
            response.Status = "ok";
            return response;
        }

        if (!applied)
        {
            // The entry committed, but a conditional entry's *effect* is only
            // known once it is applied — this node cannot yet say whether the
            // comparison held.
            response.Status = "apply-timeout";
            return response;
        }

        response.Status = sm.Outcome(partitionId, result.LogIndex) switch
        {
            ApplyOutcome.Applied => "ok",
            ApplyOutcome.Mismatch => "cas-mismatch",
            _ => "apply-timeout"
        };

        return response;
    }

    // ----------------------------------------------------------------------
    // Introspection
    // ----------------------------------------------------------------------

    /// <summary>
    /// How far above the applied frontier the raw WAL is scanned to locate the first gap or
    /// uncommitted entry. Bounded because this runs on a final read against a node that may hold a
    /// very long tail, and the answer only needs the *first* discontinuity.
    /// </summary>
    private const int FrontierScanLimit = 8192;

    public EntriesResponse Entries(int partitionId)
    {
        long applied = sm.AppliedIndex(partitionId);

        EntriesResponse response = new()
        {
            Status = "ok",
            Partition = partitionId,
            AppliedIndex = applied,
            // Read from Kommander, not from this state machine: the whole point is to compare what
            // the node holds against what it delivered.
            LogIndex = raft.WalAdapter.GetMaxLog(partitionId),
            StaleProposedSkipped = raft.GetStaleProposedSkippedCount(partitionId),
            Redeliveries = sm.Redeliveries(partitionId),
            Undecodable = [.. sm.Undecodable(partitionId)],
            Foreign = sm.Foreign
        };

        DescribeFrontier(partitionId, applied, response);

        foreach (StateMachine.AppliedEntry e in sm.Entries(partitionId))
            response.Entries.Add(new EntryDto
            {
                Index = e.Index,
                Value = e.Value,
                Time = new HlcDto { N = e.Time.N, L = e.Time.L, C = e.Time.C }
            });

        return response;
    }

    /// <summary>
    /// Walks the raw WAL upward from the applied frontier and records where it stops being
    /// contiguously committed, and why.
    /// </summary>
    /// <remarks>
    /// A node that has applied fewer entries than it holds gives no clue, on its own, about which
    /// of several unrelated defects is in play. This separates them by reading the log directly:
    ///
    /// <list type="bullet">
    ///   <item>a missing id — the log is not contiguous, so nothing above it can be delivered and
    ///     only the leader re-shipping it can help;</item>
    ///   <item>a present but still <c>Proposed</c> id — replication succeeded and the entry was
    ///     never committed, so the delivery path is correctly withholding;</item>
    ///   <item>neither, with entries committed above the applied frontier — the entries are
    ///     deliverable and were not delivered, which is a defect in the apply path.</item>
    /// </list>
    ///
    /// Those three lead to three different subsystems, and six consecutive investigations picked
    /// the wrong one because the applied count alone cannot tell them apart.
    ///
    /// Reported as facts rather than a verdict. Absences in an *uncommitted* tail can be legitimate
    /// (a rolled-back proposal is deleted), so the checker decides what a given combination means.
    /// </remarks>
    private void DescribeFrontier(int partitionId, long applied, EntriesResponse response)
    {
        response.FirstGapIndex = -1;
        response.FirstUncommittedIndex = -1;
        response.CommittedIndex = applied;

        long scanFrom = applied + 1;

        List<RaftLog> tail;
        long floor;
        try
        {
            tail = raft.WalAdapter.ReadLogsRange(partitionId, scanFrom, FrontierScanLimit);
            floor = raft.WalAdapter.GetLastCheckpoint(partitionId);
        }
        catch (Exception ex)
        {
            // Introspection must never take down a final read: without it the checker loses the
            // entries it came for, which matter more than this diagnostic.
            response.FrontierError = ex.GetType().Name;
            return;
        }

        response.CheckpointFloor = floor;

        DescribeAppliedTail(partitionId, applied, floor, response);

        long expected = scanFrom;

        foreach (RaftLog entry in tail.OrderBy(e => e.Id))
        {
            if (entry.Id < scanFrom)
                continue;

            if (entry.Id != expected)
            {
                // An absent id is only a gap ABOVE the compaction floor. At or below it the entry
                // was compacted away by a snapshot, or never existed, and the log legitimately
                // starts higher — so the run of ids from `expected` to this entry is not missing
                // data and must not be reported as such. This mirrors exactly how
                // DrainCommittedAppliesAsync classifies the same situation; without it a node whose
                // log begins above 1 reports a spurious gap at 1, which is what run 31761087203
                // did on five node/partitions at once.
                if (expected > floor)
                {
                    response.FirstGapIndex = expected;
                    return;
                }

                expected = entry.Id;
            }

            if (entry.Type is not (RaftLogType.Committed or RaftLogType.CommittedCheckpoint))
            {
                response.FirstUncommittedIndex = entry.Id;
                response.FirstUncommittedType = entry.Type.ToString();
                return;
            }

            response.CommittedIndex = entry.Id;
            expected++;
        }

        response.FrontierScanTruncated = tail.Count >= FrontierScanLimit;
    }

    /// <summary>
    /// Looks *below* the applied frontier for rows still marked <c>Proposed</c>.
    /// </summary>
    /// <remarks>
    /// A node can consider an entry committed — its in-memory frontier is past it, it has been
    /// delivered to the consumer, and it is served in reads — while the row on disk is still
    /// <c>Proposed</c>. That node looks perfectly healthy from every frontier above:
    /// <see cref="DescribeFrontier"/> starts at <c>AppliedIndex + 1</c> and cannot see it, so it
    /// reports <c>:caught-up</c>.
    ///
    /// It is nonetheless the state that starves an entire partition. <c>GetRangeAsync</c> filters
    /// uncommitted rows, so a leader in this state serves backfill reads that skip the range, the
    /// batch is non-contiguous, and no follower missing those entries can ever be repaired. Every
    /// other replica shows a gap and the responsible node shows nothing.
    ///
    /// <c>RolledBack</c> rows below the frontier are deliberately not counted: the drain advances
    /// over them without delivering, which is correct and ordinary. Only entries still in limbo —
    /// <c>Proposed</c> / <c>ProposedCheckpoint</c> — indicate the disagreement.
    /// </remarks>
    private void DescribeAppliedTail(int partitionId, long applied, long floor, EntriesResponse response)
    {
        response.FirstProposedBelowApplied = -1;

        if (applied <= 0)
            return;

        long from = floor > 0 ? floor + 1 : 1;
        if (from > applied)
            return;

        List<RaftLog> below;
        try
        {
            below = raft.WalAdapter.ReadLogsRange(partitionId, from, FrontierScanLimit);
        }
        catch (Exception ex)
        {
            response.FrontierError ??= ex.GetType().Name;
            return;
        }

        int proposed = 0;

        foreach (RaftLog entry in below.OrderBy(e => e.Id))
        {
            if (entry.Id > applied)
                break;

            if (entry.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
            {
                if (response.FirstProposedBelowApplied < 0)
                    response.FirstProposedBelowApplied = entry.Id;

                proposed++;
            }
        }

        response.ProposedBelowApplied = proposed;
    }

    public MembershipResponse Membership()
    {
        ClusterMembership membership = raft.GetMembership();

        MembershipResponse response = new()
        {
            Status = "ok",
            MembershipVersion = membership.MembershipVersion,
            LocalRole = raft.LocalRole.ToString(),
            LocalEndpoint = raft.GetLocalEndpoint(),
            Joined = raft.Joined,
            Initialized = raft.IsInitialized
        };

        foreach (ClusterMember m in membership.Members)
            response.Members.Add(new MemberDto
            {
                Endpoint = m.Endpoint,
                NodeId = m.NodeId,
                Role = m.Role.ToString()
            });

        return response;
    }

    /// <summary>
    /// Every partition's storage verdict on this node, system partition included. Read-only, so it
    /// is served without a start flag. A failed WAL read is reported, not thrown: this endpoint exists
    /// to describe a damaged node.
    /// </summary>
    public StorageResponse Storage()
    {
        StorageResponse response = new()
        {
            Node = raft.GetLocalNodeName(),
            FailStopReason = raft.WalAdapter.GetFailStopReason()
        };

        for (int partition = 0; partition <= options.InitialClusterPartitions; partition++)
        {
            RaftPartitionStorageHealth? health = raft.GetPartitionStorageHealth(partition);

            PartitionStorageDto dto = new()
            {
                Partition = partition,
                State = health?.State.ToString() ?? "not-hosted",
                Reason = health?.Reason
            };

            try
            {
                dto.Watermark = raft.WalAdapter.GetAcknowledgedPresence(partition);
                dto.LogIndex = raft.WalAdapter.GetMaxLog(partition);
            }
            catch (Exception ex)
            {
                dto.ReadError = ex.GetType().Name;
            }

            response.Partitions.Add(dto);
        }

        return response;
    }
}
