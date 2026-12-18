using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Text;
using SteamKit2;
using SteamKit2.Authentication;
using SteamKit2.Discovery;
using SteamKit2.Internal;

// Shared multi-AppId Steam CM Broker (SteamKit2 3.5.0) with runtime hot-register/unregister,
// owner-scoped ticket leases, immutable startup bindings snapshot, and graceful overload handling.
internal static class SessionBroker {
 static readonly object output = new();
 sealed record PendingGuard(string Id, TaskCompletionSource<string> Completion);
 sealed record TicketLease(string Lease, string ClientId, uint AppId, string Identity, SteamAuthTicket.TicketInfo Info);

 static readonly ConcurrentDictionary<string, PendingGuard> guards = new();
 static readonly ConcurrentDictionary<string, CancellationTokenSource> authentications = new();
 static readonly ConcurrentDictionary<string, byte> revokedClients = new(StringComparer.Ordinal);
 static readonly TicketLeaseLedger leaseLedger = new();
 static IReadOnlyDictionary<string, string>? immutableBindings;

 static readonly Regex EndpointRegex = new(@"\A(?:cmp|ext)\d+-[a-z0-9]+\.steamserver\.net:(?:443|27\d{3})\z", RegexOptions.Compiled);

 internal static bool ValidEndpoint(string? endpoint) =>
  !string.IsNullOrEmpty(endpoint) && EndpointRegex.IsMatch(endpoint);

 internal static bool ValidProxyFingerprint(string? fp) {
  if (string.IsNullOrEmpty(fp)) return true;
  if (fp.Length > 256) return false;
  foreach (var ch in fp) {
   if (char.IsControl(ch)) return false;
  }
  return true;
 }

 internal static bool CanReuseSession(
  bool alive,
  string existingAccount,
  long existingRevision,
  string existingEndpoint,
  string existingProxyFingerprint,
  string existingLocalProxyUri,
  string existingNetworkMode,
  string reqAccount,
  long reqRevision,
  string reqEndpoint,
  string reqProxyFingerprint,
  string reqLocalProxyUri,
  string reqNetworkMode
 ) {
  return alive
   && string.Equals(existingAccount, reqAccount, StringComparison.Ordinal)
   && existingRevision == reqRevision
   && string.Equals(existingEndpoint, reqEndpoint, StringComparison.Ordinal)
   && string.Equals(existingProxyFingerprint, reqProxyFingerprint, StringComparison.Ordinal)
   && string.Equals(existingLocalProxyUri, reqLocalProxyUri, StringComparison.Ordinal)
   && string.Equals(existingNetworkMode, reqNetworkMode, StringComparison.Ordinal);
 }

 internal static bool ShouldDisconnectSession(
  string currentGeneration,
  long currentTakeoverSeq,
  string? targetGeneration,
  long? expectedTakeoverSeq
 ) {
  if (string.IsNullOrEmpty(targetGeneration)) return true;
  if (!string.Equals(currentGeneration, targetGeneration, StringComparison.Ordinal)) return false;
  if (expectedTakeoverSeq.HasValue && currentTakeoverSeq != expectedTakeoverSeq.Value) return false;
  return true;
 }

 internal static DateTimeOffset? ComputeDeadlineUtc(string op, int timeoutMs, DateTimeOffset nowUtc) =>
  ComputeDeadlineUtc(op, timeoutMs, 0, nowUtc);

 internal static DateTimeOffset? ComputeDeadlineUtc(string op, int timeoutMs, long deadlineUnixMs, DateTimeOffset nowUtc) {
  int maxMs = op switch {
   "connect" => 45_000,
   "ticket" => 40_000,
   "acquire-game" => 45_000,
   _ => 0
  };
  if (maxMs == 0) return null;
  DateTimeOffset? fromTimeout = timeoutMs > 0
   ? nowUtc.AddMilliseconds(Math.Clamp(timeoutMs, 500, maxMs))
   : null;
  if (deadlineUnixMs > 0) {
   DateTimeOffset abs;
   try { abs = DateTimeOffset.FromUnixTimeMilliseconds(deadlineUnixMs); }
   catch (ArgumentOutOfRangeException) { abs = nowUtc.AddMilliseconds(maxMs); }
   var upperBound = nowUtc.AddMilliseconds(maxMs);
   if (abs > upperBound) abs = upperBound;
   if (fromTimeout is DateTimeOffset rel && rel < abs) return rel;
   return abs;
  }
  return fromTimeout;
 }

 internal static TimeSpan ComputeStageWait(DateTimeOffset? deadlineUtc, int defaultCapMs, string stageName, DateTimeOffset nowUtc) {
  if (deadlineUtc is DateTimeOffset dl) {
   var rem = dl - nowUtc;
   if (rem <= TimeSpan.Zero) throw new TimeoutException(stageName + "_timeout");
   return rem < TimeSpan.FromMilliseconds(defaultCapMs) ? rem : TimeSpan.FromMilliseconds(defaultCapMs);
  }
  return TimeSpan.FromMilliseconds(defaultCapMs);
 }

 internal static void EnsureNotExpired(DateTimeOffset? deadlineUtc, string stageName, DateTimeOffset nowUtc) {
  if (deadlineUtc is DateTimeOffset dl && nowUtc >= dl) {
   throw new TimeoutException(stageName + "_timeout");
  }
 }

 internal enum LeaseLookupStatus {
  NotFound,
  OwnerMismatch,
  Active,
  AlreadyReleased,
  AlreadyClosed,
 }

 internal readonly record struct LeaseLookupResult(LeaseLookupStatus Status, string SessionGeneration);

 // Bounded owner-scoped ticket lease ledger so `op == "release"` can authorize by
 // `(clientId, steamId, lease)` independently of `networkRevision` and return
 // idempotent success for already-released or session-closed leases while strictly
 // rejecting cross-owner releases.
 internal sealed class TicketLeaseLedger {
  enum State { Active, Released, SessionClosed }
  sealed class Entry {
   internal readonly string LeaseId;
   internal readonly string SteamId;
   internal readonly string SessionGeneration;
   internal readonly string ClientId;
   internal State State;
   internal Entry(string leaseId, string steamId, string sessionGeneration, string clientId) {
    LeaseId = leaseId;
    SteamId = steamId;
    SessionGeneration = sessionGeneration;
    ClientId = clientId;
    State = State.Active;
   }
  }

  const int MaxHistoricalEntries = 16384;
  readonly object gate = new();
  readonly Dictionary<string, Entry> entries = new(StringComparer.Ordinal);
  readonly Queue<string> historicalOrder = new();

  internal void Register(string leaseId, string steamId, string sessionGeneration, string clientId) {
   lock (gate) {
    entries[leaseId] = new Entry(leaseId, steamId, sessionGeneration, clientId);
   }
  }

  internal LeaseLookupResult Lookup(string clientId, string steamId, string leaseId) {
   if (string.IsNullOrEmpty(leaseId)) return new(LeaseLookupStatus.NotFound, "");
   lock (gate) {
    if (!entries.TryGetValue(leaseId, out var entry)) return new(LeaseLookupStatus.NotFound, "");
    if (!string.Equals(entry.ClientId, clientId, StringComparison.Ordinal) ||
        !string.Equals(entry.SteamId, steamId, StringComparison.Ordinal)) {
     return new(LeaseLookupStatus.OwnerMismatch, entry.SessionGeneration);
    }
    return entry.State switch {
     State.Active => new(LeaseLookupStatus.Active, entry.SessionGeneration),
     State.Released => new(LeaseLookupStatus.AlreadyReleased, entry.SessionGeneration),
     State.SessionClosed => new(LeaseLookupStatus.AlreadyClosed, entry.SessionGeneration),
     _ => new(LeaseLookupStatus.NotFound, "")
    };
   }
  }

  internal void MarkReleased(string leaseId) {
   lock (gate) {
    if (entries.TryGetValue(leaseId, out var entry) && entry.State == State.Active) {
     entry.State = State.Released;
     TrackHistoricalLocked(leaseId);
    }
   }
  }

  internal void MarkGenerationClosed(string steamId, string sessionGeneration) {
   lock (gate) {
    foreach (var entry in entries.Values) {
     if (entry.State == State.Active &&
         string.Equals(entry.SteamId, steamId, StringComparison.Ordinal) &&
         string.Equals(entry.SessionGeneration, sessionGeneration, StringComparison.Ordinal)) {
      entry.State = State.SessionClosed;
      TrackHistoricalLocked(entry.LeaseId);
     }
    }
   }
  }

  void TrackHistoricalLocked(string leaseId) {
   historicalOrder.Enqueue(leaseId);
   while (historicalOrder.Count > MaxHistoricalEntries) {
    var oldest = historicalOrder.Dequeue();
    if (entries.TryGetValue(oldest, out var e) && e.State != State.Active) {
     entries.Remove(oldest);
    }
   }
  }
 }

 internal sealed class SessionDisconnectedException : Exception {
  internal string Stage { get; }
  internal string Endpoint { get; }
  internal string Reason { get; }
  internal bool? UserInitiated { get; }
  internal EResult? LoggedOffResult { get; }

  internal SessionDisconnectedException(
   string stage,
   string endpoint,
   string reason,
   bool? userInitiated = null,
   EResult? loggedOffResult = null,
   Exception? inner = null
  ) : base(reason, inner) {
   Stage = stage;
   Endpoint = endpoint;
   Reason = reason;
   UserInitiated = userInitiated;
   LoggedOffResult = loggedOffResult;
  }
 }

 static void Emit(object value) {
  lock (output) {
   Console.WriteLine(JsonSerializer.Serialize(value));
   Console.Out.Flush();
  }
 }

 static (int Chunks, int Bytes) EmitInventory(string request, string steamId, string json) {
  var bytes = Encoding.UTF8.GetBytes(json);
  try {
   if (bytes.Length > 16 * 1024 * 1024) throw new InvalidOperationException("Inventory payload exceeds 16 MiB limit");
   int count = 0;
   for (int offset = 0, index = 0; offset < bytes.Length; offset += 4096, index++, count++)
    Emit(new { request, steamId, kind = "inventory-chunk", index, data = Convert.ToBase64String(bytes, offset, Math.Min(4096, bytes.Length - offset)) });
   return (count, bytes.Length);
  } finally { Array.Clear(bytes); }
 }

 static IReadOnlyDictionary<string, string>? LoadBindingsOnce() {
  var file = Environment.GetEnvironmentVariable("TBH_BINDINGS_FILE");
  if (string.IsNullOrWhiteSpace(file) || !File.Exists(file)) return null;
  var parsed = JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(file));
  if (parsed == null) return null;
  // Validate 1-to-1 SteamID uniqueness once at load time
  var seenIds = new HashSet<string>(StringComparer.Ordinal);
  foreach (var kv in parsed) {
   if (!Regex.IsMatch(kv.Key, @"\A[a-zA-Z0-9_]{1,64}\z") ||
       !Regex.IsMatch(kv.Value, @"\A7656119\d{10}\z") ||
       !seenIds.Add(kv.Value)) {
    throw new InvalidOperationException("Invalid or duplicate entry in TBH_BINDINGS_FILE");
   }
  }
  return new ReadOnlyDictionary<string, string>(parsed);
 }

 internal sealed class Command {
  public string request { get; set; } = "";
  public string op { get; set; } = "";
  public string clientId { get; set; } = "default";
  public string account { get; set; } = "";
  public string steamId { get; set; } = "";
  public string refreshToken { get; set; } = "";
  public string endpoint { get; set; } = "";
  public string password { get; set; } = "";
  public string code { get; set; } = "";
  public bool cancel { get; set; }
  public bool confirm { get; set; }
  public bool playing { get; set; }
  public string guardId { get; set; } = "";
  internal long VerificationExpiresAt;
  public string lease { get; set; } = "";
  public bool ensureFreeLicense { get; set; }
  public AccountNetworkProfile? network { get; set; }
  public long networkRevision { get; set; }
  public string proxyFingerprint { get; set; } = "";
  public string sessionGeneration { get; set; } = "";
  public long? expectedTakeoverSeq { get; set; }
  public ulong? expectedLeaseSeq { get; set; }
  public bool preserveTickets { get; set; }
  public uint appId { get; set; }
  private string _identity = "";
  public string identity { get => _identity; set => _identity = value ?? ""; }
  public int timeoutMs { get; set; }
  public long deadlineUnixMs { get; set; }
  internal DateTimeOffset? DeadlineUtc;
 }

 static readonly HashSet<string> GlobalAdminOps = new(StringComparer.Ordinal) {
  "register-game", "unregister-game", "list-games", "release-client-all"
 };

 static readonly HashSet<string> AllowedOps = new(StringComparer.Ordinal) {
  "connect", "disconnect", "status", "guard",
  "acquire-game", "release-game", "release-client", "release-client-all", "game-presence",
  "ticket", "release", "subscription-proof", "web",
  "inventory-details", "inventory-definitions",
  "register-game", "unregister-game", "list-games"
 };

 // Note: `release-game` is intentionally NOT in GameScopedOps so cleanup always succeeds
 // even if `unregister-game` ran concurrently.
 static readonly HashSet<string> GameScopedOps = new(StringComparer.Ordinal) {
  "acquire-game", "ticket", "subscription-proof", "inventory-details", "inventory-definitions"
 };

 internal static bool Valid(Command c) {
  if (!Regex.IsMatch(c.request, @"\A[0-9a-f-]{36}\z")) return false;
  if (!Regex.IsMatch(c.clientId, @"\A[a-zA-Z0-9._-]{1,64}\z")) return false;
  if (!AllowedOps.Contains(c.op)) return false;
  if (GlobalAdminOps.Contains(c.op)) {
   if (c.op == "register-game") return c.appId > 0 && GameRegistry.ValidIdentity(c.identity);
   if (c.op == "unregister-game") return c.appId > 0;
   return true;
  }
  if (!Regex.IsMatch(c.steamId, @"\A7656119\d{10}\z")) return false;
  if (c.ensureFreeLicense && c.op != "ticket") return false;
  if (c.op == "game-presence" && c.playing && !GameRegistry.IsAllowed(c.appId, c.identity)) return false;
  if (GameScopedOps.Contains(c.op)) {
   if (!GameRegistry.IsAllowed(c.appId, c.identity)) return false;
  }
  return true;
 }

 internal static async Task<int> Run() {
  var sessions = new ConcurrentDictionary<string, Session>();
  var tails = new Dictionary<string, Task>();
  var jobs = new List<Task>();
  using var localDpapi = new LocalDpapiProtocol(Emit);
  try {
   immutableBindings = LoadBindingsOnce();
   Emit(LocalDpapiProtocol.Ready());
   Emit(new { kind = "steam-hub-broker-ready-v1", loginId = GameRegistry.LoginId, allowedGames = GameRegistry.All() });
   string? line;
   while ((line = await Console.In.ReadLineAsync()) != null) {
    if (line.Length > 16384) {
     Emit(new { request = "", ok = false, stage = "input", result = 0, resultName = "LINE_TOO_LONG" });
     continue;
    }
    if (localDpapi.TryHandle(line)) { line = ""; continue; }
    Command c;
    try {
     c = JsonSerializer.Deserialize<Command>(line) ?? throw new InvalidOperationException();
    } catch {
     Emit(new { request = "", ok = false, stage = "parse", result = 0, resultName = "INVALID_JSON" });
     line = "";
     continue;
    }
    line = "";
    if (!Valid(c)) {
     c.refreshToken = "";
     c.password = "";
     c.code = "";
     Emit(new { request = c.request, steamId = c.steamId, ok = false, stage = "validate", result = 0, resultName = "INVALID_COMMAND_OR_UNREGISTERED_APP" });
     continue;
    }
    if (GlobalAdminOps.Contains(c.op)) {
     if (c.op == "register-game") {
      var ok = GameRegistry.Register(c.appId, c.identity, c.clientId);
      Emit(new { request = c.request, ok, op = c.op, appId = c.appId, identity = c.identity, allowedGames = GameRegistry.All(), resultName = ok ? "" : "CONFLICTING_GAME_IDENTITY" });
     } else if (c.op == "unregister-game") {
      var (ok, fullyRemoved) = GameRegistry.Unregister(c.appId, c.clientId);
      int purgedTickets = 0;
      if (ok && fullyRemoved) {
       foreach (var s in sessions.Values) {
        if (s.Alive) purgedTickets += s.ReleaseApp(c.appId);
       }
      }
      Emit(new { request = c.request, ok, fullyRemoved, purgedTickets, op = c.op, appId = c.appId, allowedGames = GameRegistry.All() });
     } else if (c.op == "release-client-all") {
      // Permanently revoke this monotonic clientId FIRST so no queued or late command can acquire leases.
      revokedClients[c.clientId] = 1;
      // Wait for all currently queued per-account tasks to drain so no in-flight Handle() races cleanup.
      var snapshotTails = tails.Values.Where(t => !t.IsCompleted).ToArray();
      if (snapshotTails.Length > 0) {
       try { await Task.WhenAll(snapshotTails).WaitAsync(TimeSpan.FromSeconds(10)); }
       catch (TimeoutException) {
        Emit(new { request = c.request, ok = false, op = c.op, clientId = c.clientId, stage = "drain", result = 0, resultName = "DRAIN_TIMEOUT" });
        continue;
       }
       catch { }
      }
      int affected = 0;
      int releasedTickets = 0;
      var updatedSessions = new List<object>();
      foreach (var kv in sessions) {
       var s = kv.Value;
       var (activeApps, rt, hadAny) = s.ReleaseClient(c.clientId);
       if (hadAny || rt > 0) {
        affected++;
        releasedTickets += rt;
        updatedSessions.Add(new { steamId = kv.Key, activeAppIds = activeApps, releasedTickets = rt, activeTicketCount = s.ActiveTicketCount });
       }
      }
      Emit(new { request = c.request, ok = true, op = c.op, clientId = c.clientId, affectedAccounts = affected, releasedTickets, updatedSessions });
     } else {
      Emit(new { request = c.request, ok = true, op = c.op, allowedGames = GameRegistry.All() });
     }
     continue;
    }

    // Reclaim completed per-account queues and reject overload per-request without crashing broker.
    jobs.RemoveAll(t => t.IsCompleted);
    if (tails.Count >= 256) {
     var doneKeys = tails.Where(kv => kv.Value.IsCompleted).Select(kv => kv.Key).ToList();
     foreach (var dk in doneKeys) tails.Remove(dk);
    }
    if ((tails.Count >= 1000 && !tails.ContainsKey(c.steamId)) || jobs.Count >= 1000) {
     c.refreshToken = "";
     c.password = "";
     c.code = "";
     Emit(new { request = c.request, steamId = c.steamId, ok = false, stage = "overload", result = 0, resultName = "BROKER_OVERLOADED" });
     continue;
    }

    if (c.op == "guard") {
     try {
      var key = c.request + ":" + c.steamId;
      if (c.cancel) {
       if (authentications.TryGetValue(key, out var active)) try { active.Cancel(); } catch (ObjectDisposedException) { }
       if (guards.TryRemove(key, out var cancelled)) cancelled.Completion.TrySetCanceled();
       continue;
      }
      if (!c.confirm && !Regex.IsMatch(c.code, @"\A[A-Z0-9]{5}\z") || !guards.TryGetValue(key, out var pending) || pending.Id != c.guardId) continue;
      if (guards.TryRemove(key, out _)) {
       if (c.confirm) pending.Completion.TrySetException(new PhoneConfirmationRequested());
       else pending.Completion.TrySetResult(c.code);
      }
     } finally {
      c.code = "";
     }
     continue;
    }

    // Capture pre-queue deadline at stdin receive time BEFORE enqueueing into the per-SteamID
    // serial queue so commands that expired in transit or while waiting fail fast before any Steam write.
    var parseNowUtc = DateTimeOffset.UtcNow;
    c.DeadlineUtc = ComputeDeadlineUtc(c.op, c.timeoutMs, c.deadlineUnixMs, parseNowUtc);
    if (c.DeadlineUtc is DateTimeOffset parsedDeadline && parseNowUtc >= parsedDeadline) {
     c.refreshToken = "";
     c.password = "";
     c.code = "";
     Emit(new {
      request = c.request, op = c.op, steamId = c.steamId, ok = false, stage = c.op,
      reason = c.op + "_timeout", errorKind = nameof(TimeoutException),
      result = 0, resultName = "TIMEOUT"
     });
     continue;
    }
    var previous = tails.GetValueOrDefault(c.steamId, Task.CompletedTask);
    var task = previous.ContinueWith(_ => Handle(c, sessions), TaskScheduler.Default).Unwrap();
    tails[c.steamId] = task;
    jobs.Add(task);
   }
   return 0;
  } catch { return 2; }
  finally {
   localDpapi.Dispose();
   foreach (var s in sessions.Values) s.Stop();
   foreach (var active in authentications.Values) active.Cancel();
   foreach (var guard in guards.Values) guard.Completion.TrySetCanceled();
   guards.Clear();
   try { await Task.WhenAll(jobs).WaitAsync(TimeSpan.FromSeconds(3)); } catch { }
   foreach (var s in sessions.Values) s.Stop();
  }
 }

 static async Task Handle(Command c, ConcurrentDictionary<string, Session> sessions) {
  string stage = c.op == "connect" ? "input" : c.op;
  Session? newlyCreatedSession = null;
  string diagEndpoint = c.endpoint ?? "";
  string diagRouteFp = c.proxyFingerprint ?? "";
  string diagGeneration = c.sessionGeneration ?? "";
  try {
   if (c.DeadlineUtc is DateTimeOffset queuedDeadline && DateTimeOffset.UtcNow >= queuedDeadline) {
    stage = c.op;
    throw new TimeoutException(c.op + "_timeout");
   }
   if (revokedClients.ContainsKey(c.clientId) && c.op != "release" && c.op != "release-game" && c.op != "release-client") {
    Emit(new { request = c.request, steamId = c.steamId, ok = false, stage = "validate", result = 0, resultName = "CLIENT_REVOKED", reason = "client_revoked" });
    return;
   }
   // Re-validate game allowlist INSIDE the serialized per-account handler to close
   // queued-command vs concurrent `unregister-game` races.
   if (GameScopedOps.Contains(c.op) || (c.op == "game-presence" && c.playing)) {
    if (!GameRegistry.IsAllowed(c.appId, c.identity)) {
     Emit(new { request = c.request, steamId = c.steamId, ok = false, stage = "validate", result = 0, resultName = "UNREGISTERED_GAME_AT_EXEC", reason = "unregistered_game_at_exec" });
     return;
    }
   }

   if (c.op == "disconnect") {
    bool disconnected = false;
    if (sessions.TryGetValue(c.steamId, out var old) &&
        ShouldDisconnectSession(old.Generation, old.TakeoverSeq, c.sessionGeneration, c.expectedTakeoverSeq)) {
     if (sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, old))) {
      old.Stop("disconnect_command", "disconnect");
      disconnected = true;
     }
    }
    Emit(new { request = c.request, op = "disconnect", steamId = c.steamId, ok = true, disconnected });
    return;
   }
   if (c.op == "status") {
    var exists = sessions.TryGetValue(c.steamId, out var active) && active.Alive;
    Emit(new {
     request = c.request, steamId = c.steamId, ok = true, connected = exists,
     sessionGeneration = exists ? active!.Generation : "",
     takeoverSeq = exists ? active!.TakeoverSeq : 0,
     endpoint = exists ? active!.Endpoint : "",
     proxyFingerprint = exists ? active!.ProxyFingerprint : "",
     networkRevision = exists ? active!.Revision : 0,
     activeAppIds = exists ? active!.Presence.ActiveAppIds() : Array.Empty<uint>(),
     activeTicketCount = exists ? active!.ActiveTicketCount : 0
    });
    return;
   }
   // Authorize ticket release by `(clientId, steamId, lease)` BEFORE checking `networkRevision`
   // or session liveness so revision drift or session close never stalls Worker cleanup, while
   // cross-owner releases remain strictly rejected.
   if (c.op == "release") {
    var lookup = leaseLedger.Lookup(c.clientId, c.steamId, c.lease);
    int currentTicketCount = sessions.TryGetValue(c.steamId, out var curSess) && curSess.Alive ? curSess.ActiveTicketCount : 0;
    if (lookup.Status == LeaseLookupStatus.OwnerMismatch) {
     Emit(new {
      request = c.request, op = "release", steamId = c.steamId, ok = false, stage = "release",
      errorKind = "TicketLeaseOwnerMismatch", causeKind = (string?)null,
      result = 0, resultName = "TICKET_LEASE_OWNER_MISMATCH",
      reason = "ticket_lease_not_owned_by_client",
      clientId = c.clientId, lease = c.lease
     });
     return;
    }
    if (lookup.Status == LeaseLookupStatus.NotFound) {
     Emit(new {
      request = c.request, op = "release", steamId = c.steamId, ok = false, stage = "release",
      errorKind = "UnknownTicketLease", causeKind = (string?)null,
      result = 0, resultName = "UNKNOWN_TICKET_LEASE",
      reason = "ticket_lease_not_found",
      clientId = c.clientId, lease = c.lease
     });
     return;
    }
    if (lookup.Status == LeaseLookupStatus.AlreadyReleased || lookup.Status == LeaseLookupStatus.AlreadyClosed) {
     Emit(new {
      request = c.request, op = "release", steamId = c.steamId, ok = true,
      clientId = c.clientId, lease = c.lease,
      alreadyReleased = true,
      reason = lookup.Status == LeaseLookupStatus.AlreadyClosed ? "session_closed" : "already_released",
      sessionGeneration = lookup.SessionGeneration,
      activeTicketCount = currentTicketCount
     });
     return;
    }
    // LeaseLookupStatus.Active: dispose on the owning session regardless of networkRevision.
    bool releasedNow = false;
    if (sessions.TryGetValue(c.steamId, out var ownerSess) &&
        string.Equals(ownerSess.Generation, lookup.SessionGeneration, StringComparison.Ordinal)) {
     releasedNow = ownerSess.ReleaseTicket(c.clientId, c.lease);
     currentTicketCount = ownerSess.Alive ? ownerSess.ActiveTicketCount : 0;
    } else {
     leaseLedger.MarkReleased(c.lease);
    }
    Emit(new {
     request = c.request, op = "release", steamId = c.steamId, ok = true,
     clientId = c.clientId, lease = c.lease,
     alreadyReleased = !releasedNow,
     reason = releasedNow ? "released" : "session_closed",
     sessionGeneration = lookup.SessionGeneration,
     activeTicketCount = currentTicketCount
    });
    return;
   }
   if (c.op == "connect") {
    var allowed = immutableBindings ?? throw new InvalidOperationException("Bindings not loaded");
    if (!allowed.TryGetValue(c.account, out var id) || id != c.steamId ||
        !Regex.IsMatch(c.account, @"\A[a-zA-Z0-9_]{1,64}\z") ||
        (!string.IsNullOrEmpty(c.refreshToken) ? !ClientCredential.Valid(c.refreshToken, c.steamId) : string.IsNullOrEmpty(c.password) || c.password.Length > 256) ||
        !ValidEndpoint(c.endpoint) ||
        !ValidProxyFingerprint(c.proxyFingerprint))
     throw new InvalidOperationException("Connect input/binding validation failed");

    var reqRevision = c.network?.revision ?? 0;
    var reqEndpoint = c.endpoint ?? "";
    var reqProxyFp = c.proxyFingerprint ?? "";
    var reqLocalProxyUri = c.network?.proxy?.uri ?? "";
    var reqNetworkMode = c.network?.mode ?? "";

    if (sessions.TryGetValue(c.steamId, out var previous)) {
     if (CanReuseSession(
          previous.Alive,
          previous.Account,
          previous.Revision,
          previous.Endpoint,
          previous.ProxyFingerprint,
          previous.LocalProxyUri,
          previous.NetworkMode,
          c.account,
          reqRevision,
          reqEndpoint,
          reqProxyFp,
          reqLocalProxyUri,
          reqNetworkMode)) {
      var takeoverSeq = previous.IncrementTakeoverSeq();
      Emit(new {
       request = c.request, op = "connect", steamId = c.steamId, ok = true, reused = true,
       sessionGeneration = previous.Generation, takeoverSeq, networkRevision = previous.Revision,
       endpoint = previous.Endpoint, proxyFingerprint = previous.ProxyFingerprint,
       refreshToken = "", activeAppIds = previous.Presence.ActiveAppIds(),
       activeTicketCount = previous.ActiveTicketCount
      });
      return;
     }
     EnsureNotExpired(c.DeadlineUtc, "connect", DateTimeOffset.UtcNow);
     sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, previous));
     previous.Stop("route_or_session_replaced", "connect");
    }
    EnsureNotExpired(c.DeadlineUtc, "connect", DateTimeOffset.UtcNow);
    var session = new Session(
     c.steamId,
     c.network,
     reqEndpoint,
     reqProxyFp,
     leaseLedger,
     closed => sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, closed)));
    newlyCreatedSession = session;
    diagGeneration = session.Generation;
    if (!sessions.TryAdd(c.steamId, session)) {
     session.Stop("concurrent_session_insert_conflict", "connect");
     newlyCreatedSession = null;
     throw new InvalidOperationException("Concurrent session insert conflict");
    }
    try { stage = "connect"; await session.Connect(c, value => stage = value); }
    catch (Exception connectErr) {
     sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, session));
     session.Stop(
      connectErr is TimeoutException ? stage + "_timeout" : "connect_failed:" + connectErr.GetType().Name,
      stage,
      connectErr.GetType().Name,
      connectErr.InnerException?.GetType().Name);
     newlyCreatedSession = null;
     throw;
    }
    newlyCreatedSession = null;
    Emit(new {
     request = c.request, op = "connect", steamId = c.steamId, ok = true, reused = false,
     sessionGeneration = session.Generation, takeoverSeq = session.TakeoverSeq, networkRevision = session.Revision,
     endpoint = session.Endpoint, proxyFingerprint = session.ProxyFingerprint,
     refreshToken = session.NewCredential ? session.RefreshToken : "",
     activeAppIds = session.Presence.ActiveAppIds(),
     activeTicketCount = session.ActiveTicketCount
    });
    return;
   }

   if (!sessions.TryGetValue(c.steamId, out var current) || !current.Alive || c.networkRevision != current.Revision)
    throw new InvalidOperationException("Session missing, closed, or network revision mismatch");

   diagEndpoint = current.Endpoint;
   diagRouteFp = current.ProxyFingerprint;
   diagGeneration = current.Generation;

   if (c.op == "acquire-game") {
    EnsureNotExpired(c.DeadlineUtc, "acquire-game", DateTimeOffset.UtcNow);
    var (activeApps, created, leaseSeq) = current.AcquireGame(c.clientId, c.appId);
    Emit(new {
     request = c.request, op = "acquire-game", steamId = c.steamId, ok = true,
     clientId = c.clientId, appId = c.appId, created, leaseSeq,
     sessionGeneration = current.Generation, networkRevision = current.Revision,
     activeAppIds = activeApps, activeTicketCount = current.ActiveTicketCount
    });
   } else if (c.op == "release-game") {
    if (!string.IsNullOrEmpty(c.sessionGeneration) && !string.Equals(c.sessionGeneration, current.Generation, StringComparison.Ordinal)) {
     Emit(new {
      request = c.request, op = "release-game", steamId = c.steamId, ok = true, released = false,
      clientId = c.clientId, appId = c.appId,
      sessionGeneration = current.Generation, networkRevision = current.Revision,
      activeAppIds = current.Presence.ActiveAppIds(), activeTicketCount = current.ActiveTicketCount
     });
     return;
    }
    var (activeApps, released) = current.ReleaseGame(c.clientId, c.appId, c.expectedLeaseSeq, c.preserveTickets);
    Emit(new {
     request = c.request, op = "release-game", steamId = c.steamId, ok = true, released,
     clientId = c.clientId, appId = c.appId,
     sessionGeneration = current.Generation, networkRevision = current.Revision,
     activeAppIds = activeApps, activeTicketCount = current.ActiveTicketCount
    });
   } else if (c.op == "release-client") {
    var (activeApps, releasedTickets, _) = current.ReleaseClient(c.clientId);
    Emit(new { request = c.request, steamId = c.steamId, ok = true, clientId = c.clientId, sessionGeneration = current.Generation, activeAppIds = activeApps, releasedTickets, activeTicketCount = current.ActiveTicketCount });
   } else if (c.op == "game-presence") {
    var activeApps = c.playing ? current.AcquireGame(c.clientId, c.appId).ActiveApps : current.ReleaseGame(c.clientId, c.appId).ActiveApps;
    Emit(new { request = c.request, steamId = c.steamId, ok = true, clientId = c.clientId, appId = c.appId, sessionGeneration = current.Generation, activeAppIds = activeApps, activeTicketCount = current.ActiveTicketCount });
   } else if (c.op == "inventory-details" || c.op == "inventory-definitions") {
    if (c.account != current.Account || c.sessionGeneration != current.Generation) throw new InvalidOperationException("Session account or generation mismatch");
    var inventory = current.Client.GetHandler<SteamUnifiedMessages>()!.CreateService<Inventory>();
    if (c.op == "inventory-details") {
     var response = await inventory.GetInventory(new CInventory_GetInventory_Request { appid = c.appId, steamid = current.Client.SteamID!.ConvertToUInt64() }).ToTask().WaitAsync(TimeSpan.FromSeconds(30));
     if (response.Result != EResult.OK) throw new AuthenticationException("Inventory read", response.Result);
     if (!current.Alive || c.sessionGeneration != current.Generation) throw new InvalidOperationException("Session closed during inventory read");
     var (inventoryChunkCount, inventoryBytes) = EmitInventory(c.request, c.steamId, response.Body.item_json ?? "");
     Emit(new {
      request = c.request, steamId = c.steamId, ok = true, account = current.Account,
      sessionGeneration = current.Generation, networkRevision = current.Revision,
      appid = c.appId, resultStatus = (int)response.Result, etag = response.Body.etag,
      removedItemIds = response.Body.removeditemids.Select(v => v.ToString()).ToArray(),
      replayed = response.Body.replayed, inventoryChunkCount, inventoryBytes,
      observedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), source = "steam-cm-inventory-get-v1"
     });
    } else {
     var response = await inventory.GetItemDefMeta(new CInventory_GetItemDefMeta_Request { appid = c.appId }).ToTask().WaitAsync(TimeSpan.FromSeconds(30));
     if (response.Result != EResult.OK) throw new AuthenticationException("Inventory metadata", response.Result);
     if (!current.Alive || c.sessionGeneration != current.Generation || !Regex.IsMatch(response.Body.digest ?? "", @"\A[a-fA-F0-9]{40}\z")) throw new InvalidOperationException("Session closed or invalid inventory metadata digest");
     Emit(new {
      request = c.request, steamId = c.steamId, ok = true, account = current.Account,
      sessionGeneration = current.Generation, networkRevision = current.Revision,
      appid = c.appId, resultStatus = (int)response.Result, digest = response.Body.digest,
      modified = response.Body.modified, observedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
      source = "steam-cm-itemdef-meta-v1"
     });
    }
   } else if (c.op == "web") {
    if (c.account != current.Account || c.sessionGeneration != current.Generation) throw new InvalidOperationException("Session account or generation mismatch");
    var tokens = await current.Client.Authentication.GenerateAccessTokenForAppAsync(current.Client.SteamID!, current.RefreshToken, false).WaitAsync(TimeSpan.FromSeconds(30));
    if (!current.Alive || c.networkRevision != current.Revision || c.sessionGeneration != current.Generation) throw new InvalidOperationException("Session closed or revision changed during web token generation");
    Emit(new { request = c.request, steamId = c.steamId, ok = true, account = current.Account, sessionGeneration = current.Generation, networkRevision = current.Revision, accessToken = tokens.AccessToken });
   } else if (c.op == "subscription-proof") {
    if (c.account != current.Account || c.sessionGeneration != current.Generation) throw new InvalidOperationException("Session account or generation mismatch");
    var proof = await current.Subscriptions.Read(
     current.Client.GetHandler<SteamApps>() ?? throw new InvalidOperationException("SteamApps handler unavailable"),
     c.appId, c.identity, current.Account, c.steamId, current.Generation, current.Revision,
     current.Client.SteamID!.AccountID, () => current.Alive);
    Emit(new { request = c.request, steamId = c.steamId, ok = true, proof });
   } else if (c.op == "ticket") {
    DateTimeOffset? ticketDeadline = c.DeadlineUtc ?? ComputeDeadlineUtc("ticket", c.timeoutMs, c.deadlineUnixMs, DateTimeOffset.UtcNow);
    TimeSpan TicketStageWait(int defaultCapMs, string stageName) =>
     ComputeStageWait(ticketDeadline, defaultCapMs, stageName, DateTimeOffset.UtcNow);
    if (c.ensureFreeLicense) {
     var apps = current.Client.GetHandler<SteamApps>() ?? throw new InvalidOperationException("SteamApps handler unavailable");
     var result = await FreeGameLicense.Ensure(
      c.appId,
      async () => {
       var checkWait = TicketStageWait(20_000, "license_check");
       var owned = await apps.GetAppOwnershipTicket(c.appId).ToTask().WaitAsync(checkWait);
       return FreeGameLicense.CaptureOwnership(owned.AppID, owned.Result, owned.Ticket);
      },
      async () => {
       var claimWait = TicketStageWait(20_000, "license_claim");
       return (await apps.RequestFreeLicense(c.appId).ToTask().WaitAsync(claimWait)).Result;
      },
      value => stage = value);
     if (result != EResult.OK) throw new AuthenticationException("License", result);
    }
    stage = "ticket";
    var ticketWait = TicketStageWait(40_000, "ticket");
    if (!current.Alive || revokedClients.ContainsKey(c.clientId) || !GameRegistry.IsAllowed(c.appId, c.identity))
     throw new InvalidOperationException("Client revoked or game unregistered before ticket");
    var (activeApps, createdPresence, presenceLeaseSeq) = current.AcquireGame(c.clientId, c.appId);
    SteamAuthTicket.TicketInfo ticketInfo;
    try {
     ticketWait = TicketStageWait(40_000, "ticket");
     // SteamKit2 3.5.0 GetAuthSessionTicketInternal checks string.IsNullOrEmpty(identity) and omits
     // the "str:<identity>\0" suffix when empty, matching Steamworks GetAuthTicketForWebApi(null).
     var pendingTicket = current.Client.GetHandler<SteamAuthTicket>()!.GetAuthTicketForWebApi(c.appId, c.identity);
     try { ticketInfo = await pendingTicket.WaitAsync(ticketWait); }
     catch {
      _ = pendingTicket.ContinueWith(t => { if (t.Status == TaskStatus.RanToCompletion) { try { t.Result.Dispose(); } finally { Array.Clear(t.Result.Ticket); } } }, TaskScheduler.Default);
      throw;
     }
    } catch {
     if (createdPresence && current.Alive) current.ReleaseGame(c.clientId, c.appId, expectedLeaseSeq: presenceLeaseSeq, preserveTickets: true);
     throw;
    }
    if (!current.Alive || revokedClients.ContainsKey(c.clientId) || !GameRegistry.IsAllowed(c.appId, c.identity) || ticketInfo.Ticket.Length is < 1 or > 2560) {
     try { ticketInfo.Dispose(); } finally { Array.Clear(ticketInfo.Ticket); }
     if (createdPresence && current.Alive) current.ReleaseGame(c.clientId, c.appId, expectedLeaseSeq: presenceLeaseSeq, preserveTickets: true);
     throw new InvalidOperationException("Session closed, client revoked, game unregistered, or invalid ticket length");
    }
    var leaseId = current.StoreTicket(c.clientId, c.appId, c.identity, ticketInfo);
    if (leaseId == null) {
     try { ticketInfo.Dispose(); } finally { Array.Clear(ticketInfo.Ticket); }
     throw new InvalidOperationException("Session stopped while storing ticket");
    }
    Emit(new {
     request = c.request, op = "ticket", steamId = c.steamId, ok = true, clientId = c.clientId,
     appId = c.appId, identity = c.identity, lease = leaseId,
     sessionGeneration = current.Generation, networkRevision = current.Revision,
     activeAppIds = activeApps, activeTicketCount = current.ActiveTicketCount,
     data = Convert.ToBase64String(ticketInfo.Ticket)
    });
   }
  } catch (Exception error) {
   // NEVER tear down an existing healthy session when an invalid `connect` failed before creating a new session.
   if (newlyCreatedSession != null) {
    sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, newlyCreatedSession));
    newlyCreatedSession.Stop("handler_exception:" + error.GetType().Name, stage, error.GetType().Name, error.InnerException?.GetType().Name);
   } else if (c.op != "connect" && sessions.TryGetValue(c.steamId, out var s) && !s.Alive) {
    if (sessions.TryRemove(new KeyValuePair<string, Session>(c.steamId, s))) s.Stop("dead_session_cleanup", stage);
   }
   var errInfo = ErrorResultInfo(error);
   var disconnectedErr = error as SessionDisconnectedException;
   var effectiveStage = disconnectedErr?.Stage ?? stage;
   var effectiveEndpoint = !string.IsNullOrEmpty(disconnectedErr?.Endpoint) ? disconnectedErr.Endpoint : diagEndpoint;
   var effectiveReason = disconnectedErr?.Reason ?? (error is TimeoutException ? effectiveStage + "_timeout" : errInfo.Name);
   Emit(new {
    request = c.request, op = c.op, steamId = c.steamId, ok = false, stage = effectiveStage,
    endpoint = string.IsNullOrEmpty(effectiveEndpoint) ? null : effectiveEndpoint,
    proxyFingerprint = string.IsNullOrEmpty(diagRouteFp) ? null : diagRouteFp,
    sessionGeneration = string.IsNullOrEmpty(diagGeneration) ? null : diagGeneration,
    userInitiated = disconnectedErr?.UserInitiated,
    loggedOffResult = disconnectedErr?.LoggedOffResult is EResult lr ? (int?)lr : null,
    loggedOffResultName = disconnectedErr?.LoggedOffResult?.ToString(),
    reason = effectiveReason,
    errorKind = error.GetType().Name, causeKind = error.InnerException?.GetType().Name,
    result = errInfo.Code, resultName = errInfo.Name,
    subscriptionFailure = error is SteamSubscriptions.SourceException subscription ? subscription.Code : null,
    subscriptionSource = error is SteamSubscriptions.SourceException source ? source.SafeSource : null,
    interaction = error is InteractionRequired || effectiveStage == "authenticate" && error is OperationCanceledException,
    expired = effectiveStage == "authenticate" && error is OperationCanceledException && c.VerificationExpiresAt > 0 && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() >= c.VerificationExpiresAt
   });
  } finally {
   c.refreshToken = "";
   c.password = "";
   c.code = "";
   guards.TryRemove(c.request + ":" + c.steamId, out _);
  }
 }

 internal static (int Code, string Name) ErrorResultInfo(Exception error) {
  if (error is SessionDisconnectedException disconnected) {
   if (disconnected.LoggedOffResult is EResult lr && lr != EResult.Invalid) {
    return ((int)lr, lr.ToString());
   }
   return (0, SanitizeDiagnosticText(disconnected.Reason));
  }
  if (error is AuthenticationException auth) return ((int)auth.Result, auth.Result.ToString());
  if (error is TimeoutException) return (0, "TIMEOUT");
  foreach (var name in Enum.GetNames<EResult>()) {
   if (name != "Invalid" && Regex.IsMatch(error.Message, @"\b" + name + @"\b") && Enum.TryParse<EResult>(name, out var result))
    return ((int)result, name);
  }
  return (0, SanitizeDiagnosticText(error.Message ?? error.GetType().Name));
 }

 static string SanitizeDiagnosticText(string text) {
  var safeHint = Regex.Replace(text, @"[A-Za-z0-9+/=_-]{24,}", "<REDACTED>");
  if (safeHint.Length > 120) safeHint = safeHint[..120];
  return safeHint;
 }

 sealed class Session {
  internal readonly SteamClient Client;
  internal readonly long Revision;
  internal readonly string Endpoint;
  internal readonly string ProxyFingerprint;
  internal readonly string LocalProxyUri;
  internal readonly string NetworkMode;
  internal readonly string Generation = Guid.NewGuid().ToString();
  long takeoverSeq;
  internal string Account = "";
  internal readonly SteamSubscriptions Subscriptions;
  internal readonly SteamGamePresence Presence = new();
  readonly object presenceLeaseGate = new();
  readonly Dictionary<(string ClientId, uint AppId), ulong> activePresenceLeaseSeqs = new();
  readonly Dictionary<(string ClientId, uint AppId), ulong> presenceLeaseCounter = new();
  readonly TicketLeaseLedger ledger;
  readonly Action<Session>? onClosed;
  readonly object ticketGate = new();
  readonly Dictionary<string, TicketLease> tickets = new(StringComparer.Ordinal);
  readonly CancellationTokenSource stop = new();
  readonly string Id;
  TaskCompletionSource? connectTcs;
  TaskCompletionSource<EResult>? logonTcs;
  Task? pump;
  int stopped;
  volatile bool authenticated;
  volatile string currentStage = "connect";
  internal string RefreshToken = "";
  internal bool NewCredential;

  internal long TakeoverSeq => Interlocked.Read(ref takeoverSeq);
  internal long IncrementTakeoverSeq() => Interlocked.Increment(ref takeoverSeq);
  internal bool Alive => authenticated && Client.IsConnected && Client.SteamID != null && Volatile.Read(ref stopped) == 0;
  internal int ActiveTicketCount { get { lock (ticketGate) return tickets.Count; } }

  void NotifyClosed(
   string reason,
   string closeStage,
   bool? userInitiated,
   EResult? loggedOffResult,
   string? errorKind,
   string? causeKind,
   bool wasAuthenticated
  ) => Emit(new {
   kind = "session-state",
   steamId = Id,
   sessionGeneration = Generation,
   networkRevision = Revision,
   endpoint = Endpoint,
   proxyFingerprint = string.IsNullOrEmpty(ProxyFingerprint) ? null : ProxyFingerprint,
   state = "closed",
   stage = closeStage,
   userInitiated,
   loggedOffResult = loggedOffResult is EResult lr ? (int?)lr : null,
   loggedOffResultName = loggedOffResult?.ToString(),
   errorKind,
   causeKind,
   wasAuthenticated,
   reason
  });

  internal (uint[] ActiveApps, bool Created, ulong LeaseSeq) AcquireGame(string clientId, uint appId) {
   bool created;
   ulong leaseSeq;
   CMsgClientGamesPlayed msg;
   uint[] active;
   bool changed;
   lock (presenceLeaseGate) {
    var key = (clientId, appId);
    created = !activePresenceLeaseSeqs.ContainsKey(key);
    leaseSeq = presenceLeaseCounter.GetValueOrDefault(key) + 1;
    presenceLeaseCounter[key] = leaseSeq;
    activePresenceLeaseSeqs[key] = leaseSeq;
    (msg, active, changed) = Presence.Acquire(clientId, appId);
   }
   if (changed) SendPresence(msg);
   return (active, created, leaseSeq);
  }

  internal (uint[] ActiveApps, bool Released) ReleaseGame(
   string clientId,
   uint appId,
   ulong? expectedLeaseSeq = null,
   bool preserveTickets = false
  ) {
   CMsgClientGamesPlayed msg;
   uint[] active;
   bool changed;
   lock (presenceLeaseGate) {
    var key = (clientId, appId);
    if (expectedLeaseSeq.HasValue) {
     if (!activePresenceLeaseSeqs.TryGetValue(key, out var currentSeq) || currentSeq != expectedLeaseSeq.Value) {
      return (Presence.ActiveAppIds(), false);
     }
    }
    activePresenceLeaseSeqs.Remove(key);
    (msg, active, changed) = Presence.Release(clientId, appId);
   }
   if (!preserveTickets) {
    // Also revoke any active ticket leases held by (clientId, appId) on this account!
    var toDispose = new List<(string LeaseId, SteamAuthTicket.TicketInfo Info)>();
    lock (ticketGate) {
     var keys = tickets
      .Where(kv => string.Equals(kv.Value.ClientId, clientId, StringComparison.Ordinal) && kv.Value.AppId == appId)
      .Select(kv => kv.Key)
      .ToList();
     foreach (var k in keys) {
      if (tickets.Remove(k, out var lease)) toDispose.Add((k, lease.Info));
     }
    }
    foreach (var (leaseId, info) in toDispose) {
     ledger.MarkReleased(leaseId);
     DisposeTicket(info);
    }
   }
   if (changed && Alive) SendPresence(msg);
   return (active, true);
  }

  internal (uint[] ActiveApps, int ReleasedTickets, bool HadAny) ReleaseClient(string clientId) {
   var toDispose = new List<(string LeaseId, SteamAuthTicket.TicketInfo Info)>();
   lock (ticketGate) {
    var keys = tickets.Where(kv => string.Equals(kv.Value.ClientId, clientId, StringComparison.Ordinal)).Select(kv => kv.Key).ToList();
    foreach (var k in keys) {
     if (tickets.Remove(k, out var lease)) toDispose.Add((k, lease.Info));
    }
   }
   foreach (var (leaseId, info) in toDispose) {
    ledger.MarkReleased(leaseId);
    DisposeTicket(info);
   }
   CMsgClientGamesPlayed msg;
   uint[] active;
   bool changed;
   bool hadAny;
   lock (presenceLeaseGate) {
    var leaseKeys = activePresenceLeaseSeqs.Keys
     .Where(k => string.Equals(k.ClientId, clientId, StringComparison.Ordinal))
     .ToList();
    foreach (var k in leaseKeys) activePresenceLeaseSeqs.Remove(k);
    (msg, active, changed, hadAny) = Presence.ReleaseClient(clientId);
   }
   if (changed && Alive) SendPresence(msg);
   return (active, toDispose.Count, hadAny);
  }

  internal int ReleaseApp(uint appId) {
   var toDispose = new List<(string LeaseId, SteamAuthTicket.TicketInfo Info)>();
   lock (ticketGate) {
    var keys = tickets.Where(kv => kv.Value.AppId == appId).Select(kv => kv.Key).ToList();
    foreach (var k in keys) {
     if (tickets.Remove(k, out var lease)) toDispose.Add((k, lease.Info));
    }
   }
   foreach (var (leaseId, info) in toDispose) {
    ledger.MarkReleased(leaseId);
    DisposeTicket(info);
   }
   CMsgClientGamesPlayed msg;
   bool changed;
   lock (presenceLeaseGate) {
    var leaseKeys = activePresenceLeaseSeqs.Keys.Where(k => k.AppId == appId).ToList();
    foreach (var k in leaseKeys) activePresenceLeaseSeqs.Remove(k);
    (msg, _, changed) = Presence.ReleaseApp(appId);
   }
   if (changed && Alive) SendPresence(msg);
   return toDispose.Count;
  }

  void SendPresence(CMsgClientGamesPlayed body) {
   var played = new ClientMsgProtobuf<CMsgClientGamesPlayed>(EMsg.ClientGamesPlayed);
   played.Body = body;
   Client.Send(played);
  }

  internal string? StoreTicket(string clientId, uint appId, string identity, SteamAuthTicket.TicketInfo info) {
   lock (ticketGate) {
    if (Volatile.Read(ref stopped) != 0) return null;
    var leaseId = Guid.NewGuid().ToString();
    tickets[leaseId] = new TicketLease(leaseId, clientId, appId, identity, info);
    ledger.Register(leaseId, Id, Generation, clientId);
    return leaseId;
   }
  }

  internal bool ReleaseTicket(string clientId, string leaseId) {
   SteamAuthTicket.TicketInfo? info = null;
   lock (ticketGate) {
    if (!tickets.TryGetValue(leaseId, out var lease)) return false;
    if (!string.Equals(lease.ClientId, clientId, StringComparison.Ordinal)) return false;
    tickets.Remove(leaseId);
    info = lease.Info;
   }
   ledger.MarkReleased(leaseId);
   DisposeTicket(info);
   return true;
  }

  static void DisposeTicket(SteamAuthTicket.TicketInfo info) {
   try { info.Dispose(); } finally { Array.Clear(info.Ticket); }
  }

  internal Session(
   string id,
   AccountNetworkProfile? network,
   string endpoint,
   string proxyFingerprint,
   TicketLeaseLedger leaseLedger,
   Action<Session>? onClosed
  ) {
   Id = id;
   Revision = network?.revision ?? 0;
   Endpoint = endpoint;
   ProxyFingerprint = proxyFingerprint;
   LocalProxyUri = network?.proxy?.uri ?? "";
   NetworkMode = network?.mode ?? "";
   ledger = leaseLedger;
   this.onClosed = onClosed;
   Client = new SteamClient(AccountNetworkProfile.Configuration(network, id));
   Subscriptions = new((licenseGeneration, licenseCapturedAt, valid) => Emit(new { kind = "license-generation", steamId = Id, sessionGeneration = Generation, networkRevision = Revision, licenseGeneration, licenseCapturedAt, valid }));
  }

  internal async Task Connect(Command c, Action<string> stage) {
   void SetStage(string value) {
    currentStage = value;
    stage(value);
   }

   var manager = new CallbackManager(Client);
   var connected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
   var logged = new TaskCompletionSource<EResult>(TaskCreationOptions.RunContinuationsAsynchronously);
   Volatile.Write(ref connectTcs, connected);
   Volatile.Write(ref logonTcs, logged);

   manager.Subscribe<SteamClient.ConnectedCallback>(_ => connected.TrySetResult());
   manager.Subscribe<SteamClient.DisconnectedCallback>(cb => {
    var reason = cb.UserInitiated
     ? "disconnected:user_initiated"
     : "disconnected:remote_or_transport";
    var ex = new SessionDisconnectedException(
     currentStage,
     Endpoint,
     reason,
     userInitiated: cb.UserInitiated,
     loggedOffResult: null);
    CloseOnce(
     reason: reason,
     closeStage: currentStage,
     userInitiated: cb.UserInitiated,
     loggedOffResult: null,
     errorKind: nameof(SessionDisconnectedException),
     causeKind: null,
     failException: ex,
     callLogOff: false,
     callDisconnect: false);
   });
   manager.Subscribe<SteamUser.LoggedOffCallback>(cb => {
    var reason = "logged-off:" + cb.Result;
    var ex = new SessionDisconnectedException(
     currentStage,
     Endpoint,
     reason,
     userInitiated: false,
     loggedOffResult: cb.Result);
    CloseOnce(
     reason: reason,
     closeStage: currentStage,
     userInitiated: false,
     loggedOffResult: cb.Result,
     errorKind: nameof(SessionDisconnectedException),
     causeKind: null,
     failException: ex,
     callLogOff: false,
     callDisconnect: true);
   });
   manager.Subscribe<SteamUser.LoggedOnCallback>(v => logged.TrySetResult(v.Result));
   manager.Subscribe<SteamApps.LicenseListCallback>(Subscriptions.Capture);
   // Event-driven SteamKit callback pump: RunWaitCallbackAsync awaits until a callback arrives
   // and drains queued callbacks immediately without a 50ms / 20-per-second polling ceiling.
   pump = Task.Run(async () => {
    try {
     while (!stop.IsCancellationRequested) {
      await manager.RunWaitCallbackAsync(stop.Token);
     }
    } catch (OperationCanceledException) when (stop.IsCancellationRequested) {
     // Normal shutdown via CloseOnce.
    } catch (Exception ex) {
     var reason = "callback_pump_error:" + ex.GetType().Name;
     var wrapped = new SessionDisconnectedException(
      currentStage,
      Endpoint,
      reason,
      userInitiated: false,
      loggedOffResult: null,
      inner: ex);
     CloseOnce(
      reason: reason,
      closeStage: currentStage,
      userInitiated: false,
      loggedOffResult: null,
      errorKind: ex.GetType().Name,
      causeKind: ex.InnerException?.GetType().Name,
      failException: wrapped,
      callLogOff: false,
      callDisconnect: true);
    }
   });
   const int DefaultConnectTimeoutMs = 15_000;
   const int DefaultLogonTimeoutMs = 15_000;
   DateTimeOffset? opDeadline = c.DeadlineUtc ?? ComputeDeadlineUtc("connect", c.timeoutMs, c.deadlineUnixMs, DateTimeOffset.UtcNow);
   TimeSpan StageWait(int capMs, string stageName) =>
    ComputeStageWait(opDeadline, capMs, stageName, DateTimeOffset.UtcNow);

   SetStage("connect");
   var connectWait = StageWait(DefaultConnectTimeoutMs, "connect");
   Client.Connect(ServerRecord.CreateWebSocketServer(c.endpoint));
   await connected.Task.WaitAsync(connectWait);
   if (string.IsNullOrEmpty(c.refreshToken)) {
    SetStage("authenticate");
    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
    deadline.CancelAfter(TimeSpan.FromMinutes(5));
    var key = c.request + ":" + c.steamId;
    authentications[key] = deadline;
    AuthPollResult credentials;
    try {
     c.VerificationExpiresAt = DateTimeOffset.UtcNow.AddMinutes(5).ToUnixTimeMilliseconds();
     var guard = new Guard(c, deadline.Token, c.VerificationExpiresAt);
     var auth = await Client.Authentication.BeginAuthSessionViaCredentialsAsync(AccountNetworkProfile.AuthenticationDetails(c.network, c.account, c.password, true, guard)).WaitAsync(TimeSpan.FromSeconds(30), deadline.Token);
     c.password = "";
     while (true) {
      try { credentials = await auth.PollingWaitForResultAsync(deadline.Token).WaitAsync(deadline.Token); break; }
      catch (PhoneConfirmationRequested) { guard.ConfirmOnPhone = true; }
      catch (InvalidOperationException error) when (!guard.ConfirmOnPhone && error.Message.Contains("fallback", StringComparison.OrdinalIgnoreCase) && error.Message.Contains("no other", StringComparison.OrdinalIgnoreCase)) {
       guard.ConfirmOnPhone = true;
      }
     }
    } finally { authentications.TryRemove(key, out _); }
    if (!string.Equals(credentials.AccountName, c.account, StringComparison.OrdinalIgnoreCase) || !ClientCredential.Valid(credentials.RefreshToken, c.steamId))
     throw new InvalidOperationException("Authenticated credential did not match account or steamId");
    c.refreshToken = credentials.RefreshToken;
    NewCredential = true;
   }
   SetStage("logon");
   var logonWait = StageWait(DefaultLogonTimeoutMs, "logon");
   Client.GetHandler<SteamUser>()!.LogOn(AccountNetworkProfile.LogOnDetails(c.network, c.account, c.refreshToken, true));
   var result = await logged.Task.WaitAsync(logonWait);
   if (result != EResult.OK) throw new AuthenticationException("Logon", result);
   if (Client.SteamID?.ConvertToUInt64().ToString() != Id) throw new InvalidOperationException("Logged-on SteamID did not match expected steamId");
   if (Volatile.Read(ref stopped) != 0 || !Client.IsConnected) {
    throw new SessionDisconnectedException(
     "logon",
     Endpoint,
     "disconnected_during_logon_completion",
     userInitiated: false,
     loggedOffResult: null);
   }
   Account = c.account;
   RefreshToken = c.refreshToken;
   authenticated = true;
   currentStage = "connected";
   if (Volatile.Read(ref stopped) != 0) {
    authenticated = false;
    throw new SessionDisconnectedException(
     "logon",
     Endpoint,
     "disconnected_immediately_after_logon",
     userInitiated: false,
     loggedOffResult: null);
   }
  }

  internal void CloseOnce(
   string reason,
   string? closeStage = null,
   bool? userInitiated = null,
   EResult? loggedOffResult = null,
   string? errorKind = null,
   string? causeKind = null,
   Exception? failException = null,
   bool callLogOff = false,
   bool callDisconnect = true
  ) {
   if (Interlocked.Exchange(ref stopped, 1) != 0) return;
   bool wasAuthenticated = authenticated;
   authenticated = false;
   var effectiveStage = closeStage ?? currentStage;

   try { onClosed?.Invoke(this); } catch { }

   List<SteamAuthTicket.TicketInfo> toDispose;
   lock (ticketGate) {
    toDispose = tickets.Values.Select(v => v.Info).ToList();
    tickets.Clear();
   }
   ledger.MarkGenerationClosed(Id, Generation);
   foreach (var info in toDispose) try { DisposeTicket(info); } catch { }
   RefreshToken = "";

   var waitError = failException ?? new SessionDisconnectedException(
    effectiveStage,
    Endpoint,
    reason,
    userInitiated: userInitiated,
    loggedOffResult: loggedOffResult);
   Volatile.Read(ref connectTcs)?.TrySetException(waitError);
   Volatile.Read(ref logonTcs)?.TrySetException(waitError);

   NotifyClosed(reason, effectiveStage, userInitiated, loggedOffResult, errorKind, causeKind, wasAuthenticated);

   try {
    if (callLogOff) Client.GetHandler<SteamUser>()?.LogOff();
    if (callDisconnect) Client.Disconnect();
   } catch { }
   try { stop.Cancel(); } catch { }
  }

  internal void Stop(string reason = "stopped", string? closeStage = null, string? errorKind = null, string? causeKind = null) {
   CloseOnce(
    reason: reason,
    closeStage: closeStage ?? currentStage,
    userInitiated: true,
    loggedOffResult: null,
    errorKind: errorKind,
    causeKind: causeKind,
    failException: null,
    callLogOff: true,
    callDisconnect: true);
  }
 }

 sealed class Guard(Command command, CancellationToken cancellation, long expiresAt) : IAuthenticator {
  internal bool ConfirmOnPhone;
  int attempts;
  async Task<string> Code(string type, bool previousIncorrect) {
   if (++attempts > 8) throw new InteractionRequired();
   var pending = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
   var key = command.request + ":" + command.steamId;
   var guardId = Guid.NewGuid().ToString();
   if (!guards.TryAdd(key, new PendingGuard(guardId, pending))) throw new InvalidOperationException("Duplicate guard request for account");
   Emit(new { kind = "guard", request = command.request, steamId = command.steamId, type, guardId, previousIncorrect, expiresAt });
   try { return await pending.Task.WaitAsync(cancellation); }
   finally { guards.TryRemove(key, out _); }
  }
  public Task<string> GetDeviceCodeAsync(bool previousCodeWasIncorrect) => Code("device-code", previousCodeWasIncorrect);
  public Task<string> GetEmailCodeAsync(string email, bool previousCodeWasIncorrect) => Code("email-code", previousCodeWasIncorrect);
  public Task<bool> AcceptDeviceConfirmationAsync() {
   if (!ConfirmOnPhone) return Task.FromResult(false);
   Emit(new { kind = "guard", request = command.request, steamId = command.steamId, type = "device-confirmation", expiresAt });
   return Task.FromResult(true);
  }
 }
 sealed class InteractionRequired : Exception { }
 sealed class PhoneConfirmationRequested : Exception { }
}
