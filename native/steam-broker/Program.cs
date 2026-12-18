using System.Text.Json;

internal static class Program {
 static async Task<int> Main(string[] args) {
  if (args.Length == 1 && args[0] == "--session-broker") return await SessionBroker.Run();
  if (args.Length == 1 && args[0] == "--self-test") return RunSelfTest();
  return 2;
 }

 static int RunSelfTest() {
  // 1. Built-in allowlist + fail-closed check
  if (!GameRegistry.IsAllowed(5639130, "dungekon")) return 11;
  if (GameRegistry.IsAllowed(9001233, "unknown-game")) return 12;
  if (GameRegistry.IsAllowed(9001234, "future-a4")) return 13;

  // 2. Owner-tracked runtime hot-register, conflict rejection, and ref-counted unregister
  if (!GameRegistry.Register(9001234, "future-a4", "w1")) return 14;
  if (GameRegistry.Register(9001234, "evil-override", "w2")) return 15; // conflicting identity MUST fail
  if (!GameRegistry.Register(9001234, "future-a4", "w2")) return 16; // shared identity allowed
  var (u1Ok, u1Rem) = GameRegistry.Unregister(9001234, "w1");
  if (!u1Ok || u1Rem || !GameRegistry.IsAllowed(9001234, "future-a4")) return 17; // w2 still owns it
  var (u2Ok, u2Rem) = GameRegistry.Unregister(9001234, "w2");
  if (!u2Ok || !u2Rem || GameRegistry.IsAllowed(9001234, "future-a4")) return 18;

  // 2b. Empty/null WebApi ticketIdentity support (e.g. Steamworks GetAuthTicketForWebApi(null))
  if (!GameRegistry.ValidIdentity("") || !GameRegistry.ValidIdentity(null)) return 19;
  if (GameRegistry.ValidIdentity(" ") || GameRegistry.ValidIdentity("bad/id") || GameRegistry.ValidIdentity(new string('a', 65))) return 20;
  if (GameRegistry.Register(5639130, "", "w-evil")) return 71; // cannot overwrite non-empty identity with empty
  if (!GameRegistry.Register(9001235, "", "w-test-1")) return 72;
  if (!GameRegistry.IsAllowed(9001235, "") || !GameRegistry.IsAllowed(9001235, null)) return 73;
  if (GameRegistry.IsAllowed(9001235, "non-empty")) return 74;
  if (GameRegistry.Register(9001235, "conflict", "w-test-2")) return 75;
  if (!GameRegistry.Register(9001235, null, "w-test-2")) return 76;
  var (b1Ok, b1Rem) = GameRegistry.Unregister(9001235, "w-test-1");
  if (!b1Ok || b1Rem || !GameRegistry.IsAllowed(9001235, "")) return 77;
  var (b2Ok, b2Rem) = GameRegistry.Unregister(9001235, "w-test-2");
  if (!b2Ok || !b2Rem || GameRegistry.IsAllowed(9001235, "")) return 78;

  // 3. Multi-AppId presence merging, crash isolation, and ReleaseApp
  var presence = new SteamGamePresence();
  var (m1, apps1, c1) = presence.Acquire("worker-dko-g1", 5639130);
  if (!c1 || !apps1.SequenceEqual([5639130u]) || m1.games_played.Count != 1) return 21;
  var (m2, apps2, c2) = presence.Acquire("worker-test-g2", 9001236);
  if (!c2 || !apps2.SequenceEqual([5639130u, 9001236u]) || m2.games_played.Count != 2) return 22;
  var (m3, apps3, c3, had3) = presence.ReleaseClient("worker-test-g2");
  if (!c3 || !had3 || !apps3.SequenceEqual([5639130u]) || m3.games_played.Count != 1) return 23;
  var (m4, apps4, c4) = presence.ReleaseApp(5639130);
  if (!c4 || apps4.Length != 0 || m4.games_played.Count != 0) return 24;

  // 4. CM endpoint validation (cmp + ext, ports 443 and 27xxx)
  if (!SessionBroker.ValidEndpoint("cmp1-hkg1.steamserver.net:443")) return 31;
  if (!SessionBroker.ValidEndpoint("ext1-hkg1.steamserver.net:443")) return 32;
  if (!SessionBroker.ValidEndpoint("ext2-sgp1.steamserver.net:27018")) return 33;
  if (!SessionBroker.ValidEndpoint("cmp12-fra1.steamserver.net:27020")) return 34;
  if (SessionBroker.ValidEndpoint("bad-host.example.com:443")) return 35;
  if (SessionBroker.ValidEndpoint("cmp1-HKG1.steamserver.net:443")) return 36;
  if (SessionBroker.ValidEndpoint("cmp1-hkg1.steamserver.net:80")) return 37;
  if (SessionBroker.ValidEndpoint("cmp1-hkg1.steamserver.net:2701")) return 38;
  if (SessionBroker.ValidEndpoint("cmp1-hkg1.steamserver.net:443\n")) return 39;

  // 5. Route-matched session reuse (rejects revision, endpoint, fingerprint, or proxy URI changes)
  if (!SessionBroker.CanReuseSession(true, "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy", "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy")) return 41;
  if (SessionBroker.CanReuseSession(true, "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy", "acct1", 3, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy")) return 42;
  if (SessionBroker.CanReuseSession(true, "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy", "acct1", 2, "cmp2-sgp1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy")) return 43;
  if (SessionBroker.CanReuseSession(true, "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy", "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-b", "http://127.0.0.1:50001/", "proxy")) return 44;
  if (SessionBroker.CanReuseSession(true, "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50001/", "proxy", "acct1", 2, "ext1-hkg1.steamserver.net:443", "fp-a", "http://127.0.0.1:50002/", "proxy")) return 45;

  // 6. Structured disconnect / logged-off error diagnostics (never bare InvalidOperationException)
  var d1 = new SessionBroker.SessionDisconnectedException("connect", "ext1-hkg1.steamserver.net:443", "disconnected:remote_or_transport", userInitiated: false);
  var i1 = SessionBroker.ErrorResultInfo(d1);
  if (i1.Code != 0 || i1.Name != "disconnected:remote_or_transport") return 51;
  var d2 = new SessionBroker.SessionDisconnectedException("logon", "ext1-hkg1.steamserver.net:443", "logged-off:LoggedInElsewhere", userInitiated: false, loggedOffResult: SteamKit2.EResult.LoggedInElsewhere);
  var i2 = SessionBroker.ErrorResultInfo(d2);
  if (i2.Code != (int)SteamKit2.EResult.LoggedInElsewhere || i2.Name != "LoggedInElsewhere") return 52;

  // 7. Revision-independent owner-scoped idempotent ticket lease ledger
  var ledger = new SessionBroker.TicketLeaseLedger();
  const string sid1 = "76561198000000001";
  const string sid2 = "76561198000000002";
  ledger.Register("lease-1", sid1, "gen-1", "worker-a");
  if (ledger.Lookup("worker-b", sid1, "lease-1").Status != SessionBroker.LeaseLookupStatus.OwnerMismatch) return 61;
  if (ledger.Lookup("worker-a", sid2, "lease-1").Status != SessionBroker.LeaseLookupStatus.OwnerMismatch) return 62;
  if (ledger.Lookup("worker-a", sid1, "lease-1").Status != SessionBroker.LeaseLookupStatus.Active) return 63;
  ledger.MarkReleased("lease-1");
  if (ledger.Lookup("worker-a", sid1, "lease-1").Status != SessionBroker.LeaseLookupStatus.AlreadyReleased) return 64;
  if (ledger.Lookup("worker-b", sid1, "lease-1").Status != SessionBroker.LeaseLookupStatus.OwnerMismatch) return 65;
  ledger.Register("lease-2", sid1, "gen-1", "worker-a");
  ledger.MarkGenerationClosed(sid1, "gen-1");
  if (ledger.Lookup("worker-a", sid1, "lease-2").Status != SessionBroker.LeaseLookupStatus.AlreadyClosed) return 66;
  if (ledger.Lookup("worker-b", sid1, "lease-2").Status != SessionBroker.LeaseLookupStatus.OwnerMismatch) return 67;
  if (ledger.Lookup("worker-a", sid1, "unknown-lease").Status != SessionBroker.LeaseLookupStatus.NotFound) return 68;

  Console.WriteLine(JsonSerializer.Serialize(new {
   ok = true,
   steamKit = typeof(SteamKit2.SteamClient).Assembly.GetName().Version?.ToString() ?? "unknown",
   loginId = GameRegistry.LoginId,
   allowedGames = GameRegistry.All(),
   checks = "owner_refcount_registry+conflict_reject+null_empty_identity+multi_appid_presence+release_app+cm_endpoint_regex+route_reuse+structured_disconnect_errors+owner_scoped_idempotent_lease_ledger"
  }));
  return 0;
 }
}

internal static class ClientCredential {
 internal static bool Valid(string token, string steamid) {
  try {
   var parts = token.Split('.');
   if (token.Length > 8192 || parts.Length != 3) return false;
   var payload = parts[1].Replace('-', '+').Replace('_', '/');
   payload = payload.PadRight((payload.Length + 3) / 4 * 4, '=');
   using var doc = JsonDocument.Parse(Convert.FromBase64String(payload));
   var c = doc.RootElement;
   return c.GetProperty("sub").GetString() == steamid &&
    c.GetProperty("aud").EnumerateArray().Any(a => a.GetString() == "client") &&
    c.GetProperty("exp").GetInt64() > DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 60;
  } catch { return false; }
 }
}
