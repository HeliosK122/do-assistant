using System.Text.RegularExpressions;

// Dynamic runtime-updatable, owner-tracked game allowlist for Dungekon Online.
// Rejects conflicting identity overwrites and only removes an appId when its last owner leaves.
internal static class GameRegistry {
 internal sealed record GameSpec(uint AppId, string Identity);
 sealed class Entry {
  internal readonly uint AppId;
  internal readonly string Identity;
  internal readonly HashSet<string> Owners = new(StringComparer.Ordinal);
  internal Entry(uint appId, string identity) {
   AppId = appId;
   Identity = identity;
  }
 }

 static readonly object gate = new();
 static readonly Dictionary<uint, Entry> specs = BuildDefault();

 static Dictionary<uint, Entry> BuildDefault() {
  var map = new Dictionary<uint, Entry> {
   [5639130] = new(5639130, "dungekon"),
  };
  var extra = Environment.GetEnvironmentVariable("STEAM_HUB_ALLOWED_GAMES");
  if (!string.IsNullOrWhiteSpace(extra)) {
   foreach (var item in extra.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)) {
    var parts = item.Split(':', 2, StringSplitOptions.TrimEntries);
    if (parts.Length == 2 && uint.TryParse(parts[0], out var appId) && appId > 0 && ValidIdentity(parts[1])) {
     if (!map.ContainsKey(appId)) map[appId] = new(appId, parts[1]);
    }
   }
  }
  return map;
 }

 internal static uint LoginId {
  get {
   var raw = Environment.GetEnvironmentVariable("STEAM_HUB_LOGIN_ID");
   return uint.TryParse(raw, out var parsed) && parsed > 0 ? parsed : 24702601u;
  }
 }

 internal static bool ValidIdentity(string? identity) =>
  identity == null || identity.Length == 0 || Regex.IsMatch(identity, @"\A[a-zA-Z0-9._-]{1,64}\z");

 internal static bool Register(uint appId, string? identity, string ownerId = "default") {
  if (appId == 0 || !ValidIdentity(identity) || string.IsNullOrEmpty(ownerId)) return false;
  var norm = identity ?? "";
  lock (gate) {
   if (specs.TryGetValue(appId, out var existing)) {
    if (!string.Equals(existing.Identity, norm, StringComparison.Ordinal)) return false;
    existing.Owners.Add(ownerId);
    return true;
   }
   var entry = new Entry(appId, norm);
   entry.Owners.Add(ownerId);
   specs[appId] = entry;
   return true;
  }
 }

 internal static (bool Ok, bool FullyRemoved) Unregister(uint appId, string ownerId = "default") {
  if (appId == 0) return (false, false);
  lock (gate) {
   if (!specs.TryGetValue(appId, out var existing)) return (false, false);
   if (existing.Owners.Count > 0) {
    if (!existing.Owners.Remove(ownerId)) return (false, false);
   }
   if (existing.Owners.Count == 0) {
    specs.Remove(appId);
    return (true, true);
   }
   return (true, false);
  }
 }

 internal static bool IsAllowed(uint appId, string? identity) {
  var norm = identity ?? "";
  lock (gate) {
   return specs.TryGetValue(appId, out var spec) &&
    string.Equals(spec.Identity, norm, StringComparison.Ordinal);
  }
 }

 internal static GameSpec[] All() {
  lock (gate) {
   return specs.Values.OrderBy(s => s.AppId).Select(s => new GameSpec(s.AppId, s.Identity)).ToArray();
  }
 }
}
