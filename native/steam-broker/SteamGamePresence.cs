using SteamKit2.Internal;

// Reference-counted multi-game presence manager for a single shared Steam CM session.
// Multiple independent game workers (identified by clientId) may hold distinct AppIds
// simultaneously on one CM connection; releasing or crashing one worker never clears
// another worker's active AppId.
internal sealed class SteamGamePresence {
 readonly object gate = new();
 readonly HashSet<(string ClientId, uint AppId)> leases = new();

 internal bool HasLease(string clientId, uint appId) {
  lock (gate) return leases.Contains((clientId, appId));
 }

 internal (CMsgClientGamesPlayed Message, uint[] ActiveAppIds, bool Changed) Acquire(string clientId, uint appId) {
  lock (gate) {
   var before = DistinctSortedLocked();
   leases.Add((clientId, appId));
   var after = DistinctSortedLocked();
   return (BuildMessage(after), after, !before.SequenceEqual(after));
  }
 }

 internal (CMsgClientGamesPlayed Message, uint[] ActiveAppIds, bool Changed) Release(string clientId, uint appId) {
  lock (gate) {
   var before = DistinctSortedLocked();
   leases.Remove((clientId, appId));
   var after = DistinctSortedLocked();
   return (BuildMessage(after), after, !before.SequenceEqual(after));
  }
 }

 internal (CMsgClientGamesPlayed Message, uint[] ActiveAppIds, bool Changed, bool HadAny) ReleaseClient(string clientId) {
  lock (gate) {
   var before = DistinctSortedLocked();
   int removed = leases.RemoveWhere(entry => string.Equals(entry.ClientId, clientId, StringComparison.Ordinal));
   var after = DistinctSortedLocked();
   return (BuildMessage(after), after, !before.SequenceEqual(after), removed > 0);
  }
 }

 internal (CMsgClientGamesPlayed Message, uint[] ActiveAppIds, bool Changed) ReleaseApp(uint appId) {
  lock (gate) {
   var before = DistinctSortedLocked();
   leases.RemoveWhere(entry => entry.AppId == appId);
   var after = DistinctSortedLocked();
   return (BuildMessage(after), after, !before.SequenceEqual(after));
  }
 }

 internal uint[] ActiveAppIds() {
  lock (gate) return DistinctSortedLocked();
 }

 uint[] DistinctSortedLocked() => leases.Select(x => x.AppId).Distinct().Order().ToArray();

 internal static CMsgClientGamesPlayed BuildMessage(uint[] appIds) {
  var body = new CMsgClientGamesPlayed();
  foreach (var appId in appIds) {
   body.games_played.Add(new CMsgClientGamesPlayed.GamePlayed { game_id = appId });
  }
  return body;
 }
}
