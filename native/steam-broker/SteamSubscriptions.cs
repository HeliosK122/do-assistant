using System.Diagnostics;
using SteamKit2;

// Read-only LicenseList + complete PICS package proof (parameterized by appId + identity).
internal sealed class SteamSubscriptions {
 internal sealed class SourceException(string code) : InvalidOperationException {
  internal string Code { get; } = code;
  internal LicenseSummary? SafeSource { get; init; }
 }
 internal sealed record LicenseSummary(string schema, string callbackType, int callbackResult, bool licenseListPresent, string licenseCollectionKind,
  int licenseCount, int zeroPackageCount, int duplicatePackageGroups, int duplicateExtraRows, int nonDefaultFlagCount, string[] flagClasses);
 internal const string Schema = "tbh-steam-dlc-subscriptions-v1", Source = "steam-license-list-pics-v1";
 internal static readonly uint[] AppIds = [4427430, 4427420]; // TBH native mask bits 0,1
 internal static readonly TimeSpan MaxAge = TimeSpan.FromMinutes(5);
 internal sealed record License(uint PackageId, ulong AccessToken, ELicenseFlags Flags, int MinuteLimit, int MinutesUsed, DateTime NextProcess,
  uint OwnerAccountId = 0, uint MasterPackageId = 0, ELicenseType LicenseType = default, int LastChangeNumber = 0);
 internal sealed record Snapshot(long Generation, long CapturedAt, long Monotonic, License[] Licenses);
 internal sealed record Package(uint Id, bool MissingToken, bool MetadataOnly, bool UseHttp, Dictionary<string, string> AppIds);
 internal sealed record Subscription(uint appId, bool subscribed);
 internal sealed record Proof(string schema, string source, uint appId, string identity, string account, string steamId, string sessionGeneration,
  long networkRevision, long licenseGeneration, long licenseCapturedAt, long verifiedAt, long expiresAt, Subscription[] subscriptions, int mask);

 readonly object gate = new();
 readonly Action<long, long, bool>? changed;
 readonly TaskCompletionSource first = new(TaskCreationOptions.RunContinuationsAsynchronously);
 Snapshot? snapshot;
 long generation;
 bool invalid;

 internal SteamSubscriptions(Action<long, long, bool>? changed = null) { this.changed = changed; }

 internal void Capture(SteamApps.LicenseListCallback callback) {
  var at = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
  long version;
  bool complete;
  lock (gate) {
   version = ++generation;
   complete = callback.Result == EResult.OK;
   if (!complete) { invalid = true; snapshot = null; }
   else { var rows = CaptureRows(callback); snapshot = new(generation, at, Stopwatch.GetTimestamp(), rows); invalid = false; }
  }
  changed?.Invoke(version, at, complete);
  if (complete) first.TrySetResult();
  else first.TrySetException(new SourceException("LICENSE_LIST_RESULT"));
 }

 internal static License[] CaptureRows(SteamApps.LicenseListCallback callback) => callback.LicenseList.Select(x =>
  new License(x.PackageID, x.AccessToken, x.LicenseFlags, x.MinuteLimit, x.MinutesUsed, x.TimeNextProcess,
   x.OwnerAccountID, x.MasterPackageID, x.LicenseType, x.LastChangeNumber)).ToArray();

 internal static LicenseSummary Summarize(IEnumerable<License> input) {
  var rows = input.ToArray();
  var duplicates = rows.GroupBy(x => x.PackageId).Where(group => group.Count() > 1).ToArray();
  return new("tbh-steam-license-list-summary-v1", "SteamApps.LicenseListCallback", (int)EResult.OK, true, "ReadOnlyCollection<License>",
   rows.Length, rows.Count(x => x.PackageId == 0), duplicates.Length, duplicates.Sum(group => group.Count() - 1), rows.Count(x => x.Flags != ELicenseFlags.None),
   rows.Select(x => x.Flags == ELicenseFlags.None ? "none" : Enum.IsDefined(x.Flags) ? "known-nondefault" : "unknown-flags").Distinct().Order().ToArray());
 }

 internal async Task<Proof> Read(
  SteamApps apps, uint appId, string identity, string account, string steamId,
  string sessionGeneration, long networkRevision, uint ownerAccountId, Func<bool> alive
 ) {
  await first.Task.WaitAsync(TimeSpan.FromSeconds(30));
  Snapshot captured;
  lock (gate) { if (invalid || snapshot == null) throw new SourceException("LICENSE_SNAPSHOT_UNAVAILABLE"); captured = snapshot; }
  Current(captured, alive);
  var licenses = ValidateLicenses(captured.Licenses);
  var packages = new List<Package>();
  foreach (var chunk in licenses.Chunk(100)) {
   Current(captured, alive);
   var requests = PackageRequests(chunk);
   var result = await apps.PICSGetProductInfo(Array.Empty<SteamApps.PICSRequest>(), requests, false).ToTask().WaitAsync(TimeSpan.FromSeconds(30));
   if (!result.Complete || result.Failed || result.Results == null || result.Results.Count == 0) throw new SourceException("PICS_INCOMPLETE");
   var expected = chunk.Select(x => x.PackageId).ToHashSet();
   foreach (var response in result.Results) {
    if (response.UnknownPackages.Count != 0) throw new SourceException("PICS_UNKNOWN_PACKAGE");
    if (response.MetaDataOnly || response.UnknownApps.Count != 0 || response.Apps.Count != 0) throw new SourceException("PICS_INCOMPLETE");
    foreach (var entry in response.Packages) {
     if (!expected.Remove(entry.Key) || entry.Value.ID != entry.Key) throw new SourceException("PICS_UNEXPECTED_PACKAGE");
     var info = entry.Value;
     if (info.MissingToken) throw new SourceException("PICS_MISSING_TOKEN");
     if (info.UseHttp) throw new SourceException("PICS_INCOMPLETE");
     var contents = ParseAppIds(info.KeyValues);
     packages.Add(new(entry.Key, info.MissingToken, response.MetaDataOnly, info.UseHttp, contents));
    }
   }
   if (expected.Count != 0) throw new SourceException("PICS_MISSING_PACKAGE");
   Current(captured, alive);
  }
  var subscribed = Resolve(licenses, packages, ownerAccountId);
  var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
  Current(captured, alive);
  return BuildProof(captured, appId, identity, account, steamId, sessionGeneration, networkRevision, subscribed, now);
 }

 internal static Proof BuildProof(Snapshot captured, uint appId, string identity, string account, string steamId, string sessionGeneration, long networkRevision, int mask, long now) {
  if (mask < 0 || mask > 3 || now < captured.CapturedAt) throw new SourceException("PICS_INCOMPLETE");
  return new(Schema, Source, appId, identity, account, steamId, sessionGeneration, networkRevision,
   captured.Generation, captured.CapturedAt, now, now + (long)MaxAge.TotalMilliseconds,
   AppIds.Select((id, index) => new Subscription(id, (mask & (1 << index)) != 0)).ToArray(), mask);
 }

 internal static Dictionary<string, string> ParseAppIds(KeyValue values) {
  var appNodes = values.Children.Where(x => x.Name == "appids").ToArray();
  if (appNodes.Length == 0) throw new SourceException(values.Children.Any(node => node.Children.Any(child => child.Name == "appids")) ? "PICS_APPIDS_NESTED" : "PICS_APPIDS_MISSING");
  if (appNodes.Length != 1) throw new SourceException("PICS_APPIDS_DUPLICATE");
  if (appNodes[0].Value != null) throw new SourceException("PICS_APPIDS_NONOBJECT");
  var contents = new Dictionary<string, string>();
  foreach (var node in appNodes[0].Children) {
   if (node.Children.Count != 0 || node.Name == null || node.Value == null || !contents.TryAdd(node.Name, node.Value)) throw new SourceException("PICS_APPIDS_INVALID");
  }
  return contents;
 }

 void Current(Snapshot captured, Func<bool> alive) {
  lock (gate) {
   if (invalid || snapshot == null) throw new SourceException("LICENSE_SNAPSHOT_UNAVAILABLE");
   ValidateSnapshot(captured, snapshot.Generation, alive(), Stopwatch.GetTimestamp(), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
  }
 }

 internal static void ValidateSnapshot(Snapshot captured, long currentGeneration, bool alive, long nowMonotonic, long nowMillis) {
  if (!alive) throw new SourceException("STEAM_SESSION_CHANGED");
  if (captured.Generation < 1 || currentGeneration != captured.Generation) throw new SourceException("LICENSE_SNAPSHOT_CHANGED");
  if (nowMonotonic < captured.Monotonic || nowMillis < captured.CapturedAt) throw new SourceException("LICENSE_SNAPSHOT_EXPIRED");
 }

 internal static License[] ValidateLicenses(IEnumerable<License> input) {
  var licenses = input.ToArray();
  var summary = Summarize(licenses);
  if (summary.duplicatePackageGroups > 0) throw new SourceException("LICENSE_DUPLICATE_PACKAGE") { SafeSource = summary };
  return licenses;
 }

 internal static SteamApps.PICSRequest[] PackageRequests(IEnumerable<License> input) => ValidateLicenses(input)
  .Select(license => new SteamApps.PICSRequest(license.PackageId, license.AccessToken)).ToArray();

 internal static (bool? Active, string? Reason) TargetEligibility(License license, uint ownerAccountId) {
  if ((license.Flags & ELicenseFlags.Expired) != 0) return (false, null);
  const ELicenseFlags passive = ELicenseFlags.Renew | ELicenseFlags.LowViolenceContent | ELicenseFlags.ImportedFromSteam2 |
   ELicenseFlags.RegionRestrictionExpired | ELicenseFlags.PreferredOwner;
  if ((license.Flags & ~passive) != 0) return (null, "LICENSE_FLAGS_UNSUPPORTED");
  if (ownerAccountId == 0 || license.OwnerAccountId != ownerAccountId) return (null, "LICENSE_OWNER_UNRESOLVED");
  if (license.MinuteLimit != 0 || license.MinutesUsed != 0 || license.NextProcess.ToUniversalTime() > DateTime.UnixEpoch)
   return (null, "LICENSE_TIMED_UNSUPPORTED");
  if (license.LicenseType != ELicenseType.SinglePurchase) return (null, "LICENSE_TYPE_UNSUPPORTED");
  return (true, null);
 }

 internal static int Resolve(IEnumerable<License> input, IEnumerable<Package> packageInput, uint ownerAccountId) {
  var licenses = ValidateLicenses(input);
  var packages = packageInput.ToArray();
  if (packages.Length != licenses.Length || packages.Select(x => x.Id).Distinct().Count() != packages.Length) throw new SourceException("PICS_MISSING_PACKAGE");
  var apps = new Dictionary<uint, HashSet<uint>>();
  foreach (var license in licenses) {
   var matches = packages.Where(x => x.Id == license.PackageId).ToArray();
   if (matches.Length != 1) throw new SourceException("PICS_MISSING_PACKAGE");
   var package = matches[0];
   if (package.MissingToken) throw new SourceException("PICS_MISSING_TOKEN");
   if (package.MetadataOnly || package.UseHttp) throw new SourceException("PICS_INCOMPLETE");
   var ids = new HashSet<uint>();
   foreach (var entry in package.AppIds) {
    if (!uint.TryParse(entry.Key, out _) || !uint.TryParse(entry.Value, out var appId) || appId == 0) throw new SourceException("PICS_APPIDS_INVALID");
    ids.Add(appId);
   }
   apps.Add(package.Id, ids);
  }
  int mask = 0;
  for (var index = 0; index < AppIds.Length; index++) {
   var relevant = licenses.Where(license => apps[license.PackageId].Contains(AppIds[index])).Select(license => TargetEligibility(license, ownerAccountId)).ToArray();
   if (relevant.Any(item => item.Active == true)) { mask |= 1 << index; continue; }
   var unknown = relevant.FirstOrDefault(item => item.Active == null);
   if (unknown.Reason != null) throw new SourceException(unknown.Reason) { SafeSource = Summarize(licenses) };
  }
  return mask;
 }
}
