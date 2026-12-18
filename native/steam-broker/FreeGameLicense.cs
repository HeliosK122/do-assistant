using SteamKit2;

internal static class FreeGameLicense {
 internal sealed record Ownership(uint AppId, EResult Result, bool HasTicket);

 internal static Ownership CaptureOwnership(uint appId, EResult result, byte[]? ticket) {
  try {
   return new Ownership(appId, result, ticket is { Length: > 0 });
  } finally {
   if (ticket != null) Array.Clear(ticket);
  }
 }

 internal static async Task<EResult> Ensure(
  uint expectedAppId,
  Func<Task<Ownership>> read,
  Func<Task<EResult>> grant,
  Action<string> stage
 ) {
  stage("ownership");
  var current = await read();
  if (current.AppId != expectedAppId) throw new InvalidOperationException();
  if (current.Result == EResult.OK && current.HasTicket) return EResult.OK;
  if (current.Result != EResult.AccessDenied)
   return current.Result == EResult.OK ? EResult.Fail : current.Result;

  stage("free-license");
  var result = await grant();
  if (result != EResult.OK) return result;

  stage("ownership");
  current = await read();
  if (current.AppId != expectedAppId) throw new InvalidOperationException();
  return current.Result == EResult.OK && current.HasTicket
   ? EResult.OK
   : current.Result == EResult.OK ? EResult.Fail : current.Result;
 }
}
