using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using SteamKit2;
using SteamKit2.Authentication;

// Synthetic per-account machine info provider (no host hardware API calls).
internal sealed class SyntheticMachineInfoProvider : IMachineInfoProvider {
 readonly byte[] seed;
 internal SyntheticMachineInfoProvider(string value) {
  if (!Regex.IsMatch(value, @"\A[a-f0-9]{64}\z")) throw new InvalidOperationException();
  seed = Convert.FromHexString(value);
 }
 byte[] Derive(string purpose) => HMACSHA256.HashData(seed, Encoding.UTF8.GetBytes("wog-device-v1:" + purpose));
 public byte[] GetMachineGuid() => Encoding.UTF8.GetBytes(new Guid(Derive("guid").AsSpan(0, 16)).ToString());
 public byte[] GetMacAddress() { var bytes = Derive("mac")[..6]; bytes[0] = (byte)((bytes[0] | 2) & 254); return bytes; }
 public byte[] GetDiskId() => Encoding.UTF8.GetBytes(Convert.ToHexString(Derive("disk")[..16]));
}

internal sealed class AccountNetworkProfile {
 public string steamId { get; set; } = "";
 public string profileId { get; set; } = "";
 public long revision { get; set; }
 public string steamDeviceName { get; set; } = "";
 public string machineSeed { get; set; } = "";
 public string mode { get; set; } = "";
 public LocalProxy? proxy { get; set; }

 internal sealed class LocalProxy {
  public string uri { get; set; } = "";
  public string username { get; set; } = "";
  public string password { get; set; } = "";
 }

 internal void Validate(string id) {
  if (steamId != id ||
      !Regex.IsMatch(steamId, @"\A7656119\d{10}\z") ||
      !Guid.TryParseExact(profileId, "D", out _) ||
      revision < 1 ||
      !Regex.IsMatch(steamDeviceName, @"\A[A-Za-z0-9](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9])?\z") ||
      !Regex.IsMatch(machineSeed, @"\A[a-f0-9]{64}\z") ||
      !(mode == "direct" && proxy == null || mode == "proxy" && proxy != null))
   throw new InvalidOperationException();
  if (proxy != null) ValidateLocalProxy(proxy);
 }

 internal static void ValidateLocalProxy(LocalProxy proxy) {
  if (!Uri.TryCreate(proxy.uri, UriKind.Absolute, out var uri) ||
      uri.Scheme != "http" || uri.Host != "127.0.0.1" || uri.Port <= 0 ||
      uri.UserInfo != "" || uri.AbsolutePath != "/" || uri.Query != "" || uri.Fragment != "" ||
      proxy.username != "wog" || !Regex.IsMatch(proxy.password, @"\A[a-f0-9]{64}\z"))
   throw new InvalidOperationException();
 }

 internal static WebProxy CreateProxy(LocalProxy proxy) {
  ValidateLocalProxy(proxy);
  return new WebProxy(proxy.uri, false) {
   UseDefaultCredentials = false,
   Credentials = new NetworkCredential(proxy.username, proxy.password)
  };
 }

 internal HttpClient CreateHttpClient(HttpClientPurpose _) {
  var handler = new HttpClientHandler { UseProxy = mode == "proxy" };
  if (proxy != null) handler.Proxy = CreateProxy(proxy);
  return new HttpClient(handler);
 }

 internal static SteamConfiguration Configuration(AccountNetworkProfile? profile, string id) {
  if (profile == null) {
   if (Environment.GetEnvironmentVariable("TBH_ACCOUNT_NETWORK") == "1") throw new InvalidOperationException();
   return SteamConfiguration.Create(b => b.WithProtocolTypes(ProtocolTypes.WebSocket));
  }
  profile.Validate(id);
  return SteamConfiguration.Create(b => b
   .WithProtocolTypes(ProtocolTypes.WebSocket)
   .WithHttpClientFactory(profile.CreateHttpClient)
   .WithMachineInfoProvider(new SyntheticMachineInfoProvider(profile.machineSeed)));
 }

 internal static void RequireIdentity(AccountNetworkProfile? profile) {
  if (profile == null) {
   if (Environment.GetEnvironmentVariable("TBH_ACCOUNT_NETWORK") == "1") throw new InvalidOperationException();
  } else profile.Validate(profile.steamId);
 }

 internal static AuthSessionDetails AuthenticationDetails(
  AccountNetworkProfile? profile, string account, string password, bool remember, IAuthenticator? authenticator
 ) {
  RequireIdentity(profile);
  var details = new AuthSessionDetails {
   Username = account, Password = password, IsPersistentSession = remember, Authenticator = authenticator,
   DeviceFriendlyName = profile?.steamDeviceName ?? Environment.MachineName + " (SteamKit2)"
  };
  if (profile != null) details.ClientOSType = EOSType.Win11;
  return details;
 }

 internal static SteamUser.LogOnDetails LogOnDetails(
  AccountNetworkProfile? profile, string account, string token, bool remember
 ) {
  RequireIdentity(profile);
  var details = new SteamUser.LogOnDetails {
   MachineName = profile?.steamDeviceName ?? Environment.MachineName,
   Username = account,
   AccessToken = token,
   ShouldRememberPassword = remember,
   LoginID = GameRegistry.LoginId
  };
  if (profile != null) details.ClientOSType = EOSType.Win11;
  return details;
 }
}
