using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

// Fixed local byte crypto only. No Steam identity, file path, shell or callback
// is accepted on this wire. CurrentUser DPAPI, no optional entropy, no UI.
internal sealed class LocalDpapiProtocol : IDisposable {
 internal const int FrameBytes=16384, ChunkBytes=4096, MaxBytes=9*1024*1024, ProtectBytes=8*1024*1024;
 internal const string Kind="tbh-local-dpapi-v1",Result="tbh-local-dpapi-result-v1";
 readonly object gate=new();
 readonly Action<object> emit;
 readonly Func<string,byte[],byte[]> crypto;
 readonly TimeSpan timeout;
 readonly HashSet<string> retired=new();readonly Queue<string> retiredOrder=new();
 Context? current;bool closed;
 sealed class Context(string id,string op,int bytes,int chunks,string hash) {
  internal readonly string Id=id,Op=op,Hash=hash;
  internal readonly byte[] Input=new byte[bytes];internal readonly int Chunks=chunks;
  internal int Next,Received;internal bool Started,Cancelled;internal Timer? Timer;
 }
 internal LocalDpapiProtocol(Action<object> emit,Func<string,byte[],byte[]>? crypto=null,TimeSpan? timeout=null){
  this.emit=emit;this.crypto=crypto??Crypt;this.timeout=timeout??TimeSpan.FromSeconds(30);
  if(this.timeout<=TimeSpan.Zero||this.timeout>TimeSpan.FromSeconds(30))throw new ArgumentOutOfRangeException(nameof(timeout));
 }
 internal static object Ready()=>new {kind="tbh-local-dpapi-ready-v1",version=1,frameBytes=FrameBytes,chunkBytes=ChunkBytes,maxTransferBytes=MaxBytes,protectBytes=ProtectBytes,timeoutMillis=30000,nativeSlots=1};
 static bool Uuid(string? value)=>value!=null&&Regex.IsMatch(value,@"\A[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}\z");
 static bool Exact(JsonElement value,params string[] names)=>value.ValueKind==JsonValueKind.Object&&value.EnumerateObject().Count()==names.Length&&names.All(name=>value.TryGetProperty(name,out _));
 static string Text(JsonElement value,string name)=>value.TryGetProperty(name,out var v)&&v.ValueKind==JsonValueKind.String?v.GetString()??"":"";
 static int Number(JsonElement value,string name)=>value.TryGetProperty(name,out var v)&&v.TryGetInt32(out var number)?number:-1;
 void Error(string id,string code){if(!closed)emit(new {kind=Result,request=id,phase="error",code});}
 void Retire(string id){if(!retired.Add(id))return;retiredOrder.Enqueue(id);while(retiredOrder.Count>64)retired.Remove(retiredOrder.Dequeue());}
 void Reject(Context context,string code){
  if(!ReferenceEquals(current,context)||context.Cancelled)return;
  context.Cancelled=true;context.Timer?.Dispose();Error(context.Id,code);
  if(!context.Started){CryptographicOperations.ZeroMemory(context.Input);current=null;Retire(context.Id);}
  // A running Win32 call keeps its slot and buffers until its own finally.
 }
 internal bool TryHandle(string line){
  JsonDocument document;
  try{document=JsonDocument.Parse(line);}catch(JsonException){return false;}
  using(document){var value=document.RootElement;
   if(value.ValueKind!=JsonValueKind.Object||Text(value,"kind")!=Kind)return false;
   var id=Text(value,"request");
   lock(gate){
    if(closed)return true;
    if(!Uuid(id)){Error("","INPUT");return true;}
    if(Encoding.UTF8.GetByteCount(line)>FrameBytes){if(current?.Id==id)Reject(current,"LIMIT");else Error(id,"LIMIT");return true;}
    try{Handle(value,id);}catch{if(current?.Id==id)Reject(current,"INPUT");else Error(id,"INPUT");}
   }
   return true;
  }
 }
 void Handle(JsonElement value,string id){
  var phase=Text(value,"phase");
  if(phase=="cancel"){
   if(!Exact(value,"kind","request","phase")){if(current?.Id==id)Reject(current,"INPUT");else Error(id,"INPUT");return;}
   if(current?.Id==id)Reject(current,"CANCELLED");return;
  }
  if(phase=="begin"){
   if(current!=null){if(current.Id==id)Reject(current,"SEQUENCE");else Error(id,"BUSY");return;}
   if(retired.Contains(id)){Error(id,"SEQUENCE");return;}
   var op=Text(value,"op");var length=Number(value,"byteLength");var chunks=Number(value,"chunkCount");var hash=Text(value,"sha256");
   if(!Exact(value,"kind","request","phase","op","byteLength","chunkCount","sha256")||
      op is not ("protect" or "unprotect")||length<1||length>(op=="protect"?ProtectBytes:MaxBytes)||
      chunks!=(length+ChunkBytes-1)/ChunkBytes||!Regex.IsMatch(hash,@"\A[a-f0-9]{64}\z")){Error(id,"LIMIT");Retire(id);return;}
   var context=new Context(id,op,length,chunks,hash);current=context;
   context.Timer=new Timer(_=>{lock(gate){if(!closed&&ReferenceEquals(current,context))Reject(context,"TIMEOUT");}},null,timeout,Timeout.InfiniteTimeSpan);
   return;
  }
  var active=current;
  if(active==null||active.Id!=id){Error(id,"SEQUENCE");return;}
  if(active.Cancelled)return;
  if(active.Started){Reject(active,"SEQUENCE");return;}
  if(phase=="chunk"){
   var data=Text(value,"data");var index=Number(value,"index");
   if(!Exact(value,"kind","request","phase","index","data")||index!=active.Next||index>=active.Chunks||data.Length>((ChunkBytes+2)/3)*4||data.Length%4!=0||!Regex.IsMatch(data,@"\A[A-Za-z0-9+/]*={0,2}\z")){Reject(active,"SEQUENCE");return;}
   byte[]? chunk=null;
   try{
    chunk=Convert.FromBase64String(data);
    if(Convert.ToBase64String(chunk)!=data||chunk.Length!=Math.Min(ChunkBytes,active.Input.Length-active.Received)){Reject(active,"SEQUENCE");return;}
    chunk.CopyTo(active.Input,active.Received);active.Received+=chunk.Length;active.Next++;
   }finally{if(chunk!=null)CryptographicOperations.ZeroMemory(chunk);}
   return;
  }
  if(phase=="end"){
   if(!Exact(value,"kind","request","phase")||active.Next!=active.Chunks||active.Received!=active.Input.Length){Reject(active,"SEQUENCE");return;}
   if(Convert.ToHexString(SHA256.HashData(active.Input)).ToLowerInvariant()!=active.Hash){Reject(active,"HASH");return;}
   active.Started=true;_ = Task.Run(()=>Work(active));return;
  }
  Reject(active,"INPUT");
 }
 bool Send(Context context,object frame){lock(gate){if(closed||context.Cancelled||!ReferenceEquals(current,context))return false;emit(frame);return true;}}
 void Work(Context context){
  byte[]? output=null;bool success=false;var code="CRYPTO";
  try{
   lock(gate){if(closed||context.Cancelled||!ReferenceEquals(current,context))return;}
   output=crypto(context.Op,context.Input);
   if(output.Length>MaxBytes){code="LIMIT";return;}
   var count=(output.Length+ChunkBytes-1)/ChunkBytes;var hash=Convert.ToHexString(SHA256.HashData(output)).ToLowerInvariant();
   if(!Send(context,new {kind=Result,request=context.Id,phase="begin",byteLength=output.Length,chunkCount=count,sha256=hash}))return;
   for(int at=0,index=0;at<output.Length;at+=ChunkBytes,index++)
    if(!Send(context,new {kind=Result,request=context.Id,phase="chunk",index,data=Convert.ToBase64String(output,at,Math.Min(ChunkBytes,output.Length-at))}))return;
   success=true;
  }catch{code="CRYPTO";}
  finally{
   if(output!=null)CryptographicOperations.ZeroMemory(output);CryptographicOperations.ZeroMemory(context.Input);
   lock(gate){
    context.Timer?.Dispose();
    if(ReferenceEquals(current,context)){
     current=null;Retire(context.Id);
     if(!closed&&!context.Cancelled){if(success)emit(new {kind=Result,request=context.Id,phase="end"});else Error(context.Id,code);}
    }
   }
  }
 }
 public void Dispose(){lock(gate){if(closed)return;closed=true;if(current!=null){current.Cancelled=true;current.Timer?.Dispose();if(!current.Started){CryptographicOperations.ZeroMemory(current.Input);current=null;}}retired.Clear();retiredOrder.Clear();}}

 [StructLayout(LayoutKind.Sequential)] struct DataBlob {internal int Length;internal IntPtr Data;}
 [DllImport("crypt32.dll",CharSet=CharSet.Unicode,SetLastError=true)]
 [return:MarshalAs(UnmanagedType.Bool)]
 static extern bool CryptProtectData(ref DataBlob input,string? description,IntPtr entropy,IntPtr reserved,IntPtr prompt,uint flags,out DataBlob output);
 [DllImport("crypt32.dll",CharSet=CharSet.Unicode,SetLastError=true)]
 [return:MarshalAs(UnmanagedType.Bool)]
 static extern bool CryptUnprotectData(ref DataBlob input,IntPtr description,IntPtr entropy,IntPtr reserved,IntPtr prompt,uint flags,out DataBlob output);
 [DllImport("kernel32.dll")] static extern IntPtr LocalFree(IntPtr data);
 static void ClearNative(DataBlob blob){if(blob.Data==IntPtr.Zero)return;var zeros=new byte[4096];for(int at=0;at<blob.Length;at+=zeros.Length)Marshal.Copy(zeros,0,IntPtr.Add(blob.Data,at),Math.Min(zeros.Length,blob.Length-at));}
 static byte[] Crypt(string op,byte[] input){
  if(!OperatingSystem.IsWindows()||input.Length<1||input.Length>(op=="protect"?ProtectBytes:MaxBytes))throw new InvalidOperationException();
  var pinned=GCHandle.Alloc(input,GCHandleType.Pinned);DataBlob output=default;
  try{
   var blob=new DataBlob{Length=input.Length,Data=pinned.AddrOfPinnedObject()};
   var ok=op=="protect"?CryptProtectData(ref blob,null,IntPtr.Zero,IntPtr.Zero,IntPtr.Zero,1,out output):CryptUnprotectData(ref blob,IntPtr.Zero,IntPtr.Zero,IntPtr.Zero,IntPtr.Zero,1,out output);
   if(!ok||output.Length<0||output.Length>MaxBytes)throw new InvalidOperationException();
   var bytes=new byte[output.Length];if(bytes.Length>0)Marshal.Copy(output.Data,bytes,0,bytes.Length);return bytes;
  }finally{if(output.Data!=IntPtr.Zero){try{ClearNative(output);}finally{LocalFree(output.Data);}}pinned.Free();}
 }
}
