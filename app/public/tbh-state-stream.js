/* Incremental transport for the existing Cyber components. All messages are
 * disposable projections; actions still use their original authenticated APIs. */
(()=>{
 'use strict';
 const validProfile=value=>typeof value==='string'&&/^m-7656119\d{10}$/.test(value);
 const validCursor=value=>Number.isSafeInteger(value)&&value>=0;
 const maxRows=512,maxLine=256*1024;
 let epoch=null,cursor=0,complete=false,closed=false,paused=false,started=false,controller=null,retry=null,attempt=0;
 let meta={},records=new Map(),dirty=new Map(),removed=new Set(),reset=false,paint=null,bootstrap=null;
 const details=new Map(),detailReads=new Map();
 const schedule=callback=>typeof requestAnimationFrame==='function'?requestAnimationFrame(callback):setTimeout(callback,0);
 function formatHubVersion(raw){
  const text=String(raw||'').trim();
  const semver=text.match(/(\d+\.\d+\.\d+)/);
  return semver?'v'+semver[1]:'v0.1.0';
 }
 function formatHubVersionTitle(raw){
  const text=String(raw||'').trim();
  const semver=text.match(/(\d+\.\d+\.\d+)/);
  const full=semver?'DO 助手 '+semver[1]:'DO 助手';
  return text&&text!==full&&text!=='1'?full+' ('+text+')':full;
 }
 function connection(online){
  if(typeof controllerExiting!=='undefined'&&controllerExiting)return;
  const label=document.getElementById('connection'),card=document.querySelector('.connection-card');
  if(label)label.textContent=online?'已连接':'连接中断';card?.classList.toggle('offline',!online);
  if(online){const time=document.getElementById('connectionTime'),version=document.getElementById('appVersion'),now=new Date();
   if(time){time.textContent=now.toLocaleTimeString('zh-CN',{hour12:false,hour:'2-digit',minute:'2-digit',second:'2-digit'});time.title=now.toLocaleString('zh-CN',{hour12:false});}
   if(version){version.textContent=formatHubVersion(meta.version);version.title=formatHubVersionTitle(meta.version);}}
 }
 function paintChanges(){
  paint=null;const changed=[...dirty.values()],deleted=[...removed];dirty.clear();removed.clear();
  window.TBHUI?.applyMonitorChange?.({rows:changed,removed:deleted,reset,meta});reset=false;
  if(typeof rows!=='undefined'){
   rows=[...records.values()].filter(row=>row.monitorHidden!==true).map(row=>{const detail=details.get(row.clientId);return detail?{...row,logs:detail.logs}:row;});
   const keys=new Set(rows.map(clientKey));selected=new Set([...selected].filter(key=>keys.has(key)));render();
   if(typeof focused!=='undefined'&&focused&&document.getElementById('settingsDrawer')?.open&&changed.some(row=>row.clientId===focused))void loadDetails(focused).catch(()=>{});
  }
  connection(true);
 }
 function changed(){if(paint===null)paint=schedule(paintChanges);}
 function checkRow(row){
  if(!row||!validProfile(row.profile)||row.clientId!=='lite:'+row.profile.slice(2)||row.steamid!==row.profile.slice(2))throw Error('Invalid projection row');
  return row;
 }
 function receive(frame){
  if(!frame||typeof frame.type!=='string'||typeof frame.streamEpoch!=='string'||!frame.streamEpoch||frame.streamEpoch.length>128||!validCursor(frame.cursor))throw Error('Invalid stream frame');
  if(frame.type==='resync'){epoch=null;cursor=0;complete=false;bootstrap=null;throw Error('Projection requires resync');}
  if(frame.type==='snapshot-begin'){
   bootstrap={epoch:frame.streamEpoch,cursor:frame.cursor,rows:new Map(),meta:frame.meta??{}};return;
  }
  if(frame.type==='snapshot-row'){
   if(!bootstrap||frame.streamEpoch!==bootstrap.epoch||frame.cursor!==bootstrap.cursor)throw Error('Snapshot watermark mismatch');
   const row=checkRow(frame.row);if(bootstrap.rows.has(row.profile)||bootstrap.rows.size>=maxRows)throw Error('Snapshot account bound');bootstrap.rows.set(row.profile,row);return;
  }
  if(frame.type==='snapshot-end'){
   if(!bootstrap||frame.streamEpoch!==bootstrap.epoch||frame.cursor!==bootstrap.cursor)throw Error('Snapshot watermark mismatch');
   records=bootstrap.rows;meta=bootstrap.meta;epoch=bootstrap.epoch;cursor=bootstrap.cursor;complete=true;bootstrap=null;details.clear();
   dirty=new Map(records);removed.clear();reset=true;attempt=0;changed();return;
  }
  if(!complete||frame.streamEpoch!==epoch||bootstrap)throw Error('Stream epoch mismatch');
  if(frame.type==='resume'){if(frame.after!==cursor||frame.cursor!==cursor)throw Error('Resume cursor mismatch');attempt=0;connection(true);return;}
  if(frame.type==='heartbeat'){if(frame.cursor!==cursor)throw Error('Transport cursor gap');connection(true);return;}
  if(frame.cursor<=cursor)return; // Retransmission is idempotent.
  if(frame.cursor!==cursor+1)throw Error('Transport cursor gap');
  if(frame.type==='upsert'){
   const row=checkRow(frame.row);if(!records.has(row.profile)&&records.size>=maxRows)throw Error('Projection account bound');
   records.set(row.profile,row);dirty.set(row.profile,row);removed.delete(row.profile);
   const detail=details.get(row.clientId);
   if(detail){const logs=new Map((detail.logs??[]).map(log=>[JSON.stringify([log.at,log.kind,log.message]),log]));for(const log of row.logs??[])logs.set(JSON.stringify([log.at,log.kind,log.message]),log);details.set(row.clientId,{...detail,logs:[...logs.values()].sort((a,b)=>a.at-b.at).slice(-64)});}
  }else if(frame.type==='remove'){
   if(!validProfile(frame.profile))throw Error('Invalid removed account');records.delete(frame.profile);dirty.delete(frame.profile);removed.add(frame.profile);details.delete('lite:'+frame.profile.slice(2));
  }else if(frame.type==='metadata')meta=frame.meta??{};
  else throw Error('Unknown stream frame');
  cursor=frame.cursor;attempt=0;changed();
 }
 async function read(response){
  if(!response.body?.getReader)throw Error('Streaming response unavailable');
  const reader=response.body.getReader(),decoder=new TextDecoder('utf-8',{fatal:true});let buffer='';
  try{
   for(;;){const {value,done}=await reader.read();if(done)break;const chunk=decoder.decode(value,{stream:true});
    // Consume lines as they arrive. One partial message is bounded independently
    // of the total replay/snapshot size; no complete response is accumulated.
    let start=0;for(let i=0;i<chunk.length;i++)if(chunk[i]==='\n'){
     if(buffer.length+i-start>maxLine)throw Error('Stream frame bound');const text=buffer+chunk.slice(start,i);buffer='';start=i+1;if(text)receive(JSON.parse(text));
    }
    buffer+=chunk.slice(start);if(buffer.length>maxLine)throw Error('Stream frame bound');
   }
   if(buffer||decoder.decode())throw Error('Incomplete stream frame');
  }finally{try{await reader.cancel();}catch{}reader.releaseLock?.();}
 }
 async function connect(){
  if(closed||paused||controller)return;controller=new AbortController();const active=controller;
  try{
   const query=complete&&epoch?'?epoch='+encodeURIComponent(epoch)+'&after='+cursor:'';
   const response=await fetch('/api/state-stream'+query,{credentials:'same-origin',cache:'no-store',headers:{'x-control-token':document.querySelector('meta[name="control-token"]')?.content??''},signal:active.signal});
   if(response.status===401||response.status===403){closed=true;throw Error('Management authentication expired');}
   if(response.status===404){closed=true;if(typeof poll==='function')await poll();return;}
   if(!response.ok)throw Error('Management stream unavailable');
   await read(response);
  }catch(error){
   if(!active.signal.aborted){connection(false);if(error.message!=='Management stream unavailable'&&error.name!=='TypeError'&&!closed){epoch=null;cursor=0;complete=false;bootstrap=null;}}
  }finally{
   if(controller===active)controller=null;
   if(!closed&&!paused){connection(false);const wait=Math.min(15000,1000*2**Math.min(attempt++,4));retry=setTimeout(()=>{retry=null;void connect();},wait);}
  }
 }
 async function loadDetails(key){
  const profile=typeof key==='string'&&key.startsWith('lite:')?'m-'+key.slice(5):key;if(!validProfile(profile))return;
  if(detailReads.has(profile))return detailReads.get(profile);
  const before=records.get(profile),request=(async()=>{
   const data=await window.TBHUI.api('state-detail?profile='+profile),current=records.get(profile);
   // A late details read cannot regress a newer monitor revision or job.
   if(!data.row||!current||current!==before)return;
   details.clear();details.set(current.clientId,{logs:data.row.logs??[]});changed();
  })().finally(()=>detailReads.delete(profile));detailReads.set(profile,request);return request;
 }
 const api=window.TBHStateStream={
  start(){if(started)return;started=true;void connect();},
  stop(){closed=true;clearTimeout(retry);retry=null;controller?.abort();},
  pause(){paused=true;clearTimeout(retry);retry=null;controller?.abort();},
  resume(){if(closed)return;paused=false;void connect();},
  resync(){if(closed)return;epoch=null;cursor=0;complete=false;bootstrap=null;attempt=0;clearTimeout(retry);retry=null;const prev=controller;controller=null;prev?.abort();if(!paused)void connect();},
  loadDetails,
  status:()=>({complete,streamEpoch:epoch,cursor,accounts:records.size}),
 };
 window.addEventListener('pagehide',()=>api.stop());
 document.addEventListener('visibilitychange',()=>{if(document.hidden)api.pause();else api.resume();});
})();
