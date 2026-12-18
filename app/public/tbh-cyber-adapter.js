/* SteamHub transport adapter for monitor, account and market components.
 * Steam account sessions and worker protocol tasks use their live service APIs. */
(()=>{
 'use strict';
 const escaped=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const publicCode=value=>typeof value==='string'&&/^[A-Z][A-Z0-9_]{0,95}$/.test(value)&&!/(PASSWORD|SECRET|COOKIE|TOKEN|CREDENTIAL)/.test(value)?value:'';
 const messages={ACCOUNT_REVIEW_REQUIRED:'账号有原操作待核对。',ACCOUNT_NOT_READY:'账号尚未就绪。',ACCOUNT_PREFLIGHT_FAILED:'启动前检查未完成。',PENDING_RECONCILIATION:'原操作结果待核对。',RECONCILIATION_EVIDENCE_REQUIRED:'核对尚无足够证据，原操作保留。',RECONCILIATION_WINDOW_REQUIRED:'等待当前账号到达安全核对边界。',MANAGEMENT_TOKEN_REQUIRED:'管理连接已失效，请刷新页面。',MANAGEMENT_ACCESS_DENIED:'当前操作未获授权。',RUN_BATCH_BUSY:'已有运行批次，请查看客户端监控。',CONNECTION_FAILED:'管理连接中断，请核对原任务状态。',PREVIEW_PLAN_EXPIRED:'本次预览已超过有效期（15 分钟），请返回重新核对后再提交。'};
 const safePublicMessage=value=>typeof value==='string'&&value.trim().length>0&&value.trim().length<=240&&!/(PASSWORD|SECRET|COOKIE|TOKEN|CREDENTIAL|steamLoginSecure)/i.test(value)?value.trim():'';
 function safeError(error){const code=publicCode(error?.code);if(messages[code])return messages[code];if(code==='MANAGEMENT_INPUT_INVALID'){const msg=safePublicMessage(error?.message);if(msg)return msg;}return '操作未完成或结果待核对，请查看原任务记录。';}
 let accounts=[],jobs=[],reconciliations=[],reading=null,closed=false,accountStatus={busy:false,queued:0};
 const accountMap=new Map(),jobMap=new Map(),reviewMap=new Map();
 function remember(route,data){
  const base=route.split('?')[0];
  if(base==='accounts'&&Array.isArray(data.accounts))accounts=data.accounts.map(row=>({...row,profile:row.profile??(/^7656119\d{10}$/.test(row.steamid??'')?'m-'+row.steamid:null)}));
  if((base==='status'||base==='state')&&Array.isArray(data.jobs))jobs=data.jobs;
  if((base==='status'||base==='state')&&Array.isArray(data.reconciliations))reconciliations=data.reconciliations;
  if(base==='accounts'){accountStatus={busy:data.busy===true,queued:data.queued??0};accountMap.clear();for(const row of accounts)accountMap.set(row.profile,row);}
  if(base==='status'){jobMap.clear();for(const row of jobs)jobMap.set(row.profile,row);reviewMap.clear();for(const row of reconciliations)reviewMap.set(row.profile,row);}
  return data;
 }
 function mergeAccountSession(existing,incoming,row){
  if(!incoming)return existing||null;
  const merged=existing?{...existing}:{};
  for(const [key,value] of Object.entries(incoming)){
   if(value!==undefined)merged[key]=value;
  }
  merged.profile=merged.profile||row?.profile||null;
  merged.steamid=merged.steamid||merged.steamId||row?.steamid||(typeof merged.profile==='string'&&merged.profile.startsWith('m-')?merged.profile.slice(2):'');
  merged.account=merged.account||row?.name||merged.steamid;
  if(existing?.autoConnect!==undefined&&incoming.autoConnect===undefined)merged.autoConnect=existing.autoConnect;
  if(existing?.box&&incoming.box&&!incoming.box.includes('(')&&existing.box.includes(incoming.box))merged.box=existing.box;
  return merged;
 }
 function applyMonitorChange({rows:changed,removed,reset,meta}){
  if(reset){jobMap.clear();reviewMap.clear();}
  for(const profile of removed){jobMap.delete(profile);reviewMap.delete(profile);}
  let accountsTouched=false;
  for(const row of changed){
   if(row.accountSession){
    const isFullSession=Boolean(row.accountSession.steamid||row.accountSession.steamId);
    if(isFullSession){
     const merged=mergeAccountSession(accountMap.get(row.profile),row.accountSession,row);
     if(merged&&merged.steamid){accountMap.set(row.profile,merged);accountsTouched=true;}
    }
   }
   if(row.tbh?.job)jobMap.set(row.profile,row.tbh.job);else jobMap.delete(row.profile);
   if(row.tbh?.reconciliation)reviewMap.set(row.profile,row.tbh.reconciliation);else reviewMap.delete(row.profile);
  }
  if(accountsTouched&&accountMap.size)accounts=[...accountMap.values()];
  jobs=[...jobMap.values()];reconciliations=[...reviewMap.values()];accountStatus=meta.accountStatus??accountStatus;
  if(accountsTouched)window.dispatchEvent(new CustomEvent('tbh-monitor-change',{detail:{profiles:changed.map(row=>row.profile),removed,reset,accountStatus}}));
 }
 async function transport(route,body){
  if(body?.ports?.some(id=>typeof id==='string'&&id.startsWith('lite:'))){body={...body,clientIds:body.ports};delete body.ports;}
  let response,data;
  try{response=await fetch('/api/'+route,{method:body===undefined?'GET':'POST',credentials:'same-origin',cache:'no-store',headers:{'x-control-token':document.querySelector('meta[name="control-token"]')?.content??'',...(body===undefined?{}:{'Content-Type':'application/json'})},...(body===undefined?{}:{body:JSON.stringify(body)})});data=await response.json();}
  catch{throw Object.assign(Error(messages.CONNECTION_FAILED),{code:'CONNECTION_FAILED'});}
  if(!response.ok){const detail=data?.error,code=publicCode(detail?.code??data?.code),detailObj=detail&&typeof detail==='object'?{...detail,code:detail.code??code,message:detail.message??data?.message}:{code,message:typeof detail==='string'?detail:data?.message},text=messages[code]??(typeof detail==='string'?detail:safeError(detailObj)),parts=[text];if(code&&!messages[code])parts.push(code);if(typeof detail?.phase==='string'&&/^[a-z][a-z0-9-]{0,63}$/.test(detail.phase))parts.push(detail.phase);if(typeof detail?.requestId==='string'&&/^[a-f0-9-]{36}(?::\d{1,16})?$/.test(detail.requestId))parts.push('请求 '+detail.requestId);throw Object.assign(Error(parts.join(' · ')),{code:code||'MANAGEMENT_REQUEST_FAILED'});}
  return remember(route,data);
 }
 async function refresh(){if(closed||reading)return reading;const request=Promise.allSettled([transport('accounts'),transport('status')]).finally(()=>{if(reading===request)reading=null;});reading=request;return request;}
 window.WoGTheme=window.TBHTheme??window.WoGTheme;
 window.TBHPages=window.WoGPages;
 window.TBHUI={api:transport,cyberApi:transport,esc:escaped,icon,toast,safeError,getAccounts:()=>accounts,getJobs:()=>jobs,getReconciliations:()=>reconciliations,getAccountStatus:()=>accountStatus,applyMonitorChange,refresh};
 window.api=transport;
 function setupReviewAll(){
  const filter=document.getElementById('reviewFilter'),label=filter?.closest?.('label'),items=document.getElementById('reviewItems'),status=document.getElementById('reviewStatus');
  if(!filter||!label||!items||!status||document.getElementById('reviewAllPending'))return;
  const toolbar=document.createElement('div'),button=document.createElement('button');toolbar.className='review-toolbar';label.before(toolbar);toolbar.append(label);button.type='button';button.id='reviewAllPending';button.className='primary';button.textContent='暂无待核对';button.disabled=true;button.setAttribute('aria-label','一键核对全部待核对事项');toolbar.append(button);
  const scope=document.createElement('p');scope.id='reviewAllScope';scope.className='hint';scope.textContent='核对范围：全部未结案账号事项，包含不阻塞运行的历史审计。证据不足时保留原记录，不会把历史审计改为运行阻塞。';toolbar.after(scope);
  let busy=false;
  const events=()=>rows.flatMap(row=>(row.reviews||[]).filter(review=>review.operation!=='market').map(review=>({...review,port:clientKey(row)})));
  const targets=()=>{const seen=new Set(),list=[];for(const review of events().filter(review=>!review.resolved&&!review.resolvedAt)){if(seen.has(review.port))continue;seen.add(review.port);list.push({port:review.port,id:review.id});}return list;};
  const sync=()=>{const count=targets().length;button.disabled=busy||!count;button.setAttribute('aria-busy',String(busy));button.textContent=busy?'正在核对…':count?'一键核对全部 · '+count:'暂无待核对';};
  const sourceOpen=document.getElementById('openReviews')?.onclick;
  if(sourceOpen)document.getElementById('openReviews').onclick=function(...args){const result=sourceOpen.apply(this,args);sync();return result;};
  filter.addEventListener('change',sync);
  if(typeof MutationObserver==='function')new MutationObserver(sync).observe(items,{childList:true,subtree:true});
  button.onclick=async()=>{
   if(busy)return;const list=targets();if(!list.length){status.textContent='当前没有待核对事项。';sync();return;}
   busy=true;sync();status.textContent='正在提交 '+list.length+' 个账号的核对，原请求不会重发。';
   try{
    const result=await transport('ack',{ports:list.map(target=>target.port),ids:list.map(target=>target.id)});
    try{await poll();}catch{status.textContent='核对请求已提交，状态刷新暂时失败，请稍后重新打开待核对事项。';return;}
    const results=Array.isArray(result.results)?result.results:[],complete=results.filter(item=>item?.ok===true).length,remaining=Math.max(0,list.length-complete);
    status.textContent=remaining?'已提交 '+list.length+' 个账号的核对；'+complete+' 个已结案，'+remaining+' 个仍待证据或业务边界。':'已核对全部 '+complete+' 个账号。';
   }catch(error){status.textContent='一键核对未完成：'+error.message;}
   finally{busy=false;sync();}
  };
  sync();
 }
 document.addEventListener('DOMContentLoaded',setupReviewAll);
 window.addEventListener('pagehide',()=>{closed=true;});
 // One initial account read also supports the existing account/market tools
 // while the authenticated monitor stream performs its first bootstrap.
 transport('accounts').catch(()=>{});
})();
