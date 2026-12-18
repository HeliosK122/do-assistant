/* SteamHub market transport seam.
 * Only the declared panel DTO is consumed; no receipt, cookie or credential is rendered. */
(()=>{
 'use strict';
 const ui=window.TBHUI;
 window.$=id=>document.getElementById(id);window.esc=ui.esc;window.icon=ui.icon;window.toast=ui.toast;
 window.readClientKey=value=>String(value);
 const unavailable=()=>{throw Object.assign(Error('此功能当前不可用，请查看账号连接或任务状态。'),{code:'MARKET_UNAVAILABLE'});};
 const request=async(route,body)=>{try{return await ui.api(route,body);}catch{throw Object.assign(Error('市场操作未完成或结果待核对，请刷新原任务；不要重复提交。'),{code:'MARKET_REQUEST_FAILED'});}};
 window.safely=fn=>async function(...args){try{return await fn.apply(this,args);}catch(error){ui.toast(error?.message||'市场状态待核对。',true);}};
 let cached=null,at=0,loading=null;const reads=new Map();
 const defaults={underpricePrice:'0.01',buyModeEnabled:true,buyModeThresholdPercent:5,buyModeMinBuyCount:1};
 async function status(force=false){
  if(!force&&cached&&Date.now()-at<750)return cached;if(loading)return loading;
  const work=request('market/status').then(value=>{
   const next={profiles:[],quotes:[],tasks:[],uploads:[],listings:[],capabilities:{},...value};
   const profiles=new Map(safeProfiles(next).map(p=>[p.profile,p]));
   for(const before of safeProfiles(cached??{})){
    const after=profiles.get(before.profile);
    if(!after||before.ownerRunning!==after.ownerRunning||canRead(before)!==canRead(after)){
     reads.delete('inventory:'+before.profile);reads.delete('listings:'+before.profile);
    }
   }
   cached=next;at=Date.now();window.dispatchEvent(new CustomEvent('market-status-updated',{detail:cached}));return cached;
  }).finally(()=>{if(loading===work)loading=null;});
  loading=work;return work;
 }
 const name=profile=>ui.getAccounts().find(row=>row.profile===profile)?.account||profile;
 const safeProfiles=s=>(s.profiles||[]).filter(p=>typeof p.profile==='string');
 const profileFor=(s,key)=>safeProfiles(s).find(p=>p.profile===key||p.steamid===key);
 const sessionReady=p=>['ready','connected'].includes(p.sessionState);
 const canRead=p=>p.marketReadAvailable===true||p.marketReadAvailable===undefined&&sessionReady(p);
 const liveMarket=p=>p.ownerRunning===true&&p.connected===true;
 const listingReady=p=>liveMarket(p)&&p.capabilities?.listing===true;
 const batchByProfile=new Map();
 const reviewResult=row=>row.error?.needsReview===true||/UNKNOWN/.test(row.error?.code??'')||row.error?.code==='MANAGEMENT_REQUEST_FAILED';
 const batchRowText=row=>row.ok?'已接受'+(row.jobId?' · '+row.jobId:''):(reviewResult(row)?'待核对原任务':'未提交')+' · '+(row.error?.code??'MARKET_RESULT_UNCONFIRMED');
 async function batch(route,profiles,body={}){
  const s=await status(),eligibleSet=new Set(safeProfiles(s).filter(p=>route==='market/policy'||liveMarket(p)).map(p=>p.profile)),targets=profiles.filter(p=>eligibleSet.has(p));
  const data=targets.length?await request(route,{...body,profiles:targets}):{results:[]};
  const results=profiles.map(profile=>{const row=(data.results??[]).find(r=>r.profile===profile);return !eligibleSet.has(profile)?{profile,ok:false,error:{code:'MARKET_SESSION_NOT_RUNNING',needsReview:false}}:
   row??{profile,ok:false,error:{code:'MARKET_RESULT_UNCONFIRMED',needsReview:true}};});
  const accepted=results.filter(r=>r.ok===true).length,review=results.filter(r=>r.ok!==true&&reviewResult(r)).length,failed=results.length-accepted-review;
  const result={...data,results,accepted,failed,review,summary:'已接受 '+accepted+' 个账号 · 未提交 '+failed+' 个 · 待核对 '+review+' 个',
   details:results.map(row=>name(row.profile)+'：'+batchRowText(row))};
  for(const row of results)batchByProfile.set(row.profile,row);return result;
 }
 function clients(s){return safeProfiles(s).map(p=>{const job=ui.getJobs().find(j=>j.profile===p.profile),automation=job?.automation??{};
  return {port:p.profile,profile:p.profile,name:name(p.profile),steamid:p.steamid,enabled:p.policy?.enabled===true,
   online:job?.state==='running',connected:p.sessionState==='ready'||p.sessionState==='connected',threshold:p.policy?.threshold,
   currency:p.wallet?.currency??s.anchor?.currency??1,effectiveThresholdFen:p.effectiveThresholdFen??s.anchor?.effectiveThresholdFen??null,
   pricing:p.policy?.pricing??{},target:automation.target??null,autoSell:p.autoSell??automation.autoSell??{enabled:p.policy?.enabled===true,status:p.sessionState},
   batchStatus:batchByProfile.has(p.profile)?batchRowText(batchByProfile.get(p.profile)):null,queueStatus:p.error?'连接待确认':({progression:'自动推进',resource:'补充资源',farm:'目标复刷',waiting:'等待目标',review:'待核对'}[automation.phase]||({ready:'已连接',connected:'已连接',closed:'等待连接'}[p.sessionState]||'等待任务'))};});}
 function read(kind,profile,force=false){
  const key=kind+':'+profile,old=reads.get(key);
  if(old?.pending)return old.pending;
  if(old&&!force)return old.error?Promise.reject(old.error):Promise.resolve(old.value);
  const pending=ui.api('market/'+kind+'?'+new URLSearchParams({profile})).then(value=>{
   if(reads.get(key)?.pending===pending)reads.set(key,{value,at:Date.now()});return value;
  },error=>{if(reads.get(key)?.pending===pending)reads.set(key,{error,at:Date.now()});throw error;});
  reads.set(key,{...old,pending});return pending;
 }
 const inventory=(profile,force)=>read('inventory',profile,force);
 const listings=(profile,force)=>read('listings',profile,force);
 const inventoryReadAt=profile=>{
  const entry=reads.get('inventory:'+profile);
  return entry?.value?.complete===true?(entry.value.readAt??entry.at):null;
 };
 function visibleRead(kind,p,force){
  // A read-capability status is enough to show the account. Only explicit refreshes
  // can open its Steam read path. An already warm legacy runtime keeps its initial view.
  if(force||p.marketReadAvailable===undefined||reads.has(kind+':'+p.profile))return read(kind,p.profile,force);
  return null;
 }
 const readError=error=>error?.message||'Steam 数据读取未完成，请稍后刷新。';
 async function runPool(items,limit,worker){
  const out=new Array(items.length);let next=0;
  const n=Math.max(1,Math.min(limit,items.length));
  await Promise.all(Array.from({length:n},async()=>{while(next<items.length){const idx=next++;out[idx]=await worker(items[idx],idx);}}));
  return out;
 }
 function quoteFor(s,asset,currency){return (s.quotes||[]).find(q=>q.hash===asset.hash&&q.currency===(asset.currency??currency));}
 async function scanView(force=false){const s=await status(force),items=[],errors=[];let completed=0;
  const profiles=safeProfiles(s).filter(canRead);
  await runPool(profiles,8,async p=>{
   try{const value=await visibleRead('inventory',p,force);if(!value){completed++;return;}
    if(value.readState==='not_read'){errors.push(name(p.profile)+'：尚未取得 Steam 库存快照');completed++;return;}
    if(value.complete!==true)errors.push(name(p.profile)+'：Steam 库存清单不完整');
    const writable=listingReady(p),currency=value.currency??p.wallet?.currency,readAt=inventoryReadAt(p.profile);
    for(const a of value.assets||[]){const q=quoteFor(s,a,currency);items.push({profile:p.profile,port:p.profile,steamid:p.steamid,
    client:name(p.profile),itemId:a.assetid,assetid:a.assetid,amount:a.amount??'1',name:a.name||a.hash,hash:a.hash,location:'Steam 库存',quality:'—',level:'—',
    fen:q?.fen??null,buyFen:q?.buyFen??null,buyCount:q?.buyCount??null,quotedAt:q?.quotedAt??null,currency,readAt,effectiveThresholdFen:p.effectiveThresholdFen??s.baseline?.effectiveThresholdFen??null,
    draftAvailable:value.complete===true&&!!a.draft,draft:a.draft,available:writable&&value.complete===true&&!!a.hash&&a.marketable===true,status:(!a.hash?'等待精确商品映射':q?'已读取行情':'等待行情')+(!writable?' · 只读':'')});}}
   catch(error){errors.push(name(p.profile)+'：'+readError(error));}
   completed++;
  });
  return {id:'tbh-current-inventory',items,running:false,total:profiles.length,completed,scanned:items.length,
   pricing:safeProfiles(s)[0]?.policy?.pricing??defaults,errors};
 }
 function record(task,index,s){const p=profileFor(s,task.profile??task.steamid),opId=task.opId||task.id||null,itemUid=task.itemUid??task.uid??null,slot=task.slot??null,
  mappingStatus=task.mappingStatus??task.assetMapping??null,state=task.status??mappingStatus??task.phase??task.state??'unknown',
  hash=task.hash??task.marketHashName??null,label=task.name||hash||(itemUid?`上传物品 ${itemUid}`:'市场任务'),
  meta=[itemUid!=null?`UID ${itemUid}`:'',slot!=null?`船槽 ${slot}`:'',mappingStatus?`映射 ${mappingStatus}`:''].filter(Boolean).join(' · '),
  baseMsg=task.code?'待核对 · '+String(task.code):task.message||task.lastError||'';
  return {id:opId||'task-'+index,opId,at:task.at??task.recordedAtMs??task.preparedAtMs??task.updatedAt??task.createdAt,
  client:name(task.profile),account:name(task.profile),port:task.profile,steamid:task.steamid??p?.steamid,name:label,hash,
  itemUid,slot,mappingStatus,steamItemId:task.steamItemId??null,assetid:task.assetid??task.assetMappingDetail?.assetId??null,
  type:['confirmation','steam-market-confirm'].includes(task.kind)?'confirmation':task.kind?.includes('upload')?'sale':'steam_sale',state,
  quantity:task.amount??1,buyerFen:task.buyerFen??null,sellerFen:task.sellerFen??null,feeFen:task.feeFen??null,currency:task.currency??p?.wallet?.currency,
  message:[meta,baseMsg].filter(Boolean).join(' | '),details:{steps:[],canResume:false,canReprice:false},batchId:task.batchId,profile:task.profile};}
 async function legacy(route,body){const [base,query='']=route.split('?');if(!/^(?:market-|steam-market)/.test(base)||base==='market-price-history')return ui.cyberApi(route,body);
  if(base==='steam-market')return scanView(body!==undefined);
  const s=await status(base==='market-reprice-refresh'||base==='market-inventory-audit'&&body!==undefined);
  if(base==='market-auto-status')return {livePool:s.livePool===true,anchor:s.anchor??null,clients:clients(s),pricing:safeProfiles(s)[0]?.policy?.pricing??defaults,pricingEditable:s.livePricingEditable===true,capabilities:s.capabilities,scan:{enabled:true,intervalMinutes:15},status:s.livePool===true?'实网号池就绪，按面包王锚点与实时订单簿定价。':'当前读取本地快照，售价可核对或保存为模拟草稿。'};
  if(base==='market-rules'||base==='market-rules-bulk'){
   const selected=body.rules??(body.ports??[]).map(key=>({port:key,...body.values,...(body.enabled===undefined?{}:{enabled:body.enabled})}));
   for(const rule of selected){const payload={profiles:[String(rule.port??rule.profile)]};if(rule.enabled!==undefined)payload.enabled=!!rule.enabled;if(rule.threshold!==undefined)payload.threshold=rule.threshold;
    if(rule.pricing)payload.pricing=rule.pricing;const {profiles,...values}=payload;await batch('market/policy',profiles,values);}await status(true);return legacy('market-auto-status');
  }
  if(base==='market-sales-summary')return {accounts:safeProfiles(s).filter(p=>['ready','connected'].includes(p.sessionState)),queues:(s.tasks||[]).filter(t=>['prepared','dispatch-possible','needs-reconciliation'].includes(t.status)),summary:s.salesSummary??null};
  if(base==='market-listing-queue')return {items:(s.tasks||[]).filter(t=>!['applied','rejected','sale_rejected','complete','listed','sold','reversed','cancelled_verified'].includes(t.status)).map((t,i)=>({order:i+1,kind:'relist',profile:t.profile,port:t.profile,client:name(t.profile),
   steamid:t.steamid,name:t.name||t.hash||'原市场任务',fen:t.buyerFen??null,enabled:true,connected:!!profileFor(s,t.profile),retryState:['needs-reconciliation','dispatch-possible','unknown'].includes(t.status)?'parked':null,message:t.message||t.code||t.status})),
   reprices:[],intervalMinutes:2,nextAt:s.nextListingAt??0,confirmDelaySeconds:0,scheduled:[],pricing:safeProfiles(s)[0]?.policy?.pricing??defaults};
  if(base==='market-records'){const params=new URLSearchParams(query),seen=new Set(),rawRows=[];
   for(const row of [...(s.tasks||[]),...(s.uploads||[])]){const key=row?.opId||row?.id;if(key&&seen.has(key))continue;if(key)seen.add(key);rawRows.push(row);}
   const all=rawRows.map((t,i)=>record(t,i,s)),id=params.get('id');
   if(id)return all.find(r=>r.id===id)??unavailable();const items=all.filter(r=>{const at=typeof r.at==='number'?r.at:Date.parse(r.at);
    return (!params.get('account')||r.steamid===params.get('account'))&&(!params.get('type')||params.get('type')===r.type)&&
     (!params.get('state')||params.get('state')===r.state)&&(!params.get('from')||at>=Number(params.get('from')))&&
     (!params.get('to')||at<=Number(params.get('to')))&&(!params.get('search')||[r.name,r.message].join(' ').toLowerCase().includes(params.get('search').toLowerCase()));});
   const start=Math.max(0,Number(params.get('cursor'))||0),limit=Math.max(1,Math.min(500,Number(params.get('limit'))||25));
   return {items:items.slice(start,start+limit),accounts:safeProfiles(s).map(p=>({...p,label:name(p.profile)})),total:items.length,itemTotal:items.length,
    next:start+limit<items.length?String(start+limit):null,until:Number(params.get('until'))||Date.now()};}
  if(base==='market-reprice'||base==='market-reprice-refresh'){
   const rows=[],profiles=safeProfiles(s);
   const accounts=profiles.map(p=>({...p,label:name(p.profile),connected:canRead(p),complete:false}));
   await runPool(accounts,8,async account=>{
    if(!account.connected)return;
    try{const read=await visibleRead('listings',account,base==='market-reprice-refresh'&&(!body?.steamids?.length||body.steamids.includes(account.steamid)));if(!read)return;
     account.complete=read.complete===true;if(!account.complete)account.error='Steam 卖单清单不完整';
     for(const row of read.listings||[]){
      const total=Number.isSafeInteger(row.sellerFen)&&row.sellerFen>=0&&Number.isSafeInteger(row.feeFen)&&row.feeFen>=0?row.sellerFen+row.feeFen:null;
      const buyerFen=row.buyerFen??(Number.isSafeInteger(total)?total:null);
      rows.push({...row,buyerFen,steamid:account.steamid,profile:account.profile,name:row.name||row.hash,state:row.status||row.state,eligible:false,excluded:true});
     }
    }catch(error){account.error=readError(error);}
   });
   return {listings:rows,accounts,
    globalRule:{...defaults,...safeProfiles(s)[0]?.policy?.pricing,enabled:false,allAccounts:true,steamids:[]},capabilities:s.capabilities};}
  if(base==='market-reprice-global'){await request('market/policy',{profiles:safeProfiles(s).map(p=>p.profile),pricing:body});await status(true);return legacy('market-reprice');}
  if(base==='market-inventory-audit'){
   const readable=safeProfiles(s).filter(canRead);
   const accounts=readable.map(p=>({steamid:p.steamid,label:name(p.profile),items:[],_profile:p}));
   await runPool(accounts,8,async account=>{
    const p=account._profile;delete account._profile;
    try{const value=await visibleRead('inventory',p,body!==undefined&&(!body.steamids?.length||body.steamids.includes(p.steamid)));if(!value||value.readState==='not_read')return;
     if(value.complete!==true)account.error='库存数据未完整，保留原任务';
     account.items=(value.assets||[]).map(a=>({...a,name:a.name||a.hash,kind:'ambiguous',reason:'Steam 精确资产；按实际任务核对，不按名称猜测游戏来源'}));
    }catch(error){account.error=readError(error);}
    account.readAt=inventoryReadAt(p.profile);
   });
   return {accounts};}
  if(base==='market-batch-cancel')return {cancelled:true}; // Local preview only; no dispatched operation is changed.
  return unavailable();
 }
 window.api=legacy;
 window.TBHMarket={status,request,batch,clients,inventory,listings,scanView,record,defaults,listingReady,inventoryReadAt,refresh:()=>status(true)};
 // The original market workspace reserves this panel; confirmations are now
 // scoped to the exact original batch instead of all account confirmations.
 window.addEventListener('DOMContentLoaded',()=>{
  const panel=$('marketConfirmPanel');if(!panel)return;
  const mc=window.marketCurrency;
  panel.innerHTML='<div class="market-inline-bar"><span id="tbhConfirmStatus" class="hint" role="status"></span><button id="refreshTbhConfirm" type="button" class="outline" style="margin-left:auto;">'+icon('refresh')+'刷新</button></div><div class="steam-table"><table><thead><tr><th>账号</th><th>原任务</th><th>状态</th><th>操作</th></tr></thead><tbody id="tbhConfirmRows"></tbody></table><div id="tbhConfirmEmpty" class="empty" hidden></div></div>';
  let generation=0,timer=null,busy=false;
  const canConfirm=(s,task)=>{const profiles=safeProfiles(s).filter(p=>p.profile===task.profile);return profiles.length===1&&profiles[0].capabilities?.confirmation===true;};
  const active=()=>$('steamMarketDialog').open&&$('steamMarketDialog').dataset.marketTab==='confirm';
  async function render(){if(!active()||busy)return;const epoch=generation;const statusEl=$('tbhConfirmStatus'),emptyEl=$('tbhConfirmEmpty');try{const s=await status(true);if(epoch!==generation||!active())return;
   const tasks=(s.tasks||[]).filter(t=>t.batchId&&t.profile&&['confirmation','needs-confirmation','accepted','listed','applied'].includes(t.status)&&!(t.kind==='steam-market-listing'&&['listed','sold','reversed','cancelled_verified'].includes(t.status))&&!t.kind?.includes('confirm'));
   statusEl.classList.remove('error');
   $('tbhConfirmRows').innerHTML=tasks.map((t,index)=>{
    const allowed=canConfirm(s,t);
    const idHtml=mc?mc.identityHtml({name:name(t.profile),steamid:t.steamid,profile:t.profile}):esc(name(t.profile));
    const batchSub=t.batchId?'<small title="批次 '+esc(t.batchId)+'">批次 '+esc(mc?mc.shortId(t.batchId,8):t.batchId.slice(-8))+'</small>':'';
    const pillHtml=mc?mc.statusPill(t.status):'<span class="pill attention">'+esc(t.status)+'</span>';
    return '<tr><td>'+idHtml+'</td><td><strong>'+esc(t.hash||t.name||'原卖单批次')+'</strong>'+batchSub+'</td><td>'+pillHtml+'</td><td><div class="row-buttons"><button type="button" data-tbh-confirm="'+index+'" '+(!allowed?'disabled title="当前账号确认能力不可执行，原待核任务保留"':'')+'>确认本批次</button></div></td></tr>';
   }).join('');
   if(tasks.length===0){
    emptyEl.hidden=false;
    emptyEl.textContent='当前没有待确认的市场批次。';
    statusEl.textContent='当前无待确认批次 · 确认操作仅作用于原卖单精确批次。';
   }else{
    emptyEl.hidden=true;
    const executable=tasks.filter(task=>canConfirm(s,task)).length;
    if(executable===tasks.length)statusEl.textContent='共 '+tasks.length+' 个待确认批次，确认操作仅作用于原卖单精确批次。';
    else if(executable>0)statusEl.textContent='共 '+tasks.length+' 个待确认批次（'+executable+' 个可执行 · '+(tasks.length-executable)+' 个当前不可执行，原待核任务保留）。';
    else statusEl.textContent='存在 '+tasks.length+' 个待确认批次，但当前确认能力不可执行，原待核任务已安全保留。';
   }
   $('tbhConfirmRows').onclick=safely(async event=>{const button=event.target.closest('[data-tbh-confirm]');if(!button||busy)return;const task=tasks[Number(button.dataset.tbhConfirm)];if(!task||!canConfirm(s,task))return;
    busy=true;button.disabled=true;try{await request('market/confirm',{profile:task.profile,batchId:task.batchId});statusEl.textContent='确认任务已排队，请核对原任务结果。';}finally{busy=false;}});
  }catch(error){if(epoch===generation&&active()){statusEl.textContent='读取失败：'+error.message;statusEl.classList.add('error');if(!$('tbhConfirmRows').children.length){emptyEl.hidden=false;emptyEl.textContent='读取待确认批次失败，请稍后刷新重试；原待核任务保留。';}}}}
  function poll(){generation++;clearInterval(timer);if(active()){render();timer=setInterval(render,5000);}}
  $('refreshTbhConfirm').onclick=render;window.addEventListener('market-tab-change',poll);$('steamMarketDialog').addEventListener('close',poll);
 });
})();
