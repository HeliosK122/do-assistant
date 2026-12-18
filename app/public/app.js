const $=id=>document.getElementById(id), token=document.querySelector('meta[name=control-token]').content;
const iconPaths={
 monitor:'<rect x="3" y="4" width="18" height="13" rx="1.5"/><path d="M8 21h8m-4-4v4"/>',
 game:'<path d="M7 6h10c2 0 3 2 3.5 4l1.3 7c.4 2.5-2 3.7-3.6 1.8L15 15H9l-3.2 3.8C4.2 20.7 1.8 19.5 2.2 17l1.3-7C4 8 5 6 7 6Z"/><path d="M6 10v4m-2-2h4m7-1h.01m3 2h.01"/>',
 settings:'<path d="m10 3-.7 2.2-2 .9L5 5.5 3.5 8l1.5 1.7v2.6L3.5 14 5 16.5l2.3-.6 2 .9L10 19h3l.7-2.2 2-.9 2.3.6 1.5-2.5-1.5-1.7V9.7L19.5 8 18 5.5l-2.3.6-2-.9L13 3Z"/><circle cx="11.5" cy="11" r="3"/>',
 warning:'<path d="m10.3 3.7-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.7-3.3l-8-14a2 2 0 0 0-3.4 0Z"/><path d="M12 9v5m0 3h.01"/>',
 user:'<circle cx="12" cy="7" r="4"/><path d="M4 21v-2a8 8 0 0 1 16 0v2Z"/>',
 radar:'<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="5"/><circle cx="12" cy="12" r="1"/><path d="m12 12 6-6"/>',
 plus:'<path d="M12 5v14M5 12h14"/>',
 power:'<path d="M12 3v9M6.4 5.6a9 9 0 1 0 11.2 0"/>',
 pause:'<path d="M7 5v14M17 5v14" stroke-width="4"/>',
 play:'<path d="m7 3 14 9-14 9Z" fill="currentColor" stroke-width="1"/>',
 chart:'<path d="M5 16v5m7-12v12m7-19v19" stroke-width="3"/>',
 refresh:'<path d="M21 3v6h-6M3 21v-6h6M4 9a8 8 0 0 1 13-5l4 5M3 15l4 5a8 8 0 0 0 13-5"/>',
 trash:'<path d="M3 6h18M9 6V3h6v3M5 6l1 15h12l1-15M10 10v7m4-7v7"/>',
 search:'<circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/>',
 info:'<circle cx="12" cy="12" r="9"/><path d="M12 11v6m0-10h.01"/>',
 steam:'<circle cx="16" cy="7" r="5"/><circle cx="16" cy="7" r="2"/><circle cx="6" cy="17" r="4"/><path d="m9 19 8-7M9 14l3-8M2 15l4 2"/>',
 pencil:'<path d="m4 16 11-11 4 4-11 11-5 1Z"/><path d="m13 7 4 4"/>',
 pulse:'<path d="M2 12h5l3-8 4 16 3-8h5"/>',
 help:'<circle cx="12" cy="12" r="9"/><path d="M9.5 9a2.5 2.5 0 1 1 4 2l-1.5 1v2m0 3h.01"/>',
 more:'<circle cx="12" cy="5" r="1"/><circle cx="12" cy="12" r="1"/><circle cx="12" cy="19" r="1"/>',
 chevronLeft:'<path d="m15 5-7 7 7 7"/>',
 chevronRight:'<path d="m9 5 7 7-7 7"/>',
 box:'<rect x="3" y="4" width="18" height="17" rx="3"/><path d="M8 11h8v6H8zm2 0V8h4v3"/>',
 upload:'<path d="M12 16V3m-5 5 5-5 5 5M4 14v6h16v-6"/>',
 link:'<path d="m10 13 4-4M8 16l-1 1a4.2 4.2 0 0 1-6-6l4-4a4.2 4.2 0 0 1 6 0m2 1 1-1a4.2 4.2 0 0 1 6 6l-4 4a4.2 4.2 0 0 1-6 0"/>',
 unlink:'<path d="m3 3 18 18M8 16l-1 1a4.2 4.2 0 0 1-6-6l3-3m10-1 1-1a4.2 4.2 0 0 1 6 6l-3 3M8 3v3M3 8h3m12 3h3m-5 7v3"/>',
 wallet:'<path d="M20 8V5H5a2 2 0 0 1 0-4h13v4M3 3v16a2 2 0 0 0 2 2h15V8Zm12 3h7v6h-7Z"/><path d="M18 14h.01"/>',
 database:'<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 4 16 4 16 0V5M4 12c0 4 16 4 16 0"/>',
 cart:'<path d="M2 3h3l3 13h11l3-10H6M9 21h.01M18 21h.01"/><circle cx="9" cy="21" r="1"/><circle cx="18" cy="21" r="1"/>',
 layers:'<path d="m12 2 10 6-10 6L2 8Zm-9 11 9 5 9-5M3 18l9 5 9-5"/>',
 save:'<path d="M4 3h13l4 4v14H3V3Zm3 0v6h10V3M7 21v-8h10v8"/>',
 receipt:'<path d="M5 2h14v20l-3-2-4 2-4-2-3 2ZM8 7h8M8 11h8M8 15h5"/>',
 stop:'<circle cx="12" cy="12" r="9"/><path d="m6 6 12 12"/>',
 panel:'<rect x="3" y="4" width="18" height="16" rx="3"/><path d="M15 4v16m3-11h.01m0 4h.01"/>',
 calendar:'<rect x="3" y="5" width="18" height="16" rx="3"/><path d="M7 3v4m10-4v4M3 11h18"/>',
 clock:'<circle cx="12" cy="12" r="9"/><path d="M12 6v6l4 2"/>',
 lock:'<rect x="5" y="10" width="14" height="11" rx="3"/><path d="M8 10V7a4 4 0 0 1 8 0v3m-4 5v2"/>',
 download:'<path d="M12 3v13m-5-5 5 5 5-5M4 16v5h16v-5"/>',
 shield:'<path d="m12 2 8 3v7c0 5-8 10-8 10S4 17 4 12V5Z"/><path d="m8 12 3 3 5-6"/>',
 close:'<path d="m6 6 12 12M6 18 18 6"/>',
 eye:'<path d="M2 12s3.5-6 10-6 10 6 10 6-3.5 6-10 6S2 12 2 12Z"/><circle cx="12" cy="12" r="2.5"/>',
 eyeOff:'<path d="m3 3 18 18M10.6 6.2A11.6 11.6 0 0 1 12 6c6.5 0 10 6 10 6a18 18 0 0 1-3.1 3.8M6.2 6.8C3.5 8.5 2 12 2 12s3.5 6 10 6c1 0 1.9-.1 2.7-.4"/><path d="M9.9 9.9a3 3 0 0 0 4.2 4.2"/>'
};
function icon(name){return '<svg class="ui-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">'+(iconPaths[name]||'')+'</svg>';}
let rows=[], selected=new Set(), focused=null, toastTimer, currentPage=1;
for(const element of document.querySelectorAll("[data-icon]"))element.insertAdjacentHTML("afterbegin",icon(element.dataset.icon));
let controllerExiting=false,exitPending=false;
const clientKey=r=>r.clientId??r.port;
function latencyTitle(r){
 if(!r.clientId)return '最近一次状态读取耗时';
 const parts=[r.monitoring?'显示最近完成的游戏快照，不等待当前操作；挂机读取仍按账号串行':'最近一次状态读取总耗时，包含等待游戏操作，不是网络 Ping'];
 const d=r.latencyDetails;if(d)parts.push('等待 '+Math.round(d.waitMs)+' ms，读取 '+Math.round(d.readMs)+' ms');
 const q=r.scheduling?.lastRequest;if(q)parts.push('最近游戏请求 '+Math.round(q.ms)+' ms（'+new Date(q.at).toLocaleTimeString('zh-CN')+'）');
 return parts.join('；');
}
function monitorAge(r){const age=Math.max(0,Math.floor((Date.now()-r.monitoring.updatedAt)/1000));return '快照 '+(age<1?'刚刚':age+' 秒前');}
function stageBadge(r){const stage=r.snapshot?.stage;if(!stage?.name)return '';return '<span class="stage-timing" title="当前关卡">'+esc(stage.name)+'</span>';}
const readClientKey=value=>String(value).startsWith('lite:')?String(value):Number(value);
const compareClients=(a,b)=>typeof clientKey(a)==='number'&&typeof clientKey(b)==='number'?clientKey(a)-clientKey(b):String(clientKey(a)).localeCompare(String(clientKey(b)));
const labels={farm:'协议挂机',market:'Steam 市场',reconciliation:'核对原操作'};
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>{try{return BigInt(n||0).toLocaleString('zh-CN');}catch{return '—';}};
function toast(message,error=false){clearTimeout(toastTimer);$('toast').textContent=message;$('toast').className=error?'error':'';$('toast').hidden=false;toastTimer=setTimeout(()=>$('toast').hidden=true,5000);}
async function api(route,body){if(body?.ports?.some(p=>typeof p==='string'&&p.startsWith('lite:'))){body={...body,clientIds:body.ports};delete body.ports;}const response=await fetch('/api/'+route,{method:body?'POST':'GET',headers:{'X-Control-Token':token,'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined});const data=await response.json();if(!response.ok)throw Error(data.error||'请求失败');return data;}
// Onboarding dialog retired in SteamHub production UI.
const errorText=e=>!e?'':typeof e==='string'?e:(typeof e.message==='string'?e.message:String(e));
const formatCompactSci=text=>{
 if(!text)return '';
 const units=['','K','M','B','T','P','E'],sup=s=>String(s).replace(/\d/g,d=>'⁰¹²³⁴⁵⁶⁷⁸⁹'[Number(d)]);
 return String(text).replace(/\b(\d+(?:\.\d+)?)[eE]\+?(\d+)\b/g,(full,mStr,eStr)=>{
  const m=Number(mStr),exp=Number(eStr);
  if(!Number.isFinite(m)||!Number.isFinite(exp)||exp<3)return full;
  const idx=Math.floor(exp/3);
  if(idx<units.length){
   const scaled=m*(10**(exp-idx*3));
   const num=scaled>=100?scaled.toFixed(0):scaled>=10?scaled.toFixed(1):scaled.toFixed(2);
   return num.replace(/\.0+$/,'').replace(/(\.\d*[1-9])0+$/,'$1')+units[idx];
  }
  return `${Number(m.toFixed(2))}×10${sup(exp)}`;
 });
};
const formatMonitorResult=(raw,opts={})=>{
 if(!raw)return '尚未执行任务';
 let text=String(raw).trim();
 const isBos=/^BoS\b|策略\[|铁砧Lv\./i.test(text);
 text=text.replace(/^BoS\s*实网自动化(?:\+导出)?\s*[·|]\s*/i,'');
 text=formatCompactSci(text);
 if(isBos&&text.includes('·')){
  const stageName=String(opts.stageName||'');
  const stageHasAnvil=/铁砧/.test(stageName);
  let parts=text.split(/\s*·\s*/).filter(Boolean);
  if(opts.compact){
   parts=parts.filter(part=>{
    if(/^策略\[/.test(part))return false;
    if(stageHasAnvil&&/^铁砧\s*Lv\.\d+/i.test(part))return false;
    if(/^blockedUnknown=0$/i.test(part))return false;
    if(/^动作=idle$/i.test(part))return false;
    return true;
   });
  }
  const priority=part=>{
   if(/blockedUnknown=[1-9]/i.test(part))return 0;
   if(/^金币|gold|银币/i.test(part))return 1;
   if(/^待导出|导出|export/i.test(part))return 2;
   if(/^背包/i.test(part))return 3;
   if(/^仓\d|^仓库/i.test(part))return 4;
   if(/^已入队/i.test(part))return 5;
   if(/出口|代理|节点|exit|\|/i.test(part))return 6;
   if(/关卡|第\s*\d+\s*关|stage|波次|阶段/i.test(part))return 7;
   if(/铁砧|anvil/i.test(part))return 8;
   return 10;
  };
  text=parts.map((p,i)=>({p,i,pr:priority(p)})).sort((a,b)=>a.pr-b.pr||a.i-b.i).map(x=>x.p).join(' · ');
 }
 return text||'尚未执行任务';
};
const formatHubVersion=raw=>{
 const text=String(raw||'').trim();
 const semver=text.match(/(\d+\.\d+\.\d+)/);
 return semver?'v'+semver[1]:'v0.1.0';
};
const formatHubVersionTitle=raw=>{
 const text=String(raw||'').trim();
 const semver=text.match(/(\d+\.\d+\.\d+)/);
 const full=semver?'DO 助手 '+semver[1]:'DO 助手';
 return text&&text!==full&&text!=='1'?full+' ('+text+')':full;
};
const isProtocolActive=r=>r.tbh?.job?.state==='running';
const isDay1GuardWaiting=r=>!isProtocolActive(r)&&!!r.tbh?.day1Guard?.untilMs;
const isReconnecting=r=>r.tbh?!!r.reconnect?.blockedIdentity:(r.connection?.ready===false||!!r.reconnect?.blockedIdentity);
const isOnline=r=>r.tbh?!!((isProtocolActive(r)||r.snapshot?.loggedIn)&&!r.stale&&!r.error):!!(r.snapshot?.loggedIn&&r.connection?.ready!==false&&!r.stale&&!r.error);
const isRunning=r=>r.tbh?!!(r.enabled&&isProtocolActive(r)&&!r.error):r.enabled&&isOnline(r);
const pendingReviews=r=>(r.reviews||[]).filter(e=>e.operation!=='market'&&!e.resolvedAt&&e.blocking!==false);
const authorizationRejected=row=>row.tbh?.job?.state==='authorization-rejected';
const needsAttention=r=>!!(authorizationRejected(r)||r.error||r.stale||isReconnecting(r)||pendingReviews(r).length);
function visible(){const q=$('search').value.trim().toLowerCase(),f=$('filter').value;return rows.filter(r=>(r.name+' '+clientKey(r)+' '+(r.steamid||'')).toLowerCase().includes(q)&&(f==='all'||f==='online'&&isOnline(r)||f==='running'&&isRunning(r)||f==='error'&&needsAttention(r)||f==='offline'&&!isRunning(r)));}
function renderPagination(list){
 const size=Number($('pageSize').value),pages=Math.max(1,Math.ceil(list.length/size));currentPage=Math.min(Math.max(1,currentPage),pages);
 $('pageSummary').textContent=(list.length===rows.length?'共 '+rows.length:'筛选 '+list.length+' / '+rows.length)+' 个客户端';
 $('previousPage').disabled=currentPage===1;$('nextPage').disabled=currentPage===pages;
 const numbers=[...new Set([1,currentPage-1,currentPage,currentPage+1,pages])].filter(p=>p>=1&&p<=pages).sort((a,b)=>a-b);
 $('pageNumbers').innerHTML=numbers.map((p,i)=>(i&&p-numbers[i-1]>1?'<span class="page-ellipsis">…</span>':'')+'<button data-page="'+p+'" aria-label="第 '+p+' 页" '+(p===currentPage?'aria-current="page"':'')+'>'+p+'</button>').join('');
 return list.slice((currentPage-1)*size,currentPage*size);
}
function stopControl(row){
 const state=row.tbh?.job?.state;
 if(!['queued','starting','running','stopping'].includes(state))return '';
 return '<button data-stop-run="'+clientKey(row)+'"'+(state==='stopping'?' disabled':'')+'>'+icon('stop')+'停止运行</button>';
}
const monitorRowCache=new WeakMap();
function monitorRow(r){
 const flags=String(focused===clientKey(r))+':'+String(selected.has(clientKey(r))),previous=monitorRowCache.get(r);
 if(previous?.flags===flags)return previous.item;
 const s=r.snapshot,reconnecting=isReconnecting(r),rejected=authorizationRejected(r),day1Waiting=isDay1GuardWaiting(r),errMsg=errorText(r.error),online=isOnline(r),running=isRunning(r),attention=r.error||r.stale||reconnecting||day1Waiting;
 const stateLabel=r.reconnect?.observation?r.state:r.error?'连接/操作异常':r.stale&&!reconnecting?'数据待更新':r.state;
 const statePillCls=r.error||rejected?'error':attention?'attention':online?'quiet':'';
 const rawSubState=reconnecting?(r.reconnect?.status||'等待连接恢复')+(r.reconnect?.attempts?' · 第 '+r.reconnect.attempts+' 次':''):day1Waiting?'满 24h 自动续跑':(isProtocolActive(r)||s?.loggedIn)?(s?.level!=null?'角色等级 '+s.level:'协议运行中'):(r.tbh?'未运行':'等待游戏就绪');
 const showSubState=!!rawSubState&&rawSubState.trim()!==String(stateLabel||'').trim();
 const taskState=rejected?'任务已停止':day1Waiting?'首日保护下线':r.task?labels[r.task]:r.enabled?(reconnecting?'等待连接恢复':!online?'等待游戏就绪':'挂机中'):'已暂停';
 const taskPillCls=rejected?'error':(day1Waiting||reconnecting||!r.enabled||!online)?'attention':running?'quiet':'';
 const rawResult=errMsg||r.lastResult||'';
 const displayResult=formatMonitorResult(rawResult,{compact:true,stageName:s?.stage?.name});
 const pendingCount=pendingReviews(r).length;
 const html=`<tr data-port="${clientKey(r)}" class="${focused===clientKey(r)?'current':''} ${reconnecting?'reconnecting-row':''}"><td><input aria-label="选择客户端 ${clientKey(r)}" type="checkbox" data-check="${clientKey(r)}" ${selected.has(clientKey(r))?'checked':''}></td><td class="client-identity"><div class="client-name"><strong title="${esc(r.name)}">${esc(r.name)}</strong><button class="rename-button" data-rename="${clientKey(r)}" aria-label="修改客户端 ${clientKey(r)} 的备注" title="修改备注">${icon('pencil')}</button></div><small title="${s?.pid?'PID '+s.pid:''}">${r.steamid?esc(r.steamid):':'+clientKey(r)}</small></td><td><span class="pill ${statePillCls}" title="${esc(errMsg||stateLabel)}">${esc(stateLabel)}</span>${showSubState?`<small title="${esc(r.reconnect?.status||'')}">${esc(rawSubState)}</small>`:''}</td><td class="client-task-cell"><div class="monitor-task-line"><span class="monitor-task-state pill ${taskPillCls}" title="${esc(taskState)}">${esc(taskState)}</span>${stageBadge(r)}${pendingCount?'<span class="pill attention">待核对</span>':''}</div><small class="monitor-task-result" title="${esc(rawResult||displayResult)}">${esc(displayResult)}</small></td><td>${r.updatedAt?new Date(r.updatedAt).toLocaleTimeString('zh-CN'):'—'}<small title="${esc(latencyTitle(r))}">${reconnecting?'连接状态实时更新':r.monitoring?monitorAge(r):r.latency!==undefined?(r.clientId?'读取 ':'')+r.latency+' ms':''}${r.stale?' · 已过期':''}</small></td><td><div class="row-actions"><div class="row-buttons"><button data-auto="${r.enabled?'pause':'start'}" data-port="${clientKey(r)}">${icon(r.enabled?'pause':'play')}${r.enabled?'暂停挂机':'启动运行'}</button>${stopControl(r)}<button data-settings="${clientKey(r)}">${icon('receipt')}记录</button></div></div></td></tr>`;
 const item={port:String(clientKey(r)),html};monitorRowCache.set(r,{flags,item});return item;
}
function render(){
 const onlineCount=rows.filter(isOnline).length,runningCount=rows.filter(isRunning).length,attentionCount=rows.filter(needsAttention).length,offlineRows=rows.filter(r=>!isRunning(r)),reconnectingCount=rows.filter(isReconnecting).length;
 if($('total'))$('total').textContent=rows.length;
 if($('online'))$('online').textContent=runningCount;
 if($('running'))$('running').textContent=runningCount;
 if($('errors'))$('errors').textContent=attentionCount;
 $('attentionCard')?.classList.toggle('has-attention',attentionCount>0);
 const onlineHints=[];
 if(onlineCount!==runningCount)onlineHints.push(`在线 ${onlineCount} · 运行 ${runningCount}`);
 if(reconnectingCount>0)onlineHints.push(`${reconnectingCount} 个重连中`);
 if($('onlineHint'))$('onlineHint').textContent=onlineHints.length?onlineHints.join(' · '):'共享 CM 稳定';
 if($('offline'))$('offline').textContent=offlineRows.length;
 $('offlineCard')?.classList.toggle('has-offline',offlineRows.length>0);
 if($('offlineHint')){
  if(offlineRows.length>0){
   const pausedCount=offlineRows.filter(r=>!r.enabled).length,disconnectedCount=offlineRows.length-pausedCount;
   $('offlineHint').textContent=`离线 ${disconnectedCount} · 暂停 ${pausedCount}`;
  }else $('offlineHint').textContent='';
 }
 const list=visible(),page=renderPagination(list),outside=[...selected].filter(p=>!list.some(r=>clientKey(r)===p)).length;
 $('empty').hidden=!!list.length;$('empty').textContent=rows.length?'没有符合筛选条件的客户端':'暂无客户端，请先导入账号并同步';
 $('selectedCount').textContent='已选 '+selected.size+' / '+rows.length+(outside?' · 筛选外 '+outside:'');
 document.querySelector('.clients .batch')?.classList.toggle('has-selection',selected.size>0);
 const noSelection=selected.size===0;
 for(const id of ['start','pause','refresh','remove']){const btn=$(id);if(btn)btn.disabled=noSelection;}
 $('selectAll').checked=!!list.length&&list.every(r=>selected.has(clientKey(r)));$('selectAll').indeterminate=!$('selectAll').checked&&list.some(r=>selected.has(clientKey(r)));
 updateRows(page.map(monitorRow));
 renderReviews();const current=rows.find(r=>clientKey(r)===focused);if(current){$('detailTitle').textContent=current.name;$('detailSub').textContent=`${current.steamid||clientKey(current)} · ${current.state}`;}
}

function focus(port){focused=port;render();}
async function act(route,ports=[...selected],extra={}){if(!ports.length&&route!=='stop-all')throw Error('请先勾选客户端');const result=await api(route,{ports,...extra});await poll();const pending=result.results?.filter(r=>!r.ok)||[];if(pending.length)throw Error('已完成 '+(ports.length-pending.length)+' 个；'+pending.length+' 个等待或未启动：'+pending.map(r=>(rows.find(x=>clientKey(x)===(r.port||r.clientId))?.name||r.port||r.clientId)+'（'+r.message+'）').join('、'));return result;}
const safely=fn=>async e=>{try{await fn(e);}catch(error){toast(error.message,true);}};
 $('rows').onclick=async e=>{const check=e.target.closest('[data-check]');if(check){const p=readClientKey(check.dataset.check);check.checked?selected.add(p):selected.delete(p);render();return;}const tr=e.target.closest('tr[data-port]');if(tr)focus(readClientKey(tr.dataset.port));};
$('selectAll').onchange=()=>{for(const r of visible())$('selectAll').checked?selected.add(clientKey(r)):selected.delete(clientKey(r));render();};
$('search').oninput=$('filter').onchange=()=>{currentPage=1;render();};
$('pageSize').onchange=()=>{currentPage=1;render();};
$('previousPage').onclick=()=>{currentPage--;render();};$('nextPage').onclick=()=>{currentPage++;render();};$('pageNumbers').onclick=e=>{const button=e.target.closest('[data-page]');if(button){currentPage=Number(button.dataset.page);render();}};
for(const action of ['start','pause','refresh'])$(action).onclick=safely(async()=>{await act(action);toast(action==='start'?'选中客户端已启动运行':action==='pause'?'已暂停':'已安排刷新');});
const exitDialog=$('controllerExitDialog'),exitButton=$('confirmControllerExit'),exitCancel=$('cancelControllerExit');
$('stopAll').onclick=()=>{if(exitPending||controllerExiting)return;$('controllerExitStatus').hidden=true;exitDialog.showModal();exitCancel.focus();};
exitCancel.onclick=()=>{if(!exitPending&&!controllerExiting)exitDialog.close();};
exitDialog.oncancel=e=>{if(exitPending||controllerExiting)e.preventDefault();};
exitButton.onclick=async()=>{
 if(exitPending||controllerExiting)return;
 exitPending=true;exitButton.disabled=exitCancel.disabled=$('stopAll').disabled=true;
 const status=$('controllerExitStatus');status.hidden=false;status.className='hint';status.textContent='正在发送退出指令…';
 try{
  const response=await fetch('/api/shutdown',{method:'POST',headers:{'X-Control-Token':token,'Content-Type':'application/json'},body:'{}',signal:AbortSignal.timeout(10000)});
  const result=await response.json();if(!response.ok||result.ok!==true)throw Error(result.error||'退出请求未被接受，请检查中控状态。');
  controllerExiting=true;stateRevision++;
  $('controllerExitTitle').textContent='中控正在退出';
  $('controllerExitDescription').textContent='退出指令已接收，正在安全停止挂机任务。';
  $('controllerExitHint').textContent='再次使用时，请在主机重新运行启动程序。原账号和规则会保留。';
  $('controllerExitActions').hidden=true;status.textContent='正在等待中控关闭连接…';
  $('stopAll').innerHTML=icon('power')+'正在退出';
  $('connection').textContent='中控正在退出';document.querySelector('.connection-card').classList.add('offline');
  await observeControllerExit();
 }catch(error){
  status.className='hint error';status.textContent=error instanceof TypeError||['TimeoutError','AbortError'].includes(error.name)?'未收到退出确认，请先检查主机运行状态；不要重复提交。':error.message;
 }finally{exitPending=false;if(!controllerExiting)exitButton.disabled=exitCancel.disabled=$('stopAll').disabled=false;}
};
async function observeControllerExit(){
 for(let attempt=0;attempt<12;attempt++){
  await new Promise(resolve=>setTimeout(resolve,500));
  try{const response=await fetch('/',{cache:'no-store',signal:AbortSignal.timeout(1000)});if(response.ok)continue;}catch{}
  $('controllerExitTitle').textContent='中控连接已关闭';
  $('controllerExitStatus').textContent='可以关闭此页面。';
  $('stopAll').innerHTML=icon('power')+'已断开';$('connection').textContent='中控连接已关闭';return;
 }
 $('controllerExitStatus').textContent='退出指令已接收，中控仍可连接。请在主机确认退出状态。';
}
$('remove').onclick=safely(async()=>{if(!selected.size)throw Error('请先勾选客户端');if(await ask('移除监控记录','将移除选中的 '+selected.size+' 个监控记录。请先停止对应任务；移除后可用“同步账号”恢复显示。',[['remove','确认移除'],['cancel','取消']])!=='remove')return;await act('remove');selected=new Set();if(!rows.some(r=>clientKey(r)===focused)){focused=null;}render();});
$('discover').onclick=safely(async()=>{const r=await api('discover',{});await poll();toast(`已同步 ${r.found.length} 个客户端`);});
window.marketConfirm={open(){const dialog=$('steamMarketDialog');if(!dialog)return;window.TBHPages?.open(dialog,'market');window.marketWorkspace?.switchTab('confirm');$('refreshTbhConfirm')?.click();},refresh(){$('refreshTbhConfirm')?.click();}};
let polling=null,stateRevision=0;async function poll(){if(controllerExiting)return;if(polling)return polling;const revision=stateRevision;polling=(async()=>{try{const data=await api('state');if(revision!==stateRevision)return;rows=data.rows;selected=new Set([...selected].filter(p=>rows.some(r=>clientKey(r)===p)));const now=new Date();if($('connection'))$('connection').textContent='已连接';if($('connectionTime')){$('connectionTime').textContent=now.toLocaleTimeString('zh-CN',{hour12:false,hour:'2-digit',minute:'2-digit',second:'2-digit'});$('connectionTime').title=now.toLocaleString('zh-CN',{hour12:false});}if($('appVersion')){$('appVersion').textContent=formatHubVersion(data.version);$('appVersion').title=formatHubVersionTitle(data.version);}document.querySelector('.connection-card')?.classList.remove('offline');render();}catch(e){if(controllerExiting)return;if($('connection'))$('connection').textContent='连接中断';document.querySelector('.connection-card')?.classList.add('offline');throw e;}})();try{return await polling;}finally{polling=null;}}
document.addEventListener('DOMContentLoaded',()=>{if(window.TBHStateStream)window.TBHStateStream.start();else poll().catch(e=>toast(e.message,true));});

// These existing dialogs form workspace pages. Native modal dialogs remain in
// use for client records, confirmations, imports and account verification.
const workspacePageNames={steamMarketDialog:'market',accountsDialog:'accounts',overviewDialog:'statistics',appearanceDialog:'appearance'};
const workspaceHeaderActions=document.createElement('div');workspaceHeaderActions.className='workspace-header-actions';
document.querySelector('.app-header .header-actions').before(workspaceHeaderActions);
const workspaceHeaderGroups=new Map(),workspaceHeadings=new Map(),workspaceHeaderSlots=new Map(),workspaceHeaderWide=matchMedia('(min-width:1181px)');
function syncWorkspaceHeaderLayout(){
 for(const [name,slots]of workspaceHeaderSlots){const group=workspaceHeaderGroups.get(name);for(const {node,marker}of slots){if(workspaceHeaderWide.matches)group.append(node);else marker.after(node);}workspaceHeadings.get(name).classList.toggle('workspace-heading-ported',workspaceHeaderWide.matches);}
}
function registerWorkspaceHeading(root,name){
 if(workspaceHeaderGroups.has(name))return;
 const heading=root.querySelector(':scope > .section-title');if(!heading)return;
 for(const button of heading.querySelectorAll('[data-close-dialog],#closeSteamMarket,#closeAccounts,#closeStageIncome'))button.hidden=true;
 const controls={exportDiagnostics:'receipt',inventoryAuditStart:'refresh',refreshMarketRecords:'refresh',exportMarketRecords:'download',refreshListings:'refresh',refreshListingQueue:'refresh'};
 for(const [id,glyph]of Object.entries(controls)){const button=$(id);if(button&&root.contains(button)&&!button.querySelector('svg'))button.insertAdjacentHTML('afterbegin',icon(glyph));}
 for(const button of heading.querySelectorAll(':scope > button'))if(!button.querySelector('svg'))button.insertAdjacentHTML('afterbegin',icon('close'));
 const group=document.createElement('div');group.className='workspace-header-group';group.dataset.page=name;group.hidden=true;
 const actions=heading.querySelector('.account-header-actions,.port-actions'),nodes=[...(actions?[actions]:[]),...heading.querySelectorAll(':scope > button')];
 const slots=nodes.map(node=>{const marker=document.createComment('workspace action position');node.before(marker);return {node,marker};});
 workspaceHeadings.set(name,heading);workspaceHeaderGroups.set(name,group);workspaceHeaderSlots.set(name,slots);workspaceHeaderActions.append(group);syncWorkspaceHeaderLayout();
}
function syncWorkspaceHeading(name){
 for(const [page,group]of workspaceHeaderGroups)group.hidden=page!==name;
}
const registeredWorkspacePages=new WeakSet();
function syncWorkspacePage(){
 const opened=[...document.querySelectorAll('dialog.workspace-page[open]')].at(-1),name=opened?.dataset.workspacePage||'monitor';
 document.body.dataset.workspacePage=name;
 const main=document.querySelector('main');main.inert=name!=='monitor';
 if(name==='monitor')main.removeAttribute('aria-hidden');else main.setAttribute('aria-hidden','true');
 for(const button of document.querySelectorAll('.app-sidebar [data-nav]')){const active=button.dataset.nav===name;button.classList.toggle('active',active);if(active)button.setAttribute('aria-current','page');else button.removeAttribute('aria-current');}
 syncWorkspaceHeading(name);
 window.dispatchEvent(new CustomEvent('workspace-page-change',{detail:{page:name}}));
}
window.WoGPages={
 open(dialog,name=workspacePageNames[dialog?.id]){
  if(!dialog||!name)return;
  registerWorkspaceHeading(dialog,name);
  if(!registeredWorkspacePages.has(dialog)){
   registeredWorkspacePages.add(dialog);dialog.classList.add('workspace-page');dialog.dataset.workspacePage=name;
   dialog.setAttribute('aria-modal','false');dialog.setAttribute('tabindex','-1');dialog.addEventListener('close',syncWorkspacePage);
   dialog.addEventListener('keydown',event=>{if(event.key==='Escape'&&!document.querySelector('dialog:modal')){event.preventDefault();window.WoGPages.close(dialog);document.querySelector('.app-sidebar [data-nav="'+name+'"]')?.focus();}});
  }
  for(const other of document.querySelectorAll('dialog.workspace-page[open]'))if(other!==dialog)other.close();
  if(!dialog.open)dialog.show();syncWorkspacePage();dialog.focus({preventScroll:true});
 },
 close(dialog){if(dialog?.open)dialog.close();syncWorkspacePage();},
 monitor(){for(const dialog of document.querySelectorAll('dialog.workspace-page[open]'))dialog.close();syncWorkspacePage();}
};
syncWorkspacePage();
document.addEventListener('DOMContentLoaded',()=>{
 const clients=document.querySelector('.clients'),details=$('openMonitorInspector');
 if(details){details.innerHTML=icon('panel')+'<span>客户端详情</span>';details.setAttribute('aria-label','展开客户端详情');details.title='展开客户端详情';clients.querySelector('.port-actions').append(details);}
 registerWorkspaceHeading(clients,'monitor');syncWorkspacePage();
 for(const id of ['start','pause','refresh','remove']){const btn=$(id);if(btn)btn.disabled=selected.size===0;}
 const filter=$('filter');
 const statCards=[...document.querySelectorAll('.workspace > .stats .stat-card[data-monitor-filter]')];
 const paintFilter=()=>{for(const card of statCards){const active=card.dataset.monitorFilter===filter.value;card.classList.toggle('is-active',active);card.setAttribute('aria-pressed',String(active));}};
 const applyMetricFilter=card=>{if(!card)return;const nextFilter=card.dataset.monitorFilter;if(filter.value!==nextFilter)filter.value=nextFilter;currentPage=1;filter.dispatchEvent(new Event('change',{bubbles:true}));paintFilter();};
 for(const card of statCards){
  card.addEventListener('click',e=>{if(e.target.closest('#openReviews'))return;applyMetricFilter(card);});
  card.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){if(e.target.closest('#openReviews'))return;e.preventDefault();applyMetricFilter(card);}});
 }
 filter.addEventListener('change',paintFilter);paintFilter();
 const activeSearchInput=page=>{
  if(page==='monitor')return $('search');
  if(page==='accounts')return $('accountSearch');
  if(page==='statistics'){
   const priceVisible=$('priceHistorySection')&&!$('priceHistorySection').hidden;
   return priceVisible?$('priceProductSearch'):$('dailyIncomeSearch');
  }
  if(page==='market'){
   const tab=$('steamMarketDialog')?.dataset?.marketTab||'';
   const byTab={auto:'autoSearch',collection:'giftSearch',listings:'repriceSearch',queue:'queueSearch',records:'recordSearch'};
   const primary=byTab[tab]?$(byTab[tab]):null;
   if(primary&&primary.offsetParent!==null)return primary;
   for(const id of ['autoSearch','giftSearch','repriceSearch','queueSearch','recordSearch']){
    const el=$(id);if(el&&el.offsetParent!==null)return el;
   }
   const anyVisible=document.querySelector('#steamMarketDialog .market-page:not([hidden]) input[type="search"]');
   if(anyVisible&&anyVisible.offsetParent!==null)return anyVisible;
  }
  return null;
 };
 document.addEventListener('keydown',e=>{
  if(e.key==='/'&&!e.ctrlKey&&!e.metaKey&&!e.altKey&&!e.target.closest('input,textarea,select,[contenteditable]')){
   const page=document.body.dataset.workspacePage||'monitor';
   const searchEl=activeSearchInput(page);
   if(searchEl&&searchEl.offsetParent!==null){e.preventDefault();searchEl.focus();searchEl.select?.();}
  }else if(e.key==='Escape'&&!document.querySelector('dialog:modal')){
   window.SteamHubPlugins?.closePopover?.();
   if(document.body.dataset.workspacePage==='monitor'&&!$('monitorInspector')?.hidden)$('closeMonitorInspector')?.click();
   else if(document.body.dataset.workspacePage==='accounts'&&!$('accountInspector')?.hidden)$('closeAccountInspector')?.click();
  }
 });
});
workspaceHeaderWide.addEventListener('change',syncWorkspaceHeaderLayout);
workspaceHeaderActions.addEventListener('keydown',event=>{if(event.key!=='Escape'||document.querySelector('dialog:modal'))return;const dialog=document.querySelector('dialog.workspace-page[open]');if(dialog){event.preventDefault();window.WoGPages.close(dialog);document.querySelector('.app-sidebar [data-nav="'+dialog.dataset.workspacePage+'"]')?.focus();}});
window.addEventListener('market-tab-change',()=>{if(document.body.dataset.workspacePage==='market')syncWorkspaceHeading('market');});
window.addEventListener('statistics-tab-change',()=>{if(document.body.dataset.workspacePage==='statistics')syncWorkspaceHeading('statistics');});
for(const button of document.querySelectorAll('[data-nav]'))button.onclick=()=>{const target=button.dataset.nav;if(target==='monitor'){window.WoGPages.monitor();return;}const id={statistics:'overviewDialog',appearance:'appearanceDialog'}[target];if(!id)return;window.WoGPages.open($(id),target);};
for(const button of document.querySelectorAll('[data-close-dialog]'))button.onclick=()=>window.WoGPages.close($(button.dataset.closeDialog));
