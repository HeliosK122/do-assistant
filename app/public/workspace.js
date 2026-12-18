/* SteamHub monitor list, inspector, log and review components. */
const drawer=$('settingsDrawer');
const recordPanels={overview:$('recordOverview'),logs:$('recordLogs'),reviews:$('recordReviews')};
function showRecordPanel(id){for(const [key,panel]of Object.entries(recordPanels))panel.hidden=key!==id;for(const button of drawer.querySelectorAll('[data-record-panel]'))button.setAttribute('aria-pressed',String(button.dataset.recordPanel===id));renderClientRecord();}
for(const button of drawer.querySelectorAll('[data-record-panel]'))button.onclick=()=>showRecordPanel(button.dataset.recordPanel);
$('closeSettings').onclick=()=>drawer.close();
const originalFocus=focus;
focus=async function(key){if(!rows.some(row=>clientKey(row)===key))return;originalFocus(key);showRecordPanel('overview');if(!drawer.open)drawer.showModal();renderClientRecord();await window.TBHStateStream?.loadDetails(key);};
function updateRows(items){
 const body=$('rows'),seen=new Set(),existing=new Map([...body.children].map(row=>[row.dataset.port,row]));let index=0;
 for(const item of items){const port=item.port;seen.add(port);let old=existing.get(port);
  if(!old||old.tbhMarkup!==item.html){const temp=document.createElement('tbody');temp.innerHTML=item.html;const next=temp.firstElementChild;
   if(!old){old=next;body.insertBefore(old,body.children[index]||null);}
   else{old.className=next.className;for(let i=0;i<next.children.length;i++){const cell=old.children[i];if(cell.contains(document.activeElement)||cell.querySelector('details[open]'))continue;if(cell.innerHTML!==next.children[i].innerHTML)cell.innerHTML=next.children[i].innerHTML;}}
   // A focused cell may intentionally retain an edit. Recheck it on the next
   // event after focus leaves; unrelated rows keep their original DOM objects.
   old.tbhMarkup=old.contains(document.activeElement)||old.querySelector('details[open]')?null:item.html;
  }
  if(body.children[index]!==old)body.insertBefore(old,body.children[index]||null);index++;
 }
 for(const old of [...body.children])if(!seen.has(old.dataset.port))old.remove();
}
function ask(title,content,choices){return new Promise(resolve=>{const d=document.createElement('dialog');d.className='confirm-dialog';const h=document.createElement('h2');h.textContent=title;const p=document.createElement('div');p.className='change-preview';p.textContent=content;const actRow=document.createElement('div');actRow.className='save-actions';for(const [value,label] of choices){const b=document.createElement('button');b.type='button';b.textContent=label;if(['remove','confirm','unload'].includes(value))b.className='danger';else if(['ok','apply'].includes(value))b.className='primary';b.onclick=()=>{d.close();d.remove();resolve(value);};actRow.append(b);}d.append(h,p,actRow);d.oncancel=e=>{e.preventDefault();d.close();d.remove();resolve('cancel');};document.body.append(d);d.showModal();});}
const oldRowClick=$('rows').onclick;
$('rows').onclick=safely(async event=>{
 const auto=event.target.closest('[data-auto]');
 if(auto){auto.blur();await act(auto.dataset.auto,[readClientKey(auto.dataset.port)]);return;}
 const stop=event.target.closest('[data-stop-run]');
 if(stop){
  stop.blur();stop.disabled=true;
  try{await act('client-control',[readClientKey(stop.dataset.stopRun)],{action:'close'});}
  catch(error){stop.disabled=false;throw error;}
  return;
 }
 const rename=event.target.closest('[data-rename]');
 if(rename){openRename(readClientKey(rename.dataset.rename));return;}
 await oldRowClick(event);
});
const sort=document.createElement('select');sort.id='sort';sort.setAttribute('aria-label','排序');sort.innerHTML='<option value="port">按账号排序</option><option value="name">按名称排序</option>';document.querySelector('.toolbar').append(sort);const oldVisible=visible;visible=()=>oldVisible().sort((a,b)=>sort.value==='name'?a.name.localeCompare(b.name,'zh-CN'):compareClients(a,b));sort.onchange=()=>{currentPage=1;render();};
const logTools=document.createElement('div');logTools.className='toolbar';logTools.innerHTML='<select id="logFilter" aria-label="日志类型"><option value="all">全部日志</option><option value="error">异常</option><option value="farm">运行</option></select><button type="button" id="pauseLogs">暂停滚动</button><button type="button" id="copyLogs">复制日志</button>';$('logs').before(logTools);let logsPaused=false;
$('pauseLogs').onclick=()=>{logsPaused=!logsPaused;$('pauseLogs').textContent=logsPaused?'恢复更新':'暂停滚动';render();};$('logFilter').onchange=render;$('copyLogs').onclick=safely(async()=>{await navigator.clipboard.writeText($('logs').innerText);toast('已复制当前日志');});
function renderClientRecord(){
 if(!drawer.open)return;const current=rows.find(row=>clientKey(row)===focused);
 $('detailTitle').textContent='客户端记录';$('detailSub').textContent=current?[current.name,current.steamid,current.state].filter(Boolean).join(' · '):'该客户端已移除';
 $('recordOverview').innerHTML=current?inspectorMarkup(current).replace('id="monitorInspectorLogs"',''):'<p class="empty">选择客户端后查看运行记录。</p>';
 const reviews=current?.reviews||[];$('recordReviewSummary').innerHTML=reviews.map(review=>'<article class="review-item"><strong>'+esc((review.resolved||review.resolvedAt)?'已核对':review.blocking===false?'历史审计（不阻塞运行）':'待核对')+'</strong><p>'+esc(review.message)+'</p></article>').join('')||'<p class="empty">暂无核对记录。</p>';
 $('openRecordReviews').disabled=!current;
 if(logsPaused||recordPanels.logs.hidden)return;const filter=$('logFilter').value,logs=current?.logs;
 $('logs').innerHTML=Array.isArray(logs)?logs.filter(log=>filter==='all'||log.kind===filter||log.task===filter).slice(-50).reverse().map(log=>'<div class="log '+(log.kind==='error'?'error':'')+'"><time>'+new Date(log.at).toLocaleTimeString('zh-CN')+'</time>'+esc(log.message)+'</div>').join('')||'暂无对应记录':'暂无客户端日志。';
}
$('openRecordReviews').onclick=()=>{$('reviewsDialog').showModal();renderReviews();};
const baseRender=render;render=function(){baseRender();renderClientRecord();};
function reviewTime(value){const date=new Date(value);return value&&Number.isFinite(date.getTime())?date.toLocaleString('zh-CN'):'发生时间未记录';}
function renderReviews(){const events=rows.flatMap(r=>(r.reviews||[]).filter(e=>e.operation!=='market').map(e=>({...e,port:clientKey(r),clientName:r.name}))),pending=events.filter(e=>!e.resolvedAt&&e.blocking!==false);const openRev=$('openReviews');if(openRev){openRev.textContent='待核对 · '+pending.length+' 条';openRev.classList.toggle('has-pending',pending.length>0);openRev.classList.remove('review-tag');}if(!$('reviewsDialog').open||$('reviewItems').contains(document.activeElement))return;const filter=$('reviewFilter').value,list=events.filter(e=>filter==='all'||(filter==='pending'?!(e.resolved||e.resolvedAt)&&e.blocking!==false:filter==='audit'?!(e.resolved||e.resolvedAt)&&e.blocking===false:!!(e.resolved||e.resolvedAt))).sort((a,b)=>b.at-a.at);$('reviewItems').innerHTML=list.map(e=>'<article class="review-item"><h3>'+esc(e.blocking===false&&!(e.resolved||e.resolvedAt)?'历史审计（不阻塞运行） · ':'')+esc(e.clientName)+' · '+esc(labels[e.operation]||e.operation)+'</h3><div class="hint">'+reviewTime(e.at)+' · SteamID '+esc(e.identity)+'</div><p>'+esc(e.message)+'</p><div class="hint">当时状态：等级 '+esc(e.context?.level??'—')+' · '+esc(e.context?.stage||'')+'</div>'+((e.resolved||e.resolvedAt)?'<p class="hint">已核对'+(e.resolvedAt?'：'+new Date(e.resolvedAt).toLocaleString('zh-CN'):'')+'</p>':'<button data-review-id="'+esc(e.id)+'" data-review-port="'+e.port+'">核对原操作</button>')+'</article>').join('')||'<p class="empty">暂无'+(filter==='pending'?'待核对事项':'对应记录')+'</p>';}
$('openReviews').onclick=()=>{$('reviewsDialog').showModal();renderReviews();};$('closeReviews').onclick=()=>$('reviewsDialog').close();$('reviewFilter').onchange=renderReviews;
$('reviewItems').onclick=async e=>{const b=e.target.closest('[data-review-id]');if(!b)return;const port=readClientKey(b.dataset.reviewPort),reviewId=b.dataset.reviewId;const row=rows.find(r=>clientKey(r)===port),review=(row?.reviews||[]).find(r=>String(r.id)===String(reviewId));if(review?.poolBlock&&window.A3LivePool?.openClearBlockDialog){const profile=review.poolBlock.profile||row?.profile||(typeof port==='string'&&port.startsWith('lite:')?'m-'+port.slice(5):'');try{await window.A3LivePool.openClearBlockDialog(profile,review);}catch(error){$('reviewStatus').textContent=error.message;}return;}b.disabled=true;try{await act('ack',[port],{ids:[reviewId]});$('reviewStatus').textContent='核对已完成，请以原操作读回结果为准。';b.blur();renderReviews();}catch(error){$('reviewStatus').textContent=error.message;b.disabled=false;}};

let renamePort=null;
function openRename(port){const row=rows.find(r=>clientKey(r)===port);if(!row)return;renamePort=port;$('renameTarget').textContent=row.clientId?'SteamID '+row.steamid:'端口 '+port;$('renameValue').value=row.name;$('renameStatus').textContent='';$('renameDialog').showModal();$('renameValue').select();}
$('renameCancel').onclick=()=>$('renameDialog').close();
$('renameForm').onsubmit=async e=>{e.preventDefault();const button=$('renameForm').querySelector('[type=submit]');button.disabled=true;try{await act('rename',[renamePort],{name:$('renameValue').value});$('renameDialog').close();toast('备注已更新');}catch(error){$('renameStatus').textContent=error.message;}finally{button.disabled=false;}};

// The monitor inspector only projects the rows already delivered by the authenticated projection stream.
// Keep its selection separate from both batch selection and the settings draft.
const monitorWorkspace=document.querySelector('.workspace');
const monitorInspector=document.createElement('aside');
monitorInspector.id='monitorInspector';monitorInspector.className='monitor-inspector';monitorInspector.hidden=true;
monitorInspector.setAttribute('aria-labelledby','monitorInspectorTitle');
monitorInspector.innerHTML='<div class="inspector-header"><h2 id="monitorInspectorTitle">客户端详情</h2><button type="button" id="closeMonitorInspector" class="quiet" aria-label="收起客户端详情" title="收起详情">×</button></div><div class="inspector-identity"><span class="inspector-avatar">'+icon('monitor')+'</span><div><strong id="monitorInspectorName" class="inspector-name"></strong><small id="monitorInspectorSteamid"></small></div></div><nav class="inspector-tabs" role="tablist" aria-label="客户端详情"><button type="button" role="tab" data-inspector-tab="overview" aria-selected="true" aria-current="page">概览</button><button type="button" role="tab" data-inspector-tab="logs" aria-selected="false">日志</button><button type="button" role="tab" data-inspector-tab="reviews" aria-selected="false">核对</button></nav><div id="monitorInspectorContent" class="inspector-content"></div>';
monitorWorkspace.querySelector('.clients').after(monitorInspector);
const openMonitorInspector=document.createElement('button');
openMonitorInspector.id='openMonitorInspector';openMonitorInspector.type='button';openMonitorInspector.className='quiet';
openMonitorInspector.textContent='客户端详情';openMonitorInspector.setAttribute('aria-controls','monitorInspector');openMonitorInspector.setAttribute('aria-expanded','false');
monitorWorkspace.querySelector('.clients > .section-title').append(openMonitorInspector);
const inspectorWide=matchMedia('(min-width:1181px)');
let inspectorKey=null,inspectorOpen=false,inspectorInitialized=false,inspectorRemoved=false,inspectorTab='overview';
function inspectorTime(value){const time=new Date(value);return value&&Number.isFinite(time.getTime())?time.toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}):'尚无已确认快照';}
function inspectorIcon(name){return icon(name);}
function inspectorHeading(title,glyph){return '<h3 class="inspector-card-heading">'+inspectorIcon(glyph)+'<span>'+esc(title)+'</span></h3>';}
function inspectorMetric(label,value,note='',glyph='info',metric=''){return '<div class="inspector-metric" data-metric="'+esc(metric)+'"><span class="inspector-metric-icon" data-metric="'+metric+'">'+inspectorIcon(glyph)+'</span><div class="inspector-metric-copy"><small>'+esc(label)+'</small><strong title="'+esc(value)+'">'+esc(value)+'</strong>'+(note?'<span class="inspector-metric-note" title="'+esc(note)+'">'+esc(note)+'</span>':'')+'</div></div>';}
function inspectorMarkup(row){
 const snapshot=row.snapshot,pending=pendingReviews(row),progress=row.tbh?.job?.progress||{};
 const day1Waiting=typeof isDay1GuardWaiting==='function'&&isDay1GuardWaiting(row);
 const connection=row.error?'连接 / 操作异常':day1Waiting?'首日保护已下线':isOnline(row)?'协议运行中':row.state||'未运行';
 const rejected=authorizationRejected(row);
 const running=rejected?'认证被拒绝 · 任务已停止':day1Waiting?'首日保护 · 待满 24h 自动续跑':row.enabled?'协议任务运行中':'任务已暂停';
 const taskNote=day1Waiting?'满 24h 自动续跑':row.task?(labels[row.task]||''):'';
 const status=(label,value,note,tone,glyph)=>'<div class="inspector-status" data-tone="'+tone+'"><span class="inspector-status-icon">'+icon(glyph)+'</span><div class="inspector-status-copy"><small>'+esc(label)+'</small><strong>'+esc(value)+'</strong>'+(note?'<span class="inspector-status-note">'+esc(note)+'</span>':'')+'</div></div>';
 const logs=Array.isArray(row.logs)?row.logs.slice(-3).reverse():[];
 const reviewMarkup=pending.length?'<div class="inspector-review" data-tone="warning"><strong>'+esc(pending.length+' 条原操作待核对')+'</strong><p>'+esc(pending.map(review=>review.message).join('；'))+'</p></div>':'';
 const cycles=progress.completedCycles??progress.protocolCycles;
 const latencyVal=row.latency!==undefined?row.latency+' ms':(row.monitoring?monitorAge(row):'—');
 const rawResult=(typeof errorText==='function'?errorText(row.error):(typeof row.error==='string'?row.error:row.error?.message||''))||row.lastResult||'';
 const displayResult=rawResult?(typeof formatMonitorResult==='function'?formatMonitorResult(rawResult):rawResult):'尚无执行结果';
 return '<section class="inspector-card">'+inspectorHeading('运行状态','pulse')+'<div class="inspector-status-grid">'+status('协议状态',connection,snapshot?.level!=null?'角色等级 '+snapshot.level:'',row.error?'error':isOnline(row)?'success':'','game')+status('挂机运行任务',running,taskNote,rejected?'error':day1Waiting||!row.enabled?'warning':row.enabled?'accent':'','settings')+'</div>'+reviewMarkup+'</section>'+
 '<section class="inspector-card">'+inspectorHeading('运行进度','chart')+'<div class="inspector-metrics">'+inspectorMetric('当前关卡',snapshot?.stage?.name??'—','','game','stage')+inspectorMetric('已完成协议周期',Number.isSafeInteger(cycles)?String(cycles):'—','','chart','cycles')+inspectorMetric('状态延迟',latencyVal,'','pulse','latency')+inspectorMetric('最近状态更新',inspectorTime(row.updatedAt),'','clock','updated')+'</div></section>'+
 '<section class="inspector-card">'+inspectorHeading('最近结果','receipt')+'<p title="'+esc(rawResult||displayResult)+'">'+esc(displayResult)+'</p></section>'+
 '<section id="monitorInspectorLogs" class="inspector-card" tabindex="-1" aria-label="已有日志，最近三条"><div class="inspector-section-title">'+inspectorHeading('最近日志','chart')+'<small>最近 3 条</small></div><div class="inspector-log-list">'+(logs.map(log=>'<div class="inspector-log" data-tone="'+(log.kind==='error'?'error':'')+'"><time>'+esc(inspectorTime(log.at))+'</time><span>'+esc(log.message)+'</span></div>').join('')||'<p class="hint">暂无已有日志。</p>')+'</div></section>';
}
function inspectorLogsMarkup(row){
 const logs=Array.isArray(row.logs)?row.logs.slice(-50).reverse():[];
 return '<section id="monitorInspectorLogs" class="inspector-card" tabindex="-1" aria-label="客户端日志"><div class="inspector-section-title">'+inspectorHeading('客户端日志','chart')+'<div class="save-actions"><button type="button" class="quiet" data-inspector-reload-logs>'+icon('refresh')+'刷新</button><button type="button" class="quiet" data-inspector-copy-logs '+(logs.length?'':'disabled')+'>复制</button></div></div><div class="inspector-log-list">'+(logs.map(log=>'<div class="inspector-log" data-tone="'+(log.kind==='error'?'error':'')+'"><time>'+esc(inspectorTime(log.at))+'</time><span>'+esc(log.message)+'</span></div>').join('')||'<p class="empty">暂无客户端日志</p>')+'</div></section>';
}
function inspectorReviewsMarkup(row){
 const reviews=(row.reviews||[]).filter(e=>e.operation!=='market');
 return '<section class="inspector-card"><div class="inspector-section-title">'+inspectorHeading('核对记录','receipt')+'<button type="button" class="outline" data-inspector-open-reviews>核对中心</button></div>'+(reviews.length?reviews.map(review=>'<article class="review-item"><strong>'+esc((review.resolved||review.resolvedAt)?'已核对':review.blocking===false?'历史审计（不阻塞运行）':'待核对')+'</strong><p>'+esc(review.message)+'</p><div class="hint">'+reviewTime(review.at)+'</div></article>').join(''):'<p class="empty">暂无核对记录</p>')+'</section>';
}
function setInspectorTab(tab){
 if(!['overview','logs','reviews'].includes(tab))return;
 inspectorTab=tab;
 for(const btn of monitorInspector.querySelectorAll('[data-inspector-tab]')){
  const active=btn.dataset.inspectorTab===tab;
  btn.setAttribute('aria-selected',String(active));
  if(active)btn.setAttribute('aria-current','page');else btn.removeAttribute('aria-current');
 }
 if(tab==='logs'&&inspectorKey!=null)void window.TBHStateStream?.loadDetails(inspectorKey)?.catch?.(()=>{});
 renderMonitorInspector();
}
function renderMonitorInspector(){
 if(!inspectorInitialized&&rows.length){inspectorInitialized=true;inspectorKey=clientKey(visible()[0]||rows[0]);inspectorOpen=false;}
 let row=rows.find(item=>clientKey(item)===inspectorKey);
 if(inspectorKey!==null&&!row){inspectorKey=null;inspectorRemoved=true;}
 const displayed=inspectorOpen&&inspectorWide.matches;
 monitorInspector.hidden=!displayed;monitorWorkspace.classList.toggle('inspector-open',displayed);
 openMonitorInspector.hidden=!inspectorWide.matches;openMonitorInspector.setAttribute('aria-expanded',String(displayed));
 $('monitorInspectorName').textContent=row?.name||'未选择客户端';
 $('monitorInspectorSteamid').textContent=row?(row.steamid||'客户端 '+clientKey(row)):'';
 for(const btn of monitorInspector.querySelectorAll('[data-inspector-tab]')){
  btn.disabled=!row&&btn.dataset.inspectorTab!=='overview';
  const active=btn.dataset.inspectorTab===inspectorTab;
  btn.setAttribute('aria-selected',String(active));
  if(active)btn.setAttribute('aria-current','page');else btn.removeAttribute('aria-current');
 }
 const html=row?(inspectorTab==='logs'?inspectorLogsMarkup(row):inspectorTab==='reviews'?inspectorReviewsMarkup(row):inspectorMarkup(row)):'<p class="empty">'+(inspectorRemoved?'该客户端已移除，请选择列表中的客户端。':rows.length?'选择一行查看客户端详情。':'暂无客户端，导入并同步后可查看详情。')+'</p>';
 const content=$('monitorInspectorContent');if(content.innerHTML!==html){const logHadFocus=document.activeElement===$('monitorInspectorLogs');content.innerHTML=html;if(logHadFocus)$('monitorInspectorLogs')?.focus({preventScroll:true});}
 for(const tr of $('rows').querySelectorAll('tr[data-port]')){const active=displayed&&!!row&&readClientKey(tr.dataset.port)===inspectorKey;tr.classList.toggle('inspector-current',active);tr.tabIndex=0;tr.setAttribute('aria-label',(rows.find(item=>clientKey(item)===readClientKey(tr.dataset.port))?.name||'客户端')+(inspectorWide.matches?'，按回车查看详情':'，按回车打开记录'));}
}
function showMonitorInspector(key){if(!rows.some(row=>clientKey(row)===key))return;inspectorKey=key;inspectorOpen=true;inspectorInitialized=true;inspectorRemoved=false;if(inspectorTab==='logs')void window.TBHStateStream?.loadDetails(key)?.catch?.(()=>{});renderMonitorInspector();}
openMonitorInspector.onclick=()=>{if(inspectorOpen){inspectorOpen=false;renderMonitorInspector();return;}const row=rows.find(item=>clientKey(item)===inspectorKey)||visible()[0]||rows[0];if(row)showMonitorInspector(clientKey(row));else{inspectorOpen=true;renderMonitorInspector();}};
$('closeMonitorInspector').onclick=()=>{inspectorOpen=false;renderMonitorInspector();openMonitorInspector.focus();};
monitorInspector.querySelector('.inspector-tabs').addEventListener('click',e=>{const btn=e.target.closest('[data-inspector-tab]');if(btn&&!btn.disabled)setInspectorTab(btn.dataset.inspectorTab);});
$('monitorInspectorContent').addEventListener('click',safely(async e=>{
 if(e.target.closest('[data-inspector-open-reviews]')){$('reviewsDialog').showModal();renderReviews();return;}
 if(e.target.closest('[data-inspector-reload-logs]')&&inspectorKey!=null){await window.TBHStateStream?.loadDetails(inspectorKey);renderMonitorInspector();return;}
 if(e.target.closest('[data-inspector-copy-logs]')){const list=$('monitorInspectorContent').querySelector('.inspector-log-list');if(list){await navigator.clipboard.writeText(list.innerText);toast('已复制客户端日志');}}
}));
const rowClickBeforeInspector=$('rows').onclick;
$('rows').onclick=safely(async event=>{
 const target=event.target,tr=target.closest('tr[data-port]');
 if(!tr)return;
 if(target.closest('[data-settings]')){await focus(readClientKey(tr.dataset.port));return;}
 if(target.closest('[data-check],[data-auto],[data-stop-run],[data-rename]')){await rowClickBeforeInspector(event);return;}
 if(target.closest('input,select,textarea,button,a,summary,details,label,[contenteditable]'))return;
 if(inspectorWide.matches){showMonitorInspector(readClientKey(tr.dataset.port));return;}
 await rowClickBeforeInspector(event);
});
$('rows').addEventListener('keydown',safely(async event=>{if(!['Enter',' '].includes(event.key)||!event.target.matches('tr[data-port]'))return;event.preventDefault();const key=readClientKey(event.target.dataset.port);if(inspectorWide.matches)showMonitorInspector(key);else await focus(key);}));
inspectorWide.addEventListener('change',renderMonitorInspector);
const renderBeforeMonitorInspector=render;render=function(){renderBeforeMonitorInspector();renderMonitorInspector();};
renderMonitorInspector();

/* A3 compact 7x24 daemon & price control bar and CAS block resolution.
 * Real pool accounts render natively in .stats, #rows, #monitorInspector and #reviewsDialog. */
(()=>{
 'use strict';
 const section=document.createElement('section');
 section.id='a3LivePoolSection';section.hidden=true;
 section.setAttribute('aria-label','7×24 实网守护与扫盘控制');
 section.innerHTML=`
  <div class="daemon-top-row">
   <div class="daemon-left">
    <span id="a3DaemonBadge" class="pill">空闲</span>
    <span id="a3StatAccounts" hidden>0</span>
    <span id="a3PoolSubtitle">只读检测中…</span>
    <span id="a3DaemonAlert" class="pill attention" hidden></span>
   </div>
   <div class="daemon-right">
    <button type="button" id="a3DaemonConfigToggle" class="quiet" aria-expanded="false" aria-controls="a3DaemonControlsDetails">守护配置 ▾</button>
    <button type="button" id="a3DaemonStopBtn" class="danger" disabled>${icon('stop')}停止守护</button>
   </div>
  </div>
  <div id="a3DaemonControlsDetails" hidden>
   <div class="market-rule-fields">
    <label class="field" title="选择只读干跑或实网推关与策略写入">执行模式<select id="a3PoolMode"><option value="dry-run">实网只读干跑 (Dry-Run)</option><option value="live-gameplay">实网推关与策略写入 (Live Gameplay)</option></select></label>
    <label class="field" title="限制运行账号数，1~500，留空表示全部号池">账号上限<input id="a3PoolLimit" type="number" min="1" max="500" placeholder="留空=全部 (1~500)"></label>
    <label class="field" title="每轮守护间隔秒数，范围 10~86400">轮次间隔<input id="a3DaemonInterval" type="number" min="10" max="86400" value="30" placeholder="10~86400 秒"></label>
    <label class="field" title="最多运行轮次，1~100000，留空为 7×24 持续运行">最大轮次<input id="a3DaemonMaxRounds" type="number" min="1" max="100000" placeholder="留空=7×24"></label>
    <label class="field" title="同时认证并发数，范围 1~32">认证并发<input id="a3PoolAuthConc" type="number" min="1" max="32" value="10" placeholder="1~32"></label>
    <label class="field" title="账号启动错峰间隔（毫秒），范围 0~180000">错峰间隔<input id="a3PoolStaggerMs" type="number" min="0" max="180000" value="200" placeholder="0~180000 ms"></label>
    <label class="field" title="0=常驻无轮次，1~1000=有限周期冒烟">协议周期<input id="a3PoolMaxCycles" type="number" min="0" max="1000" value="0" placeholder="0=常驻 / 1~1000"></label>
    <label class="field" title="导出市场固定底价（美分，8=$0.08，范围 1~100000）">导出底价<input id="a3PoolMinPriceMinor" type="number" min="1" max="100000" value="8" placeholder="美分 (8=$0.08)"></label>
    <label class="field" title="可选动态价格锚点 Key，留空仅按固定底价，可填如 egg:EGG-L">动态锚点<input id="a3PoolAnchorKey" type="text" value="" maxlength="128" autocomplete="off" placeholder="留空=固定底价，如 egg:EGG-L"></label>
    <label class="field" title="开始推关的初始难度">起始难度<select id="a3PoolDifficulty"><option value="normal">normal</option><option value="hero">hero</option><option value="nightmare">nightmare</option><option value="abyss">abyss</option><option value="chaos">chaos</option></select></label>
    <label class="field" title="自动推关最高目标难度">推关上限<select id="a3PoolTargetDifficulty"><option value="">不限（按解锁上限）</option><option value="normal">仅推至 normal</option><option value="hero">推至 hero</option><option value="nightmare">推至 nightmare</option><option value="abyss">推至 abyss</option><option value="chaos">推至 chaos</option></select></label>
   </div>
   <div class="save-actions">
    <label><input id="a3StratPush" type="checkbox" checked> 自动推关</label>
    <label><input id="a3StratMastery" type="checkbox" checked> 自动天赋</label>
    <label><input id="a3StratBoxes" type="checkbox" checked> 自动开箱</label>
    <label><input id="a3StratFarmEggs" type="checkbox" checked> 自动掉蛋与秒孵</label>
    <label><input id="a3StratDisassemble" type="checkbox" checked> 低价分解</label>
    <label><input id="a3StratExport" type="checkbox" checked> 自动游戏导出市场</label>
    <label><input id="a3EnablePriceRefresh" type="checkbox" disabled> 启用定时市场扫盘</label>
   </div>
   <div class="save-actions">
    <button type="button" id="a3DaemonStartBtn" class="primary" disabled>${icon('play')}启动 7×24 守护</button>
    <button type="button" id="a3PoolStartBtn" class="outline" disabled>${icon('layers')}执行单轮号池</button>
    <button type="button" id="a3PriceRefreshBtn" class="quiet" disabled>${icon('cart')}立即扫盘取价</button>
    <button type="button" id="a3PoolRefreshBtn" class="quiet">${icon('refresh')}刷新状态</button>
    <span id="a3DaemonStatus" class="hint" role="status" aria-live="polite"></span>
   </div>
  </div>
 `;
 const clientsCard=monitorWorkspace.querySelector('.clients');
 const clientsToolbar=clientsCard?.querySelector(':scope > .monitor-controls-row')||clientsCard?.querySelector(':scope > .toolbar');
 if(clientsToolbar)clientsToolbar.before(section);
 else if(clientsCard)clientsCard.prepend(section);

 const clearDialog=document.createElement('dialog');
 clearDialog.id='a3ClearBlockDialog';clearDialog.className='confirm-dialog';
 clearDialog.setAttribute('aria-labelledby','a3ClearBlockTitle');
 clearDialog.innerHTML=`
  <form id="a3ClearBlockForm">
   <h2 id="a3ClearBlockTitle">人工审计解除账号阻断（CAS 核验）</h2>
   <div id="a3ClearBlockPreview" class="change-preview"></div>
   <label id="a3ClearInFlightBox" class="field" hidden><input id="a3ClearAbortInFlight" type="checkbox"> <span id="a3ClearInFlightLabel"></span></label>
   <label class="field">人工审计备注（必填，将写入账本审计记录）<input id="a3ClearBlockNote" maxlength="200" autocomplete="off" required placeholder="例如：已核对会话并确认出口节点恢复正常"></label>
   <p id="a3ClearBlockStatus" class="hint" role="status" aria-live="polite"></p>
   <div class="save-actions">
    <button type="button" id="a3ClearBlockCancel">取消</button>
    <button type="submit" id="a3ClearBlockSubmit" class="danger">确认审计解锁</button>
   </div>
  </form>
 `;
 document.body.append(clearDialog);

 let poolState=null,poolAccountsData=null,pollTimer=null,busyAction=false,configDirty=false;
 let stateSeq=0,accountsSeq=0,inFlightRefresh=null,lastRefreshOkAt=0,clearTarget=null;
 const fmtTime=ms=>ms?new Date(ms).toLocaleString('zh-CN',{hour12:false}):'—';
 const fmtUptime=ms=>{
  if(!ms)return '常驻';
  const mins=Math.max(0,Math.floor((Date.now()-ms)/60000));
  if(mins<1)return '常驻 <1m';
  if(mins<60)return `常驻 ${mins}m`;
  const h=Math.floor(mins/60),m=mins%60;
  return m?`常驻 ${h}h ${m}m`:`常驻 ${h}h`;
 };
 function syncConfigFormFromDaemon(cfg){
  if(!cfg||typeof cfg!=='object'||configDirty)return;
  const p=cfg.pool&&typeof cfg.pool==='object'?cfg.pool:cfg;
  const s=p.strategy&&typeof p.strategy==='object'?p.strategy:p;
  if(typeof p.enableLiveGameplay==='boolean')$('a3PoolMode').value=p.enableLiveGameplay?'live-gameplay':'dry-run';
  if(p.limit!=null)$('a3PoolLimit').value=String(p.limit);
  if(cfg.roundIntervalSecs!=null)$('a3DaemonInterval').value=String(cfg.roundIntervalSecs);
  if(cfg.maxRounds!=null)$('a3DaemonMaxRounds').value=String(cfg.maxRounds);
  if(p.authConcurrency!=null)$('a3PoolAuthConc').value=String(p.authConcurrency);
  if(p.staggerMs!=null)$('a3PoolStaggerMs').value=String(p.staggerMs);
  if(p.maxCycles!=null)$('a3PoolMaxCycles').value=String(p.maxCycles);
  const minPrice=s.minMarketPriceMinor??p.minMarketPriceMinor;
  if(minPrice!=null)$('a3PoolMinPriceMinor').value=String(minPrice);
  const anchorKey=s.marketPriceAnchorKey??p.marketPriceAnchorKey;
  if(anchorKey!==undefined)$('a3PoolAnchorKey').value=String(anchorKey||'');
  if(p.difficulty)$('a3PoolDifficulty').value=p.difficulty;
  if(s.pushTargetDifficulty!==undefined)$('a3PoolTargetDifficulty').value=String(s.pushTargetDifficulty||'');
  if(typeof s.autoPushStages==='boolean')$('a3StratPush').checked=s.autoPushStages;
  if(typeof s.autoMastery==='boolean')$('a3StratMastery').checked=s.autoMastery;
  if(typeof s.autoOpenBoxes==='boolean')$('a3StratBoxes').checked=s.autoOpenBoxes;
  if(typeof s.autoFarmEggs==='boolean')$('a3StratFarmEggs').checked=s.autoFarmEggs;
  if(typeof s.autoDisassembleLowValue==='boolean')$('a3StratDisassemble').checked=s.autoDisassembleLowValue;
  if(typeof s.autoExportMarket==='boolean')$('a3StratExport').checked=s.autoExportMarket;
  const prEnabled=typeof cfg.priceRefresh?.enabled==='boolean'?cfg.priceRefresh.enabled:cfg.enablePriceRefresh;
  if(typeof prEnabled==='boolean'&&!$('a3EnablePriceRefresh').disabled)$('a3EnablePriceRefresh').checked=prEnabled;
 }
 $('a3DaemonControlsDetails').addEventListener('input',()=>{configDirty=true;});
 $('a3DaemonControlsDetails').addEventListener('change',()=>{configDirty=true;});
 $('a3DaemonConfigToggle').onclick=()=>{
  const box=$('a3DaemonControlsDetails');
  const open=box.hidden;
  box.hidden=!open;
  $('a3DaemonConfigToggle').setAttribute('aria-expanded',String(open));
  $('a3DaemonConfigToggle').textContent=open?'收起配置 ▴':'守护配置 ▾';
  if(open)syncConfigFormFromDaemon(poolState?.daemon?.config);
 };
 const fmtPrice=(minor,currency)=>{
  if(minor==null)return '—';
  if(window.marketCurrency)return window.marketCurrency.money(minor,currency??1);
  return (Number(minor)/100).toFixed(2);
 };

 async function poolApi(route,body){
  const response=await fetch('/api/'+route,{
   method:body===undefined?'GET':'POST',
   credentials:'same-origin',
   cache:'no-store',
   headers:{
    'x-control-token':document.querySelector('meta[name="control-token"]')?.content??'',
    ...(body===undefined?{}:{'Content-Type':'application/json'}),
   },
   ...(body===undefined?{}:{body:JSON.stringify(body)}),
  });
  let data=null;
  try{data=await response.json();}catch{}
  if(!response.ok){
   const msg=data?.error?.message||data?.message||'请求失败（HTTP '+response.status+'）';
   const code=data?.error?.code;
   throw Object.assign(Error(code?msg+' ['+code+']':msg),{code,status:response.status});
  }
  return data;
 }

 function isLivePoolActive(state){
  if(!state)return false;
  return state.enabled===true||(state.poolSummary?.accountCount||0)>0;
 }

 function renderPoolState(){
  const activeWorker=document.body?.dataset?.activeWorker||'';
  const isA3View=!activeWorker||activeWorker==='a3';
  const active=isLivePoolActive(poolState);
  section.hidden=!active||!isA3View;
  if(!active)return;
  const sum=poolState.poolSummary||{};
  const d=poolState.daemon||{};
  const rt=poolState.runtime||{};
  const caps=poolState.capabilities||{};
  const marketRunning=poolState.marketJob?.running===true;
  const daemonRunning=d.running===true;
  const poolRunning=rt.running===true;
  const anyRunning=daemonRunning||poolRunning||marketRunning;

  $('a3StatAccounts').textContent=String(sum.accountCount??0);

  const badge=$('a3DaemonBadge');
  let badgeText='空闲',badgeCls='pill';
  if(daemonRunning){
   if(d.circuitBreakerActive){badgeText='熔断退避';badgeCls='pill attention';}
   else{badgeText='运行中';badgeCls='pill ok';}
  }else if(poolRunning){
   badgeText='单轮运行中';badgeCls='pill run';
  }else if(marketRunning){
   badgeText='市场任务中';badgeCls='pill run';
  }
  badge.textContent=badgeText;
  badge.className=badgeCls;

  const baselineCount=poolState.marketPriceBaselineCount??0;
  const priceText=d.priceRefresh?.scanning
   ?'扫盘中…'
   :(poolState.marketPriceError?'价格库异常':`价格基线 ${baselineCount}`);
  const blockedLen=(sum.blockedAccounts||[]).length;
  const failedRounds=d.roundsFailed??0;
  const subtitleParts=[];
  if(daemonRunning){
   subtitleParts.push((d.roundsCompleted??0)>0?`完成 ${d.roundsCompleted} 轮`:fmtUptime(d.startedAtMs));
  }
  subtitleParts.push(`代理 ${sum.readyProxyCount??0}/${sum.proxyCount??0} 就绪`,priceText);
  if(!caps.poolRuntime)subtitleParts.push('只读模式');
  $('a3PoolSubtitle').textContent=subtitleParts.join(' · ');

  const alertParts=[];
  if(blockedLen>0)alertParts.push(`阻断 ${blockedLen}`);
  if(failedRounds>0)alertParts.push(`失败 ${failedRounds}`);
  if(d.lastError)alertParts.push(d.lastError);
  const alertEl=$('a3DaemonAlert');
  if(alertEl){
   alertEl.hidden=!alertParts.length;
   alertEl.textContent=alertParts.join(' · ');
  }
  syncConfigFormFromDaemon(d.config);

  const canControl=caps.poolRuntime===true&&!busyAction;
  $('a3DaemonStartBtn').disabled=!canControl||anyRunning;
  $('a3PoolStartBtn').disabled=!canControl||anyRunning;
  $('a3DaemonStopBtn').disabled=!canControl||(!daemonRunning&&!poolRunning);
  $('a3PriceRefreshBtn').disabled=!canControl||!caps.priceRefreshConfigured||d.priceRefresh?.scanning===true;
  $('a3EnablePriceRefresh').disabled=!caps.priceRefreshConfigured;
  if(!caps.priceRefreshConfigured)$('a3EnablePriceRefresh').checked=false;

  window.dispatchEvent(new CustomEvent('a3-pool-state',{detail:{state:poolState,accounts:poolAccountsData}}));
 }

 function collectPoolPayload(forDaemon){
  const mode=$('a3PoolMode').value;
  const isLiveGameplay=mode==='live-gameplay';
  const limitRaw=$('a3PoolLimit').value.trim();
  const limit=limitRaw?Number(limitRaw):null;
  if(limitRaw&&(!Number.isInteger(limit)||limit<1||limit>500))throw Error('账号上限需为 1~500 的正整数');
  const authConcurrency=Number($('a3PoolAuthConc').value);
  if(!Number.isInteger(authConcurrency)||authConcurrency<1||authConcurrency>32)throw Error('认证并发需为 1~32 的整数');
  const staggerMs=Number($('a3PoolStaggerMs').value);
  if(!Number.isInteger(staggerMs)||staggerMs<0||staggerMs>180000)throw Error('错峰间隔需为 0~180000 ms');
  const maxCycles=Number($('a3PoolMaxCycles').value);
  if(!Number.isInteger(maxCycles)||maxCycles<0||maxCycles>1000)throw Error('协议周期需为 0（常驻无轮次）或 1~1000 的整数');
  const minMarketPriceMinor=Number($('a3PoolMinPriceMinor').value);
  if(!Number.isInteger(minMarketPriceMinor)||minMarketPriceMinor<1||minMarketPriceMinor>100000)throw Error('导出固定底价需为 1~100000 的整数（美分）');
  const anchorKey=$('a3PoolAnchorKey').value.trim();
  const targetDiff=$('a3PoolTargetDifficulty').value.trim();
  const effectiveCurrency=poolState?.capabilities?.effectiveCurrency??1;

  const payload={
   all:true,
   ...(limit?{limit}:{}),
   dryRun:!isLiveGameplay,
   enableLiveSession:true,
   enableLiveGameplay:isLiveGameplay,
   authConcurrency,
   staggerMs,
   maxCycles,
   difficulty:$('a3PoolDifficulty').value||'normal',
   ...(targetDiff?{pushTargetDifficulty:targetDiff}:{}),
   marketCurrency:effectiveCurrency,
   autoPushStages:$('a3StratPush').checked,
   autoMastery:$('a3StratMastery').checked,
   autoOpenBoxes:$('a3StratBoxes').checked,
   autoFarmEggs:$('a3StratFarmEggs').checked,
   autoDisassembleLowValue:$('a3StratDisassemble').checked,
   autoExportMarket:$('a3StratExport').checked,
   minMarketPriceMinor,
   marketPriceAnchorKey:anchorKey||null,
  };
  if(forDaemon){
   const roundIntervalSecs=Number($('a3DaemonInterval').value);
   if(!Number.isInteger(roundIntervalSecs)||roundIntervalSecs<10||roundIntervalSecs>86400)throw Error('轮次间隔需为 10~86400 秒');
   const maxRoundsRaw=$('a3DaemonMaxRounds').value.trim();
   const maxRounds=maxRoundsRaw?Number(maxRoundsRaw):null;
   if(maxRoundsRaw&&(!Number.isInteger(maxRounds)||maxRounds<1||maxRounds>100000))throw Error('最大轮次需为 1~100000 的正整数');
   payload.roundIntervalSecs=roundIntervalSecs;
   if(maxRounds)payload.maxRounds=maxRounds;
   if($('a3EnablePriceRefresh').checked&&poolState?.capabilities?.priceRefreshConfigured){
    payload.enablePriceRefresh=true;
    payload.priceCurrency=effectiveCurrency;
   }
  }
  return payload;
 }

 async function refreshState(forceAccounts=false,throwOnError=false){
  if(typeof controllerExiting!=='undefined'&&controllerExiting)return false;
  if(inFlightRefresh&&!forceAccounts)return inFlightRefresh;
  const seq=++stateSeq;
  const work=(async()=>{
   try{
    const state=await poolApi('pool/state');
    if(seq!==stateSeq)return false;
    poolState=state;
    if(forceAccounts&&isLivePoolActive(state)){
     const acctSeq=++accountsSeq;
     const accts=await poolApi('pool/accounts');
     if(acctSeq===accountsSeq&&seq===stateSeq)poolAccountsData=accts;
    }
    if(seq===stateSeq){
     lastRefreshOkAt=Date.now();
     renderPoolState();
    }
    return true;
   }catch(err){
    if(throwOnError)throw err;
    return false;
   }finally{
    if(inFlightRefresh===work)inFlightRefresh=null;
   }
  })();
  inFlightRefresh=work;
  return work;
 }

 async function refreshAccounts(){
  const seq=++accountsSeq;
  const accts=await poolApi('pool/accounts');
  if(seq===accountsSeq){
   poolAccountsData=accts;
   renderPoolState();
  }
  return poolAccountsData;
 }

 async function openClearBlockDialog(profile,reviewEvent){
  let item=(poolAccountsData?.accounts||[]).find(a=>a.profile===profile);
  const pb=reviewEvent?.poolBlock;
  if(!item?.block&&!pb){
   await refreshAccounts();
   item=(poolAccountsData?.accounts||[]).find(a=>a.profile===profile);
  }
  const b=item?.block||pb;
  if(!b)return;
  const targetProfile=item?.profile||pb?.profile||profile;
  const targetAccount=item?.account||pb?.account||reviewEvent?.clientName||targetProfile;
  const inFlightIds=Array.isArray(item?.inFlightRequestIds)
   ?item.inFlightRequestIds
   :(Array.isArray(pb?.inFlightRequestIds)?pb.inFlightRequestIds:[]);
  clearTarget={
   profile:targetProfile,
   account:targetAccount,
   source:b.source,
   reasonCode:b.reasonCode,
   blockedAtMs:b.blockedAtMs,
   inFlightRequestIds:inFlightIds,
  };
  const msg=b.message||reviewEvent?.message||'';
  $('a3ClearBlockPreview').textContent=`账号：${targetAccount} (${targetProfile})\n账本来源：${b.source}\n阻断原因：${b.reasonCode}\n阻断说明：${msg}\n阻断时间：${fmtTime(b.blockedAtMs)}${inFlightIds.length?('\n未决写意图('+inFlightIds.length+'条)：'+inFlightIds.join(', ')):'\n未决写意图：0 条'}`;
  $('a3ClearInFlightBox').hidden=!inFlightIds.length;
  $('a3ClearAbortInFlight').checked=false;
  $('a3ClearInFlightLabel').textContent=`我已逐条核对上述 ${inFlightIds.length} 条未决写意图，允许在解锁时将其标为 aborted`;
  $('a3ClearBlockNote').value='';
  $('a3ClearBlockStatus').textContent='';
  $('a3ClearBlockSubmit').disabled=false;
  clearDialog.showModal();
  $('a3ClearBlockNote').focus();
 }

 $('a3ClearBlockCancel').onclick=()=>{clearTarget=null;clearDialog.close();};
 $('a3ClearBlockForm').onsubmit=async event=>{
  event.preventDefault();
  if(!clearTarget)return;
  const note=$('a3ClearBlockNote').value.trim();
  if(!note){$('a3ClearBlockStatus').textContent='请输入非空人工审计备注。';return;}
  if(clearTarget.inFlightRequestIds.length&&!$('a3ClearAbortInFlight').checked){
   $('a3ClearBlockStatus').textContent='该账号存在未决写意图，请先核对并勾选确认中止未决意图后再解锁。';
   return;
  }
  $('a3ClearBlockSubmit').disabled=true;
  $('a3ClearBlockStatus').textContent='正在执行 CAS 审计解锁…';
  try{
   await poolApi('pool/clear-block',{
    profile:clearTarget.profile,
    source:clearTarget.source,
    expectedReasonCode:clearTarget.reasonCode,
    expectedBlockedAtMs:clearTarget.blockedAtMs,
    abortInFlightRequestIds:$('a3ClearAbortInFlight').checked?clearTarget.inFlightRequestIds:[],
    note,
   });
   const prof=clearTarget.profile;
   clearTarget=null;
   clearDialog.close();
   toast('已解除账号 '+prof+' 阻断并记录审计备注');
   if($('reviewsDialog')?.open)$('reviewStatus').textContent='已解除账号 '+prof+' 阻断并记录审计备注。';
   await refreshState(false);
   if(typeof renderReviews==='function')renderReviews();
  }catch(err){
   $('a3ClearBlockStatus').textContent=err.message;
   $('a3ClearBlockSubmit').disabled=false;
  }
 };

 async function runPoolControl(kind){
  if(busyAction)return;
  const isDaemon=kind==='daemon';
  const payload=collectPoolPayload(isDaemon);
  if(!payload.dryRun){
   const choice=await ask(
    isDaemon?'确认启动实网写模式守护？':'确认执行实网写模式单轮号池？',
    `即将以 Live Gameplay 模式运行${payload.limit?'前 '+payload.limit+' 个':'全部'}账号，起始难度=${payload.difficulty}，推关上限=${payload.pushTargetDifficulty||'不限'}，运行模式=${payload.maxCycles===0?'持续常驻（无轮次）':'单轮 '+payload.maxCycles+' 周期'}，自动掉蛋秒孵=${payload.autoFarmEggs?'开启':'关闭'}，币种ID=${payload.marketCurrency}，导出底价=$${(payload.minMarketPriceMinor/100).toFixed(2)}，锚点=${payload.marketPriceAnchorKey||'无（固定底价）'}，并发=${payload.authConcurrency}，自动游戏导出=${payload.autoExportMarket?'开启':'关闭'}。确认继续？`,
    [['confirm','确认实网启动'],['cancel','取消']]
   );
   if(choice!=='confirm')return;
  }
  busyAction=true;renderPoolState();
  $('a3DaemonStatus').textContent=isDaemon?'正在启动 7×24 守护…':'正在启动单轮号池…';
  try{
   await poolApi(isDaemon?'daemon/start':'pool/start',payload);
   $('a3DaemonStatus').textContent=isDaemon?'7×24 守护已启动':'单轮号池已启动';
   toast($('a3DaemonStatus').textContent);
   await refreshState(false);
  }catch(err){
   $('a3DaemonStatus').textContent='启动失败：'+err.message;
   toast(err.message,true);
  }finally{
   busyAction=false;renderPoolState();
  }
 }

 $('a3DaemonStartBtn').onclick=safely(()=>runPoolControl('daemon'));
 $('a3PoolStartBtn').onclick=safely(()=>runPoolControl('pool'));
 $('a3DaemonStopBtn').onclick=safely(async()=>{
  if(busyAction)return;
  busyAction=true;renderPoolState();
  $('a3DaemonStatus').textContent='正在安全停止并等待登出/代理回收…';
  try{
   const route=poolState?.daemon?.running?'daemon/stop':'pool/stop';
   await poolApi(route,{});
   $('a3DaemonStatus').textContent='已安全停止';
   toast('已发送安全停止指令并完成回收');
   await refreshState(false);
  }catch(err){
   $('a3DaemonStatus').textContent='停止失败：'+err.message;
   toast(err.message,true);
  }finally{
   busyAction=false;renderPoolState();
  }
 });
 $('a3PriceRefreshBtn').onclick=safely(async()=>{
  if(busyAction)return;
  busyAction=true;renderPoolState();
  $('a3DaemonStatus').textContent='正在执行 Steam 市场扫盘取价…';
  try{
   const res=await poolApi('daemon/refresh-prices',{});
   const sc=res.scan||{};
   $('a3DaemonStatus').textContent=`扫盘完成：扫描 ${sc.pagesScanned??0} 页，解析 ${sc.itemsParsed??0} 条，更新基线 ${sc.baselinesUpdated??0} 条${sc.throttled?'（触发限流）':''}`;
   toast($('a3DaemonStatus').textContent);
   await refreshState(false);
  }catch(err){
   $('a3DaemonStatus').textContent='扫盘失败：'+err.message;
   toast(err.message,true);
  }finally{
   busyAction=false;renderPoolState();
  }
 });
 $('a3PoolRefreshBtn').onclick=safely(async()=>{
  $('a3DaemonStatus').textContent='正在刷新守护状态…';
  try{
   await refreshState(false,true);
   $('a3DaemonStatus').textContent='守护状态已更新（'+fmtTime(lastRefreshOkAt)+'）';
  }catch(err){
   $('a3DaemonStatus').textContent='刷新失败：'+err.message+(lastRefreshOkAt?'（上次成功 '+fmtTime(lastRefreshOkAt)+'）':'');
   throw err;
  }
 });

 window.A3LivePool={
  api:poolApi,
  refreshState,
  refreshAccounts,
  getState:()=>poolState,
  getAccounts:()=>poolAccountsData,
  isActive:()=>isLivePoolActive(poolState),
  openClearBlockDialog,
  formatPrice:fmtPrice,
  formatTime:fmtTime,
 };

 function startPoll(){
  clearInterval(pollTimer);
  void refreshState(false);
  pollTimer=setInterval(()=>{
   if(!document.hidden)void refreshState(false);
  },6000);
 }
 document.addEventListener('visibilitychange',()=>{if(!document.hidden)void refreshState(false);});
 document.addEventListener('DOMContentLoaded',startPoll);
 window.addEventListener('pagehide',()=>clearInterval(pollTimer));
})();
