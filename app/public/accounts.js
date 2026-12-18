// SteamHub account text import validation for local account names and remarks.
const accountImportInput=(()=>{
 const encoder=new TextEncoder(),limit=65536;
 function parse(text){
  if(typeof text!=='string'||encoder.encode(text).length>limit)throw Error('账号文本最多 64 KB，请分批导入');
  const rows=[],seen=new Map(),errors=[];
  for(const [index,line] of text.replace(/^\uFEFF/,'').split(/\r\n|\n|\r/).entries()){
   if(!line.trim())continue;
   const split=line.indexOf('-'),separator=line.slice(split,split+4)==='----'?4:1,account=line.slice(0,split).trim(),remark=line.slice(split+separator),number=index+1;
   if(split<1||!/^\w{1,64}$/.test(account)||[...remark].length>80||/[\u0000-\u001f\u007f]/.test(remark)){
    errors.push('第 '+number+' 行格式无效');continue;
   }
   const key=account.toLowerCase();
   if(seen.has(key)){errors.push('第 '+number+' 行与第 '+seen.get(key)+' 行账号重复');continue;}
   seen.set(key,number);rows.push({account,remark});
  }
  if(errors.length)throw Error(errors.slice(0,8).join('；')+(errors.length>8?'；另有 '+(errors.length-8)+' 处错误':'')+'。请按“账号-备注”填写，账号只含字母、数字、下划线，备注最多 80 字符。');
  if(!rows.length)throw Error('请粘贴账号或读取 TXT 文件，每行一个“账号-备注”');
  if(rows.length>500)throw Error('每次最多导入 500 个账号，请分批导入');
  return rows;
 }
 async function readText(file){
  if(!file||!file.name.toLowerCase().endsWith('.txt')||file.size>limit)throw Error('请选择不超过 64 KB 的 TXT 文件');
  const bytes=new Uint8Array(await file.arrayBuffer());
  const encoding=bytes[0]===255&&bytes[1]===254?'utf-16le':bytes[0]===254&&bytes[1]===255?'utf-16be':'utf-8';
  try{return new TextDecoder(encoding,{fatal:true}).decode(bytes);}catch{throw Error('无法识别文本编码，请将 TXT 另存为 UTF-8 或带 BOM 的 UTF-16');}
 }
 return {parse,readText};
})();

if(typeof document!=='undefined')(()=>{
 const dialog=document.createElement('dialog');dialog.id='accountsDialog';dialog.setAttribute('aria-labelledby','accountsTitle');
 const accountIcon=(name,fallback)=>icon(iconPaths[name]?name:fallback);
 dialog.innerHTML=`<div class="section-title"><div><h2 id="accountsTitle">Steam 账号管理</h2></div><div class="account-header-actions"><button id="openAccountNetwork" type="button" disabled title="本地运行器无需代理">代理与节点</button><button id="openAccountImport" type="button">导入账号</button><button id="refreshAccounts" type="button">刷新</button><button id="closeAccounts" type="button">关闭</button></div></div>
 <p id="accountsStatus" class="hint" role="status" aria-live="polite"></p>
 <div class="account-toolbar-row">
  <div class="search-field">${icon('search')}<input id="accountSearch" type="search" placeholder="搜索账号、备注或 SteamID" aria-label="搜索账号" autocomplete="off"></div>
  <div class="account-segments" role="group" aria-label="筛选连接状态">
   <button type="button" data-account-filter="all" aria-controls="accountRows" aria-pressed="true" class="is-active">全部 <span class="account-filter-count">—</span></button>
   <button type="button" data-account-filter="attention" aria-controls="accountRows" aria-pressed="false">需关注 <span class="account-filter-count">—</span></button>
   <button type="button" data-account-filter="offline" aria-controls="accountRows" aria-pressed="false">未连接 <span class="account-filter-count">—</span></button>
   <button type="button" data-account-filter="connected" aria-controls="accountRows" aria-pressed="false">已连接 <span class="account-filter-count">—</span></button>
  </div>
  <select id="accountFilter" aria-label="筛选连接状态" hidden><option value="all">全部状态</option><option value="connected">已连接</option><option value="attention">需要关注</option><option value="offline">未连接</option></select>
  <div class="account-batch-actions">
   <label><input id="selectAllAccounts" type="checkbox">全选</label>
   <span id="accountSelectedCount" class="hint">已选 0</span>
   <button id="clearAccountSelection" type="button" class="quiet" hidden>清除</button>
   <button id="removeAccounts" class="danger" type="button" disabled>删除勾选</button>
   <span id="accountQueue" class="hint" hidden></span>
  </div>
 </div>
 <div class="account-table"><table><thead><tr><th></th><th>账号 / SteamID</th><th>账号备注</th><th>连接状态</th><th class="num">Steam 余额</th><th>Steam 库存</th><th>操作</th></tr></thead><tbody id="accountRows"></tbody></table></div>
 <p id="accountsEmpty" class="empty">尚未导入账号。点击右上方“导入账号”开始。</p>
 <footer class="list-footer" id="accountPaginationFooter">
  <p class="footnote">点击账号查看详情 · / 搜索 · Esc 收起</p>
  <div class="pagination">
   <span id="accountPageSummary">共 0 个账号</span>
   <select id="accountPageSize" aria-label="每页账号数"><option value="25">25 / 页</option><option value="50" selected>50 / 页</option><option value="100">100 / 页</option></select>
   <button id="accountPrevPage" type="button" aria-label="上一页">${icon('chevronLeft')}</button>
   <div id="accountPageNumbers"></div>
   <button id="accountNextPage" type="button" aria-label="下一页">${icon('chevronRight')}</button>
  </div>
 </footer>`;
 document.body.append(dialog);
 const overview=document.createElement('section');overview.className='account-overview';overview.setAttribute('aria-label','账号状态概览');
 const overviewStats=[['all','Steam 账号总数','user','user','accent'],['connected','已连接账号','link','steam','success'],['attention','需要关注','warning','warning','error'],['offline','未连接账号','unlink','power','idle']];
 overview.innerHTML=overviewStats.map(([filter,label,name,fallback,tone])=>`<button type="button" class="overview-stat${filter==='all'?' is-active':''}" data-account-filter="${filter}" data-account-overview="${filter}" data-tone="${tone}" aria-controls="accountRows" aria-pressed="${filter==='all'}"><span class="overview-stat-icon">${accountIcon(name,fallback)}</span><span class="overview-stat-copy"><strong class="overview-stat-value">—</strong><span class="overview-stat-label">${label}</span></span></button>`).join('');
 dialog.querySelector('.account-toolbar-row').before(overview);
 let lastNetworkEnabled=false,accountPage=1;
 function syncNetworkButton(networkEnabled){
  if(typeof networkEnabled==='boolean')lastNetworkEnabled=networkEnabled;
  const btn=$('openAccountNetwork');
  if(!btn)return;
  const enabled=lastNetworkEnabled===true||!!window.A3LivePool?.isActive?.();
  btn.disabled=!enabled;
  btn.title=enabled?'管理代理与节点':'本地运行器无需代理';
 }
 window.addEventListener('a3-pool-state',()=>syncNetworkButton());
 setTimeout(()=>syncNetworkButton(),0);
 const filterSegments=dialog.querySelector('.account-segments');
 const applyAccountFilter=filter=>{
  if(!filter)return;
  $('accountFilter').value=filter;
  accountPage=1;
  renderAccounts();
 };
 overview.addEventListener('click',e=>{const button=e.target.closest('[data-account-filter],[data-account-overview]');if(button)applyAccountFilter(button.dataset.accountFilter||button.dataset.accountOverview);});
 filterSegments.addEventListener('click',e=>{const button=e.target.closest('[data-account-filter]');if(button)applyAccountFilter(button.dataset.accountFilter);});
 for(const [id,name,fallback] of [['openAccountImport','upload','plus'],['refreshAccounts','refresh','refresh'],['removeAccounts','trash','trash']])$(id)?.insertAdjacentHTML('afterbegin',accountIcon(name,fallback));
 const accountLayout=document.createElement('div');accountLayout.className='account-layout';
 const accountTablePanel=document.createElement('div');accountTablePanel.className='account-table-panel';
 const accountBody=[...dialog.children].filter(node=>!node.classList.contains('section-title'));
 accountBody[0].before(accountLayout);accountLayout.append(accountTablePanel);accountTablePanel.append(...accountBody);
 const accountListSurface=document.createElement('div');accountListSurface.className='account-list-surface';
 accountListSurface.append(...[...accountTablePanel.children].filter(node=>node!==overview));accountTablePanel.append(accountListSurface);
 const accountInspector=document.createElement('aside');accountInspector.id='accountInspector';accountInspector.className='account-inspector';accountInspector.hidden=true;accountInspector.setAttribute('aria-labelledby','accountInspectorTitle');accountLayout.append(accountInspector);
 dialog.querySelector('.account-table').insertAdjacentHTML('beforebegin',`<section id="accountVerificationPanel" class="account-verification" hidden aria-labelledby="accountVerificationTitle">
 <h3 id="accountVerificationTitle">完成 Steam 验证</h3><p id="accountVerificationAccount"></p><p id="accountVerificationMessage" class="hint" role="status" aria-live="polite"></p>
 <form id="accountVerificationForm" autocomplete="off"><label class="field" id="accountVerificationCodeField">Steam 验证码<input id="accountVerificationCode" type="text" minlength="5" maxlength="5" pattern="[A-Za-z0-9]{5}" autocomplete="off" autocapitalize="characters" spellcheck="false" required aria-describedby="accountVerificationMessage"></label>
 <div class="save-actions"><button id="retryAccountVerification" class="primary" type="button">用 MAFile 重新验证</button><button id="submitAccountVerification" type="submit">提交验证码</button><button id="phoneAccountVerification" type="button">尝试手机确认</button><button id="cancelAccountVerification" type="button">取消本次验证</button><button id="hideAccountVerification" type="button">收起</button></div></form></section>`);
 const importDialog=document.createElement('dialog');importDialog.id='accountImportDialog';importDialog.setAttribute('aria-labelledby','accountImportTitle');
 importDialog.innerHTML=` <div class="section-title"><div><h2 id="accountImportTitle">导入账号</h2><p>支持 TXT、直接粘贴和 JSON 文件</p></div><button id="closeAccountImport" type="button">关闭</button></div>
 <form id="accountImportForm" autocomplete="off">
 <fieldset id="accountImportFields">
 <div class="account-import-modes" role="group" aria-label="导入方式"><button id="accountTextMode" type="button" aria-pressed="true">TXT / 粘贴</button><button id="accountExcelMode" type="button" aria-pressed="false">JSON 文件</button></div>
 <div id="accountTextPanel">
 <p id="accountTextHelp" class="hint">每行一个「账号-备注」（按首个短横线分隔，最多 500 个，仅存本机）。</p>
 <label class="field account-text-file">读取 TXT 文件（可选，最多 64 KB）<input type="file" id="accountTextFile" accept=".txt,text/plain"></label>
 <label class="field">账号和备注<textarea id="accountImportText" rows="4" maxlength="65536" autocomplete="off" autocapitalize="off" spellcheck="false" aria-describedby="accountTextHelp accountTextSummary" placeholder="account01-本地备注&#10;account02-"></textarea></label>
 <p id="accountTextSummary" class="hint" role="status" aria-live="polite"></p>
 </div>
 <div id="accountWorkbookPanel" hidden><p class="hint">JSON 数组含 account 与可选 remark 字段，最多 64 KB / 500 个，仅存本机。</p><label class="field">账号表（.json）<input type="file" id="accountWorkbook" accept=".json,application/json"></label></div>
 <label class="account-import-new"><input id="accountImportNew" type="checkbox" checked>仅导入新增账号，保留已有账号设置</label>
 <p id="accountImportStatus" class="hint" role="status" aria-live="polite"></p>
 </fieldset>
 <div class="save-actions"><button class="primary" id="importAccounts" type="submit">导入账号</button><button id="clearAccountImport" type="reset">清空</button></div>
 </form>
`;
 document.body.append(importDialog);
 let timer=null,polling=null,generation=0,list=[],checked=new Set(),importing=false,inspectedAccount=null,accountInspectorOpen=false;
 const status=(text,error=false)=>{$('accountsStatus').textContent=text;$('accountsStatus').classList.toggle('error',error);};
 function showConnectResult(result,ids){
  if(!Array.isArray(result?.results)){status('已加入连接队列');return;}
  const counts={existing:0,'game-connecting':0,queued:0,blocked:0},byId=new Map(result.results.map(row=>[row.id,row.status]));
  let unread=0;
  for(const id of ids){const outcome=byId.get(id);if(Object.hasOwn(counts,outcome))counts[outcome]++;else unread++;}
  const labels={existing:'已使用现有连接','game-connecting':'等待游戏连接',queued:'已加入 Steam 连接队列'};
  const lines=Object.entries(labels).filter(([key])=>counts[key]>0).map(([key,label])=>label+' '+counts[key]+' 个');
  const warnings=[counts.blocked?'未发起连接 '+counts.blocked+' 个':null,unread?'未读回连接结果 '+unread+' 个':null].filter(Boolean);
  status(lines.join(' · '));
  if(warnings.length){
   const warning=document.createElement('span');warning.className='error';warning.textContent=warnings.join(' · ');
   $('accountsStatus').append(lines.length?' · ':'',warning);
  }
 }
 const balance=r=>r.walletCurrency==null?'—':window.marketCurrency.money(r.balanceMinor??r.balanceFen,r.walletCurrency);
 const delayedMinor=r=>{const raw=r.delayedBalanceMinor??r.delayedBalanceFen;return Number.isSafeInteger(raw)&&raw>0?raw:null;};
 const delayedTag=r=>{if(r.walletCurrency==null)return '';const d=delayedMinor(r);return d==null?'':`<span class="wallet-delayed-tag" title="Steam 待处理钱包余额（资金暂扣中，解除后自动转入可用余额）">待处理 ${esc(window.marketCurrency.money(d,r.walletCurrency))}</span>`;};
 const readTime=value=>{if(!value)return '<small class="account-read-time">未读取</small>';const date=new Date(value),today=new Date(),short=(date.toDateString()===today.toDateString()?'':date.toLocaleDateString('zh-CN',{month:'2-digit',day:'2-digit'})+' ')+date.toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit'});return `<small class="account-read-time" title="${esc(date.toLocaleString())}">${esc(short)}</small>`;};
 const accountActionIcons={verify:['warning','warning'],connect:['link','steam'],inventory:['database','box'],market:['cart','steam'],disconnect:['unlink','power'],remove:['trash','trash']};
 const attention=r=>['需要处理','连接异常','等待验证'].includes(r.status);
 const batchDialog=document.createElement('dialog');batchDialog.id='accountBatchDialog';batchDialog.setAttribute('aria-labelledby','accountBatchTitle');
 batchDialog.innerHTML=`<div class="section-title"><h2 id="accountBatchTitle">核对批量操作</h2><button id="cancelAccountBatch" type="button">取消</button></div><p id="accountBatchSummary"></p><p id="accountBatchHint" class="hint"></p><div id="accountBatchResults" class="account-batch-results"></div><p id="accountBatchStatus" class="hint" role="status" aria-live="polite"></p><div class="save-actions"><button id="confirmAccountBatch" class="danger" type="button">确认执行</button></div>`;
 document.body.append(batchDialog);
 let batchBusy=false,batchPlan=null;
 function openAccountBatch(action){
  if(batchBusy||importing||!checked.size)return;
  const targets=list.filter(r=>checked.has(r.steamid)).map(r=>({id:r.steamid,account:r.account})),visible=new Set(visibleAccounts().map(r=>r.steamid)),outside=targets.filter(r=>!visible.has(r.id)).length;
  batchPlan={action,targets};const verb=action==='remove'?'删除':'断开';
  $('accountBatchTitle').textContent='批量'+verb+'账号';$('accountBatchSummary').textContent='将'+verb+' '+targets.length+' 个已勾选账号'+(outside?'（其中 '+outside+' 个在当前筛选结果之外）':'')+'。请核对以下名单。';
  $('accountBatchHint').textContent=action==='remove'?'删除本机账号库中的凭据和绑定，原始导入文件保留。进行中的账号任务不会被强制中断；失败项将保留勾选。':'断开 Steam 连接并关闭这些账号的自动恢复，不等同于关闭游戏或暂停挂机。进行中的账号任务不会被强制中断；失败项将保留勾选。';
  $('accountBatchResults').innerHTML=targets.map(r=>`<div data-batch-id="${esc(r.id)}"><strong>${esc(r.account)}</strong><span data-batch-result>待确认</span></div>`).join('');
  $('accountBatchStatus').textContent='尚未执行';$('cancelAccountBatch').textContent='取消';$('confirmAccountBatch').hidden=false;$('confirmAccountBatch').disabled=false;$('confirmAccountBatch').textContent='确认'+verb+' '+targets.length+' 个账号';batchDialog.showModal();
 }
 $('removeAccounts').onclick=()=>openAccountBatch('remove');
 $('cancelAccountBatch').onclick=()=>{if(!batchBusy)batchDialog.close();};batchDialog.addEventListener('cancel',e=>{if(batchBusy)e.preventDefault();});batchDialog.addEventListener('close',()=>batchPlan=null);
 $('confirmAccountBatch').onclick=async()=>{
  if(batchBusy||!batchPlan)return;const plan=batchPlan;batchBusy=true;selection();$('confirmAccountBatch').disabled=true;$('cancelAccountBatch').disabled=true;
  let done=0,failed=0;
  try{
   for(const target of plan.targets){
    const result=$('accountBatchResults').querySelector(`[data-batch-id="${target.id}"] [data-batch-result]`);result.textContent='正在处理…';
    try{
     const row=list.find(r=>r.steamid===target.id);if(!row)throw Error('账号列表已变化，请刷新核对');
     if(row.queued||['正在连接','正在读取库存'].includes(row.status))throw Error('账号任务进行中，请完成后重试');
     await api('accounts-'+plan.action,{id:target.id});done++;checked.delete(target.id);result.textContent=plan.action==='remove'?'已删除本机账号':'已断开，自动恢复已关闭';result.dataset.state='success';
    }catch(error){failed++;result.textContent='未完成：'+error.message;result.dataset.state='error';}
    $('accountBatchStatus').textContent='已处理 '+(done+failed)+' / '+plan.targets.length+' · 成功 '+done+' · 失败 '+failed;
   }
   status('批量操作完成：成功 '+done+'，失败 '+failed+(failed?'。失败项已保留勾选，请查看逐账号原因。':'。'),failed>0);signature='';
   try{await refresh();}catch(error){status('批量操作已结束，但列表刷新失败：'+error.message,true);}
  }finally{batchBusy=false;selection();$('cancelAccountBatch').disabled=false;$('cancelAccountBatch').textContent='关闭结果';$('confirmAccountBatch').hidden=true;}
 };

 let verificationAccount=null,verificationId=null,verificationSubmitting=false,verificationRegenerating=false;
 function verificationPanel(){
  const row=list.find(r=>r.steamid===verificationAccount),challenge=row?.verification,panel=$('accountVerificationPanel');
  if(!challenge){panel.hidden=true;$('accountVerificationCode').value='';verificationAccount=verificationId=null;return;}
  const changed=verificationId!==challenge.id;verificationId=challenge.id;panel.hidden=false;
  $('accountVerificationAccount').textContent=row.account;
  const phone=challenge.type==='device-confirmation';
  $('accountVerificationMessage').textContent=phone?'打开 Steam 手机应用，允许本次登录。中控正在等待确认，确认后会自动继续。':(challenge.previousIncorrect?'Steam 未接受上次验证码。 ':'')+(challenge.type==='email-code'?'输入 Steam 发到此账号邮箱的 5 位验证码。':'中控已尝试用 MAFile 生成令牌码，无需收短信或邮件。可重新校准时间并验证，或输入当前 Steam 令牌码。若仍被拒绝，请核对并重新导入此账号当前有效的 MAFile。');
  $('accountVerificationCodeField').hidden=phone;$('accountVerificationCode').disabled=phone||verificationSubmitting;$('submitAccountVerification').hidden=phone;$('submitAccountVerification').disabled=verificationSubmitting;
  $('cancelAccountVerification').disabled=verificationSubmitting&&!verificationRegenerating;
  $('phoneAccountVerification').hidden=challenge.type!=='device-code';$('phoneAccountVerification').disabled=verificationSubmitting;
  $('retryAccountVerification').hidden=challenge.type!=='device-code';$('retryAccountVerification').disabled=verificationSubmitting;
  if(changed){$('accountVerificationCode').value='';if(!phone)$('accountVerificationCode').focus();}
 }
 function openVerification(id){verificationAccount=id;verificationId=null;verificationPanel();$('accountVerificationPanel').scrollIntoView({block:'nearest'});}
 function visibleAccounts(){const query=$('accountSearch').value.trim().toLowerCase(),filter=$('accountFilter').value;return list.filter(r=>[r.account,r.box,r.steamid].some(v=>String(v||'').toLowerCase().includes(query))&&(filter==='all'||filter==='connected'&&r.connected||filter==='attention'&&attention(r)||filter==='offline'&&!r.connected));}
 function renderAccountOverview(){
  const counts={all:list.length,connected:list.filter(r=>r.connected).length,attention:list.filter(attention).length,offline:list.filter(r=>!r.connected).length};
  const currentFilter=$('accountFilter').value;
  for(const button of overview.querySelectorAll('[data-account-overview]')){
   const filter=button.dataset.accountOverview,active=currentFilter===filter,valEl=button.querySelector('.overview-stat-value');
   valEl.textContent=counts[filter];
   button.setAttribute('aria-pressed',String(active));
   button.classList.toggle('is-active',active);
   const warn=filter==='attention'&&counts.attention>0;
   button.classList.toggle('has-warn',warn);
   valEl.classList.toggle('has-warn',warn);
  }
  for(const button of filterSegments.querySelectorAll('[data-account-filter]')){
   const filter=button.dataset.accountFilter,active=currentFilter===filter;
   button.querySelector('.account-filter-count').textContent=counts[filter];
   button.setAttribute('aria-pressed',String(active));
   button.classList.toggle('is-active',active);
  }
 }
 function closeAccountMenus(){
  for(const details of dialog.querySelectorAll('.account-more[open]')){const menu=details.querySelector('.account-more-menu');if(menu?.matches(':popover-open'))menu.hidePopover();if(menu){menu.hidden=true;menu.style.display='none';}details.open=false;details.querySelector('summary').setAttribute('aria-expanded','false');}
 }
 function positionAccountMenu(details){
  const menu=details.querySelector('.account-more-menu'),rect=details.querySelector('summary').getBoundingClientRect(),size=menu.getBoundingClientRect(),gap=8;
  const left=Math.max(gap,Math.min(rect.right-size.width,innerWidth-size.width-gap)),below=rect.bottom+6,top=Math.max(gap,Math.min(below+size.height<=innerHeight-gap?below:rect.top-size.height-6,innerHeight-size.height-gap));
  menu.style.left=left+'px';menu.style.top=top+'px';
 }
 function openAccountMenu(details){
  closeAccountMenus();if(!details)return;
  const menu=details.querySelector('.account-more-menu'),anchor=details.querySelector('summary'),gap=8;
  details.open=true;anchor.setAttribute('aria-expanded','true');menu.hidden=false;
  Object.assign(menu.style,{display:'grid',position:'fixed',inset:'auto',margin:'0',width:Math.min(176,innerWidth-gap*2)+'px',maxWidth:'calc(100vw - 16px)',maxHeight:'calc(100dvh - 16px)',overflowY:'auto',left:'0px',top:'0px'});
  menu.showPopover();positionAccountMenu(details);
 }
 function renderAccountInspector(){
  const visible=visibleAccounts(),row=visible.find(r=>r.steamid===inspectedAccount)||(accountInspectorOpen?visible[0]:null);
  if(row)inspectedAccount=row.steamid;
  const shown=accountInspectorOpen&&!!row;
  accountInspector.hidden=!shown;accountLayout.classList.toggle('inspector-open',shown);
  for(const tr of $('accountRows').querySelectorAll('[data-account-row]')){
   const active=shown&&tr.dataset.accountRow===inspectedAccount;
   tr.classList.toggle('is-inspected',active);
   tr.classList.toggle('selected-row',active);
  }
  for(const button of $('accountRows').querySelectorAll('[data-account-inspect]'))button.setAttribute('aria-pressed',String(shown&&button.dataset.accountInspect===inspectedAccount));
  if(!shown)return;
  const at=value=>value?new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'未读取';
  const walletKnown=row.walletCurrency!=null&&((row.balanceMinor??row.balanceFen)!=null||delayedMinor(row)!=null);
  const connTone=attention(row)?'error':row.connected?'success':'warning';
  const metric=(lbl,val,glyph)=>`<div class="inspector-metric"><span class="inspector-metric-icon">${accountIcon(glyph,'info')}</span><div class="inspector-metric-copy"><small>${esc(lbl)}</small><strong title="${esc(val)}">${esc(val)}</strong></div></div>`;
  accountInspector.innerHTML=`
   <div class="inspector-header">
    <h2 id="accountInspectorTitle">账号详情</h2>
    <button type="button" id="closeAccountInspector" class="inspector-close-btn" aria-label="收起账号详情" title="收起详情">×</button>
   </div>
   <div class="inspector-identity">
    <span class="inspector-avatar">${accountIcon('user','user')}</span>
    <div>
     <strong class="inspector-name">${esc(row.account)}</strong>
     <small>${esc(row.steamid)}</small>
    </div>
   </div>
   <div class="inspector-content">
    <section class="inspector-card">
     <h3 class="inspector-card-heading">${icon('pulse')}<span>连接与会话</span></h3>
     <div class="inspector-status-grid">
      <div class="inspector-status" data-tone="${connTone}">
       <span class="inspector-status-icon">${accountIcon('link','steam')}</span>
       <div class="inspector-status-copy"><strong>${esc(row.status)}</strong><span class="inspector-status-note">${row.autoConnect?'自动恢复已开启':'自动恢复已关闭'}</span></div>
      </div>
      <div class="inspector-status" data-tone="${walletKnown?'accent':''}">
       <span class="inspector-status-icon">${accountIcon('wallet','box')}</span>
       <div class="inspector-status-copy"><strong>${esc(walletKnown?balance(row):'余额未读取')}</strong>${delayedTag(row)}<span class="inspector-status-note">${esc(at(row.walletCheckedAt))}</span></div>
      </div>
     </div>
     ${row.message?`<p class="error" style="margin-top:8px;">${esc(row.message)}</p>`:''}
    </section>
    <section class="inspector-card">
     <h3 class="inspector-card-heading">${icon('chart')}<span>资产与网络</span></h3>
     <div class="inspector-metrics">
      ${metric('备注 / 出口',row.box||'未填写','layers')}
      ${metric('最近连接',row.lastConnected?at(row.lastConnected):'尚未记录','clock')}
      ${metric('Steam 库存',row.inventory==null?'未读取':row.inventory+' 项','database')}
      ${metric('可售物品',row.marketable==null?'未读取':row.marketable+' 项','cart')}
     </div>
    </section>
   </div>`;
  $('closeAccountInspector').onclick=()=>{accountInspectorOpen=false;renderAccountInspector();};
 }
 function selection(){
  renderAccountOverview();
  const visible=visibleAccounts(),ids=visible.map(r=>r.steamid),outside=[...checked].filter(id=>!ids.includes(id)).length;
  $('accountSelectedCount').textContent='已选 '+checked.size+(outside?' · 筛选外 '+outside:'');
  $('selectAllAccounts').checked=ids.length>0&&ids.every(id=>checked.has(id));
  $('selectAllAccounts').indeterminate=ids.some(id=>checked.has(id))&&!$('selectAllAccounts').checked;
  $('removeAccounts').disabled=!checked.size||importing||batchBusy;
  $('clearAccountSelection').hidden=!checked.size;
 }
 function renderAccountPagination(filtered){
  const size=Number($('accountPageSize')?.value)||50,pages=Math.max(1,Math.ceil(filtered.length/size));
  accountPage=Math.min(Math.max(1,accountPage),pages);
  if($('accountPageSummary'))$('accountPageSummary').textContent=(filtered.length===list.length?'共 '+list.length:'筛选 '+filtered.length+' / '+list.length)+' 个账号';
  if($('accountPrevPage'))$('accountPrevPage').disabled=accountPage===1;
  if($('accountNextPage'))$('accountNextPage').disabled=accountPage===pages;
  const nums=[...new Set([1,accountPage-1,accountPage,accountPage+1,pages])].filter(p=>p>=1&&p<=pages).sort((a,b)=>a-b);
  if($('accountPageNumbers'))$('accountPageNumbers').innerHTML=nums.map((p,i)=>(i&&p-nums[i-1]>1?'<span class="page-ellipsis">…</span>':'')+'<button type="button" data-account-page="'+p+'" aria-label="第 '+p+' 页" '+(p===accountPage?'aria-current="page"':'')+'>'+p+'</button>').join('');
  return filtered.slice((accountPage-1)*size,accountPage*size);
 }
 const accountRowMarkup=new WeakMap();
 function accountRow(r){
  const selected=checked.has(r.steamid),prior=accountRowMarkup.get(r);
  if(prior?.selected===selected)return prior.item;
  const statusCls=r.status==='等待验证'?'attention':attention(r)?'error':r.connected?'quiet':'';
  const showRecovery=!r.autoConnect||attention(r);
  const walletEmpty=r.walletCurrency==null&&!r.walletCheckedAt;
  const walletCell=walletEmpty?'<span class="hint">—</span>':`<div class="wallet-balance-cell"><strong>${esc(balance(r))}</strong>${delayedTag(r)}</div>${r.walletCheckedAt?readTime(r.walletCheckedAt):''}`;
  const invCell=r.inventory==null?`<span class="hint"${r.inventoryAt?` title="最近读取 ${esc(new Date(r.inventoryAt).toLocaleString())}"`:''}>—</span>`:`${esc(r.inventory)} 项${r.marketable!=null?' / 可售 '+esc(r.marketable)+' 项':''}${r.inventoryAt?readTime(r.inventoryAt):''}`;
  const remarkText=r.box||'';
  const html=`<tr data-account-row="${esc(r.steamid)}"><td class="account-check"><input type="checkbox" data-account-check="${esc(r.steamid)}" aria-label="选择账号 ${esc(r.account)}" ${selected?'checked':''}></td><td class="account-identity" data-label="账号"><button type="button" class="account-inspect" data-account-inspect="${esc(r.steamid)}" aria-controls="accountInspector" aria-pressed="false" title="查看账号详情"><strong>${esc(r.account)}</strong></button><small>${esc(r.steamid)}</small></td><td data-label="备注" title="${esc(remarkText)}"><span class="account-remark-text">${remarkText?esc(remarkText):'<span class="hint">—</span>'}</span></td><td data-label="连接状态"><span class="pill ${statusCls}">${esc(r.status)}</span>${showRecovery?`<small class="account-recovery-note">${r.autoConnect?'自动恢复已开启':'自动恢复已关闭'}</small>`:''}${r.message?'<small class="error">'+esc(r.message)+'</small>':''}</td><td class="num" data-label="Steam 余额">${walletCell}</td><td data-label="Steam 库存">${invCell}</td><td class="account-actions" data-label="操作"><div class="account-action-group">${[...(r.verification?[['verify','完成验证']]:[]),...(!r.connected?[['connect','连接 Steam']]:[]),['inventory','读取库存'],['market','前往市场']].map(([action,label])=>`<button data-account-id="${esc(r.steamid)}" data-account-action="${action}" title="${action==='inventory'&&r.connected&&r.marketReady===false?'市场会话尚未就绪，可在市场页按需读取':label}" ${((action==='connect')||action!=='verify'&&((action==='inventory'&&r.marketReady===false||['inventory','market'].includes(action)&&!r.connected)||r.queued||r.verification||['正在连接','正在读取库存'].includes(r.status)))?'disabled':''}>${accountIcon(...accountActionIcons[action])}${label}</button>`).join('')}<details class="account-more" data-account-menu="${esc(r.steamid)}"><summary aria-label="${esc(r.account)} 的更多操作" aria-haspopup="true" aria-expanded="false">${icon('more')}<span class="account-more-label">更多</span></summary><div class="account-more-menu" popover="manual" hidden>${[['disconnect','断开'],['remove','删除']].map(([action,label])=>`<button class="${action==='remove'?'danger':''}" data-account-id="${esc(r.steamid)}" data-account-action="${action}" title="${label}" ${action==='disconnect'||r.queued||['正在连接','正在读取库存'].includes(r.status)?'disabled':''}>${accountIcon(...accountActionIcons[action])}${label}</button>`).join('')}</div></details></div></td></tr>`;
  const item={id:r.steamid,html};accountRowMarkup.set(r,{selected,item});return item;
 }
 function patchAccountRows(items){
  const body=$('accountRows'),existing=new Map([...body.children].map(row=>[row.dataset.accountRow,row])),seen=new Set();let index=0;
  for(const item of items){seen.add(item.id);let old=existing.get(item.id);
   if(!old||old.tbhMarkup!==item.html){const temp=document.createElement('tbody');temp.innerHTML=item.html;const next=temp.firstElementChild;
    if(!old){old=next;body.insertBefore(old,body.children[index]||null);}
    else for(let i=0;i<next.children.length;i++){const cell=old.children[i];if(cell.contains(document.activeElement)||cell.querySelector('details[open]'))continue;if(cell.innerHTML!==next.children[i].innerHTML)cell.innerHTML=next.children[i].innerHTML;}
    old.tbhMarkup=old.contains(document.activeElement)||old.querySelector('details[open]')?null:item.html;
   }
   if(body.children[index]!==old)body.insertBefore(old,body.children[index]||null);index++;
  }
  for(const old of [...body.children])if(!seen.has(old.dataset.accountRow))old.remove();
 }
 function renderAccounts(){
  const filtered=visibleAccounts(),pageItems=renderAccountPagination(filtered);
  patchAccountRows(pageItems.map(accountRow));
  $('accountsEmpty').hidden=filtered.length>0;
  $('accountsEmpty').textContent=list.length?'没有符合条件的账号，请调整搜索或筛选。':'尚未导入账号。点击右上方“导入账号”开始。';
  selection();renderAccountInspector();
 }
 function applyAccountView(data,fromStream=false){
   const incoming=Array.isArray(data.accounts)?data.accounts:[];
   if(fromStream&&list.length&&!incoming.length)return;
   const prevById=new Map(list.map(row=>[row.steamid,row]));
   const nextList=incoming.map(r=>{
    const sid=r.steamid||r.steamId||(typeof r.profile==='string'&&r.profile.startsWith('m-')?r.profile.slice(2):'');
    const prev=fromStream?prevById.get(sid):null;
    const base=prev?{...prev,...r}:{...r};
    return {
     ...base,
     steamid:sid,
     account:base.account||prev?.account||sid,
     status:base.status||(base.connected?'已连接':'未连接'),
     box:base.box??base.proxyLabel??prev?.box??'',
    };
   }).filter(r=>!!r.steamid);
   if(fromStream&&list.length&&nextList.length<list.length){
    const mergedMap=new Map(list.map(row=>[row.steamid,row]));
    for(const row of nextList)mergedMap.set(row.steamid,row);
    list=[...mergedMap.values()];
   }else{
    list=nextList;
   }
   verificationPanel();const present=new Set(list.map(row=>row.steamid));checked=new Set([...checked].filter(id=>present.has(id)));
   syncNetworkButton(data.networkEnabled);
   const queued=Number(data.queued??0),queueEl=$('accountQueue');
   if(queueEl){
    const showQueue=queued>0;
    queueEl.hidden=!showQueue;
    queueEl.textContent=showQueue?((data.busy?'正在处理 · ':'')+'等待 '+queued+' 项'):'';
   }
   renderAccounts();
 }
 async function refreshAccounts(current){
   const data=await api('accounts');if(current!==generation||!dialog.open)return;applyAccountView(data,false);
 }
 window.addEventListener('tbh-monitor-change',event=>{if(dialog.open)applyAccountView({accounts:window.TBHUI.getAccounts(),...event.detail.accountStatus},true);});
 const run=fn=>async()=>{try{await fn();}catch(e){status(e.message,true);}};
 function refresh(){if(!dialog.open)return Promise.resolve();if(polling)return polling;const current=generation,request=refreshAccounts(current).catch(error=>{if(current===generation&&dialog.open)throw error;}).finally(()=>{if(polling===request)polling=null;});polling=request;return request;}
 function stopPolling(){generation++;clearInterval(timer);timer=null;polling=null;}
 $('openAccounts').onclick=run(async()=>{stopPolling();const current=generation;const cached=window.TBHUI?.getAccounts?.();if(!list.length&&Array.isArray(cached)&&cached.length)applyAccountView({accounts:cached,...(window.TBHUI?.getAccountStatus?.()||{})},true);if(window.WoGPages)window.WoGPages.open(dialog,'accounts');else if(!dialog.open)dialog.showModal();status('');await refresh();if(current===generation&&dialog.open&&!list.length&&!window.A3LivePool?.isActive?.())openImport();});
 $('openAccountNetwork').onclick=()=>{if(window.accountNetworkUI)window.accountNetworkUI.open(list);};
 $('closeAccounts').onclick=()=>window.WoGPages?window.WoGPages.close(dialog):dialog.close();dialog.addEventListener('close',()=>{stopPolling();$('accountImportForm').reset();verificationAccount=verificationId=null;verificationPanel();});
 $('accountVerificationForm').onsubmit=async e=>{e.preventDefault();if(verificationSubmitting)return;const id=verificationAccount,challengeId=verificationId,code=$('accountVerificationCode').value.trim().toUpperCase();verificationSubmitting=true;verificationPanel();
  try{await api('accounts-verification-submit',{id,challengeId,code});$('accountVerificationCode').value='';status('验证码已提交，正在继续登录');await refresh();}catch(error){$('accountVerificationCode').value='';status(error.message,true);}finally{verificationSubmitting=false;verificationPanel();}
 };
 $('cancelAccountVerification').onclick=run(async()=>{await api('accounts-verification-cancel',{id:verificationAccount,challengeId:verificationId});$('accountVerificationCode').value='';verificationAccount=verificationId=null;verificationPanel();status('已取消本次验证，点击连接可重新开始');await refresh();});
 $('phoneAccountVerification').onclick=run(async()=>{await api('accounts-verification-phone',{id:verificationAccount,challengeId:verificationId});$('accountVerificationCode').value='';status('正在尝试手机确认；若 Steam 不支持此方式，页面会继续要求验证码');await refresh();});
 $('retryAccountVerification').onclick=async()=>{if(verificationSubmitting)return;verificationSubmitting=verificationRegenerating=true;verificationPanel();status('正在校准 Steam 时间，等待下一组令牌码后重试，请稍候');try{await api('accounts-verification-retry',{id:verificationAccount,challengeId:verificationId});status('已使用 MAFile 重新验证，正在继续登录');await refresh();}catch(error){status(error.message,true);}finally{verificationSubmitting=verificationRegenerating=false;verificationPanel();}};
 $('hideAccountVerification').onclick=()=>{verificationAccount=verificationId=null;verificationPanel();};
 $('refreshAccounts').onclick=run(refresh);
 $('accountSearch').oninput=$('accountFilter').onchange=()=>{accountPage=1;renderAccounts();};
 $('accountPageSize').onchange=()=>{accountPage=1;renderAccounts();};
 $('accountPrevPage').onclick=()=>{accountPage--;renderAccounts();};
 $('accountNextPage').onclick=()=>{accountPage++;renderAccounts();};
 $('accountPageNumbers').onclick=e=>{const btn=e.target.closest('[data-account-page]');if(btn){accountPage=Number(btn.dataset.accountPage);renderAccounts();}};
 $('clearAccountSelection').onclick=()=>{checked.clear();renderAccounts();};
 $('selectAllAccounts').onchange=e=>{for(const r of visibleAccounts())e.target.checked?checked.add(r.steamid):checked.delete(r.steamid);dialog.querySelectorAll('[data-account-check]').forEach(el=>{el.checked=checked.has(el.dataset.accountCheck);});selection();};
 $('accountRows').addEventListener('change',e=>{const id=e.target.dataset.accountCheck;if(!id)return;e.target.checked?checked.add(id):checked.delete(id);selection();});
 $('accountRows').addEventListener('click',e=>{const summary=e.target.closest('.account-more > summary');if(summary){e.preventDefault();const details=summary.parentElement;if(details.open)closeAccountMenus();else openAccountMenu(details);}else if(e.target.closest('.account-more-menu [data-account-action]'))closeAccountMenus();});
 document.addEventListener('pointerdown',e=>{const open=dialog.querySelector('.account-more[open]');if(open&&!open.contains(e.target))closeAccountMenus();},true);
 document.addEventListener('keydown',e=>{if(e.key!=='Escape')return;const open=dialog.querySelector('.account-more[open]');if(!open)return;e.preventDefault();e.stopPropagation();const summary=open.querySelector('summary');closeAccountMenus();summary.focus({preventScroll:true});},true);
 document.addEventListener('scroll',e=>{const open=dialog.querySelector('.account-more[open]');if(open&&!e.target.closest?.('.account-more-menu'))positionAccountMenu(open);},true);window.addEventListener('resize',closeAccountMenus);window.addEventListener('workspace-page-change',closeAccountMenus);dialog.addEventListener('close',closeAccountMenus);
 $('accountRows').addEventListener('click',e=>{const button=e.target.closest('[data-account-inspect]'),row=e.target.closest('[data-account-row]');if(button||row&&!e.target.closest('button,input,select,a,details')){inspectedAccount=button?.dataset.accountInspect||row.dataset.accountRow;accountInspectorOpen=true;renderAccountInspector();}});
 $('accountRows').addEventListener('click',e=>{const b=e.target.closest('[data-account-action]');if(!b)return;run(async()=>{
   const id=b.dataset.accountId,action=b.dataset.accountAction,row=list.find(r=>r.steamid===id);
   if(action==='verify'){openVerification(id);return;}
   if(action==='market'){if(window.WoGPages)window.WoGPages.close(dialog);else dialog.close();$('openSteamMarket').click();window.dispatchEvent(new CustomEvent('select-steam-account',{detail:{steamid:id}}));return;}
   if(action==='remove'&&!confirm('删除账号 '+row.account+' 在本中控的本地记录？'))return;
   b.disabled=true;
   try{const result=await api('accounts-'+action,action==='connect'?{ids:[id]}:{id});
    if(action==='connect')showConnectResult(result,[id]);else status(action==='remove'?'已删除本机保存的账号':action==='disconnect'?'已断开，自动恢复已关闭':'已加入处理队列');
    signature='';await refresh();}finally{b.disabled=false;}
 })();});
 let importMode='text',readingText=false,importRevision=0;
 const importStatus=(text,error=false)=>{$('accountImportStatus').textContent=text;$('accountImportStatus').classList.toggle('error',error);};
 function setImportMode(mode){
  importRevision++;readingText=false;$('importAccounts').disabled=importing;
  importMode=mode;$('accountTextPanel').hidden=mode!=='text';$('accountWorkbookPanel').hidden=mode!=='excel';$('accountWorkbook').required=mode==='excel';
  $('accountTextMode').setAttribute('aria-pressed',String(mode==='text'));$('accountExcelMode').setAttribute('aria-pressed',String(mode==='excel'));importStatus('');
 }
 function previewText(){
  const target=$('accountTextSummary'),text=$('accountImportText').value;target.classList.remove('error');
  if(!text.trim()){target.textContent='';return;}
  try{target.textContent='已识别 '+accountImportInput.parse(text).length+' 个账号。';}catch(error){target.textContent=error.message;target.classList.add('error');}
 }
 function importBusy(value){
  importing=value;$('accountImportFields').disabled=value;$('importAccounts').disabled=value||readingText;$('clearAccountImport').disabled=value;$('closeAccountImport').disabled=value;selection();
 }
 function openImport(){
  importDialog.showModal();
 }
 $('openAccountImport').onclick=openImport;
 $('closeAccountImport').onclick=()=>importDialog.close();
 importDialog.addEventListener('cancel',event=>{if(importing)event.preventDefault();});
 importDialog.addEventListener('close',()=>{$('accountImportForm').reset();});
 $('accountImportForm').addEventListener('reset',()=>{importRevision++;readingText=false;setImportMode('text');importStatus('');$('accountTextSummary').textContent='';$('accountTextSummary').classList.remove('error');$('importAccounts').disabled=importing;});
 $('accountTextMode').onclick=()=>setImportMode('text');$('accountExcelMode').onclick=()=>setImportMode('excel');
 $('accountImportText').oninput=()=>{importRevision++;readingText=false;$('importAccounts').disabled=importing;importStatus('');previewText();};
 $('accountTextFile').onchange=async()=>{
  const file=$('accountTextFile').files[0];if(!file)return;const revision=++importRevision;readingText=true;$('importAccounts').disabled=true;importStatus('正在读取 TXT…');
  try{const text=await accountImportInput.readText(file);if(revision!==importRevision)return;$('accountImportText').value=text;previewText();importStatus('TXT 已读取，可在上方编辑后导入。');}
  catch(error){if(revision===importRevision)importStatus(error.message,true);}
  finally{if(revision===importRevision){readingText=false;$('accountTextFile').value='';$('importAccounts').disabled=importing;}}
 };
 $('accountImportForm').onsubmit=async e=>{e.preventDefault();if(importing||readingText)return;try{
   const book=$('accountWorkbook').files[0],onlyNew=$('accountImportNew').checked;
   let rows;
   if(importMode==='text')rows=accountImportInput.parse($('accountImportText').value);
   else{
    if(!book||!book.name.toLowerCase().endsWith('.json')||book.size>65536)throw Error('请选择不超过 64 KB 的 JSON 账号表');
    rows=JSON.parse(await book.text());
   }
   if(!Array.isArray(rows)||!rows.length||rows.length>500)throw Error('每批导入 1 到 500 个本地账号');
   importBusy(true);importStatus('正在保存本地账号…');
   const result=await api(onlyNew?'accounts-import-new':'accounts-import',{rows});
   importDialog.close();status(result.count?'已导入 '+result.count+' 个本地账号':'没有新增账号，已有账号设置已保留');await refresh();
 }catch(error){importStatus(error.message,true);}finally{importBusy(false);}};

})();
