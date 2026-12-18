(()=>{
 const readableProxyLabel=label=>typeof label==='string'?label:'代理';
 const dialog=document.createElement('dialog');dialog.id='accountNetworkDialog';dialog.setAttribute('aria-labelledby','accountNetworkTitle');dialog.innerHTML=`
 <div class="section-title"><div><h2 id="accountNetworkTitle">代理与节点管理</h2><p id="networkModeHint">支持导入 Clash Verge / 订阅链接 / YAML / 手动代理，按账号热切换出口，并启用节点断线自动兜底。</p></div><div class="network-header-actions"><button class="primary" id="discoverLocalProxies" type="button">读取 Clash Verge</button><button id="openClashSubscription" type="button">导入订阅 / YAML</button><button id="openProxyVerification" type="button">验证代理</button><button id="openNetworkFailover" type="button">节点自动兜底</button><button id="closeAccountNetwork" type="button">关闭</button></div></div>
 <details class="disclosure"><summary>手动导入代理 / 批量 JSON</summary><form id="accountProxyForm" autocomplete="off">
 <label class="field">名称<input name="label" required maxlength="80"></label><label class="field">协议<select name="protocol"><option value="http-connect">HTTP CONNECT</option><option value="socks5">SOCKS5</option></select></label>
 <label class="field">入口地址<input name="host" required placeholder="127.0.0.1"></label><label class="field">端口<input name="port" type="number" min="1" max="65535" required></label>
 <label class="field">用户名<input name="username" autocomplete="off"></label><label class="field">密码<input name="password" type="password" autocomplete="new-password"></label><label><input name="fixedExit" type="checkbox" checked>固定出口节点</label><button type="submit">保存代理</button>
 </form><label class="field">批量 JSON 文件<input id="accountProxyFile" type="file" accept=".json"></label><p class="hint">JSON 数组字段：label、protocol、host、port、username、password、fixedExit。认证信息经 Windows DPAPI 加密保存，导入后不会自动连接。</p></details>
 <div class="network-tools">
  <div class="search-field" style="flex:1;min-width:200px;max-width:280px;">${typeof icon==='function'?icon('search'):''}<input id="accountNetworkSearch" type="search" placeholder="搜索账号、SteamID 或出口" aria-label="搜索账号" autocomplete="off"></div>
  <div style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;"><select id="accountNetworkAllocation" aria-label="分配模式"><option value="independent">独立出口（每号独占）</option><option value="shared" selected>允许共享出口</option></select><button id="previewAccountAllocation" type="button">预览均分</button><button id="clearAccountNetwork" type="button">清空预览</button></div>
  <div style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;margin-left:auto;"><select id="accountNetworkCheckProxy" aria-label="检测目标代理"></select><button id="checkAccountProxy" type="button">检测出口与连通</button><button id="removeAccountProxy" class="danger" type="button">删除代理</button></div>
 </div>
 <p id="accountNetworkStatus" class="hint" role="status" aria-live="polite"></p>
 <div class="network-table"><table><thead><tr><th>账号 / 标识</th><th>绑定代理</th><th>观测出口 / 检测时间</th><th>状态</th></tr></thead><tbody id="accountNetworkRows"></tbody></table></div>
 <div class="network-footer"><button class="primary" id="saveAccountNetwork" type="button">保存并热切换</button><label>公共行情出口<select id="accountNetworkPublic"></select></label><button id="saveAccountNetworkPublic" type="button">保存公共出口</button><span class="hint">保存绑定将自动排空受影响账号在途任务、切换出口并恢复原任务与 Steam 会话。</span></div>`;document.body.append(dialog);

 const discovery=document.createElement('dialog');discovery.id='localProxyDiscoveryDialog';discovery.setAttribute('aria-labelledby','localProxyDiscoveryTitle');discovery.innerHTML=`<div class="section-title"><div><h2 id="localProxyDiscoveryTitle">导入并检测 Clash 节点</h2><p>自动读取节点，通过独立隔离 Mihomo 核心双次验证固定出口、游戏与 Steam 连通性。</p></div><button id="closeLocalProxyDiscovery" type="button">关闭</button></div><div class="clash-progress"><strong id="clashReadyCount">正在准备…</strong><span id="clashNodeCount" class="hint"></span></div><p id="clashNodeStatus" class="hint" role="status" aria-live="polite"></p><div class="network-table clash-node-table"><table><thead><tr><th>节点</th><th>观测出口</th><th>检测结果</th></tr></thead><tbody id="clashNodeRows"></tbody></table></div><button id="retryClashTls" type="button" hidden>按订阅 TLS 设置重试</button><p class="hint">检测通过的去重固定出口节点自动加密保存。关闭窗口后后台仍会继续。</p>`;document.body.append(discovery);

 const subscriptionDialog=document.createElement('dialog');subscriptionDialog.id='clashSubscriptionDialog';subscriptionDialog.setAttribute('aria-labelledby','clashSubscriptionTitle');subscriptionDialog.innerHTML=`<div class="section-title"><div><h2 id="clashSubscriptionTitle">导入 Clash 订阅或 YAML</h2><p>粘贴 HTTPS 订阅链接，或直接粘贴/上传 Clash YAML 配置文本，检测通过的节点将加密保存到代理列表。</p></div><button id="closeClashSubscription" type="button">关闭</button></div><form id="clashSubscriptionForm" autocomplete="off"><label class="field">HTTPS 订阅链接（可选）<input id="clashSubscriptionUrl" type="url" maxlength="8192" placeholder="https://…" autocomplete="off" spellcheck="false"></label><label class="field">或粘贴 Clash YAML 配置文本（可选）<textarea id="clashSubscriptionYaml" placeholder="proxies:\n  - name: JP-01\n    type: ..." spellcheck="false"></textarea></label><label class="field">或选择本地 YAML 文件<input id="clashYamlFile" type="file" accept=".yaml,.yml,.txt"></label><p class="hint">支持 12 种常见 Clash 协议（需本机 Mihomo 核心，如 Clash Verge）及直接 HTTP/SOCKS5 节点。链接仅用于本次下载，不持久留存。</p><button class="primary" type="submit">检测并导入</button></form>`;document.body.append(subscriptionDialog);

 const verificationDialog=document.createElement('dialog');verificationDialog.id='proxyVerificationDialog';verificationDialog.setAttribute('aria-labelledby','proxyVerificationTitle');verificationDialog.innerHTML=`<div class="section-title"><div><h2 id="proxyVerificationTitle">验证代理与恢复隔离</h2><p>验证与出口 IP 核对仅更新检测记录，不中断现有账号运行；异常隔离节点须验证通过后自动解除隔离。</p></div><button id="closeProxyVerification" type="button">关闭</button></div><div class="network-tools"><button class="primary" id="verifyAllAccountProxies" type="button">验证全部代理</button><label><input id="automaticProxyVerification" type="checkbox">启用定期验证（每 6 小时）</label><button id="saveProxyVerification" type="button">保存设置</button></div><p class="hint" id="proxyVerificationStatus" role="status" aria-live="polite"></p><div class="network-table"><table><thead><tr><th>代理</th><th>验证结果</th><th>最近检测</th><th>操作</th></tr></thead><tbody id="proxyVerificationRows"></tbody></table></div>`;document.body.append(verificationDialog);

 const exitReviewDialog=document.createElement('dialog');exitReviewDialog.id='proxyExitReviewDialog';exitReviewDialog.setAttribute('aria-labelledby','proxyExitReviewTitle');exitReviewDialog.innerHTML=`<div class="section-title"><div><h2 id="proxyExitReviewTitle">核对出口 IP 变化</h2><p id="proxyExitReviewLabel"></p></div><button id="closeProxyExitReview" type="button">关闭</button></div><dl><dt>原出口 IP</dt><dd id="proxyExitReviewOld"></dd><dt>检测到的新 IP</dt><dd id="proxyExitReviewNew"></dd><dt>绑定账号</dt><dd id="proxyExitReviewCount"></dd></dl><p class="hint">连续两次复检一致后确认更新记录。账号与连接保持运行，不暂停任务。</p><p id="proxyExitReviewStatus" class="hint" role="status" aria-live="polite"></p><div class="network-footer"><button id="recheckProxyExit" type="button">重新检测</button><button class="primary" id="confirmProxyExit" type="button">确认新出口</button></div>`;document.body.append(exitReviewDialog);

 const failoverDialog=document.createElement('dialog');failoverDialog.id='networkFailoverDialog';failoverDialog.setAttribute('aria-labelledby','networkFailoverTitle');failoverDialog.innerHTML=`<div class="section-title"><div><h2 id="networkFailoverTitle">节点互相兜底（自动故障转移）</h2><p>当前代理持续掉线或连续探活失败时，自动将受影响账号热切换至其他健康节点并恢复原任务。</p></div><button id="closeNetworkFailover" type="button">关闭</button></div><label class="failover-enable"><input id="networkFailoverEnabled" type="checkbox">启用断线/故障检测与自动切换</label><p class="hint">10 分钟内 3 轮掉线（30 秒内去重）或连续 3 次探活失败即隔离故障节点；按健康出口负载均分受影响账号，独占号不共享、公共出口不参与。切换前复检目标节点并排空在途操作，单号冷却 10 分钟；隔离节点不自动回切，须手动验证恢复。</p><div class="network-table"><table><thead><tr><th>代理 / 观测出口</th><th>账号数</th><th>可用情况</th></tr></thead><tbody id="networkFailoverPool"></tbody></table></div><p id="networkFailoverStatus" class="hint" role="status" aria-live="polite"></p><div class="failover-history" id="networkFailoverHistory"></div><div class="network-footer"><button class="primary" id="saveNetworkFailover" type="button">保存设置</button><button id="refreshNetworkFailover" type="button">刷新状态</button><span class="hint">容量不足时保留原绑定不强切。</span></div>`;document.body.append(failoverDialog);

 let state,rows=[],viewEpoch=0,verificationPoll,exitReviewTarget,reviewSubmitting=false,clashPoll,clashLastPayload=null,clashStarting=false,bindingSaving=false;
 const status=(message,error=false)=>{$('accountNetworkStatus').textContent=message;$('accountNetworkStatus').classList.toggle('error',error);};
 const failoverStatus=message=>{$('networkFailoverStatus').textContent=message;};
 const clashMessage=message=>{$('clashNodeStatus').textContent=message;};
 const run=fn=>async()=>{try{await fn();}catch(error){status(error.message,true);}};
 const proxyOptions=()=>(state?.proxies||[]).map(p=>`<option value="${esc(p.id)}">${esc(readableProxyLabel(p.label))}${p.quarantine?' · 已隔离':p.ready?'':' · 待验证'}</option>`).join('');

 async function refresh(){
  const epoch=viewEpoch,next=await api('account-network');
  if(epoch!==viewEpoch||!dialog.open)return;
  state=next;
  if(state.configError)status('代理网络配置加载异常（已禁止覆盖写入）：'+state.configError,true);
  if(!rows.length&&Array.isArray(state.accounts)&&state.accounts.length){
   rows=state.accounts.map(a=>({steamid:a.steamId,account:a.profileId||a.steamId}));
  }
  const options=proxyOptions();
  $('accountNetworkCheckProxy').innerHTML='<option value="">选择代理…</option>'+options;
  $('accountNetworkPublic').innerHTML='<option value="blocked">未配置 · 阻止外联</option><option value="direct">普通连接</option>'+options;
  $('accountNetworkPublic').value=state.public?.mode==='proxy'?(state.public.proxyId||'blocked'):(state.public?.mode||'blocked');
  $('accountNetworkRows').innerHTML=rows.map(r=>{
   const n=(state.accounts||[]).find(p=>p.steamId===r.steamid);
   const exitLabel=n?.mode==='direct'?'普通连接':(n?.exit||'待验证');
   const searchKey=`${r.account||''} ${r.steamid||''} ${exitLabel} ${n?.status||''}`.toLowerCase();
   return `<tr data-network-id="${esc(r.steamid)}" data-network-search="${esc(searchKey)}"><td><strong>${esc(r.account)}</strong><small>${esc(r.steamid)}</small></td><td><select data-network-proxy><option value="">未分配（保持原配置）</option><option value="__disable__">停用代理绑定</option><option value="direct">普通连接</option>${options}</select></td><td>${esc(exitLabel)}<small>${n?.checkedAt?esc(new Date(n.checkedAt).toLocaleString()):''}</small></td><td>${esc(n?.status||'未配置')}</td></tr>`;
  }).join('')||'<tr><td colspan="4" class="empty">暂无账号记录，可先导入代理或同步账号。</td></tr>';
  for(const tr of $('accountNetworkRows').rows){
   const sel=tr.querySelector('select');if(!sel)continue;
   const n=(state.accounts||[]).find(p=>p.steamId===tr.dataset.networkId);
   sel.value=n?.enabled?(n.mode==='direct'?'direct':(n.proxyId||'')):'';
  }
  applyNetworkFilter();
 }
 function applyNetworkFilter(){
  const q=($('accountNetworkSearch')?.value||'').trim().toLowerCase();
  const tbody=$('accountNetworkRows');if(!tbody)return;
  const emptyRow=tbody.querySelector('tr[data-network-empty]');
  if(emptyRow)emptyRow.remove();
  const dataRows=[...tbody.querySelectorAll('tr[data-network-id]')];
  let shown=0;
  for(const tr of dataRows){
   const match=!q||(tr.dataset.networkSearch||'').includes(q);
   tr.hidden=!match;
   if(match)shown++;
  }
  if(dataRows.length&&shown===0){
   tbody.insertAdjacentHTML('beforeend','<tr data-network-empty><td colspan="4" class="empty">没有匹配的账号</td></tr>');
  }
 }

 function renderVerification(updateSettings=false){
  const v=state?.verification||{};
  if(updateSettings)$('automaticProxyVerification').checked=v.enabled!==false;
  const proxies=state?.proxies||[];
  $('verifyAllAccountProxies').disabled=!!v.running||!proxies.length;
  $('proxyVerificationStatus').textContent=v.phase||'选择单个代理验证，或点击“验证全部代理”。';
  $('proxyVerificationRows').innerHTML=proxies.map(p=>{
   const result=p.lastVerification,at=result?.at||p.check?.at,changed=result?.status==='changed';
   const desc=changed?'出口 IP 已变化 · 待核对':p.quarantine?'持续故障 · 已隔离（验证通过后恢复）':result?.status==='failed'?'本次验证未通过':p.ready?`已验证 (${p.check?.latencyMs||0}ms)`:'尚未验证';
   return `<tr><td>${esc(readableProxyLabel(p.label))}<small>${esc(p.check?.exit||`${p.host}:${p.port}`)}</small></td><td>${esc(desc)}</td><td>${at?esc(new Date(at).toLocaleString()):'—'}</td><td><button type="button" data-verify-proxy="${esc(p.id)}" ${v.running?'disabled':''}>${changed?'重新检测':p.quarantine?'验证并恢复':'验证'}</button>${changed?` <button type="button" data-review-exit="${esc(p.id)}" ${v.running?'disabled':''}>核对出口</button>`:''}</td></tr>`;
  }).join('')||'<tr><td colspan="4">尚未导入代理</td></tr>';
  if(exitReviewDialog.open)renderExitReview();
  clearTimeout(verificationPoll);
  if(v.running&&(verificationDialog.open||exitReviewDialog.open))verificationPoll=setTimeout(()=>loadVerification(),1500);
 }

 async function loadVerification(updateSettings=false){
  try{
   const value=await api('account-network');
   if(!verificationDialog.open&&!exitReviewDialog.open)return;
   state=value;renderVerification(updateSettings);if(failoverDialog.open)renderFailover();
  }catch(e){$('proxyVerificationStatus').textContent=e.message;}
 }

 async function verifyProxies(proxyIds){
  try{
   $('proxyVerificationStatus').textContent='正在检测代理连通性…';
   const result=await api('account-network-verify',{...(proxyIds?{proxyIds}:{}),approved:true});
   state={...state,verification:result};
   await loadVerification();if(dialog.open)await refresh();
  }catch(e){$('proxyVerificationStatus').textContent=e.message;}
 }

 function renderExitReview(){
  const p=(state?.proxies||[]).find(x=>x.id===exitReviewTarget?.proxyId),v=state?.verification||{};
  if(!p)return;
  if(p.lastVerification?.status==='changed')exitReviewTarget={proxyId:p.id,expectedExit:p.check?.exit,acceptExit:p.lastVerification.observedExit};
  $('proxyExitReviewLabel').textContent=readableProxyLabel(p.label);
  $('proxyExitReviewOld').textContent=exitReviewTarget.expectedExit||'尚未记录';
  $('proxyExitReviewNew').textContent=exitReviewTarget.acceptExit||'尚未记录，请重新检测';
  $('proxyExitReviewCount').textContent=(Number(p.bindings)||0)+' 个';
  $('proxyExitReviewStatus').textContent=reviewSubmitting?'正在双次复检并更新记录…':p.lastVerification?.status!=='changed'?'出口记录已更新。':'核对无误后点击“确认新出口”。';
  $('confirmProxyExit').disabled=!!v.running||reviewSubmitting||!exitReviewTarget.acceptExit||p.lastVerification?.status!=='changed';
  $('recheckProxyExit').disabled=!!v.running||reviewSubmitting;
 }

 function openExitReview(id){
  const p=(state?.proxies||[]).find(x=>x.id===id);if(!p)return;
  exitReviewTarget={proxyId:id,expectedExit:p.check?.exit,acceptExit:p.lastVerification?.observedExit};
  exitReviewDialog.showModal();renderExitReview();
 }

 function renderFailover(){
  const f=state?.failover||{enabled:false,history:[],routes:[]};
  $('networkFailoverEnabled').checked=!!f.enabled;
  const publicExit=state?.public?.mode==='proxy'?(state.proxies||[]).find(row=>row.id===state.public.proxyId)?.check?.exit:null;
  $('networkFailoverPool').innerHTML=(state?.proxies||[]).map(p=>{
   const publicRoute=state?.public?.mode==='proxy'&&(p.id===state.public.proxyId||(!!publicExit&&p.check?.exit===publicExit));
   const changed=p.lastVerification?.status==='changed';
   const desc=changed?'出口 IP 已变化 · 待核对':p.quarantine?`已隔离（${p.quarantine.reason||'故障'}）`:publicRoute?'公共出口 · 不参与均分':p.independentBindings?'独占出口 · 不接收共享账号':(p.ready&&p.fixedExit)?'正常 · 参与互相兜底':'需验证固定出口后参与';
   return `<tr><td>${esc(readableProxyLabel(p.label))}<small>${esc(p.check?.exit||'尚未验证')}</small></td><td>${Number(p.enabledBindings??p.bindings)||0}</td><td>${esc(desc)}${changed?` <button type="button" data-review-exit="${esc(p.id)}">核对出口</button>`:''}</td></tr>`;
  }).join('')||'<tr><td colspan="3">尚未导入代理</td></tr>';
  failoverStatus(f.interrupted?'上次自动切换曾中断。请核对账号状态，取消勾选保存一次后再重新启用。':f.switching?'正在排空在途任务并切换节点…':f.enabled?'已启用断线/故障自动切换与互相兜底':'节点自动兜底已停用');
  const name=id=>readableProxyLabel((state?.proxies||[]).find(p=>p.id===id)?.label||id||'代理');
  $('networkFailoverHistory').innerHTML=[
   ...(f.routes||[]).map(r=>`<p>${esc(name(r.proxyId))}：${esc(r.message)}</p>`),
   ...(f.history||[]).slice(0,8).map(h=>{
    const targets=h.assignments?.length?[...new Set(h.assignments.map(a=>a.to))].map(id=>`${name(id)}（${h.assignments.filter(a=>a.to===id).length}）`).join('、'):name(h.to);
    return `<p>${esc(new Date(h.at).toLocaleString())} · ${esc(name(h.from))} → ${esc(targets)} · ${h.status==='switched'?'已自动切换':'未完成'}${h.resumed?'，原任务已恢复':'，请核对账号'}（${esc(h.reason||'故障')}）</p>`;
   })
  ].join('');
 }

 function renderClash(value){
  const busy=!!(value.running||value.reading||value.importing);
  $('retryClashTls').hidden=busy||!(value.nodes||[]).some(r=>r.requiresInsecureTls&&!r.supported);
  const results=(value.nodes||[]).filter(r=>r.status!=='unchecked').sort((a,b)=>Number(b.status==='standby')-Number(a.status==='standby'));
  $('clashNodeRows').innerHTML=results.map(r=>`<tr><td><strong>${esc(r.label)}</strong><small>${esc(r.protocol||'')}</small></td><td>${esc(r.exit||'—')}</td><td>${esc(r.message||r.status)}</td></tr>`).join('')||'<tr><td colspan="3">正在读取并检测可用代理…</td></tr>';
  $('clashReadyCount').textContent=`${value.ready||0} 个固定出口代理已就绪`;
  $('clashNodeCount').textContent=(value.nodes||[]).length?`共 ${value.nodes.length} 个节点 · 已检 ${value.completed||0}/${value.total||0}`:'正在读取节点…';
  clashMessage((value.phase||'')+(!busy&&value.ready&&!value.backupEnabled?'。可在“节点自动兜底”中启用断线自动切换。':''));
  clearTimeout(clashPoll);
  if(busy)clashPoll=setTimeout(()=>loadClash(),1500);
 }

 async function loadClash(){
  try{
   const value=await api('account-network-clash');
   renderClash(value);
   if(!value.running&&!value.reading&&!value.importing){
    if(dialog.open)await refresh();
    if(failoverDialog.open)renderFailover();
   }
  }catch(e){clashMessage(e.message);}
 }

 async function startClash(payload={}){
  if(clashStarting)return;
  clashStarting=true;clashLastPayload=payload;
  if(!discovery.open)discovery.showModal();
  $('retryClashTls').hidden=true;$('clashReadyCount').textContent='正在准备…';$('clashNodeRows').innerHTML='';$('clashNodeCount').textContent='';
  clashMessage(payload.subscriptionUrl?'正在下载并检测订阅节点…':payload.subscriptionText?'正在解析并检测 Clash YAML 节点…':'正在读取本机 Clash Verge 节点…');
  try{
   renderClash(await api('account-network-clash-auto',{approved:true,...payload}));
  }catch(e){clashMessage(e.message);}
  finally{clashStarting=false;}
 }

 $('openProxyVerification').onclick=()=>{verificationDialog.showModal();$('proxyVerificationStatus').textContent='正在读取代理…';loadVerification(true);};
 $('closeProxyVerification').onclick=()=>verificationDialog.close();
 verificationDialog.addEventListener('close',()=>clearTimeout(verificationPoll));
 $('verifyAllAccountProxies').onclick=()=>verifyProxies();
 $('proxyVerificationRows').onclick=event=>{
  const review=event.target.closest('[data-review-exit]');if(review&&!review.disabled){openExitReview(review.dataset.reviewExit);return;}
  const button=event.target.closest('[data-verify-proxy]');if(button&&!button.disabled)verifyProxies([button.dataset.verifyProxy]);
 };
 $('saveProxyVerification').onclick=async()=>{
  try{await api('account-network-verification-settings',{enabled:$('automaticProxyVerification').checked,intervalMinutes:360});await loadVerification();$('proxyVerificationStatus').textContent='定期验证设置已保存。';}catch(e){$('proxyVerificationStatus').textContent=e.message;}
 };
 $('closeProxyExitReview').onclick=()=>exitReviewDialog.close();
 $('recheckProxyExit').onclick=()=>verifyProxies([exitReviewTarget.proxyId]);
 $('confirmProxyExit').onclick=async()=>{
  reviewSubmitting=true;renderExitReview();
  try{
   await api('account-network-verify',{proxyIds:[exitReviewTarget.proxyId],approved:true,expectedExit:exitReviewTarget.expectedExit,acceptExit:exitReviewTarget.acceptExit});
   reviewSubmitting=false;await loadVerification();if(dialog.open)await refresh();
  }catch(e){reviewSubmitting=false;renderExitReview();$('proxyExitReviewStatus').textContent=e.message;}
 };

 $('openNetworkFailover').onclick=async()=>{failoverDialog.showModal();try{await refresh();renderFailover();}catch(e){failoverStatus(e.message);}};
 $('closeNetworkFailover').onclick=()=>failoverDialog.close();
 $('refreshNetworkFailover').onclick=async()=>{try{await refresh();renderFailover();}catch(e){failoverStatus(e.message);}};
 $('networkFailoverPool').onclick=event=>{const b=event.target.closest('[data-review-exit]');if(b)openExitReview(b.dataset.reviewExit);};
 $('saveNetworkFailover').onclick=async()=>{
  const enabled=$('networkFailoverEnabled').checked;
  try{await api('account-network-failover',{enabled,approved:enabled});await refresh();renderFailover();failoverStatus(enabled?'已保存并启用节点自动兜底':'已保存，节点自动兜底已停用');}catch(e){failoverStatus(e.message);}
 };

 $('discoverLocalProxies').onclick=()=>{if(!discovery.open)startClash({});};
 $('closeLocalProxyDiscovery').onclick=()=>discovery.close();
 $('openClashSubscription').onclick=()=>{if(!subscriptionDialog.open){subscriptionDialog.showModal();$('clashSubscriptionUrl').focus();}};
 const closeSub=()=>{$('clashSubscriptionForm').reset();subscriptionDialog.close();};
 $('closeClashSubscription').onclick=closeSub;
 $('clashYamlFile').onchange=async()=>{
  const file=$('clashYamlFile').files[0];if(!file)return;
  if(file.size>4*1024*1024){status('YAML 文件不能超过 4 MB',true);return;}
  $('clashSubscriptionYaml').value=await file.text();
 };
 $('clashSubscriptionForm').onsubmit=event=>{
  event.preventDefault();
  const url=$('clashSubscriptionUrl').value.trim(),yaml=$('clashSubscriptionYaml').value.trim();
  if(!url&&!yaml){status('请填写 HTTPS 订阅链接或粘贴 Clash YAML 文本',true);return;}
  closeSub();startClash(yaml?{subscriptionText:yaml}:{subscriptionUrl:url});
 };
 $('retryClashTls').onclick=run(async()=>{
  if(!confirm('部分节点开启了 skip-cert-verify。确认仅对本次受信任订阅放行该设置？游戏与 Steam 证书校验仍保留。'))return;
  await startClash({...(clashLastPayload||{}),allowInsecureTls:true});
 });

 $('accountProxyForm').onsubmit=async event=>{
  event.preventDefault();
  await run(async()=>{
   const form=event.target,values=Object.fromEntries(new FormData(form));
   await api('account-network-import',{proxies:[{...values,port:Number(values.port),fixedExit:!!values.fixedExit}]});
   form.reset();status('代理已加密保存，尚未绑定启用。');await refresh();
  })();
 };
 $('accountProxyFile').onchange=run(async()=>{
  const file=$('accountProxyFile').files[0];if(!file||file.size>2*1024*1024)throw Error('选择不超过 2 MB 的代理 JSON 文件');
  const proxies=JSON.parse(await file.text());
  await api('account-network-import',{proxies});$('accountProxyFile').value='';status('批量代理已导入，尚未启用。');await refresh();
 });
 $('previewAccountAllocation').onclick=run(async()=>{
  const data=await api('account-network-preview',{ids:rows.map(r=>r.steamid),allocation:$('accountNetworkAllocation').value});
  for(const b of data.bindings){const tr=[...$('accountNetworkRows').rows].find(x=>x.dataset.networkId===b.steamId);if(tr)tr.querySelector('select').value=b.proxyId;}
  status(`预览完成：可分配 ${data.bindings.filter(b=>b.proxyId).length} / ${data.bindings.length}。点击“保存并热切换”生效。`);
 });
 $('clearAccountNetwork').onclick=()=>{
  if(bindingSaving)return;
  for(const tr of $('accountNetworkRows').rows){const s=tr.querySelector('select');if(s)s.value='';}
  status('分配预览已清空，尚未保存。');
 };
 $('checkAccountProxy').onclick=run(async()=>{
  const proxyId=$('accountNetworkCheckProxy').value;if(!proxyId)throw Error('请先选择一个代理');
  status('正在检测出口 IP、Steam 与游戏后端连通性…');
  const r=await api('account-network-check',{proxyId,approved:true});
  status(`检测通过：出口 ${r.report?.exit||'—'} · 延迟 ${r.report?.latencyMs||0} ms（Steam 与游戏后端均可达）`);
  await refresh();
 });
 $('removeAccountProxy').onclick=run(async()=>{
  const proxyId=$('accountNetworkCheckProxy').value;if(!proxyId)throw Error('请先选择要删除的代理');
  await api('account-network-remove',{proxyId});
  status('代理已删除。');await refresh();
 });
 $('saveAccountNetwork').onclick=run(async()=>{
  if(bindingSaving)return;
  bindingSaving=true;$('saveAccountNetwork').disabled=true;
  status('正在排空受影响账号并热切换代理…');
  try{
   const bindings=[...$('accountNetworkRows').rows].filter(tr=>tr.dataset.networkId).flatMap(tr=>{
    const proxyId=tr.querySelector('select').value;
    if(!proxyId)return [];
    if(proxyId==='__disable__')return [{steamId:tr.dataset.networkId,enabled:false,mode:'proxy',proxyId:'',allocation:$('accountNetworkAllocation').value}];
    return [{steamId:tr.dataset.networkId,enabled:true,mode:proxyId==='direct'?'direct':'proxy',proxyId,allocation:$('accountNetworkAllocation').value}];
   });
   if(!bindings.length){status('未选择需要变更的账号绑定，原有配置已保持不变。');return;}
   const result=await api('account-network-bind',{bindings});
   status(result.binding?.message||'代理绑定已保存。');await refresh();
  }finally{bindingSaving=false;$('saveAccountNetwork').disabled=false;}
 });
 $('saveAccountNetworkPublic').onclick=run(async()=>{
  const value=$('accountNetworkPublic').value;
  await api('account-network-public',['blocked','direct'].includes(value)?{mode:value}:{mode:'proxy',proxyId:value});
  status('公共行情出口策略已保存。');await refresh();
 });

 $('accountNetworkSearch').oninput=applyNetworkFilter;
 $('closeAccountNetwork').onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{viewEpoch++;$('accountProxyForm').reset();$('accountProxyFile').value='';if($('accountNetworkSearch'))$('accountNetworkSearch').value='';});

 async function openWithAccounts(accounts){
  viewEpoch++;rows=Array.isArray(accounts)?accounts:[];
  if(!rows.length){try{const d=await api('accounts');rows=d.accounts||[];}catch{}}
  if(!dialog.open)dialog.showModal();
  status('');await refresh();
 }
 window.accountNetworkUI={label:readableProxyLabel,open:openWithAccounts};
 const sysBtn=document.getElementById('openSystemAccountNetwork');
 if(sysBtn)sysBtn.onclick=()=>openWithAccounts([]);
})();
