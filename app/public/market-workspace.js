(() => {
  const dialog=$('steamMarketDialog'),manual=document.createElement('section');
  manual.id='marketScanPanel';manual.className='market-page';
  for(const node of [...dialog.children].slice(1))manual.append(node);
  const topbar=document.createElement('div');topbar.className='market-topbar';
  const nav=document.createElement('nav');nav.className='market-tabs';nav.setAttribute('aria-label','Steam 市场功能');
  const tabs=[['auto','自动上架','marketAutoTab','marketAutoPanel'],['collection','余额归集','marketCollectionTab','marketCollectionPanel'],['dkoTrade','DO 交易行','marketDkoTradeTab','marketDkoTradePanel'],['listings','在售管理','marketListingsTab','marketListingsPanel'],['inventory','Steam 库存','marketInventoryTab','marketInventoryPanel'],['confirm','市场确认','marketConfirmTab','marketConfirmPanel'],['queue','上架队列','marketQueueTab','marketQueuePanel'],['scan','手动上架','marketScanTab','marketScanPanel'],['records','市场任务记录','marketRecordsTab','marketRecordsPanel']];
  nav.innerHTML=tabs.map(([key,label,id,panel])=>`<button id="${id}" data-market-tab="${key}" aria-controls="${panel}" aria-pressed="false">${label}</button>`).join('');
  const pulse=document.createElement('div');pulse.id='marketTopbarPulse';pulse.className='market-topbar-pulse';pulse.setAttribute('aria-label','市场实时概览');
  pulse.innerHTML=`<button type="button" class="market-pulse-item" data-pulse-tab="listings" title="点击进入在售管理"><span>在售</span><strong id="marketPulseListed">—</strong></button><button type="button" class="market-pulse-item" data-pulse-tab="queue" title="点击进入上架队列"><span>待上架</span><strong id="marketPulsePending">—</strong></button><span class="market-pulse-item is-static" title="当前动态导出门槛"><span>门槛</span><strong id="marketPulseThreshold">—</strong></span><button type="button" class="market-pulse-item" data-pulse-tab="records" title="点击查看市场任务记录"><span>今日成交</span><strong id="marketPulseSold">—</strong></button>`;
  topbar.append(nav,pulse);
  const heading=dialog.querySelector('h2'),context=document.createElement('span');context.id='marketPageContext';context.className='market-page-context';heading.after(context);
  const descriptions={auto:'按账号配置本地售价规则',queue:'查看待上架物品与处理进度',scan:'筛选物品，核对并生成本地售价草稿',confirm:'核对需要确认的市场事项',listings:'读取账号的本地在售快照',inventory:'读取账号精确 Steam 资产',records:'查看当前市场任务与处理记录',collection:'批量采购曼恩钥匙 / 一袋宝石，并在解锁后统一赠送归集',dkoTrade:'仅按你指定的账号与物品手工查价、上架、下架与领款（零自动上架）'};
  dialog.append(topbar);
  for(const [key,,id,panelId] of tabs){const panel=key==='scan'?manual:document.createElement('section');panel.id=panelId;panel.classList.add('market-page');panel.hidden=true;panel.setAttribute('aria-labelledby',id);dialog.append(panel);}
  const recheckBtn=$('recheckMarketSales');if(recheckBtn)recheckBtn.textContent='查看市场任务记录';
  function switchTab(key){if(!tabs.some(t=>t[0]===key))return;dialog.dataset.marketTab=key;context.textContent=descriptions[key];for(const [k,,id,panel]of tabs){$(panel).hidden=k!==key;$(id).setAttribute('aria-pressed',String(k===key));}const active=tabs.find(t=>t[0]===key);if(dialog.open)$(active[2]).scrollIntoView({block:'nearest',inline:'nearest'});window.dispatchEvent(new Event('market-tab-change'));}
  nav.onclick=e=>{const b=e.target.closest('[data-market-tab]');if(b)switchTab(b.dataset.marketTab);};
  pulse.onclick=e=>{const b=e.target.closest('[data-pulse-tab]');if(b)switchTab(b.dataset.pulseTab);};
  function updateMarketPulse(s){
    if(!s||typeof s!=='object')return;
    const mc=window.marketCurrency,tasks=Array.isArray(s.tasks)?s.tasks:[];
    let listed=0,pending=0;
    for(const t of tasks){
      const st=String(t?.status||'').toLowerCase();
      if(st==='listed'||st==='verified_active')listed++;
      else if(st==='waiting_marketable'||st==='registered'||st==='pending'||st==='queued'||st==='pending_hold')pending++;
    }
    const threshFen=Number.isSafeInteger(s.dynamicThreshold?.currentEffectiveMinor)?s.dynamicThreshold.currentEffectiveMinor:(Number.isSafeInteger(s.anchor?.effectiveThresholdFen)?s.anchor.effectiveThresholdFen:null);
    const threshCur=s.anchor?.currency??1;
    let todaySold=0;
    if(Array.isArray(s.salesSummary?.byAccount)){
      for(const a of s.salesSummary.byAccount)todaySold+=Number(a?.todaySoldCount||0);
    }
    const set=(id,val)=>{const el=$(id);if(el)el.textContent=val;};
    set('marketPulseListed',mc?mc.count(listed):String(listed));
    set('marketPulsePending',mc?mc.count(pending):String(pending));
    set('marketPulseThreshold',threshFen!=null&&mc?mc.money(threshFen,threshCur):'—');
    set('marketPulseSold',(mc?mc.count(todaySold):String(todaySold))+' 笔');
  }
  window.addEventListener('market-status-updated',e=>updateMarketPulse(e.detail));
  nav.onkeydown=e=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(e.key))return;const i=tabs.findIndex(t=>t[0]===dialog.dataset.marketTab),next=e.key==='Home'?0:e.key==='End'?tabs.length-1:(i+(e.key==='ArrowRight'?1:tabs.length-1))%tabs.length;e.preventDefault();$(tabs[next][2]).focus();switchTab(tabs[next][0]);};
  $('openSteamMarket').onclick=()=>{if(window.TBHPages)window.TBHPages.open(dialog,'market');else if(!dialog.open)dialog.showModal();switchTab('dkoTrade');};
  window.addEventListener('select-steam-account',e=>{switchTab('dkoTrade');window.dispatchEvent(new CustomEvent('market-account-filter',{detail:e.detail}));});
  window.marketWorkspace={switchTab};switchTab('dkoTrade');

  /* Unified Queue + Live Ledger & Controlled market-sell workspace inside #marketQueuePanel */
  const queuePanel=$('marketQueuePanel'),mc=window.marketCurrency;
  queuePanel.innerHTML=`
   <div class="queue-topbar">
    <div class="queue-subtabs" role="tablist" aria-label="上架队列视图">
     <button type="button" id="queuePendingTab" data-queue-view="pending" role="tab" aria-selected="true">待上架队列 <span id="queuePendingCount" class="queue-count"></span></button>
     <button type="button" id="queueLedgerTab" data-queue-view="ledger" role="tab" aria-selected="false" hidden>导出账本 <span id="queueLedgerCount" class="queue-count"></span></button>
     <button type="button" id="queueRunnerTab" data-queue-view="runner" role="tab" aria-selected="false" hidden>基线与执行台</button>
    </div>
    <div class="queue-actions">
     <div id="queuePendingTools" class="queue-tool-group">
      <label class="market-search-field">${icon('search')}<input id="queueSearch" type="search" placeholder="搜索账号、物品或状态" aria-label="搜索待上架队列"></label>
      <button type="button" id="refreshListingQueue" class="outline">${icon('refresh')}刷新</button>
     </div>
     <div id="queueLedgerTools" class="queue-tool-group" hidden>
      <select id="a3MarketLedgerFilter" aria-label="按账号筛选账本"><option value="">全部号池账号</option></select>
      <button type="button" id="a3MarketReloadBtn" class="outline">${icon('refresh')}刷新</button>
     </div>
     <div id="queueRunnerTools" class="queue-tool-group" hidden>
      <button type="button" id="a3MarketScanPriceBtn" class="outline" disabled>${icon('cart')}立即扫盘取价</button>
      <button type="button" id="a3MarketRunnerReloadBtn" class="outline">${icon('refresh')}刷新</button>
     </div>
    </div>
   </div>
   <div id="queuePendingPane" class="queue-pane"></div>
   <div id="queueLedgerPane" class="queue-pane" hidden>
    <div class="steam-table">
     <table>
      <thead>
       <tr>
        <th>账号</th>
        <th>物品 / Hash</th>
        <th>导出阶段与冻结</th>
        <th>Steam 资产 / 卖单</th>
        <th class="num">买家 / 实收 / 费</th>
        <th>核验状态</th>
        <th id="a3LedgerActionsCol">操作</th>
       </tr>
      </thead>
      <tbody id="a3MarketLedgerRows"></tbody>
     </table>
     <div id="a3MarketLedgerEmpty" class="empty" hidden>当前账本暂无实网导出或上架记录。</div>
    </div>
    <div class="market-page-footer">
     <span id="a3MarketLedgerMeta"></span>
     <span id="a3MarketLedgerStats"></span>
    </div>
   </div>
   <div id="queueRunnerPane" class="queue-pane queue-runner-pane" hidden>
    <p id="a3MarketBannerSub" class="hint">正在读取实网市场状态…</p>
    <details class="market-inline-help disclosure" open>
     <summary id="a3MarketBaselinesSummary">市场价格基线（market-prices.sqlite）</summary>
     <div class="steam-table">
      <table>
       <thead>
        <tr>
         <th>Canonical Key</th>
         <th>Market Hash Name</th>
         <th class="num">滚动中位数</th>
         <th class="num">最低在售</th>
         <th class="num">在售数</th>
         <th class="num">更新时间</th>
        </tr>
       </thead>
       <tbody id="a3MarketBaselineRows"></tbody>
      </table>
      <div id="a3MarketBaselineEmpty" class="empty" hidden>暂无新鲜市场价格基线。</div>
     </div>
    </details>
    <section class="market-global" id="a3MarketRunnerBox">
     <h4>受控单号 market-sell 执行台</h4>
     <div class="market-rule-fields">
      <label class="field">目标账号<select id="a3MarketProfile"><option value="">请先加载号池账号</option></select></label>
      <label class="field">显式操作<select id="a3MarketAction"><option value="probe">只读探测 (probe)</option><option value="export_and_list">导出并挂单 (export_and_list)</option><option value="resume_export">续挂导出单 (resume_export)</option><option value="list_steam_asset">直挂库存 (list_steam_asset)</option></select></label>
      <label class="field">执行模式<select id="a3MarketMode"><option value="dry-run">实网只读干跑 (Dry-Run)</option><option value="live-write" disabled>实网真实写入 (Live Write)</option></select></label>
      <label class="field">资产类别<select id="a3MarketAssetKind"><option value="auto">auto（自动）</option><option value="equipment" selected>equipment（装备）</option><option value="bread">bread（经验面包）</option><option value="egg">egg（鉴定蛋）</option><option value="catalyst">catalyst（催化剂）</option><option value="monster">monster（宠物）</option></select></label>
      <label class="field" title="指定游戏实例 ID、稳定代码或 Steam AssetID；直挂必填 AssetID，留空自动选择">目标实例 / AssetID<input id="a3MarketInstanceId" type="text" maxlength="128" autocomplete="off" placeholder="直挂必填 AssetID；留空自动"></label>
      <label class="field" title="resume_export 必填主账本 requestId">续挂 RequestID<input id="a3MarketResumeId" type="text" maxlength="128" autocomplete="off" placeholder="resume_export 必填"></label>
      <label class="field" title="最小货币单位（0=平最低价，范围 0~1000）">压价单位<input id="a3MarketUndercut" type="number" min="0" max="1000" value="0" placeholder="0~1000，0=平最低价"></label>
      <label class="field" title="求购保售最大差价百分比（0~99）">求购差价阈值 (%)<input id="a3MarketBuyThreshold" type="number" min="0" max="99" value="10" placeholder="0~99"></label>
      <label class="field" title="最低买家价（钱包最小单位，范围 1~10,000,000）">最低买家价<input id="a3MarketMinBuyer" type="number" min="1" max="10000000" value="3" placeholder="1~10000000"></label>
      <label class="field" title="无在售时的兜底买家价（可选，需 ≥ 最低买家价）">兜底买家价<input id="a3MarketFallbackBuyer" type="number" min="1" max="10000000" placeholder="可选，≥ 最低买家价"></label>
      <label class="field" title="导出轮询超时秒数（范围 10~600）">导出超时 (秒)<input id="a3MarketPollTimeout" type="number" min="10" max="600" value="180" placeholder="10~600"></label>
     </div>
     <div class="save-actions">
      <label><input id="a3MarketBuyMode" type="checkbox" checked> 差价 ≤ 阈值直丢求购保售</label>
      <label><input id="a3MarketAuto2fa" type="checkbox"> 自动执行唯一 2FA 手机确认</label>
      <button type="button" id="a3MarketRunBtn" class="primary" disabled>${icon('play')}执行单号市场任务</button>
      <button type="button" id="a3MarketResetForm" class="quiet">重置表单</button>
     </div>
     <p id="a3MarketRunStatus" class="hint" role="status" aria-live="polite"></p>
     <div id="a3MarketJobDetail"></div>
    </section>
   </div>
  `;
  let queueView='pending';
  function switchQueueView(next){
   if(!['pending','ledger','runner'].includes(next))return;
   if(next!=='pending'&&!pool()?.isActive())next='pending';
   queueView=next;
   queuePanel.dataset.queueView=next;
   for(const [k,tabId,paneId,toolsId] of [
    ['pending','queuePendingTab','queuePendingPane','queuePendingTools'],
    ['ledger','queueLedgerTab','queueLedgerPane','queueLedgerTools'],
    ['runner','queueRunnerTab','queueRunnerPane','queueRunnerTools'],
   ]){
    const on=k===next;
    $(tabId).setAttribute('aria-selected',String(on));
    $(paneId).hidden=!on;
    $(toolsId).hidden=!on;
   }
   if(next!=='pending'&&pool()?.isActive()){
    void ensurePoolAccountsLoaded().then(()=>refreshLiveMarket(true));
   }
   window.dispatchEvent(new CustomEvent('queue-view-change',{detail:{view:next}}));
   syncMarketPolling();
  }
  queuePanel.querySelector('.queue-subtabs').onclick=e=>{
   const btn=e.target.closest('[data-queue-view]');
   if(btn&&!btn.hidden)switchQueueView(btn.dataset.queueView);
  };

  const confirmDialog=document.createElement('dialog');
  confirmDialog.id='a3LiveMarketConfirmDialog';confirmDialog.className='confirm-dialog';
  confirmDialog.setAttribute('aria-labelledby','a3LiveMarketConfirmTitle');
  confirmDialog.innerHTML=`
   <form id="a3LiveMarketConfirmForm">
    <h2 id="a3LiveMarketConfirmTitle">确认发起实网市场写操作？</h2>
    <div id="a3LiveMarketConfirmPreview" class="change-preview"></div>
    <label class="field">请输入确认短语 CONFIRM_LIVE_MARKET<input id="a3LiveMarketConfirmInput" autocomplete="off" spellcheck="false" required placeholder="CONFIRM_LIVE_MARKET"></label>
    <p id="a3LiveMarketConfirmStatus" class="hint" role="status"></p>
    <div class="save-actions">
     <button type="button" id="a3LiveMarketConfirmCancel">取消</button>
     <button type="submit" id="a3LiveMarketConfirmSubmit" class="danger" disabled>确认实网执行</button>
    </div>
   </form>
  `;
  document.body.append(confirmDialog);

  const VALID_ASSET_KINDS=new Set(['auto','equipment','bread','egg','catalyst','monster']);
  let ledgerData=null,jobState=null,marketTimer=null,pendingLivePayload=null,marketBusy=false,marketReqSeq=0,inFlightMarket=null;
  const pool=()=>window.A3LivePool;
  const money=(minor,cur)=>minor==null?'—':mc.money(minor,cur??1);
  const fmtAt=ms=>mc.fullTime(ms);
  const holdCell=(rec,serverNowMs)=>{
   const raw=rec.exportStatus||(rec.inHold?'pending_hold':'pending');
   const pill=mc.statusPill(raw,{toneOverride:rec.inHold?'attention':undefined});
   if(!rec.inHold)return pill;
   if(!rec.availableAtMs)return `${pill}<small>等待解冻时间</small>`;
   const nowRef=Number.isFinite(serverNowMs)?serverNowMs:Date.now();
   const left=rec.availableAtMs-nowRef;
   if(left<=0)return `${pill}<small title="${esc(fmtAt(rec.availableAtMs))}">3h 已到期</small>`;
   const mins=Math.ceil(left/60000);
   return `${pill}<small title="预计解冻 ${esc(fmtAt(rec.availableAtMs))}">剩约 ${mins} 分钟</small>`;
  };

  function syncActionFieldState(){
   const action=$('a3MarketAction').value;
   const isProbe=action==='probe';
   const isResume=action==='resume_export';
   const isDirect=action==='list_steam_asset';
   if(isProbe)$('a3MarketMode').value='dry-run';
   $('a3MarketMode').disabled=isProbe;
   $('a3MarketResumeId').disabled=!isResume;
   $('a3MarketInstanceId').disabled=isProbe||isResume;
   $('a3MarketAssetKind').disabled=isDirect;
  }

  function populateProfileSelectors(){
   const accts=pool()?.getAccounts?.()?.accounts||[];
   const ledgerSel=$('a3MarketLedgerFilter'),runSel=$('a3MarketProfile');
   const prevLedger=ledgerSel.value,prevRun=runSel.value;
   ledgerSel.innerHTML='<option value="">全部号池账号</option>'+accts.map(a=>`<option value="${esc(a.profile)}">${esc(a.account)} (${esc(a.profile)})</option>`).join('');
   if(accts.some(a=>a.profile===prevLedger))ledgerSel.value=prevLedger;
   runSel.innerHTML=(accts.length?'':'<option value="">暂无号池账号</option>')+accts.map(a=>`<option value="${esc(a.profile)}">${esc(a.account)} · ${esc(a.profile)}${a.proxy?.ready?' [代理就绪]':' [代理待核]'}${a.hasIdentitySecret?' [2FA]':''}</option>`).join('');
   if(accts.some(a=>a.profile===prevRun))runSel.value=prevRun;
  }

  function updateLiveMarketSummary(){
   const active=!!pool()?.isActive();
   $('queueLedgerTab').hidden=!active;
   $('queueRunnerTab').hidden=!active;
   if(!active&&queueView!=='pending')switchQueueView('pending');
   const countEl=$('queueLedgerCount');
   if(countEl&&ledgerData){
    const total=ledgerData.totalListings??(ledgerData.listings||[]).length;
    countEl.textContent=total>0?String(total):'';
   }
   const baseEl=$('a3MarketBaselinesSummary');
   if(baseEl){
    const baseCount=ledgerData?.baselines?.length??pool()?.getState?.()?.marketPriceBaselineCount??0;
    baseEl.textContent=`市场价格基线（${baseCount} 条）`;
   }
  }

  function renderLedger(){
   if(!ledgerData)return;
   updateLiveMarketSummary();

   const baselines=(ledgerData.baselines||[]).slice(0,50);
   $('a3MarketBaselineRows').innerHTML=baselines.map(b=>`<tr>
    <td>${esc(b.canonicalKey)}</td>
    <td>${esc(b.hashName)}</td>
    <td class="num">${esc(money(b.rollingMedianMinor,b.currencyId))}</td>
    <td class="num">${esc(money(b.latestLowestMinor,b.currencyId))}</td>
    <td class="num">${esc(mc.count(b.sellListings))}</td>
    <td class="num" title="${esc(fmtAt(b.updatedAtMs))}">${esc(mc.shortTime(b.updatedAtMs))}</td>
   </tr>`).join('');
   const baseEmpty=$('a3MarketBaselineEmpty');
   if(baseEmpty)baseEmpty.hidden=baselines.length>0;

   const rows=ledgerData.listings||[];
   const srvNow=ledgerData.serverNowMs;
   const hasAnyActions=rows.some(rec=>rec.canResume||(rec.canListSteamAsset&&rec.steamItemId));
   const actionsCol=$('a3LedgerActionsCol');
   if(actionsCol)actionsCol.hidden=!hasAnyActions;

   $('a3MarketLedgerMeta').textContent=`显示 ${mc.count(rows.length)} / 共 ${mc.count(ledgerData.totalListings??rows.length)} 条记录`;
   const verifiedCnt=rows.filter(r=>r.verifiedOnMylistings||r.listingStatus==='verified_active').length;
   const holdCnt=rows.filter(r=>r.inHold).length;
   const ledgerStats=$('a3MarketLedgerStats');
   if(ledgerStats){
    const parts=[];
    if(verifiedCnt)parts.push(`已核验在售 ${mc.count(verifiedCnt)}`);
    if(holdCnt)parts.push(`冻结等待 ${mc.count(holdCnt)}`);
    if(srvNow)parts.push(`更新 ${mc.shortTime(srvNow)}`);
    ledgerStats.textContent=parts.join(' · ');
    ledgerStats.title=srvNow?fmtAt(srvNow):'';
   }

   $('a3MarketLedgerRows').innerHTML=rows.map(rec=>{
    const verified=rec.verifiedOnMylistings||rec.listingStatus==='verified_active';
    const verifyRaw=verified?'verified_active':(rec.listingStatus||(rec.lastError?'failed':'not_listed'));
    const verifyTone=verified?'ok':(rec.lastError||rec.listingStatus==='sellitem_unknown'||rec.listingStatus==='blocked_unknown')?'error':rec.inHold?'attention':undefined;
    const verifyPill=mc.statusPill(verifyRaw,{toneOverride:verifyTone,titleExtra:rec.lastError||''});
    const confirmInfo=rec.confirmationState?mc.statusInfo(rec.confirmationState).text:'';
    const verifySub=rec.lastError||confirmInfo||'';

    const sourceTag=rec.source==='legacy'?' · 旧账本':rec.source==='worker'?' · 沙箱':'';
    const reqShort=mc.shortId(rec.requestId,8);
    const idHtml=mc.identityHtml({name:rec.account||rec.profile,steamid:rec.steamid,profile:rec.profile,sub:`${reqShort}${sourceTag}`});

    const hasAsset=!!rec.steamItemId||!!rec.steamListingId;
    const assetCell=hasAsset
     ?`<span title="${esc(rec.steamItemId||'')}">${esc(rec.steamItemId?mc.shortId(rec.steamItemId,8):'待发放')}</span><small title="${esc(rec.steamListingId||'')}">${rec.steamListingId?'卖单 '+esc(mc.shortId(rec.steamListingId,8)):'未挂单'}</small>`
     :`<span class="hint">—</span>`;

    const hasMoney=rec.buyerFen!=null||rec.sellerFen!=null||rec.feeFen!=null;
    const moneyCell=hasMoney
     ?`${esc(money(rec.buyerFen,rec.currency))}<small>实收 ${esc(money(rec.sellerFen,rec.currency))} · 费 ${esc(money(rec.feeFen,rec.currency))}</small>`
     :`<span class="hint">—</span>`;

    const resumeBtn=rec.canResume
     ?`<button type="button" data-a3-fill-resume="${esc(rec.requestId)}" data-a3-fill-profile="${esc(rec.profile)}" data-a3-fill-kind="${esc(rec.assetKind)}">填入续挂</button>`:'';
    const skipBtn=rec.canListSteamAsset&&rec.steamItemId
     ?`<button type="button" data-a3-fill-skip="${esc(rec.steamItemId)}" data-a3-fill-profile="${esc(rec.profile)}">直接挂单</button>`:'';

    return `<tr>
     <td>${idHtml}</td>
     <td><strong>${esc(rec.marketHashName||rec.assetKind)}</strong><small title="${esc(rec.instanceId||'')}">${esc(rec.assetKind)}${rec.instanceId?' · '+esc(mc.shortId(rec.instanceId,8)):''}</small></td>
     <td>${holdCell(rec,srvNow)}</td>
     <td>${assetCell}</td>
     <td class="num">${moneyCell}</td>
     <td>${verifyPill}${verifySub?`<small title="${esc(verifySub)}">${esc(verifySub)}</small>`:''}</td>
     ${hasAnyActions?`<td><div class="row-buttons">${resumeBtn}${skipBtn}</div></td>`:''}
    </tr>`;
   }).join('');
   const ledEmpty=$('a3MarketLedgerEmpty');
   if(ledEmpty)ledEmpty.hidden=rows.length>0;
  }

  function renderJobState(){
   const caps=jobState?.capabilities||pool()?.getState?.()?.capabilities||{};
   const sup=jobState?.supervisor||{};
   const active=sup.activeJob;
   const liveWriteAllowed=caps.liveMarketControl===true;
   const liveOpt=$('a3MarketMode').querySelector('option[value="live-write"]');
   if(liveOpt)liveOpt.disabled=!liveWriteAllowed;
   if(!liveWriteAllowed&&$('a3MarketMode').value==='live-write')$('a3MarketMode').value='dry-run';
   syncActionFieldState();

   const pState=pool()?.getState?.();
   const busyOther=pState?.daemon?.running===true||pState?.runtime?.running===true;
   $('a3MarketRunBtn').disabled=!caps.poolRuntime||sup.running===true||busyOther||marketBusy||!$('a3MarketProfile').value;
   $('a3MarketScanPriceBtn').disabled=!caps.poolRuntime||!caps.priceRefreshConfigured||marketBusy;
   $('a3MarketBannerSub').textContent=`控制面${caps.poolRuntime?'已开启':'仅只读'} · 单号市场写入${liveWriteAllowed?'已授权（需短语确认）':'已锁定'} · 当前${sup.running?'执行中':'空闲'}`;

   const box=$('a3MarketJobDetail');
   if(!active){box.innerHTML='';return;}
   const rep=active.report;
   const r=rep?.readiness;
   const statusLabel={running:'运行中',completed:'已完成',awaiting_hold:'已受理 · 等待 3h 冻结到期',stopped:'已安全停止',failed:'失败'}[active.status]||active.status;
   const stepsHtml=rep?.steps?.length?`<p class="hint">执行步骤：${esc(rep.steps.join(' → '))}</p>`:'';
   const resultLine=rep?`结果：ok=${rep.ok} · 操作=${active.action} · 模式=${rep.mode}${rep.steamListingId?' · ListingID='+rep.steamListingId:''}${rep.verifiedOnMylistings?' · mylistings 已核验':''}${rep.exportRequestId?' · ExportReq='+rep.exportRequestId:''}${rep.exportAvailableAt?' · 解冻='+rep.exportAvailableAt:''}`:'';
   const isLoopbackJob=active.mode==='loopback';
   const tradableHtml=r?.gameTradableSamples?.length?`<details class="market-inline-help" open><summary>游戏可导出候选（${esc(r.gameTradableCount)} 件${isLoopbackJob?' · loopback 演练结果，禁止填入实网':'，点选自动填入'}）</summary><div class="steam-table"><table><thead><tr><th>类型</th><th>物品</th><th>稳定标识</th><th>操作</th></tr></thead><tbody>${r.gameTradableSamples.slice(0,30).map(item=>{
    const supported=VALID_ASSET_KINDS.has(item.assetKind);
    const stableId=item.assetKind==='bread'?(item.code||''):(item.instanceId||'');
    const canPick=!isLoopbackJob&&supported&&!!stableId;
    return `<tr><td>${esc(item.assetKind)}</td><td>${esc(item.label||item.code)}</td><td>${esc(stableId||'—')}</td><td><button type="button" ${canPick?`data-a3-pick-export="${esc(stableId)}" data-a3-pick-kind="${esc(item.assetKind)}" data-a3-pick-profile="${esc(active.profile)}"`:`disabled title="${isLoopbackJob?'loopback 演练数据禁止填入实网表单':'该类型不支持一键填入'}"`}>选为导出目标</button></td></tr>`;
   }).join('')}</tbody></table></div></details>`:'';
   const steamInvHtml=r?.steamMarketableAssets?.length?`<details class="market-inline-help" open><summary>Steam 可售库存（${esc(r.steamMarketableAssets.length)} / ${esc(r.steamInventoryTotal)} 件${isLoopbackJob?' · loopback 演练结果，禁止填入实网':'，点选直接挂单'}）</summary><div class="steam-table"><table><thead><tr><th>物品</th><th>AssetID</th><th>操作</th></tr></thead><tbody>${r.steamMarketableAssets.slice(0,30).map(item=>{
    const aid=item.assetid||'';
    const label=item.hash||item.name||aid||'未知物品';
    const canDirect=!isLoopbackJob&&!!aid;
    return `<tr><td>${esc(label)}</td><td>${esc(aid)}</td><td><button type="button" ${canDirect?`data-a3-fill-skip="${esc(aid)}" data-a3-fill-profile="${esc(active.profile)}"`:`disabled title="${isLoopbackJob?'loopback 演练数据禁止填入实网表单':'缺少 AssetID'}"`}>跳过导出直接挂单</button></td></tr>`;
   }).join('')}</tbody></table></div></details>`:'';
   const errLine=active.error?`<p class="${active.status==='awaiting_hold'?'hint':'error'}">${active.status==='awaiting_hold'?'提示：':'错误：'}${esc(active.error)}</p>`:'';
   const readinessLine=r?`<p class="hint">n159=${r.n159Unlocked?'已解锁':'未解锁'} · normal=${esc(r.normalCleared)} · 金币=${esc(r.goldBalance)} · 钱包币种=${esc(r.walletCurrency??'未知')} · 钱包费率=${r.walletVerifiedForListing?'已核验':'未核验'}${r.walletVerifyError?'（'+esc(r.walletVerifyError)+'）':''} · 现存导出单=${esc(r.existingExportsCount)} · 在售卖单=${esc(r.steamActiveListingsCount)}</p>`:'';
   box.innerHTML=`<div class="inspector-card">
    <p><strong>作业 #${esc(active.jobId)} · ${esc(active.profile)} · ${esc(statusLabel)}</strong>（${esc(active.mode)} · 开始 ${esc(fmtAt(active.startedAtMs))}${active.finishedAtMs?' · 结束 '+esc(fmtAt(active.finishedAtMs)):''}）</p>
    ${resultLine?`<p>${esc(resultLine)}</p>`:''}
    ${errLine}${readinessLine}${stepsHtml}${tradableHtml}${steamInvHtml}
   </div>`;
  }

  async function ensurePoolAccountsLoaded(){
   const p=pool();
   if(!p||!p.isActive())return;
   if(!p.getAccounts?.()?.accounts?.length){
    try{await p.refreshAccounts();}catch{}
   }
   populateProfileSelectors();
  }

  async function refreshLiveMarket(force=false){
   const p=pool();
   if(!p||!p.isActive())return;
   if(inFlightMarket&&!force)return inFlightMarket;
   updateLiveMarketSummary();
   if(queueView!=='pending'&&!p.getAccounts?.()?.accounts?.length){
    await ensurePoolAccountsLoaded();
   }else{
    populateProfileSelectors();
   }
   const reqSeq=++marketReqSeq;
   const filter=$('a3MarketLedgerFilter').value;
   const qs=filter?'?profile='+encodeURIComponent(filter)+'&limit=200':'?limit=200';
   const work=(async()=>{
    try{
     const [led,st]=await Promise.all([p.api('pool/market-ledger'+qs),p.api('pool/market/state')]);
     // Discard stale out-of-order responses or mismatched filter responses.
     if(reqSeq!==marketReqSeq||$('a3MarketLedgerFilter').value!==filter)return;
     ledgerData=led;jobState=st;
     renderLedger();renderJobState();
    }catch(err){
     if(reqSeq===marketReqSeq)$('a3MarketBannerSub').textContent='读取实网市场状态失败：'+err.message;
    }finally{
     if(inFlightMarket===work)inFlightMarket=null;
    }
   })();
   inFlightMarket=work;
   return work;
  }

  function buildMarketPayload(){
   const profile=$('a3MarketProfile').value;
   if(!profile)throw Error('请先选择目标账号');
   const action=$('a3MarketAction').value;
   const mode=$('a3MarketMode').value;
   const dryRun=action==='probe'||mode!=='live-write';
   const assetKind=$('a3MarketAssetKind').value;
   if(!VALID_ASSET_KINDS.has(assetKind))throw Error('无效的资产类别');
   const undercutRaw=$('a3MarketUndercut').value.trim();
   const buyThresholdRaw=$('a3MarketBuyThreshold').value.trim();
   const minBuyerRaw=$('a3MarketMinBuyer').value.trim();
   const pollTimeoutRaw=$('a3MarketPollTimeout').value.trim();
   if(!undercutRaw||!buyThresholdRaw||!minBuyerRaw||!pollTimeoutRaw)throw Error('压价、求购差价阈值、最低买家价与超时时间不能为空');
   const undercutMinor=Number(undercutRaw);
   const buyModeThresholdPercent=Number(buyThresholdRaw);
   const minBuyerMinor=Number(minBuyerRaw);
   const exportPollTimeoutSecs=Number(pollTimeoutRaw);
   if(!Number.isInteger(undercutMinor)||undercutMinor<0||undercutMinor>1000)throw Error('压价最小单位需为 0~1000 的整数');
   if(!Number.isInteger(buyModeThresholdPercent)||buyModeThresholdPercent<0||buyModeThresholdPercent>99)throw Error('求购保售最大差价（%）需为 0~99 的整数');
   if(!Number.isInteger(minBuyerMinor)||minBuyerMinor<1||minBuyerMinor>10000000)throw Error('最低买家价需为 1~10000000 的整数');
   if(!Number.isInteger(exportPollTimeoutSecs)||exportPollTimeoutSecs<10||exportPollTimeoutSecs>600)throw Error('导出轮询超时需为 10~600 秒');
   const buyModeEnabled=$('a3MarketBuyMode').checked;
   const fbRaw=$('a3MarketFallbackBuyer').value.trim();
   let fallbackBuyerMinor=null;
   if(fbRaw){
    fallbackBuyerMinor=Number(fbRaw);
    if(!Number.isInteger(fallbackBuyerMinor)||fallbackBuyerMinor<minBuyerMinor||fallbackBuyerMinor>10000000){
     throw Error('无在售兜底买家价必须为 >= 最低买家价 且 <= 10000000 的整数');
    }
   }
   const resumeRequestId=$('a3MarketResumeId').value.trim();
   const instanceRaw=$('a3MarketInstanceId').value;
   const instanceId=instanceRaw.trim();
   if(instanceRaw.length>0&&!instanceId)throw Error('目标实例 ID 不可仅包含空白字符；如需自动选择请清空输入框');
   if(action==='resume_export'&&!resumeRequestId)throw Error('续挂操作 (resume_export) 必须填写主账本 requestId');
   if(action==='list_steam_asset'&&!instanceId)throw Error('直接挂单 (list_steam_asset) 必须填写精确 Steam AssetID');

   return {
    profile,
    action,
    dryRun,
    enableLiveSession:true,
    enableLiveMarket:!dryRun,
    ...(action==='list_steam_asset'?{skipExport:true}:{}),
    ...(action==='resume_export'?{resumeRequestId}:{}),
    assetKind,
    ...((action==='export_and_list'||action==='list_steam_asset')&&instanceId?{instanceId}:{}),
    undercutMinor,
    buyModeEnabled,
    buyModeThresholdPercent,
    buyModeMinBuyCount:1,
    minBuyerMinor,
    ...(fallbackBuyerMinor!=null?{fallbackBuyerMinor}:{}),
    exportPollTimeoutSecs,
    autoConfirm2fa:$('a3MarketAuto2fa').checked,
   };
  }

  async function dispatchMarketRun(payload){
   const p=pool();if(!p)return;
   marketBusy=true;renderJobState();
   $('a3MarketRunStatus').textContent=payload.dryRun?'正在发起只读探测…':'正在发起实网市场写任务…';
   try{
    const res=await p.api('pool/market/run',payload);
    marketReqSeq++;
    jobState={...jobState,supervisor:res.supervisor};
    $('a3MarketRunStatus').textContent=`作业 #${res.job.jobId} 已提交（${res.job.action} / ${res.job.mode}），正在执行…`;
    toast($('a3MarketRunStatus').textContent);
    renderJobState();
   }catch(err){
    $('a3MarketRunStatus').textContent='提交失败：'+err.message;
    toast(err.message,true);
   }finally{
    marketBusy=false;renderJobState();
   }
  }

  $('a3MarketRunBtn').onclick=safely(async()=>{
   const payload=buildMarketPayload();
   if(payload.dryRun){
    await dispatchMarketRun(payload);
    return;
   }
   pendingLivePayload=payload;
   const walletCur=jobState?.supervisor?.activeJob?.profile===payload.profile
    ?jobState?.supervisor?.activeJob?.report?.readiness?.walletCurrency
    :null;
   const targetDesc=payload.action==='list_steam_asset'
    ?`Steam AssetID = ${payload.instanceId}`
    :payload.action==='resume_export'
     ?`续挂 RequestID = ${payload.resumeRequestId}`
     :`类别 = ${payload.assetKind} · 目标标识 = ${payload.instanceId||'自动按优先级选择'}`;
   $('a3LiveMarketConfirmPreview').textContent=[
    `账号：${payload.profile}`,
    `显式操作：${payload.action}`,
    `资产目标：${targetDesc}`,
    `压价 (undercutMinor)：${payload.undercutMinor}（钱包最小单位，已知币种=${walletCur??'登录后核验'}）`,
    `求购保售：${payload.buyModeEnabled?`开启（差价 ≤ ${payload.buyModeThresholdPercent}%，最少求购 ${payload.buyModeMinBuyCount}）`:'关闭'}`,
    `最低买家价 (minBuyerMinor)：${payload.minBuyerMinor}`,
    `无在售兜底买家价 (fallbackBuyerMinor)：${payload.fallbackBuyerMinor!=null?payload.fallbackBuyerMinor:'未设置（无报价则阻断）'}`,
    `轮询超时：${payload.exportPollTimeoutSecs}s · 自动 2FA 确认：${payload.autoConfirm2fa?'是':'否'}`,
   ].join('\n');
   $('a3LiveMarketConfirmInput').value='';
   $('a3LiveMarketConfirmStatus').textContent='';
   $('a3LiveMarketConfirmSubmit').disabled=true;
   confirmDialog.showModal();
   $('a3LiveMarketConfirmInput').focus();
  });

  $('a3MarketAction').onchange=syncActionFieldState;
  $('a3LiveMarketConfirmInput').oninput=()=>{
   $('a3LiveMarketConfirmSubmit').disabled=$('a3LiveMarketConfirmInput').value.trim()!=='CONFIRM_LIVE_MARKET';
  };
  $('a3LiveMarketConfirmCancel').onclick=()=>{pendingLivePayload=null;confirmDialog.close();};
  $('a3LiveMarketConfirmForm').onsubmit=async event=>{
   event.preventDefault();
   if(!pendingLivePayload)return;
   if($('a3LiveMarketConfirmInput').value.trim()!=='CONFIRM_LIVE_MARKET')return;
   const payload={...pendingLivePayload,confirmPhrase:'CONFIRM_LIVE_MARKET'};
   pendingLivePayload=null;confirmDialog.close();
   await dispatchMarketRun(payload);
  };

  $('a3MarketReloadBtn').onclick=safely(()=>refreshLiveMarket(true));
  $('a3MarketRunnerReloadBtn').onclick=safely(()=>refreshLiveMarket(true));
  $('a3MarketScanPriceBtn').onclick=safely(async()=>{
   const p=pool();if(!p)return;
   marketBusy=true;renderJobState();
   $('a3MarketRunStatus').textContent='正在执行 Steam 市场扫盘取价…';
   try{
    const res=await p.api('daemon/refresh-prices',{});
    $('a3MarketRunStatus').textContent=`扫盘完成：更新基线 ${res.scan?.baselinesUpdated??0} 条`;
    toast($('a3MarketRunStatus').textContent);
    await refreshLiveMarket(true);
   }catch(err){
    $('a3MarketRunStatus').textContent='扫盘失败：'+err.message;
    toast(err.message,true);
   }finally{marketBusy=false;renderJobState();}
  });
  $('a3MarketLedgerFilter').onchange=safely(()=>refreshLiveMarket(true));
  $('a3MarketResetForm').onclick=()=>{
   $('a3MarketAction').value='probe';$('a3MarketMode').value='dry-run';$('a3MarketResumeId').value='';
   $('a3MarketInstanceId').value='';$('a3MarketFallbackBuyer').value='';$('a3MarketAuto2fa').checked=false;
   $('a3MarketUndercut').value='0';$('a3MarketBuyMode').checked=true;$('a3MarketBuyThreshold').value='10';
   $('a3MarketMinBuyer').value='3';$('a3MarketPollTimeout').value='180';
   $('a3MarketAssetKind').value='equipment';$('a3MarketRunStatus').textContent='';
   syncActionFieldState();
  };

  queuePanel.addEventListener('click',event=>{
   const resumeBtn=event.target.closest('[data-a3-fill-resume]');
   if(resumeBtn){
    const targetProf=resumeBtn.dataset.a3FillProfile;
    const filterVal=$('a3MarketLedgerFilter').value;
    if(filterVal&&filterVal!==targetProf){toast('当前筛选已变更，请刷新后再操作',true);return;}
    $('a3MarketProfile').value=targetProf;
    $('a3MarketAction').value='resume_export';
    $('a3MarketInstanceId').value='';
    $('a3MarketResumeId').value=resumeBtn.dataset.a3FillResume;
    if(VALID_ASSET_KINDS.has(resumeBtn.dataset.a3FillKind))$('a3MarketAssetKind').value=resumeBtn.dataset.a3FillKind;
    syncActionFieldState();
    switchQueueView('runner');
    $('a3MarketRunnerBox').scrollIntoView({block:'nearest'});
    toast('已填入主账本续挂 RequestID，并清空旧实例 ID');
    return;
   }
   const skipBtn=event.target.closest('[data-a3-fill-skip]');
   if(skipBtn){
    const targetProf=skipBtn.dataset.a3FillProfile;
    const filterVal=$('a3MarketLedgerFilter').value;
    if(filterVal&&filterVal!==targetProf&&skipBtn.closest('#a3MarketLedgerRows')){toast('当前筛选已变更，请刷新后再操作',true);return;}
    $('a3MarketProfile').value=targetProf;
    $('a3MarketAction').value='list_steam_asset';
    $('a3MarketResumeId').value='';
    $('a3MarketInstanceId').value=skipBtn.dataset.a3FillSkip;
    syncActionFieldState();
    switchQueueView('runner');
    $('a3MarketRunnerBox').scrollIntoView({block:'nearest'});
    toast('已切换为直接挂单并填入精确 Steam AssetID');
    return;
   }
   const pickBtn=event.target.closest('[data-a3-pick-export]');
   if(pickBtn){
    const kind=pickBtn.dataset.a3PickKind;
    if(!VALID_ASSET_KINDS.has(kind)){toast('该资产类型不支持导出填入',true);return;}
    $('a3MarketProfile').value=pickBtn.dataset.a3PickProfile;
    $('a3MarketAction').value='export_and_list';
    $('a3MarketResumeId').value='';
    $('a3MarketAssetKind').value=kind;
    $('a3MarketInstanceId').value=pickBtn.dataset.a3PickExport;
    syncActionFieldState();
    switchQueueView('runner');
    $('a3MarketRunnerBox').scrollIntoView({block:'nearest'});
    toast('已选定游戏导出目标并清空旧续挂 ID');
   }
  });

  function syncMarketPolling(){
   clearInterval(marketTimer);marketTimer=null;
   const active=!!pool()?.isActive();
   const inQueue=dialog.open&&dialog.dataset.marketTab==='queue'&&active;
   updateLiveMarketSummary();
   renderJobState();
   if(inQueue){
    if(queueView!=='pending'||!ledgerData)void refreshLiveMarket(true);
    marketTimer=setInterval(()=>{
     if(dialog.open&&dialog.dataset.marketTab==='queue'&&queueView!=='pending'&&!document.hidden)void refreshLiveMarket(false);
    },3000);
   }
  }
  window.addEventListener('a3-pool-state',()=>{
   const active=!!pool()?.isActive();
   updateLiveMarketSummary();
   if(active){
    populateProfileSelectors();
    if(dialog.open&&dialog.dataset.marketTab==='queue'&&!ledgerData)void refreshLiveMarket(true);
    renderJobState();
   }
  });
  window.addEventListener('a3-select-market-profile',async e=>{
   const prof=e.detail?.profile;
   if(!prof)return;
   await ensurePoolAccountsLoaded();
   if($('a3MarketProfile').querySelector(`option[value="${CSS.escape(prof)}"]`)){
    $('a3MarketProfile').value=prof;
    $('a3MarketLedgerFilter').value=prof;
   }
   switchTab('queue');
   switchQueueView('ledger');
   void refreshLiveMarket(true);
  });
  window.addEventListener('market-tab-change',syncMarketPolling);
  dialog.addEventListener('close',syncMarketPolling);
  syncActionFieldState();
})();
