(() => {
  const dialog=$('steamMarketDialog'),panel=$('marketAutoPanel'),mc=window.marketCurrency;
  panel.insertAdjacentHTML('beforeend',`
    <section id="autoControls" aria-label="自动上架操作">
      <div class="market-inline-bar market-control-search">
        <label class="market-search-field">${icon('search')}<input id="autoSearch" type="search" placeholder="搜索账号或目标" aria-label="搜索自动上架客户端"></label>
        <select id="autoFilter" aria-label="自动上架状态"><option value="all">全部状态</option><option value="enabled">已启用</option><option value="disabled">未启用</option><option value="offline">游戏离线</option></select>
        <div class="market-filter-segments" role="group" aria-label="自动上架状态筛选">
          <button type="button" data-auto-filter="all" aria-pressed="true">全部</button>
          <button type="button" data-auto-filter="enabled" aria-pressed="false">已启用</button>
          <button type="button" data-auto-filter="disabled" aria-pressed="false">未启用</button>
          <button type="button" data-auto-filter="offline" aria-pressed="false" aria-label="筛选游戏离线客户端">离线</button>
        </div>
        <span id="autoLivePolicyChip" class="market-inline-summary hint" hidden></span>
        <div id="autoLiveThresholdEdit" class="market-inline-right" hidden>
          <label class="reprice-compact-field" title="与在售最低价差价不超过该比例时直丢求购保售">
            <span>求购差价 ≤</span>
            <input id="autoLiveBuyThreshold" type="number" min="0" max="99" step="1" value="20" aria-label="求购差价阈值百分比">
            <span>%</span>
          </label>
          <button id="autoLiveSaveThreshold" type="button" class="primary" disabled>${icon('save')}保存</button>
        </div>
        <button id="clearAutoAccount" class="quiet" type="button" hidden>清除账号筛选</button>
        <span id="autoAccountFilter" class="hint"></span>
      </div>
      <div id="autoRuleFieldsRow" class="market-rule-fields market-control-fields">
        <label class="field"><span id="autoThresholdLabel">上传门槛：最低价严格高于（CNY）</span><input id="autoThreshold" type="number" min="0.01" step="0.01" value="0.60"></label>
        <label class="field">目标排序<select id="autoTargetMode"><option value="price">价格得分（price）</option><option value="steps">最少步数（steps）</option></select></label>
      </div>
      <div id="autoSelectionActionsRow" class="save-actions auto-selection-actions market-control-actions">
        <div class="market-selection-summary"><span id="autoSelected" class="hint"></span></div>
        <div class="market-action-buttons">
          <button id="autoApplySelected" type="button">${icon('save')}保存设置</button>
          <button id="autoEnable" class="primary" type="button">${icon('play')}保存并启用勾选项</button>
          <button id="autoDisable" type="button">${icon('stop')}停止勾选项</button>
        </div>
      </div>
      <div class="market-control-notes">
        <details id="autoPricingDetails" class="disclosure">
          <summary>${icon('settings')}<span>自动上架定价设置 · <span id="autoPricingScope">勾选账号</span></span> <span id="autoPricingSummary" class="hint"></span></summary>
          <div class="market-rule-fields">
            <label class="field"><span id="autoUnderpriceLabel">在售最低价降幅（CNY）</span><input id="autoUnderprice" type="number" min="0" step="0.01" value="0.01"></label>
            <label class="field">求购价阈值（%）<input id="autoBuyThreshold" type="number" min="0" max="99" step="1" value="5"></label>
            <label class="field">最少求购单数<input id="autoBuyMinCount" type="number" min="1" max="1000" step="1" value="1"></label>
          </div>
          <div class="save-actions"><label><input id="autoBuyMode" type="checkbox"> 求购价接近时按求购价出售</label></div>
        </details>
        <p id="autoStatus" role="status" aria-live="polite"></p>
      </div>
    </section>
    <div class="steam-table market-client-table">
      <table>
        <thead>
          <tr>
            <th id="autoSelectCol" style="width:44px;"><input id="autoSelectAll" type="checkbox" aria-label="全选筛选结果"></th>
            <th>客户端 / 账号</th>
            <th>运行状态</th>
            <th id="autoThresholdCol" class="num">上传门槛（CNY）</th>
            <th id="autoTargetCol">当前目标 / 源关卡</th>
            <th id="autoScoreCol" class="num">剩余步数 / 价格得分</th>
            <th>自动售出</th>
          </tr>
        </thead>
        <tbody id="marketRuleRows"></tbody>
      </table>
      <div id="autoEmpty" class="empty" hidden>暂无账号；新导入账号完成后自动进入推进队列。</div>
    </div>
    <div class="market-page-footer">
      <span id="autoFooterSummary"></span>
      <div class="pagination-group">
        <button id="autoPrev" type="button">上一页</button>
        <span id="autoPage"></span>
        <button id="autoNext" type="button">下一页</button>
      </div>
    </div>
`);
  const ruleLayout=document.createElement('div');ruleLayout.className='market-rule-layout';
  const ruleEditor=document.createElement('div');ruleEditor.className='market-rule-editor';
  ruleEditor.append(...panel.children);panel.append(ruleLayout);ruleLayout.append(ruleEditor);
  const ruleInspector=document.createElement('aside');ruleInspector.id='marketRuleInspector';ruleInspector.className='market-rule-inspector';ruleInspector.hidden=true;ruleInspector.setAttribute('aria-labelledby','marketRuleInspectorTitle');dialog.append(ruleInspector);
  ruleEditor.querySelector('.market-page-footer').after(ruleEditor.querySelector('.market-control-notes'));
  $('autoControls').append($('autoStatus'));
  const inspectorDesktop=matchMedia('(min-width:1181px)');
  const placeRuleInspector=()=>{(inspectorDesktop.matches?dialog:ruleEditor).append(ruleInspector);};
  placeRuleInspector();inspectorDesktop.addEventListener('change',placeRuleInspector);
  const sizeStickyControls=()=>{const height=$('autoControls').getBoundingClientRect().height;if(height)panel.style.setProperty('--market-controls-height',Math.ceil(height)+'px');const style=getComputedStyle(panel),width=panel.clientWidth-parseFloat(style.paddingLeft)-parseFloat(style.paddingRight);if(width>0)panel.style.setProperty('--market-controls-width',width+'px');};
  const stickyControlsObserver=new ResizeObserver(sizeStickyControls);stickyControlsObserver.observe($('autoControls'));stickyControlsObserver.observe(panel);
  // SteamHub auto-listing workspace/editor/inspector state.
  let state={clients:[]},page=1,generation=0,timer=null,loading=null,busy=false,inspectedPort=null,thresholdDirty=false,pricingDirty=false,wasLivePool=false,accountFilter='';
  const selected=new Set(),active=()=>dialog.open&&dialog.dataset.marketTab==='auto';
  const sellStatusLabels={waiting:'等待',ready:'就绪',running:'执行中',review:'待核对',disabled:'已禁用',blocked:'已阻断',closed:'未连接',connected:'执行中'};
  const fmtMoney=(fen,cur)=>fen!=null?mc.money(fen,cur):'待确认';
  $('autoTargetMode').replaceWith(Object.assign(document.createElement('input'),{id:'autoTargetMode',readOnly:true,value:'价格 ÷ 剩余步数（price / steps）'}));
  $('autoPricingSummary').textContent='上架定价规则';
  const visible=()=>state.clients.filter(row=>(!accountFilter||row.steamid===accountFilter)&&(!$('autoSearch').value||[row.name,row.steamid,row.target?.rewardItemId,row.target?.stageKey].join(' ').toLowerCase().includes($('autoSearch').value.toLowerCase()))&&
   ($('autoFilter').value==='all'||$('autoFilter').value==='enabled'&&row.enabled||$('autoFilter').value==='disabled'&&!row.enabled||$('autoFilter').value==='offline'&&!row.connected));
  const number=value=>Number.isFinite(value)?String(Math.round(value*10000)/10000):'待确认';
  const targetPrice=t=>Number.isSafeInteger(t?.price)?(Number.isSafeInteger(t.currency)?mc.money(t.price,t.currency):number(t.price/100)):'待确认';
  const targetScore=t=>number(t?.score/100);
  const mobileVisibility=new Map();
  function inspect(){const row=state.clients.find(r=>r.port===inspectedPort);ruleInspector.hidden=!row;dialog.classList.toggle('market-inspector-open',!!row);
   if(row&&!inspectorDesktop.matches){for(const node of ruleEditor.children)if(node!==ruleInspector){if(!mobileVisibility.has(node))mobileVisibility.set(node,node.hidden);node.hidden=true;}}
   else{for(const [node,hidden]of mobileVisibility)node.hidden=hidden;mobileVisibility.clear();}
   for(const button of panel.querySelectorAll('[data-auto-inspect]'))button.setAttribute('aria-pressed',String(button.dataset.autoInspect===inspectedPort));
   if(!row)return;const livePool=state.livePool===true,target=row.target,field=(label,value)=>'<dt>'+esc(label)+'</dt><dd>'+esc(value)+'</dd>';
   const anchor=state.anchor||null,anchorOn=anchor?.configured===true,anchorName=anchor?.hashName||'动态锚点';
   const anchorCur=anchor?.currency??1,anchorFen=anchor?.effectiveThresholdFen??null;
   const walletTag=row.currency&&row.currency!==anchorCur?mc.label(row.currency):'';
   const modeTag=anchorOn?('锚定 '+anchorName):'固定底价';
   const thresholdSub=anchorFen!=null&&row.effectiveThresholdFen!=null&&row.effectiveThresholdFen>anchorFen?(walletTag?walletTag+' 高底价保护':'高底价保护'):(walletTag?modeTag+' · '+walletTag:modeTag);
   const thresholdText=livePool?(fmtMoney(row.effectiveThresholdFen,anchorCur)+'（'+thresholdSub+'）'):(row.threshold??'待确认');
   const sellText=row.autoSell?.enabled?(sellStatusLabels[row.autoSell.status]||row.autoSell.status||'已启用'):(livePool?'未启用':(sellStatusLabels[row.autoSell?.status]||row.autoSell?.status||'等待任务'));
   const noteText=livePool?(anchorOn?'实网号池模式：不低于锚点实时基线且不低于底价的物品自动导出，挂牌按实时订单簿执行。':'实网号池模式：按固定美元底价筛选导出（高底价币种账号自动抬高保护门槛），挂牌按实时订单簿执行。'):'价格门槛用于本地库存筛选，定价规则用于模拟售价草稿。';
   ruleInspector.innerHTML='<div class="workspace-inspector-heading"><h3 id="marketRuleInspectorTitle">'+esc(row.name)+'</h3><button id="closeMarketRuleInspector" class="quiet" type="button">收起详情</button></div><section class="market-inspector-section"><h4>'+icon('settings')+'自动推进与售出</h4><dl class="workspace-inspector-list">'+
    field('状态',row.batchStatus||row.queueStatus||'等待任务')+field(livePool?'导出门槛':'筛选门槛',thresholdText)+field('目标物品',target?.rewardItemId??(livePool?(anchorOn?'动态锚点策略':'固定底价策略'):'等待精确映射'))+field('源关卡',target?.stageKey??(livePool?(anchorOn?anchorName:'固定底价门槛'):'待确认'))+
    field('剩余步数',number(target?.steps))+field('当前价格',targetPrice(target))+field('价格得分',targetScore(target))+field('自动售出',sellText)+'</dl><p class="workspace-inspector-note">'+esc(noteText)+'</p></section>';
   $('closeMarketRuleInspector').onclick=()=>{inspectedPort=null;inspect();};
  }
  function selection(){const rows=visible(),n=rows.filter(r=>selected.has(r.port)).length,livePool=state.livePool===true;
   $('autoSelectAll').checked=rows.length>0&&n===rows.length;
   $('autoSelectAll').indeterminate=n>0&&n<rows.length;
   $('autoSelected').textContent='已选 '+selected.size+' / '+state.clients.length+' 个账号'+(selected.size>n?' · 筛选外已选 '+(selected.size-n):'')+(accountFilter?' · 已限定账号':'');
   const liveCanSave=livePool&&!busy&&state.pricingEditable===true&&pricingDirty;
   $('autoLiveSaveThreshold').disabled=!liveCanSave;
   $('autoApplySelected').disabled=livePool?!liveCanSave:(busy||!selected.size);
   $('autoEnable').disabled=true;$('autoDisable').disabled=true;
   $('autoEnable').hidden=livePool;$('autoDisable').hidden=livePool;
   if(!livePool)echoThreshold();}
  function echoThreshold(){if(thresholdDirty||!selected.size)return;const input=$('autoThreshold'),values=[...new Set(state.clients.filter(r=>selected.has(r.port)&&r.threshold!=null).map(r=>String(r.threshold)))];
   if(values.length===1){input.value=values[0];input.placeholder='';}else if(values.length>1){input.value='';input.placeholder='多个门槛，不修改则各自保留';}}
  function render(){
   const livePool=state.livePool===true,anchor=state.anchor||null,anchorCur=anchor?.currency??state.clients[0]?.currency??1;
   const curLabel=mc.label(anchorCur);
   const anchorOn=anchor?.configured===true,anchorName=anchor?.hashName||'动态锚点';
   const anchorFen=anchor?.effectiveThresholdFen??state.clients[0]?.effectiveThresholdFen??null;
   const anchorMissing=anchor?.missing===true;
   const anchorMoney=anchorMissing?'缺价暂停导出':fmtMoney(anchorFen,anchorCur);
   const ruleInputs=['autoThreshold','autoUnderprice','autoBuyMode','autoBuyThreshold','autoBuyMinCount'];
   const liveEdit=livePool&&state.pricingEditable===true;
   for(const id of ruleInputs)$(id).disabled=livePool&&!(liveEdit&&id==='autoBuyThreshold');

   $('autoRuleFieldsRow').hidden=livePool;
   $('autoSelectionActionsRow').hidden=livePool;
   $('autoSelectCol').hidden=livePool;
   $('autoTargetCol').hidden=livePool;
   $('autoScoreCol').hidden=livePool;
   $('autoLivePolicyChip').hidden=!livePool;
   $('autoLiveThresholdEdit').hidden=!livePool;
   $('autoLiveBuyThreshold').disabled=!liveEdit;
   $('autoPricingScope').textContent=livePool?'全局规则':'勾选账号';

   if(livePool){
    if(!wasLivePool||!liveEdit)pricingDirty=false;
    wasLivePool=true;
    $('autoThresholdLabel').textContent=anchorOn?'导出门槛 · 动态锚点（'+curLabel+'，只读）':'导出门槛 · 固定底价（'+curLabel+'，只读）';
    $('autoUnderpriceLabel').textContent='在售最低价降幅（'+curLabel+'）';
    $('autoThresholdCol').textContent='导出门槛（'+curLabel+'）';
    $('autoLivePolicyChip').textContent='公共策略：'+(anchorMissing?'缺价暂停导出':(anchorOn?`动态锚点 ${anchorName} · ${anchorMoney}`:`固定底价 ${anchorMoney}`));
    if(anchorMissing){$('autoThreshold').value='';$('autoThreshold').placeholder='缺少锚点实时基线，自动暂停导出';}
    else if(anchorFen!=null){$('autoThreshold').value=(anchorFen/100).toFixed(2);$('autoThreshold').placeholder='';}
    const p=state.pricing||{};
    $('autoUnderprice').value=p.underpricePrice??'0.00';
    $('autoBuyMode').checked=p.buyModeEnabled!==false;
    const pctStr=String(p.buyModeThresholdPercent??20);
    if(!pricingDirty){$('autoBuyThreshold').value=pctStr;$('autoLiveBuyThreshold').value=pctStr;}
    $('autoBuyMinCount').value=String(p.buyModeMinBuyCount??1);
    const up=p.underpricePrice??'0.00',buyOn=p.buyModeEnabled!==false,buyPct=p.buyModeThresholdPercent??20;
    $('autoPricingSummary').textContent=buyOn?'按实时在售最低价（降幅 '+up+'）· 差价 ≤ '+buyPct+'% 直丢求购保售':'按实时在售最低价（降幅 '+up+'）· 未启用求购保售';
   }else{
    if(wasLivePool){
     wasLivePool=false;selected.clear();thresholdDirty=false;pricingDirty=false;
     $('autoThreshold').value='0.60';$('autoThreshold').placeholder='';
     $('autoUnderprice').value='0.01';$('autoBuyMode').checked=false;
     $('autoBuyThreshold').value='5';$('autoLiveBuyThreshold').value='5';$('autoBuyMinCount').value='1';
    }
    $('autoThresholdLabel').textContent='上传门槛：最低价严格高于（CNY）';
    $('autoUnderpriceLabel').textContent='在售最低价降幅（CNY）';
    $('autoThresholdCol').textContent='上传门槛（CNY）';
    $('autoPricingSummary').textContent='上架定价规则';
   }
   const rows=visible();
   $('autoAccountFilter').textContent=accountFilter?'已限定账号 '+accountFilter+'（当前 '+rows.length+' 项）':'';
   $('clearAutoAccount').hidden=!accountFilter;
   const pages=Math.max(1,Math.ceil(rows.length/20));page=Math.min(page,pages);
   const pageRows=rows.slice((page-1)*20,page*20);
   if(!$('marketRuleRows').contains(document.activeElement)){
    $('marketRuleRows').innerHTML=pageRows.map(row=>{
     const t=row.target;
     const connWarn=!row.connected;
     const walletTag=row.currency&&row.currency!==anchorCur?mc.label(row.currency):'';
     const highFloor=livePool&&anchorFen!=null&&row.effectiveThresholdFen!=null&&row.effectiveThresholdFen>anchorFen;
     const runStateText=row.enabled?'已启用':'已暂停';
     const runSub=row.batchStatus||row.queueStatus||'';
     const normalRunSubs=new Set(['已连接','自动推进','执行中','目标复刷','等待目标','补充资源','等待任务']);
     const isRunNormal=row.enabled&&row.connected&&!row.batchStatus&&(!runSub||normalRunSubs.has(runSub));
     const runPillCls=!row.connected?'error':!row.enabled?'attention':isRunNormal?'quiet':'attention';
     const runSubHtml=runSub&&runSub!==runStateText&&!(isRunNormal&&runSub==='已连接')?`<small>${esc(runSub)}</small>`:'';

     const sellRaw=row.autoSell?.enabled?(row.autoSell.status||'running'):'disabled';
     const sellLabel=row.autoSell?.enabled?(sellStatusLabels[row.autoSell.status]||mc.statusInfo(row.autoSell.status,'已启用').text):'未启用';
     const sellNormal=row.autoSell?.enabled&&['running','ready','connected'].includes(row.autoSell.status||'running');
     const sellTone=['blocked','closed'].includes(sellRaw)?'error':sellNormal?'quiet':'attention';
     const sellPill=`<span class="pill ${sellTone}" title="${esc(sellRaw)}">${esc(sellLabel)}</span>`;

     const displayName=mc.resolveAccountName(row.name,row.steamid)||row.name;
     const idSub=connWarn?'代理/连接待核':(row.steamid&&row.steamid!==displayName?row.steamid:'');
     const nameCell=`<button class="market-rule-inspect" type="button" data-auto-inspect="${esc(row.port)}">${esc(displayName)}</button>${idSub?`<small>${esc(idSub)}</small>`:''}`;

     if(livePool){
      const floorCell=anchorMissing
       ?`<span class="pill attention">缺价暂停</span><small>等待锚点行情</small>`
       :`${esc(fmtMoney(row.effectiveThresholdFen,anchorCur))}${highFloor?`<small><span class="pill attention">${esc(walletTag?walletTag+' 高底价保护':'高底价保护')}</span></small>`:(walletTag?`<small>${esc(walletTag)}</small>`:'')}`;
      return `<tr data-port="${esc(row.port)}">
       <td>${nameCell}</td>
       <td><span class="pill ${runPillCls}">${esc(runStateText)}</span>${runSubHtml}</td>
       <td class="num">${floorCell}</td>
       <td>${sellPill}</td>
      </tr>`;
     }

     const thresholdCell=esc(row.threshold??'待确认');
     const targetCell=esc(t?.rewardItemId??'等待映射')+'<small>源关 '+esc(t?.stageKey??'待确认')+'</small>';
     const scoreCell=esc(number(t?.steps))+' 步<small>价格 '+esc(targetPrice(t))+' · 得分 '+esc(targetScore(t))+'</small>';
     return `<tr data-port="${esc(row.port)}">
      <td><input data-auto-pick="${esc(row.port)}" type="checkbox" ${selected.has(row.port)?'checked':''} aria-label="选择 ${esc(row.name)}"></td>
      <td>${nameCell}</td>
      <td><span class="pill ${runPillCls}">${esc(runStateText)}</span>${runSubHtml}</td>
      <td class="num">${thresholdCell}</td>
      <td>${targetCell}</td>
      <td class="num">${scoreCell}</td>
      <td>${sellPill}</td>
     </tr>`;
    }).join('');
    const emptyEl=$('autoEmpty');
    emptyEl.hidden=pageRows.length>0;
    emptyEl.textContent=state.clients.length?'没有符合筛选条件的账号。':'暂无账号；新导入账号完成后自动进入推进队列。';
   }
   const enabledCount=state.clients.filter(r=>r.enabled).length,offlineCount=state.clients.filter(r=>!r.connected).length;
   $('autoFooterSummary').textContent=`共 ${mc.count(state.clients.length)} 个账号 · 已启用 ${mc.count(enabledCount)}`+(offlineCount?` · 离线 ${mc.count(offlineCount)}`:'');
   $('autoPage').textContent=`第 ${page} / ${pages} 页 · ${mc.count(rows.length)} 项`;
   $('autoPrev').disabled=page===1;$('autoNext').disabled=page===pages;
   selection();inspect();sizeStickyControls();
  }
  async function refresh(){if(!active()||loading)return loading;const current=generation;const work=(async()=>{try{const next=await api('market-auto-status');if(current!==generation||!active())return;state=next;render();}
   catch(error){if(current===generation&&active())$('autoStatus').textContent=error.message;}finally{if(loading===work)loading=null;}})();loading=work;return work;}
  function poll(){generation++;loading=null;clearInterval(timer);if(active()){refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},2500);}}
  const pricing=()=>({underpricePrice:$('autoUnderprice').value,buyModeEnabled:$('autoBuyMode').checked,
   buyModeThresholdPercent:Number($('autoBuyThreshold').value),buyModeMinBuyCount:Number($('autoBuyMinCount').value)});
  async function saveLivePricing(){if(busy||state.pricingEditable!==true||!pricingDirty)return;const pct=Number($('autoLiveBuyThreshold').value);
   if(!Number.isInteger(pct)||pct<0||pct>99)throw Error('求购价阈值需为 0~99 的整数。');
   busy=true;generation++;selection();try{try{await window.TBHUI.api('daemon/market-pricing',{buyModeThresholdPercent:pct});}catch{throw Error('求购价阈值未保存，请确认守护进程正在运行后重试。');}
    pricingDirty=false;$('autoBuyThreshold').value=String(pct);$('autoLiveBuyThreshold').value=String(pct);
    await window.TBHMarket.refresh();const done='求购价阈值已改为 '+pct+'%，下一轮上架与调价生效。';$('autoStatus').textContent=done;toast(done);}
   finally{busy=false;poll();selection();}}
  async function save(){if(state.livePool===true)return saveLivePricing();if(busy||!selected.size)return;const threshold=$('autoThreshold').value,sendThreshold=thresholdDirty;
   if(sendThreshold&&(!/^\d{1,8}(\.\d{1,2})?$/.test(threshold)||Number(threshold)<0.01))throw Error('请填写至少 0.01 的上传门槛。');
   busy=true;generation++;selection();try{const result=await window.TBHMarket.batch('market/policy',[...selected],{...(sendThreshold?{threshold}:{}),pricing:pricing()});
    if(sendThreshold&&!result.failed)thresholdDirty=false;
    if(!result.failed)pricingDirty=false;
    await window.TBHMarket.refresh();$('autoStatus').textContent=result.summary;toast(result.summary,result.failed>0||result.review>0);}
   finally{busy=false;poll();selection();}}
  $('autoApplySelected').onclick=safely(save);
  $('autoLiveSaveThreshold').onclick=safely(saveLivePricing);
  $('autoSelectAll').onchange=event=>{for(const row of visible())event.target.checked?selected.add(row.port):selected.delete(row.port);render();};
  $('marketRuleRows').onchange=event=>{const key=event.target.dataset.autoPick;if(key){event.target.checked?selected.add(key):selected.delete(key);selection();}};
  $('marketRuleRows').onclick=event=>{const button=event.target.closest('[data-auto-inspect]');if(button){inspectedPort=button.dataset.autoInspect;inspect();if(!inspectorDesktop.matches)ruleInspector.scrollIntoView({block:'start'});}};
  for(const id of ['autoSearch','autoFilter'])$(id).oninput=()=>{accountFilter='';page=1;render();};
  $('autoThreshold').oninput=()=>{thresholdDirty=true;};
  $('autoLiveBuyThreshold').oninput=()=>{pricingDirty=true;$('autoBuyThreshold').value=$('autoLiveBuyThreshold').value;selection();};
  $('autoBuyThreshold').oninput=()=>{pricingDirty=true;$('autoLiveBuyThreshold').value=$('autoBuyThreshold').value;selection();};
  for(const id of ['autoUnderprice','autoBuyMinCount'])$(id).oninput=()=>{pricingDirty=true;selection();};
  $('autoBuyMode').onchange=()=>{pricingDirty=true;};
  for(const button of panel.querySelectorAll('[data-auto-filter]'))button.onclick=()=>{for(const b of panel.querySelectorAll('[data-auto-filter]'))b.setAttribute('aria-pressed',String(b===button));$('autoFilter').value=button.dataset.autoFilter;page=1;render();};
  $('autoPrev').onclick=()=>{page--;render();};$('autoNext').onclick=()=>{page++;render();};
  window.addEventListener('market-account-filter',e=>{accountFilter=e.detail?.steamid||e.detail?.id||e.detail||'';$('autoSearch').value='';page=1;render();});
  $('clearAutoAccount').onclick=()=>{accountFilter='';page=1;render();};
  window.addEventListener('market-tab-change',poll);dialog.addEventListener('close',poll);
  inspectorDesktop.addEventListener('change',inspect);
})();
