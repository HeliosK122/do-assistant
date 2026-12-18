(() => {
 // 展示当前 SteamHub 待上架队列；与导出账本、单号执行台共享 #marketQueuePanel。
 const dialog=$('steamMarketDialog'),pane=$('queuePendingPane');if(!dialog||!pane)return;
 const mc=window.marketCurrency;
 pane.innerHTML=`<p id="listingQueueStatus" class="hint" role="status"></p>
 <div class="steam-table">
  <table>
   <thead>
    <tr>
     <th class="num" style="width:56px;">顺序</th>
     <th>客户端 / 账号</th>
     <th>物品</th>
     <th id="queuePriceCol" class="num">报价</th>
     <th id="queueTimeCol" class="num">登记时间</th>
     <th>状态</th>
    </tr>
   </thead>
   <tbody id="listingQueueRows"></tbody>
  </table>
  <div id="listingQueueEmpty" class="empty" hidden>当前没有未完成的市场任务。</div>
 </div>
 <div class="market-page-footer">
  <span id="listingQueueFooterLeft"></span>
  <span id="listingQueueFooterRight"></span>
 </div>`;
 let state=null,generation=0,timer=null,loading=false;
 const active=()=>dialog.open&&dialog.dataset.marketTab==='queue'&&!pane.hidden;
 const money=mc.money;
 function render(){
  if(!state)return;
  const allItems=state.items||[];
  const q=($('queueSearch')?.value||'').trim().toLowerCase();
  const items=q?allItems.filter(r=>`${r.client||''} ${r.account||''} ${r.steamid||''} ${r.name||''} ${r.hash||''} ${r.message||''} ${r.retryState||''}`.toLowerCase().includes(q)):allItems;
  const badge=$('queuePendingCount');
  if(badge)badge.textContent=allItems.length?String(allItems.length):'';
  $('listingQueueStatus').textContent='';
  const showPrice=items.length===0||items.some(r=>r.fen!=null);
  const showTime=items.length===0||items.some(r=>!!r.registeredAt);
  $('queuePriceCol').hidden=!showPrice;
  $('queueTimeCol').hidden=!showTime;

  let attentionCnt=0,errorCnt=0;
  $('listingQueueRows').innerHTML=items.map(row=>{
   const rawState=row.message||row.retryState||'export_pending';
   const info=mc.statusInfo(rawState,'等待处理');
   if(info.tone==='attention')attentionCnt++;
   else if(info.tone==='error')errorCnt++;
   const pillHtml=mc.statusPill(rawState,{titleExtra:row.retryState&&row.retryState!==rawState?row.retryState:''});
   const idHtml=mc.identityHtml({name:row.client||row.account,steamid:row.steamid,profile:row.profile||row.port});
   const assetSub=row.assetid?`<small title="资产 ${esc(row.assetid)}">资产 ${esc(mc.shortId(row.assetid,6))}</small>`:'';
   return `<tr>
    <td class="num">${esc(row.order)}</td>
    <td>${idHtml}</td>
    <td>${esc(row.name||row.hash||'—')}</td>
    ${showPrice?`<td class="num">${row.fen!=null?esc(money(row.fen,row.currency??23)):'<span class="hint">—</span>'}</td>`:''}
    ${showTime?`<td class="num" title="${esc(mc.fullTime(row.registeredAt))}">${esc(mc.shortTime(row.registeredAt))}</td>`:''}
    <td>${pillHtml}${assetSub}</td>
   </tr>`;
  }).join('');

  $('listingQueueEmpty').hidden=items.length>0;
  $('listingQueueEmpty').textContent=q?'没有匹配的待上架任务。':'当前没有未完成的市场任务。';

  $('listingQueueFooterLeft').textContent=q
   ?`筛选 ${mc.count(items.length)} / ${mc.count(allItems.length)} 项`
   :`共 ${mc.count(allItems.length)} 项待处理任务`;
  const parts=[];
  if(attentionCnt)parts.push(`冻结 / 待核 ${mc.count(attentionCnt)}`);
  if(errorCnt)parts.push(`异常 ${mc.count(errorCnt)}`);
  $('listingQueueFooterRight').textContent=parts.join(' · ');
 }
 async function refresh(){if(!active()||loading)return;loading=true;const gen=generation;try{const next=await api('market-listing-queue');if(gen!==generation||!active())return;state=next;render();}catch(e){if(gen===generation&&active())$('listingQueueStatus').textContent=e.message;}finally{if(gen===generation)loading=false;}}
 function poll(){generation++;loading=false;clearInterval(timer);timer=null;if(!active())return;refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},2500);}
 $('refreshListingQueue').onclick=safely(refresh);
 $('queueSearch')?.addEventListener('input',render);
 window.marketQueue={open(){window.marketWorkspace.switchTab('queue');poll();}};
 window.addEventListener('market-tab-change',poll);
 window.addEventListener('queue-view-change',poll);
 dialog.addEventListener('close',poll);
})();
