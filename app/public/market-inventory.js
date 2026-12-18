(() => {
 const dialog=$('steamMarketDialog'),panel=$('marketInventoryPanel'),mc=window.marketCurrency;
 panel.innerHTML=`<div class="market-inline-bar">
  <select id="inventoryAccount" aria-label="选择账号"><option value="">全部可读取账号</option></select>
  <span id="inventoryAuditStatus" class="hint" role="status"></span>
  <button id="inventoryAuditStart" class="primary" type="button" style="margin-left:auto;">${icon('refresh')}刷新库存</button>
 </div>
 <div class="steam-table">
  <table>
   <thead>
    <tr>
     <th>账号</th>
     <th>物品</th>
     <th class="num">资产 ID</th>
     <th>判定</th>
     <th>说明</th>
    </tr>
   </thead>
   <tbody id="inventoryAuditRows"></tbody>
  </table>
  <div id="inventoryAuditEmpty" class="empty"><strong>尚未读取 Steam 库存</strong><p>选择账号后点击右上角「刷新库存」读取精确 Steam 资产。</p></div>
 </div>
 <div class="market-page-footer"><span id="inventoryAuditSummary"></span></div>`;
 const kinds={
  tracked:{text:'已有中控记录',tone:'quiet'},
  manual:{text:'疑似手动登记',tone:'attention'},
  returned:{text:'返库未重挂',tone:'attention'},
  ambiguous:{text:'需人工核对',tone:'attention'},
  ignored:{text:'已忽略',tone:'quiet'}
 };
 let state=null,generation=0,timer=null,loading=false,busy=false;
 const active=()=>dialog.open&&dialog.dataset.marketTab==='inventory';
 function render(){
  const available=state?.accounts||[],select=$('inventoryAccount'),value=select.value;
  select.innerHTML='<option value="">全部可读取账号</option>'+available.map(a=>`<option value="${esc(a.steamid)}">${esc(mc.resolveAccountName(a.profile,a.steamid,a.label||a.steamid))}</option>`).join('');
  select.value=available.some(account=>account.steamid===value)?value:'';
  const accounts=available.filter(account=>!select.value||account.steamid===select.value);
  const counts={manual:0,returned:0,ambiguous:0,ignored:0,tracked:0},failed=accounts.filter(a=>a.error).length;
  const out=[];
  for(const account of accounts){
   const idHtml=mc.identityHtml({name:account.label||account.steamid,steamid:account.steamid,profile:account.profile});
   if(account.error){
    out.push(`<tr><td>${idHtml}</td><td colspan="4"><span class="pill error">读取失败</span> <span class="hint">${esc(account.error)}</span></td></tr>`);
    continue;
   }
   for(const item of account.items||[]){
    const k=kinds[item.kind]||{text:item.kind||'—',tone:'quiet'};
    if(counts[item.kind]!==undefined)counts[item.kind]++;
    out.push(`<tr><td>${idHtml}</td><td>${esc(item.name||item.hash||item.assetid)}</td><td class="num" title="${esc(item.assetid)}">${esc(mc.shortId(item.assetid,8))}</td><td><span class="pill ${k.tone}" title="${esc(item.kind||'')}">${esc(k.text)}</span></td><td>${esc(item.reason||'')}</td></tr>`);
   }
  }
  const hasRead=accounts.some(account=>account.readAt);
  $('inventoryAuditRows').innerHTML=out.join('');
  const emptyEl=$('inventoryAuditEmpty');
  emptyEl.hidden=out.length>0;
  emptyEl.innerHTML=hasRead
   ?'<strong>当前没有可显示的 Steam 库存</strong><p>所选账号本次读取未发现待核对库存项。</p>'
   :'<strong>尚未读取 Steam 库存</strong><p>选择账号后点击右上角「刷新库存」读取精确 Steam 资产。</p>';

  const totalItems=accounts.reduce((total,account)=>total+(account.items?.length||0),0);
  $('inventoryAuditSummary').textContent=`读取 ${mc.count(totalItems)} 项 · 需人工核对 ${mc.count(counts.ambiguous)} 项${failed?` · 读取失败 ${mc.count(failed)} 个账号`:''}`;
  const lastRead=Math.max(0,...accounts.map(account=>account.readAt||0));
  const statusEl=$('inventoryAuditStatus');
  statusEl.textContent=lastRead?`上次读取 ${mc.shortTime(lastRead)}`:'';
  statusEl.title=lastRead?mc.fullTime(lastRead):'';
 }
 async function refresh(){if(!active()||loading||busy)return;loading=true;const gen=generation;try{const next=await api('market-inventory-audit');if(gen!==generation||!active())return;state=next;render();}catch(e){if(gen===generation&&active())$('inventoryAuditStatus').textContent=e.message;}finally{if(gen===generation)loading=false;}}
 function poll(){generation++;loading=false;clearInterval(timer);timer=null;if(!active())return;refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},3000);}
 $('inventoryAuditStart').onclick=safely(async()=>{if(busy)return;busy=true;$('inventoryAuditStart').disabled=true;const gen=++generation;
  try{const steamid=$('inventoryAccount').value;const next=await api('market-inventory-audit',{steamids:steamid?[steamid]:[]});if(gen===generation&&active()){state=next;render();}}
  finally{busy=false;loading=false;$('inventoryAuditStart').disabled=false;}});
 $('inventoryAccount').onchange=render;
 window.marketInventory={open(){window.marketWorkspace.switchTab('inventory');poll();}};
 window.addEventListener('market-tab-change',poll);dialog.addEventListener('close',poll);
})();
