(() => {
 const dialog=$('steamMarketDialog'),panel=$('marketRecordsPanel'),mc=window.marketCurrency;
 panel.innerHTML=`
  <div class="market-inline-bar">
   <label class="market-search-field">${icon('search')}<input id="recordSearch" type="search" placeholder="搜索物品、账号或消息" aria-label="搜索市场任务记录"></label>
   <select id="recordAccount" aria-label="筛选账号"><option value="">全部账号</option></select>
   <select id="recordState" aria-label="筛选结果">
    <option value="">全部结果</option>
    <option value="confirmation">待确认</option>
    <option value="listed">已在售</option>
    <option value="sold">已成交</option>
    <option value="confirmation_sent">确认已发送</option>
    <option value="partial">部分完成 / 失败</option>
    <option value="waiting_price">等待售价</option>
    <option value="sale_rejected">出售被拒绝</option>
    <option value="unknown">结果未确定</option>
    <option value="stopped">已停止</option>
   </select>
   <button id="refreshMarketRecords" type="button" class="outline">${icon('refresh')}刷新</button>
   <button id="exportMarketRecords" type="button" class="outline">${icon('download')}导出</button>
   <span id="marketRecordStatus" class="hint" role="status"></span>
  </div>
  <details id="recordMoreFilters" class="market-record-options disclosure">
   <summary>
    <span>更多筛选（类型 / 日期）</span>
    <span id="recordActiveFilters" class="hint"></span>
    <button id="clearRecordFilters" type="button" class="quiet" hidden>清除筛选</button>
   </summary>
   <div class="market-record-filters">
    <label class="field">类型<select id="recordType"><option value="">全部类型</option><option value="sale">登记与上架</option><option value="steam_sale">Steam 出售</option><option value="confirmation">市场确认</option></select></label>
    <label class="field">开始日期<input id="recordFrom" type="date"></label>
    <label class="field">结束日期<input id="recordTo" type="date"></label>
   </div>
  </details>
  <div class="steam-table">
   <table>
    <thead>
     <tr>
      <th class="num">时间</th>
      <th>客户端 / 账号</th>
      <th>商品</th>
      <th class="num">数量</th>
      <th>结果</th>
      <th class="num">金额（原币）</th>
      <th>操作</th>
     </tr>
    </thead>
    <tbody id="marketRecordRows"></tbody>
   </table>
   <div id="marketRecordEmpty" class="empty" hidden>暂无符合筛选条件的记录。</div>
  </div>
  <div class="market-page-footer">
   <span id="recordTotal"></span>
   <div class="pagination-group">
    <button id="recordPrev" type="button">上一页</button>
    <span id="recordPage"></span>
    <button id="recordNext" type="button">下一页</button>
   </div>
  </div>
  <section id="marketRecordDetails" class="market-record-details" hidden></section>`;

 const label=v=>mc.statusInfo(v).text,date=n=>mc.fullTime(n),money=mc.money;
 const shortenUuids=text=>String(text||'').replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi,m=>'…'+m.slice(-8));
 let data={items:[]},cursors=[''],page=0,until=0,loading,generation=0,timer,detailId='',exporting=false,statusTimer=null;
 const active=()=>dialog.open&&dialog.dataset.marketTab==='records';
 function flashStatus(msg,isError=false){
  clearTimeout(statusTimer);
  const el=$('marketRecordStatus');
  el.textContent=msg||'';
  el.classList.toggle('error',!!isError&&!!msg);
  if(msg&&!isError)statusTimer=setTimeout(()=>{el.textContent='';},4000);
 }
 function query(){return {presentation:'items',account:$('recordAccount').value,type:$('recordType').value,state:$('recordState').value,search:$('recordSearch').value,from:$('recordFrom').value?new Date($('recordFrom').value+'T00:00:00').getTime():'',to:$('recordTo').value?new Date($('recordTo').value+'T23:59:59.999').getTime():''};}
 const get=q=>api('market-records?'+new URLSearchParams(q));
 function updateFilterSummary(){
  const parts=[];
  const acctSel=$('recordAccount');
  if(acctSel.value){const opt=acctSel.selectedOptions[0];parts.push('账号 '+(opt?opt.textContent:acctSel.value));}
  const typeSel=$('recordType');
  if(typeSel.value){const opt=typeSel.selectedOptions[0];parts.push(opt?opt.textContent:typeSel.value);}
  const stateSel=$('recordState');
  if(stateSel.value){const opt=stateSel.selectedOptions[0];parts.push(opt?opt.textContent:stateSel.value);}
  const fromVal=$('recordFrom').value,toVal=$('recordTo').value;
  if(fromVal&&toVal)parts.push(`${fromVal} 至 ${toVal}`);
  else if(fromVal)parts.push(`自 ${fromVal}`);
  else if(toVal)parts.push(`至 ${toVal}`);
  const qVal=$('recordSearch').value.trim();
  if(qVal)parts.push(`含「${qVal}」`);
  $('recordActiveFilters').textContent=parts.length?'已筛选：'+parts.join(' · '):'';
  $('clearRecordFilters').hidden=parts.length===0;
 }
 function render(){
  const select=$('recordAccount'),value=select.value;
  select.innerHTML='<option value="">全部账号</option>'+(data.accounts||[]).map(a=>`<option value="${esc(a.steamid)}">${esc(mc.resolveAccountName(a.profile,a.steamid,a.label))}</option>`).join('');
  if(value&&![...select.options].some(o=>o.value===value))select.add(new Option(value,value));
  select.value=value;
  updateFilterSummary();

  const items=data.items||[];
  $('marketRecordRows').innerHTML=items.map(r=>{
   const idHtml=mc.identityHtml({name:r.client||r.account,steamid:r.steamid,profile:r.port||r.profile});
   const pillHtml=mc.statusPill(r.state);
   const rawMsg=r.message||'';
   const shortMsg=shortenUuids(rawMsg);
   const refId=r.opId||r.id||'';
   const showRef=refId&&!rawMsg.includes(refId)&&refId.length>=8;
   const subParts=[shortMsg,showRef?mc.shortId(refId,8):'',r.checkedAt?'回查 '+mc.shortTime(r.checkedAt):'',r.nextCheckAt?'下次 '+mc.shortTime(r.nextCheckAt):''].filter(Boolean);
   const fullTip=[rawMsg,refId?'ID: '+refId:'',r.checkedAt?'回查 '+date(r.checkedAt):'',r.nextCheckAt?'下次 '+date(r.nextCheckAt):''].filter(Boolean).join(' · ');
   const hasMoney=r.buyerFen!=null||r.sellerFen!=null||r.feeFen!=null;
   const moneyCell=hasMoney
    ?`${r.quantity>1?'合计 ':''}${esc(money(r.buyerFen,r.currency))}<small>实收 ${esc(money(r.sellerFen,r.currency))} · 费 ${esc(money(r.feeFen,r.currency))}</small>`
    :`<span class="hint">—</span>`;
   return `<tr>
    <td class="num" title="${esc(date(r.at))}">${esc(mc.shortTime(r.at))}</td>
    <td>${idHtml}</td>
    <td><strong>${esc(r.name)}</strong><small>${esc(label(r.type))}</small></td>
    <td class="num">${esc(mc.count(r.quantity||1))}</td>
    <td>${pillHtml}${subParts.length?`<small title="${esc(fullTip)}">${esc(subParts.join(' · '))}</small>`:''}</td>
    <td class="num">${moneyCell}</td>
    <td><div class="row-buttons"><button type="button" data-record="${esc(r.id)}">查看详情</button></div></td>
   </tr>`;
  }).join('');
  $('marketRecordEmpty').hidden=items.length>0;
  $('recordTotal').textContent=`共 ${mc.count(data.total||0)} 条 · ${mc.count(data.itemTotal??data.total??0)} 件`;
  $('recordPage').textContent=`第 ${page+1} 页`;
  $('recordPrev').disabled=!page;
  $('recordNext').disabled=!data.next;
 }
 async function refresh(){if(!active()||loading)return loading;const gen=generation;const request=(async()=>{try{const next=await get({...query(),cursor:cursors[page],until:page?until:'',limit:25});if(gen!==generation||!active())return;data=next;until=data.until;render();if($('marketRecordStatus').classList.contains('error'))flashStatus('');}catch(e){if(gen===generation&&active())flashStatus(e.message,true);}finally{if(loading===request)loading=null;}})();loading=request;return request;}
 function poll(){generation++;loading=null;clearInterval(timer);if(active()){refresh();timer=setInterval(()=>{if(!document.hidden&&!page&&!detailId)refresh();},5000);}}
 function reset(){page=0;cursors=[''];until=0;detailId='';$('marketRecordDetails').hidden=true;updateFilterSummary();poll();}
 async function detail(id){const gen=generation;const r=await get({...query(),until,id});if(gen!==generation||!active())return;detailId=id;const d=r.details||{};$('marketRecordDetails').innerHTML=`<div class="section-title"><h3>${esc(r.name)} · ${esc(label(r.state))}</h3><button type="button" id="closeRecordDetail">收起</button></div>${d.members?`<div class="steam-table"><table><thead><tr><th class="num">时间</th><th>结果</th><th class="num">买家支付</th><th class="num">卖家所得</th><th>操作</th></tr></thead><tbody>${d.members.map(m=>`<tr><td class="num" title="${esc(date(m.at))}">${esc(mc.shortTime(m.at))}</td><td>${mc.statusPill(m.state)}</td><td class="num">${esc(money(m.buyerFen,m.currency))}</td><td class="num">${esc(money(m.sellerFen,m.currency))}</td><td><div class="row-buttons"><button type="button" data-record="${esc(m.id)}">逐件详情</button></div></td></tr>`).join("")}</tbody></table></div>`:""}${(d.steps||[]).map(s=>`<p><strong>${esc(s.stage)}</strong> · ${esc(label(s.state))} · ${esc(s.message||'')}</p>`).join('')}<p>${esc(r.message)}</p>${r.soldAt?"<p>成交时间（北京时间）："+esc(new Date(r.soldAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}))+"</p>":""}${d.recheck?"<p>最近回查："+esc(date(d.recheck.checkedAt))+" · 下次回查："+esc(date(d.recheck.nextAt))+"</p>":""}${(d.errors||[]).map(e=>`<p>${esc(e)}</p>`).join('')}${d.confirmationSentAt?'<p>确认请求已发送 · '+esc(date(d.confirmationSentAt))+'</p>':''}`;$('marketRecordDetails').hidden=false;$('closeRecordDetail').onclick=()=>{detailId='';$('marketRecordDetails').hidden=true;};$('marketRecordDetails').scrollIntoView({block:'nearest'});}
 $('marketRecordDetails').onclick=safely(e=>{const id=e.target.closest('[data-record]')?.dataset.record;if(id)return detail(id);});
 $('marketRecordRows').onclick=safely(e=>{const id=e.target.closest('[data-record]')?.dataset.record;if(id)return detail(id);});
 for(const id of ['recordAccount','recordType','recordState','recordFrom','recordTo'])$(id).onchange=reset;
 let debounce;$('recordSearch').oninput=()=>{updateFilterSummary();clearTimeout(debounce);debounce=setTimeout(reset,300);};
 $('clearRecordFilters').onclick=e=>{e.preventDefault();e.stopPropagation();$('recordAccount').value='';$('recordType').value='';$('recordState').value='';$('recordSearch').value='';$('recordFrom').value='';$('recordTo').value='';reset();};
 $('refreshMarketRecords').onclick=reset;$('recordPrev').onclick=()=>{page--;poll();};$('recordNext').onclick=()=>{cursors[++page]=data.next;poll();};
 $('exportMarketRecords').onclick=safely(async()=>{if(exporting)return;exporting=true;$('exportMarketRecords').disabled=true;const filters=query(),items=[];let cursor='',anchor=Date.now();try{do{const r=await get({...filters,until:anchor,cursor,limit:100});items.push(...r.items);cursor=r.next;}while(cursor);const url=URL.createObjectURL(new Blob([JSON.stringify({exportedAt:new Date().toISOString(),filters,items},null,2)],{type:'application/json'})),a=document.createElement('a');a.href=url;a.download='SteamHub市场任务记录.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);flashStatus(`已导出 ${mc.count(items.length)} 条记录`);}finally{exporting=false;$('exportMarketRecords').disabled=false;}});
 window.marketRecords={open({account='',type=''}={}){if(account&&![...$('recordAccount').options].some(o=>o.value===account))$('recordAccount').add(new Option(account,account));$('recordAccount').value=account;$('recordType').value=type;window.marketWorkspace.switchTab('records');reset();}};
 window.addEventListener('market-tab-change',poll);dialog.addEventListener('close',poll);
})();
