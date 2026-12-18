/* Adapted from Cyber steam-market.js: identical manual table/preview surface,
 * one refresh in flight, generation fences and submit-once task handoff. */
(()=>{
 'use strict';const dialog=$('steamMarketDialog'),active=()=>dialog.open&&dialog.dataset.marketTab==='scan',market=window.TBHMarket,mc=window.marketCurrency;
 let current={items:[]},selected=new Set(),timer=null,generation=0,loading=null,preview=null,submitting=false,scanning=false;
 const key=item=>item.profile+':'+item.assetid,money=mc.money;
 const scanPanel=$('marketScanPanel'),scanTableWrap=scanPanel?.querySelector('.steam-table');
 if(scanTableWrap){
  const ths=scanTableWrap.querySelectorAll('thead th');
  for(const idx of [4,5,6])ths[idx]?.classList.add('num');
  if(!$('steamMarketEmpty')){
   const emptyEl=document.createElement('div');emptyEl.id='steamMarketEmpty';emptyEl.className='empty';
   emptyEl.innerHTML='<strong>尚未读取可售库存</strong><p>点击左上角「读取库存」查看可读取账号的精确 Steam 资产。</p>';
   scanTableWrap.append(emptyEl);
  }
 }
 const scanBtn=$('scanSteamMarket');if(scanBtn&&!scanBtn.querySelector('svg'))scanBtn.insertAdjacentHTML('afterbegin',icon('refresh'));
 const visible=()=>current.items.filter(item=>!$('steamOnlyValuable').checked||!Number.isSafeInteger(item.fen)||item.fen>(Number.isSafeInteger(item.effectiveThresholdFen)?item.effectiveThresholdFen:0));
 const listingAmount=value=>{if(typeof value==='string'){if(!/^[1-9]\d*$/.test(value))return null;value=Number(value);}return Number.isSafeInteger(value)&&value>0?value:null;};
 const currentInventory=item=>Number.isFinite(item.readAt)&&market.inventoryReadAt(item.profile)===item.readAt;
 const eligible=item=>(item.available||item.draftAvailable)&&currentInventory(item)&&!!item.hash&&Number.isSafeInteger(item.fen)&&item.fen>0&&listingAmount(item.amount)!==null;
 function selection(){const rows=visible().filter(eligible),n=rows.filter(row=>selected.has(key(row))).length;
  $('steamMarketAll').checked=rows.length>0&&n===rows.length;$('steamMarketAll').indeterminate=n>0&&n<rows.length;
  $('marketSelection').textContent='已选 '+mc.count(selected.size)+' 件';$('prepareGameSale').disabled=!selected.size||submitting;$('exportSteamMarket').disabled=!selected.size;}
 function render(){const eligibleKeys=new Set(current.items.filter(eligible).map(key));selected=new Set([...selected].filter(id=>eligibleKeys.has(id)));
  const rows=visible();
  $('steamMarketRows').innerHTML=rows.map(item=>'<tr><td><input data-market-check="'+esc(key(item))+'" type="checkbox" '+(selected.has(key(item))?'checked':'')+' '+(!eligible(item)?'disabled':'')+' aria-label="选择 '+esc(item.name)+'"></td><td>'+mc.identityHtml({name:item.client,steamid:item.steamid,profile:item.profile})+'</td><td><strong>'+esc(item.name)+'</strong><small>'+esc(item.hash||'等待精确映射')+'</small></td><td>Steam 库存</td><td class="num">'+esc(mc.count(item.amount))+'</td><td class="num">'+esc(money(item.fen,item.currency))+'</td><td class="num">'+esc(money(item.draft?.buyerFen??item.fen,item.currency))+'<small>本地报价与费用预览</small></td><td><span class="pill '+(eligible(item)?'quiet':'attention')+'">'+esc(item.status)+'</span></td></tr>').join('');
  const emptyEl=$('steamMarketEmpty');
  if(emptyEl){
   emptyEl.hidden=rows.length>0;
   emptyEl.innerHTML=current.items.length
    ?'<strong>当前筛选条件下暂无资产</strong><p>可取消勾选「隐藏低价资产」查看全部已读取资产。</p>'
    :'<strong>尚未读取到可售 Steam 资产</strong><p>点击左上角「读取库存」获取可读取账号的精确 Steam 资产。</p>';
  }
  $('steamMarketStatus').textContent=current.total?('已尝试 '+mc.count(current.completed)+' / '+mc.count(current.total)+' 个可读取账号 · '+mc.count(current.items.length)+' 件精确 Steam 资产'):'';
  $('steamMarketErrors').textContent=(current.errors||[]).join('；');selection();}
 async function refresh(force=false){if(!active())return;if(loading){if(!force)return loading;const epoch=generation;await loading;if(epoch!==generation||!active())return;}const epoch=generation;const work=(async()=>{try{const next=await market.scanView(force);if(epoch!==generation||!active())return;current=next;render();}
  catch(error){if(epoch===generation&&active())$('steamMarketStatus').textContent=error.message;}finally{if(loading===work)loading=null;}})();loading=work;return work;}
 function poll(){generation++;loading=null;clearInterval(timer);if(active()){refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},5000);}}
 function clearPreview(){preview=null;$('marketBatchPreview').hidden=true;}
 $('scanSteamMarket').onclick=safely(async()=>{if(scanning)return;scanning=true;$('scanSteamMarket').disabled=true;try{await refresh(true);}finally{scanning=false;$('scanSteamMarket').disabled=false;}});
 $('steamOnlyValuable').onchange=render;$('steamMarketAll').onchange=event=>{for(const item of visible().filter(eligible))event.target.checked?selected.add(key(item)):selected.delete(key(item));render();};
 $('steamMarketRows').onchange=event=>{const id=event.target.dataset.marketCheck;if(id){event.target.checked?selected.add(id):selected.delete(id);selection();}};
 $('prepareGameSale').onclick=()=>{const items=current.items.filter(item=>selected.has(key(item)));if(!items.length||items.some(item=>!eligible(item)))return;
  preview={items:structuredClone(items.map(item=>({...item,amount:listingAmount(item.amount)}))),expiresAt:Date.now()+120000,batchId:crypto.randomUUID?crypto.randomUUID():'tbh-'+Date.now()+'-'+Math.random().toString(36).slice(2)};
  $('marketBatchSummary').innerHTML='<p>固定清单 '+mc.count(items.length)+' 件，保存后可在记录页查看模拟草稿。</p><div class="steam-table"><table><thead><tr><th>账号</th><th>商品</th><th class="num">数量</th><th class="num">当前报价</th></tr></thead><tbody>'+items.map(item=>'<tr><td>'+esc(item.client)+'</td><td>'+esc(item.hash)+'</td><td class="num">'+esc(mc.count(item.amount))+'</td><td class="num">'+esc(money(item.draft?.buyerFen??item.fen,item.currency))+'</td></tr>').join('')+'</tbody></table></div>';
  $('marketBatchPreview').hidden=false;$('submitMarketBatch').disabled=false;$('marketBatchPreview').scrollIntoView({block:'nearest'});};
 $('submitMarketBatch').onclick=safely(async()=>{if(!preview||submitting)return;if(preview.expiresAt<=Date.now()){clearPreview();throw Error('核对已过期，请重新读取行情。');}
  const plan=preview;clearPreview();submitting=true;$('submitMarketBatch').disabled=true;selection();let submitted=0;
  try{
   if(plan.items.some(item=>!item.draftAvailable||!currentInventory(item)))throw Error('本地售价草稿未就绪，请重新读取库存。');
   for(const item of plan.items){await market.request('market/draft',{profile:item.profile,assetid:item.assetid});selected.delete(key(item));submitted++;}
   toast('已保存 '+submitted+' 件模拟售价草稿，请查看记录。');await market.refresh();}
  catch(error){toast('已有 '+submitted+' 件提交；其余或未知任务请核对记录，不会自动重发。',true);throw error;}
  finally{submitting=false;selection();render();}});
 $('cancelMarketBatch').onclick=clearPreview;
 const recheckBtn=$('recheckMarketSales');if(recheckBtn)recheckBtn.onclick=()=>window.marketWorkspace.switchTab('records');
 $('exportSteamMarket').onclick=()=>{const items=current.items.filter(item=>selected.has(key(item))).map(item=>({profile:item.profile,hash:item.hash,amount:item.amount,currency:item.currency,fen:item.draft?.buyerFen??item.fen}));
  if(!items.length)return;const url=URL.createObjectURL(new Blob([JSON.stringify({mode:'draft',items},null,2)],{type:'application/json'})),a=document.createElement('a');a.href=url;a.download='A3市场售价草稿.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);};
 $('closeSteamMarket').onclick=()=>window.TBHPages.close(dialog);dialog.addEventListener('close',()=>{poll();clearPreview();});window.addEventListener('market-tab-change',poll);
})();
