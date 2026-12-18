(() => {
 const dialog=$('overviewDialog'),income=$('dailyIncomeSection');
 if(!dialog||!income||$('priceHistorySection'))return;
 const subtitle=dialog.querySelector('p.hint');
 const tabs=document.createElement('nav');tabs.id='statisticsTabs';tabs.className='statistics-tabs';tabs.setAttribute('role','tablist');tabs.setAttribute('aria-label','数据统计页面');
 tabs.innerHTML='<button id="statisticsIncomeTab" type="button" role="tab" aria-selected="true" aria-controls="dailyIncomeSection" tabindex="0" data-statistics-tab="income">收益概览</button><button id="statisticsPriceTab" type="button" role="tab" aria-selected="false" aria-controls="priceHistorySection" tabindex="-1" data-statistics-tab="price">物价曲线</button>';
 const section=document.createElement('section');section.id='priceHistorySection';section.hidden=true;section.setAttribute('role','tabpanel');section.setAttribute('aria-labelledby','statisticsPriceTab');section.dataset.view='index';
 section.innerHTML=`<div class="price-toolbar" data-view="index" hidden><div class="price-mode" role="group" aria-label="价格视图"><button type="button" data-price-mode="index" class="active">综合指数</button><button type="button" data-price-mode="product">单品价格</button></div><label class="price-product-field" hidden><input id="priceProductSearch" type="search" placeholder="搜索商品名称" aria-label="商品搜索"></label><label class="price-product-field" hidden><select id="priceProductSelect" aria-label="选择要查看的商品"></select></label><div class="price-range" role="group" aria-label="时间范围"><button type="button" data-price-hours="24">24 小时</button><button type="button" data-price-hours="168" class="active">7 天</button><button type="button" data-price-hours="720">30 天</button></div><button type="button" id="priceHistoryRefresh">刷新</button><span id="priceHistoryStatus" class="hint" role="status"></span></div><div id="priceHistoryMetrics" class="price-metrics"></div><section class="price-chart"><div class="price-chart-title"><div><h3 id="priceChartTitle">综合库存物价指数</h3><p id="priceChartSubtitle" class="hint">固定活跃库存篮子 · 件数加权 · 报价齐备时 = 100</p></div><div class="price-chart-actions"><span id="priceChartLegend" class="daily-legend"></span><button type="button" id="priceFitDomain" class="quiet" aria-pressed="false" title="缩放横轴至首个有效采样点">有效采样区间</button><div class="price-smoothing" role="group" aria-label="曲线显示"><button type="button" data-price-smoothing="step">阶梯</button><button type="button" data-price-smoothing="smooth" class="active">平滑</button></div></div></div><div id="priceHistoryChart" class="price-chart-body"></div></section>`;
 income.before(tabs,section);
 const statisticsTopbar=document.createElement('div');statisticsTopbar.className='statistics-topbar';section.before(statisticsTopbar);statisticsTopbar.append(tabs);
 const incomeToolbar=income.querySelector('.daily-toolbar');
 const priceToolbar=section.querySelector('.price-toolbar');
 statisticsTopbar.append(incomeToolbar,priceToolbar);
 $('priceHistoryRefresh').insertAdjacentHTML('afterbegin',icon('refresh'));
 function metricMarkup(items,glyphs){return items.map(([label,value,cls],index)=>`<div class="summary-metric" data-tone="${index===0?'accent':'neutral'}"><span class="summary-metric-icon">${icon(glyphs[index])}</span><div class="summary-metric-copy"><span>${label}</span><strong class="${cls}">${value}</strong></div></div>`).join('');}
 let activeTab='income',view='index',smoothing='smooth',fitDomain=false,products=[],selectedHash='',data=null,loading=false,generation=0,timer=null,searchTimer=null,hours=168;
 const curId=()=>Number(data?.currency)||23;
 const curLabel=()=>window.marketCurrency?.label?.(curId())||(curId()===1?'USD':'CNY');
 const money=fen=>fen==null?'—':(window.marketCurrency?.money?window.marketCurrency.money(fen,curId()):'¥'+(fen/100).toFixed(2));
 const signed=fen=>fen==null?'—':`${fen>0?'+':''}${(fen/100).toFixed(2)}`,pct=value=>value==null?'—':`${value>0?'+':''}${value.toFixed(2)}%`;
 const time=at=>new Date(at).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
 const searchText=()=>$('priceProductSearch').value.trim().toLowerCase();
 function syncSubtitle(notify=false){const next=activeTab==='price'?`${curLabel()} 价格库 · 当前物品最低在售价与历史采样 · 北京时间`:'全部账号 · 成交净收益折算 CNY · 北京时间';const changed=subtitle.textContent!==next;subtitle.textContent=next;if(notify&&changed)window.dispatchEvent(new CustomEvent('statistics-tab-change',{detail:{tab:activeTab}}));}
 function syncTimer(){clearInterval(timer);timer=null;if(dialog.open&&activeTab==='price')timer=setInterval(()=>{if(!document.hidden)refresh(true);},30000);}
 function renderLegend(){
  const el=$('priceChartLegend');if(!el)return;
  if(smoothing==='smooth'){
   el.innerHTML='<span><i class="daily-swatch"></i>平滑趋势</span><span><i class="daily-swatch daily-previous"></i>原始阶梯</span>';
  }else{
   el.innerHTML='<span><i class="daily-swatch"></i>原始阶梯</span>';
  }
 }
 function syncFitButton(series){
  const btn=$('priceFitDomain');if(!btn)return;
  const canFit=Array.isArray(series)&&series.length>=2;
  btn.disabled=!canFit;
  btn.setAttribute('aria-pressed',String(fitDomain&&canFit));
  btn.classList.toggle('active',fitDomain&&canFit);
 }
 function setTab(tab){
  if(!['income','price'].includes(tab))return;
  generation++;loading=false;$('priceHistoryRefresh').disabled=false;
  activeTab=tab;
  for(const button of tabs.querySelectorAll('[data-statistics-tab]')){const selected=button.dataset.statisticsTab===tab;button.setAttribute('aria-selected',String(selected));button.tabIndex=selected?0:-1;}
  income.hidden=tab!=='income';section.hidden=tab!=='price';
  incomeToolbar.hidden=tab!=='income';
  priceToolbar.hidden=tab!=='price';
  syncSubtitle();
  syncTimer();window.dispatchEvent(new CustomEvent('statistics-tab-change',{detail:{tab}}));if(tab==='price')refresh();
 }
 function fillProducts(){
  const query=searchText(),matches=products.filter(product=>!query||product.name.toLowerCase().includes(query));
  if(selectedHash&&!matches.some(product=>product.hash===selectedHash))selectedHash=matches[0]?.hash||'';
  $('priceProductSelect').innerHTML=matches.map(product=>`<option value="${esc(product.hash)}" ${product.hash===selectedHash?'selected':''}>${esc(product.name)} · ${money(product.latestFen)}${product.active?'':' · 历史'}</option>`).join('')||'<option value="">没有匹配商品</option>';
  if(!selectedHash&&matches[0])selectedHash=matches[0].hash;
 }
 function renderMetrics(product){
  const changeClass=product.changeFen>0?'price-up':product.changeFen<0?'price-down':'';
  $('priceHistoryMetrics').innerHTML=metricMarkup([
   ['最新最低在售价',money(product.latestFen),''],
   ['区间变化',`${signed(product.changeFen)} / ${pct(product.changePercent)}`,changeClass],
   ['区间最高 / 最低',`${money(product.highFen)} / ${money(product.lowFen)}`,''],
   ['有效样本',`${product.samples}<span>个</span>`,'']
  ],['wallet','chart','layers','receipt']);
  $('priceChartTitle').textContent=product.name;
  $('priceChartSubtitle').textContent=`最新报价 ${time(product.latestAt)} · ${curLabel()}`;
 }
 function renderIndex(){
  const index=data?.index;fillProducts();
  $('priceChartTitle').textContent='综合库存物价指数';
  $('priceChartSubtitle').textContent=`固定活跃库存篮子 · 库存件数加权 · ${curLabel()} · 报价齐备时 = 100`;
  if(!index){syncFitButton([]);$('priceHistoryMetrics').replaceChildren();$('priceHistoryChart').innerHTML='<p class="price-empty empty">价格库还没有足够的基线报价</p>';return;}
  if(index.coveredFrom>data.from)$('priceChartSubtitle').textContent+=` · ${time(index.coveredFrom)} 之前缺少完整篮子报价`;
  const cls=index.changePercent>0?'price-up':index.changePercent<0?'price-down':'';
  $('priceHistoryMetrics').innerHTML=metricMarkup([
   ['当前指数',Number(index.current).toFixed(2),cls],
   ['区间变化',`${index.changePercent>0?'+':''}${Number(index.changePercent).toFixed(2)}%`,cls],
   ['纳入范围',`${index.productsIncluded}<span>个商品</span> / ${index.itemsWeighted}<span>件</span>`,''],
   ['区间最高 / 最低',`${Number(index.high).toFixed(2)} / ${Number(index.low).toFixed(2)}`,'']
  ],['chart','pulse','layers','receipt']);
  chart(index.series,{kind:'index',title:'综合库存物价指数',meta:`起点 100 · 当前 ${Number(index.current).toFixed(2)}`});
 }
 function smoothSeries(series,kind){
  if(series.length<3)return series;
  const radius=kind==='index'?2:1;
  return series.map((point,index)=>{
   if(index===0||index===series.length-1)return [point[0],Number(point[1])];
   let sum=0,count=0;
   for(let at=Math.max(0,index-radius);at<=Math.min(series.length-1,index+radius);at++){
    const value=Number(series[at][1]);if(!Number.isFinite(value))continue;sum+=value;count++;
   }
   const value=count?sum/count:Number(point[1]);
   return [point[0],kind==='index'?Math.round(value*100)/100:Math.round(value)];
  });
 }
 function curvePath(points){
  if(points.length<2)return points.length?`M${points[0].x.toFixed(2)} ${points[0].y.toFixed(2)}`:'';
  const deltas=[],slopes=[];
  for(let i=0;i<points.length-1;i++){
   const dx=Math.max(.0001,points[i+1].x-points[i].x);deltas.push((points[i+1].y-points[i].y)/dx);
  }
  slopes[0]=deltas[0];slopes[points.length-1]=deltas.at(-1);
  for(let i=1;i<points.length-1;i++)slopes[i]=deltas[i-1]*deltas[i]<=0?0:(deltas[i-1]+deltas[i])/2;
  for(let i=0;i<deltas.length;i++){
   if(deltas[i]===0){slopes[i]=0;slopes[i+1]=0;continue;}
   const limit=Math.abs(deltas[i])*3;
   if(Math.abs(slopes[i])>limit)slopes[i]=Math.sign(slopes[i])*limit;
   if(Math.abs(slopes[i+1])>limit)slopes[i+1]=Math.sign(slopes[i+1])*limit;
  }
  let path=`M${points[0].x.toFixed(2)} ${points[0].y.toFixed(2)}`;
  for(let i=0;i<points.length-1;i++){
   const dx=points[i+1].x-points[i].x,c1x=points[i].x+dx/3,c2x=points[i+1].x-dx/3,c1y=points[i].y+slopes[i]*dx/3,c2y=points[i+1].y-slopes[i+1]*dx/3;
   path+=` C${c1x.toFixed(2)} ${c1y.toFixed(2)} ${c2x.toFixed(2)} ${c2y.toFixed(2)} ${points[i+1].x.toFixed(2)} ${points[i+1].y.toFixed(2)}`;
  }
  return path;
 }
 function stepPath(points){
  if(!points.length)return '';
  let path=`M${points[0].x.toFixed(2)} ${points[0].y.toFixed(2)}`;
  for(let i=1;i<points.length;i++)path+=` H${points[i].x.toFixed(2)} V${points[i].y.toFixed(2)}`;
  return path;
 }
 function chart(series,{kind,title,meta}){
  series=series||[];syncFitButton(series);renderLegend();
  const width=Math.max(320,Math.round($('priceHistoryChart').clientWidth||900)),w=width,h=width<600?270:340,left=width<600?54:74,right=width<600?18:30,top=28,bottom=48;
  if(!series.length){$('priceHistoryChart').innerHTML='<p class="price-empty empty">暂无价格样本</p>';return;}
  const useFit=fitDomain&&series.length>=2;
  const from=useFit?series[0][0]:data.from,to=useFit?Math.max(series.at(-1)[0],from+60000):data.to;
  const values=series.map(point=>Number(point[1])),rawMin=Math.min(...values),rawMax=Math.max(...values),spread=Math.max(kind==='index'?.1:1,rawMax-rawMin),min=Math.max(0,kind==='index'?rawMin-spread*.18:Math.floor(rawMin-spread*.18)),max=kind==='index'?rawMax+spread*.18:Math.ceil(rawMax+spread*.18),span=Math.max(kind==='index'?.01:1,max-min);
  const x=at=>left+(Math.min(to,Math.max(from,at))-from)/Math.max(1,to-from)*(w-left-right),y=fen=>h-bottom-(fen-min)/span*(h-top-bottom);
  const rawPoints=series.map(([at,fen])=>({at,fen,x:x(at),y:y(fen)}));
  const points=(smoothing==='smooth'?smoothSeries(series,kind):series).map(([at,fen])=>({at,fen,x:x(at),y:y(fen)}));
  const rawPath=stepPath(rawPoints),path=smoothing==='smooth'?curvePath(points):rawPath;
  const area=path+` L${points.at(-1).x.toFixed(2)} ${h-bottom} L${points[0].x.toFixed(2)} ${h-bottom} Z`;
  const yTicks=Array.from({length:5},(_,i)=>{const value=min+span*i/4,yy=y(value),label=kind==='index'?Number(value).toFixed(2):money(Math.round(value));return `<line x1="${left}" x2="${w-right}" y1="${yy}" y2="${yy}" class="price-grid"/><text x="${left-12}" y="${yy+4}" text-anchor="end">${label}</text>`;}).join('');
  const xTickCount=width<600?4:6,shortSpan=(to-from)<=36*3600000;
  const xTicks=Array.from({length:xTickCount},(_,i)=>{const at=from+(to-from)*i/(xTickCount-1),label=shortSpan?new Date(at).toLocaleTimeString('zh-CN',{timeZone:'Asia/Shanghai',hour:'2-digit',minute:'2-digit',hour12:false}):new Date(at).toLocaleDateString('zh-CN',{timeZone:'Asia/Shanghai',month:'2-digit',day:'2-digit'});return `<text x="${x(at)}" y="${h-14}" text-anchor="middle">${label}</text>`;}).join('');
  const dots=points.length<=90?rawPoints.map(point=>`<circle cx="${point.x}" cy="${point.y}" r="2.4" class="price-point"/>`).join(''):'';
  const raw=smoothing==='smooth'&&rawPoints.length>2?`<path d="${rawPath}" class="price-line-raw"/>`:'';
  $('priceHistoryChart').innerHTML=`<svg viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(title)}最近${hours===24?'24小时':hours===168?'7天':'30天'}${smoothing==='smooth'?'平滑':'阶梯'}曲线"><title>${esc(title)}；${esc(meta||'')}</title>${yTicks}${xTicks}<path d="${area}" class="price-area"/>${raw}<path d="${path}" class="price-line"/>${dots}<circle cx="${points.at(-1).x}" cy="${points.at(-1).y}" r="4.5" class="price-latest"/></svg>`;
 }
 function render(){
  section.dataset.view=view;
  priceToolbar.dataset.view=view;
  for(const field of priceToolbar.querySelectorAll('.price-product-field'))field.hidden=view!=='product';
  for(const button of priceToolbar.querySelectorAll('[data-price-mode]'))button.classList.toggle('active',button.dataset.priceMode===view);
  renderLegend();
  if(view==='index'){renderIndex();return;}
  const product=data?.product||null;fillProducts();
  if(!product){syncFitButton([]);$('priceHistoryMetrics').replaceChildren();$('priceHistoryChart').innerHTML='<p class="price-empty empty">价格库还没有可显示的商品</p>';return;}
  renderMetrics(product);chart(product.series,{kind:'money',title:product.name,meta:`${curLabel()} 最低在售价；最新${money(product.latestFen)}`});
 }
 async function refresh(quiet=false){
  if(!dialog.open||activeTab!=='price'||(quiet&&loading))return;
  const current=++generation;loading=true;$('priceHistoryRefresh').disabled=true;if(!quiet)$('priceHistoryStatus').textContent='正在读取价格库…';
  try{
   const params={hours};if(view==='product'&&selectedHash)params.hash=selectedHash;
   const next=await api('market-price-history?'+new URLSearchParams(params));if(current!==generation||!dialog.open||activeTab!=='price')return;
   data=next;products=next.products||[];syncSubtitle(true);
   if(view==='product'){
    if(!selectedHash){selectedHash=products.find(product=>product.active)?.hash||products[0]?.hash||'';if(selectedHash&&!next.product){loading=false;$('priceHistoryRefresh').disabled=false;await refresh();return;}}
    else if(!next.product){selectedHash=products[0]?.hash||'';if(selectedHash){loading=false;$('priceHistoryRefresh').disabled=false;await refresh();return;}}
   }
   $('priceHistoryStatus').textContent=`${products.filter(product=>product.active).length} 活跃 · ${next.index?.itemsWeighted||0} 件 · ${time(next.generatedAt).slice(-8,-3)} 更新`;render();
  }catch(error){
   if(current===generation&&dialog.open){data=null;selectedHash='';syncFitButton([]);$('priceHistoryMetrics').replaceChildren();$('priceHistoryChart').innerHTML='<p class="price-empty empty">价格库读取失败，请稍后重试</p>';$('priceHistoryStatus').textContent=error.message;}
  }finally{if(current===generation){loading=false;$('priceHistoryRefresh').disabled=false;}}
 }
 tabs.onclick=event=>{const button=event.target.closest('[data-statistics-tab]');if(button)setTab(button.dataset.statisticsTab);};
 tabs.onkeydown=event=>{const buttons=[...tabs.querySelectorAll('[data-statistics-tab]')],at=buttons.indexOf(document.activeElement);if(at<0)return;let next=null;if(['ArrowLeft','ArrowRight','Home','End'].includes(event.key)){event.preventDefault();next=event.key==='Home'?0:event.key==='End'?buttons.length-1:event.key==='ArrowLeft'?(at+buttons.length-1)%buttons.length:(at+1)%buttons.length;buttons[next].focus();setTab(buttons[next].dataset.statisticsTab);}};
 for(const button of priceToolbar.querySelectorAll('[data-price-mode]'))button.onclick=()=>{view=button.dataset.priceMode;if(data)data.view=view;if(view==='index'){render();if(!data?.index)refresh();return;}fillProducts();render();if(selectedHash)refresh();};
 $('priceProductSearch').oninput=()=>{if(view!=='product')return;fillProducts();clearTimeout(searchTimer);if(!selectedHash){data=null;syncFitButton([]);$('priceHistoryMetrics').replaceChildren();$('priceChartTitle').textContent='没有匹配商品';$('priceChartSubtitle').textContent='请调整搜索条件';$('priceHistoryChart').innerHTML='<p class="price-empty empty">没有匹配商品</p>';$('priceHistoryStatus').textContent='';return;}searchTimer=setTimeout(()=>refresh(),250);};
 $('priceProductSelect').onchange=event=>{selectedHash=event.target.value;if(view==='product')refresh();};
 $('priceHistoryRefresh').onclick=()=>refresh();
 $('priceFitDomain').onclick=()=>{fitDomain=!fitDomain;if(data)render();};
 for(const button of section.querySelectorAll('[data-price-smoothing]'))button.onclick=()=>{smoothing=button.dataset.priceSmoothing;for(const item of section.querySelectorAll('[data-price-smoothing]'))item.classList.toggle('active',item===button);if(data)render();};
 for(const button of priceToolbar.querySelectorAll('[data-price-hours]'))button.onclick=()=>{hours=Number(button.dataset.priceHours)||168;for(const item of priceToolbar.querySelectorAll('[data-price-hours]'))item.classList.toggle('active',item===button);selectedHash='';data=null;refresh();};
 new MutationObserver(()=>{if(!dialog.open){generation++;loading=false;$('priceHistoryRefresh').disabled=false;clearInterval(timer);timer=null;return;}syncTimer();if(activeTab==='price')refresh(true);}).observe(dialog,{attributes:true,attributeFilter:['open']});
 let resizeFrame=null;new ResizeObserver(()=>{cancelAnimationFrame(resizeFrame);resizeFrame=requestAnimationFrame(()=>{if(data&&activeTab==='price'&&dialog.open)render();});}).observe($('priceHistoryChart'));
})();
