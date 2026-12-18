(() => {
 const dialog=$('overviewDialog');if(!dialog||$('dailyIncomeSection'))return;
 dialog.querySelector('h2').textContent='数据统计';
 dialog.querySelector('p.hint').textContent='全部账号 · 成交净收益折算 CNY · 北京时间';
 const section=document.createElement('section');section.id='dailyIncomeSection';section.setAttribute('role','tabpanel');section.setAttribute('aria-labelledby','statisticsIncomeTab');dialog.append(section);
 section.innerHTML=`<div class="daily-toolbar"><label>开始日期 <input type="date" id="dailyIncomeFrom"></label><label>结束日期 <input type="date" id="dailyIncomeTo"></label><button id="dailyIncomeToday" type="button">今天</button><button id="dailyIncomeRefresh" type="button">刷新</button><span id="dailyIncomeStatus" class="hint" role="status"></span></div><div id="dailyIncomeMetrics" class="daily-metrics"></div><div class="daily-chart-grid"><section class="daily-chart"><div class="daily-chart-title"><h3>当日累计收益</h3><span class="hint">00:00–24:00 · CNY</span></div><div id="dailyIncomeChart"></div></section><div class="daily-hourly" id="dailyIncomeHourly"></div></div><div id="dailyIncomeRates" class="hint daily-rates"></div><div class="daily-details"><div class="daily-chart-title"><h3>成交明细</h3><div class="search-field">${icon('search')}<input id="dailyIncomeSearch" type="search" placeholder="搜索账号或物品" aria-label="搜索成交明细"></div></div><div class="daily-table"><table><thead><tr><th>成交时间</th><th>账号</th><th>出售物品</th><th class="num">原币净收入</th><th class="num">折合 CNY</th><th>状态</th></tr></thead><tbody id="dailyIncomeRows"></tbody></table></div></div><details class="daily-coverage disclosure"><summary>数据同步状态</summary><div id="dailyIncomeCoverage"></div></details>`;
 const legend=document.createElement('div');legend.className='daily-legend';legend.id='dailyIncomeLegend';
 const chartTitle=section.querySelector('.daily-chart > .daily-chart-title'),chartHeading=document.createElement('div');chartHeading.className='daily-chart-heading';chartHeading.append(...chartTitle.children);chartTitle.append(chartHeading,legend);chartHeading.querySelector('.hint').classList.add('daily-chart-range');
 section.querySelector('.daily-chart-title h3').innerHTML=icon('chart')+'累计收益对比';
 section.querySelector('.daily-details h3').insertAdjacentHTML('afterbegin',icon('receipt'));
 const notes=document.createElement('div');notes.className='daily-data-notes';
 section.querySelector('.daily-details .daily-chart-title').after(notes);
 const rateDetails=document.createElement('details');rateDetails.className='daily-rate-details disclosure';rateDetails.innerHTML='<summary>参考汇率 · 非实际提现金额<span id="dailyIncomeRateState"></span></summary>';rateDetails.append($('dailyIncomeRates'));notes.append(rateDetails,section.querySelector('.daily-coverage'));
 $('dailyIncomeToday').insertAdjacentHTML('afterbegin',icon('calendar'));$('dailyIncomeRefresh').insertAdjacentHTML('afterbegin',icon('refresh'));
 let data=null,previous=null,previousError='',loading=false,generation=0,timer,lastChartWidth=0,lastChartHeight=0;
 const today=()=>new Date(Date.now()+28800000).toISOString().slice(0,10);
 const money=n=>n==null?'待换算':(window.marketCurrency?.cny?window.marketCurrency.cny(Math.round(n)):'¥'+(n/100).toFixed(2));
 const origMoney=(currency,fen)=>{
  if(fen==null)return '—';
  const num=(fen/100).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
  return `${currency} ${num}`;
 };
 const time=t=>new Date(t).toLocaleTimeString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}),stamp=t=>new Date(t).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
 const shiftDay=(date,days)=>new Date(Date.parse(date+'T00:00:00Z')+days*86400000).toISOString().slice(0,10);
 const period=d=>(d.durationMinutes||1440)/1440,range=d=>(d.from||d.date)===(d.to||d.date)?(d.from||d.date):(d.from+' 至 '+d.to);
 const previousRange=(from,to)=>{const days=(Date.parse(to)-Date.parse(from))/86400000+1;if(!Number.isInteger(days)||days<1||days>366)throw Error('请选择一年以内的有效日期范围');return {from:shiftDay(from,-days),to:shiftDay(from,-1)};};
 const hours=d=>Math.min((d.durationMinutes||1440)/60,Math.max(0,(d.generatedAt-Date.parse((d.from||d.date)+'T00:00:00+08:00'))/3600000));
 const hourlyValue=d=>d&&hours(d)>0?money(d.totalFen/hours(d))+'/h':'—';
 const hourlyCount=d=>d&&hours(d)>0?(d.count/hours(d)).toFixed(2)+' 件/h':'—';
 const labels=()=>period(data)>1?['所选时段','前一时段']:data.date===new Date(data.generatedAt+28800000).toISOString().slice(0,10)?['今日','昨日']:['当日','前一日'];
 const coverageNote=d=>(d.complete?'全部已核实':'仅含已核实部分，仍有账号等待同步')+(d.missingRates?' · '+d.missingRates+' 笔缺少汇率，未计入收益':'');
 for(const id of ['dailyIncomeFrom','dailyIncomeTo']){$(id).value=today();$(id).max=today();}
 function prevCurveValueAt(curve,minute){
  if(!Array.isArray(curve)||!curve.length)return null;
  let val=curve[0].cnyFen;
  for(const p of curve){if(p.minute<=minute)val=p.cnyFen;else break;}
  return val;
 }
 function chart(){
  const bounds=$('dailyIncomeChart').getBoundingClientRect(),measured=Math.round(bounds.width),height=Math.round(bounds.height),w=Math.max(320,measured||640),h=Math.max(innerWidth<=700?156:172,Math.min(height||172,210)),left=62,right=24,top=22,bottom=28;
  const rough=Math.max(100,data.totalFen||0,previous?.totalFen||0)*1.12/5,power=10**Math.floor(Math.log10(rough)),fraction=rough/power,step=(fraction<=1.5?1:fraction<=2.25?2:fraction<=3.5?2.5:fraction<=7.5?5:10)*power,max=Math.ceil(Math.max(100,data.totalFen||0,previous?.totalFen||0)*1.12/step)*step;
  const x=m=>left+m/(data.durationMinutes||1440)*(w-left-right),y=v=>h-bottom-v/max*(h-top-bottom);lastChartWidth=measured;lastChartHeight=height;
  const line=curve=>curve.map((p,i)=>(i?' H':'M')+x(p.minute).toFixed(2)+(i?' V':' ')+y(p.cnyFen).toFixed(2)).join(''),path=line(data.curve);
  const digits=step%100===0?0:step%10===0?1:2;
  const lines=Array.from({length:Math.round(max/step)+1},(_,i)=>{const n=step*i,yy=y(n);return `<line x1="${left}" x2="${w-right}" y1="${yy}" y2="${yy}" class="daily-grid"/><text class="daily-axis-value" x="${left-12}" y="${yy+4}" text-anchor="end">${(n/100).toLocaleString('zh-CN',{minimumFractionDigits:0,maximumFractionDigits:digits})}</text>`;}).join('');
  const minutes=period(data)>1?Array.from({length:Math.min(6,period(data))+1},(_,i)=>Math.floor(period(data)*i/Math.min(6,period(data)))*1440):[0,240,480,720,960,1200,1440];
  const ticks=minutes.map(m=>`<text x="${x(m)}" y="${h-10}" text-anchor="middle">${period(data)>1?shiftDay(data.from,Math.round(m/1440)).slice(5):String(m/60).padStart(2,'0')+':00'}</text>`).join('');
  const last=data.curve.at(-1),area=path+` L${x(last.minute)} ${h-bottom} L${left} ${h-bottom} Z`;
  const pointAt=Date.parse((data.from||data.date)+'T00:00:00+08:00')+last.minute*60000,pointLabel=(period(data)>1?new Date(pointAt+28800000).toISOString().slice(5,10)+' ':'')+time(pointAt).slice(0,5),pointX=x(last.minute),pointY=y(last.cnyFen),labelLeft=pointX>w-130,labelX=labelLeft?pointX-10:pointX+10;
  const minY=top+14,maxY=h-bottom-20;
  let labelY=pointY<top+34?pointY+20:pointY>h-bottom-22?pointY-24:pointY-18;
  const prevFen=previous?prevCurveValueAt(previous.curve,last.minute):null;
  if(prevFen!=null){
   const prevY=y(prevFen);
   if(Math.abs(labelY-prevY)<22){
    const alt=labelY<pointY?pointY+22:pointY-22;
    if(alt>=minY&&alt<=maxY&&Math.abs(alt-prevY)>Math.abs(labelY-prevY))labelY=alt;
    else labelY=Math.min(maxY,Math.max(minY,labelY+(labelY<=prevY?-14:14)));
   }
  }
  labelY=Math.min(maxY,Math.max(minY,labelY));
  const [currentLabel,previousLabel]=labels();
  $('dailyIncomeLegend').innerHTML=`<span><i class="daily-swatch"></i>${currentLabel} ${esc(range(data))} · ${money(data.totalFen)}</span><span><i class="daily-swatch daily-previous"></i>${previousLabel} ${esc(range(previous||previousRange(data.from,data.to)))} · ${previous?money(previous.totalFen):'暂不可用'}</span>`;
  $('dailyIncomeChart').innerHTML=`<svg viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(data.date)}累计收益${money(data.totalFen)}；${previous?esc(previous.date)+'累计收益'+money(previous.totalFen):previousLabel+'数据暂不可用'}"><title>按北京时间对齐每笔成交的累计收益；当日未来时段留空，虚线为前一个等长时段收益</title><text class="daily-axis-unit" x="8" y="14">CNY</text>${lines}${ticks}<path d="${area}" class="daily-area"/><path d="${path}" class="daily-line"/>${previous?`<path d="${line(previous.curve)}" class="daily-line daily-previous-line"/>`:''}<circle cx="${pointX}" cy="${pointY}" r="4" class="daily-point"/><text class="daily-point-value" x="${labelX}" y="${labelY}" text-anchor="${labelLeft?'end':'start'}">${money(last.cnyFen)}</text><text class="daily-point-time" x="${labelX}" y="${labelY+15}" text-anchor="${labelLeft?'end':'start'}">${esc(pointLabel)}</text></svg>`;
 }
 function details(){
  const q=$('dailyIncomeSearch').value.trim().toLowerCase();
  const list=data.rows.filter(r=>!q||(r.account+' '+r.name+' '+r.steamid).toLowerCase().includes(q));
  $('dailyIncomeRows').innerHTML=list.map(r=>`<tr><td>${period(data)>1?'<small>'+esc(new Date(r.soldAt+28800000).toISOString().slice(0,10))+'</small>':''}${esc(time(r.soldAt))}</td><td title="${esc(r.steamid)}"><strong>${esc(r.account)}</strong><small>${esc(r.steamid)}</small></td><td>${esc(r.name)}${r.amount>1?' × '+r.amount:''}</td><td class="num">${esc(origMoney(r.currency,r.sellerFen))}</td><td class="daily-cny num">${money(r.cnyFen)}</td><td><span class="daily-trade-state ${r.state==='sold_held'?'is-held':'is-sold'}"><i aria-hidden="true"></i>${r.state==='sold_held'?'已成交 · 暂扣':'已成交'}</span></td></tr>`).join('')||`<tr><td colspan="6" class="empty">${data.rows.length?'暂无符合条件的成交记录':'所选时段暂无成交记录'}</td></tr>`;
 }
 function render(){
  const hhmm=time(data.generatedAt).slice(0,5);
  const statusEl=$('dailyIncomeStatus');
  if(statusEl){
   const partial=!data.complete,missing=data.missingRates>0;
   const shortText=partial?`已核实部分 · 更新 ${hhmm}`:missing?`缺 ${data.missingRates} 笔汇率 · 更新 ${hhmm}`:`全部已核实 · 更新 ${hhmm}`;
   statusEl.className=`pill ${partial||missing?'attention':'quiet'}`;
   statusEl.textContent=shortText;
   statusEl.title=(data.complete?'所选范围记录已核实':'当前范围为已核实部分，仍有账号等待同步')+(missing?' · '+data.missingRates+' 笔缺少汇率，未计入总额':'')+' · '+time(data.generatedAt)+' 更新';
  }
  $('dailyIncomeMetrics').innerHTML=[['累计净收益',money(data.totalFen),'wallet','accent'],['非暂扣净收益',money(data.availableFen),'database','success'],['其中资金暂扣',money(data.heldFen),'lock','warning'],['成交件数',data.count,'receipt','info']].map(([label,value,name,tone])=>`<div class="summary-metric" data-tone="${tone}"><span class="summary-metric-icon">${icon(name)}</span><div class="summary-metric-copy"><span>${label}</span><strong>${value}</strong></div></div>`).join('');chart();details();
  const [currentLabel,previousLabel]=labels(),elapsed=hours(data),duration=(data.durationMinutes||1440)/60,previousPeriod=previous||previousRange(data.from,data.to);
  section.querySelector('.daily-chart-range').textContent=period(data)>1?range(data):'00:00–24:00';
  $('dailyIncomeHourly').innerHTML=`<div><span>${currentLabel} · 每小时</span><strong>${hourlyValue(data)}</strong><strong class="daily-hourly-count">${hourlyCount(data)}</strong><small>${elapsed===duration?duration+'h':elapsed>0?'已过 '+elapsed.toFixed(1)+'h':'等待统计'} · ${esc(range(data))}</small></div><div class="daily-hourly-previous"><span>${previousLabel} · 每小时</span><strong>${hourlyValue(previous)}</strong><strong class="daily-hourly-count">${hourlyCount(previous)}</strong><small>${duration}h · ${esc(range(previousPeriod))}${previous?'':' · 加载失败：'+esc(previousError)}</small></div>`;
  const currencies=[...new Set([...data.rows,...(previous?.rows||[])].map(r=>r.currency))];
  const fxSummary=currencies.filter(c=>c!=='CNY').map(c=>{const r=data.fx.rates[c];return r?`1 ${c} = ¥${r.rate.toFixed(6)}（${r.date}）`:`${c} 汇率缺失`;}).join('；');
  $('dailyIncomeRates').textContent='按当前参考汇率折算，历史日同样使用此汇率，非实际提现金额 · '+(data.fx.source||'Frankfurter')+' · 获取时间 '+stamp(data.fx.checkedAt)+(data.fx.stale?'（缓存已超过 24 小时）':'')+(fxSummary?' · '+fxSummary:' · 暂无外币成交');
  $('dailyIncomeRateState').textContent=data.fx.stale?' · 缓存已超过 24 小时':'';
  const coverage=d=>'<div class="coverage-list">'+(d.coverage.map(a=>`<p>${esc(a.label)}：${esc(a.message)} · 最近同步 ${a.lastCheckedAt?esc(stamp(a.lastCheckedAt)):'尚未同步'}</p>`).join('')||'<p class="hint">暂无同步记录</p>')+'</div>';
  $('dailyIncomeCoverage').innerHTML=`<h4>${currentLabel} ${esc(range(data))}</h4>${coverage(data)}${previous?`<details class="disclosure"><summary>${previousLabel} ${esc(range(previous))} · ${esc(coverageNote(previous))}</summary>${coverage(previous)}</details>`:''}`;
 }
 function clearView(){data=null;previous=null;for(const id of ['dailyIncomeMetrics','dailyIncomeHourly','dailyIncomeLegend','dailyIncomeChart','dailyIncomeRates','dailyIncomeRateState','dailyIncomeRows','dailyIncomeCoverage'])$(id).replaceChildren();}
 new ResizeObserver(()=>{const bounds=$('dailyIncomeChart').getBoundingClientRect(),width=Math.round(bounds.width),height=Math.round(bounds.height);if(data&&dialog.open&&!section.hidden&&width>0&&(width!==lastChartWidth||height!==lastChartHeight))chart();}).observe($('dailyIncomeChart'));
 async function refresh(){if(loading||!dialog.open||section.hidden)return;for(const id of ['dailyIncomeFrom','dailyIncomeTo'])$(id).max=today();loading=true;const gen=generation;$('dailyIncomeRefresh').disabled=true;try{const query={from:$('dailyIncomeFrom').value,to:$('dailyIncomeTo').value},prior=previousRange(query.from,query.to);const [currentResult,previousResult]=await Promise.allSettled([query,prior].map(q=>api('daily-statistics?'+new URLSearchParams(q))));if(currentResult.status==='rejected')throw currentResult.reason;if(gen===generation&&dialog.open){data=currentResult.value;previous=previousResult.status==='fulfilled'?previousResult.value:null;previousError=previousResult.status==='rejected'?(previousResult.reason?.message||'请求失败'):'';render();}}catch(e){if(gen===generation&&dialog.open){clearView();$('dailyIncomeStatus').className='hint error';$('dailyIncomeStatus').textContent=e.message;}}finally{loading=false;$('dailyIncomeRefresh').disabled=false;if(gen!==generation&&dialog.open&&!section.hidden)refresh();}}
 new MutationObserver(()=>{generation++;clearInterval(timer);if(dialog.open&&!section.hidden){refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},30000);}else clearView();}).observe(dialog,{attributes:true,attributeFilter:['open']});window.addEventListener('statistics-tab-change',event=>{generation++;clearInterval(timer);if(!dialog.open)return;if(event.detail?.tab==='income'&&!section.hidden){refresh();timer=setInterval(()=>{if(!document.hidden)refresh();},30000);}});$('dailyIncomeRefresh').onclick=refresh;for(const id of ['dailyIncomeFrom','dailyIncomeTo'])$(id).onchange=()=>{generation++;clearView();$('dailyIncomeStatus').className='hint';$('dailyIncomeStatus').textContent='正在读取所选范围…';refresh();};$('dailyIncomeToday').onclick=()=>{for(const id of ['dailyIncomeFrom','dailyIncomeTo'])$(id).value=today();generation++;clearView();refresh();};$('dailyIncomeSearch').oninput=()=>{if(data)details();};
})();
(() => {if($('priceHistorySection'))return;const script=document.createElement('script');script.src='/price-history.js';document.body.append(script);})();
