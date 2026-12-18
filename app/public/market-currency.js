(() => {
 const codes={1:'USD',2:'GBP',3:'EUR',4:'CHF',5:'RUB',6:'PLN',7:'BRL',8:'JPY',9:'NOK',10:'IDR',11:'MYR',12:'PHP',13:'SGD',14:'THB',15:'VND',16:'KRW',17:'TRY',18:'UAH',19:'MXN',20:'CAD',21:'AUD',22:'NZD',23:'CNY',24:'INR',25:'CLP',26:'PEN',27:'COP',28:'ZAR',29:'HKD',30:'TWD',31:'SAR',32:'AED',35:'ILS',37:'KZT',38:'KWD',39:'QAR',40:'CRC',41:'UYU'};
 const escHtml=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const id=value=>Number(value)>=2000?Number(value)-2000:Number(value);
 const label=value=>codes[id(value)]||('币种 '+id(value));
 const groupInt=v=>String(v).replace(/\B(?=(\d{3})+(?!\d))/g,',');
 const fmtMinor=(value,prefix,prefixBeforeSign=true)=>{
  if(value==null)return '—';
  try{
   if(typeof value==='number'&&!Number.isSafeInteger(value))return '—';
   const n=BigInt(value),neg=n<0n,a=neg?-n:n;
   const num=groupInt(a/100n)+'.'+String(a%100n).padStart(2,'0');
   return prefixBeforeSign?(prefix+(neg?'-':'')+num):((neg?'-':'')+prefix+num);
  }catch{return '—';}
 };
 // 原币统一展示 ISO 代码 + 千分位，消除同表 JPY 与 ¥ 混用歧义；折合 CNY 专用 cny() 输出 ¥
 const money=(value,currency=23)=>fmtMinor(value,label(currency)+' ',true);
 const cny=value=>fmtMinor(value,'¥',false);
 const count=value=>{
  if(value==null||value==='')return '—';
  const n=Number(value);
  return Number.isFinite(n)?n.toLocaleString('zh-CN'):String(value);
 };
 const shortId=(value,keep=8)=>{
  if(value==null||value==='')return '—';
  const s=String(value).trim();
  return s.length<=keep+2?s:'…'+s.slice(-keep);
 };
 const fullTime=ms=>ms?new Date(ms).toLocaleString('zh-CN',{hour12:false}):'—';
 const shortTime=ms=>{
  if(!ms)return '—';
  const d=new Date(ms);
  if(Number.isNaN(d.getTime()))return '—';
  const p=n=>String(n).padStart(2,'0');
  return `${p(d.getMonth()+1)}/${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
 };
 const stripM=v=>typeof v==='string'?v.replace(/^m-(?=\d{10,}|[A-Za-z0-9_]+$)/,''):'';
 const resolveAccountName=(profile,steamid,fallback)=>{
  const list=window.A3LivePool?.getAccounts?.()?.accounts||window.TBHUI?.getAccounts?.()||[];
  const hit=list.find(a=>(profile&&(a.profile===profile||a.profileId===profile))||(steamid&&(a.steamid===steamid||a.steamId===steamid)));
  const raw=hit?.account||hit?.label||fallback||profile||steamid||'—';
  if(typeof raw==='string'&&/^m-\d{10,}$/.test(raw))return raw.slice(2);
  if(typeof raw==='string'&&raw.startsWith('m-')&&profile&&raw===profile&&steamid&&raw==='m-'+steamid)return steamid;
  return raw;
 };
 const identityHtml=({name,steamid,profile,sub}={})=>{
  const resolved=resolveAccountName(profile,steamid,name);
  const cleanPrimary=typeof resolved==='string'&&/^m-\d{10,}$/.test(resolved)?resolved.slice(2):String(resolved||'—');
  const rawSteam=steamid?String(steamid).replace(/^m-/,''):'';
  const rawProf=profile?String(profile):'';
  let secondary=sub||'';
  if(!secondary&&rawSteam&&rawSteam!==cleanPrimary)secondary=rawSteam;
  else if(!secondary&&rawProf&&rawProf!==cleanPrimary&&stripM(rawProf)!==cleanPrimary)secondary=stripM(rawProf)||rawProf;
  const fullTip=[rawProf&&rawProf!==cleanPrimary?rawProf:'',rawSteam&&rawSteam!==secondary?rawSteam:''].filter(Boolean).join(' · ');
  const subTitle=secondary&&rawSteam&&secondary!==rawSteam?rawSteam:(fullTip||secondary);
  return `<strong title="${escHtml(fullTip||cleanPrimary)}">${escHtml(cleanPrimary)}</strong>${secondary?`<small title="${escHtml(subTitle)}">${escHtml(secondary)}</small>`:''}`;
 };
 const STATUS_MAP={
  pending:{text:'等待处理',tone:'quiet'},
  export_pending:{text:'等待导出',tone:'quiet'},
  pending_hold:{text:'冻结等待',tone:'attention'},
  awaiting_hold_release:{text:'等待解冻',tone:'attention'},
  awaiting_hold:{text:'等待 3h 解冻',tone:'attention'},
  granted:{text:'已发放库存',tone:'quiet'},
  approved:{text:'已核准',tone:'ok'},
  awaiting_confirmation:{text:'待确认',tone:'attention'},
  confirmation:{text:'待确认',tone:'attention'},
  'needs-confirmation':{text:'待确认',tone:'attention'},
  confirmation_sent:{text:'确认已发送',tone:'quiet'},
  verified_active:{text:'已核验在售',tone:'ok'},
  verified_sold:{text:'已核验成交',tone:'ok'},
  failed:{text:'执行失败',tone:'error'},
  blocked_unknown:{text:'结果未知 · 已阻断',tone:'error'},
  sellitem_unknown:{text:'挂单结果未知',tone:'error'},
  sale_unknown:{text:'出售结果未知',tone:'error'},
  cancel_unknown:{text:'撤单结果未知',tone:'error'},
  unknown:{text:'结果待核对',tone:'attention'},
  review:{text:'待核对',tone:'attention'},
  'needs-reconciliation':{text:'待核对',tone:'attention'},
  'dispatch-possible':{text:'待核对',tone:'attention'},
  parked:{text:'待核对',tone:'attention'},
  listed:{text:'在售',tone:'ok'},
  sold:{text:'已成交',tone:'ok'},
  sold_held:{text:'已成交 · 暂扣',tone:'attention'},
  held:{text:'暂挂',tone:'attention'},
  complete:{text:'已完成',tone:'ok'},
  completed:{text:'已完成',tone:'ok'},
  applied:{text:'已生效',tone:'ok'},
  partial:{text:'部分完成',tone:'attention'},
  submitted:{text:'已提交',tone:'quiet'},
  accepted:{text:'已接受',tone:'quiet'},
  registered:{text:'已登记',tone:'quiet'},
  prepared:{text:'已就绪',tone:'quiet'},
  queued:{text:'排队中',tone:'quiet'},
  ready:{text:'等待队列',tone:'quiet'},
  running:{text:'执行中',tone:'quiet'},
  checking:{text:'核对原单',tone:'quiet'},
  cancelling:{text:'撤单中',tone:'quiet'},
  cancel_submitting:{text:'撤单中',tone:'quiet'},
  selling:{text:'出售中',tone:'quiet'},
  submitting:{text:'提交中',tone:'quiet'},
  sale_submitting:{text:'出售中',tone:'quiet'},
  confirming:{text:'发送确认中',tone:'quiet'},
  waiting_return:{text:'等待返库',tone:'quiet'},
  waiting_inventory:{text:'等待返库',tone:'quiet'},
  waiting_marketability:{text:'等待可售',tone:'quiet'},
  waiting_marketable:{text:'等待可售',tone:'quiet'},
  waiting_price:{text:'等待有效售价',tone:'quiet'},
  waiting_records:{text:'等待卖单记录',tone:'quiet'},
  mapping:{text:'等待资产映射',tone:'quiet'},
  sale_review:{text:'已登记 · 待上架',tone:'attention'},
  missing:{text:'清单未见',tone:'attention'},
  not_seen:{text:'清单未见',tone:'attention'},
  superseded:{text:'已转新批次',tone:'quiet'},
  cancelled:{text:'已撤单',tone:'quiet'},
  cancelled_only:{text:'已撤单',tone:'quiet'},
  cancelled_verified:{text:'已撤单',tone:'quiet'},
  reversed:{text:'成交已撤销',tone:'error'},
  sale_rejected:{text:'出售被拒绝',tone:'error'},
  cancel_rejected:{text:'撤单被拒绝',tone:'error'},
  rejected:{text:'请求被拒绝',tone:'error'},
  blocked:{text:'暂不能执行',tone:'error'},
  stopped:{text:'已停止',tone:'quiet'},
  interrupted:{text:'重启中断',tone:'attention'},
  not_listed:{text:'未挂单',tone:'quiet'},
  checked:{text:'已回查',tone:'quiet'},
  income:{text:'成交账本',tone:'ok'},
  sale:{text:'登记与上架',tone:'quiet'},
  steam_sale:{text:'Steam 出售',tone:'quiet'},
  reprice:{text:'撤单与调价',tone:'quiet'},
  scan:{text:'物品扫描',tone:'quiet'}
 };
 const COMPOUND_STATUS_MAP={
  'pending / export_pending':{text:'等待导出',tone:'quiet'},
  'pending_hold / awaiting_hold_release':{text:'冻结等待',tone:'attention'},
  'granted / awaiting_confirmation':{text:'待确认',tone:'attention'},
  'granted / pending':{text:'已发放库存',tone:'quiet'},
  'approved / verified_active':{text:'已核验在售',tone:'ok'},
  'failed / blocked_unknown':{text:'结果未知 · 已阻断',tone:'error'}
 };
 const TONE_RANK={quiet:0,ok:1,attention:2,error:3};
 const statusInfo=(raw,fallbackText='—')=>{
  const key=String(raw??'').trim();
  if(!key)return {text:fallbackText,tone:'quiet',raw:''};
  const hit=STATUS_MAP[key]||STATUS_MAP[key.toLowerCase()];
  if(hit)return {...hit,raw:key};
  if(key.includes('/')){
   const norm=key.split('/').map(s=>s.trim().toLowerCase()).filter(Boolean).join(' / ');
   if(COMPOUND_STATUS_MAP[norm])return {...COMPOUND_STATUS_MAP[norm],raw:key};
   const parts=key.split('/').map(s=>s.trim()).filter(Boolean);
   const mapped=parts.map(p=>{
    const m=STATUS_MAP[p]||STATUS_MAP[p.toLowerCase()];
    return m?{...m,token:p.toLowerCase()}:null;
   }).filter(Boolean);
   if(mapped.length){
    let bestTone='quiet';
    for(const m of mapped)if((TONE_RANK[m.tone]??0)>(TONE_RANK[bestTone]??0))bestTone=m.tone;
    const specific=mapped.filter(m=>m.token!=='pending');
    const chosen=(specific.length?specific:mapped);
    const texts=[...new Set(chosen.map(m=>m.text))];
    return {text:texts.slice(0,2).join(' · '),tone:bestTone,raw:key};
   }
  }
  const lower=key.toLowerCase();
  const tone=/fail|err|reject|block|unknown|reverse/.test(lower)?'error':/hold|confirm|review|warn|wait|pending_hold|park/.test(lower)?'attention':/verified|ok|sold|complete|approve|listed/.test(lower)?'ok':'quiet';
  return {text:key,tone,raw:key};
 };
 const statusPill=(raw,{textOverride,toneOverride,titleExtra}={})=>{
  const info=statusInfo(raw);
  const text=textOverride||info.text;
  const tone=toneOverride||info.tone||'quiet';
  const tipParts=[];
  if(info.raw&&info.raw!==text)tipParts.push(info.raw);
  if(titleExtra)tipParts.push(titleExtra);
  const titleAttr=tipParts.length?` title="${escHtml(tipParts.join(' · '))}"`:'';
  return `<span class="pill ${escHtml(tone)}"${titleAttr}>${escHtml(text)}</span>`;
 };
 window.marketCurrency={id,label,money,cny,count,shortId,fullTime,shortTime,resolveAccountName,identityHtml,statusInfo,statusPill};
})();
