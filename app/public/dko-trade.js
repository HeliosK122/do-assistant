(() => {
  'use strict';

  const panel = document.getElementById('marketDkoTradePanel');
  if (!panel) return;

  const esc = (v) =>
    String(v ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');

  const fmtNum = (n) => {
    const x = Number(n);
    return Number.isFinite(x) ? x.toLocaleString('zh-CN') : '—';
  };

  const fmtTime = (ms) => {
    if (!ms) return '—';
    try {
      return new Date(ms).toLocaleTimeString('zh-CN', { hour12: false });
    } catch {
      return String(ms);
    }
  };

  const CAT_LABELS = {
    pouch: '钱袋',
    sigil: '印记',
    stone: '技能/辅助石',
    minion: '宠物',
    res: '材料',
    bless: '祝福/护符',
    kon: 'Kon 装备',
    blank: '底材',
    other: '其他',
  };

  const ACTION_LABELS = {
    price: '查参考价',
    view: '查在售/货款',
    list: '手工上架',
    cancel: '下架',
    collect: '领取货款',
    pack_mat: '材料打包',
  };

  const MAT_LABELS = {
    small_taz: '小塔兹 (small_taz)',
    dawnflame: '烈焰塔兹 (dawnflame)',
    cube_taz: '立方塔兹 (cube_taz)',
    ult_cube: '终极立方 (ult_cube)',
    pet_stone: '宠物石 (pet_stone)',
    ash: '灰烬 (ash)',
    tool_reroll: '重铸工具 (tool_reroll)',
    tool_unbind: '解绑工具 (tool_unbind)',
  };

  const STATUS_LABELS = {
    pending: '待执行',
    in_progress: '执行中',
    done: '已完成',
    rejected: '已拒绝',
    blocked_unknown: '待核对',
    cancelled: '已取消',
  };

  const state = {
    subtab: 'inventory',
    workerLoaded: false,
    enabled: false,
    accountsScanned: 0,
    totalMatched: 0,
    items: [],
    accounts: [],
    orders: [],
    selected: new Map(), // `${steamId}:${id}` -> item
    selectedMats: new Set(), // steamId
    autoListAfterPack: new Map(), // packOrderId -> { steamId, itemName, currency, dur, price, allowSuspectPrice }
    latestView: null,
    latestPrice: null,
    pendingWatchIds: new Set(),
    pollTimer: null,
    initialized: false,
  };

  panel.innerHTML = `
    <div class="queue-topbar">
      <div class="queue-subtabs" role="tablist" aria-label="DO 交易行视图">
        <button type="button" data-dko-sub="inventory" role="tab" aria-selected="true">全池物品与上架</button>
        <button type="button" data-dko-sub="mats" role="tab" aria-selected="false">材料打包（散装）</button>
        <button type="button" data-dko-sub="account" role="tab" aria-selected="false">账号在售与领款</button>
        <button type="button" data-dko-sub="orders" role="tab" aria-selected="false">指令执行记录 <span id="dkoTradeOrderBadge" class="queue-count"></span></button>
      </div>
      <div class="queue-actions">
        <span id="dkoTradeStatusMeta" class="dko-trade-meta"></span>
        <button type="button" id="dkoTradeRefreshBtn" class="outline">刷新</button>
      </div>
    </div>

    <div id="dkoTradeBanner" class="dko-trade-banner is-warn" hidden></div>

    <div id="dkoTradePaneInventory">
      <div class="dko-trade-bar">
        <input id="dkoTradeSearch" type="search" placeholder="搜索账号、物品名、code、histKey…" style="flex:1;min-width:200px;">
        <select id="dkoTradeCat" aria-label="按品类筛选">
          <option value="">全部品类</option>
          <option value="pouch">钱袋 (pouch)</option>
          <option value="sigil">印记 (sigil)</option>
          <option value="stone">技能/辅助石 (stone)</option>
          <option value="minion">宠物 (minion)</option>
          <option value="bless">祝福/护符 (bless)</option>
          <option value="kon">Kon 装备 (kon)</option>
          <option value="blank">底材 (blank)</option>
          <option value="res">材料 (res)</option>
        </select>
        <select id="dkoTradeAccFilter" aria-label="按账号筛选">
          <option value="">全部 DKO 账号</option>
        </select>
        <label class="market-inline-check"><input id="dkoTradeIncludeLocked" type="checkbox"> 含已锁定</label>
        <button type="button" id="dkoTradeQueryBtn" class="outline">筛选</button>
      </div>

      <div class="dko-trade-order-bar">
        <span id="dkoTradeSelCount" class="dko-trade-sel-count">已选 0 件</span>
        <select id="dkoTradeCurrency" aria-label="结算币种">
          <option value="stars">黎明之焰 (stars, ≥10)</option>
          <option value="gold">金币 (gold, ≥10,000)</option>
        </select>
        <input id="dkoTradePrice" type="number" min="10" step="1" placeholder="单价" style="width:130px;">
        <select id="dkoTradeDur" aria-label="上架时长">
          <option value="0">2 天（1% 手续费）</option>
          <option value="1">7 天（3% 手续费）</option>
        </select>
        <label class="market-inline-check" title="默认拦截偏离 7 天中位数 10 倍或无样本超大额价格，防止触发官方 suspect 风控">
          <input id="dkoTradeAllowSuspect" type="checkbox"> 放行风控价
        </label>
        <button type="button" id="dkoTradeCheckPriceBtn" class="outline" disabled>查参考价</button>
        <button type="button" id="dkoTradeSubmitListBtn" class="primary" disabled>提交上架指令</button>
        <span id="dkoTradePriceHint" class="dko-trade-price-hint"></span>
      </div>

      <div class="steam-table">
        <table>
          <thead>
            <tr>
              <th style="width:34px;"><input id="dkoTradeCheckAll" type="checkbox" aria-label="全选当前页"></th>
              <th>账号</th>
              <th>物品 / Code / HistKey</th>
              <th>品类 / 容器</th>
              <th class="num">等级 / 品质</th>
              <th class="num">数量</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody id="dkoTradeInvRows"></tbody>
        </table>
        <div id="dkoTradeInvEmpty" class="empty" hidden>暂无匹配的可交易物品（DKO 账号完成一次同步后会自动写入索引）。</div>
      </div>
      <div class="market-page-footer">
        <span id="dkoTradeInvMeta"></span>
        <span>仅上架你明确勾选的物品 · 绝不自动上架</span>
      </div>
    </div>

    <div id="dkoTradePaneMats" hidden>
      <div class="dko-trade-bar">
        <input id="dkoMatSearch" type="search" placeholder="搜索账号备注或 SteamID…" style="flex:1;min-width:180px;">
        <select id="dkoMatType" aria-label="选择材料">
          <option value="small_taz" selected>小塔兹 (small_taz)</option>
          <option value="dawnflame">烈焰塔兹 (dawnflame)</option>
          <option value="cube_taz">立方塔兹 (cube_taz)</option>
          <option value="ult_cube">终极立方 (ult_cube)</option>
          <option value="pet_stone">宠物石 (pet_stone)</option>
          <option value="ash">灰烬 (ash)</option>
          <option value="tool_reroll">重铸工具 (tool_reroll)</option>
          <option value="tool_unbind">解绑工具 (tool_unbind)</option>
        </select>
        <label class="market-inline-check"><input id="dkoMatOnlyPositive" type="checkbox" checked> 仅看余额 &gt; 0</label>
        <button type="button" id="dkoMatCheckPriceBtn" class="outline">查当前材料参考价</button>
        <span id="dkoMatTotalMeta" class="dko-trade-meta"></span>
      </div>
      <div class="dko-trade-order-bar">
        <span id="dkoMatSelCount" class="dko-trade-sel-count">已选 0 号</span>
        <select id="dkoMatMode" aria-label="打包模式">
          <option value="all_keep">全部打包（保留余量）</option>
          <option value="fixed">每号固定数量</option>
        </select>
        <input id="dkoMatAmount" type="number" min="0" step="1" value="0" placeholder="保留余量或数量" style="width:120px;">
        <label class="market-inline-check"><input id="dkoMatAutoList" type="checkbox" checked> 打包后直接上架</label>
        <select id="dkoMatListCur" aria-label="上架币种">
          <option value="gold" selected>金币 (≥10,000)</option>
          <option value="stars">黎明之焰 (≥10)</option>
        </select>
        <select id="dkoMatPriceMode" aria-label="定价方式">
          <option value="bundle" selected>整包固定总价</option>
          <option value="per1k">每 1,000 个单价</option>
        </select>
        <input id="dkoMatListPrice" type="number" min="10000" step="1" placeholder="价格" style="width:120px;">
        <select id="dkoMatListDur" aria-label="上架时长">
          <option value="0" selected>2 天 (1%)</option>
          <option value="1">7 天 (3%)</option>
        </select>
        <label class="market-inline-check" title="勾选后跳过 7 天中位数 10x / 0.1x 防呆拦截（注意：极低价可能触发官方 cheap 风控或被其他玩家秒走）">
          <input id="dkoMatAllowSuspect" type="checkbox"> 放行风控价
        </label>
        <button type="button" id="dkoMatSubmitBtn" class="primary" disabled>提交打包并上架</button>
        <span id="dkoMatHint" class="dko-trade-price-hint">打包完成后自动派发上架，请保持本页打开约 20–30 秒</span>
      </div>
      <div class="steam-table">
        <table>
          <thead>
            <tr>
              <th style="width:34px;"><input id="dkoMatCheckAll" type="checkbox" aria-label="全选当前筛选账号"></th>
              <th>账号</th>
              <th class="num">小塔兹</th>
              <th class="num">烈焰塔兹</th>
              <th class="num">立方塔兹</th>
              <th class="num">终极立方</th>
              <th class="num">宠物石</th>
              <th class="num">当前所选材料</th>
              <th class="num">预计打包</th>
              <th class="num">预计挂单价</th>
              <th class="num">背包件数</th>
            </tr>
          </thead>
          <tbody id="dkoMatRows"></tbody>
        </table>
        <div id="dkoMatEmpty" class="empty" hidden>暂无符合条件的账号。</div>
      </div>
    </div>

    <div id="dkoTradePaneAccount" hidden>
      <div class="dko-trade-bar">
        <select id="dkoTradeViewAcc" aria-label="选择目标账号" style="min-width:240px;">
          <option value="">请选择 DKO 账号</option>
        </select>
        <button type="button" id="dkoTradeViewBtn" class="outline">查询在售与货款盒</button>
        <button type="button" id="dkoTradeCollectBtn" class="primary">领取全部货款/退回物品</button>
        <span id="dkoTradeViewMeta" class="dko-trade-meta"></span>
      </div>
      <div id="dkoTradeBoxGrid" class="dko-trade-box-grid" hidden></div>
      <div class="steam-table">
        <table>
          <thead>
            <tr>
              <th>挂单 ID</th>
              <th>物品</th>
              <th class="num">价格</th>
              <th>状态</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody id="dkoTradeMineRows"></tbody>
        </table>
        <div id="dkoTradeMineEmpty" class="empty">选择账号并点击「查询在售与货款盒」即可拉取实时数据。</div>
      </div>
    </div>

    <div id="dkoTradePaneOrders" hidden>
      <div class="steam-table">
        <table>
          <thead>
            <tr>
              <th>时间</th>
              <th>账号</th>
              <th>动作</th>
              <th>目标 / 参数</th>
              <th>状态</th>
              <th>结果 / 说明</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody id="dkoTradeOrderRows"></tbody>
        </table>
        <div id="dkoTradeOrderEmpty" class="empty" hidden>暂无手工交易行指令记录。</div>
      </div>
    </div>
  `;

  const q = (id) => panel.querySelector(`#${id}`);
  const els = {
    statusMeta: q('dkoTradeStatusMeta'),
    refreshBtn: q('dkoTradeRefreshBtn'),
    banner: q('dkoTradeBanner'),
    orderBadge: q('dkoTradeOrderBadge'),
    paneInv: q('dkoTradePaneInventory'),
    paneMats: q('dkoTradePaneMats'),
    paneAcc: q('dkoTradePaneAccount'),
    paneOrd: q('dkoTradePaneOrders'),
    matSearch: q('dkoMatSearch'),
    matType: q('dkoMatType'),
    matOnlyPositive: q('dkoMatOnlyPositive'),
    matCheckPriceBtn: q('dkoMatCheckPriceBtn'),
    matTotalMeta: q('dkoMatTotalMeta'),
    matSelCount: q('dkoMatSelCount'),
    matMode: q('dkoMatMode'),
    matAmount: q('dkoMatAmount'),
    matAutoList: q('dkoMatAutoList'),
    matListCur: q('dkoMatListCur'),
    matPriceMode: q('dkoMatPriceMode'),
    matListPrice: q('dkoMatListPrice'),
    matListDur: q('dkoMatListDur'),
    matAllowSuspect: q('dkoMatAllowSuspect'),
    matSubmitBtn: q('dkoMatSubmitBtn'),
    matHint: q('dkoMatHint'),
    matCheckAll: q('dkoMatCheckAll'),
    matRows: q('dkoMatRows'),
    matEmpty: q('dkoMatEmpty'),
    search: q('dkoTradeSearch'),
    cat: q('dkoTradeCat'),
    accFilter: q('dkoTradeAccFilter'),
    includeLocked: q('dkoTradeIncludeLocked'),
    queryBtn: q('dkoTradeQueryBtn'),
    selCount: q('dkoTradeSelCount'),
    currency: q('dkoTradeCurrency'),
    price: q('dkoTradePrice'),
    dur: q('dkoTradeDur'),
    allowSuspect: q('dkoTradeAllowSuspect'),
    checkPriceBtn: q('dkoTradeCheckPriceBtn'),
    submitListBtn: q('dkoTradeSubmitListBtn'),
    priceHint: q('dkoTradePriceHint'),
    checkAll: q('dkoTradeCheckAll'),
    invRows: q('dkoTradeInvRows'),
    invEmpty: q('dkoTradeInvEmpty'),
    invMeta: q('dkoTradeInvMeta'),
    viewAcc: q('dkoTradeViewAcc'),
    viewBtn: q('dkoTradeViewBtn'),
    collectBtn: q('dkoTradeCollectBtn'),
    viewMeta: q('dkoTradeViewMeta'),
    boxGrid: q('dkoTradeBoxGrid'),
    mineRows: q('dkoTradeMineRows'),
    mineEmpty: q('dkoTradeMineEmpty'),
    orderRows: q('dkoTradeOrderRows'),
    orderEmpty: q('dkoTradeOrderEmpty'),
  };

  function showBanner(msg, level = 'warn') {
    if (!msg) {
      els.banner.hidden = true;
      els.banner.textContent = '';
      return;
    }
    els.banner.hidden = false;
    els.banner.className = `dko-trade-banner is-${level}`;
    els.banner.textContent = msg;
  }

  function itemKey(it) {
    return `${it.steamId}:${it.id}`;
  }

  function switchSubtab(sub) {
    state.subtab = sub;
    panel.querySelectorAll('[data-dko-sub]').forEach((btn) => {
      btn.setAttribute('aria-selected', String(btn.dataset.dkoSub === sub));
    });
    els.paneInv.hidden = sub !== 'inventory';
    els.paneMats.hidden = sub !== 'mats';
    els.paneAcc.hidden = sub !== 'account';
    els.paneOrd.hidden = sub !== 'orders';
    if (sub === 'mats') renderMats();
  }

  function updateFeeAndSelection() {
    const count = state.selected.size;
    els.selCount.textContent = `已选 ${count} 件`;
    els.checkPriceBtn.disabled = count === 0;
    els.submitListBtn.disabled = count === 0 || !state.enabled;

    const cur = els.currency.value;
    const dur = Number(els.dur.value) || 0;
    const price = Number(els.price.value) || 0;
    const bp = dur === 1 ? 300 : 100;
    const minFee = cur === 'stars' ? 1 : 100;
    const unit = cur === 'stars' ? '黎明之焰' : '金币';
    const parts = [];
    if (price > 0) {
      const fee = Math.max(minFee, Math.ceil((price * bp) / 10000));
      parts.push(`预计手续费 ${fmtNum(fee)} ${unit}/单`);
    }
    if (state.latestPrice) {
      const lp = state.latestPrice;
      const lpUnit = lp.currency === 'stars' ? '黎明之焰' : '金币';
      if (lp.median != null) {
        parts.push(`参考 7天中位 ${fmtNum(lp.median)} ${lpUnit} (样本 ${lp.samples}, 区间 ${fmtNum(lp.min)}~${fmtNum(lp.max)})`);
      } else {
        parts.push(`参考 ${lp.histKey}: 暂无历史成交样本`);
      }
    }
    els.priceHint.textContent = parts.join(' · ');
  }

  function populateAccountSelects() {
    const prevFilter = els.accFilter.value;
    const prevView = els.viewAcc.value;
    const opts = state.accounts
      .map(
        (a) =>
          `<option value="${esc(a.steamId)}">${esc(a.label)} (Lv.${a.heroLvl}, 焰${fmtNum(a.stars)}, 金${fmtNum(a.gold)})</option>`
      )
      .join('');
    els.accFilter.innerHTML = `<option value="">全部 DKO 账号 (${state.accounts.length})</option>${opts}`;
    els.viewAcc.innerHTML = `<option value="">请选择 DKO 账号</option>${opts}`;
    if (prevFilter) els.accFilter.value = prevFilter;
    if (prevView) els.viewAcc.value = prevView;
  }

  function renderInventory() {
    const rows = state.items;
    els.invEmpty.hidden = rows.length > 0;
    els.invRows.innerHTML = rows
      .map((it) => {
        const key = itemKey(it);
        const checked = state.selected.has(key);
        const lowLvl = Number(it.heroLvl || 0) < 20;
        const locked = Boolean(it.lock);
        const cat = CAT_LABELS[it.category] || it.category || '其他';
        const tags = [];
        if (locked) tags.push('已锁定');
        if (it.shiny) tags.push('闪光');
        if (it.ancient) tags.push('远古');
        if (it.steamTradable) tags.push('可进Steam');
        return `
          <tr>
            <td><input type="checkbox" data-dko-pick="${esc(key)}" ${checked ? 'checked' : ''} ${locked || lowLvl ? 'disabled' : ''}></td>
            <td>
              <div>${esc(it.label || it.steamId)}</div>
              <div class="dko-trade-meta">Lv.${it.heroLvl ?? 0}${lowLvl ? ' (需≥20)' : ''} · 焰${fmtNum(it.stars)}</div>
            </td>
            <td>
              <div><strong>${esc(it.name || it.code)}</strong> ${tags.length ? `<span class="dko-trade-meta">[${esc(tags.join(' / '))}]</span>` : ''}</div>
              <div class="dko-trade-meta">#${it.id} · ${esc(it.histKey || '')}</div>
            </td>
            <td>
              <div>${esc(cat)}</div>
              <div class="dko-trade-meta">${esc(it.container || '')}</div>
            </td>
            <td class="num">
              <div>ilvl ${it.ilvl ?? 0}${it.gl ? ` / G${it.gl}` : ''}</div>
              <div class="dko-trade-meta">rar ${it.rar ?? 0}${it.gq ? ` / Q${it.gq}` : ''}</div>
            </td>
            <td class="num">${fmtNum(it.amount || 1)}</td>
            <td>
              <button type="button" class="outline" data-dko-row-price="${esc(key)}">查价</button>
              <button type="button" class="outline" data-dko-row-pick="${esc(key)}" ${locked || lowLvl ? 'disabled' : ''}>选中</button>
            </td>
          </tr>
        `;
      })
      .join('');
    els.invMeta.textContent = `已扫描 ${state.accountsScanned} 个账号 · 匹配 ${state.totalMatched} 件${state.items.length < state.totalMatched ? `（仅显示前 ${state.items.length} 件）` : ''}`;
    updateFeeAndSelection();
  }

  function renderOrders() {
    const orders = state.orders;
    const activeCount = orders.filter((o) => o.status === 'pending' || o.status === 'in_progress').length;
    els.orderBadge.textContent = activeCount > 0 ? String(activeCount) : '';
    els.orderEmpty.hidden = orders.length > 0;
    els.orderRows.innerHTML = orders
      .slice(0, 120)
      .map((o) => {
        const paramParts = [];
        if (o.itemName) paramParts.push(o.itemName);
        if (o.itemId) paramParts.push(`#${o.itemId}`);
        if (o.histKey && o.action === 'price') paramParts.push(o.histKey);
        if (o.price != null) paramParts.push(`${fmtNum(o.price)} ${o.currency === 'stars' ? '焰' : '金'}`);
        if (o.dur != null) paramParts.push(o.dur === 1 ? '7天' : '2天');
        if (o.listingId) paramParts.push(`lid=${o.listingId}`);
        if (o.matId) paramParts.push(`${MAT_LABELS[o.matId] || o.matId} × ${fmtNum(o.amount || 0)}`);
        if (o.allowSuspectPrice) paramParts.push('强制放行风控');
        const label = state.accounts.find((a) => a.steamId === o.steamId)?.label || o.steamId;
        return `
          <tr>
            <td class="dko-trade-meta">${esc(fmtTime(o.createdAtMs))}</td>
            <td>${esc(label)}</td>
            <td>${esc(ACTION_LABELS[o.action] || o.action)}</td>
            <td class="dko-trade-meta">${esc(paramParts.join(' · ') || '—')}</td>
            <td><span class="dko-trade-badge is-${esc(o.status)}">${esc(STATUS_LABELS[o.status] || o.status)}</span></td>
            <td class="dko-trade-meta">${esc(o.message || '—')}</td>
            <td>
              ${o.status === 'pending' ? `<button type="button" class="outline" data-dko-cancel-order="${esc(o.orderId)}">取消</button>` : ''}
            </td>
          </tr>
        `;
      })
      .join('');
    if (activeCount > 0) {
      scheduleOrderPoll();
    } else if (state.pollTimer) {
      clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function renderAccountView(steamId, data) {
    state.latestView = { steamId, data };
    const box = data?.box || {};
    const held = data?.held || {};
    const mine = Array.isArray(data?.mine) ? data.mine : [];
    const boxItems = Array.isArray(box.items) ? box.items.length : 0;
    els.boxGrid.hidden = false;
    els.boxGrid.innerHTML = `
      <div class="dko-trade-stat"><span>待领金币</span><strong>${fmtNum(box.gold || 0)}</strong></div>
      <div class="dko-trade-stat"><span>待领黎明之焰</span><strong>${fmtNum(box.stars || 0)}</strong></div>
      <div class="dko-trade-stat"><span>待领退回物品</span><strong>${fmtNum(boxItems)} 件</strong></div>
      <div class="dko-trade-stat"><span>当前在售 / 上限</span><strong>${mine.length} / 10</strong></div>
      ${(held.gold || held.stars) ? `<div class="dko-trade-stat"><span>风控冻结中</span><strong>金${fmtNum(held.gold || 0)} / 焰${fmtNum(held.stars || 0)}</strong></div>` : ''}
    `;
    els.mineEmpty.hidden = mine.length > 0;
    els.mineEmpty.textContent = '该账号当前没有在售挂单。';
    els.mineRows.innerHTML = mine
      .map((l) => {
        const it = l.item || {};
        const name = it.name || it.kon || it.bl || it.sg || it.pouch || it.sig || it.mn || it.base || '未知物品';
        const curLabel = l.cur === 'stars' ? '黎明之焰' : '金币';
        return `
          <tr>
            <td>#${esc(l.lid)}</td>
            <td>${esc(name)} <span class="dko-trade-meta">${esc(it.slot || '')}</span></td>
            <td class="num">${fmtNum(l.price)} ${curLabel}</td>
            <td class="dko-trade-meta">${esc(l.type || 'fix')}</td>
            <td><button type="button" class="outline" data-dko-delist="${esc(l.lid)}" data-dko-delist-sid="${esc(steamId)}">下架</button></td>
          </tr>
        `;
      })
      .join('');
  }

  async function apiJson(url, opts) {
    const resp = await fetch(url, opts);
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok || data.ok === false) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  async function loadInventory() {
    const params = new URLSearchParams();
    if (els.search.value.trim()) params.set('q', els.search.value.trim());
    if (els.cat.value) params.set('category', els.cat.value);
    if (els.accFilter.value) params.set('steamId', els.accFilter.value);
    if (els.includeLocked.checked) params.set('includeLocked', 'true');
    params.set('limit', '500');
    const data = await apiJson(`/api/dko/trade/inventory?${params.toString()}`);
    state.workerLoaded = Boolean(data.workerLoaded);
    state.enabled = Boolean(data.enabled);
    state.accountsScanned = Number(data.accountsScanned || 0);
    state.totalMatched = Number(data.totalMatched || 0);
    state.items = Array.isArray(data.items) ? data.items : [];
    state.accounts = Array.isArray(data.accounts) ? data.accounts : [];

    els.statusMeta.textContent = !state.workerLoaded
      ? 'DO 服务启动中'
      : state.enabled
        ? '手工写操作已就绪（零自动上架）'
        : '仅只读（写开关关闭）';
    if (!state.workerLoaded) {
      showBanner('当前 DO 服务启动中，无法执行交易行操作。', 'warn');
    } else if (!state.enabled) {
      showBanner('当前仅允许只读查价/查在售；如需上架/下架/领款，请在配置中开启手工交易行写权限后重启程序。', 'warn');
    } else {
      showBanner('');
    }
    populateAccountSelects();
    renderInventory();
    renderMats();
  }

  function calcPackAmountForAccount(acc) {
    const mat = els.matType.value || 'small_taz';
    const have = Number(acc?.mats?.[mat] || 0);
    const val = Math.max(0, Math.floor(Number(els.matAmount.value) || 0));
    if (els.matMode.value === 'fixed') {
      return val > 0 && have >= val ? val : 0;
    }
    return Math.max(0, have - val);
  }

  function getFilteredMatAccounts() {
    const mat = els.matType.value || 'small_taz';
    const kw = (els.matSearch.value || '').trim().toLowerCase();
    const onlyPos = els.matOnlyPositive.checked;
    return state.accounts
      .filter((a) => {
        const have = Number(a?.mats?.[mat] || 0);
        if (onlyPos && have <= 0) return false;
        if (kw && !`${a.label} ${a.steamId}`.toLowerCase().includes(kw)) return false;
        return true;
      })
      .sort((a, b) => Number(b?.mats?.[mat] || 0) - Number(a?.mats?.[mat] || 0));
  }

  function calcPackPriceForAmount(packAmt) {
    if (!els.matAutoList.checked || packAmt <= 0) return null;
    const raw = Number(els.matListPrice.value);
    if (!Number.isFinite(raw) || raw <= 0) return null;
    if (els.matPriceMode.value === 'per1k') {
      return Math.ceil((packAmt / 1000) * raw);
    }
    return Math.floor(raw);
  }

  function updateMatSelection() {
    const mat = els.matType.value || 'small_taz';
    const autoList = els.matAutoList.checked;
    const cur = els.matListCur.value || 'gold';
    const minP = cur === 'stars' ? 10 : 10000;
    const unit = cur === 'stars' ? '焰' : '金';
    els.matListCur.disabled = !autoList;
    els.matPriceMode.disabled = !autoList;
    els.matListPrice.disabled = !autoList;
    els.matListDur.disabled = !autoList;
    els.matAllowSuspect.disabled = !autoList;
    els.matSubmitBtn.textContent = autoList ? '提交打包并上架' : '提交打包指令';

    let validCount = 0;
    let totalPack = 0;
    let tooLowCount = 0;
    for (const sid of state.selectedMats) {
      const acc = state.accounts.find((a) => a.steamId === sid);
      if (!acc) continue;
      if (autoList && Number(acc.heroLvl || 0) < 20) continue;
      const amt = calcPackAmountForAccount(acc);
      if (amt > 0) {
        if (autoList) {
          const p = calcPackPriceForAmount(amt);
          if (p == null || p < minP) {
            tooLowCount++;
            continue;
          }
        }
        validCount++;
        totalPack += amt;
      }
    }
    els.matSelCount.textContent = `已选 ${state.selectedMats.size} 号（可执行 ${validCount} 号 · 共 ${fmtNum(totalPack)}）`;
    els.matSubmitBtn.disabled = validCount === 0 || !state.enabled;
    const waitingChain = state.autoListAfterPack.size;
    if (waitingChain > 0) {
      els.matHint.textContent = `⏳ 正在等待 ${waitingChain} 单打包完成后自动派发上架，请保持本页打开…`;
    } else if (autoList && tooLowCount > 0) {
      els.matHint.textContent = `⚠ 有 ${tooLowCount} 号计算出的整包价低于官方下限 (${fmtNum(minP)} ${unit}) 或未填价格`;
    } else if (autoList) {
      els.matHint.textContent = `打包同步完成后自动按整包价挂单（${MAT_LABELS[mat] || mat}）；请保持本页打开约 20–30 秒`;
    } else {
      els.matHint.textContent = `仅打包为 1 个可交易材料包（占 1 背包格），稍后在「全池物品与上架 → 材料」手动上架`;
    }
  }

  function renderMats() {
    if (!els.matRows) return;
    const mat = els.matType.value || 'small_taz';
    const autoList = els.matAutoList.checked;
    const cur = els.matListCur.value || 'gold';
    const minP = cur === 'stars' ? 10 : 10000;
    const unit = cur === 'stars' ? '焰' : '金';
    const rows = getFilteredMatAccounts();
    const sumAll = rows.reduce((s, a) => s + Number(a?.mats?.[mat] || 0), 0);
    els.matTotalMeta.textContent = `共 ${rows.length} 号 · 合计 ${fmtNum(sumAll)} ${MAT_LABELS[mat] || mat}`;
    els.matEmpty.hidden = rows.length > 0;
    els.matRows.innerHTML = rows
      .map((a) => {
        const m = a.mats || {};
        const have = Number(m[mat] || 0);
        const packAmt = calcPackAmountForAccount(a);
        const price = calcPackPriceForAmount(packAmt);
        const lowLvl = autoList && Number(a.heroLvl || 0) < 20;
        const checked = state.selectedMats.has(a.steamId);
        let priceCell = '—';
        if (autoList && packAmt > 0) {
          if (price == null) priceCell = '<span class="dko-trade-meta">待填价</span>';
          else if (price < minP) priceCell = `<span class="dko-trade-meta" style="color:var(--error);">${fmtNum(price)} (低于下限)</span>`;
          else priceCell = `${fmtNum(price)} ${unit}`;
        }
        return `
          <tr>
            <td><input type="checkbox" data-dko-mat-pick="${esc(a.steamId)}" ${checked ? 'checked' : ''} ${packAmt <= 0 || lowLvl ? 'disabled' : ''}></td>
            <td><div>${esc(a.label)}</div><div class="dko-trade-meta">Lv.${a.heroLvl ?? 0}${lowLvl ? ' (需≥20)' : ''}</div></td>
            <td class="num">${fmtNum(m.small_taz || 0)}</td>
            <td class="num">${fmtNum(m.dawnflame || 0)}</td>
            <td class="num">${fmtNum(m.cube_taz || 0)}</td>
            <td class="num">${fmtNum(m.ult_cube || 0)}</td>
            <td class="num">${fmtNum(m.pet_stone || 0)}</td>
            <td class="num"><strong>${fmtNum(have)}</strong></td>
            <td class="num">${packAmt > 0 ? fmtNum(packAmt) : '—'}</td>
            <td class="num">${priceCell}</td>
            <td class="num">${fmtNum(a.invCount || 0)}</td>
          </tr>
        `;
      })
      .join('');
    updateMatSelection();
  }

  async function loadOrders() {
    const data = await apiJson('/api/dko/trade/orders');
    state.orders = Array.isArray(data.orders) ? data.orders : [];
    for (const o of state.orders) {
      if (!state.pendingWatchIds.has(o.orderId)) continue;
      if (o.status === 'done') {
        state.pendingWatchIds.delete(o.orderId);
        if (o.action === 'price' && o.result) {
          state.latestPrice = o.result;
          updateFeeAndSelection();
          showBanner(`参考价查询完成：${o.message || ''}`, 'ok');
        } else if (o.action === 'view' && o.result) {
          els.viewMeta.textContent = `已更新 (${fmtTime(o.updatedAtMs)})`;
          renderAccountView(o.steamId, o.result);
        } else if (o.action === 'pack_mat' && state.autoListAfterPack.has(o.orderId)) {
          const follow = state.autoListAfterPack.get(o.orderId);
          state.autoListAfterPack.delete(o.orderId);
          const newItemId = Number(o.result?.itemId || 0);
          if (newItemId > 0) {
            apiJson('/api/dko/trade/orders', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({
                orders: [
                  {
                    steamId: follow.steamId,
                    action: 'list',
                    itemId: newItemId,
                    itemName: follow.itemName,
                    histKey: follow.histKey,
                    price: follow.price,
                    currency: follow.currency,
                    dur: follow.dur,
                    allowSuspectPrice: follow.allowSuspectPrice,
                  },
                ],
              }),
            })
              .then(() => {
                showBanner(`打包 #${newItemId} 已自动派发上架 (${fmtNum(follow.price)} ${follow.currency === 'stars' ? '焰' : '金'})`, 'ok');
                scheduleOrderPoll();
              })
              .catch((err) => showBanner(`打包成功但自动上架提交失败：${err.message}`, 'err'));
          }
          updateMatSelection();
        }
      } else if (o.status === 'rejected' || o.status === 'blocked_unknown' || o.status === 'cancelled') {
        state.pendingWatchIds.delete(o.orderId);
        if (state.autoListAfterPack.has(o.orderId)) {
          state.autoListAfterPack.delete(o.orderId);
          updateMatSelection();
        }
        if (o.action === 'price') {
          showBanner(`查价失败：${o.message || ''}`, 'err');
        } else if (o.action === 'view') {
          els.viewMeta.textContent = `查询失败：${o.message || ''}`;
        }
      }
    }
    renderOrders();
  }

  function scheduleOrderPoll() {
    if (state.pollTimer) return;
    state.pollTimer = setTimeout(async () => {
      state.pollTimer = null;
      try {
        await loadOrders();
      } catch {
        // retry silently on next manual refresh
      }
    }, 2500);
  }

  async function submitOrders(orders, watch = false) {
    const data = await apiJson('/api/dko/trade/orders', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ orders }),
    });
    if (watch && Array.isArray(data.orders)) {
      for (const o of data.orders) state.pendingWatchIds.add(o.orderId);
    }
    await loadOrders();
    return data;
  }

  async function requestPriceForItem(it) {
    if (!it || !it.histKey) return;
    const cur = els.currency.value || 'stars';
    showBanner(`已派发只读查价指令 (${it.name || it.code}, ${cur})，等待账号同步点返回（约 2–15 秒）…`, 'ok');
    await submitOrders(
      [{ steamId: it.steamId, action: 'price', histKey: it.histKey, itemName: it.name || it.code, currency: cur }],
      true
    );
  }

  panel.addEventListener('click', async (e) => {
    const subBtn = e.target.closest('[data-dko-sub]');
    if (subBtn) {
      switchSubtab(subBtn.dataset.dkoSub);
      return;
    }
    const rowPrice = e.target.closest('[data-dko-row-price]');
    if (rowPrice) {
      const it = state.items.find((x) => itemKey(x) === rowPrice.dataset.dkoRowPrice);
      if (it) {
        try {
          await requestPriceForItem(it);
        } catch (err) {
          showBanner(`提交查价失败：${err.message}`, 'err');
        }
      }
      return;
    }
    const rowPick = e.target.closest('[data-dko-row-pick]');
    if (rowPick) {
      const key = rowPick.dataset.dkoRowPick;
      const it = state.items.find((x) => itemKey(x) === key);
      if (it) {
        if (state.selected.has(key)) state.selected.delete(key);
        else state.selected.set(key, it);
        renderInventory();
      }
      return;
    }
    const cancelOrd = e.target.closest('[data-dko-cancel-order]');
    if (cancelOrd) {
      try {
        await apiJson(`/api/dko/trade/orders/${encodeURIComponent(cancelOrd.dataset.dkoCancelOrder)}/cancel`, {
          method: 'POST',
        });
        await loadOrders();
      } catch (err) {
        showBanner(`取消指令失败：${err.message}`, 'err');
      }
      return;
    }
    const delist = e.target.closest('[data-dko-delist]');
    if (delist) {
      const lid = Number(delist.dataset.dkoDelist);
      const sid = delist.dataset.dkoDelistSid;
      if (!confirm(`确认下架账号 ${sid} 的挂单 #${lid}？`)) return;
      try {
        await submitOrders([{ steamId: sid, action: 'cancel', listingId: lid }]);
        showBanner(`已提交下架指令 #${lid}，请在「指令执行记录」查看结果。`, 'ok');
      } catch (err) {
        showBanner(`提交下架失败：${err.message}`, 'err');
      }
    }
  });

  els.invRows.addEventListener('change', (e) => {
    const cb = e.target.closest('[data-dko-pick]');
    if (!cb) return;
    const key = cb.dataset.dkoPick;
    const it = state.items.find((x) => itemKey(x) === key);
    if (cb.checked && it) state.selected.set(key, it);
    else state.selected.delete(key);
    updateFeeAndSelection();
  });

  els.checkAll.addEventListener('change', () => {
    for (const it of state.items) {
      if (it.lock || Number(it.heroLvl || 0) < 20) continue;
      const key = itemKey(it);
      if (els.checkAll.checked) state.selected.set(key, it);
      else state.selected.delete(key);
    }
    renderInventory();
  });

  els.currency.addEventListener('change', () => {
    els.price.min = els.currency.value === 'stars' ? '10' : '10000';
    updateFeeAndSelection();
  });
  els.price.addEventListener('input', updateFeeAndSelection);
  els.dur.addEventListener('change', updateFeeAndSelection);

  els.queryBtn.addEventListener('click', () => loadInventory().catch((e) => showBanner(e.message, 'err')));
  els.search.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') loadInventory().catch((err) => showBanner(err.message, 'err'));
  });
  els.cat.addEventListener('change', () => loadInventory().catch((e) => showBanner(e.message, 'err')));
  els.accFilter.addEventListener('change', () => loadInventory().catch((e) => showBanner(e.message, 'err')));
  els.includeLocked.addEventListener('change', () => loadInventory().catch((e) => showBanner(e.message, 'err')));

  els.refreshBtn.addEventListener('click', async () => {
    try {
      await Promise.all([loadInventory(), loadOrders()]);
    } catch (err) {
      showBanner(`刷新失败：${err.message}`, 'err');
    }
  });

  els.checkPriceBtn.addEventListener('click', async () => {
    const first = state.selected.values().next().value;
    if (!first) return;
    try {
      await requestPriceForItem(first);
    } catch (err) {
      showBanner(`提交查价失败：${err.message}`, 'err');
    }
  });

  els.submitListBtn.addEventListener('click', async () => {
    const picked = Array.from(state.selected.values());
    if (picked.length === 0) return;
    const cur = els.currency.value;
    const dur = Number(els.dur.value) || 0;
    const price = Math.floor(Number(els.price.value));
    const minPrice = cur === 'stars' ? 10 : 10000;
    const unit = cur === 'stars' ? '黎明之焰' : '金币';
    if (!Number.isFinite(price) || price < minPrice) {
      showBanner(`请输入有效单价（${unit} 最低 ${fmtNum(minPrice)}）。`, 'err');
      return;
    }
    const durText = dur === 1 ? '7 天 (3%)' : '2 天 (1%)';
    const allowSuspect = els.allowSuspect.checked;
    const ok = confirm(
      `确认手工上架以下指定物品？\n\n` +
        `• 件数：${picked.length} 件\n` +
        `• 单价：${fmtNum(price)} ${unit}\n` +
        `• 时长：${durText}\n` +
        `• 风控价放行：${allowSuspect ? '是（注意风险）' : '否（默认拦截）'}\n\n` +
        `系统仅会执行你本次勾选的这 ${picked.length} 单，不会自动上架其他物品。`
    );
    if (!ok) return;
    try {
      const orders = picked.map((it) => ({
        steamId: it.steamId,
        action: 'list',
        itemId: it.id,
        itemName: it.name || it.code,
        histKey: it.histKey || undefined,
        price,
        currency: cur,
        dur,
        allowSuspectPrice: allowSuspect,
      }));
      await submitOrders(orders);
      state.selected.clear();
      els.checkAll.checked = false;
      renderInventory();
      switchSubtab('orders');
      showBanner(`已提交 ${orders.length} 条手工上架指令，worker-dko 将在各账号下一个安全同步点（约 2–15 秒）逐单执行。`, 'ok');
    } catch (err) {
      showBanner(`提交上架失败：${err.message}`, 'err');
    }
  });

  els.viewBtn.addEventListener('click', async () => {
    const sid = els.viewAcc.value;
    if (!sid) {
      showBanner('请先选择一个 DKO 账号。', 'err');
      return;
    }
    els.viewMeta.textContent = '已派发查询指令，等待返回（约 2–15 秒）…';
    try {
      await submitOrders([{ steamId: sid, action: 'view' }], true);
    } catch (err) {
      els.viewMeta.textContent = `提交失败：${err.message}`;
    }
  });

  els.collectBtn.addEventListener('click', async () => {
    const sid = els.viewAcc.value;
    if (!sid) {
      showBanner('请先选择一个 DKO 账号。', 'err');
      return;
    }
    if (!confirm(`确认领取账号 ${sid} 交易行货款盒中的全部金币、黎明之焰与退回物品？`)) return;
    try {
      await submitOrders([{ steamId: sid, action: 'collect' }]);
      showBanner('已提交领款指令，请在「指令执行记录」查看结果。', 'ok');
    } catch (err) {
      showBanner(`提交领款失败：${err.message}`, 'err');
    }
  });

  els.matSearch.addEventListener('input', renderMats);
  els.matType.addEventListener('change', () => {
    state.selectedMats.clear();
    els.matCheckAll.checked = false;
    renderMats();
  });
  els.matOnlyPositive.addEventListener('change', renderMats);
  els.matMode.addEventListener('change', () => {
    els.matAmount.value = els.matMode.value === 'fixed' ? '10000' : '0';
    els.matAmount.placeholder = els.matMode.value === 'fixed' ? '每号打包数量' : '每号保留余量';
    renderMats();
  });
  els.matAmount.addEventListener('input', renderMats);
  els.matAutoList.addEventListener('change', renderMats);
  els.matListCur.addEventListener('change', () => {
    els.matListPrice.min = els.matListCur.value === 'stars' ? '10' : '10000';
    renderMats();
  });
  els.matPriceMode.addEventListener('change', renderMats);
  els.matListPrice.addEventListener('input', renderMats);
  els.matListDur.addEventListener('change', renderMats);
  els.matAllowSuspect.addEventListener('change', renderMats);
  els.matCheckPriceBtn.addEventListener('click', async () => {
    const mat = els.matType.value || 'small_taz';
    const cur = els.matListCur.value || 'gold';
    const anyAcc = state.accounts[0];
    if (!anyAcc) {
      showBanner('暂无已扫描的 DKO 账号，请先刷新。', 'warn');
      return;
    }
    const hk = `res:mat:${mat}:0`;
    showBanner(`已派发只读查价 (${hk}, ${cur})，等待返回（约 2–15 秒）…`, 'ok');
    try {
      await submitOrders(
        [{ steamId: anyAcc.steamId, action: 'price', histKey: hk, itemName: MAT_LABELS[mat] || mat, currency: cur }],
        true
      );
    } catch (err) {
      showBanner(`查价失败：${err.message}`, 'err');
    }
  });
  els.matRows.addEventListener('change', (e) => {
    const cb = e.target.closest('[data-dko-mat-pick]');
    if (!cb) return;
    if (cb.checked) state.selectedMats.add(cb.dataset.dkoMatPick);
    else state.selectedMats.delete(cb.dataset.dkoMatPick);
    updateMatSelection();
  });
  els.matCheckAll.addEventListener('change', () => {
    const rows = getFilteredMatAccounts();
    for (const a of rows) {
      if (calcPackAmountForAccount(a) <= 0) continue;
      if (els.matCheckAll.checked) state.selectedMats.add(a.steamId);
      else state.selectedMats.delete(a.steamId);
    }
    renderMats();
  });
  els.matSubmitBtn.addEventListener('click', async () => {
    const mat = els.matType.value || 'small_taz';
    const autoList = els.matAutoList.checked;
    const cur = els.matListCur.value || 'gold';
    const minP = cur === 'stars' ? 10 : 10000;
    const unit = cur === 'stars' ? '黎明之焰' : '金币';
    const dur = Number(els.matListDur.value) || 0;
    const allowSuspect = els.matAllowSuspect.checked;
    const orders = [];
    const followups = [];
    let totalPack = 0;
    for (const sid of state.selectedMats) {
      const acc = state.accounts.find((a) => a.steamId === sid);
      if (!acc) continue;
      if (autoList && Number(acc.heroLvl || 0) < 20) continue;
      const amt = calcPackAmountForAccount(acc);
      if (amt <= 0) continue;
      let price = null;
      if (autoList) {
        price = calcPackPriceForAmount(amt);
        if (price == null || price < minP) continue;
      }
      orders.push({
        steamId: sid,
        action: 'pack_mat',
        matId: mat,
        amount: amt,
        itemName: MAT_LABELS[mat] || mat,
      });
      if (autoList) {
        followups.push({
          steamId: sid,
          itemName: `${MAT_LABELS[mat] || mat} × ${amt}`,
          histKey: `res:mat:${mat}:0`,
          price,
          currency: cur,
          dur,
          allowSuspectPrice: allowSuspect,
        });
      }
      totalPack += amt;
    }
    if (orders.length === 0) return;
    if (orders.length > 50) {
      showBanner(`单次最多提交 50 个账号（当前 ${orders.length} 个），请分批勾选。`, 'warn');
      return;
    }
    const ok = confirm(
      `确认提交${autoList ? '「一步打包并上架」' : '「仅打包」'}指令？\n\n` +
        `• 材料：${MAT_LABELS[mat] || mat}\n` +
        `• 账号数：${orders.length} 号\n` +
        `• 预计总打包：${fmtNum(totalPack)}\n` +
        (autoList
          ? `• 挂单币种：${unit} · 时长：${dur === 1 ? '7 天 (3%)' : '2 天 (1%)'}\n` +
            `• 风控价放行：${allowSuspect ? '是（注意：极低价可能触发官方 cheap 风控或被其他玩家秒走）' : '否（默认拦截偏离中位数 10x）'}\n\n` +
            `提交后请保持本页面打开约 20–30 秒，等打包同步确认后会自动派发对应上架指令。`
          : `\n每号将占用 1 个背包空位，打包完成后可在「全池物品与上架 → 材料」中勾选上架。`)
    );
    if (!ok) return;
    try {
      const resp = await submitOrders(orders, autoList);
      if (autoList && Array.isArray(resp.orders)) {
        for (let i = 0; i < resp.orders.length && i < followups.length; i++) {
          state.autoListAfterPack.set(resp.orders[i].orderId, followups[i]);
        }
      }
      state.selectedMats.clear();
      els.matCheckAll.checked = false;
      renderMats();
      switchSubtab('orders');
      showBanner(
        autoList
          ? `已提交 ${orders.length} 条打包指令；请保持本页打开约 20–30 秒，每单打包确认后会自动派发上架！`
          : `已提交 ${orders.length} 条材料打包指令，等待各账号完成战斗段同步后自动回报。`,
        'ok'
      );
    } catch (err) {
      showBanner(`提交失败：${err.message}`, 'err');
    }
  });

  async function onTabChange() {
    const dialog = document.getElementById('steamMarketDialog');
    if (!dialog || dialog.dataset.marketTab !== 'dkoTrade') return;
    try {
      if (!state.initialized) {
        state.initialized = true;
        await Promise.all([loadInventory(), loadOrders()]);
      } else {
        await loadOrders();
      }
    } catch (err) {
      showBanner(`加载失败：${err.message}`, 'err');
    }
  }

  window.addEventListener('market-tab-change', onTabChange);
})();
