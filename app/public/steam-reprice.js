(() => {
  const dialog = $('steamMarketDialog');
  if (!dialog) return;
  const panel = $('marketListingsPanel');
  const mc = window.marketCurrency;
  panel.innerHTML = `
    <div class="reprice-bar">
      <select id="repriceAccount" aria-label="筛选账号"><option value="">全部账号</option></select>
      <select id="repriceState" aria-label="筛选卖单状态"><option value="all">全部状态</option><option value="listed">在售</option><option value="confirmation">待确认</option><option value="held">暂挂</option></select>
      <label class="market-search-field">${icon('search')}<input id="repriceSearch" type="search" placeholder="搜索物品或卖单号" aria-label="搜索卖单"></label>
      <label class="reprice-compact-field" title="在售时间至少（小时）"><span>≥</span><input id="repriceMinAge" type="number" min="0" step="1" value="0" aria-label="在售至少小时"><span>h</span></label>
      <label class="reprice-compact-field" title="高于最低在售价至少（原币）"><span>差价 ≥</span><input id="repriceMinDifference" type="number" min="0" step="0.01" value="0" aria-label="高于最低价至少原币"></label>
      <button id="refreshListings" class="primary" type="button">${icon('refresh')}刷新卖单</button>
    </div>
    <p id="repriceStatus" class="hint" role="status" aria-live="polite"></p>
    <div class="steam-table">
      <table class="reprice-table">
        <thead>
          <tr>
            <th>账号 / 物品</th>
            <th>实际状态</th>
            <th class="num">原单买家支付</th>
            <th class="num">最低在售价 / 价差</th>
            <th class="num">在售时间</th>
          </tr>
        </thead>
        <tbody id="repriceRows"></tbody>
      </table>
      <div id="repriceEmpty" class="empty"><strong>尚无完整卖单快照</strong><p>点击右上角「刷新卖单」读取当前在售清单。</p></div>
    </div>
    <div class="market-page-footer">
      <span id="repriceAccountStatus"></span>
      <span id="repriceSelection"></span>
    </div>`;

  let state = null, loading = null, generation = 0, timer = null;
  const money = mc.money;
  function setStatus(message, error = false) {
    const el = $('repriceStatus');
    el.textContent = message || '';
    el.classList.toggle('error', !!error && !!message);
  }
  const action = fn => async event => { try { await fn(event); } catch (error) { setStatus(error.message, true); } };
  function accountLabel(id) {
    const acct = state?.accounts?.find(a => a.steamid === id);
    return mc.resolveAccountName(acct?.profile, id, acct?.label || id);
  }
  function hasActiveFilter() {
    return $('repriceState').value !== 'all'
      || !!$('repriceSearch').value.trim()
      || (Number($('repriceMinAge').value) || 0) > 0
      || (Number($('repriceMinDifference').value) || 0) > 0;
  }
  function visible() {
    const account = $('repriceAccount').value, status = $('repriceState').value, query = $('repriceSearch').value.trim().toLowerCase();
    const age = Math.max(0, Number($('repriceMinAge').value) || 0) * 3600000, difference = Math.max(0, Number($('repriceMinDifference').value) || 0) * 100;
    return (state?.listings || []).filter(row =>
      (!account || row.steamid === account)
      && (!query || `${row.name} ${row.hash} ${row.listingId}`.toLowerCase().includes(query))
      && (!age || (row.firstListedAt && Date.now() - row.firstListedAt >= age))
      && (!difference || (Number.isSafeInteger(row.fen) && row.buyerFen - row.fen >= difference))
      && (status === 'all' || row.state === status)
    ).sort((a, b) =>
      mc.id(a.currency ?? 23) - mc.id(b.currency ?? 23)
      || (b.buyerFen - (b.fen ?? b.buyerFen)) - (a.buyerFen - (a.fen ?? a.buyerFen))
      || b.buyerFen - a.buyerFen
    );
  }
  function updateOptions(id, values, all = false) {
    const select = $(id), value = select.value;
    const html = (all ? '<option value="">全部账号</option>' : '') + values.map(a =>
      `<option value="${esc(a.steamid)}">${esc(mc.resolveAccountName(a.profile, a.steamid, a.label || a.steamid))}${a.connected === false ? ' · 未连接' : ''}</option>`
    ).join('');
    if (select.innerHTML !== html) {
      select.innerHTML = html;
      if ([...select.options].some(o => o.value === value)) select.value = value;
    }
  }
  function renderEmpty(rows, visibleAccounts, completeCount, failedAccounts) {
    const emptyEl = $('repriceEmpty');
    if (rows.length > 0) {
      emptyEl.hidden = true;
      emptyEl.innerHTML = '';
      return;
    }
    const account = $('repriceAccount').value;
    const scopedAll = (state?.listings || []).filter(r => !account || r.steamid === account);
    const totalAccounts = visibleAccounts.length;
    emptyEl.hidden = false;
    if (scopedAll.length > 0 && hasActiveFilter()) {
      emptyEl.innerHTML = `<strong>当前筛选条件下无匹配卖单</strong><p>所选范围内已有 ${mc.count(scopedAll.length)} 件在售快照。</p><button type="button" class="outline" data-reprice-clear>清除筛选</button>`;
    } else if (failedAccounts.length > 0) {
      emptyEl.innerHTML = `<strong>部分账号卖单读取失败</strong><p>失败 ${mc.count(failedAccounts.length)} / ${mc.count(totalAccounts)}，完整 ${mc.count(completeCount)} / ${mc.count(totalAccounts)}，尚未确认全量在售卖单。</p><button type="button" class="outline" data-reprice-refresh>${icon('refresh')}重新刷新卖单</button>`;
    } else if (totalAccounts === 0 || completeCount < totalAccounts) {
      emptyEl.innerHTML = `<strong>尚无完整卖单快照</strong><p>清单完整 ${mc.count(completeCount)} / ${mc.count(totalAccounts)} 个账号，点击刷新读取当前在售清单。</p><button type="button" class="primary" data-reprice-refresh>${icon('refresh')}刷新卖单</button>`;
    } else {
      emptyEl.innerHTML = `<strong>当前暂无在售卖单</strong><p>所选 ${mc.count(totalAccounts)} 个账号卖单快照已完整。</p>`;
    }
  }
  function render() {
    if (!state) return;
    updateOptions('repriceAccount', state.accounts || [], true);

    const accountFilter = $('repriceAccount').value;
    const visibleAccounts = (state.accounts || []).filter(a => !accountFilter || a.steamid === accountFilter);
    const completeCount = visibleAccounts.filter(a => a.complete).length;
    const failedAccounts = visibleAccounts.filter(a => a.error);
    const failedSummary = failedAccounts.map(a => `${mc.resolveAccountName(a.profile, a.steamid, a.label || a.steamid)}：${a.error}`).join('；');
    const statusEl = $('repriceAccountStatus');
    statusEl.textContent = `清单完整 ${mc.count(completeCount)} / ${mc.count(visibleAccounts.length)}` + (failedAccounts.length ? ` · 读取失败 ${mc.count(failedAccounts.length)} 个` : '');
    statusEl.title = failedSummary || '';

    const rows = visible();
    if (!$('repriceRows').contains(document.activeElement)) {
      $('repriceRows').innerHTML = rows.map(row => {
        const diffFen = Number.isSafeInteger(row.fen) ? row.buyerFen - row.fen : null;
        const quoteTip = [row.quotedAt ? `报价时间：${mc.fullTime(row.quotedAt)}` : '', row.quoteError || ''].filter(Boolean).join(' · ');
        const stateExtra = row.reason || (row.status && row.status !== row.state ? row.status : '');
        const pillHtml = mc.statusPill(row.state, {
          toneOverride: row.state === 'listed' ? 'quiet' : undefined,
          titleExtra: stateExtra
        });
        const buyPart = Number.isSafeInteger(row.buyFen)
          ? ` · 求购 ${esc(money(row.buyFen, row.currency))}${row.buyCount != null ? ` (${esc(row.buyCount)})` : ''}`
          : '';
        return `<tr>
          <td><strong>${esc(row.name || row.hash)}</strong><small title="卖单 ${esc(row.listingId)}">${esc(accountLabel(row.steamid))} · 卖单 ${esc(mc.shortId(row.listingId, 8))}</small></td>
          <td>${pillHtml}${row.reason ? `<small>${esc(row.reason)}</small>` : ''}</td>
          <td class="num">${esc(money(row.buyerFen, row.currency))}<small>到账 ${esc(money(row.sellerFen, row.currency))}</small></td>
          <td class="num" title="${esc(quoteTip)}">${esc(money(row.fen, row.currency))}<small>价差 ${diffFen != null ? esc(money(diffFen, row.currency)) : '—'}${buyPart}</small>${row.quoteError ? `<small class="error">${esc(row.quoteError)}</small>` : ''}</td>
          <td class="num" title="${esc(mc.fullTime(row.firstListedAt))}">${esc(mc.shortTime(row.firstListedAt))}</td>
        </tr>`;
      }).join('');
      renderEmpty(rows, visibleAccounts, completeCount, failedAccounts);
    }
    $('repriceSelection').textContent = `共 ${mc.count(state.listings?.length || 0)} 件 · 显示 ${mc.count(rows.length)} 件`;
  }
  const active = () => dialog.open && !panel.hidden;
  function refresh() {
    if (!active() || $('refreshListings').disabled) return Promise.resolve();
    if (loading) return loading;
    const current = generation, request = (async () => {
      try {
        const next = await api('market-reprice');
        if (current !== generation || !active()) return;
        state = next;
        render();
      } catch (error) {
        if (current === generation && active()) setStatus(error.message, true);
      } finally {
        if (loading === request) loading = null;
      }
    })();
    loading = request;
    return request;
  }
  function stopPolling() { generation++; clearInterval(timer); timer = null; loading = null; }
  window.addEventListener('market-tab-change', () => {
    stopPolling();
    if (active()) {
      refresh();
      timer = setInterval(() => { if (!document.hidden) refresh(); }, 2500);
    }
  });
  dialog.addEventListener('close', () => { stopPolling(); });
  for (const id of ['repriceAccount', 'repriceState', 'repriceSearch', 'repriceMinAge', 'repriceMinDifference']) {
    $(id).addEventListener('input', render);
  }
  const triggerRefresh = action(async () => {
    if ($('refreshListings').disabled) return;
    const account = $('repriceAccount').value;
    const current = ++generation;
    $('refreshListings').disabled = true;
    try {
      const next = await api('market-reprice-refresh', account ? { steamids: [account] } : {});
      if (current !== generation || !active()) return;
      state = next;
      render();
      const selected = (next.accounts || []).filter(a => a.connected && (!account || a.steamid === account));
      const failed = selected.filter(a => a.error).length;
      const complete = selected.filter(a => a.complete).length;
      setStatus(selected.length ? `读取完成 · 清单完整 ${mc.count(complete)} / ${mc.count(selected.length)}${failed ? ` · 读取失败 ${mc.count(failed)} 个` : ''}` : '当前没有可读取的账号。', failed > 0);
    } finally {
      $('refreshListings').disabled = false;
    }
  });
  $('refreshListings').onclick = triggerRefresh;
  $('repriceEmpty').onclick = event => {
    if (event.target.closest('[data-reprice-refresh]')) { triggerRefresh(event); return; }
    if (event.target.closest('[data-reprice-clear]')) {
      $('repriceState').value = 'all';
      $('repriceSearch').value = '';
      $('repriceMinAge').value = '0';
      $('repriceMinDifference').value = '0';
      render();
    }
  };
})();
