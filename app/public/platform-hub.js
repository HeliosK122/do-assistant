/* Standalone Dungekon Online UI Status Controller (hot-plug disabled). */
(() => {
  'use strict';
  let timer = null;

  function hideNonDoTabs() {
    for (const id of ['marketAutoTab', 'marketQueueTab', 'marketScanTab', 'marketConfirmTab', 'marketRecordsTab']) {
      const el = document.getElementById(id);
      if (el) el.hidden = true;
    }
    const pulse = document.getElementById('marketTopbarPulse');
    if (pulse) pulse.hidden = true;
  }

  async function refresh() {
    try {
      const resp = await fetch('/api/hub/overview?compact=1');
      if (!resp.ok) return;
      const ov = await resp.json();
      const dko = (Array.isArray(ov.plugins) ? ov.plugins : []).find(p => p.gameCode === 'dko');
      const sub = document.getElementById('platformBrandSub');
      const dot = document.getElementById('psDot');
      const name = document.getElementById('psName');
      const meta = document.getElementById('psMeta');
      if (sub) sub.textContent = `在线连接 ${ov.summary?.sharedCmConnections ?? 0}`;
      if (name) name.textContent = 'Dungekon Online';
      if (dko && dko.alive) {
        if (dot) dot.className = 'ps-dot online';
        if (meta) meta.textContent = `${dko.runningAccountCount ?? 0}/${dko.assignedAccountCount ?? 0}`;
      } else {
        if (dot) dot.className = 'ps-dot offline';
        if (meta) meta.textContent = '启动中';
      }
    } catch (_) {}
  }

  function schedule() {
    if (timer) clearTimeout(timer);
    timer = setTimeout(async () => {
      if (!document.hidden) await refresh();
      schedule();
    }, 4000);
  }

  document.addEventListener('DOMContentLoaded', () => {
    hideNonDoTabs();
    void refresh();
    schedule();
  });
})();