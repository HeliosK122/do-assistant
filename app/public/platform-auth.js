/* Zero-cookie same-origin token transport for SteamHub Admin UI.
 * Loaded strictly BEFORE app.js:
 * 1. Strips ?auth=... from address bar immediately via history.replaceState.
 * 2. Automatically attaches x-control-token on same-origin /api/* fetch calls
 *    so NO cross-port 127.0.0.1 cookie is ever stored in the browser cookie jar.
 */
(() => {
  'use strict';
  const meta = document.querySelector('meta[name="control-token"]');
  const tok = meta ? meta.content : '';
  try {
    const u = new URL(location.href);
    if (u.searchParams.has('auth')) {
      u.searchParams.delete('auth');
      history.replaceState(null, '', u.pathname + u.search + u.hash);
    }
  } catch (_) {}
  if (!tok || tok === '__TOKEN__') return;

  const origFetch = window.fetch.bind(window);
  window.fetch = (input, init) => {
    try {
      const urlStr = typeof input === 'string'
        ? input
        : (input instanceof URL ? input.href : (input && input.url) || '');
      const resolved = new URL(urlStr, location.origin);
      if (resolved.origin === location.origin && resolved.pathname.startsWith('/api/')) {
        const nextInit = Object.assign({}, init || {});
        const hdrs = new Headers(nextInit.headers || (input instanceof Request ? input.headers : undefined));
        if (!hdrs.has('x-control-token')) {
          hdrs.set('x-control-token', tok);
        }
        nextInit.headers = hdrs;
        return origFetch(input, nextInit);
      }
    } catch (_) {}
    return origFetch(input, init);
  };
})();
