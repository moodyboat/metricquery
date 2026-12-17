/* 数据资产管理与应用平台 共享前端工具(全离线、相对路径) */
window.Platform = (function () {
  const root = document.documentElement;
  const integrated = location.pathname.startsWith('/metricquery/');
  if (integrated) {
    const icon = document.querySelector('link[rel="icon"]');
    if (icon) { icon.removeAttribute('type'); icon.href = '/i18n-img/zh-CN/gientech.ico'; }
    root.dataset.brand = 'yuanqi';
  }
  // 专属页面由功能目录确定岗位。共享页通过明确的链接参数进入，可在两个标签页同时使用。
  const querySpace = new URLSearchParams(location.search);
  const sharedWarehouse = querySpace.get('space') === 'warehouse' ||
    (!querySpace.has('space') && ['ops','architect'].includes(querySpace.get('role')));
  const warehouse = root.dataset.product === 'warehouse' || (root.dataset.product === 'shared' && sharedWarehouse);
  const space = root.dataset.space = warehouse ? 'warehouse' : 'business';
  const home = warehouse ? 'portal.html?space=warehouse' : 'portal.html';
  const productName = warehouse ? '资产治理与管理' : '资产分析与应用';
  const themes = new Map([
    ['indigo', '靛蓝'], ['jade', '墨青'], ['copper', '暖铜'], ['midnight', '深夜']
  ]);
  const themeKey = 'metricquery.theme';
  const palette = Object.freeze(Array.from({ length: 8 }, (_, i) => `var(--series-${i + 1})`));
  const chartOptions = new WeakMap();
  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
  let themeControl;

  function applyTheme(id) {
    const theme = root.matches('[data-horizon]') ? 'midnight' : (themes.has(id) ? id : 'midnight');
    if (root.dataset.theme === theme) return;
    root.dataset.theme = theme;
    if (themeControl) themeControl.value = theme;
    for (const el of document.querySelectorAll('[_echarts_instance_]')) {
      const chart = window.echarts?.getInstanceByDom(el);
      const option = chartOptions.get(chart);
      if (option) chart.setOption(chartPaint(option));
    }
  }

  let savedTheme;
  try { savedTheme = localStorage.getItem(themeKey); } catch { /* 存储不可用时仍可在本页换肤 */ }
  applyTheme(savedTheme);
  window.addEventListener('storage', event => {
    if (event.key === themeKey || event.key === null) applyTheme(event.newValue);
  });

  document.addEventListener('DOMContentLoaded', () => {
    const actions = document.querySelector('.heading-actions');
    if (!actions) return;
    const label = document.createElement('label');
    label.className = 'theme-control';
    label.title = '切换配色方案';
    label.innerHTML = '<span aria-hidden="true" class="theme-swatch"></span><select aria-label="配色方案"></select>';
    themeControl = label.querySelector('select');
    for (const [id, name] of themes) themeControl.add(new Option(name, id));
    themeControl.value = root.dataset.theme;
    themeControl.addEventListener('change', () => {
      applyTheme(themeControl.value);
      try { localStorage.setItem(themeKey, themeControl.value); } catch { /* 当前页面已应用 */ }
    });
    actions.append(label);
    const meta = actions.querySelector('.sync-meta,.hdr-meta');
    if (meta) {
      const narrow = window.matchMedia('(max-width:760px)');
      const details = document.createElement('details'), summary = document.createElement('summary');
      details.className = 'heading-status'; summary.textContent = '数据状态'; details.append(summary);
      function arrangeStatus() {
        if (narrow.matches && meta.parentNode === actions) {
          actions.append(details); details.append(meta);
        } else if (!narrow.matches && meta.parentNode === details) {
          actions.prepend(meta); details.remove(); details.open = false;
        }
      }
      arrangeStatus();
      narrow.addListener(arrangeStatus);
    }
  });

  // Canvas 无法解析 CSS 变量。仅转换颜色属性，指标名称、维度值和格式化函数保持原样。
  function chartPaint(option) {
    const css = getComputedStyle(root);
    const cache = new Map();
    function resolve(value, paint) {
      if (Array.isArray(value)) return value.map(item => resolve(item, paint));
      if (value && typeof value === 'object') {
        return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, resolve(item, /color$/i.test(key))]));
      }
      if (!paint || typeof value !== 'string' || !value.startsWith('var(--')) return value;
      if (!cache.has(value)) cache.set(value, css.getPropertyValue(value.slice(4, -1)).trim());
      return cache.get(value);
    }
    const text = 'var(--txt)', muted = 'var(--muted)', border = 'var(--line)', card = 'var(--card)';
    const opt = { color: palette, ...option, textStyle: { color: text, ...option.textStyle } };
    function styled(part, defaults) {
      const result = { ...defaults, ...part };
      for (const [key, value] of Object.entries(defaults)) {
        if (value && typeof value === 'object') result[key] = { ...value, ...part[key] };
      }
      return result;
    }
    for (const name of ['xAxis', 'yAxis']) {
      if (!opt[name]) continue;
      const axis = a => styled(a, { axisLabel: { color: muted }, nameTextStyle: { color: muted },
        axisLine: { lineStyle: { color: border } }, splitLine: { lineStyle: { color: border } } });
      opt[name] = Array.isArray(opt[name]) ? opt[name].map(axis) : axis(opt[name]);
    }
    if (opt.legend) opt.legend = styled(opt.legend, { textStyle: { color: text }, pageTextStyle: { color: muted },
      pageIconColor: muted, pageIconInactiveColor: border, inactiveColor: muted });
    if (opt.tooltip) opt.tooltip = styled(opt.tooltip, { backgroundColor: 'var(--code-bg)', borderColor: border,
      textStyle: { color: 'var(--code-fg)' } });
    if (opt.dataZoom) opt.dataZoom = opt.dataZoom.map(z => z.type === 'slider' ? styled(z, {
      textStyle: { color: muted }, borderColor: border, fillerColor: 'var(--chart-fill)',
      handleStyle: { color: card, borderColor: muted }, moveHandleStyle: { color: muted },
      dataBackground: { lineStyle: { color: muted }, areaStyle: { color: border } },
      selectedDataBackground: { lineStyle: { color: 'var(--accent)' }, areaStyle: { color: 'var(--chart-fill)' } }
    }) : z);
    opt.series = opt.series.map(s => s.type === 'pie' ? styled(s, { label: { color: text } }) : s);
    if (reduceMotion.matches) opt.animation = false;
    return resolve(opt, false);
  }

  function setChartOption(chart, option, ...args) {
    chartOptions.set(chart, option);
    chart.setOption(chartPaint(option), ...args);
  }

  const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[c]));

  function toast(msg, ok) {
    let t = document.getElementById('toast');
    if (!t) {
      t = document.createElement('div');
      t.id = 'toast';
      document.body.appendChild(t);
    }
    t.textContent = msg;
    t.style.background = ok ? 'var(--toast-ok)' : 'var(--code-bg)';
    t.style.display = 'block';
    requestAnimationFrame(() => t.classList.add('show'));
    clearTimeout(t._h);
    t._h = setTimeout(() => t.classList.remove('show'), 3400);
  }

  async function _req(method, path, body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    if (/^kb\/(tree|items|files\/\d+\/preview)(\?|$)/.test(path))
      path += (path.includes('?')?'&':'?')+'space='+space;
    const resp = await fetch('../api/' + path.replace(/^\/+/, ''), opts);
    const data = await resp.json();
    if (!resp.ok || !data.success) {
      throw new Error(data.error || ('接口异常 HTTP ' + resp.status));
    }
    return data.data;
  }

  const apiGet = path => _req('GET', path);
  const apiPost = (path, body) => _req('POST', path, body);
  const apiPut = (path, body) => _req('PUT', path, body);
  const apiDelete = path => _req('DELETE', path);

  async function loadReconBadge() {
    if (warehouse) return;
    try {
      const badge = document.getElementById('recon-badge');
      if (!badge) return;
      const r = await fetch('../api/reconcile/summary').then(x => x.json());
      if (!r.success || !r.data || !r.data.ready) return;
      if (r.data.p0 > 0) {
        badge.textContent = r.data.p0;
        badge.className = 'navbadge';
        badge.title = `业财对账高危差异 ${r.data.p0} 项，总差异 ${r.data.mismatch_total} / ${r.data.total_rules} 项`;
        badge.style.display = '';
      } else if (r.data.mismatch_total > 0) {
        badge.textContent = r.data.mismatch_total;
        badge.className = 'navbadge warn';
        badge.title = `业财对账一般差异 ${r.data.mismatch_total} / ${r.data.total_rules} 项`;
        badge.style.display = '';
      } else {
        badge.style.display = 'none';
      }
    } catch { /* ignore */ }
  }

  async function loadOpsBadge() {
    try {
      const badge = document.getElementById('ops-badge');
      if (!badge) return;
      const r = await fetch('../api/ops/summary-badge').then(x => x.json());
      if (!r.success || !r.data) return;
      const p0 = Number(r.data.open_p0 || 0), total = Number(r.data.open_total || 0);
      if (p0 > 0) {
        badge.textContent = p0;
        badge.className = 'navbadge';
        badge.title = `自动运维待处置高危 P0 工单 ${p0} 项（总待处理 ${total} 项）`;
        badge.style.display = '';
      } else if (total > 0) {
        badge.textContent = total;
        badge.className = 'navbadge warn';
        badge.title = `自动运维待处置工单 ${total} 项，今日已自愈 ${r.data.today_healed || 0} 项`;
        badge.style.display = '';
      } else {
        badge.style.display = 'none';
      }
    } catch { /* ignore */ }
  }

  async function loadAlertBadge() {
    if (!warehouse) return loadReconBadge();
    loadOpsBadge();
    try {
      const r = await fetch('../api/alerts/summary').then(x => x.json());
      if (!r.success || !r.data || !r.data.ready) return;
      const badge = document.getElementById('alert-badge');
      if (!badge) return;
      if (r.data.p0 > 0) {
        badge.textContent = r.data.p0;
        badge.className = 'navbadge';
        badge.title = `当前有 ${r.data.p0} 项高危预警，共 ${r.data.total} 项预警`;
        badge.style.display = '';
      } else if (r.data.total > 0) {
        badge.textContent = r.data.total;
        badge.className = 'navbadge warn';
        badge.title = `当前有 ${r.data.total} 项质量预警`;
        badge.style.display = '';
      } else {
        badge.style.display = 'none';
      }
    } catch { /* ignore */ }
  }

  function fmtNum(v, digits = 2) {
    if (v === null || v === undefined || v === '') return '—';
    const n = Number(v);
    if (!isFinite(n)) return String(v);
    return n.toLocaleString('zh-CN', { maximumFractionDigits: digits });
  }

  function fmtInt(v) {
    if (v === null || v === undefined || v === '') return '—';
    const n = Number(v);
    if (!isFinite(n)) return String(v);
    return Math.round(n).toLocaleString('zh-CN');
  }

  function fmtBig(v) {
    if (v === null || v === undefined || v === '') return '—';
    const n = Number(v);
    if (!isFinite(n)) return String(v);
    const a = Math.abs(n);
    if (a >= 1e12) return (n / 1e12).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + ' 万亿';
    if (a >= 1e8) return (n / 1e8).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + ' 亿';
    if (a >= 1e4) return (n / 1e4).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + ' 万';
    return n.toLocaleString('zh-CN', { maximumFractionDigits: 2 });
  }

  function copyText(txt, tip = '已复制到剪贴板') {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(txt).then(() => toast(tip, true)).catch(() => _fallbackCopy(txt, tip));
    } else {
      _fallbackCopy(txt, tip);
    }
  }

  function _fallbackCopy(txt, tip) {
    const ta = document.createElement('textarea');
    ta.value = txt;
    document.body.appendChild(ta);
    ta.select();
    document.execCommand('copy');
    ta.remove();
    toast(tip, true);
  }

  function parseHash() {
    const raw = (location.hash || '').replace(/^#/, '');
    return new URLSearchParams(raw);
  }

  /* 统一克制分层标签：中性灰底为主，不制造彩虹色块噪声 */
  const LAYER_LABELS = {
    stg: 'STG', ods: 'ODS', dwd: 'DWD', dim: 'DIM', rec: 'REC',
    dws: 'DWS', ads: 'ADS', rs_dwd: 'RS_DWD', rs_app: 'RS_APP',
    mig: 'MIG', recon: 'RECON', jg_dm: '监管DM', metric: 'DWS指标',
    bi: 'BI数据集', bi_view: 'BI数据集', bl: '补录BL', gbase_report: '补录源',
  };

  function layerTag(layer) {
    const k = (layer || '').toLowerCase();
    const label = LAYER_LABELS[k] || (layer || '—').toUpperCase();
    return `<span class="tag muted" style="font-family:var(--mono);font-size:10.5px;letter-spacing:.02em">${esc(label)}</span>`;
  }

  /* 轻量通用弹窗 */
  function openModal({ title, bodyHtml, okText = '保存', wide = false, onSubmit }) {
    let mask = document.getElementById('plat-modal-mask');
    if (!mask) {
      mask = document.createElement('div');
      mask.id = 'plat-modal-mask';
      mask.className = 'modal-mask';
      document.body.appendChild(mask);
    }
    const opener = document.activeElement;
    mask.innerHTML = `
      <div class="modal ${wide ? 'wide' : ''}" role="dialog" aria-modal="true" aria-labelledby="pm-title">
        <div class="modal-hd"><b id="pm-title">${esc(title)}</b><button type="button" class="modal-close" aria-label="关闭">&times;</button></div>
        <div class="modal-body">${bodyHtml}</div>
        <div class="modal-ft">
          <button type="button" class="btn ghost" id="pm-cancel">取消</button>
          ${onSubmit ? `<button type="button" class="btn" id="pm-ok">${esc(okText)}</button>` : ''}
        </div>
      </div>`;
    const close = () => {
      mask.classList.remove('open');
      if (opener?.isConnected) opener.focus({ preventScroll: true });
    };
    mask.onkeydown = e => {
      if (e.key === 'Escape') { e.preventDefault(); close(); return; }
      if (e.key !== 'Tab') return;
      const fields = [...mask.querySelectorAll('a[href],button,input,textarea,select,[tabindex="0"]')]
        .filter(el => !el.disabled && el.getClientRects().length);
      const first = fields[0], last = fields[fields.length - 1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    };
    for (const label of mask.querySelectorAll('.form-fld > label')) {
      const field = label.nextElementSibling;
      if (field?.id) label.htmlFor = field.id;
    }
    mask.querySelector('.modal-close').onclick = close;
    mask.querySelector('#pm-cancel').onclick = close;
    mask.onclick = e => { if (e.target === mask) close(); };
    if (onSubmit) {
      const okBtn = mask.querySelector('#pm-ok');
      okBtn.onclick = async () => {
        okBtn.disabled = true;
        const orig = okBtn.textContent;
        okBtn.textContent = '提交中…';
        try {
          const res = await onSubmit(mask);
          if (res !== false) close();
        } catch (e) {
          toast(e.message || '操作失败');
        } finally {
          okBtn.disabled = false;
          okBtn.textContent = orig;
        }
      };
    }
    mask.classList.add('open');
    mask.querySelector('.modal-close').focus();
    return { mask, close };
  }

  function openRecord(side) {
    const body = side.closest('.record-body');
    if (!body || !matchMedia('(max-width:980px)').matches) return;
    body.classList.add('reading-record');
    body.querySelector('.record-back').focus();
  }

  const RETURN_RE = /^portal\.html(?:\?space=(?:business|warehouse))?(?:#(?:review|scene)(?:\?[^\s<>]*)?)?$/;
  const ROLE_META = {
    auditor: { name: '业财审计官', color: '#ffb476' },
    analyst: { name: '问数分析师', color: '#62efd7' },
    ops: { name: '自动运维官', color: '#ff94c6' },
    architect: { name: '数仓架构师', color: '#bea5ff' },
  };

  function safeReturnHref(raw) {
    if (typeof raw !== 'string') return '';
    const v = raw.trim();
    if (!v || v.length > 1200 || v.includes('..') || v.includes('//') || !RETURN_RE.test(v)) return '';
    return v;
  }

  function withReturn(url, opts = {}) {
    if (!url || /^https?:|^mailto:|^javascript:/i.test(url)) return url;
    const target = safeReturnHref(opts.from || '');
    if (!target) return url;
    const hashIdx = url.indexOf('#');
    const beforeHash = hashIdx >= 0 ? url.slice(0, hashIdx) : url;
    const hash = hashIdx >= 0 ? url.slice(hashIdx) : '';
    const qIdx = beforeHash.indexOf('?');
    const path = qIdx >= 0 ? beforeHash.slice(0, qIdx) : beforeHash;
    if (/(^|\/)portal\.html$/i.test(path)) return url;
    const params = new URLSearchParams(qIdx >= 0 ? beforeHash.slice(qIdx + 1) : '');
    params.set('from', target);
    const label = String(opts.label || '').trim().slice(0, 64);
    if (label) params.set('rv_ctx', label);
    return path + '?' + params.toString() + hash;
  }

  function mountReturnBanner() {
    if (document.getElementById('scene')) return;
    const qs = new URLSearchParams(location.search);
    const backHref = safeReturnHref(qs.get('from'));
    if (!backHref || backHref.includes('?space=warehouse') !== warehouse) return;
    const heading = document.querySelector('.work-heading');
    if (!heading || document.getElementById('agent-return-bar')) return;
    const hashPart = backHref.includes('#') ? backHref.slice(backHref.indexOf('#') + 1) : '';
    const isReview = hashPart.startsWith('review');
    const hp = new URLSearchParams(hashPart.includes('?') ? hashPart.slice(hashPart.indexOf('?') + 1) : '');
    const roleKey = hp.get('role') || '';
    const roleInfo = ROLE_META[roleKey] || { name: '源启智能体', color: '#55dbff' };
    const batch = hp.get('batch');
    const date = hp.get('date');
    const ctx = (qs.get('rv_ctx') || '').trim().slice(0, 64);
    const sceneHref = (backHref.includes('space=warehouse') ? 'portal.html?space=warehouse' : 'portal.html') +
      '#scene' + (ROLE_META[roleKey] ? '?role=' + roleKey : '');
    const crumbs = [
      batch ? `第 ${batch} 批研判` : (isReview ? '研判清单' : '智能空间'),
      ctx || (date ? `核对 ${date}` : ''),
    ].filter(Boolean).join(' · ');
    const bar = document.createElement('div');
    bar.id = 'agent-return-bar';
    bar.className = 'agent-return-bar';
    bar.style.setProperty('--agent-tone', roleInfo.color);
    bar.innerHTML = `<div class="arb-meta">
      <span class="arb-dot" aria-hidden="true"></span>
      <strong>${esc(roleInfo.name)}</strong>
      <span class="arb-ctx">${esc(crumbs)}</span>
    </div>
    <div class="arb-actions">
      <a class="arb-back" href="${esc(backHref)}">← ${isReview ? '返回继续研判' : '返回智能空间'}</a>
      ${isReview ? `<a class="arb-scene" href="${esc(sceneHref)}">智能空间</a>` : ''}
    </div>`;
    heading.before(bar);
  }

  return {
    space, warehouse, home, productName, palette, setChartOption, openRecord, withReturn, safeReturnHref,
    esc, toast, apiGet, apiPost, apiPut, apiDelete,
    loadAlertBadge, loadReconBadge, fmtNum, fmtInt, fmtBig, copyText, parseHash, layerTag, openModal,
    _mountReturnBanner: mountReturnBanner,
  };
})();
/* 桌面导航保留用户的宽度选择，窄屏通过菜单进入全部模块。 */
(function () {
  const root = document.documentElement;
  const compact = matchMedia('(max-width:1250px)');
  const mobile = matchMedia('(max-width:760px)');
  const preferenceKey = 'metricquery.navigation';
  let preference;
  try { preference = localStorage.getItem(preferenceKey); } catch { /* 存储关闭时使用当前会话 */ }

  function sizeRail() {
    root.dataset.rail = preference || (compact.matches ? 'compact' : 'full');
  }
  sizeRail();
  document.addEventListener('DOMContentLoaded', () => {
    // Project inline links, result actions and the menu from the same product directory.
    const directory = new Map(Array.from(document.querySelectorAll('#app-rail a[data-product]'),
      a => [a.getAttribute('href').split('?')[0],a.dataset.product]));
    const project = anchor => {
      const raw = anchor.getAttribute('href');
      if (!raw || raw.startsWith('#') || anchor.closest('#app-rail')) return;
      const target = new URL(raw, location.href);
      if (target.origin !== location.origin) return;
      const kind = directory.get(target.pathname.split('/').pop());
      if (!kind) return;
      const other = kind !== 'shared' && kind !== Platform.space;
      if (other) anchor.setAttribute('data-other-product','');
      else anchor.removeAttribute('data-other-product');
      if (kind === 'shared' && (Platform.warehouse || target.searchParams.has('space')) &&
          target.searchParams.get('space') !== Platform.space) {
        target.searchParams.set('space',Platform.space);
        anchor.setAttribute('href',raw.split(/[?#]/)[0]+target.search+target.hash);
      }
    };
    const projectLinks = node => {
      if (node.nodeType !== 1) return;
      if (node.matches('a[href]')) project(node);
      node.querySelectorAll('a[href]').forEach(project);
    };
    if (directory.size) {
      projectLinks(document.body);
      new MutationObserver(changes => {
        for (const change of changes) {
          if (change.type === 'attributes' && change.target.matches('a')) project(change.target);
          else change.addedNodes.forEach(projectLinks);
        }
      }).observe(document.body,{subtree:true,childList:true,attributes:true,attributeFilter:['href']});
    }
    for (const body of document.querySelectorAll('.record-body')) {
      const side = body.querySelector('.ws-side');
      body.addEventListener('click', e => {
        if (e.target.closest('.ws-main tr.clickable')) Platform.openRecord(side);
      });
      body.querySelector('.record-back').addEventListener('click', () => {
        body.classList.remove('reading-record');
        body.querySelector('tr.sel .record-name')?.focus();
      });
      const toolbar = body.parentElement.querySelector('.ws-toolbar,.metric-toolbar');
      for (const event of ['input','change','click']) {
        toolbar?.addEventListener(event, () => body.classList.remove('reading-record'));
      }
    }
    const rail = document.querySelector('.app-rail');
    if (!rail) return;
    const {space,warehouse,home,productName} = Platform;
    if (warehouse && location.pathname.endsWith('/reports.html')) {
      document.querySelector('.work-title h1').textContent='治理报告';
      document.title='治理报告 · 源启资产治理与管理';
    }
    for (const link of rail.querySelectorAll('a[data-product]')) {
      if (link.dataset.product !== 'shared' && link.dataset.product !== space) {
        (link.closest('.navtab')?.parentElement.matches('.nav-branch') ? link.parentElement : link).remove();
        continue;
      }
      if (warehouse && link.dataset.product === 'shared') link.setAttribute('href',link.getAttribute('href')+'?space=warehouse');
    }
    for (const group of rail.querySelectorAll('.nav-group')) {
      if (!group.querySelector('a')) group.remove();
      else if (warehouse && group.getAttribute('aria-label') === '决策与协作') group.setAttribute('aria-label','治理协作');
      else if (warehouse && group.getAttribute('aria-label') === '分析与业务') group.setAttribute('aria-label','指标管理');
    }
    if (warehouse) {
      const nav = rail.querySelector('nav');
      const tech = nav.querySelector('[aria-label="治理与运维"]');
      nav.querySelector('[aria-label="治理协作"]').after(tech);
      tech.prepend(tech.querySelector('[href="ops.html"]'));
    }
    const icon = name => `<svg class="ui-icon" aria-hidden="true"><use href="icons.svg?v=5.1.0#${name}"/></svg>`;
    rail.insertAdjacentHTML('afterbegin', `
      <a class="app-brand" href="${home}" aria-label="${productName}首页">
        ${root.dataset.brand === 'yuanqi' ? '<img class="suite-logo" src="/i18n-img/zh-CN/nav_logo.png" alt="源启"><span>' : '<img class="ui-icon" src="brand.svg" alt=""><span>源启'}<small>${productName}</small></span>
      </a>
      <button type="button" class="rail-close" aria-label="关闭导航">${icon('close')}</button>`);
    rail.insertAdjacentHTML('beforeend', `
      <button type="button" class="rail-toggle" aria-controls="app-rail">
        ${icon('collapse')}<span>收起导航</span>
      </button>`);
    document.querySelector('.work-heading').insertAdjacentHTML('afterbegin', `
      <button type="button" class="rail-open" aria-label="打开导航" aria-controls="app-rail" aria-expanded="false">
        ${icon('menu')}
      </button>`);
    for (const link of rail.querySelectorAll('.navtab')) {
      const id = link.getAttribute('href').split('.')[0];
      if (id === 'reports' && warehouse) link.querySelector('.nav-label').textContent='治理报告';
      if (id === 'portal') {
        link.querySelector('.nav-label').textContent = '智能空间';
        link.setAttribute('href',home);
      }
      const label = link.querySelector('.nav-label').textContent;
      link.title = label;
      link.setAttribute('aria-label', label);
      link.insertAdjacentHTML('afterbegin', icon(id));
    }
    const toggle = rail.querySelector('.rail-toggle');
    // 展开式侧栏和紧凑模式的同组导航均来自当前页面的静态目录。
    for (const button of rail.querySelectorAll('.nav-expand')) {
      const children = document.getElementById(button.getAttribute('aria-controls'));
      button.addEventListener('click', () => {
        children.hidden = !children.hidden;
        button.setAttribute('aria-expanded', String(!children.hidden));
        if (!children.hidden) children.scrollIntoView({ block: 'nearest' });
      });
    }
    const activeBranch = rail.querySelector('.nav-branch.active .nav-children');
    if (activeBranch) {
      const siblings = document.createElement('nav');
      siblings.className = 'hub-subnav';
      siblings.setAttribute('aria-label', '同组功能');
      for (const link of activeBranch.children) siblings.append(link.cloneNode(true));
      document.querySelector('.work-heading').after(siblings);
    }
    const current = rail.querySelector('[aria-current="page"]');
    const revealCurrent = () => {
      const target = current?.offsetWidth ? current : rail.querySelector('.nav-branch.active .navtab');
      if (target) target.scrollIntoView({ block: 'nearest', behavior: 'instant' });
    };
    revealCurrent();
    const open = document.querySelector('.rail-open');
    const close = rail.querySelector('.rail-close');
    const scrim = document.querySelector('.rail-scrim');

    function setRailSize() {
      sizeRail();
      const expanded = root.dataset.rail === 'full';
      const label = expanded ? '收起导航' : '展开导航';
      toggle.setAttribute('aria-expanded', String(expanded));
      toggle.setAttribute('aria-label', label);
      toggle.title = label;
      toggle.querySelector('span').textContent = label;
    }

    function setMobileMenu(visible, returnFocus = true) {
      root.toggleAttribute('data-menu-open', visible);
      open.setAttribute('aria-expanded', String(visible));
      scrim.hidden = !visible;
      for (const node of document.body.children) {
        if (node !== rail && node !== scrim && !['SCRIPT','STYLE'].includes(node.tagName)) {
          node.inert = visible;
        }
      }
      if (visible) { close.focus(); revealCurrent(); }
      else if (returnFocus && mobile.matches) open.focus();
    }

    toggle.addEventListener('click', () => {
      preference = root.dataset.rail === 'full' ? 'compact' : 'full';
      try { localStorage.setItem(preferenceKey, preference); } catch { /* 会话内仍生效 */ }
      setRailSize();
      window.dispatchEvent(new Event('resize'));
    });
    open.addEventListener('click', () => setMobileMenu(true));
    close.addEventListener('click', () => setMobileMenu(false));
    scrim.addEventListener('click', () => setMobileMenu(false));
    rail.addEventListener('keydown', e => {
      if (!root.hasAttribute('data-menu-open')) return;
      if (e.key === 'Escape') { e.preventDefault(); setMobileMenu(false); }
      if (e.key !== 'Tab') return;
      const links = [...rail.querySelectorAll('a[href],button')].filter(el => el.offsetWidth);
      const first = links[0], last = links[links.length-1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    });
    mobile.addEventListener('change', () => {
      if (!mobile.matches && root.hasAttribute('data-menu-open')) setMobileMenu(false, false);
    });
    compact.addEventListener('change', setRailSize);
    setRailSize();
    enhanceDateInputs();
    if (Platform._mountReturnBanner) Platform._mountReturnBanner();
  });

  /* ==================== 稳态日期控件（零光标漂移 + 悬浮月历） ==================== */
  function fmtIsoDate(d) {
    return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
  }
  function parseIsoDate(raw) {
    const s = String(raw == null ? '' : raw).trim();
    if (!s) return { ok: false, empty: true, iso: '', date: null };
    let y, m, d;
    let mm = s.match(/^(\d{4})(\d{2})(\d{2})$/);
    if (mm) { y = Number(mm[1]); m = Number(mm[2]); d = Number(mm[3]); }
    else {
      mm = s.match(/^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})$/);
      if (!mm) return { ok: false, empty: false, iso: '', date: null };
      y = Number(mm[1]); m = Number(mm[2]); d = Number(mm[3]);
    }
    if (y < 1900 || y > 2100 || m < 1 || m > 12 || d < 1 || d > 31) return { ok: false, empty: false, iso: '', date: null };
    const dt = new Date(y, m - 1, d);
    if (dt.getFullYear() !== y || dt.getMonth() !== m - 1 || dt.getDate() !== d) return { ok: false, empty: false, iso: '', date: null };
    return { ok: true, empty: false, iso: fmtIsoDate(dt), date: dt };
  }

  let mqCalPop = null;
  const mqCalState = { open: false, input: null, viewYear: new Date().getFullYear(), viewMonth: new Date().getMonth() };

  function ensureMqCalPop() {
    if (mqCalPop) return mqCalPop;
    mqCalPop = document.createElement('div');
    mqCalPop.className = 'mq-cal-pop';
    mqCalPop.hidden = true;
    document.body.appendChild(mqCalPop);
    document.addEventListener('mousedown', e => {
      if (!mqCalState.open) return;
      if (mqCalPop.contains(e.target)) return;
      const wrap = mqCalState.input && mqCalState.input.closest('.mq-date-wrap');
      if (wrap && wrap.contains(e.target)) return;
      closeMqCal();
    });
    document.addEventListener('keydown', e => { if (e.key === 'Escape' && mqCalState.open) closeMqCal(); });
    window.addEventListener('resize', () => { if (mqCalState.open) positionMqCal(); });
    window.addEventListener('scroll', () => { if (mqCalState.open) positionMqCal(); }, true);
    return mqCalPop;
  }

  function closeMqCal() {
    if (mqCalPop) mqCalPop.hidden = true;
    mqCalState.open = false;
    mqCalState.input = null;
  }

  function positionMqCal() {
    if (!mqCalState.open || !mqCalState.input || !mqCalPop || mqCalPop.hidden) return;
    const anchor = mqCalState.input.closest('.mq-date-wrap') || mqCalState.input;
    const rect = anchor.getBoundingClientRect();
    if (rect.width === 0 && rect.height === 0) { closeMqCal(); return; }
    const pw = mqCalPop.offsetWidth || 286, ph = mqCalPop.offsetHeight || 306;
    let left = rect.left;
    if (left + pw > window.innerWidth - 10) left = Math.max(10, rect.right - pw);
    if (left < 10) left = 10;
    let top = rect.bottom + 4;
    if (top + ph > window.innerHeight - 10 && rect.top - ph - 4 >= 10) top = rect.top - ph - 4;
    mqCalPop.style.left = Math.round(left) + 'px';
    mqCalPop.style.top = Math.round(top) + 'px';
  }

  function getBounds(inp) {
    const minStr = inp.min || inp.getAttribute('min') || '';
    const maxStr = inp.max || inp.getAttribute('max') || '';
    const pMin = parseIsoDate(minStr), pMax = parseIsoDate(maxStr);
    return { min: pMin.ok ? pMin.iso : '', max: pMax.ok ? pMax.iso : '' };
  }

  function commitDateValue(inp, iso) {
    const prev = inp.value;
    inp.value = iso;
    const wrap = inp.closest('.mq-date-wrap');
    if (wrap) wrap.classList.remove('is-invalid');
    if (prev !== iso) {
      inp.dispatchEvent(new Event('change', { bubbles: true }));
    }
  }

  function renderMqCal() {
    const pop = ensureMqCalPop();
    const inp = mqCalState.input;
    if (!inp) return;
    const y = mqCalState.viewYear, m = mqCalState.viewMonth;
    const now = new Date(), todayIso = fmtIsoDate(now);
    const { min, max } = getBounds(inp);
    const curP = parseIsoDate(inp.value);
    const curIso = curP.ok ? curP.iso : '';

    let rStart = '', rEnd = '';
    if (inp.id === 'start' || inp.id === 'end') {
      const sEl = document.getElementById('start'), eEl = document.getElementById('end');
      const ps = sEl ? parseIsoDate(sEl.value) : { ok: false };
      const pe = eEl ? parseIsoDate(eEl.value) : { ok: false };
      if (ps.ok) rStart = ps.iso;
      if (pe.ok) rEnd = pe.iso;
    }

    const minY = Math.min(2020, y - 2), maxY = Math.max(now.getFullYear() + 1, y + 2);
    let yOpts = '', mOpts = '';
    for (let yr = maxY; yr >= minY; yr--) yOpts += `<option value="${yr}"${yr === y ? ' selected' : ''}>${yr}年</option>`;
    for (let mo = 0; mo < 12; mo++) mOpts += `<option value="${mo}"${mo === m ? ' selected' : ''}>${mo + 1}月</option>`;

    const firstDow = (new Date(y, m, 1).getDay() + 6) % 7;
    const startCell = new Date(y, m, 1 - firstDow);
    let days = '';
    for (let i = 0; i < 42; i++) {
      const d = new Date(startCell.getFullYear(), startCell.getMonth(), startCell.getDate() + i);
      const iso = fmtIsoDate(d);
      const disabled = (min && iso < min) || (max && iso > max);
      const isSel = iso === curIso || (rStart && iso === rStart) || (rEnd && iso === rEnd);
      const inRange = !!(rStart && rEnd && rStart <= rEnd && iso > rStart && iso < rEnd);
      const cls = ['mq-cal-day', d.getMonth() !== m ? 'other' : '', iso === todayIso ? 'today' : '', inRange ? 'in-range' : '', isSel ? 'selected' : ''].filter(Boolean).join(' ');
      days += `<button type="button" class="${cls}" data-iso="${iso}"${disabled ? ' disabled' : ''}>${d.getDate()}</button>`;
    }

    pop.innerHTML = `
      <div class="mq-cal-head">
        <button type="button" class="mq-cal-nav" data-shift="-1,0" title="上一年">«</button>
        <button type="button" class="mq-cal-nav" data-shift="0,-1" title="上一月">‹</button>
        <div class="mq-cal-ym">
          <select class="mq-cal-y" aria-label="选择年份">${yOpts}</select>
          <select class="mq-cal-m" aria-label="选择月份">${mOpts}</select>
        </div>
        <button type="button" class="mq-cal-nav" data-shift="0,1" title="下一月">›</button>
        <button type="button" class="mq-cal-nav" data-shift="1,0" title="下一年">»</button>
      </div>
      <div class="mq-cal-week"><span>一</span><span>二</span><span>三</span><span>四</span><span>五</span><span>六</span><span>日</span></div>
      <div class="mq-cal-days">${days}</div>
      <div class="mq-cal-foot">
        <button type="button" class="mq-cal-quick" data-q="yesterday">昨日</button>
        <button type="button" class="mq-cal-quick" data-q="prev_me">上月末</button>
        <button type="button" class="mq-cal-quick" data-q="m_start">本月初</button>
        <button type="button" class="mq-cal-quick" data-q="y_start">今年初</button>
        <button type="button" class="mq-cal-quick" data-q="ly_start">去年初</button>
        <button type="button" class="mq-cal-quick" data-q="ly_end">去年末</button>
      </div>
    `;
    pop.querySelectorAll('.mq-cal-nav').forEach(b => b.onclick = () => {
      const [dy, dm] = b.dataset.shift.split(',').map(Number);
      const nd = new Date(mqCalState.viewYear + dy, mqCalState.viewMonth + dm, 1);
      mqCalState.viewYear = nd.getFullYear(); mqCalState.viewMonth = nd.getMonth();
      renderMqCal(); positionMqCal();
    });
    pop.querySelector('.mq-cal-y').onchange = e => { mqCalState.viewYear = Number(e.target.value); renderMqCal(); positionMqCal(); };
    pop.querySelector('.mq-cal-m').onchange = e => { mqCalState.viewMonth = Number(e.target.value); renderMqCal(); positionMqCal(); };
    pop.querySelectorAll('.mq-cal-day').forEach(b => b.onclick = () => {
      if (b.disabled) return;
      commitDateValue(inp, b.dataset.iso);
      closeMqCal();
    });
    pop.querySelectorAll('.mq-cal-quick').forEach(b => b.onclick = () => {
      const q = b.dataset.q;
      let d;
      if (q === 'yesterday') d = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1);
      else if (q === 'prev_me') d = new Date(now.getFullYear(), now.getMonth(), 0);
      else if (q === 'm_start') d = new Date(now.getFullYear(), now.getMonth(), 1);
      else if (q === 'y_start') d = new Date(now.getFullYear(), 0, 1);
      else if (q === 'ly_start') d = new Date(now.getFullYear() - 1, 0, 1);
      else d = new Date(now.getFullYear() - 1, 11, 31);
      let iso = fmtIsoDate(d);
      if (min && iso < min) iso = min;
      if (max && iso > max) iso = max;
      commitDateValue(inp, iso);
      closeMqCal();
    });
  }

  function openMqCal(inp) {
    if (inp.disabled) return;
    if (mqCalState.open && mqCalState.input === inp) { closeMqCal(); return; }
    mqCalState.open = true;
    mqCalState.input = inp;
    const p = parseIsoDate(inp.value);
    const base = p.ok ? p.date : new Date(Date.now() - 86400000);
    mqCalState.viewYear = base.getFullYear();
    mqCalState.viewMonth = base.getMonth();
    renderMqCal();
    const pop = ensureMqCalPop();
    pop.hidden = false;
    positionMqCal();
  }

  function enhanceDateInputs(rootEl) {
    const scope = rootEl || document;
    scope.querySelectorAll('input[type="date"], input[data-stable-date]').forEach(inp => {
      if (inp.dataset.mqDateEnhanced === '1') return;
      inp.dataset.mqDateEnhanced = '1';
      if (inp.type === 'date') inp.type = 'text';
      inp.setAttribute('autocomplete', 'off');
      inp.setAttribute('spellcheck', 'false');
      inp.setAttribute('inputmode', 'numeric');
      if (!inp.placeholder) inp.placeholder = 'YYYY-MM-DD';

      const wrap = document.createElement('span');
      wrap.className = 'mq-date-wrap';
      inp.parentNode.insertBefore(wrap, inp);
      wrap.appendChild(inp);

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'mq-date-cal-btn';
      btn.tabIndex = -1;
      btn.title = '打开日历选择';
      btn.setAttribute('aria-label', '打开日历选择');
      btn.innerHTML = '<svg width="13" height="13" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="3" width="12" height="11" rx="1.6"/><path d="M2 6.5h12M5.2 1.8v2.2M10.8 1.8v2.2"/></svg>';
      btn.onclick = () => openMqCal(inp);
      wrap.appendChild(btn);

      const syncDisabled = () => {
        const dis = !!inp.disabled;
        wrap.classList.toggle('is-disabled', dis);
        btn.disabled = dis;
      };
      syncDisabled();
      const mo = new MutationObserver(syncDisabled);
      mo.observe(inp, { attributes: true, attributeFilter: ['disabled'] });

      let lastCommitted = inp.value;
      // 输入过程严格不修改 inp.value 或光标位置！
      inp.addEventListener('input', () => {
        const raw = inp.value.trim();
        const p = parseIsoDate(raw);
        const { min, max } = getBounds(inp);
        const outOfRange = p.ok && ((min && p.iso < min) || (max && p.iso > max));
        wrap.classList.toggle('is-invalid', (!!raw && !p.ok) || outOfRange);
        if (mqCalState.open && mqCalState.input === inp && p.ok) {
          mqCalState.viewYear = p.date.getFullYear();
          mqCalState.viewMonth = p.date.getMonth();
          renderMqCal();
        }
      });

      const commitIfValid = () => {
        const raw = inp.value.trim();
        if (!raw) {
          wrap.classList.remove('is-invalid');
          if (lastCommitted !== '') {
            lastCommitted = '';
            inp.dispatchEvent(new Event('change', { bubbles: true }));
          }
          return;
        }
        const p = parseIsoDate(raw);
        const { min, max } = getBounds(inp);
        if (!p.ok || (min && p.iso < min) || (max && p.iso > max)) {
          wrap.classList.add('is-invalid');
          return;
        }
        wrap.classList.remove('is-invalid');
        if (inp.value !== p.iso) inp.value = p.iso;
        if (lastCommitted !== p.iso) {
          lastCommitted = p.iso;
          inp.dispatchEvent(new Event('change', { bubbles: true }));
        }
      };

      inp.addEventListener('change', () => { lastCommitted = inp.value; });
      inp.addEventListener('blur', commitIfValid);
      inp.addEventListener('keydown', e => {
        if (e.key === 'Enter') {
          commitIfValid();
          if (mqCalState.open && mqCalState.input === inp) closeMqCal();
        }
      });
    });
  }
  if (window.Platform) window.Platform.enhanceDateInputs = enhanceDateInputs;
})();

/* ═══════════ v3.5 全域 ⌘K 检索 · 随行智能体副驾驶 · 共享富媒体推理渲染器 ═══════════ */
(function () {
  if (!window.Platform) return;
  const { esc, apiGet, apiPost, toast } = window.Platform;
  const pageFile = (location.pathname.split('/').pop() || 'index.html').toLowerCase();
  const pageId = pageFile.replace(/\.html$/i, '') || 'index';

  const PAGE_META = {
    portal: { prompts: ['查询人民币存贷余额', '对比存款余额和贷款余额近 30 天趋势', '核对业财差额'] },
    reports: { prompts: ['解读当前报告的经营亮点和风险', '检查当前业财对账差异', '查看同业授信审核进度'] },
    mindmap: { prompts: ['排查指标体系树中处于异常/关注状态的节点根因', '对比存款余额和贷款余额近 30 天趋势', '在知识库中检索指标口径规范'] },
    cockpit: { prompts: ['总结当前经营规模和存贷变化', '对比存款余额和贷款余额近 30 天趋势', '检查当前业财对账差异'] },
    index: { prompts: ['解读当前所选指标的走势与核心变化', '查询存款余额按币种结构分布', '查看存款余额近 30 天变化'] },
    metrics: { prompts: ['检查当前业财对账差异并给出根因', '查询近期存款余额和贷款余额对比', '在知识库中检索指标口径规范'] },
    dimensions: { prompts: ['检索资产目录中含币种与机构维度的表', '查询存款余额按机构分布', '查看 dwd.dwd_sts_dep 表结构与字段'] },
    explore: { prompts: ['查询存款余额按币种结构分布', '对比存贷趋势', '查看同业授信审核进度'] },
    catalog: { prompts: ['检索存款相关物理数据表与上下游血缘', '查看 dwd.dwd_sts_dep 表结构与本体关系', '总结平台数据资产总体情况'] },
    mdm: { prompts: ['检索资产目录中的主数据实体表', '检查当前质量检核规则与对账状态', '检索主数据规范'] },
    standards: { prompts: ['检查当前质量检核规则违规原因', '检索知识库中的数仓建模与规范手册', '查看 dwd.dwd_sts_dep 表字段标准注释'] },
    ontology: { prompts: ['检索存款与贷款相关本体与数据资产', '查看 dwd.dwd_sts_dep 表结构与 7 层血缘', '对比存款余额和贷款余额近 30 天趋势'] },
    lineage: { prompts: ['穿透解析当前焦点表的上下游血缘与字段', '检查受影响指标的业财对账一致性', '帮我体检并规范化一段数仓加工 SQL'] },
    alerts: { prompts: ['全面诊断当前质量预警与业财对账差异', '帮我做一次全栈自动运维体检', '总结本月数据质量态势并刷新月报'] },
    rules: { prompts: ['诊断当前未通过检核规则的根因与整改方案', '检查业财对账与质量预警整体状态', '在知识库中检索质量检核规范'] },
    'quality-report': { prompts: ['帮我解读本月质量月报的关键风险与处置成效', '检查当前业财对账差异并给出根因', '帮我做一次全栈自动运维体检'] },
    reconcile: { prompts: ['诊断当前业财对账差异（存放央行准备金余额）的根因与处置建议', '核对指标口径和总账科目', '在知识库中检索业财对账白皮书'] },
    bulu: { prompts: ['核查当前同业客户授信补录任务进度与待审核明细', '查看信贷与风控驾驶舱核心指标', '检查当前业财对账与数据质量态势'] },
    devstudio: { prompts: ['帮我体检并格式化当前编辑器中的数仓 SQL', '查看 dwd.dwd_sts_dep 表结构与字段注释', '在知识库中检索数仓分层与 SQL 红线手册'] },
    kb: { prompts: ['检索存款余额口径', '查找业财对账白皮书', '查看同业授信填报说明'] },
    ops: { prompts: ['帮我做一次全栈自动运维体检并评估工时 ROI', '检查当前业财对账差异与质量预警', '查看知识库中的自动运维 SOP 手册'] },
    agent: { prompts: ['对比存贷款趋势', '核对业财差额', '查看同业授信审核进度'] },
  };

  let _echartsPromise = null;
  function ensureECharts() {
    if (window.echarts) return Promise.resolve(window.echarts);
    if (_echartsPromise) return _echartsPromise;
    _echartsPromise = new Promise((resolve, reject) => {
      const s = document.createElement('script');
      s.src = 'echarts.min.js';
      s.onload = () => resolve(window.echarts);
      s.onerror = reject;
      document.head.appendChild(s);
    });
    return _echartsPromise;
  }

  function detectPageContext() {
    const ctx = { page: pageId, page_label: document.querySelector('.work-title h1')?.textContent || document.title, focus_label: '' };
    try {
      if (pageId === 'index') {
        const pills = Array.from(document.querySelectorAll('#zone-metrics .pill')).map(el => el.textContent.replace('×', '').trim()).filter(Boolean);
        if (pills.length) ctx.focus_label = pills.join(' + ');
      } else if (pageId === 'reconcile') {
        const t = document.querySelector('#d-title, .rc-detail h3, .detail-card h3');
        const sub = document.querySelector('#d-sub, .rc-detail .mono');
        if (t && t.textContent.trim()) ctx.focus_label = t.textContent.trim();
        if (sub && /FC-[A-Z0-9-]+/.test(sub.textContent)) ctx.metric_code = sub.textContent.match(/FC-[A-Z0-9-]+/)[0];
      } else if (pageId === 'rules') {
        const h = document.querySelector('#detailcard .qr-detail h3');
        if (h && h.textContent.trim()) ctx.focus_label = h.textContent.trim().slice(0, 48);
      } else if (pageId === 'alerts') {
        const h = document.querySelector('#detail h3, .al-detail h3');
        if (h && h.textContent.trim()) ctx.focus_label = h.textContent.trim().slice(0, 48);
      } else if (pageId === 'lineage') {
        const el = document.querySelector('.d-sub, .detail-pane .mono');
        if (el && el.textContent.trim()) {
          ctx.focus_label = el.textContent.trim().split(/\s+/)[0];
          if (/^(ods|dwd|dws|dim|ads|rec)\.[a-z0-9_]+$/i.test(ctx.focus_label)) ctx.table = ctx.focus_label;
        }
      } else if (pageId === 'devstudio') {
        const ta = document.getElementById('sql-in');
        if (ta && ta.value.trim()) {
          ctx.sql = ta.value.trim().slice(0, 4000);
          ctx.focus_label = '当前编辑器 SQL（' + ta.value.trim().split('\n').length + ' 行）';
        }
      } else if (pageId === 'bulu') {
        const tr = document.querySelector('#view-entry:not([hidden]) #entry-info strong, #view-tasks:not([hidden]) tbody tr td strong');
        if (tr && tr.textContent.trim()) ctx.focus_label = tr.textContent.trim().slice(0, 36);
      } else if (pageId === 'kb') {
        const pv = document.getElementById('prev-title');
        if (pv && pv.textContent.trim() && pv.textContent.trim() !== '文档预览') ctx.focus_label = pv.textContent.trim();
      }
    } catch { /* ignore context probe errors */ }
    return ctx;
  }

  function renderRichMarkdown(text) {
    const raw = String(text || '');
    const blocks = [];
    const safe = raw.replace(/```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g, (_, lang, code) => {
      const idx = blocks.length;
      blocks.push(`<pre><code>${esc(code.trimEnd())}</code></pre>`);
      return `\u0000BLOCK_${idx}\u0000`;
    });
    const lines = safe.split('\n');
    let out = '', inUl = false;
    const fmtInline = s => esc(s)
      .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
      .replace(/`([^`]+)`/g, '<code>$1</code>');
    const cells = row => row.trim().replace(/^\||\|$/g, '').split('|').map(v=>v.trim());
    for (let index = 0; index < lines.length; index++) {
      const line = lines[index];
      if (line.includes('|') && lines[index+1]?.includes('|')) {
        const headers = cells(line), sep = cells(lines[index+1]);
        if (headers.length > 1 && headers.length === sep.length && sep.every(s=>/^:?-{3,}:?$/.test(s))) {
          if (inUl) { out += '</ul>'; inUl = false; }
          out += '<div class="ag-table"><table><thead><tr>'+headers.map(v=>'<th scope="col">'+fmtInline(v)+'</th>').join('')+'</tr></thead><tbody>';
          index++;
          while (lines[index+1]?.includes('|') && cells(lines[index+1]).length === headers.length) {
            out += '<tr>'+cells(lines[++index]).map(v=>'<td>'+fmtInline(v)+'</td>').join('')+'</tr>';
          }
          out += '</tbody></table></div>';
          continue;
        }
      }
      const bm = line.match(/^\u0000BLOCK_(\d+)\u0000$/);
      if (bm) {
        if (inUl) { out += '</ul>'; inUl = false; }
        out += blocks[Number(bm[1])];
        continue;
      }
      if (/^#{2,4}\s+/.test(line)) {
        if (inUl) { out += '</ul>'; inUl = false; }
        out += `<h3>${fmtInline(line.replace(/^#{2,4}\s+/, ''))}</h3>`;
      } else if (/^\s*-\s+/.test(line)) {
        if (!inUl) { out += '<ul>'; inUl = true; }
        out += `<li>${fmtInline(line.replace(/^\s*-\s+/, ''))}</li>`;
      } else if (!line.trim()) {
        if (inUl) { out += '</ul>'; inUl = false; }
      } else {
        if (inUl) { out += '</ul>'; inUl = false; }
        out += `<p style="margin:4px 0">${fmtInline(line)}</p>`;
      }
    }
    if (inUl) out += '</ul>';
    return out;
  }

  function renderAgentThinking(personaLabel) {
    const el = document.createElement('div');
    el.className = 'ag-think-card';
    el.innerHTML = `
      <div class="ag-think-row active"><span class="ag-think-dot"></span><span>${esc(personaLabel || '企业数据智能体')} 正在拆解意图并规划执行路径…</span></div>
      <div class="ag-think-row" data-st="2"><span>○</span><span>并行调用只读 MCP 工具并校验词法安全护栏…</span></div>
      <div class="ag-think-row" data-st="3"><span>○</span><span>合成可视化图表与可执行闭环动作…</span></div>`;
    setTimeout(() => {
      const r2 = el.querySelector('[data-st="2"]');
      if (r2) { r2.classList.add('active'); r2.firstElementChild.outerHTML = '<span class="ag-think-dot"></span>'; }
    }, 260);
    return el;
  }

  function renderAgentMessage(msg, opts) {
    const o = opts || {};
    const onSuggest = o.onSuggest || (() => {});
    const wrap = document.createElement('div');
    wrap.className = 'ag-msg-bot';
    const persona = msg.persona || { name: '企业数据智能体', title: '多工具协同引擎', color: 'var(--accent)' };
    const tools = msg.tools || [];
    const totalMs = tools.reduce((acc, t) => acc + Number(t.elapsed_ms || 0), 0);
    const plan = msg.plan || [];
    const visuals = msg.visuals || [];
    const actions = msg.actions || [];
    const suggestions = msg.suggestions || [];

    const planHtml = plan.length ? `
      <details class="ag-plan-box">
        <summary>
          <span>任务执行记录 · ${plan.length} 步</span>
          <span style="font-weight:500">${tools.length} 个 MCP 工具 · ${totalMs} ms ▾</span>
        </summary>
        <div class="ag-plan-steps">
          ${plan.map(s => `
            <div class="ag-plan-step">
              <span class="ag-step-num">${esc(s.step || '✓')}</span>
              <div><div><b>${esc(s.title)}</b></div>${s.detail ? `<div class="ag-step-detail">${esc(s.detail)}</div>` : ''}</div>
            </div>`).join('')}
        </div>
      </details>` : '';

    const visCharts = [];
    const visHtml = visuals.map((v, idx) => {
      if (v.type === 'kpi_strip' && (v.items || []).length) {
        return `<div class="ag-vis-kpi">${v.items.map(k => `
          <div class="ag-kpi-card tone-${esc(k.tone || 'info')}">
            <div class="ag-kpi-lbl">${esc(k.label)}</div>
            <div class="ag-kpi-val">${esc(k.value)}</div>
            ${k.sub ? `<div class="ag-kpi-sub">${esc(k.sub)}</div>` : ''}
          </div>`).join('')}</div>`;
      }
      if (v.type === 'chart' && v.option) {
        const cid = 'ag-ch-' + Math.random().toString(36).slice(2, 9) + '-' + idx;
        visCharts.push({ id: cid, option: v.option });
        return `<div class="ag-vis-chart-wrap">${v.title ? `<div class="ag-vis-title">${esc(v.title)}</div>` : ''}<div class="ag-vis-chart" id="${cid}"></div></div>`;
      }
      if (v.type === 'lineage_chain' && (v.nodes || []).length) {
        return `<div class="ag-vis-chain-wrap">${v.title ? `<div class="ag-vis-title">${esc(v.title)}</div>` : ''}<div class="ag-chain-row">${v.nodes.map((n, ni) => `
          ${ni > 0 ? '<span class="ag-chain-arr">→</span>' : ''}
          <span class="ag-chain-node tone-${esc(n.tone || 'default')}"><span class="lyr">${esc(n.layer)}</span><span>${esc(n.label)}</span></span>`).join('')}</div></div>`;
      }
      if (v.type === 'table' && (v.columns || []).length) {
        return `<div class="ag-vis-tbl-wrap">${v.title ? `<div class="ag-vis-title" style="padding:7px 9px 2px">${esc(v.title)}</div>` : ''}<table class="ag-vis-tbl">
          <thead><tr>${v.columns.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead>
          <tbody>${(v.rows || []).map(r => `<tr>${v.columns.map(c => `<td>${esc(r[c] ?? '')}</td>`).join('')}</tr>`).join('')}</tbody>
        </table></div>`;
      }
      return '';
    }).join('');

    const toolsHtml = tools.length ? `<div class="ag-tools-box">${tools.map(t => `
      <details class="ag-tool-det">
        <summary>
          <span class="ag-t-tag ${t.ok ? 'ag-t-ok' : 'ag-t-err'}">${t.ok ? '执行成功' : '执行失败'}</span>
          <span class="mono">${esc(t.tool)}</span>
          <span style="margin-left:auto;font-weight:400;color:var(--muted)">${esc(t.elapsed_ms)} ms</span>
        </summary>
        <pre>${esc(JSON.stringify(t.ok ? t.result : { error: t.error }, null, 2).slice(0, 3200))}</pre>
      </details>`).join('')}</div>` : '';

    const actsHtml = actions.length ? `<div class="ag-act-bar">${actions.map((a, idx) => {
      const cls = 'ag-act-btn' + (a.style === 'primary' ? ' primary' : '');
      if (a.kind === 'navigate' && a.href) {
        return `<a class="${cls}" href="${esc(a.href)}">${esc(a.label)}</a>`;
      }
      return `<button type="button" class="${cls}" data-exec-idx="${idx}">${esc(a.label)}</button>`;
    }).join('')}</div><div class="ag-receipts"></div>` : '';

    const sugsHtml = suggestions.length ? `<div class="ag-sugs">${suggestions.map(s => `<button type="button" class="ag-sug-chip">${esc(s)}</button>`).join('')}</div>` : '';

    wrap.innerHTML = `
      <div class="ag-persona-bar">
        <span class="ag-persona-id"><span class="ag-persona-dot" style="background:${esc(persona.color || 'var(--accent)')}"></span>${esc(persona.name)}</span>
        <span class="ag-persona-meta">${esc(persona.title || '只读 MCP 协同')}</span>
      </div>
      ${planHtml}
      ${visHtml}
      <div class="ag-md-body">${renderRichMarkdown(msg.answer || msg.content || '')}</div>
      ${toolsHtml}
      ${actsHtml}
      ${sugsHtml}`;

    // Mount inline ECharts lazily
    if (visCharts.length) {
      ensureECharts().then(ec => {
        if (!ec) return;
        requestAnimationFrame(() => {
          visCharts.forEach(item => {
            const dom = wrap.querySelector('#' + item.id);
            if (!dom) return;
            const ch = ec.init(dom);
            window.Platform.setChartOption(ch, item.option, true);
            window.addEventListener('resize', () => { try { ch.resize(); } catch {} });
          });
        });
      }).catch(() => {});
    }

    // Bind executable closed-loop actions
    const receipts = wrap.querySelector('.ag-receipts');
    wrap.querySelectorAll('[data-exec-idx]').forEach(btn => {
      btn.addEventListener('click', async () => {
        const act = actions[Number(btn.dataset.execIdx)];
        if (!act) return;
        const oldLabel = btn.textContent;
        btn.disabled = true;
        btn.textContent = '执行中…';
        try {
          const res = await apiPost('agent/execute-action', {
            action: act.action,
            payload: act.payload || {},
            actor: '智能体副驾驶',
          });
          btn.textContent = '已完成 ✓';
          toast(res.summary || '动作执行成功', true);
          if (receipts) {
            const rc = document.createElement('div');
            rc.className = 'ag-receipt';
            rc.innerHTML = `<span>✓ ${esc(res.summary || '执行完成')}</span>${res.link ? `<a href="${esc(res.link.href)}">${esc(res.link.label)}</a>` : ''}`;
            receipts.appendChild(rc);
          }
        } catch (err) {
          btn.disabled = false;
          btn.textContent = oldLabel;
          toast('执行失败：' + err.message);
        }
      });
    });

    wrap.querySelectorAll('.ag-sug-chip').forEach(btn => {
      btn.addEventListener('click', () => onSuggest(btn.textContent));
    });

    return wrap;
  }

  /* ═══════════ Global ⌘K Command Palette ═══════════ */
  let searchVersion = 0, searchOpener;
  let cmdkBackdrop = null, cmdkInput = null, cmdkBody = null, cmdkTimer = null, cmdkActiveIdx = 0;

  function ensureCmdK() {
    if (cmdkBackdrop) return cmdkBackdrop;
    cmdkBackdrop = document.createElement('div');
    cmdkBackdrop.id = 'plat-cmdk';
    cmdkBackdrop.className = 'cmdk-backdrop';
    cmdkBackdrop.innerHTML = `
      <div class="cmdk-dialog" role="dialog" aria-modal="true" aria-label="空间搜索">
        <div class="cmdk-head">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="color:var(--muted);flex-shrink:0"><circle cx="11" cy="11" r="7"/><path d="M21 21l-4.35-4.35"/></svg>
          <input id="cmdk-q" aria-label="空间搜索" placeholder="${Platform.warehouse?'查找运维功能、数据表、指标或文档':'查找经营功能、指标或文档'}" autocomplete="off">
          <button type="button" class="cmdk-close" aria-label="关闭搜索">关闭</button>
        </div>
        <div class="cmdk-body" id="cmdk-body"></div>
        <div class="cmdk-foot">
          <span>↑↓ 选择 · Enter 打开 · Esc 关闭</span>
          <button type="button" class="cmdk-ask-btn" id="cmdk-ask-btn">问源启助手</button>
        </div>
      </div>`;
    document.body.appendChild(cmdkBackdrop);
    cmdkInput = cmdkBackdrop.querySelector('#cmdk-q');
    cmdkBody = cmdkBackdrop.querySelector('#cmdk-body');

    cmdkBackdrop.addEventListener('click', e => { if (e.target === cmdkBackdrop) closeCmdK(); });
    cmdkBackdrop.querySelector('.cmdk-close').onclick = closeCmdK;
    cmdkBackdrop.addEventListener('keydown', e => {
      if (e.key !== 'Tab') return;
      const last = cmdkBackdrop.querySelector('#cmdk-ask-btn');
      if (e.shiftKey && e.target === cmdkInput) { e.preventDefault(); last.focus(); }
      if (!e.shiftKey && e.target === last) { e.preventDefault(); cmdkInput.focus(); }
    });
    cmdkInput.addEventListener('input', () => {
      clearTimeout(cmdkTimer);
      ++searchVersion;
      cmdkBody.innerHTML = '<p class="cmdk-note">正在搜索…</p>';
      cmdkTimer = setTimeout(() => fetchCmdK(cmdkInput.value.trim()), 140);
    });
    cmdkInput.addEventListener('keydown', e => {
      if (e.isComposing) return;
      const items = Array.from(cmdkBody.querySelectorAll('.cmdk-item'));
      if (e.key === 'ArrowDown' && items.length) {
        e.preventDefault();
        cmdkActiveIdx = (cmdkActiveIdx + 1) % items.length;
        syncCmdKActive(items);
      } else if (e.key === 'ArrowUp' && items.length) {
        e.preventDefault();
        cmdkActiveIdx = (cmdkActiveIdx - 1 + items.length) % items.length;
        syncCmdKActive(items);
      } else if (e.key === 'Enter') {
        e.preventDefault();
        if (items[cmdkActiveIdx]) {
          location.href = items[cmdkActiveIdx].getAttribute('href');
          closeCmdK();
        }
      }
    });
    cmdkBackdrop.querySelector('#cmdk-ask-btn').addEventListener('click', () => {
      const q = cmdkInput.value.trim();
      closeCmdK();
      openCopilot({ prompt: q || undefined, autoSend: !!q });
    });
    return cmdkBackdrop;
  }

  function syncCmdKActive(items) {
    items.forEach((el, i) => el.classList.toggle('active', i === cmdkActiveIdx));
    if (items[cmdkActiveIdx]) items[cmdkActiveIdx].scrollIntoView({ block: 'nearest' });
  }

  async function fetchCmdK(q) {
    const version = ++searchVersion;
    cmdkBody.innerHTML = '<p class="cmdk-note">正在搜索…</p>';
    try {
      const data = await apiGet('agent/search?space=' + Platform.space + '&q=' + encodeURIComponent(q || ''));
      if (version !== searchVersion) return;
      const groups = data.groups || [];
      const warnings = (data.warnings || []).map(w => `<p class="cmdk-note">${esc(w)}</p>`).join('');
      cmdkActiveIdx = 0;
      if (!groups.length) {
        cmdkBody.innerHTML = warnings + '<p class="cmdk-note">未找到匹配项，请更换关键词或询问源启助手。</p>';
        return;
      }
      cmdkBody.innerHTML = warnings + groups.map(g => `
        <div class="cmdk-group-title">${esc(g.category)}</div>
        <div class="${q ? '' : 'cmdk-directory'}">
          ${g.items.map(it => `
            <a class="cmdk-item" href="${esc(it.href)}" title="${esc(it.sub)}">
              <div class="cmdk-item-main">
                <div class="cmdk-item-title">${esc(it.title)}</div>
                <div class="cmdk-item-sub">${esc(q ? it.sub : it.badge)}</div>
              </div>
              ${q ? `<span class="cmdk-badge">${esc(it.badge)}</span>` : ''}
            </a>`).join('')}
        </div>`).join('');
      const items = Array.from(cmdkBody.querySelectorAll('.cmdk-item'));
      syncCmdKActive(items);
    } catch (err) {
      if (version !== searchVersion) return;
      cmdkBody.innerHTML = `<p class="cmdk-note">搜索失败，${esc(err.message)} <button class="btn ghost sm">重试</button></p>`;
      cmdkBody.querySelector('button').onclick = () => fetchCmdK(q);
    }
  }

  function openCommandPalette() {
    ensureCmdK();
    searchOpener = document.activeElement;
    cmdkBackdrop.classList.add('open');
    cmdkInput.value = '';
    cmdkInput.focus();
    fetchCmdK('');
  }
  function closeCmdK() {
    if (!cmdkBackdrop?.classList.contains('open')) return;
    ++searchVersion;
    clearTimeout(cmdkTimer);
    cmdkBackdrop.classList.remove('open');
    searchOpener?.focus({preventScroll: true});
  }

  /* ═══════════ Global Context-Aware AI Copilot Drawer ═══════════ */
  let cpBackdrop = null, cpDrawer = null, cpMsgs = null, cpInput = null, cpCtxText = null, cpQuick = null;
  let cpSessionId = '';

  function ensureCopilot() {
    if (cpDrawer) return cpDrawer;
    cpBackdrop = document.createElement('div');
    cpBackdrop.className = 'cp-backdrop';
    cpBackdrop.addEventListener('click', closeCopilot);
    document.body.appendChild(cpBackdrop);

    cpDrawer = document.createElement('aside');
    cpDrawer.id = 'plat-copilot';
    cpDrawer.className = 'cp-drawer';
    cpDrawer.setAttribute('aria-label', '随行智能体副驾驶');
    cpDrawer.innerHTML = `
      <div class="cp-hd">
        <div>
          <div class="cp-hd-title"><span class="plat-copilot-dot"></span><span>源启 · 随行智能体副驾驶</span></div>
          <div class="cp-hd-sub">自动感知当前页面焦点 · 4 角色协同 · 13 只读 MCP 工具 · 可执行闭环动作</div>
        </div>
        <div class="cp-hd-acts">
          <a class="btn ghost sm" href="agent.html?tab=chat&space=${Platform.space}" style="text-decoration:none">完整工作台 ↗</a>
          <button type="button" class="btn ghost sm" id="cp-close">×</button>
        </div>
      </div>
      <div class="cp-ctx-bar">
        <span class="cp-ctx-pill" id="cp-ctx-text">当前感知：加载中…</span>
        <button type="button" class="btn ghost sm" id="cp-reset" style="padding:2px 7px;font-size:11px">新会话</button>
      </div>
      <div class="cp-quick-strip" id="cp-quick"></div>
      <div class="cp-msgs" id="cp-msgs"></div>
      <div class="cp-comp">
        <textarea id="cp-input" rows="1" placeholder="结合当前页面提问、诊断异常、查数出图或执行闭环动作… (Enter 发送)"></textarea>
        <button type="button" class="btn" id="cp-send">发送</button>
      </div>`;
    document.body.appendChild(cpDrawer);

    cpMsgs = cpDrawer.querySelector('#cp-msgs');
    cpInput = cpDrawer.querySelector('#cp-input');
    cpCtxText = cpDrawer.querySelector('#cp-ctx-text');
    cpQuick = cpDrawer.querySelector('#cp-quick');

    cpDrawer.querySelector('#cp-close').addEventListener('click', closeCopilot);
    cpDrawer.querySelector('#cp-reset').addEventListener('click', () => {
      cpSessionId = '';
      renderCopilotWelcome();
    });
    cpDrawer.querySelector('#cp-send').addEventListener('click', () => sendCopilot(cpInput.value));
    cpInput.addEventListener('keydown', e => {
      if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); sendCopilot(cpInput.value); }
    });
    renderCopilotWelcome();
    return cpDrawer;
  }

  function refreshCopilotContext(overrideCtx) {
    const ctx = Object.assign(detectPageContext(), overrideCtx || {});
    const meta = Platform.warehouse && ['portal','reports','kb','metrics','agent'].includes(pageId)
      ? (pageId==='metrics'?PAGE_META.lineage:PAGE_META.ops) : PAGE_META[pageId] || PAGE_META.cockpit;
    cpCtxText.textContent = '已感知：' + ctx.page_label + (ctx.focus_label ? ' · ' + ctx.focus_label : '');
    cpQuick.innerHTML = (meta.prompts || []).map(p => `<button type="button" class="cp-quick-chip">${esc(p)}</button>`).join('');
    cpQuick.querySelectorAll('.cp-quick-chip').forEach(btn => {
      btn.addEventListener('click', () => sendCopilot(btn.textContent));
    });
    return ctx;
  }

  function renderCopilotWelcome() {
    const ctx = refreshCopilotContext();
    cpMsgs.innerHTML = `
      <div class="ag-msg-bot">
        <div class="ag-persona-bar">
          <span class="ag-persona-id"><span class="ag-persona-dot" style="background:var(--accent)"></span>全站随行副驾驶已就绪</span>
          <span class="ag-persona-meta">${esc(ctx.page_label)}</span>
        </div>
        <div class="ag-md-body">
          <p style="margin:0 0 6px">我已自动感知你正在浏览 <strong>${esc(ctx.page_label)}</strong>${ctx.focus_label ? `（当前焦点：<code>${esc(ctx.focus_label)}</code>）` : ''}。</p>
          <p style="margin:0;color:var(--muted);font-size:12px">点击上方场景快捷指令，或直接输入问题。我会自动路由专员角色、调用实库只读 MCP 工具生成内嵌图表，并支持一键执行自愈巡检与知识库沉淀。</p>
        </div>
      </div>`;
  }

  async function sendCopilot(text, overrideCtx, persona) {
    const q = String(text || '').trim();
    if (!q) return;
    ensureCopilot();
    cpInput.value = '';
    const ctx = Object.assign(detectPageContext(), overrideCtx || {});
    const u = document.createElement('div');
    u.className = 'ag-msg-user';
    u.textContent = q;
    cpMsgs.appendChild(u);
    const think = renderAgentThinking('智能体副驾驶');
    cpMsgs.appendChild(think);
    cpMsgs.scrollTop = cpMsgs.scrollHeight;
    try {
      const res = await apiPost('agent/chat', {
        message: q,
        session_id: cpSessionId,
        persona: persona || 'auto',
        page_context: {...ctx,space:Platform.space},
      });
      cpSessionId = res.session_id || cpSessionId;
      think.remove();
      cpMsgs.appendChild(renderAgentMessage(res, { onSuggest: s => sendCopilot(s) }));
      cpMsgs.scrollTop = cpMsgs.scrollHeight;
    } catch (err) {
      think.remove();
      const er = document.createElement('div');
      er.className = 'ag-msg-bot';
      er.textContent = '请求失败：' + err.message;
      cpMsgs.appendChild(er);
    }
  }

  function openCopilot(opts) {
    const o = opts || {};
    ensureCopilot();
    refreshCopilotContext(o.context);
    cpBackdrop.classList.add('open');
    cpDrawer.classList.add('open');
    if (o.prompt && o.autoSend) {
      sendCopilot(o.prompt, o.context, o.persona);
    } else if (o.prompt) {
      cpInput.value = o.prompt;
      cpInput.focus();
    } else {
      cpInput.focus();
    }
  }
  function closeCopilot() {
    if (cpBackdrop) cpBackdrop.classList.remove('open');
    if (cpDrawer) cpDrawer.classList.remove('open');
  }

  // Keyboard shortcuts: ⌘K / Ctrl+K for Command Palette, ⌘J / Ctrl+J for Copilot
  document.addEventListener('keydown', e => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      if (cmdkBackdrop && cmdkBackdrop.classList.contains('open')) closeCmdK();
      else openCommandPalette();
    } else if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'j') {
      e.preventDefault();
      if (pageId === 'agent') return;
      if (cpDrawer && cpDrawer.classList.contains('open')) closeCopilot();
      else openCopilot();
    } else if (e.key === 'Escape') {
      if (cmdkBackdrop?.classList.contains('open')) closeCmdK();
      else closeCopilot();
    }
  });

  // Inject compact ⌘K & ✨ 智能副驾驶 controls into every page header automatically
  document.addEventListener('DOMContentLoaded', () => {
    const actions = document.querySelector('.heading-actions');
    if (!actions) return;
    const themeEl = actions.querySelector('.theme-control');
    const tools = document.createElement('div');
    tools.className = 'global-tools';
    actions.after(tools);
    const mod = /Mac|iPhone|iPad/.test(navigator.platform) ? '⌘' : 'Ctrl+';

    const cmdBtn = document.createElement('button');
    cmdBtn.type = 'button';
    cmdBtn.className = 'plat-cmd-btn';
    cmdBtn.title = '当前空间搜索（快捷键 ⌘K / Ctrl+K）';
    cmdBtn.innerHTML = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="7"/><path d="M21 21l-4.35-4.35"/></svg><span>空间搜索</span><kbd>⌘K</kbd>';
    cmdBtn.addEventListener('click', openCommandPalette);

    cmdBtn.setAttribute('aria-label', '空间搜索');
    cmdBtn.querySelector('kbd').textContent = mod + 'K';
    tools.append(cmdBtn);

    if (pageId !== 'agent') {
      const cpBtn = document.createElement('button');
      cpBtn.type = 'button';
      cpBtn.className = 'plat-copilot-btn';
      cpBtn.title = '唤出随行智能体副驾驶（快捷键 ⌘J / Ctrl+J）';
      cpBtn.innerHTML = '<span class="plat-copilot-dot"></span><span>源启助手</span><kbd>⌘J</kbd>';
      cpBtn.addEventListener('click', () => openCopilot());
      cpBtn.querySelector('kbd').textContent = mod + 'J';
      tools.append(cpBtn);
    }
    if (themeEl) tools.append(themeEl);
  });

  function buildOfflineQrSvg(url) {
    const qr = window.qrcode(0, 'M');
    qr.addData(url, 'Byte');
    qr.make();
    return qr.createSvgTag({cellSize:4, alt:'分享链接二维码'});
  }

  function openShareModal(opts) {
    const o = opts || {};
    const url = new URL(o.url || location.href, location.href).href;
    let svg;
    try { svg = buildOfflineQrSvg(url); }
    catch { svg = ''; }
    const local = ['localhost','127.0.0.1','[::1]'].includes(location.hostname);
    const note = local ? '当前地址仅在本机可用。' : '';
    window.Platform.openModal({
      title: `分享场景与二维码 · ${o.title || document.title}`,
      bodyHtml: `
        <div style="font-size:12.5px;color:var(--muted);margin-bottom:12px">${esc(o.subtitle || '复制链接或下载二维码。')}${note}</div>
        <div style="display:flex;gap:16px;align-items:center;flex-wrap:wrap">
          <div id="qr-svg-wrap" style="border:1px solid var(--line);border-radius:10px;padding:6px;background:#fff;max-width:100%;flex-shrink:0">${svg || '<span style="color:#4a5568">二维码生成失败，请复制链接</span>'}</div>
          <div style="flex:1;min-width:220px;display:flex;flex-direction:column;gap:9px">
            <div style="font-size:11.5px;font-weight:650;color:var(--muted)">场景直达分享链接</div>
            <input id="share-url-inp" readonly value="${esc(url)}" style="width:100%;height:34px;border:1px solid var(--line);border-radius:7px;padding:0 10px;font-size:12px;font-family:var(--mono);background:var(--subtle);color:var(--txt)">
            <div style="display:flex;gap:8px;flex-wrap:wrap">
              <button type="button" class="btn sm" id="btn-copy-share-url">复制链接</button>
              <button type="button" class="btn ghost sm" id="btn-dl-qr-svg">下载二维码 SVG</button>
              <a class="btn ghost sm" href="${esc(url)}" target="_blank" rel="noopener" style="text-decoration:none">新标签打开 ↗</a>
            </div>
          </div>
        </div>`,
    });
    const cp = document.getElementById('btn-copy-share-url');
    if (cp) cp.onclick = async () => {
      try { await navigator.clipboard.writeText(url); toast('分享链接已复制', true); }
      catch {
        const inp = document.getElementById('share-url-inp');
        if (inp) { inp.select(); if (document.execCommand('copy')) toast('分享链接已复制', true); else toast('请手动复制已选链接'); }
      }
    };
    const dl = document.getElementById('btn-dl-qr-svg');
    if (dl && !svg) dl.hidden = true;
    if (dl) dl.onclick = () => {
      const blob = new Blob([svg], { type: 'image/svg+xml;charset=utf-8' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = (o.title || 'share_qr').replace(/[^\w\u4e00-\u9fa5-]+/g, '_') + '.svg';
      a.click();
      setTimeout(() => URL.revokeObjectURL(a.href), 1500);
    };
  }

  Object.assign(window.Platform, {
    openCommandPalette,
    openCopilot,
    closeCopilot,
    openShareModal,
    detectPageContext,
    renderRichMarkdown,
    renderAgentThinking,
    renderAgentMessage,
    ensureECharts,
  });
})();
