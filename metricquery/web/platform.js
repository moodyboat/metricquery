/* 数据资产管理与应用平台 共享前端工具(全离线、相对路径) */
window.Platform = (function () {
  const root = document.documentElement;
  const themes = new Map([
    ['indigo', '靛蓝'], ['jade', '墨青'], ['copper', '暖铜'], ['midnight', '深夜']
  ]);
  const themeKey = 'metricquery.theme';
  const palette = Object.freeze(Array.from({ length: 8 }, (_, i) => `var(--series-${i + 1})`));
  const chartOptions = new WeakMap();
  let themeControl;

  function applyTheme(id) {
    const theme = themes.has(id) ? id : 'indigo';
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

  async function loadAlertBadge() {
    loadReconBadge();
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
    mig: 'MIG', jg_dm: '监管DM', metric: 'DWS指标', bi_view: 'BI数据集', bl: '补录BL',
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

  return {
    palette, setChartOption, openRecord, esc, toast, apiGet, apiPost, apiPut, apiDelete,
    loadAlertBadge, loadReconBadge, fmtNum, fmtInt, fmtBig, copyText, parseHash, layerTag, openModal,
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
    const icon = name => `<svg class="ui-icon" aria-hidden="true"><use href="icons.svg?v=2.7.0#${name}"/></svg>`;
    rail.insertAdjacentHTML('afterbegin', `
      <a class="app-brand" href="index.html" aria-label="数据资产管理与应用平台首页">
        ${icon('brand')}<span>数据资产<small>管理与应用平台</small></span>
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
      const label = link.querySelector('.nav-label').textContent;
      link.title = label;
      link.setAttribute('aria-label', label);
      link.insertAdjacentHTML('afterbegin', icon(id));
    }
    const toggle = rail.querySelector('.rail-toggle');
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
      if (visible) close.focus();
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
      const links = rail.querySelectorAll('a[href]');
      const first = links[0], last = links[links.length-1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    });
    mobile.addEventListener('change', () => {
      if (!mobile.matches && root.hasAttribute('data-menu-open')) setMobileMenu(false, false);
    });
    compact.addEventListener('change', setRailSize);
    setRailSize();
  });
})();
