/* 资产目录 · 缺义码值自动扫描、简洁模板导出与回填导入工作台 */
const MissingEnumHub = (() => {
  const { esc, apiGet, apiPost, openModal, toast, fmtInt } = Platform;
  const el = id => document.getElementById(id);

  let state = { page: 1, items: [], total: 0, timer: null, pollTimer: null };

  function buildParams(extra = {}) {
    const p = new URLSearchParams();
    const sch = el('me-schema')?.value || 'all';
    const sys = el('me-sys')?.value || 'all';
    const q = (el('me-kw')?.value || '').trim();
    if (sch !== 'all') p.set('schema', sch);
    if (sys !== 'all') p.set('source_sys', sys);
    if (q) p.set('q', q);
    for (const [k, v] of Object.entries(extra)) {
      if (v !== undefined && v !== null && v !== '') p.set(k, String(v));
    }
    return p;
  }

  function updateBadge(summary) {
    const b = el('b-missing');
    if (!b || !summary) return;
    const total = Number(summary.total_missing_codes || 0);
    b.textContent = fmtInt(total);
    b.classList.toggle('warn', total > 0);
  }

  async function refreshBadge() {
    try {
      const d = await apiGet('assets/enums/missing?page=1&page_size=10');
      updateBadge(d.summary);
    } catch (_) {
      /* 离线或初始化前忽略 */
    }
  }

  function renderMeta(d) {
    const s = d.summary || {};
    const st = d.audit_status || {};
    const lm = st.last_meta || {};
    const scanTxt = st.running
      ? `正在自动扫描 ${st.done_tables || 0} / ${st.total_tables || 0} 张表…`
      : (lm.last_scan_at ? `最近自动扫描：${lm.last_scan_at}（${lm.scope || 'DWD+ODS'}）` : '尚未执行全量自动扫描');
    el('me-summary').innerHTML =
      `<span>DWD 缺义 <b>${fmtInt(s.dwd_missing_codes || 0)}</b> 项（${fmtInt(s.dwd_missing_fields || 0)} 字段）</span>` +
      `<span>ODS 缺义 <b>${fmtInt(s.ods_missing_codes || 0)}</b> 项（${fmtInt(s.ods_missing_fields || 0)} 字段 / ${fmtInt(s.ods_missing_tables || 0)} 表）</span>` +
      `<span class="me-scan-txt">${esc(scanTxt)}</span>`;

    const scanBtn = el('me-scan');
    if (scanBtn) {
      scanBtn.disabled = !!st.running;
      scanBtn.textContent = st.running ? `扫描中 (${st.done_tables || 0}/${st.total_tables || 0})` : '自动扫描更新';
    }
    if (st.running && !state.pollTimer) {
      state.pollTimer = setInterval(() => load(state.page, true), 2500);
    } else if (!st.running && state.pollTimer) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function syncSourceSystems(list) {
    const sel = el('me-sys');
    if (!sel) return;
    const cur = sel.value || 'all';
    const opts = ['<option value="all">全部来源</option>']
      .concat((list || []).map(x => `<option value="${esc(x)}">${esc(x)}</option>`));
    sel.innerHTML = opts.join('');
    if ([...sel.options].some(o => o.value === cur)) sel.value = cur;
  }

  async function load(page = 1, silent = false) {
    state.page = page;
    if (!silent) el('me-rows').innerHTML = '<div class="loading-box"><div class="spinner"></div>读取缺义码值…</div>';
    try {
      const p = buildParams({ page, page_size: 50 });
      const d = await apiGet('assets/enums/missing?' + p);
      state.items = d.items || [];
      state.total = d.total || 0;
      updateBadge(d.summary);
      renderMeta(d);
      syncSourceSystems(d.source_systems);
      el('me-cnt').textContent = `当前筛选 ${fmtInt(state.total)} 项`;
      if (!state.items.length) {
        el('me-rows').innerHTML = '<div class="empty">当前筛选范围内无缺中文释义码值</div>';
        el('me-pager').replaceChildren();
        return;
      }
      el('me-rows').innerHTML =
        '<table><thead><tr><th>库层</th><th>物理表 / 中文名</th><th>字段 / 中文名</th><th>原始码值</th><th class="num">记录数</th><th class="num">占比</th><th style="text-align:right">快捷处理</th></tr></thead><tbody>' +
        state.items.map((r, i) => `<tr>
          <td><span class="tag">${esc(String(r.schema_name || '').toUpperCase())}</span></td>
          <td><div style="font-weight:500">${esc(r.table_cn || r.table_name)}</div><div class="mono" style="font-size:11px;color:var(--faint)">${esc(r.table_name)}</div></td>
          <td><div class="mono" style="font-weight:500">${esc(r.column_name)}</div><div style="font-size:11px;color:var(--faint)">${esc(r.column_cn || '—')}</div></td>
          <td class="mono"><span class="enum-missing-tag">${esc(r.raw_code)}</span></td>
          <td class="num">${fmtInt(r.row_cnt || 0)}</td>
          <td class="num" style="color:var(--sub)">${r.pct != null ? percentText(Number(r.pct)) : '—'}</td>
          <td style="text-align:right;white-space:nowrap">
            <button type="button" class="link-sm" data-quick-fill="${i}">快速填义</button> ·
            <button type="button" class="link-sm" data-view-dist="${i}">枚举分布</button>
          </td>
        </tr>`).join('') + '</tbody></table>';
      const pages = Math.max(1, Math.ceil(state.total / (d.page_size || 50)));
      el('me-pager').innerHTML = pages > 1
        ? `<button class="btn ghost sm" data-mpage="${page - 1}" ${page <= 1 ? 'disabled' : ''}>上一页</button><span>${page} / ${pages}</span><button class="btn ghost sm" data-mpage="${page + 1}" ${page >= pages ? 'disabled' : ''}>下一页</button>`
        : '';
    } catch (e) {
      el('me-rows').innerHTML = `<div class="empty" style="color:var(--red)">${esc(e.message)}</div>`;
    }
  }

  function exportFile(fmt) {
    const p = buildParams({ format: fmt });
    location.href = '../api/assets/enums/template?' + p.toString();
    toast(`已开始导出${fmt === 'csv' ? ' CSV ' : '简洁 Excel '}填报模板`, true);
  }

  function openQuickFill(row) {
    const sch = String(row.schema_name || '').toLowerCase();
    const kind = sch === 'dwd' ? 'values' : 'ods_values';
    openModal({
      title: `补充中文释义 · ${sch.toUpperCase()} · ${row.table_name}.${row.column_name}`,
      okText: '保存并自动更新',
      bodyHtml: `<div class="form-grid">
        <div class="form-fld"><label>原始码值</label><input value="${esc(row.raw_code)}" readonly></div>
        <div class="form-fld"><label>实库记录数</label><input value="${fmtInt(row.row_cnt || 0)}" readonly></div>
        <div class="form-fld full"><label>中文含义 *</label><input id="qf-label" placeholder="请输入准确的中文业务含义" autofocus></div>
        <div class="form-fld full"><label>备注 / 来源依据（选填）</label><input id="qf-ev" placeholder="留空将自动记录为页面手工补充"></div>
      </div>`,
      onSubmit: async m => {
        const label = m.querySelector('#qf-label').value.trim();
        const ev = m.querySelector('#qf-ev').value.trim() || `资产目录快捷补充（${new Date().toISOString().slice(0, 10)}）`;
        if (!/[\u3400-\u9fff]/.test(label)) {
          m.querySelector('#qf-label').focus();
          throw Error('请填写包含中文字符的含义');
        }
        const tbl = row.table_name.toUpperCase();
        const col = row.column_name.toUpperCase();
        const after = sch === 'dwd'
          ? { dwd_table: tbl, dwd_column: col, field_code: row.raw_code, field_label: label, ref_standard: null, ref_code: null, evidence: ev }
          : { ods_table: tbl, ods_column: col, field_code: row.raw_code, field_label: label, ref_standard: null, ref_code: null, evidence: ev };
        await apiPost('assets/dim/' + kind, { before: null, after });
        toast('已写入 DIM 并自动清除缺义标记', true);
        await load(state.page);
      },
    });
  }

  function arrayBufferToBase64(buf) {
    const bytes = new Uint8Array(buf);
    let binary = '';
    const chunk = 0x8000;
    for (let i = 0; i < bytes.length; i += chunk) {
      binary += String.fromCharCode.apply(null, bytes.subarray(i, i + chunk));
    }
    return btoa(binary);
  }

  function openImportModal() {
    let staged = null;
    const { mask } = openModal({
      title: '导入已填缺义码值模板（自动校验并入库更新）',
      wide: true,
      okText: '确认入库并自动更新',
      bodyHtml: `<div style="display:grid;gap:12px">
        <div style="font-size:12.5px;color:var(--sub)">支持直接上传平台导出的 <b>.xlsx</b> 或 <b>.csv</b> 模板。未填写「中文含义」的行会自动跳过；导入前先自动校验并预览差异。</div>
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          <input type="file" id="imp-file" accept=".xlsx,.csv" style="font-size:12.5px">
          <span id="imp-status" style="font-size:12px;color:var(--muted)">请选择已填写的模板文件</span>
        </div>
        <div id="imp-preview" style="max-height:42vh;overflow:auto"></div>
      </div>`,
      onSubmit: async () => {
        if (!staged || !staged.base64) throw Error('请先选择模板文件并完成预检');
        if (staged.errors > 0) throw Error(`当前文件存在 ${staged.errors} 条校验错误，请修正后重试`);
        if ((staged.toInsert + staged.toUpdate) === 0) throw Error('文件中没有需要新增或更新的中文释义');
        const res = await apiPost('assets/enums/import?dry_run=0', {
          filename: staged.filename,
          content_base64: staged.base64,
          dry_run: false,
        });
        const s = res.summary || {};
        toast(`导入成功：新增 ${s.applied_insert || 0} / 更新 ${s.applied_update || 0}，全站已自动刷新`, true);
        await load(1);
        if (typeof loadTables === 'function' && document.getElementById('pane-tables')?.style.display !== 'none') loadTables(1);
      },
    });
    const okBtn = mask.querySelector('#pm-ok');
    if (okBtn) okBtn.disabled = true;

    mask.querySelector('#imp-file').onchange = async e => {
      const f = e.target.files && e.target.files[0];
      if (!f) return;
      const stEl = mask.querySelector('#imp-status');
      const pvEl = mask.querySelector('#imp-preview');
      stEl.textContent = '正在解析并校验…';
      pvEl.innerHTML = '';
      if (okBtn) okBtn.disabled = true;
      try {
        const b64 = arrayBufferToBase64(await f.arrayBuffer());
        const res = await apiPost('assets/enums/import?dry_run=1', {
          filename: f.name,
          content_base64: b64,
          dry_run: true,
        });
        const s = res.summary || {};
        staged = {
          filename: f.name,
          base64: b64,
          errors: s.errors || 0,
          toInsert: s.to_insert || 0,
          toUpdate: s.to_update || 0,
        };
        stEl.innerHTML = `共读入 <b>${fmtInt(s.total_rows || 0)}</b> 行 · 新增 <b style="color:var(--green)">${fmtInt(s.to_insert || 0)}</b> · 更新 <b>${fmtInt(s.to_update || 0)}</b> · 无变更 ${fmtInt(s.unchanged || 0)} · 留空跳过 ${fmtInt(s.skipped_blank || 0)}` +
          (s.errors ? ` · <b style="color:var(--red)">校验错误 ${fmtInt(s.errors)}</b>` : '');
        const items = res.items || [];
        pvEl.innerHTML = items.length
          ? '<table><thead><tr><th>行</th><th>库层</th><th>表.字段</th><th>码值</th><th>中文含义</th><th>状态</th></tr></thead><tbody>' +
            items.map(x => `<tr>
              <td class="num">${x.line_no}</td>
              <td>${esc(x.schema)}</td>
              <td class="mono" style="font-size:11px">${esc(x.table)}.${esc(x.column)}</td>
              <td class="mono">${esc(x.code)}</td>
              <td>${x.before_label ? `<span style="color:var(--faint);text-decoration:line-through">${esc(x.before_label)}</span> → ` : ''}${esc(x.label)}</td>
              <td>${x.action === 'error' ? `<span style="color:var(--red)">${esc(x.message)}</span>` : esc(x.message)}</td>
            </tr>`).join('') + '</tbody></table>'
          : '<div class="empty">所有行均留空或无变更</div>';
        if (okBtn) okBtn.disabled = staged.errors > 0 || (staged.toInsert + staged.toUpdate) === 0;
      } catch (err) {
        staged = null;
        stEl.innerHTML = `<span style="color:var(--red)">${esc(err.message)}</span>`;
      }
    };
  }

  function triggerScan() {
    openModal({
      title: '自动扫描缺中文释义码值',
      okText: '立即开始扫描',
      bodyHtml: `<div style="display:grid;gap:10px;font-size:12.5px;color:var(--sub)">
        <div>系统将自动扫描在线 DWD 与 ODS 枚举字段的实际取值，比对 DIM 标准码、字段级释义表与源系统字典，标出所有缺少中文含义的码值。</div>
        <label class="chk"><input type="radio" name="me-scope" value="active" checked> 推荐：全部 DWD（80 表）+ 血缘活跃/已登记 ODS（约 200 表，耗时约 30 秒）</label>
        <label class="chk"><input type="radio" name="me-scope" value="all"> 全量：全部 DWD + 全部在线 ODS 表（耗时较长）</label>
      </div>`,
      onSubmit: async m => {
        const scope = m.querySelector('input[name="me-scope"]:checked')?.value || 'active';
        await apiPost('assets/enums/scan', { schemas: ['dwd', 'ods'], ods_scope: scope, async_run: true });
        toast('已启动后台自动扫描，结果将自动刷新', true);
        await load(1, true);
      },
    });
  }

  function init() {
    if (!el('pane-missing')) return;
    el('me-schema').onchange = () => load(1);
    el('me-sys').onchange = () => load(1);
    el('me-kw').oninput = () => { clearTimeout(state.timer); state.timer = setTimeout(() => load(1), 220); };
    el('me-scan').onclick = triggerScan;
    el('me-export-xlsx').onclick = () => exportFile('xlsx');
    el('me-export-csv').onclick = () => exportFile('csv');
    el('me-import').onclick = openImportModal;
    el('me-rows').onclick = e => {
      const qf = e.target.closest('[data-quick-fill]');
      if (qf) { openQuickFill(state.items[Number(qf.dataset.quickFill)]); return; }
      const vd = e.target.closest('[data-view-dist]');
      if (vd) {
        const r = state.items[Number(vd.dataset.viewDist)];
        showDistribution({ schema: r.schema_name, table: r.table_name }, r.column_name);
      }
    };
    el('me-pager').onclick = e => {
      const b = e.target.closest('[data-mpage]');
      if (b) load(Number(b.dataset.mpage));
    };
  }

  return { init, load, refreshBadge, openImportModal };
})();
