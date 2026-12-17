/* 同一轮只读巡检的全景、执行记录和业务页提示。 */
(() => {
  const el = document.querySelector('[data-inspections]');
  if (!el) return;
  const {apiGet, apiPost, esc, toast} = Platform;
  const {warehouse, space} = Platform;
  const endpoint = 'agent/inspections?space=' + space;
  const agentPage = 'agent.html?space=' + space;
  if (warehouse && el.dataset.role === 'analyst') el.dataset.role = 'architect';
  const mode = el.dataset.inspections;
  const notify = (detail) => el.dispatchEvent(new CustomEvent('inspection-change', {detail}));
  const full = mode === 'history', inline = mode === 'inline';
  const params = new URLSearchParams(location.search);
  let data, timer, stamp, version = 0, historical = full && /^\d+$/.test(params.get('batch')) ? params.get('batch') : '', selected = full ? params.get('role') : '';
  let previousInline = '';
  let showDetail = full || mode === 'overview';
  const statuses = {
    complete: '已完成', attention: '需核对', queued: '排队中', running: '执行中',
    blocked: '未获取上游结果', failed: '执行失败', interrupted: '已中断', skipped: '无需追踪', partial: '部分失败',
  };
  const pictures = {
    analyst: '<path d="M5 23V12m6 11V6m6 9v-5m-2 11h-2M3 26h10"/><circle cx="22" cy="21" r="6"/><path d="m26 25 4 4"/>',
    auditor: '<path d="M7 4h15l4 4v9M7 4v24h11M11 10h10m-10 5h6m-6 5h3"/><circle cx="23" cy="23" r="7"/><path d="m20 23 2 2 4-4"/>',
    ops: '<rect x="3" y="5" width="26" height="20" rx="5"/><path d="M3 16h6l3-6 5 11 3-7 2 2h7M11 29h10"/>',
    architect: '<rect x="11" y="3" width="10" height="8" rx="2"/><rect x="2" y="21" width="10" height="8" rx="2"/><rect x="20" y="21" width="10" height="8" rx="2"/><path d="M7 21v-5h18v5m-9-10v5"/>',
  };
  // 共享外形保留角色辨识度，角标表示各自使用的业务工具。
  const faces = {
    analyst: '<path d="M17 29v-4m12 4v-4M21 33q2 2 5 0"/>',
    auditor: '<circle cx="17" cy="27" r="5"/><circle cx="30" cy="27" r="5"/><path d="M22 26h3m-8 0v2m13-2v2"/>',
    ops: '<path d="M12 28h5l3-5 5 9 3-6h6"/>',
    architect: '<path d="m15 25 4 3-4 3m16-6-4 3 4 3m-10 0 3-7"/>',
  };
  function icon(role) {
    const symbol = `<svg viewBox="0 0 32 32" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true">${pictures[role]}</svg>`;
    if (inline) return `<span class="iw-symbol" data-agent="${role}">${symbol}</span>`;
    return `<span class="iw-symbol iw-bot" data-agent="${role}">
      <svg viewBox="0 0 48 48" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true">
        <path d="M23 13V8"/><circle cx="23" cy="6" r="2.5" fill="currentColor"/>
        <rect x="1" y="22" width="44" height="11" rx="4" fill="currentColor" stroke="none" opacity=".65"/>
        <rect x="5" y="12" width="36" height="28" rx="12" stroke="none" fill="currentColor"/>
        <rect x="8" y="17" width="30" height="19" rx="8" stroke="none" fill="#12294c"/>
        ${faces[role]}
      </svg><i>${symbol}</i></span>`;
  }
  const when = iso => iso ? esc(iso.slice(5,19).replace('T',' ')) : '';
  const status = step => `<span class="iw-state" data-state="${step.status}">${statuses[step.status]}</span>`;
  const more = step => `${agentPage}&role=${step.role}&batch=${data.current.id}`;
  const drill = step => step.links.map(l => `<a href="${esc(l.href)}">${esc(l.label)}</a>`).join('');
  const controls = () => `<button type="button" class="iw-check" title="${warehouse?'读取最近检核结果并追踪下游，不会重跑质量规则':'重新读取人民币存贷余额与业财对账结果'}" data-inspect ${data?.history[0]?.status === 'running' ? 'disabled' : ''}>${data?.history[0]?.status === 'running' ? '巡检中…' : '立即复查'}</button>`;

  function head(run) {
    const plan = data.schedule.next_run_at;
    return `<div class="iw-head">
      <h2>源启智能体协作</h2>
      <span class="iw-meta">${run ? esc(run.trigger_label) + ' · ' + when(run.started_at) : '暂无巡检记录'}</span>
      <span class="iw-meta iw-plan">${plan ? '下次计划 ' + when(plan) : '定时任务已关闭'}</span>
      <div class="iw-controls">
        ${full ? `<select aria-label="巡检记录" data-history>
          ${data.history.map((h,i) => `<option value="${i ? h.id : ''}" ${h.id === run?.id ? 'selected' : ''}>${i ? '' : '最新 · '}${when(h.started_at)} · ${esc(h.trigger_label)}</option>`).join('')}
        </select>` : `<a href="${agentPage}">执行记录</a>`}
        ${controls()}
      </div>
    </div>`;
  }

  function inspect(step) {
    return `<div class="iw-evidence">
      <div><b>${esc(step.task)}</b> <span>${esc(step.source || statuses[step.status])}</span>
      ${step.evidence.map(t => `<p>${esc(t)}</p>`).join('')}</div>
      <div class="iw-drill">${drill(step)}${!full ? `<a href="${more(step)}">执行详情</a>` : ''}</div>
    </div>`;
  }

  const rulesHref = src => 'rules.html?status=fail&kw=' + encodeURIComponent(src.table);
  const graphHref = src => 'lineage.html#node=' + encodeURIComponent(src.table);
  const metricHref = code => 'metrics.html?space=warehouse#status=all&kw=' + encodeURIComponent(code) + '&code=' + encodeURIComponent(code);
  const metricLink = ([code, label]) => `<a href="${metricHref(code)}" title="${esc(code)}">${esc(label)}</a>`;
  function sourcesView(sources, codes) {
    return `<div class="iw-impact">
      ${sources.map(src => {
        const related = Object.entries(src.metrics).filter(([code]) => !codes || codes.includes(code));
        const names = src.rules.map(r => esc(r.split(' · ').pop().split('.').at(-1)));
        return `<div class="iw-path">
          <a class="iw-source" href="${rulesHref(src)}" title="${esc(src.rules.join('、'))}"><b>${src.rules.length} 条规则未通过</b><span>${names.join('、')}</span></a>
          <a class="iw-source" href="${graphHref(src)}"><b>${esc(src.name)} ↗</b><span>${esc(src.table)}</span></a>
          <div class="iw-links">${related.slice(0,3).map(metricLink).join('') || '未找到直接关联指标'}
          ${related.length > 3 ? `<details><summary>另 ${related.length-3} 项</summary>${related.slice(3).map(metricLink).join('')}</details>` : ''}</div>
        </div>`;
      }).join('')}
    </div>`;
  }

  let playback = false, nextFrame;
  function stopReplay() {
    clearTimeout(nextFrame);
    playback = false;
  }
  function replay(i = 0) {
    const step = data.current.steps[i];
    playback = !!step;
    if (step) {
      selected = step.role;
      nextFrame = setTimeout(() => replay(i+1), 3400);
    }
    render();
  }
  function ledger(run, focus) {
    const sources = run.steps.find(s => s.role === 'architect')?.sources;
    const index = run.steps.indexOf(focus);
    return `<div class="iw-ledger">
      <div class="iw-ledger-title"><h3>${playback ? '记录回放' : '执行过程'}</h3>
        <span>第 ${run.id} 批 · 只读巡检 · ${warehouse?'使用最近检核结果，处置需人工确认':'按本批次的指标和对账日期核验'}</span>
        ${run.status !== 'running' ? `<button type="button" data-replay>${playback ? '停止回放' : '▷ 逐步回放'}</button>` : ''}
      </div>
      <div class="iw-log">
        <div class="iw-trace">${run.steps.map((s,i) => `<button type="button" data-stage="${s.role}" aria-pressed="${s === focus}">
          <span>0${i+1}</span><b>${esc(s.task)}</b><time>${s.started_at?.slice(11,19) || '—'}</time>
        </button>`).join('')}</div>
        <div class="iw-stage" aria-live="polite">
          <div><strong>${esc(focus.name)}</strong>${status(focus)}<span>${playback ? '回放中 · ' : ''}步骤 ${index+1} / ${run.steps.length}${focus.elapsed_ms == null ? '' : ' · 耗时 ' + (focus.elapsed_ms || '不足 1') + ' ms'}</span></div>
          <p>${esc(focus.source || focus.task)}</p>
          ${focus.evidence.map(t => `<p>${esc(t)}</p>`).join('')}
          <div class="iw-drill">${drill(focus)}</div>
        </div>
      </div>
      ${sources?.length ? `<div class="iw-ledger-title"><h3>质量问题追踪</h3><span>运维官移交问题表，架构师查找直接依赖。血缘关联需结合字段逻辑核实。</span></div>
        <div class="iw-column"><b>未通过的检核</b><b>来源表与血缘</b><b>直接关联指标</b></div>
        ${sourcesView(sources)}
        <p class="iw-note">以上记录保存于巡检当时。点击链接查看当前业务数据。</p>` : ''}
    </div>`;
  }

  function contextual(run) {
    const codes = el.dataset.selected ? [el.dataset.selected] : [...document.querySelectorAll('#zone-metrics [data-code]')].map(p => p.dataset.code);
    if (el.dataset.role === 'analyst' && !codes.length) {
      return '<div class="iw-inline">选择指标后可查看相关巡检记录。<a href="agent.html">查看全部巡检</a></div>';
    }
    const architect = run.steps.find(s => s.role === 'architect');
    const hits = codes.filter(code => architect?.metrics?.includes(code));
    const auditor = run.steps.find(s => s.role === 'auditor');
    const discrepancy = codes.some(c => auditor?.metrics?.includes(c));
    const role = hits.length ? 'architect' : discrepancy ? 'auditor' : el.dataset.role;
    const step = run.steps.find(s => s.role === role);
    let summary = discrepancy && !hits.length ? '所选指标存在业财对账差异，请核对科目和金额' : step.summary || step.task;
    let evidence = inspect(step);
    if (hits.length) {
      const sources = (architect.sources || []).filter(src => hits.some(c => Object.hasOwn(src.metrics, c)));
      const names = new Set(sources.flatMap(src => hits.map(c => src.metrics[c]).filter(Boolean)));
      const title = names.size ? [...names].join('、') : `所选 ${hits.length} 项指标`;
      summary = title + '关联的源表有检核未通过，需核对字段';
      if (sources.length) evidence = `<div class="iw-evidence"><div><b>运维官 → 架构师</b><span>依赖关系不代表指标值有误</span></div>
        <a href="${more(step)}">执行详情</a></div>${sourcesView(sources, codes)}`;
    } else if (codes.length && role === 'analyst' && !codes.some(c => step.metrics?.includes(c))) {
      return `<div class="iw-inline">本轮存贷分析未包含所选指标。<a href="${agentPage}">查看分析范围</a></div>`;
    } else if (codes.length && architect) {
      return `<div class="iw-inline">${icon('architect')}<b>数仓架构师</b>
        <span>${['attention','complete','skipped'].includes(architect.status) ? '本批追踪结果中没有所选指标。' : esc(architect.summary || architect.task)}</span>
        <time>${when(run.started_at)}</time><a href="${more(architect)}">查看追踪范围</a></div>`;
    }
    return `<div class="iw-inline">${icon(step.role)}<b>${esc(step.name)}</b>${status(step)}
      <span>${esc(summary)}</span><time>${when(run.started_at)}</time>
      <button type="button" data-pick="${role}" aria-expanded="${showDetail}">${showDetail ? '收起' : '查看依据'}</button></div>
      ${showDetail ? evidence : ''}`;
  }

  function annotate() {
    const audit = data?.current?.steps.find(s => s.role === 'auditor');
    const arch = data?.current?.steps.find(s => s.role === 'architect');
    document.querySelectorAll('[data-metric], .mi[data-code], .mpill[data-code], #tblwrap tr[data-code]').forEach(item => {
      const code = item.dataset.metric || item.dataset.code;
      const hit = arch?.metrics?.includes(code);
      const mismatch = audit?.metrics?.includes(code);
      item.classList.toggle('iw-caution', !!hit || !!mismatch);
      if (hit) item.setAttribute('aria-description', '源表检核未通过，需核实关联字段');
      else if (mismatch) item.setAttribute('aria-description', '业财对账存在差异，请核对');
      else item.removeAttribute('aria-description');
    });
  }

  function render() {
    if (!data || mode === 'stream') return;
    const run = data.current;
    annotate();
    const active = document.activeElement;
    const focusKey = el.contains(active) && ['pick','stage','replay','history','inspect'].find(k => active.hasAttribute('data-' + k));
    if (!run) {
      previousInline = '';
      el.innerHTML = inline ? `<a href="${agentPage}">尚无自动巡检记录，查看智能体</a>` : head(null);
      return;
    }
    const focus = run.steps.find(s => s.role === selected) || run.steps.find(s => s.status === 'running') ||
      run.steps.find(s => ['failed','attention'].includes(s.status)) || run.steps[0];
    if (mode === 'board') {
      const currentStep = showDetail ? focus : null;
      document.querySelectorAll('[data-metric]').forEach(k => {
        k.classList.toggle('iw-highlight', !!currentStep && (currentStep.metrics?.includes(k.dataset.metric) || (currentStep.role === 'ops' && k.classList.contains('iw-caution'))));
      });
    }
    if (inline) {
      const html = contextual(run);
      if (previousInline !== html) el.innerHTML = html;
      previousInline = html;
    }
    else el.innerHTML = head(run) + `<div class="iw-nodes">
      ${run.steps.map(s => `<button type="button" data-pick="${s.role}" class="iw-node" data-handoff="${s.role === 'analyst' && s.metrics ? '核对日期' : s.role === 'ops' && s.tables?.length ? '移交' + s.tables.length + '张表' : ''}" aria-pressed="${showDetail && s === focus}" data-state="${s.status}">
        ${icon(s.role)}
        <span class="iw-text"><span><b>${esc(s.name)}</b>${status(s)}</span>
        <span class="iw-action">${esc(s.task)}</span>
        <span class="iw-summary">${esc(s.summary || s.task)}</span></span>
      </button>`).join('')}
    </div>` + (full ? ledger(run,focus) : showDetail ? inspect(focus) : '');
    if (focusKey) el.querySelector(`[data-${focusKey}="${active.dataset[focusKey]}"]`)?.focus({preventScroll:true});
  }

  function schedule(ms) {
    clearTimeout(timer);
    if (!document.hidden && (!historical || data?.history[0]?.status === 'running')) timer = setTimeout(refresh, ms);
  }

  async function refresh() {
    const ticket = ++version;
    try {
      const result = await apiGet(endpoint + (historical ? '&batch_id=' + historical : ''));
      if (ticket !== version) return;
      if (result.current?.id !== data?.current?.id) stopReplay();
      data = result;
      if (historical && data.current?.id === data.history[0]?.id) historical = '';
      const key = JSON.stringify(result);
      if (stamp !== key) {
        stamp = key;
        render();
        notify({data});
      }
      schedule(data.history[0]?.status === 'running' ? 700 : 30000);
    } catch (e) {
      if (ticket !== version) return;
      stamp = '';
      previousInline = '';
      data = null;
      stopReplay();
      annotate();
      el.innerHTML = `<div class="iw-head">无法读取巡检记录，${esc(e.message)} <button data-retry>读取最新记录</button></div>`;
      notify({error:e.message});
      schedule(30000);
    }
  }

  el.addEventListener('refresh-inspection', refresh);
  el.addEventListener('start-inspection', startInspection);
  el.addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    if (button.hasAttribute('data-retry')) { historical = ''; return refresh(); }
    if (button.hasAttribute('data-replay')) {
      if (playback) { stopReplay(); render(); } else replay();
      return;
    }
    stopReplay();
    if (button.dataset.stage) {
      selected = button.dataset.stage;
      return render();
    }
    if (button.dataset.pick) {
      showDetail = full || button.getAttribute('aria-pressed') !== 'true' && button.getAttribute('aria-expanded') !== 'true';
      selected = button.dataset.pick;
      render();
    }
    if (button.hasAttribute('data-inspect')) startInspection();
  });

  let submitting = false;
  async function startInspection() {
    if (submitting || data?.history[0]?.status === 'running') return;
    submitting = true;
    const button = el.querySelector('[data-inspect]');
    try {
      clearTimeout(timer);
      ++version;
      if (button) {
        button.disabled = true;
        button.textContent = '提交中…';
      }
      const batch = await apiPost(endpoint, {});
      historical = selected = '';
      if (full) history.replaceState(null, '', location.pathname);
      showDetail = true;
      toast(`第 ${batch.id} 批巡检已提交`, true);
    } catch (e) { toast(e.message); }
    finally {
      stamp = '';
      await refresh();
      submitting = false;
    }
  }
  el.addEventListener('change', event => {
    if (event.target.hasAttribute('data-history')) {
      stopReplay();
      historical = event.target.value;
      history.replaceState(null, '', historical ? '?batch=' + historical : location.pathname);
      selected = '';
      refresh();
    }
  });
  for (const id of ['pt-kpis','panel-kpis','tree','tblwrap']) {
    const rows = document.getElementById(id);
    if (rows) new MutationObserver(annotate).observe(rows, {childList:true});
  }
  new MutationObserver(render).observe(el, {attributes:true, attributeFilter:['data-selected']});
  if (mode === 'board') {
    document.querySelector('#panel-kpis')?.addEventListener('click', e => {
      if (!e.target.closest('[data-evidence]')) return;
      selected = 'auditor';
      showDetail = true;
      render();
      el.scrollIntoView({block:'nearest'});
    });
  }
  const shelf = document.querySelector('#zone-metrics');
  if (shelf) new MutationObserver(render).observe(shelf, {childList:true});
  document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); else clearTimeout(timer); });
  window.addEventListener('pageshow', e => { if (e.persisted) refresh(); });
  refresh();
})();
