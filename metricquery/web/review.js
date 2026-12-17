/* 一次只取本批当前页和一份证据。URL 是清单的返回位置，新一批不会覆盖正在核对的证据。 */
window.createInspectionReview = function({roles,fmt,pct,md,delta,rate,sigil,arrow,play,pause}) {
  const {esc,space,home,apiGet,apiPost,toast} = Platform;
  const withReturn = Platform.withReturn || (url => url);
  const names = {
    auditor:['业财审计官','对账差异','规则、指标编码、科目','差异率'],
    analyst:['问数分析师','机构变动','机构名称、编码','变动金额'],
    ops:['自动运维官','运维异常','规则、问题表、字段','异常行数'],
    architect:['数仓架构师','问题表','表名、规则、指标','关联指标数'],
  };
  const group = document.getElementById('rv');
  const $ = name => document.getElementById('rv-'+name);
  const mobile = matchMedia('(max-width: 800px)');
  const statusNames = {pending:'待阅',watch:'关注',read:'已阅'};
  const marks = Object.entries(statusNames);
  let state, data, latest, pendingRole='', ticket=0, debounce, timer, writing=false;
  const selected = new Set();
  const empty = message => `<div class="rv-blank">${esc(message)}</div>`;
  const totalOf = d => Object.values(d.counts).reduce((v,n)=>v+n,0);
  const endpoint = () => `agent/inspections/${state.batch}`;
  const href = (role,batch,extra={}) => '#review?'+new URLSearchParams({role,batch,...extra});
  const clean = x => Object.fromEntries(Object.entries(x).filter(([,v])=>v!==''&&v!=null));
  const returnTarget = (extra={}) => home + '#review?' + new URLSearchParams(clean({...state, ...extra}));
  const toolHref = (url, label='', extra={}) => withReturn(url, {from: returnTarget(extra), label});
  const link = (url,title,label='',extra={}) => `<a class="rv-link" href="${esc(toolHref(url,label,extra))}">${esc(title)} ${arrow}</a>`;
  function save(){
    history.replaceState(history.state,'','#review?'+new URLSearchParams(clean(state)));
  }
  function filters(){
    const {role,category,priority,mark,sort,q,area}=state;
    return new URLSearchParams(clean({role,space,category,priority,mark,sort,q,area}));
  }
  function init(){
    group.innerHTML=`<div class="rv-bar">
      <a id="rv-back" href="#home">←　智能空间</a>
      <div id="rv-team">${roles.map(r=>`<a data-team="${r}">${sigil(r)}${names[r][0]}</a>`).join('')}</div>
      <div id="rv-batch"></div><a id="rv-fresh" hidden></a>
      <a id="rv-export" download title="导出筛选结果，包含全部命中页">↓　导出清单</a>
    </div>
    <div id="rv-body">
      <aside class="rv-aside">
        <div class="rv-banner"><div id="rv-aura"></div><div><h2 id="rv-heading"></h2><div id="rv-progress"></div></div></div>
        <div class="rv-filters">
          <div id="rv-status"></div>
          <label class="rv-search"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/></svg>
            <input type="search" id="rv-query" maxlength="160" aria-label="搜索清单" autocomplete="off"></label>
          <div class="rv-options">
            <select id="rv-category" aria-label="按类型筛选"></select>
            <select id="rv-priority" aria-label="按等级筛选"></select>
            <select id="rv-sort" aria-label="排序"></select>
            <button id="rv-reset">重置</button>
          </div>
          <div id="rv-scope"></div>
          <div id="rv-range"></div>
        </div>
        <div id="rv-list" aria-label="核阅清单"></div>
        <div class="rv-pages" id="rv-pages"></div>
      </aside>
      <article id="rv-article">
        <button id="rv-list-back">←　清单</button>
        <div id="rv-main"></div>
        <div id="rv-controls"></div>
      </article>
    </div>`;
  }
  init();
  function open(fallbackRole,run){
    const params = new URLSearchParams(location.hash.split('?')[1]);
    const role = roles.includes(params.get('role'))?params.get('role'):fallbackRole;
    const batch = Number(params.get('batch')) || run?.id;
    if(!batch){
      pendingRole=role;
      $('heading').textContent=names[role][1];
      $('list').innerHTML=empty('正在读取最新巡检批次…');
      $('main').innerHTML=empty('正在读取巡检证据…');
      return;
    }
    pendingRole='';
    state={role,batch,page:1};
    for(const key of ['page','item','q','category','priority','sort','mark','area','date','view','metric','find']){
      if(params.get(key)) state[key]=params.get(key);
    }
    state.page=Math.max(1,parseInt(state.page,10)||1);
    state.sort=state.sort||(['analyst','architect'].includes(role)?'largest':'priority');
    $('back').href='#home';
    $('query').value=state.q||'';
    $('query').placeholder='搜索'+names[role][2];
    $('sort').innerHTML=`${['ops','auditor'].includes(role)?'<option value="priority">优先级</option>':''}
      <option value="largest">${names[role][3]} ↓</option><option value="name">按名称</option>`;
    $('sort').value=state.sort;
    for(const a of $('team').children){
      a.href=href(a.dataset.team,batch);
      a.toggleAttribute('aria-current',a.dataset.team===role);
    }
    $('heading').textContent=names[role][1];
    $('batch').textContent='第 '+batch+' 批';
    $('list').innerHTML=empty('正在载入清单…');
    $('article').removeAttribute('data-item');
    $('main').innerHTML=empty('正在读取巡检证据…');
    for(const k of ['controls','status','category','priority','progress','scope','range','pages']) $(k).replaceChildren();
    data=null;
    selected.clear();
    group.dataset.screen=state.view==='list'||(mobile.matches&&!state.item&&!state.view)?'list':'detail';
    sync(run);
    refresh();
  }
  function sync(run){
    latest=run;
    if(!state){
      if(pendingRole && run) open(pendingRole, run);
      return;
    }
    $('fresh').hidden=!run||run.id<=state.batch;
    if(run) {
      $('fresh').textContent='切换至第 '+run.id+' 批 →';
      $('fresh').href=href(state.role,run.id);
      if(data && run.id===+state.batch && ['running','queued'].includes(data.status) &&
         run.steps.find(s=>s.role===state.role)?.status!==data.status) refresh();
    }
  }
  function close(){
    ++ticket;clearTimeout(debounce);clearInterval(timer);
    data=state=null;pendingRole='';
    selected.clear();
  }
  async function refresh({keep=false,last=false}={}){
    clearTimeout(debounce);
    clearInterval(timer);
    const stamp=++ticket;
    group.setAttribute('aria-busy','true');
    const query=filters();
    query.set('page',state.page);
    if(state.item)query.set('item',state.item);
    try{
      const response=await apiGet(endpoint()+'/items?'+query);
      if(stamp!==ticket)return;
      data=response;
      if(last&&data.rows.length>1){
        state.item=data.rows.at(-1).item;
        return refresh();
      }
      state.item=data.selected?.item;
      state.page=data.page;
      if(!keep)selected.clear();
      save();renderList(keep);renderDetail();
    }catch(err){
      if(stamp!==ticket)return;
      $('list').innerHTML=empty(err.message);
      $('main').innerHTML=empty('未能载入本批证据')+'<button class="rv-main-action" data-reload>重试</button>';
      $('controls').replaceChildren();
      data=null;
    }finally{
      if(stamp===ticket) group.setAttribute('aria-busy','false');
    }
  }
  function updateFilter(changes){
    Object.assign(state,{page:1,item:'',date:'',metric:'',find:''},changes);
    group.dataset.screen='list';state.view='list';
    refresh();
  }
  function value(row){
    if(!Number.isFinite(row.score))return '—';
    if(state.role==='auditor')return pct(row.score).replace('+','');
    if(state.role==='architect')return fmt(row.score)+' 项';
    if(state.role==='ops')return fmt(row.score)+' 行';
    return (row.category==='减少'?'−':row.score?'+':'')+fmt(row.score);
  }
  function renderList(keep){
    const total=totalOf(data), {role}=state;
    $('batch').textContent=`第 ${state.batch} 批　${data.started.slice(5,16).replace('T',' ')}`;
    $('heading').innerHTML=names[role][1]+` <b>${fmt(total)}</b>`;
    $('progress').innerHTML=`已阅 ${fmt(data.counts.read)} / ${fmt(total)}<progress max="${total||1}" value="${data.counts.read}"></progress>`;
    $('status').innerHTML=[['','全部'],...marks].map(([key,label])=>`<button data-mark="${key}" aria-pressed="${key===(state.mark||'')}">${label} <b>${fmt(key?data.counts[key]:total)}</b></button>`).join('');
    for(const [id,dict,name] of [['category',data.categories,'全部类型'],['priority',data.levels,'等级']]){
      const sel=$(id);
      sel.replaceChildren(new Option(name,''));
      for(const [key,n] of Object.entries(dict).sort())sel.add(new Option(key+' · '+n,key));
      sel.hidden=!Object.keys(dict).length;
      sel.value=state[id]||'';
    }
    $('export').href='../api/'+endpoint()+'/items?'+filters()+'&export=1';
    $('export').hidden=!data.total;
    $('scope').innerHTML=state.area?`<div class="rv-scope-chip"><span title="${esc(state.area)}">限定范围：${esc(state.area)}</span><button type="button" data-clear-area aria-label="清除范围筛选">×</button></div>`:'';
    const y=keep?$('list').scrollTop:0;
    $('list').innerHTML=data.rows.map(r=>{
      const active=r.item===state.item;
      const tag=r.priority || (role==='architect'?'表':r.category);
      return `<div class="rv-row" data-active="${active}">
        <input aria-label="选择 ${esc(r.title)}" type="checkbox" data-check="${esc(r.item)}" ${selected.has(r.item)?'checked':''}>
        <button data-item="${esc(r.item)}" aria-pressed="${active}">
          <span><small class="rv-level" data-level="${esc(tag)}">${esc(tag)}</small><b>${esc(r.title)}</b>
          <strong>${esc(value(r))}</strong></span>
          <span><small>${esc(role==='ops'&&r.subtitle&&r.area&&r.subtitle!==r.area?r.subtitle+' · '+r.area:r.subtitle)}</small>
          <em data-flag="${r.mark}">${r.mark==='watch'?'★ 关注':r.mark==='read'?'✓ 已阅':esc(r.category)}</em></span>
        </button></div>`;
    }).join('')||empty(total?'没有匹配项，试试重置筛选':'本批没有可供核阅的条目');
    $('list').scrollTop=y;
    const row=$('list').querySelector('[data-active=true]');
    if(row && (row.offsetTop<y || row.offsetTop+row.offsetHeight>y+$('list').clientHeight))
      $('list').scrollTop=row.offsetTop-30;
    $('pages').innerHTML=`<span>共 ${fmt(data.total)} 项</span>
      <button data-page="-1" aria-label="上一页" ${data.page<=1?'disabled':''}>‹</button>
      <input type="number" aria-label="页码" min="1" max="${data.pages}" value="${data.page}" id="rv-page">
      / ${fmt(data.pages)}
      <button data-page="1" aria-label="下一页" ${data.page>=data.pages?'disabled':''}>›</button>`;
    renderRange();
  }
  function renderRange(){
    const n=selected.size;
    $('range').innerHTML=`<label><input type="checkbox" id="rv-all" ${n&&n===data.rows.length?'checked':''}> ${n?'已选 '+n+' 项':'本页全选'}</label>${n?
      '<button data-bulk="watch">关注</button><button data-bulk="read">设为已阅</button><button data-bulk="pending">还原</button>':
      `<span>${names[state.role][3]}</span>`}`;
    $('all').indeterminate=n>0 && n<data.rows.length;
  }

  function headline(tag,title,sub){
    return `<header class="rv-title"><div><div class="rv-kicker"><i></i>${esc(names[state.role][0])}　/　${esc(tag)}</div>
      <h1>${esc(title)}</h1><span>${esc(sub)}</span></div>
      <button data-change="${data.selected.mark==='watch'?'pending':'watch'}" aria-pressed="${data.selected.mark==='watch'}">${data.selected.mark==='watch'?'★ 已关注':'☆ 关注'}</button></header>`;
  }
  const facts = pairs => `<dl class="rv-facts">${pairs.map(([name,value])=>`<div><dt>${name}</dt><dd>${esc(value??'—')}</dd></div>`).join('')}</dl>`;
  const caution = message => `<p class="rv-note">${esc(message)}</p>`;
  const action = (url,label,ctx='',extra={}) => `<div class="rv-tools">${link(url,label,ctx,extra)}</div>`;
  function audit(c){
    const rows=c.series||[];
    const header=headline(c.severity+' · '+data.selected.category,c.name,[c.domain,c.metric_code,c.fin_expr_label&&'科目 '+c.fin_expr_label].filter(Boolean).join('　/　'));
    if(!rows.length)return header+empty('本批未保存逐日证据')+action('reconcile.html?rule='+encodeURIComponent(c.id)+'&date='+(data.dates[1]||''),'查看对账',c.name);
    const n=rows.length, vals=rows.flatMap(r=>r.slice(1,3)).filter(Number.isFinite);
    const max=vals.length?Math.max(...vals):1, min=vals.length?Math.min(...vals):0;
    const x=i=>n<=1?400:16+768*i/(n-1);
    const y=v=>max===min?98:172-(v-min)/(max-min)*150;
    function path(k){
      return rows.map((r,i)=>Number.isFinite(r[k])?((Number.isFinite(rows[i-1]?.[k])?'L':'M')+x(i)+','+y(r[k])):'').join(' ');
    }
    const diffMax=Math.max(1,...rows.map(r=>Math.abs(r[3]||0)));
    const graph=`<div class="rv-plot">
      <div id="rv-values"></div>
      <div class="rv-legend"><span><i></i>总账余额</span><span><i class="alt"></i>指标余额</span><span><i class="bar"></i>下方独立差额刻度</span></div>
      <svg viewBox="0 0 800 268" id="rv-chart" aria-label="逐日余额与独立差额刻度">
        ${[22,72,122,172,217].map(z=>`<path class="rv-grid" d="M16 ${z}H784"/>`).join('')}
        <path class="rv-line" d="${path(2)}"/><path class="rv-line alt" d="${path(1)}"/>
        ${rows.map((r,i)=>`<path class="rv-gap ${r[1]==null||r[2]==null?'missing':''}" d="M${x(i)} 217v${r[1]==null||r[2]==null?6:r[3]?-21*r[3]/diffMax:-1}"/>`).join('')}
        <path id="rv-guide" d="M0 2V242"/><circle id="rv-left" r="7"/><circle id="rv-right" r="4"/>
        ${[...new Set([0,Math.floor(n/3),Math.floor(2*n/3),n-1])].map(i=>`<text x="${x(i)}" y="263" text-anchor="${n<=1?'middle':i===0?'start':i===n-1?'end':'middle'}">${md(rows[i][0])}</text>`).join('')}
      </svg>
      <div class="rv-seek"><button id="rv-play" aria-label="回放逐日对账">${play}</button>
        <input type="range" aria-label="核对日期" id="rv-day" min="0" max="${n-1}"><time id="rv-date"></time></div>
    </div>`;
    const i0=rows.findIndex(row=>row[0]===state.date);
    function update(i){
      const [date,a,b,diff]=rows[i];
      state.date=date;save();
      $('day').value=i;
      $('date').textContent=date;
      $('values').innerHTML=facts([['总账 · '+c.unit,fmt(b)],['指标 · '+c.unit,fmt(a)],['差额 · '+c.unit,a==null||b==null?'缺数':delta(diff)]]);
      $('guide').setAttribute('transform',`translate(${x(i)} 0)`);
      for(const [id,v] of [['left',b],['right',a]]){
        $(id).style.display=Number.isFinite(v)?'':'none';
        $(id).setAttribute('cx',x(i));
        if(Number.isFinite(v)) $(id).setAttribute('cy',y(v));
      }
      $('verify').href=toolHref('reconcile.html?rule='+encodeURIComponent(c.id)+'&date='+date, c.name+' · '+date);
      $('verify').textContent='核验 '+md(date)+' 明细 ↗';
    }
    $('main').innerHTML=header+graph+`<div class="rv-context"><span>本期核验依据</span>${esc(c.diagnosis||'请核实两端取数口径与记账日期。')}
      <small>${esc(c.metric_dim_desc)}</small></div>
      <div class="rv-tools"><button id="rv-days">↓ 逐日对账单</button><a class="rv-link" id="rv-verify"></a></div>`;
    update(i0<0?n-1:i0);
    function stop(){
      clearInterval(timer);timer=null;$('play').innerHTML=play;$('play').setAttribute('aria-label','回放逐日对账');
    }
    $('day').oninput=e=>{stop();update(+e.target.value);};
    $('chart').onclick=e=>{
      stop();
      const ctm=$('chart').getScreenCTM();
      if(!ctm||n<=1)return;
      const p=new DOMPoint(e.clientX,e.clientY).matrixTransform(ctm.inverse());
      update(Math.max(0,Math.min(n-1,Math.round((p.x-16)/768*(n-1)))));
    };
    $('play').onclick=()=>{
      if(timer){stop();return;}
      if(+$('day').value===n-1)update(0);
      $('play').innerHTML=pause;$('play').setAttribute('aria-label','暂停回放');
      timer=setInterval(()=>{
        if(document.hidden)return;
        if(+$('day').value<n-1)update(+$('day').value+1);
        if(+$('day').value===n-1)stop();
      },Math.max(90,5400/n));
    };
    $('days').onclick=()=>{
      const csv=[['日期','指标','总账','差额','差异率','级别'],...rows].map(row=>row.join(',')).join('\r\n');
      const el=document.createElement('a');
      el.download=`对账单-${c.id}-${state.batch}.csv`;
      el.href=URL.createObjectURL(new Blob(['\ufeff',csv],{type:'text/csv;charset=utf-8'}));
      el.click();setTimeout(()=>URL.revokeObjectURL(el.href),6000);
    };
  }

  function analyst(org){
    const [start,end]=data.dates;
    const qs=new URLSearchParams({metric_code:org.metric_code,CURR_CD:'CNY',start_dt:start,end_dt:end,group:'data_dt,ORG_ID',ORG_ID:org.code});
    const peak=Math.max(1,Math.abs(org.before),Math.abs(org.after));
    const compare=[org.before,org.after].map((v,i)=>`<div class="rv-barline"><span>${esc(i?end:start)}</span>
      <div><i style="width:${Math.abs(v)/peak*100}%"></i></div><b>${fmt(v)}</b></div>`).join('');
    const change=rate(org.after,org.before);
    $('main').innerHTML=headline('机构存款 · 人民币',org.name,org.code+'　/　'+start+' 至 '+end)+`
      <div class="rv-impact"><span>较期初变动 · 元</span><strong>${delta(org.delta)}</strong><b>${pct(change)}</b></div>
      <div class="rv-bars">${compare}</div>
      ${facts([['同期全体变动',delta(org.overall)+' 元'],['可比机构',fmt(totalOf(data))+' 家'],
         ['变动绝对值排名',org.rank?'第 '+org.rank+' 位':'—']])}
      ${caution('机构范围及两期存款合计已核对。相同变动幅度并列排名。')}
      ${action('index.html#'+qs,'核对该机构逐日存款',org.name+' · '+start+' 至 '+end)}`;
  }

  function ops(issue) {
    const sel=data.selected,source=issue.downstream;
    const level=sel.priority+' · '+sel.category;
    if(issue.kind==='alert'){
      $('main').innerHTML=headline(level,issue.name,[issue.object_code,issue.category_label].filter(Boolean).join('　/　'))+
        `<div class="rv-impact"><span>异常天数</span><strong>${fmt(issue.anomaly_days)}</strong><b>天</b></div>`+
        facts([['最新数据日',issue.latest_dt],['层级',issue.layer],['业务域',issue.domain]])+
        caution(issue.detail)+caution(issue.date_summary||'')+
        action('alerts.html?alert='+encodeURIComponent(issue.id),'核对预警走势',issue.name);
      return;
    }
    const url='rules.html?kw='+encodeURIComponent(issue.id)+'&rule='+encodeURIComponent(issue.id);
    const failed=issue.kind==='fail';
    const rows=issue.last_checked_rows,bad=issue.last_violation_rows;
    const ratio=rows&&Number.isFinite(bad)?bad/rows:null;
    const n=source?.score;
    const diagram=`<div class="rv-flow">
      <div class="rv-gauge" style="--ratio:${Number.isFinite(ratio)?Math.min(100,100*ratio):0}%">
        <div><b>${Number.isFinite(ratio)?pct(ratio).replace('+',''):'—'}</b><small>异常行占比</small></div></div>
      <div class="rv-beam"><i></i><span>${esc(issue.column_name||'表级规则')}</span></div>
      <div class="rv-target"><small>${esc(issue.schema_name)}　/　来源表</small><b>${esc(source?.title||issue.table_name)}</b>
        <span>${esc(issue.table_name)}</span>
        ${source?`<a href="${esc(href('architect',state.batch,{item:sel.area,view:'detail'}))}">${n==null?'核对缺失映射':'追踪 '+fmt(n)+' 项关联指标'} →</a>`:'<span>本批未获取血缘结果</span>'}
      </div></div>`;
    $('main').innerHTML=headline(level,sel.title,issue.id+'　/　'+(issue.last_run_at||'未记录执行时间'))+
      (failed?diagram+facts([['异常行数',fmt(bad)],['扫描行数',fmt(rows)],['数据日期',issue.last_data_date]]):
        `<div class="rv-impact"><span>检核未能完成</span><strong>执行异常</strong></div>`+
        facts([['来源表',sel.area],['目标字段',issue.column_name],['数据日期',issue.last_data_date]]))+
      caution(issue.description||(failed?'按本批检核结果定位问题字段，需进一步核实下游是否使用该字段。':'本次没有有效的检核结论，请打开规则查看执行信息。'))+
      `<div class="rv-tools"><a href="${esc(href('ops',state.batch,{area:sel.area}))}">同表问题 →</a>${link(url,'打开检核明细',sel.title+' · '+sel.area)}</div>`;
  }
  function dependencies(src){
    const list=Object.entries(src.metrics);
    const url='lineage.html#node='+encodeURIComponent(src.table);
    const related=href('ops',state.batch,{area:src.table});
    $('main').innerHTML=headline('表级血缘 · 直接产出',src.name,src.table)+`
      <div class="rv-map-head"><b>${src.missing?'未找到血缘节点':fmt(list.length)+' 项关联指标'}</b>
      ${list.length?'<input type="search" id="rv-find" aria-label="检索下游指标" placeholder="指标名或编码">':''}</div>
      <div id="rv-graph"></div>
      <div class="rv-context"><a href="${esc(related)}">${fmt(src.rules.length)} 条关联规则 →</a>${esc(src.rules.slice(0,2).join('、'))}
      <small>表级依赖用于缩小排查范围。是否影响指标金额，还需核实字段加工逻辑。</small></div>
      ${action(src.missing?'catalog.html':url,src.missing?'核查目录':'展开完整血缘',src.name)}`;
    if(!list.length){
      $('graph').innerHTML=empty(src.missing?'未能匹配本表，请核对登记名称。':'本批没有找到直接产出的指标。');
      return;
    }
    const input=$('find');
    input.value=state.find||'';
    let offset=0;
    function render(){
      const q=input.value.trim().toLowerCase();
      const matches=q?list.filter(pair=>pair.join(' ').toLowerCase().includes(q)):list;
      const idx=matches.findIndex(([k])=>k===state.metric);
      if(idx>=0)offset=idx-idx%5;
      const chunk=matches.slice(offset,offset+5);
      const slots=chunk.length;
      if(!slots){$('graph').innerHTML=empty('没有匹配的下游指标');return;}
      const paths=chunk.map((_,i)=>{
        const y=(i+.5)*300/slots;
        const d=`M0 150 C 100 150, 95 ${y}, 200 ${y}`;
        return `<path d="${d}"/><path class="rv-current" style="animation-delay:-${i*.4}s" d="${d}"/>`;
      }).join('');
      $('graph').innerHTML=`<div class="rv-map">
        <div class="rv-map-source"><small>来源表</small><strong>${esc(src.name)}</strong></div>
        <svg viewBox="0 0 200 300" preserveAspectRatio="none" aria-hidden="true">${paths}</svg>
        <div class="rv-map-leaves">${chunk.map(([k,name])=>`<a href="${esc(toolHref('metrics.html?space=warehouse#status=all&kw='+encodeURIComponent(k)+'&code='+encodeURIComponent(k), (name||k)+' · '+src.name, {metric:k}))}" data-metric-link="${esc(k)}" aria-current="${k===state.metric}">
          <b>${esc(name||k)} ↗</b><small>${esc(k)}</small></a>`).join('')}</div></div>
          <div class="rv-map-pages"><span>${offset+1} – ${offset+slots} / ${matches.length}</span>
          <button data-leaf="-5" ${offset?'':'disabled'}>上一组</button>
          <button data-leaf="5" ${offset+5>=matches.length?'disabled':''}>下一组</button></div>`;
    }
    input.oninput=()=>{offset=0; state.metric='';state.find=input.value;save();render();};
    $('graph').onclick=e=>{
      const leaf=e.target.closest('[data-leaf]'),metric=e.target.closest('[data-metric-link]');
      if(leaf){offset+=+leaf.dataset.leaf;state.metric='';save();render();}
      if(metric){state.metric=metric.dataset.metricLink;save();}
    };
    render();
  }

  function renderDetail(){
    clearInterval(timer);timer=null;
    $('main').scrollTop=0;
    const current=data.selected;
    const buttons=$('controls');
    if(!current){
      let message=totalOf(data)?'没有符合当前筛选的条目':'本批没有需要核阅的项目';
      if(data.legacy) message='旧批次未保存完整清单，请在现场发起新巡检。';
      if(['queued','running'].includes(data.status)) message='智能体正在读取本批证据…';
      if(['failed','interrupted','blocked'].includes(data.status)) message='本批未能完成，请检查执行记录。';
      $('main').innerHTML=empty(message)+action('agent.html?space='+space+'&batch='+state.batch+'&role='+state.role,'查看批次记录');
      buttons.replaceChildren();return;
    }
    ({analyst,auditor:audit,ops,architect:dependencies})[state.role](data.detail);
    const i=data.rows.findIndex(r=>r.item===current.item);
    const canNext=data.page<data.pages||i<data.rows.length-1;
    buttons.innerHTML=`<div class="rv-step"><button data-step="-1" ${i||data.page>1?'':'disabled'} aria-label="上一项">←</button>
      <span>${(data.page-1)*20+i+1} / ${fmt(data.total)}</span><button data-step="1" aria-label="下一项" ${canNext?'':'disabled'}>→</button></div>
      ${current.mark==='read'?'<button data-change="pending">撤销已阅</button>':`<button class="rv-main-action" data-change="read" title="只记录本批核阅进度，不改变业务结果">${canNext?'已阅，下一项 →':'标记已阅'}</button>`}`;
  }
  function pick(item){
    Object.assign(state,{item,view:'detail',date:'',metric:'',find:''});
    group.dataset.screen='detail';
    refresh({keep:true});
  }
  function move(direction){
    const idx=data.rows.findIndex(r=>r.item===state.item);
    const next=data.rows[idx+direction];
    if(next)return pick(next.item);
    const page=data.page+direction;
    if(page>0 && page<=data.pages){
      Object.assign(state,{page,item:'',date:'',find:'',metric:''});
      refresh({last:direction<0});
    }
  }
  async function mark(keys,value,advance=false){
    if(!keys.length||writing||!state)return;
    writing=true;
    const stamp=ticket;
    try{
      await apiPost(endpoint()+'/marks?'+new URLSearchParams({space,role:state.role}),{items:keys,mark:value});
      if(ticket!==stamp)return;
      if(advance&&!state.mark){
        const i=data.rows.findIndex(r=>r.item===state.item);
        if(i<data.rows.length-1||data.page<data.pages){selected.clear();move(1);return;}
      }
      if(state.mark&&state.mark!==value){
        const next=data.rows.find(r=>!keys.includes(r.item)&&r.item!==state.item);
        Object.assign(state,{item:next?.item,date:'',metric:'',find:''});
      }
      refresh();
    }catch(err){toast(err.message);}
    finally{writing=false;}
  }
  $('query').oninput=()=>{
    clearTimeout(debounce);
    debounce=setTimeout(()=>updateFilter({q:$('query').value.trim()}),200);
  };
  group.addEventListener('change',e=>{
    const f=e.target;
    if(f.matches('#rv-category,#rv-priority,#rv-sort')) updateFilter({[f.id.slice(3)]:f.value});
    if(f.id==='rv-page')updateFilter({page:Math.max(1,Math.min(data.pages,parseInt(f.value,10)||1))});
    if(f.id==='rv-all'){
      for(const check of $('list').querySelectorAll('[data-check]')){
        check.checked=f.checked;
        if(f.checked)selected.add(check.dataset.check);else selected.delete(check.dataset.check);
      }
      renderRange();
    }else if(f.dataset.check){
      if(f.checked)selected.add(f.dataset.check);else selected.delete(f.dataset.check);
      renderRange();
    }
  });
  group.addEventListener('click',e=>{
    const btn=e.target.closest('button');
    if(!btn||!state||writing)return;
    const d=btn.dataset;
    if(d.reload!=null){refresh();return;}
    if(!data||group.getAttribute('aria-busy')==='true')return;
    if(btn.id==='rv-list-back'){group.dataset.screen='list';state.view='list';save();}
    if(btn.id==='rv-reset'){
      $('query').value='';
      updateFilter({q:'',area:'',category:'',priority:'',mark:'',sort:$('sort').options[0].value});
    }
    if(d.clearArea!=null) updateFilter({area:''});
    if(d.mark!=null) updateFilter({mark:d.mark});
    if(d.item)pick(d.item);
    if(d.step)move(+d.step);
    if(d.change)mark([state.item],d.change,d.change==='read');
    if(d.bulk)mark([...selected],d.bulk);
    if(d.page)updateFilter({page:data.page+Number(d.page)});
  });
  group.addEventListener('keydown',e=>{
    if(!state||!data?.selected||e.target.matches('input,select,textarea')||e.altKey||e.metaKey||e.ctrlKey)return;
    if(['ArrowUp','ArrowDown'].includes(e.key)){
      e.preventDefault();move(e.key==='ArrowUp'?-1:1);
    }
  });
  return {open,close,sync,href};
};
