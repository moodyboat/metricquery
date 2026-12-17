/* The entry point mounts a single product. All routes, search links, requests and
   saved selections carry the same product, including when both are open in tabs. */
(() => {
  'use strict';
  const {apiGet, apiPost, esc, home, space, warehouse:tech, toast} = Platform;
  const $ = id => document.getElementById(id);
  const attrs = value => esc(String(value ?? ''));
  const n = v => {
    const num=typeof v==='string'&&v.trim()!==''?Number(v):v;
    return Number.isFinite(num)?num.toLocaleString('zh-CN',{maximumFractionDigits:2}):'—';
  };
  const signed = v => (v>0?'+':'')+n(v);
  const pct = v => Number.isFinite(v) ? (v>0?'+':'')+(100*v).toFixed(2)+'%' : '—';
  const md = v => v?.slice(5,10).replace('-','.') || '—';
  const rate = (v,base) => base && Number.isFinite(v) ? (v-base)/Math.abs(base) : null;
  const paths = {
    arrow:'M5 12h14m-5-5 5 5-5 5', send:'M12 20V4m-7 7 7-7 7 7', add:'M12 5v14M5 12h14',
    next:'m9 6 6 6-6 6', down:'m6 9 6 6 6-6', close:'m6 6 12 12M18 6 6 18',
    search:'M17 17l5 5M19 11a8 8 0 1 1-16 0 8 8 0 0 1 16 0',
    pause:'M7 5v14M17 5v14',play:'M6 4v16l13-8Z', full:'M4 9V4h5m6 0h5v5M4 15v5h5m6 0h5v-5',
    star:'M10 3Q11 11 19 12Q11 13 10 21Q9 13 1 12Q9 11 10 3ZM19 1v6M16 4h6',
    reload:'M20 10a8 8 0 1 0-2 8M20 4v6h-6',
    wave:'M2 15h4l4-11 4 16 3-9 2 4h3',
    cube:'m12 2 9 5v10l-9 5-9-5V7l9-5ZM3 7l9 5 9-5m-9 5v10M7.5 4.5l9 5',
    copy:'M9 9h11v12H9zM15 6V3H4v12h2', save:'M6 3h12v18l-6-5-6 5Z',
    history:'M4 10a8 8 0 1 1 1 7M4 4v6h6m2-3v5l3 2',
    dots:'M4 12h.1M12 12h.1M20 12h.1',
  };
  const ico = k => '<svg class="glyph" viewBox="0 0 24 24" aria-hidden="true">'+(paths[k]?'<path d="'+paths[k]+'"/>':'<use href="icons.svg#'+k+'"/>')+'</svg>';
  const people = tech ? {
    ops:['自动运维官','质量巡查与异常定位','检核结果','#58efd4'],
    architect:['数仓架构师','血缘追踪与影响分析','影响范围','#86adff']
  } : {
    analyst:['问数分析师','趋势对比与维度拆解','机构变动','#59dfff'],
    auditor:['业财审计官','业务指标与财务核验','对账差异','#b6a3ff']
  };
  const roles=Object.keys(people);
  const product=tech ? '资产治理与管理' : '资产分析与应用';
  const nav={home:'智能空间', explore:tech?'资产地图':'指标探索', agents:'智能体', ...(tech?{yuanqi:'源启中台'}:{}), studio:tech?'治理任务':'应用工坊', tools:tech?'管理工具':'应用中心'};
  const examples=tech ? [
    ['全流程委托','all'],['自动建模','model'],['采集业务库','pg'],['开发数据接口','service']
  ] : [
    ['对比存贷款趋势','ask','对比存款余额和贷款余额近 30 天人民币走势'],['分析信贷还款','ask','按机构比较信贷已还本金，哪家最高？给出合同数、签约本金、入账还款笔数和冲正笔数，再核对总体金额。'],['创建分析应用','studio']
  ];
  const status={complete:'已完成',attention:'待核查',failed:'执行失败',running:'执行中',queued:'等待执行',blocked:'上游无结果',interrupted:'已中断',skipped:'已跳过'};
  const stage=$('surface'), stream=document.querySelector('[data-inspections]');
  let run, feed, issue, page, generation=0, role='auto', session='', sending=false;
  const help = (msg,again='') => `<p class="feedback" role="status">${attrs(msg)} ${again?'<button class="quiet" data-retry>'+again+'</button>':''}</p>`;
  const lens = k => people[k] ? people[k][0] : '智能调度';
  const agentURL='agent.html?space='+space;
  function seal(k){
    const second=k===roles[1];
    const shape=tech?(second?'M0-19 17-9V10L0 19-17 9V-9Z':'M0-20 19 0 0 20-19 0Z') :
      (second?'M0-21Q0-4 19 0Q0 4 0 21Q0 4-19 0Q0-4 0-21Z':'M-18 0C-18-26 18-26 18 0S-18 26-18 0Z');
    return `<svg class="seal sc-sigil" aria-hidden="true" viewBox="-28 -28 56 56" style="color:${people[k][3]}">${Array.from({length:19},(_,i)=>`<path d="${shape}" transform="rotate(${i*9}) scale(${1-i*.012} ${.38+.54*Math.sin(i*.21)})" stroke-opacity="${.37+i*.029}"/>`).join('')}</svg>`;
  }
  const review=createInspectionReview({roles,fmt:n,pct,md,delta:signed,rate,sigil:seal,arrow:ico('arrow'),play:ico('play'),pause:ico('pause')});
  const reviewLink=(key,batch=run?.id)=>batch?review.href(key,batch):'#agents';
  const selectRole=()=>`<label class="mode">${ico('star')}<span>${lens(role)}</span>${ico('down')}<select aria-label="选择智能体">${['auto',...roles].map(k=>`<option value="${k}" ${k===role?'selected':''}>${lens(k)}</option>`).join('')}</select></label>`;
  const composer=(value='')=>`<form class="composer">
    <textarea rows="2" required aria-label="委托智能体" maxlength="1600" placeholder="${tech?'描述治理任务，或输入表名、字段和质量问题…':'输入你的问题，或添加指标开始分析…'}">${attrs(value)}</textarea>
    <div>${selectRole()}<button type="button" class="reference" data-reference>${ico('add')}${tech?'选择资产':'添加指标'}</button>
    <button aria-label="发送任务" type="submit" class="send">${ico('send')}</button></div>
  </form>`;
  function setup(){
    document.title=product+' · 源启';
    $('line-name').textContent=product;$('home').href=home;
    if(location.pathname.startsWith('/metricquery/')){
      const mark=$('home').querySelector('img');
      mark.src='/i18n-img/zh-CN/nav_logo.png';
      mark.alt='源启';mark.width=82;mark.height=32;
      $('home').querySelector('b').remove();
      const portal=document.createElement('a');
      portal.className='portal-return';
      portal.href='/portal/';
      portal.textContent='中台门户';
      $('search').before(portal);
    }
    $('destinations').innerHTML=Object.entries(nav).map(([id,title])=>`<a href="#${id}" data-nav="${id}">${title}</a>`).join('');
    $('search').innerHTML=ico('search')+'<kbd>'+(/Mac/.test(navigator.platform)?'⌘':'Ctrl+')+'K</kbd>';
    $('search').onclick=()=>Platform.openCommandPalette();
    $('motion').innerHTML=ico('pause')+ico('play');
    $('full').innerHTML=ico('full');
    $('full').onclick=async()=>{try{if(document.fullscreenElement) await document.exitFullscreen();else await document.documentElement.requestFullscreen()}catch{toast('当前浏览器不支持全屏')}};
    $('identity').innerHTML='<span class="signal"><i></i><i></i><i></i><i></i><i></i></span>'+ (tech?'源启治理智能体':'源启分析智能体');
    $('question').textContent=tech?'想检查哪些资产？':'想探索什么数据？';
    $('launch').innerHTML=composer();
    $('starters').innerHTML=examples.map(([name,action,value],i)=>`<button data-go="${action}" data-value="${attrs(value)}">${ico((tech?['star','lineage','rules','add']:['index','mindmap','add'])[i])}${name}</button>`).join('');
    if(tech){
      $('starters').insertAdjacentHTML('afterend','<a class="pipeline-link" href="#yuanqi?dataset=lending">'+ico('star')+'源启中台 <span>本体　指标　采集　调度　数据服务</span>'+ico('arrow')+'</a>');
    }
    if(location.pathname.startsWith('/metricquery/')){
      document.querySelector('.pulse').insertAdjacentHTML('beforebegin','<a href="#watch" id="watch-brief">读取自动巡检…</a>');
    }
    $('rescan').onclick=()=>{if(issue)stream.dispatchEvent(new Event('refresh-inspection'));else{ $('rescan').disabled=true;stream.dispatchEvent(new Event('start-inspection')); }};
    // The directory is generated by navigation.py. Only mount visible entries in this product.
    const directory=$('app-rail');
    const labels={reports:tech?'治理报告':'经营报告',agent:'智能体执行记录'};
    const entries=new Map();
    for(const a of directory.querySelectorAll('a[data-product]')){
      if(![space,'shared'].includes(a.dataset.product))continue;
      const key=a.getAttribute('href').split('.')[0];
      if(key==='portal')continue;
      const title=labels[key]||a.querySelector('.nav-label')?.textContent||a.textContent;
      entries.set(key,`<a href="${key}.html${tech && a.dataset.product==='shared'?'?space=warehouse':''}">${ico(key)}<span>${attrs(title)}</span>${ico('next')}</a>`);
    }
    $('tools').querySelector('h1').textContent=nav.tools;
    directory.innerHTML=[...entries.values()].join('');
  }
  const summary = step => {
    if(!step)return '尚无执行记录';
    if(!['attention','complete'].includes(step.status))return step.summary||step.task;
    const o=step.observations;
    if(step.role==='analyst' && o?.start && o?.date)return md(o.start)+' – '+md(o.date)+'　'+step.summary;
    if(step.role==='ops' && o)return `检核 ${n(o.total)} 条规则，${n(o.failed)} 条未通过`+(o.errors?'，执行异常 '+o.errors+' 条':'');
    if(step.role==='architect' && step.sources) return `追踪 ${step.sources.length} 张表，关联 ${step.metrics?.length||0} 项指标`+(step.unmapped?'，'+step.unmapped+' 张缺少血缘':'');
    if(step.role==='auditor'&&o)return `可比 ${n(o.comparable)} 项，${n(o.issues)} 项差异`+(o.total>o.comparable?'，'+(o.total-o.comparable)+' 项无结果':'');
    return step.summary||step.task;
  };
  function crew(){
    const busy=feed?.history[0]?.status==='running';
    $('rescan').disabled=!!busy;
    $('rescan').innerHTML=ico('reload')+(issue?'重试':busy?'巡检中':'运行巡检');
    $('last-run').textContent=issue?'巡检不可用':run?'最近巡检　'+run.started_at.slice(5,16).replace('T',' '):feed?'尚无巡检记录':'正在读取…';
    const html=roles.map(k=>{
      const step=run?.steps.find(s=>s.role===k);
      const [name,scope,label,accent]=people[k];
      const state=step?.attention && step.status==='complete'?'attention':step?.status;
      return `<article class="pilot" style="--tone:${accent}">
        <button class="face" data-role="${k}" aria-label="委托${name}">${seal(k)}</button>
        <div class="pilot-main"><h3><button data-role="${k}">${name}</button>${step?`<small data-state="${state}">${status[state]||'未知状态'}</small>`:''}</h3>
        <p>${attrs(issue||(!feed?scope:summary(step)))}</p></div>
        <a class="jump" href="${step?.item_count?reviewLink(k):'#agents?role='+k}">${step?.item_count?label:'查看详情'}${ico('arrow')}</a>
      </article>`;
    }).join('');
    $('crew').innerHTML=html;
  }
  stream.addEventListener('inspection-change',e=>{
    issue=e.detail.error; feed=e.detail.data;run=feed?.current;
    crew();
    if(page==='review'){review.sync(run);if(!run&&!location.hash.includes('batch='))$('rv-main').innerHTML=help(issue||'尚无巡检记录')}
    if(page==='agents')agents();
  });
  function title(heading,extra=''){
    return `<div class="strip lead"><h1>${attrs(heading)}</h1>${extra}</div>`;
  }
  function agents(){
    stage.innerHTML=title('智能体',`<a class="quiet" href="${agentURL}">${ico('history')}执行记录</a>`)+
      '<div class="agents">'+roles.map(k=>{
        const [name,scope,label,tone]=people[k],s=run?.steps.find(x=>x.role===k);
        return `<section class="profile glass" style="--tone:${tone}"><div class="portrait">${seal(k)}<div><h2>${name}</h2><p>${scope}</p></div></div>
          <div class="outcome"><small>${attrs(s?.source||'最近巡检')}</small><h3>${attrs(issue||summary(s))}</h3>
          ${(s?.evidence||[]).map(v=>`<p>${attrs(v)}</p>`).join('')}</div>
          <footer><button class="prime" data-role="${k}">委托任务 ${ico('arrow')}</button>${s?.item_count?`<a class="quiet" href="${reviewLink(k)}">${label} ${s.item_count}</a>`:''}</footer></section>`;
      }).join('')+'</div><div id="sessions"></div>';
    recent();
  }
  async function recent(){
    const el=$('sessions');
    try{
      const items=await apiGet('agent/sessions?space='+space);
      el.innerHTML='<h2>最近对话</h2>'+(items.length?items.map(s=>`<button class="entry" data-session="${attrs(s.id)}">${ico('history')}<span>${attrs(s.title)}</span><time>${attrs(s.updated_at?.slice(0,16).replace('T',' '))}</time>${ico('next')}</button>`).join(''):help('暂无对话'));
    }catch(e){el.innerHTML=help(e.message,'重试')}
  }
  let observer, chart, contextKeys=[];
  function clearGraphic(){
    observer?.disconnect();chart?.dispose();observer=chart=null;
  }
  function showEvidence(objects,entries,href,query){
    clearGraphic();
    const pane=$('evidence');
    contextKeys=objects;
    $('session-context').innerHTML='<button type="button" data-detach>沿用这 '+objects.length+(tech?' 张表':' 项指标')+ico('close')+'</button>';
    stage.classList.add('split');
    pane.hidden=false;
    pane.innerHTML=`<div class="strip"><h2>${tech?'资产依赖':'指标对比'}</h2>
      <a class="prime promote" href="${attrs(href)}">${ico('add')}${tech?'创建治理任务':'创建分析应用'}</a></div>
      <div id="visual"></div><a class="quiet more" href="#explore?${attrs(query)}">${tech?'追踪更多关系':'继续探索指标'}${ico('arrow')}</a>`;
    const plot=$('visual');
    if(tech){
      const lane=(title,links)=>`<section><small>${title}　${links.length}</small><div>${links.map(k=>`<a href="lineage.html#node=${encodeURIComponent(k)}" class="flow-item" title="${attrs(k)}">${attrs(k)}</a>`).join('')||help('未查到记录')}</div></section>`;
      plot.innerHTML=entries.map(r=>`<div class="weave">${lane('上游来源',r.upstream)}
        <div class="source">${seal('architect')}<b>${attrs(r.name)}</b><small>${attrs(r.focus_id)}</small></div>
        ${lane('下游引用',r.downstream)}</div>${r.truncated?help('当前只展示已返回的部分关系'):''}`).join('');
      return;
    }
    const colors=['#62d8ff','#b49aff','#68f0bc','#efbf81','#89a8ff','#ff90b4'];
    const parallel=entries.every(r=>r.metric.unit===entries[0].metric.unit&&r.currency_applied===entries[0].currency_applied&&r.group===entries[0].group&&JSON.stringify(r.keys)===JSON.stringify(entries[0].keys));
    const series=entries.map((r,i)=>{
      const v=r.series[r.metric.code];
      return {name:r.metric.name,data:v.map(x=>x===null?null:Number(x)),type:r.group==='data_dt'?'line':'bar',
        color:colors[i%colors.length],symbolSize:6,showSymbol:v.length<=8,lineStyle:{width:2.5},
        areaStyle:{color:{type:'linear',x:0,y:0,x2:0,y2:1,colorStops:[{offset:0,color:colors[i%colors.length]+'4a'},{offset:1,color:colors[i%colors.length]+'00'}]}}};
    });
    plot.innerHTML='<div class="legend">'+entries.map((r,i)=>{
      const s=series[i];
      return `<button style="--series:${s.color}" data-line="${i}" aria-pressed="${parallel||i===0}">
        <small>${attrs(s.name)}　${attrs(r.metric.unit||'')}</small>
        ${r.group==='data_dt'?`<b>${n(s.data.at(-1))}</b>`:`<b>${n(s.data.length)} 组</b>`}
        <small>${attrs(r.currency_applied)}　${md(r.start_dt)} — ${md(r.end_dt)}</small></button>`;
    }).join('')+'</div><div id="graphs"></div><small>'+(parallel?'点击指标可单独查看，再点一次恢复全部。':'单位、日期或维度不同，点击指标分别查看。')+'</small>';
    const el=$('graphs');
    el.innerHTML='<small class="loading-graph">正在加载趋势图…</small>';
    Platform.ensureECharts().then(ec=>{
      if(!$('graphs')||el!==$('graphs'))return;
      el.replaceChildren();chart=ec.init(el);observer=new ResizeObserver(()=>chart?.resize());observer.observe(el);
      let selected=parallel?-1:0;
      function draw(){
        const d=entries[Math.max(0,selected)];
        plot.querySelectorAll('[data-line]').forEach((b,i)=>b.setAttribute('aria-pressed',selected===-1||selected===i));
        Platform.setChartOption(chart,{
          animationDuration:450,tooltip:{trigger:'axis',renderMode:'richText'},
          grid:{left:8,right:20,top:32,bottom:14,containLabel:true},
          xAxis:{type:'category',boundaryGap:d.group!=='data_dt',data:d.group==='data_dt'?d.keys.map(md):d.keys,axisTick:{show:false}},
          yAxis:{type:'value',scale:true,splitLine:{lineStyle:{type:'dashed'}}},
          series:selected===-1?series:[series[selected]],
        },true);
      }
      plot.querySelectorAll('[data-line]').forEach((b,i)=>b.onclick=()=>{selected=parallel&&selected===i?-1:i;draw()});
      draw();
    }).catch(()=>{el.innerHTML=help('图表加载失败，请刷新后重试')});
  }
  function servicePanel(dataset,api,day){
    const el=document.createElement('section');
    el.className='yq-service';
    const endpoint='agent/yuanqi/services/'+encodeURIComponent(dataset)+'/'+encodeURIComponent(api.api_id);
    el.innerHTML=`<div><b>${attrs(api.api_name)}</b> <small>${attrs(api.api_version)} 草稿${api.audit_id?'　·　回执 #'+attrs(api.audit_id):''}</small>
      <code>GET　${attrs(api.api_id)}</code></div>
      <form><label>业务日期<input aria-label="业务日期" type="date" required value="${attrs(day||'')}"></label>
      <button class="quiet" type="submit">试调接口 ${ico('play')}</button></form>
      <output aria-live="polite"></output>
      <details><summary>请求地址与返回数据</summary><pre></pre></details>`;
    const form=el.querySelector('form'),date=form.querySelector('input'),button=form.querySelector('button');
    const display=row=>{
      const parts=[row.biz_date];
      if(row.n!=null)parts.push(n(row.n)+' 笔');
      if(row.amount!=null)parts.push(Number(row.amount).toLocaleString('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:4})+' 元');
      el.querySelector('output').textContent=parts.join('　·　');
      const address=new URL('../api/'+endpoint+'?biz_date='+encodeURIComponent(row.biz_date),location.href);
      el.querySelector('pre').textContent='GET '+address.pathname+address.search+'\n\n'+JSON.stringify(row,null,2)+(api.sql?'\n\n'+api.sql:'');
      el.querySelector('details').hidden=false;
    };
    const reset=()=>{el.querySelector('details').hidden=true;el.querySelector('output').textContent=''};
    date.oninput=reset;
    if(api.record)display(api.record);else reset();
    form.onsubmit=async ev=>{
      ev.preventDefault();reset();button.disabled=date.disabled=true;
      try{display(await apiGet(endpoint+'?biz_date='+encodeURIComponent(date.value)))}
      catch(error){el.querySelector('output').textContent=error.message}
      finally{button.disabled=date.disabled=false}
    };
    return el;
  }
  const pgRequest="请在 HU 采集 PostgreSQL 业务库 hu_business 的贷款合同和还款流水，一次性配置源启集成、开发、STG 和 ODS，立即执行并逐行核验，成功后自动配置每天北京时间 02:00 的调度。给出分层规范、表名、实测行数和调度回执。";
  function requestService(dataset){
    const name=dataset==='deposit'?'存款':'贷款';
    const code=dataset==='deposit'?'deposit':'loan';
    role=dataset==='model'?'architect':'ops';
    if(page!=='home'){history.pushState(null,'','#home');route()}
    $('launch').querySelector('.mode').outerHTML=selectRole();
    const input=$('launch').querySelector('textarea');
    input.value=dataset==='all'?'接管 HU 的 PostgreSQL 信贷业务库。一次完成合同与还款的采集和 STG、ODS 加工，立即跑批并启用每日 02:00 调度。再用企业本体技能建模、梳理指标，开发或复用还款本金与笔数接口 mq_lending_repayment_day，按最新还款日试调对账。列出凭据编号和待处理项，任一步失败停下。':dataset==='model'?'请用 enterprise-ontology 为 PG 信贷业务库自动建模并落库，梳理合同、还款、机构和指标体系，核对关系、冲正和本金口径。只报告已验证的结论和模型版本。':dataset==='lending'?pgRequest:dataset==='repayment'?'在源启 API 工厂开发一个按业务日期查询 PostgreSQL 信贷已入账还款本金合计和笔数的 GET 接口，编号 mq_lending_repayment_day，入参 biz_date，排除冲正。试调最新可用日期并对账，返回实例和回执。':`请在源启数据服务平台开发一个按业务日期查询${name}余额和笔数的 GET 接口，编号 mq_${code}_day_query，参数 biz_date。保存到 API 工厂，试调最新一天并对账，不发布。`;
    input.focus();input.setSelectionRange(0,0);
  }


  function modelPanel(model,audit){
    const el=document.createElement('section'),d=model.definition,e=model.evidence;
    el.className='pg-receipt semantic';
    el.innerHTML=`<header><div><small>信贷本体　/　V${model.version}　·　${audit?'回执 #'+audit:'已登记'}</small>
    <h3>合同与还款　<span>${attrs(d.relation.cardinality)}</span></h3></div>
    <small>DSMP #${e.instance_id}　·　${e.matched} / ${e.payments} 笔关联成功</small></header>
    <div class="sem-link">${d.objects.map(o=>`<article><b>${attrs(o.name)}</b><small>${attrs(o.table)}</small>
      <code>${attrs(o.key)}</code></article>`).join('<span>contract_id<br>1　⟶　N</span>')}</div>
    <p>本批 ${e.contracts} 份合同，每份最多 ${e.max_payments} 笔还款。冲正 ${e.reversed_count} 笔，已从入账金额中排除。</p>
    <div class="sem-metrics">${d.metrics.map(m=>`<div><small>${attrs(m.name)}</small><strong>${n(e[m.code])}</strong> ${attrs(m.unit)}</div>`).join('')}</div>
    <details><summary>字段字典与计算口径</summary>${d.objects.map(o=>`<h4>${attrs(o.name)}　·　${attrs(o.ods)}</h4>
      ${o.fields.map(f=>`<div class="sem-row"><code>${attrs(f.field)}${f.pk?' · PK':''}</code><span>${attrs(f.type)}</span><span>${attrs(f.label)}</span></div>`).join('')}`).join('')}
      ${d.metrics.map(m=>`<p>${attrs(m.name)}　·　${attrs(m.source)}<br><code>${attrs(m.formula)}</code></p>`).join('')}</details>
      <footer><span>模型摘要　${attrs(model.fingerprint.slice(0,16))}</span><button class="quiet" data-go="repayment">开发还款接口 ${ico('arrow')}</button></footer>`;
    return el;
  }
  function lendingChart(report){
    const el=document.createElement('section');
    el.className='pg-receipt lending-chart';
    const org=report.group==='org', rows=report.rows.slice().sort((a,b)=>org?Number(b.paid_amount)-Number(a.paid_amount):String(a.dimension).localeCompare(String(b.dimension)));
    const max=Math.max(1,...rows.map(v=>Number(v.paid_amount)));
    el.innerHTML=`<header><h3>${org?'各机构已还本金':'每日已还本金'}</h3><small>人民币元　·　${attrs(report.start)} — ${attrs(report.end)}</small></header>
      <div class="pay-bars">${rows.map(r=>`<div><span>${attrs(r.dimension)}</span><div><i style="width:${100*Number(r.paid_amount)/max}%"></i></div><b>${n(r.paid_amount)}</b></div>`).join('')}</div>
      <small>${attrs(report.basis)}　·　指标版本 V${report.version}</small>`;
    return el;
  }
  function pgReceipt(run,nextAt,ids){
    const el=document.createElement('section');
    el.className='pg-receipt';
    el.innerHTML=`<header><div><small>POSTGRESQL　/　HU 合成信贷数据</small><h3>批次核验通过　<span>DSMP #${attrs(String(run.instance_id))}</span></h3></div>
      <div><small>下次调度　北京时间</small><strong>${nextAt?clockText(nextAt):'未确认'}</strong></div></header>
      <div class="pg-tables">${run.tables.map(t=>`<article><strong>${t.key==='payment_id'?'还款流水':'贷款合同'}</strong>
        <div class="pg-flow">${[['源表',t.source_rows],['STG',t.stg_rows],['ODS',t.ods_rows]].map(([label,count])=>`<div><small>${label}</small><b>${count}</b></div>`).join(ico('arrow'))}</div>
        <small>ODS 本批变更 ${t.changed_rows} 行　·　${attrs(t.key)}</small></article>`).join('')}</div>
      <details><summary>查看 STG 与 ODS 规范</summary>
      <p>STG 逐批保留原始快照，批次号和源主键联合唯一。ODS 按业务主键保留当前值，同键变更需有更晚的更新时间。缺行或逐行比对失败时整批回滚。</p>
      ${run.tables.map(t=>`<p>${attrs(t.source)} → ${attrs(t.target)} → ${attrs(t.ods)}</p>`).join('')}</details>
      <footer><span>${ids?'采集 #'+ids.audit_id+'　定时 #'+ids.schedule_audit_id:'最近核验批次'}　·　${clockText(run.loaded_at)}</span>
      <a href="#watch">自动值守 ${ico('arrow')}</a></footer>`;
    return el;
  }

  function renderTurn(message){
    const log=$('messages');
    if(message.role==='user'){
      const q=document.createElement('div');q.className='utterance';q.textContent=message.content;log.append(q);return;
    }
    const rawEntries=(message.tools||[]).filter(t=>t.ok).map(t=>t.result).filter(r=>tech?r?.focus_id&&r?.upstream&&r?.downstream:r?.metric?.code&&r?.keys?.length&&r?.series?.[r.metric.code]?.length===r.keys.length);
    const byKey=new Map(rawEntries.map(r=>[tech?r.focus_id:r.metric.code,r]));
    const picks=message.page_context?.selection?.filter(key=>byKey.has(key));
    const objects=picks?.length?picks:Array.from(byKey.keys());
    const entries=objects.map(key=>byKey.get(key));
    const answer=Platform.renderAgentMessage({...message,visuals:objects.length?[]:message.visuals,answer:message.answer??message.content},{onSuggest:q=>{contextKeys=[];$('session-context').replaceChildren();send(q)}});
    const k=message.persona?.id;
    const tools=answer.querySelector('.ag-tools-box'),plan=answer.querySelector('.ag-plan-box');
    if(tools&&plan){
      plan.append(tools);
      const info=plan.querySelector('summary');
      const count=message.tools.filter(t=>t.ok).length;
      info.innerHTML='<span>执行依据</span><span>'+count+' / '+message.tools.length+' 项成功　⌄</span>';
    }
    const action=answer.querySelector('.ag-act-btn[data-exec-idx]');
    if(action&&message.actions?.[+action.dataset.execIdx]?.action==='save_to_kb')action.textContent='保存到知识库';
    if(people[k]){
      const head=answer.querySelector('.ag-persona-bar');
      head.innerHTML=seal(k)+'<b>'+lens(k)+'</b><small>'+(message.mode==='deepseek_harness'?'DeepSeek Harness':message.mode==='llm_bridge'?'历史模型回答':message.mode?'本地工具':'')+'</small>';
    }
    if(objects.length){
      const query=new URLSearchParams();
      for(const key of objects)query.append('asset',key);
      if(!tech)query.set('days',Math.round((Date.parse(entries[0].end_dt)-Date.parse(entries[0].start_dt))/86400000)+1);
      const reveal=()=>showEvidence(objects,entries,'#new?'+query,query.toString());
      const restore=document.createElement('button');restore.className='quiet restore';
      restore.innerHTML=ico(tech?'lineage':'index')+'查看本次结果';restore.onclick=reveal;
      answer.append(restore);reveal();
    }
    if(!tech){
      const r=(message.tools||[]).find(t=>t.ok&&t.tool==='lending_analysis'&&t.result?.verified&&t.result.group!=='total');
      if(r)answer.prepend(lendingChart(r.result));
    }
    if(tech){
      const mod=(message.tools||[]).find(t=>t.ok&&t.tool==='yuanqi_pg_model'&&t.result?.model?.valid)?.result;
      if(mod)answer.prepend(modelPanel(mod.model,mod.audit_id));
      const pg=(message.tools||[]).find(t=>t.ok&&t.tool==='yuanqi_pg_sync'&&t.result?.execution_confirmed)?.result;
      if(pg)answer.prepend(pgReceipt(pg.last_run,pg.timer?.next_at,pg));
      const apis=new Map();
      for(const t of message.tools||[]){
        const v=t.result;
        if(!t.ok||!['yuanqi_build_api','yuanqi_call_api'].includes(t.tool)||!v?.verified||!v.record)continue;
        const previous=apis.get(v.api_id);
        apis.set(v.api_id,{...previous,...v});
      }
      for(const api of apis.values())answer.append(servicePanel(api.dataset,api,api.record.biz_date));
    }
    log.append(answer);
  }
  async function conversation(id){
    session=id||'';
    stage.innerHTML=title('智能体对话','<a class="quiet" href="#home">'+ico('add')+'新任务</a>')+'<div class="conversation"><div class="dialogue"><div id="messages"></div><div id="session-context"></div>'+composer()+'</div><article id="evidence" class="glass" hidden></article></div>';
    if(!id)return;
    const token=generation;
    try{
      const list=await apiGet('agent/sessions?space='+space);
      if(!list.some(s=>s.id===id)) throw Error('当前空间没有这段对话');
      const msgs=await apiGet('agent/sessions/'+encodeURIComponent(id));
      if(token===generation){msgs.forEach(renderTurn);if(msgs.length>2)$('messages').lastElementChild?.scrollIntoView({block:'nearest'})}
    }catch(e){if(token===generation)$('messages').innerHTML=help(e.message)}
  }
  async function send(q){
    if(!q.trim()||sending)return;
    if(page!=='chat'){
      history.pushState(null,'','#chat');route();
    }
    if(!tech)Platform.ensureECharts().catch(()=>{});
    const token=generation, log=$('messages');
    const field=stage.querySelector('textarea');
    field.value='';field.disabled=true;sending=true;
    renderTurn({role:'user',content:q});
    const wait=document.createElement('div');wait.className='pending';
    wait.textContent=lens(role)+'正在处理任务…';log.append(wait);
    wait.scrollIntoView({block:'nearest'});
    try{
      const result=await apiPost('agent/chat',{message:q,session_id:session,persona:role,page_context:{space,page:'portal',page_label:product,selection:contextKeys}});
      if(generation!==token)return;
      session=result.session_id;
      history.replaceState(null,'','#chat?id='+encodeURIComponent(session));
      renderTurn(result);
      if(stage.classList.contains('split') && window.innerWidth>1000){
        if(log.children.length<=3) {log.scrollTop=0;window.scrollTo(0,0)}
        else log.lastElementChild.scrollIntoView({block:'start'});
      } else if(log.children.length>2) log.lastElementChild.scrollIntoView({block:'nearest'});
    }catch(e){if(generation===token){field.value=q;wait.insertAdjacentHTML('afterend',help(e.message))}}
    finally{wait.remove();field.disabled=false;if(generation===token){sending=false;field.focus({preventScroll:true})}}
  }
  const storeKey='yuanqi.'+space+'.work';
  const saved=()=>JSON.parse(localStorage.getItem(storeKey)||'[]');
  const unitName=tech?'任务':'应用';
  let selection=[], days=30, version=0, timer, activeQuery='', epoch=0;
  const normalize = m => tech ? {id:m.id,name:m.cn||m.name,sub:m.id} :
    {id:m.metric_code,name:m.metric_name||m.metric_code,sub:[m.lvl1_type,m.lvl2_type].filter(Boolean).join(' / '),raw:m};
  async function sources(q){
    const rows=await apiGet(tech?'lineage/nodes?node_type=table&limit=60&kw='+encodeURIComponent(q):'catalog');
    return rows.map(normalize).filter(m=>tech||[m.name,m.sub,m.id].join(' ').toLowerCase().includes(q.toLowerCase()));
  }
  const hit=(m,action)=>`<button class="hit" data-${action}="${attrs(m.id)}" aria-pressed="${selection.some(s=>s.id===m.id)}">
    ${ico(tech?'cube':'index')}<span><b>${attrs(m.name)}</b><small>${attrs(m.sub)}</small></span>${ico(action==='choose'?'add':'next')}</button>`;
  const searchInput=(id)=>`<label class="finder">${ico('search')}<input type="search" id="${id}" placeholder="${tech?'搜索表名或中文名':'搜索业务指标'}" aria-label="搜索${tech?'资产':'指标'}"></label>`;
  function picker(select){
    const el=$('picker');
    el.innerHTML=`<div class="strip"><h2>${tech?'选择数据表':'选择业务指标'}</h2><button class="quiet" aria-label="关闭" id="dismiss">${ico('close')}</button></div>${searchInput('find')}<div id="choices"></div>`;
    el.showModal();
    $('dismiss').onclick=()=>el.close();
    $('find').focus();
    let ticket=0;
    async function lookup(){
      const token=++ticket, node=$('choices');
      node.innerHTML=help('正在搜索…');
      try{
        const list=await sources($('find').value.trim());
        if(token!==ticket)return;
        node.innerHTML=list.map(m=>hit(m,'choose')).join('')||help('没有匹配的结果');
        node.onclick=e=>{
          const b=e.target.closest('[data-choose]');if(!b)return;
          el.close();select(list.find(m=>m.id===b.dataset.choose));
        };
      }catch(e){if(token===ticket)node.innerHTML=help(e.message)}
    }
    $('find').oninput=()=>{clearTimeout(timer);timer=setTimeout(lookup,210)};
    lookup();
  }
  async function explore(params,creating){
    const token=generation;
    const key=params.get('id'), id=params.get('asset');
    let work;
    if(key)work=saved().find(m=>m.id===key);
    if(key&&!work){stage.innerHTML=help('这份配置在当前浏览器中不可用');return}
    days=work?.days||([7,30,90].includes(Number(params.get('days')))?Number(params.get('days')):30);
    activeQuery=work?.prompt||'';
    selection=[];version++;
    stage.innerHTML=title(work?.name||(creating?'新建'+unitName:nav.explore),
      `<button class="quiet" data-add>${ico('add')}${tech?'加入资产':'对比指标'}</button><button class="prime" data-save>${ico('save')}保存为${unitName}</button>`)+
      `<div class="workspace"><aside class="glass shelf"><h3>${tech?'数据表':'可分析指标'}</h3>${searchInput('filter')}<div id="library"></div></aside>
      <article class="glass bench"><div id="chosen"></div><div id="results">${help('正在读取…')}</div>
      <div id="handover" hidden><div class="strip"><h3>${seal(tech?'architect':'analyst')}${tech?'数仓架构师':'问数分析师'}</h3><small>随${unitName}保存</small></div>
      <form id="delegate"><input aria-label="智能体任务" maxlength="400" placeholder="${tech?'为这些资产补充排查要求':'想进一步了解什么？'}"><button class="quiet">委托分析${ico('arrow')}</button></form>
      <div id="delivery"></div></div></article></div>`;
    const lib=$('library');
    $('delegate').querySelector('input').value=activeQuery;
    $('delegate').oninput=e=>{activeQuery=e.target.value};
    $('delegate').onsubmit=e=>{e.preventDefault();executeAgent()};
    let matches=[];
    async function browse(){
      const t=++epoch;
      lib.innerHTML=help('正在读取…');
      try{
        const list=await sources($('filter').value.trim());
        if(generation!==token||t!==epoch)return;
        matches=list;
        lib.innerHTML=matches.map(m=>hit(m,'pick')).join('')||help('没有匹配的结果');
        return list;
      }catch(e){if(t===epoch)lib.innerHTML=help(e.message,'重试');return null}
    }
    $('filter').oninput=()=>{clearTimeout(timer);timer=setTimeout(browse,220)};
    lib.onclick=e=>{
      const b=e.target.closest('[data-pick]');if(!b)return;
      const m=matches.find(x=>x.id===b.dataset.pick);
      if(creating)add(m);else{selection=[m];rerun()}
    };
    const rows=await browse();
    if(token!==generation)return;
    if(!rows){$('results').innerHTML=help('无法载入目录','重试');return}
    const ids=work?.keys||(id?[...new Set(params.getAll('asset'))].slice(0,6):[]);
    if(ids.length){
      for(const code of ids){
        const found=rows.find(m=>m.id===code)||(tech?(await sources(code)).find(m=>m.id===code):null);
        if(token!==generation)return;
        if(!found){$('results').innerHTML=help('目录中未找到 '+code+'，请重新选择');return}
        selection.push(found);
      }
    }else if(!creating && rows.length)selection=[rows[0]];
    rerun();
  }
  function add(m){
    if(selection.some(x=>x.id===m.id)){toast('已在选择中');return}
    if(selection.length>=6){toast('本次最多同时查看 6 项');return}
    selection.push(m);rerun();
  }
  function rerun(){
    const token=++version;
    const selected=selection.map(m=>`<button data-remove="${attrs(m.id)}" title="移除${attrs(m.name)}">${attrs(m.name)}${ico('close')}</button>`).join('');
    document.querySelectorAll('[data-pick]').forEach(b=>b.setAttribute('aria-pressed',selection.some(x=>x.id===b.dataset.pick)));
    $('chosen').innerHTML=selected+(tech||!selection.length?'':'<div class="period">'+[7,30,90].map(d=>`<button data-days="${d}" aria-pressed="${days===d}">${d} 天</button>`).join('')+'</div>');
    $('handover').hidden=!selection.length;$('delivery').replaceChildren();
    stage.querySelector('[data-save]').disabled=!selection.length;
    if(!selection.length){
      $('results').innerHTML=`<div class="blank">${seal(tech?'architect':'analyst')}<h2>${tech?'选择要追踪的资产':'选择要观察的指标'}</h2><p>${tech?'查看上游来源和下游引用，保存为可重复执行的追踪任务。':'组合指标、设定周期，保存后每次打开都会按最新数据重算。'}</p><button class="prime" data-add>${ico('add')}${tech?'选择资产':'添加指标'}</button></div>`;
      return;
    }
    const container=$('results');container.replaceChildren();
    for(const m of selection){
      const section=document.createElement('section');container.append(section);
      section.innerHTML=help('正在读取 '+m.name+'…');
      (tech?trace(m):trend(m)).then(html=>{if(version===token)section.innerHTML=html})
        .catch(e=>{if(version===token)section.innerHTML=help(m.name+' · '+e.message,'重试')});
    }
  }
  async function executeAgent(){
    const m=$('delivery'), action=$('delegate').querySelector('button');
    const prefix=tech?'追踪以下数据表的血缘与影响范围':'分析近 '+days+' 天的人民币趋势';
    const question=prefix+'　'+selection.map(x=>tech?x.id:x.name).join('、')+(activeQuery?'。'+activeQuery:'');
    m.innerHTML=help('正在执行…');action.disabled=true;
    const token=version;
    try{
      const reply=await apiPost('agent/chat',{message:question,persona:tech?'architect':'analyst',page_context:{space,page:'portal',page_label:product,selection:selection.map(x=>x.id),days}});
      if(token===version)m.replaceChildren(Platform.renderAgentMessage(reply,{onSuggest:q=>send(q)}));
    }catch(e){if(token===version)m.innerHTML=help(e.message)}
    finally{action.disabled=false}
  }
  async function trend(m){
    const {max_dt:end,min_dt,valid_dim}=m.raw;
    if(!end)throw Error('尚无可用日期');
    const current=new Date(end+'T00:00:00Z');
    current.setUTCDate(current.getUTCDate()-days+1);
    const start=[min_dt,current.toISOString().slice(0,10)].filter(Boolean).sort().pop();
    const currency=String(valid_dim||'').split(',').map(v=>v.trim()).includes('CURR_CD');
    const spec=new URLSearchParams({metric_code:m.id,start_dt:start,end_dt:end,group:'data_dt',...(currency?{CURR_CD:'CNY'}:{})});
    const d=await apiGet('query?'+spec);
    if(!d.keys.length)throw Error('此期间没有可用数据');
    const values=d.series[m.id].map(x=>x===null||x===''?null:Number(x));
    const pts=values.filter(Number.isFinite);
    if(!pts.length)throw Error('无有效数值');
    const lo=Math.min(...pts),hi=Math.max(...pts);
    const unit=d.metrics[0].unit||'';
    const chartId='s'+(++chartCount);
    const points=values.map((v,i)=>Number.isFinite(v)?[values.length===1?380:16+728*i/(values.length-1),hi===lo?101:169-(v-lo)/(hi-lo)*136]:null);
    const line=points.map((p,i)=>p?(points[i-1]?'L':'M')+p.join(' '):'').join('');
    const marker=i=>`<circle cx="${points[i][0]}" cy="${points[i][1]}" r="3.6"/>`;
    const v=values.at(-1);
    const change=rate(v,values[0]);
    const detail=(x,i)=>`<span>${attrs(d.keys[i])}</span><b>${n(x)} ${attrs(unit)}</b>`;
    return `<div class="strip"><h2>${attrs(m.name)}</h2><a class="quiet" href="index.html#${spec}">多维分析 ${ico('arrow')}</a></div>
      <small>${attrs(start)} — ${attrs(end)} ${currency?'　人民币':''}　${pts.length} 期</small>
      <p class="reading">${n(v)} <span>${attrs(unit)}</span> <em>${values.length>1?'较期初 '+pct(change):''}</em></p>
      <div class="plot"><svg viewBox="0 0 760 200" role="img" aria-label="${attrs(m.name)}趋势">
        <defs><linearGradient id="${chartId}" x1="0" x2="0" y1="0" y2="1"><stop stop-color="var(--a)" stop-opacity=".28"/><stop offset="1" stop-color="var(--a)" stop-opacity="0"/></linearGradient></defs>
        <path d="M0 33H760M0 101H760M0 169H760" stroke="var(--edge)" stroke-dasharray="4 4"/>
        ${points.every(Boolean)?`<path d="${line} L744 195 L16 195Z" fill="url(#${chartId})"/>`:''}
        <path d="${line}" fill="none" stroke="var(--a)" stroke-width="2.6"/>
        <g fill="var(--a)">${points.map((p,i)=>p&&(i===points.length-1||!points[i-1]||!points[i+1]||values.length<12)?marker(i):'').join('')}</g>
        ${points.map((p,i)=>`<rect x="${(i-.5)*728/Math.max(1,points.length-1)+16}" width="${728/Math.max(1,points.length-1)}" height="200" fill="transparent"><title>${attrs(d.keys[i])}　${n(values[i])} ${attrs(unit)}</title></rect>`).join('')}
      </svg></div>
      <div class="strip"><small>${md(d.keys[0])}</small><small>${md(d.keys.at(-1))}</small></div>
      <details><summary>查看逐期数值与口径</summary><p>${attrs(m.raw.metric_desc||m.raw.period_end_rule||'目录未提供指标说明')}</p>${d.truncated?'结果有截断':''}
      <div class="series">${values.map((x,i)=>'<div>'+detail(x,i)+'</div>').reverse().join('')}</div></details>`;
  }
  let chartCount=0;
  async function trace(m){
    const dir=await Promise.all(['up','down'].map(direction=>apiGet('lineage/trace?'+new URLSearchParams({depth:1,max_nodes:260,node_id:m.id,direction}))));
    const d={focus:dir[0].focus,nodes:dir.flatMap(r=>r.nodes),truncated:dir.some(r=>r.truncated),
      edges:dir[0].edges.filter(e=>e.tgt===m.id).concat(dir[1].edges.filter(e=>e.src===m.id))};
    const nodes=new Map(d.nodes.map(x=>[x.id,x]));
    const up=new Set(),down=new Set();
    for(const e of d.edges){if(e.tgt===m.id)up.add(e.src);if(e.src===m.id)down.add(e.tgt)}
    const lane=(caption,set)=>`<section><small>${caption}　${set.size}</small><div>${[...set].map(id=>{
      const v=nodes.get(id),href=v?.node_type==='table'?'#explore?asset='+encodeURIComponent(id):'lineage.html#node='+encodeURIComponent(id);
      return `<a class="flow-item" href="${href}" title="${attrs(id)}">${attrs(v?.cn||v?.name||id)}<small>${attrs(id)}</small></a>`;
    }).join('')||help('未查到记录')}</div></section>`;
    const checks=run?.steps.find(s=>s.role==='ops')?.observations?.findings?.filter(f=>f.schema_name+'.'+f.table_name===m.id)||[];
    return `<div class="strip"><h2>${attrs(m.name)}</h2><a class="quiet" href="lineage.html#node=${encodeURIComponent(m.id)}">完整血缘 ${ico('arrow')}</a></div>
      <small>${attrs(m.id)}　直接依赖${d.truncated?'　结果已截断，下列仅为已返回节点':''}</small>
      <div class="weave">${lane('上游来源',up)}<div class="source">${seal('architect')}<b>${attrs(m.name)}</b><small>${attrs(d.focus.layer_label)}</small></div>${lane('下游引用',down)}</div>
      ${checks.length?`<a class="quiet alert" href="${review.href('ops',run.id,{area:m.id})}">最近巡检命中 ${checks.length} 条问题，核查字段 ${ico('arrow')}</a>`:''}
      <details><summary>查看加工依据</summary>${d.edges.map(e=>`<p>${attrs(e.src)} → ${attrs(e.tgt)}<br><small>${attrs([e.job,e.verify].filter(Boolean).join(' · ')||'未提供加工依据')}</small></p>`).join('')||'未查到记录'}</details>`;
  }
  function saveWork(){
    if(!selection.length)return;
    const el=$('picker');
    el.innerHTML=`<form id="save-work"><h2>保存为${unitName}</h2><input required maxlength="70" aria-label="${unitName}名称" value="${attrs(selection.map(m=>m.name).join('、').slice(0,45)+(tech?'依赖追踪':'趋势分析'))}">
      <p>配置保存在此浏览器。每次打开重新读取数据，智能体委托由你手动执行。</p>
      <div class="strip"><button type="button" class="quiet" id="cancel">取消</button><button class="prime">确认保存</button></div></form>`;
    el.showModal();$('cancel').onclick=()=>el.close();
    const input=el.querySelector('input');input.select();
    $('save-work').onsubmit=e=>{
      e.preventDefault();
      if(!input.value.trim()){input.focus();return}
      try{
        const item={id:Date.now().toString(36),name:input.value.trim(),keys:selection.map(m=>m.id),days,prompt:activeQuery,when:new Date().toLocaleDateString('zh-CN')};
        localStorage.setItem(storeKey,JSON.stringify([item,...saved()]));
        el.close();location.hash='studio';
      }catch(e){toast('保存失败，'+e.message)}
    };
  }
  function studio(){
    const caption=tech?'追踪所选表的上下游依赖和检核异常':'组合指标和观察周期，重新打开即可查看最新趋势';
    const items=saved();
    stage.innerHTML=title(nav.studio,'<a class="prime" href="#new">'+ico('add')+'新建'+unitName+'</a>')+
      `<div class="studio-lead glass"><div>${seal(roles[0])}${seal(roles[1])}</div><h2>${tech?'资产影响追踪':'自定义分析应用'}</h2>
        <p>${caption}</p><a class="quiet" href="#new">开始配置 ${ico('arrow')}</a></div>
      <div class="strip lead"><h2>我的${unitName}</h2><small>保存在当前浏览器</small></div>`+
      (items.map(it=>`<div class="entry">${ico(tech?'lineage':'index')}<a href="#new?id=${it.id}">${attrs(it.name)}<small>${it.keys.length}${tech?' 张表':' 项指标　近 '+it.days+' 天'}</small></a>
        <a class="quiet" href="#new?id=${it.id}">运行 ${ico('play')}</a><button title="移除" aria-label="移除${attrs(it.name)}" data-delete="${it.id}">${ico('close')}</button></div>`).join('')||help('还没有保存的'+unitName));
  }
  const batches=new Map();
  const yqNames={extract:'明细采集',develop:'按日汇总',develop_org:'分机构汇总',submit:'调度执行',verify:'服务核验',acceptance_check:'联调验证',repair_data:'质量修复',build_api:'开发接口',configure:'配置流程',repair:'配置修复',collect:'采集汇总'};
  const stateLabel=r=>r.pending.id?'等待调度':r.instance.id?'#'+r.instance.id+' · '+({0:'待运行',1:'运行中',2:'暂停中',3:'已暂停',4:'停止中',5:'已停止',6:'失败',7:'成功',9:'终止'}[r.instance.state]||'状态 '+r.instance.state):'尚未调度';
  function receiptText(r) {
    const run=r.last_run;
    switch(r.action){
      case 'extract':return `从指标库读取 ${r.read_rows} 行，逐行核对 ${r.matched} 行。MySQL 影响行数 ${r.affected}。`;
      case 'develop':case 'develop_org':return `${r.version_created?'保存新版本':'沿用相同版本'} V${r.flow_version}，试跑 #${r.run_id}，${r.days} 天的笔数与金额均已核对。`;
      case 'submit':return `命令 #${r.command_id} → 调度实例 #${r.instance.id} → 产出 #${run.id}，执行 V${run.flow_version}。`;
      case 'verify':return `${r.date} · ${r.rows} 笔，${n(Number(r.amount))} 元，与来源一致。`;
    }
  }
  async function yuanqi(dataset){
    const token=generation, label=dataset==='loan'?'贷款':'存款';
    const ticket=batches.get(dataset)||{busy:false,receipts:[],note:''};
    batches.set(dataset,ticket);
    if(!ticket.busy)Object.assign(ticket,{receipts:[],note:'',session:'',error:''});
    const load=()=>apiGet('agent/yuanqi?space=warehouse&dataset='+dataset);
    const active=()=>generation===token && page==='yuanqi';
    const top=title('源启中台',`<div class="yq-tabs"><a href="#yuanqi?dataset=lending" aria-current="${dataset==='lending'}">信贷业务库</a>${['deposit','loan'].map((v,i)=>`<a href="#yuanqi?dataset=${v}" aria-current="${v===dataset}">${i?'贷款':'存款'}日批</a>`).join('')}</div>`);
    stage.innerHTML=top+help('正在核对源启任务与产出…');
    let r;
    try{r=await load()}catch(e){if(active())stage.innerHTML=top+help(e.message,'重试');return}
    if(!active())return;
    if(r.mode==='disabled'){stage.innerHTML=top+help('当前环境尚未连接源启。');return}
    if(dataset==='lending'){
      stage.innerHTML=top+`<section class="yq-panel"><div class="strip yq-title"><h2>信贷业务库</h2>
        <button data-go="pg" class="quiet">向运维官下达采集指令 ${ico('star')}</button></div>
        <p class="yq-note">hu_business.lending　→　hu_dw　　·　　${attrs(r.task_name)}　　·　　${r.online?'每日 '+r.timer.next_at.slice(11,16)+' 运行':'未启用每日采集'}</p>
        <p class="yq-note">最近实例　${attrs(stateLabel(r))}　${attrs(r.issues.join('，'))}</p>
        <div id="pg-last"></div>
        <div class="strip yq-title"><h3>业务本体与指标</h3><button data-go="model" class="quiet">自动建模与复核 ${ico('star')}</button></div>
        <div id="pg-model"></div>
        <p class="yq-note">DSMP 运行受限采集程序，读取源启集成映射和开发 SQL。业务库连接只读，金额单位为人民币元。</p>
        <div class="strip yq-title"><h3>还款数据服务</h3><button data-go="repayment" class="quiet">开发还款接口 ${ico('arrow')}</button></div>
        <div id="pg-services"></div>
        <a id="yq-watch" href="#watch">查看自动值守与修复记录</a></section>`;
      if(r.model?.valid&&r.model.definition)$('pg-model').append(modelPanel(r.model));
      else $('pg-model').innerHTML=help(r.model?.valid===false?'最新核验未通过，暂停展示指标。':'尚未登记本体版本');
      for(const api of r.services||[])$('pg-services').append(servicePanel('lending',api,r.latest_day));
      if(r.last_run?.verified)$('pg-last').append(pgReceipt(r.last_run,r.online?r.timer.next_at:null));
      else $('pg-last').innerHTML=help('暂未取得已核验的采集批次');
      return;
    }
    let strategy=r.evidence.strategy||'day';
    const update=()=>{
      if(!active())return;
      const e=r.evidence, live=r.native_ports, write=r.mode==='operate';
      const actions=[
        ['extract','数据采集','执行采集','exchange2',e.landed_rows+' 行',r.exchange.task_name||'未配置',['exchange']],
        ['develop','数据开发','保存并试跑','ddp',r.ddp.version?'V'+r.ddp.version:'未配置',e.strategy==='org'?'机构汇总 → 日汇总':'按日汇总',['ddp','query','executor']],
        ['submit','任务调度','运行一次','datascheduler',stateLabel(r),r.schedule.release_state?'定时已上线':'手动触发 · 定时未上线',['master','worker','api']],
        ['verify','数据服务','核验日批草稿','dataapi',r.service.api_id?(r.service.api_status==='0'?'草稿':'状态 '+r.service.api_status):'未配置',r.service.api_id||'未配置',['das','das_core']]
      ];
      const recent=e.history.slice(0,5);
      const confirmed=ticket.receipts.map(v=>v.action);
      const current=recent.filter(x=>x.id>ticket.start);
      const status=ticket.busy?(current.length?'最近回执 #'+current[0].id+' · '+(yqNames[current[0].action]||'执行中'):'等待首条回执'):ticket.error||ticket.note;
      const disabled=ticket.busy||r.issues.length||!r.ddp.flow_name||r.pending.id||[0,1,2,4].includes(r.instance.state)?'disabled':'';
      const formatted=(e.sql||'').replace(/ (SELECT|FROM|WHERE|GROUP BY|ON DUPLICATE)/g,'\n$1');
      stage.innerHTML=top+`<section class="yq-panel">
        <header><div><small>${attrs(r.environment)}　/　人民币</small><h2>${label}余额日批</h2></div>
        <div class="yq-tools">
        <label>汇总方式<select id="yq-mode" ${disabled}><option value="day">按日直接汇总</option><option value="org" ${strategy==='org'?'selected':''}>先分机构再按日</option></select></label>
        ${write?`<button class="prime" data-action="pipeline" ${disabled}>${ico('star')}${ticket.busy?'任务执行中':'智能体执行全流程'}</button>`:''}
        <button class="quiet" data-action="reload" aria-label="刷新状态" ${ticket.busy?'disabled':''}>${ico('reload')}</button></div></header>
        <div class="yq-log ${ticket.error||r.issues.length?'warn':''}" aria-live="polite">
          <span>${ticket.busy?'<i></i>':''}DeepSeek Harness</span>
          ${attrs(r.issues.length?'配置异常　'+r.issues.join('、'):status||'按所选方式采集、保存并试跑，提交一次调度，最后复核服务草稿。')}
          ${ticket.session?`<a href="#chat?id=${encodeURIComponent(ticket.session)}">对话记录 ${ico('next')}</a>`:''}</div>
        <div class="yq-grid">${actions.map(([cmd,name,btn,slug,value,desc,checks],i)=>{
          const reachable=checks.every(key=>live[key]);
          const done=confirmed.includes(cmd)||(cmd==='develop'&&confirmed.includes('develop_org'));
          const href=slug==='datascheduler'?'/metricquery/launch/scheduler':'/'+slug+'/';
          return `<article data-step="${cmd}" class="${done?'done':''}">
            <a target="_blank" rel="noopener noreferrer" href="${href}" title="打开源启${name}"><small>0${i+1}</small>${name} ${ico('arrow')}</a>
            <h3>${attrs(value)}</h3><p>${attrs(desc)}</p>
            ${write?`<button class="quiet" data-action="${cmd}" ${disabled||(!reachable?'disabled':'')}>${reachable?btn:'服务未就绪'} ${ico('next')}</button>`:''}</article>`;
        }).join('')}</div>
        ${ticket.receipts.length?`<div class="yq-records">${ticket.receipts.map(item=>`<div><b>✓　${yqNames[item.action]}</b><span>${attrs(receiptText(item))}</span><small>回执 #${item.audit_id}</small></div>`).join('')}</div>`:''}
        <div class="yq-evidence">
          <section><div><h3>开发 SQL</h3><small>${attrs(r.ddp.flow_name)}　V${attrs(r.ddp.version)}</small></div>
          <pre>${attrs(formatted||'没有可核实的开发版本')}</pre></section>
          <section><div><h3>日汇总结果</h3><small>${e.days} 天　·　最近 3 天</small></div>
          <table><thead><tr><th>业务日期</th><th>笔数</th><th>金额（元）</th></tr></thead><tbody>${e.preview.map(row=>`<tr><td>${attrs(row.biz_date)}</td><td>${n(row.n)}</td><td>${attrs(Number(row.amount).toLocaleString('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:4}))}</td></tr>`).join('')}</tbody></table>
          <p>${r.last_run.id?`最近产出 #${r.last_run.id}　·　${r.last_run.instance_id?'调度实例 #'+r.last_run.instance_id:'SQL 试跑'}　·　${r.last_run.source_rows} 行`:'暂无产出'}</p></section>
        </div>
        <div class="strip yq-title"><h3>数据服务</h3>${write?'<button class="quiet" data-action="service">向智能体描述接口需求 '+ico('arrow')+'</button>':''}</div>
        <div id="yq-api-list"></div>
        <a id="yq-watch" href="#watch">查看自动值守与修复记录</a>
        <footer><div>${recent.map(item=>`<small>#${item.id} ${attrs(yqNames[item.action]||item.action)}</small>`).join('')}</div>
          <div><button class="quiet" data-action="inspect">智能巡检</button>${write?'<button class="quiet" data-action="repair">诊断与修复</button>':''}</div></footer>
        <p class="yq-note">从 dws.dws_metric_val 读取人民币余额。采集和试跑由适配器按源启配置执行，调度由 DSMP 执行。服务核验直接运行草稿 SQL。</p></section>`;
      for(const api of e.services||[])$('yq-api-list').append(servicePanel(dataset,api,e.preview[0]?.biz_date));
      $('yq-mode').onchange=ev=>{strategy=ev.target.value};
      stage.querySelectorAll('[data-action]').forEach(el=>el.onclick=()=>perform(el.dataset.action));
    };
    const perform=async action=>{
      if(ticket.busy)return;
      if(action==='service'){requestService(dataset);return}
      if(action==='reload'){Object.assign(ticket,{receipts:[],error:'',note:'',session:''});route();return}
      if(['inspect','repair'].includes(action)){
        role='ops';send('检查 HU 源启'+label+'日批的配置和实例，'+(action==='inspect'?'只读巡检，不执行变更。':'修复允许自动修复的配置问题，重新检查。不提交运行。'));return
      }
      if(action==='develop'&&strategy==='org')action='develop_org';
      Object.assign(ticket,{busy:true,start:r.evidence.history[0]?.id||0,receipts:[],error:'',note:'',session:''});
      update();
      let poll;
      const progress=async()=>{
        if(!ticket.busy||!active())return;
        try{const next=await load();if(ticket.busy&&active()){r=next;update()}}
        catch(e){if(ticket.busy&&active())ticket.error=e.message}
        if(ticket.busy&&active())poll=setTimeout(progress,1700);
      };
      poll=setTimeout(progress,1500);
      try{
        const data=await apiPost('agent/yuanqi/execute',{space:'warehouse',dataset,action,strategy});
        const full=action==='pipeline';
        ticket.session=full?data.session_id:'';
        const steps=full?['extract',strategy==='org'?'develop_org':'develop','submit','verify']:[action];
        const records=full?data.tools.filter(t=>t.ok&&t.tool.startsWith('yuanqi_')&&t.tool!=='yuanqi_inspect').map(t=>t.result):[data];
        ticket.receipts=records.filter(v=>v?.dataset===dataset&&v.audit_id&&
          (v.action==='submit'?v.execution_confirmed&&v.instance?.id===v.last_run?.instance_id:v.verified));
        if(steps.length!==ticket.receipts.length||!steps.every((cmd,i)=>ticket.receipts[i].action===cmd)){
          ticket.error='执行未完成。'+(data.tools?.find(t=>!t.ok)?.error||'请核对本次回执。');
        }else ticket.note=full?'已核对全部四步回执，调度实例与产出一致。':'已完成'+yqNames[action]+'，回执见下方。';
      }catch(e){ticket.error=e.message}
      finally{
        clearTimeout(poll);
        try{r=await load()}catch(e){ticket.error='状态刷新失败。'+e.message}
        ticket.busy=false;update();
      }
    };
    update();
    if(ticket.busy){
      const sync=()=>{if(!active())return;if(!ticket.busy){route();return}setTimeout(sync,1000)};
      sync();
    }
  }

  let watchTimer;
  const clockText=value=>value?.slice(5,19).replace('T',' ')||'尚无检查';
  function renderWatch(report){
    const {checks,events}=report, f=checks.finance;
    const head=title(tech?'自动值守':'业财差异说明','<button class="quiet" id="watch-reload">'+ico('reload')+'刷新</button>');
    if(!tech){
      if(!f?.cases)return head+help(f?.issues?.join('，')||'尚未收到对账结果');
      return head+`<section class="watch-panel">
        <div class="watch-summary"><div><small>人民币　/　${attrs(f.date)}</small>
        <h2>${f.cases.length} 项待核查</h2><p>${n(f.comparable)} 项可比　·　${n(f.matched)} 项一致　·　${n(f.missing)} 项无可比结果</p></div>
        <div><small>${f.stale?'巡检结果已过期':'每 5 分钟核对'}　${clockText(f.checked)}</small>
        <button class="quiet" id="watch-save">下载差异说明 ${ico('down')}</button></div></div>
        ${f.issues.filter(x=>!f.cases.some(c=>c.name===x)).map(x=>help(x)).join('')}
        ${f.cases.map((c,i)=>`<article class="balance-case">
          <header><h3>${attrs(c.name)}</h3><small>${attrs(c.severity)}　·　${attrs(c.subject)}</small></header>
          <div class="watch-values">${[['业务口径',c.business],['总账余额',c.ledger],['差额',c.diff]].map(([label,v])=>`<div><small>${label}（${attrs(c.unit)}）</small><strong>${n(v)}</strong></div>`).join('')}</div>
          <p>${attrs(c.note)}</p><small>${attrs(c.metric)}　${attrs(c.scope)}</small>
          <footer><a href="reconcile.html?rule=${encodeURIComponent(c.id)}&date=${f.date}">核验明细 ${ico('arrow')}</a>
          <button class="quiet" data-audit="${i}">让审计官复核 ${ico('star')}</button></footer></article>`).join('')}</section>`;
    }
    const names={lending:'信贷业务库',deposit:'存款日批',loan:'贷款日批',rules:'质量检核',standards:'标准落标'};
    const rows=Object.keys(names);
    const notices=rows.reduce((sum,key)=>sum+(checks[key]?.issues.length||0),0);
    const overdue=rows.filter(k=>!checks[k]||checks[k].stale).length;
    return head+`<section class="watch-panel">
      <div class="watch-summary"><div><small>源启中台　/　HU 合成数据隔离库</small>
        <h2>${overdue?overdue+' 项巡检未更新':notices?notices+' 项待处理':'当前无待处理异常'}</h2>
        <p>每 30 秒检查调度与入库数据，每 5 分钟核对质量规则和标准绑定。</p></div><a class="quiet" href="#yuanqi">进入源启中台 ${ico('arrow')}</a></div>
      <div class="watch-grid">${rows.map(key=>{
        const v=checks[key],q=v?.quality;
        const desc=key==='lending'&&v?.last_run?.verified?`#${v.last_run.instance_id}　·　${v.last_run.tables.reduce((n,r)=>n+r.ods_rows,0)} 行　·　${v.online?'每日 '+v.next_at.slice(11,16):'未定时'}`:q?`${v.queued?'等待命令 #'+v.queued:stateLabel({instance:{id:v.instance,state:v.state},pending:{}})}　·　${q.source_rows} 行 / ${q.days} 天`:
          key==='rules'&&v?.total!=null?`${v.passed} / ${v.total} 条通过　·　${v.violations} 行违规`:v?.checked_fields!=null?`已核对 ${v.checked_fields} 个登记字段`:'暂无检查结果';
        const href=key==='lending'?'#yuanqi?dataset=lending':key==='rules'?'rules.html':key==='standards'?'standards.html':'#yuanqi?dataset='+key;
        return `<a class="watch-item" href="${href}"><h3>${names[key]} ${ico('arrow')}</h3>
          <p>${attrs(desc)}</p><small class="${!v||v.stale||v.issues.length?'warn':''}">${!v?'等待检查':v.stale?'检查已过期':v.issues.length?attrs(v.issues.join('，')):'已检查'}　${clockText(v?.checked)}</small></a>`
      }).join('')}</div>
      <div class="strip yq-title"><h3>异常与修复记录</h3><button class="quiet" data-diagnose>让运维官复核 ${ico('star')}</button></div>
      <div class="watch-ledger">${events.map(v=>`<div><time>${clockText(v.time)}</time><span class="${v.status==='open'?'warn':''}">${{open:'发现异常',fixed:'自动修复',resolved:'复查恢复'}[v.status]}</span><b>${names[v.task]}</b><p>${attrs(v.message)}</p></div>`).join('')||help('暂无异常或修复记录')}</div>
      <p class="yq-note">仅自动修复已确认的配置偏差、可由同一来源重建的派生数据和唯一明确的缺失绑定。遇到冲突、任务锁定或源数据异常时，保留现场等待核查。</p>
    </section>`;
  }
  async function watchRefresh(){
    clearTimeout(watchTimer);
    const token=generation,summary=$('watch-brief');
    if(!summary||!['home','watch','yuanqi'].includes(page))return;
    const show=(text,warn=false)=>{
      summary.innerHTML=`<span>${ico('wave')}${tech?'自动值守':'业财核验'}</span><b>${attrs(text)}</b>${ico('arrow')}`;
      summary.classList.toggle('warn',warn);
    };
    try{
      const report=await apiGet('agent/watch?space='+space);
      if(token!==generation)return;
      const {checks,events}=report, f=checks.finance;
      const values=Object.values(checks);
      const old=values.length!==(tech?5:1)||values.some(v=>v.stale);
      const cnt=values.reduce((a,v)=>a+v.issues.length,0);
      const message=old?'巡检记录未更新':tech?
        `${cnt?cnt+' 项待处理':'已检查 '+values.length+' 项'}　·　${events.filter(v=>v.status==='fixed').length} 条近期修复记录`:
        f?.cases?`${f.cases.length} 项差异　·　查看说明`:'查看对账异常';
      show(message,old||cnt>0);
      if(page==='yuanqi'&&$('yq-watch'))$('yq-watch').textContent='自动值守　'+message;
      if(page==='watch'){
        const pos=window.scrollY;
        stage.innerHTML=renderWatch(report);window.scrollTo(0,pos);
        $('watch-reload').onclick=watchRefresh;
        if($('watch-save'))$('watch-save').onclick=()=>{
          const notes=['业财核验说明　'+f.date,'人民币口径。'+f.comparable+' 项可比，'+f.matched+' 项一致，'+f.missing+' 项无可比结果。',...f.cases.map(c=>[c.note,c.metric,c.scope].filter(Boolean).join('\n'))];
          const url=URL.createObjectURL(new Blob(['\uFEFF'+notes.join('\n\n')],{type:'text/plain;charset=utf-8'}));
          const link=document.createElement('a');link.href=url;link.download='业财差异说明-'+f.date+'.txt';link.click();setTimeout(()=>URL.revokeObjectURL(url),2000);
        };
        stage.querySelectorAll('[data-audit]').forEach(btn=>btn.onclick=()=>{
          role='auditor';const c=f.cases[+btn.dataset.audit];
          send('复核 '+f.date+' 的'+c.name+'（'+c.id+'）业财差异，请查自动核验记录和对账明细，写出业务数、总账、差额和具体验证建议，未知原因不要推断。');
        });
        const diagnose=stage.querySelector('[data-diagnose]');
        if(diagnose)diagnose.onclick=()=>{role='ops';send('请查自动值守记录和源启两个日批的当前状态，说明调度、质量、标准问题和最近自动修复的证据。只读复核。')};
      }
    }catch(e){
      if(token!==generation)return;
      show('读取失败，查看详情',true);
      if(page==='watch')stage.innerHTML=title('自动巡检')+help(e.message,'重试');
    }
    if(token===generation)watchTimer=setTimeout(watchRefresh,30000);
  }


  function route(){
    clearGraphic();stage.classList.remove('split');contextKeys=[];
    ++generation;++version;++epoch;clearTimeout(timer);sending=false;
    const [hash,query]=location.hash.slice(1).split('?'),params=new URLSearchParams(query);
    page=Object.hasOwn(nav,hash)||(['new','review','chat'].includes(hash)||(hash==='watch'&&$('watch-brief')))?hash:'home';
    const active={new:'studio',review:'agents',chat:'agents'}[page]||page;
    document.querySelectorAll('[data-nav]').forEach(a=>{
      if(a.dataset.nav===active)a.setAttribute('aria-current','page');else a.removeAttribute('aria-current');
    });
    document.body.dataset.view=page;
    $('lobby').hidden=page!=='home';$('tools').hidden=page!=='tools';$('rv').hidden=page!=='review';
    stage.hidden=['review','home','tools'].includes(page);stage.replaceChildren();
    if($('picker').open)$('picker').close();
    review.close();
    if(page==='review'){
      const k=roles.includes(params.get('role'))?params.get('role'):roles[0];
      $('rv').style.setProperty('--a',people[k][3]);$('rv-aura').innerHTML=seal(k);
      review.open(k,run);
    }
    if(page==='watch')stage.innerHTML=help('正在读取巡检记录…');
    watchRefresh();
    if(page==='agents')agents();
    if(tech && page==='yuanqi')yuanqi(['lending','loan'].includes(params.get('dataset'))?params.get('dataset'):'deposit');
    if(page==='studio'){try{studio()}catch(e){stage.innerHTML=help('无法读取此浏览器中的配置。'+e.message)}}
    if(page==='explore'||page==='new'){
      const token=generation;
      explore(params,page==='new').catch(e=>{if(token===generation)stage.innerHTML=help(e.message,'重试')});
    }
    if(page==='chat')conversation(params.get('id'));
    window.scrollTo({top:0,behavior:'instant'});
  }
  document.addEventListener('change',e=>{
    if(!e.target.matches('.mode select'))return;
    role=e.target.value;
    document.querySelectorAll('.mode').forEach(el=>el.outerHTML=selectRole());
  });
  document.addEventListener('submit',e=>{
    if(!e.target.matches('.composer'))return;
    e.preventDefault();const input=e.target.querySelector('textarea');
    if(input.value.trim()&&!sending){send(input.value.trim());input.value=''}
  });
  document.addEventListener('keydown',e=>{
    if(e.target.matches('.composer textarea')&&e.key==='Enter'&&!e.shiftKey&&!e.isComposing){
      e.preventDefault();e.target.form.requestSubmit();
    }
  });
  document.addEventListener('click',e=>{
    const b=e.target.closest('button');if(!b)return;
    const d=b.dataset;
    if(d.go==='ask'){role='auto';$('launch').querySelector('.mode').outerHTML=selectRole();send(d.value)}
    if(d.go==='inspection')location.hash=reviewLink(d.value);
    if(d.go==='explore')location.hash='explore';
    if(d.go==='repayment'&&tech)requestService('repayment');
    if(tech&&['all','model'].includes(d.go))requestService(d.go);
    if(d.go==='pg'&&tech)requestService('lending');
    if(d.go==='service')requestService('loan');
    if(d.go==='studio')location.hash='new';
    if(d.role){
      role=d.role;$('launch').querySelector('.mode').outerHTML=selectRole();
      if(page!=='home'){history.pushState(null,'','#home');route()}
      $('launch').querySelector('textarea').focus();
    }
    if('detach' in d){contextKeys=[];$('session-context').replaceChildren()}
    if('reference' in d){
      const input=b.form.querySelector('textarea');
      picker(m=>{contextKeys=[];$('session-context')?.replaceChildren();input.setRangeText((tech?m.id:m.name)+' ',input.selectionStart,input.selectionEnd,'end');input.focus()});
    }
    if(d.session)location.hash='chat?id='+encodeURIComponent(d.session);
    if('retry' in d)route();
    if('add' in d)picker(add);
    if(d.remove){selection=selection.filter(m=>m.id!==d.remove);rerun()}
    if(d.days){days=+d.days;rerun()}
    if('save' in d)saveWork();
    if(d.delete){
      try{
        const items=saved(),it=items.find(i=>i.id===d.delete);
        if(it&&confirm('移除“'+it.name+'”的本地配置？')){
          localStorage.setItem(storeKey,JSON.stringify(items.filter(i=>i.id!==d.delete)));studio();
        }
      }catch(e){toast(e.message)}
    }
  });
  setup();crew();route();window.addEventListener('hashchange',route);
})();
