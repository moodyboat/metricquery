/* The entry point mounts a single product. All routes, search links, requests and
   saved selections carry the same product, including when both are open in tabs. */
(() => {
  'use strict';
  const {apiGet, apiPost, esc, home, space, warehouse:tech, toast} = Platform;
  const $ = id => document.getElementById(id);
  const attrs = value => esc(String(value ?? ''));
  const n = v => Number.isFinite(v) ? v.toLocaleString('zh-CN',{maximumFractionDigits:2}) : '—';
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
    ['定位质量异常','inspection','ops'],['追踪表血缘','explore'],['新建治理任务','studio']
  ] : [
    ['对比存贷款趋势','ask','对比存款余额和贷款余额近 30 天人民币走势'],['拆解机构变动','inspection','analyst'],['创建分析应用','studio']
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
    $('destinations').innerHTML=Object.entries(nav).map(([id,title])=>`<a href="#${id}" data-nav="${id}">${title}</a>`).join('');
    $('search').innerHTML=ico('search')+'<kbd>'+(/Mac/.test(navigator.platform)?'⌘':'Ctrl+')+'K</kbd>';
    $('search').onclick=()=>Platform.openCommandPalette();
    $('motion').innerHTML=ico('pause')+ico('play');
    $('full').innerHTML=ico('full');
    $('full').onclick=async()=>{try{if(document.fullscreenElement) await document.exitFullscreen();else await document.documentElement.requestFullscreen()}catch{toast('当前浏览器不支持全屏')}};
    $('identity').innerHTML='<span class="signal"><i></i><i></i><i></i><i></i><i></i></span>'+ (tech?'源启治理智能体':'源启分析智能体');
    $('question').textContent=tech?'想检查哪些资产？':'想探索什么数据？';
    $('launch').innerHTML=composer();
    $('starters').innerHTML=examples.map(([name,action,value],i)=>`<button data-go="${action}" data-value="${attrs(value)}">${ico((tech?['rules','lineage','add']:['index','mindmap','add'])[i])}${name}</button>`).join('');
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
  async function yuanqi(dataset){
    const token=generation;
    const caption=dataset==='loan'?'贷款':'存款';
    const top=title('源启中台','<button class="quiet" id="yq-refresh">'+ico('reload')+'刷新</button>');
    stage.innerHTML=top+help('正在向源启核对任务与服务…');
    const refresh=()=>yuanqi(dataset);
    $('yq-refresh').onclick=refresh;
    let r;
    try{r=await apiGet('agent/yuanqi?space=warehouse&dataset='+dataset)}
    catch(e){if(token===generation)stage.innerHTML=top+help(e.message);if(token===generation)$('yq-refresh').onclick=refresh;return}
    if(token!==generation)return;
    if(r.mode==='disabled'){stage.innerHTML=title('源启中台','')+help('当前环境未接入源启，请在 HU 治理工作区查看。');return}
    const live=r.native_ports, write=r.mode==='operate', flow=r.ddp, job=r.dsmp;
    const modules=[
      ['门户','portal','统一入口',['auth','portal_gateway']],
      ['数据集成','exchange2',r.exchange.task_name||'未配置',['exchange']],
      ['数据开发','ddp',flow.flow_name?flow.flow_name+' · V'+flow.version:'未配置',['ddp','query','executor']],
      ['任务调度','datascheduler',job.name?(r.schedule.crontab||'无定时')+(r.schedule.release_state?' · 已上线':' · 未上线'):'未配置',['master','worker','api']],
      ['数据服务','dataapi',r.service.api_id?r.service.api_id+' · 草稿':'未配置',['das','das_core']]
    ];
    const last=r.last_run;
    const choices=[['巡检链路','检查源启中台'+caption+'日批的五个模块、版本、执行状态和配置异常，不做变更。']];
    if(write)choices.push(['配置日批','在 HU 源启创建'+caption+'日批，配置集成、开发、调度与服务草稿，回读核对，不触发执行。'],
      ['采集并核验','请在 HU 对'+caption+'日批用测试适配器采集和汇总，核验服务草稿 SQL。'],
      ['提交调度','在 HU 向源启调度器提交一次'+caption+'日批，回查实例。不要改用适配器。'],
      ['诊断与修复','检查 HU 源启'+caption+'日批，修复允许自动修复的配置问题，重新核对。']);
    stage.innerHTML=top+`<section class="yq-panel"><header><div><small>HU　/　${write?'管理入口':'只读入口'}　·　合成数据</small>
      <h2>${caption}日批</h2></div><div class="yq-tabs">${['deposit','loan'].map((v,i)=>`<a href="#yuanqi?dataset=${v}" aria-current="${v===dataset}">${i?'贷款':'存款'}</a>`).join('')}</div></header>
      <div class="yq-grid">${modules.map(([name,slug,text,checks],i)=>{
        const count=checks.filter(k=>live[k]).length;
        return `<article><small>0${i+1}</small><h3>${name}</h3><p>${attrs(text)}</p><span class="${count===checks.length?'up':''}">${count} / ${checks.length} 后端端口监听</span>
          ${write?'<a target="_blank" rel="noopener noreferrer" href="/'+slug+'/">打开原生页面 '+ico('next')+'</a>':''}</article>`;
      }).join('')}</div>
      <div class="yq-evidence"><div><small>最近一次产出</small><h3>${last.id?attrs(last.engine==='DSMP'?'源启调度':'测试适配器')+' · '+n(last.source_rows)+' 行 → '+n(last.days)+' 天':'暂无已核验产出'}</h3></div>
      <div><small>调度实例</small><h3>${r.instance.id?'#'+attrs(r.instance.id)+' · 状态码 '+attrs(r.instance.state):r.pending.id?'等待执行':'暂无实例'}</h3></div>
      <div><small>配置检查</small><h3>${r.issues.length?attrs(r.issues.join('、')):flow.flow_name?'已通过':'尚未配置'}</h3></div></div>
      <footer><small>DeepSeek Harness</small><div>${choices.map(([label],i)=>`<button class="quiet" data-yq="${i}">${label} ${ico('next')}</button>`).join('')}</div></footer>
      <p class="yq-note">端口监听只反映进程状态。原生执行以调度实例和产出为准。服务草稿需要发布后才能对外调用。</p></section>`;
    $('yq-refresh').onclick=refresh;
    stage.querySelectorAll('[data-yq]').forEach(btn=>btn.onclick=()=>{role='ops';send(choices[Number(btn.dataset.yq)][1])});
  }
  function route(){
    clearGraphic();stage.classList.remove('split');contextKeys=[];
    ++generation;++version;++epoch;clearTimeout(timer);sending=false;
    const [hash,query]=location.hash.slice(1).split('?'),params=new URLSearchParams(query);
    page=Object.hasOwn(nav,hash)||['new','review','chat'].includes(hash)?hash:'home';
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
    if(page==='agents')agents();
    if(tech && page==='yuanqi')yuanqi(params.get('dataset')==='loan'?'loan':'deposit');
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
