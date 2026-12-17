/* 资产目录 DIM 维护页 */
const DimEditor = (() => {
  const {esc, apiGet, apiPost, openModal, toast, fmtInt} = Platform;
  const el = id => document.getElementById(id);
  const terms = {
    field_code:'字段实值',field_label:'字段中文释义',ref_standard:'转码参考标准',ref_code:'参考标准码',evidence:'释义依据',standard_no:'标准编号', standard_name:'标准名称', dw_code:'标准码', dw_comment:'中文含义',
    rmak:'备注', data_src:'来源', dwd_table:'DWD 表', dwd_table_name:'表中文名',
    dwd_column:'DWD 字段', dwd_column_name:'字段中文名', ods_sys:'来源系统',
    ods_table:'ODS 表', ods_table_name:'表中文名', ods_column:'ODS 字段',
    ods_code:'源代码', ods_comment:'源码中文含义', dwd_code:'目标标准码', dwd_comment:'目标码释义',
    etl_date:'采集日期', dim:'维度字段', dim_name:'维度名称'
  };
  const required = {standard:['standard_no','standard_name','dw_code','dw_comment'],
    values:['dwd_table','dwd_column','field_code','field_label','evidence'],
    ods_values:['ods_table','ods_column','field_code','field_label','evidence'],
    dwd:['dwd_table','dwd_column'], ods:['ods_sys','ods_table','ods_column','ods_code','ods_comment','standard_no','dwd_code'],
    dws:['dim','standard_no']};
  let current, request = 0, timer, preset = {};
  async function load(page=1, refresh=false) {
    const id = ++request, kind = el('dim-kind').value;
    const params = new URLSearchParams({q:el('dim-q').value, page, refresh, issues:el('dim-issues').checked});
    el('dim-binding-wrap').hidden = kind !== 'dwd';
    if (kind === 'dwd') params.set('binding',el('dim-binding').value);
    current = null;
    el('dim-add').disabled = true;
    el('dim-meta').textContent = '读取中…';
    el('dim-rows').replaceChildren(); el('dim-pager').replaceChildren();
    try {
      const d = await apiGet('assets/dim/'+kind+'?'+params);
      if (id !== request) return;
      current = d; el('dim-add').disabled=false;
      el('dim-meta').textContent = d.table+' · '+fmtInt(d.total)+' 条';
      el('dim-rows').innerHTML = d.items.length ? '<table><thead><tr><th>维护</th><th>校验</th>'+
        d.columns.map(k=>'<th>'+esc(terms[k]||k)+'</th>').join('')+'</tr></thead><tbody>'+
        d.items.map((r,i)=>'<tr><td><button class="link-sm" data-edit="'+i+'">编辑</button>'+
          ((kind==='dwd' && d.physical[i]) || kind==='ods_values' ? ' · <button class="link-sm" data-profile="'+i+'">枚举分布</button>' : '')+'</td>'+
          '<td>'+ (d.problems[i] ? '<span class="enum-warning">'+esc(d.problems[i])+'</span>' : '—')+'</td>'+
          d.columns.map(k=>'<td>'+esc(r[k] ?? '—')+'</td>').join('')+'</tr>').join('')+'</tbody></table>' : '<div class="empty">无匹配记录</div>';
      const pages = Math.max(1,Math.ceil(d.total/40));
      el('dim-pager').innerHTML = `<button class="btn ghost sm" data-page="${d.page-1}" ${d.page<=1?'disabled':''}>上一页</button><span>${d.page} / ${pages}</span><button class="btn ghost sm" data-page="${d.page+1}" ${d.page>=pages?'disabled':''}>下一页</button>`;
    } catch(e) {
      if(id===request)el('dim-meta').textContent=e.message;
    }
  }
  function edit(before) {
    if(!current)return;
    const {columns, table}=current, kind=el('dim-kind').value;
    const initial=before || preset;
    const {mask}=openModal({
      title:(before?'编辑':'新增')+' · '+table, wide:true, okText:'保存到 DIM',
      bodyHtml:'<div class="form-grid">'+columns.map(k=>`<div class="form-fld"><label for="dim-field-${k}">${esc(terms[k]||k)}${required[kind].includes(k)?' *':''}</label><input id="dim-field-${k}" data-k="${k}" value="${esc(initial[k] ?? '')}"></div>`).join('')+'</div>',
      onSubmit:async m=>{
        const after={};
        for(const i of m.querySelectorAll('[data-k]')){
          const k=i.dataset.k;
          after[k]=i.value==='' && initial[k]==null ? null : i.value;
          if(required[kind].includes(k) && !i.value.trim()){i.focus();throw Error('请填写'+terms[k]);}
        }
        const saved=await apiPost('assets/dim/'+kind,{before,after});
        toast(saved.changed?'DIM 已保存并回读':'记录与数据库一致',true);await load(current?.page || 1,true);
      }
    });
    if(before) {
      const btn=document.createElement('button');btn.type='button';btn.className='btn ghost sm';btn.textContent='删除此行';
      btn.onclick=()=>{
        openModal({title:'删除 DIM 记录',bodyHtml:`<p>${esc(table)}</p><p>${esc(columns.map(k=>before[k]).filter(Boolean).join(' · '))}</p>`,okText:'确认删除',
          onSubmit:async()=>{await apiPost('assets/dim/'+kind,{before,after:null});await load(1,true);toast('已删除该行',true);}});
      };
      mask.querySelector('.modal-ft').prepend(btn);
    }
  }
  function focusField(t,c,kind=t.schema) {
    preset=kind==='ods'?{ods_sys:t.table.split('_')[1]?.toUpperCase(),ods_table:t.table.toUpperCase(),ods_table_name:t.cn,ods_column:c.name}:
      {dwd_table:t.table.toUpperCase(),dwd_table_name:t.cn,dwd_column:c.name,dwd_column_name:c.cn};
    if(kind==='values')preset={dwd_table:t.table.toUpperCase(),dwd_column:c.name};
    if(kind==='ods_values')preset={ods_table:t.table.toUpperCase(),ods_column:c.name};
    el('dim-binding').value='live';
    el('dim-kind').value=kind;el('dim-q').value=(kind==='ods_values'?t.table:t.table.replace(/^ods_[^_]+_/i,''))+' '+c.name;
    el('dim-issues').checked=false;switchTab('dim');
  }
  function focusStandard(no) {
    preset = {};
    el('dim-kind').value = 'standard';
    el('dim-q').value = no;
    el('dim-issues').checked = false;
    switchTab('dim');
  }
  function markField(t,c,refresh) {
    const row = {dwd_table:t.table.toUpperCase(), dwd_table_name:(t.cn || '').slice(0,60),
      dwd_column:c.name.toUpperCase(), dwd_column_name:(c.cn || '').slice(0,60), standard_no:null};
    openModal({title:'标记 DWD 码值字段',bodyHtml:'<p>'+esc(t.table)+'.'+esc(c.name)+'</p><p>保存后可查看实际枚举分布，并可随时补充引用标准。</p>',
      okText:'保存到 DIM',onSubmit:async()=>{
        await apiPost('assets/dim/dwd',{before:null,after:row});
        await refresh();toast('已标记为码值字段',true);
      }});
  }
  function init(){
    const hash=new URLSearchParams(location.hash.slice(1));
    if(hash.get('kind')==='dwd')el('dim-kind').value='dwd';
    el('dim-binding').onchange=()=>load();
    el('dim-kind').onchange=()=>{preset={};el('dim-q').value='';load();};
    el('dim-q').oninput=()=>{clearTimeout(timer);timer=setTimeout(()=>load(),180);};
    el('dim-issues').onchange=()=>load();
    el('dim-refresh').onclick=()=>load(1,true);
    el('dim-add').onclick=()=>edit(null);
    el('dim-rows').onclick=e=>{
      if (!current) return;
      const profile=e.target.closest('[data-profile]');
      if (profile) {
        const row=current.items[Number(profile.dataset.profile)];
        if (el('dim-kind').value === 'ods_values') {
          showDistribution({schema:'ods',table:row.ods_table.toLowerCase()},row.ods_column);
        } else {
          showDistribution({schema:'dwd',table:row.dwd_table.toLowerCase()},row.dwd_column);
        }
        return;
      }
      const editButton=e.target.closest('[data-edit]');
      if(editButton)edit(current.items[Number(editButton.dataset.edit)]);
    };
    el('dim-pager').onclick=e=>{const b=e.target.closest('[data-page]');if(b)load(Number(b.dataset.page));};
  }
  return {load,init,focusField,focusStandard,markField};
})();
