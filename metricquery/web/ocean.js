/* Two independent light sculptures. Geometry and optics are drawn locally at device resolution.
 * Coordinates are relative to a 1000 × 600 stage. Only the luminous current moves between frames. */
(() => {
  const node = document.querySelector('#light'), front = document.querySelector('#current');
  const C = node.getContext('2d'), F = front.getContext('2d'), tech = Platform.warehouse;
  const {sin, cos, PI, pow, abs, floor} = Math;
  let seed = 19403;
  function rand(){ seed = seed * 16807 % 2147483647; return seed / 2147483647; }
  const scatter = () => (rand()+rand()+rand()+rand()-2);
  const color = tech ? ['#28e7de','#3f85ff','#89ffe5','#70eafa'] : ['#298aff','#6951ff','#55dfff','#c7efff'];
  const point = (x,y,r,tint,a=1) => {
    C.fillStyle=tint; C.globalAlpha=a; C.fillRect(x-r/2,y-r/2,r,r);
  };
  function stroke(coords,tint,a,w=1,ctx=C){
    ctx.beginPath();
    coords.forEach(([x,y],i)=>i ? ctx.lineTo(x,y) : ctx.moveTo(x,y));
    ctx.strokeStyle=tint; ctx.globalAlpha=Math.min(a,1); ctx.lineWidth=w; ctx.stroke();
  }
  function haze(ctx,x,y,r,tint,a,aspect=1){
    ctx.save(); ctx.translate(x,y);ctx.scale(1,aspect);
    const g=ctx.createRadialGradient(0,0,0,0,0,r);
    g.addColorStop(0,tint);g.addColorStop(.42,tint+'62');g.addColorStop(1,tint+'00');
    ctx.fillStyle=g;ctx.globalAlpha=a;ctx.fillRect(-r,-r,r*2,r*2);ctx.restore();
  }
  function star(x,y,r,c,ctx=C){
    haze(ctx,x,y,r*7,c,.52);haze(ctx,x,y,r*14,c,.55,.075);
    haze(ctx,x,y,r*2,'#e8ffff',.85);
    ctx.beginPath();ctx.arc(x,y,r*.6,0,2*PI);ctx.fillStyle='#eaffff';ctx.globalAlpha=1;ctx.fill();
  }
  const lerp = (a,b,t) => a.map((v,i)=>v+(b[i]-v)*t);
  const particles=[];
  function flow(path,n,style){
    for(let i=0;i<n;i++) particles.push({path,u:rand(),v:(.02+rand()*.066),r:.55+rand()**3*2.1,style});
  }
  function space(){
    haze(C,510,300,465,color[0],.19,.77);
    haze(C,660,333,425,color[1],.22,.54);
    for(let i=0;i<2300;i++){
      const x=rand()*1000,y=rand()*590;
      point(x,y,.4+rand()**4*1.7,color[floor(rand()*4)],rand()*.62);
      if(i%90===0) star(x,y,.4+rand()*.95,color[2]);
    }
    for(let j=0;j<4;j++){
      const strand=(t,k=0)=>[1110*t-60,418+j*17+56*sin(t*6+j*.38)+48*sin(t*3.8-.4)+k*(.38+.31*cos(t*15+j))];
      for(let i=0;i<2400;i++){
        const [x,y]=strand(rand(),scatter()*65);
        point(x,y,.4+rand()*1.6,color[j],.13+rand()*.48);
      }
      for(let i=-9;i<10;i++){
        stroke(Array.from({length:120},(_,k)=>strand(k/119,i*4)),color[j],.065,.7);
      }
      flow(t=>strand(t,scatterSeed(j)*12),8,color[j]);
    }
    function scatterSeed(j){return sin(j*6.12)}
  }
  // Each pair of Bézier curves bounds a separate surface of the whale.
  function curve(v,t){
    const n=(v.length-2)/6, i=Math.min(n-1,floor(t*n)), a=t*n-i,b=1-a;
    return [0,1].map(k=>{const s=i*6+k;return b*b*b*v[s]+3*b*b*a*v[s+2]+3*b*a*a*v[s+4]+a*a*a*v[s+6]});
  }
  function skin(top,base,count,colors,belly=false){
    const sample=(u,v)=>{
      const s=.5-.5*cos(PI*v);
      const [x,y]=lerp(curve(top,u),curve(base,u),s);
      const z=sin(PI*v)*sin(PI*u);
      return [x-z*13,y+z*(6*sin(u*8+v*5)+4*sin(u*12))];
    };
    const cache=Array.from({length:241},(_,i)=>[curve(top,i/240),curve(base,i/240)]);
    for(let i=0;i<170;i++){
      const v=i/169;
      const points=cache.map(([lo,hi])=>lerp(lo,hi,v));
      stroke(points,colors[1],.055,2.4);
    }
    for(let i=0;i<count;i++){
      const u=rand(),v=rand(),[x,y]=sample(u,v);
      const caustic=.5+.5*cos(u*18+sin(v*13)*2-v*7);
      const power=rand()**2*(.45+caustic*.65);
      const glint=rand();
      const tint=colors[glint>.95?3:v<.18 || v>.88?2:caustic>.6?0:1];
      const spread=(glint>.92 ? 24:2.1)*(.4+u);
      point(x+scatter()*spread,y+scatter()*spread,rand()**4*1.65+.46,tint,Math.min(1,power+.08));
      if(i%1300===0) star(x,y,rand()*1.65+.32,tint);
    }
    for(let j=0;j<90;j++){
      const v=rand(),length=.18+rand()*.81,start=rand()*(1-length);
      stroke(Array.from({length:88},(_,i)=>sample(start+length*i/87,v)),colors[j%4],rand()*.3,.45+rand()*.45);
    }
    if(belly) for(let j=0;j<15;j++){
      const v=(j+1)/16;
      stroke(Array.from({length:120},(_,i)=>sample(i/136,v)),colors[3],.44,.83);
    }
    const rows=10,cols=30;
    let last;
    for(let j=0;j<=rows;j++){
      const line=Array.from({length:cols+1},(_,i)=>sample(Math.min(1,(i+rand()*.8)/cols),Math.min(1,(j+rand()*.8)/rows)));
      if(last) line.forEach((p,i)=>{
        stroke([last[i],p,last[i+1]||p],colors[2],rand()*.24,.68);
        if(i%3===0) point(...p,1.9,colors[3],.74);
      });
      last=line;
    }
    for(const v of [0,1]){
      const rim=Array.from({length:221},(_,i)=>sample(i/220,v));
      stroke(rim,colors[2],.32,3);stroke(rim,colors[3],.75,.95);
    }
    for(let n=0;n<6;n++){const v=rand();flow(t=>sample(t,v),3,colors[n%4]);}
  }
  function whale(){
    const sea=['#328fff','#1747df','#43cfff','#ccfcff'];
    const ice=['#41b7ff','#346bfb','#85dfff','#dbfbff'];
    const violet=['#7061ff','#2934dc','#83a3ff','#dedaff'];
    // curving wake and luminous streams
    for(let n=0;n<84;n++){
      const k=scatter(), y=rand()*80;
      const stream=t=>[465+t*632,236+y+sin(t*4.6+k*.7)*51+k*(26+t*95)];
      stroke(Array.from({length:84},(_,i)=>stream(i/83)),color[n%4],rand()*.15,.68);
      if(n%7===0) flow(stream,3,color[n%4]);
      for(let j=0;j<95;j++){
        const t=rand(), [x,yy]=stream(t);
        point(x,yy+scatter()*7,rand()*1.85,color[n%4],rand()*.62);
      }
    }
    skin([305,236,314,309,254,350,194,366],[406,262,352,331,296,365,194,366],4900,sea);
    skin([568,199,601,196,633,190,651,205],[568,199,602,209,608,227,624,231],1300,sea);
    const upper=[119,157,160,104,303,83,398,108,523,132,622,271,744,261,788,259,812,233,825,197];
    const jaw=[119,157,123,191,251,217,325,211,460,202,596,304,740,286,809,277,829,243,841,211];
    const throat=[119,157,116,205,206,278,328,293,472,310,594,310,743,286,805,277,828,249,841,211];
    skin(upper,jaw,48000,sea);
    skin(jaw,throat,23000,ice,true);
    skin([825,198,813,135,731,170,684,99],[846,208,865,94,762,130,684,99],7100,violet);
    skin([826,202,829,138,880,123,901,111,916,104,935,88,941,76],
         [839,215,849,187,868,205,908,174,932,156,942,97,941,76],7800,ice);
    skin([361,232,417,220,468,273,510,317,541,351,590,391,631,406],
         [361,232,385,273,410,325,470,359,513,385,594,413,631,406],13600,sea);
    haze(C,210,151,155,'#29aafc',.24,.43);
    haze(C,455,301,193,'#054add',.38,.47);
    star(307,196,4.4,'#21e4ff');star(167,128,3.2,'#54dfff');star(828,218,2.4,'#6e96ff');
    star(512,361,2.6,'#79aaff');
  }
  function lattice(){
    const project=([x,y,z])=>[510+(x-y)*131,264+(x+y)*55-z*144];
    const paths=(p,q,tint,a,w)=>{stroke([project(p),project(q)],tint,a,w)};
    for(let j=0;j<4;j++){
      const r=305+j*26;
      const orbit=t=>[510+r*cos(t*2*PI),366+r*.36*sin(t*2*PI)];
      stroke(Array.from({length:241},(_,i)=>orbit(i/240)),color[j],.38,.75);
      flow(orbit,6,color[j]);
      for(let i=0;i<800;i++){
        const [x,y]=orbit(rand());
        point(x+scatter()*9,y+scatter()*6,rand()*2.2,color[j],.5);
      }
    }
    for(let z=-1;z<=1;z+=.5){
      const s=.93;
      const corners=[[s,s,z],[-s,s,z],[-s,-s,z],[s,-s,z]];
      for(let i=0;i<4;i++){
        const a=corners[i],b=corners[(i+1)%4];
        paths(a,b,color[0],.25,5);paths(a,b,color[2],.86,1);
        paths(a,[a[0],a[1],-1],color[0],.38,.85);
        star(...project(a),2.9,color[0]);
        flow(t=>project(lerp(a,b,t)),3,color[3]);
        for(let k=0;k<36;k++){
          const h=k/35;
          const p=lerp(a,b,h);
          const q=[p[0],p[1],z-.071];
          paths(p,q,color[3],.6,.58);
          if(i<2) paths(p,lerp(corners[(i+3)%4],corners[(i+2)%4],h),color[0],.18,.58);
        }
      }
      for(let i=0;i<5400;i++){
        const p=project([(rand()-.5)*s*2,(rand()-.5)*s*2,z+scatter()*.05]);
        point(...p,rand()*1.8,color[i%4],rand()*.78);
      }
    }
    for(let i=0;i<190;i++){
      const a=[rand()*1.85-.93,rand()*1.85-.93,1];
      const [x,y]=project(a);
      stroke([[x,y],[x,y-rand()**3*85]],color[0],rand()*.5,.7);
    }
    for(let i=0;i<38;i++){
      const s=i%2?1:-1;
      const x=rand()*180+370,y=rand()*235+104;
      const circuit=[[510+s*165,y+64],[510+s*248,y+34],[510+s*300,y+34],[510+s*x,y+111]];
      stroke(circuit,color[i%3],.33,.9);
      star(...circuit[1],1.2,color[0]);
    }
    haze(C,510,258,165,'#13fed6',.66);
    for(let i=0;i<3400;i++){
      const angle=rand()*2*PI, z=rand()*2-1,r=75*Math.sqrt(1-z*z);
      point(510+cos(angle)*r,260+75*z,rand()*2.4,color[i%4],.8);
    }
    star(510,262,9,color[0]);
  }
  const scale=Math.min(2,Math.max(1.25,devicePixelRatio));
  for(const ctx of [C,F]){
    ctx.canvas.width=1000*scale;ctx.canvas.height=600*scale;
    ctx.scale(scale,scale);ctx.globalCompositeOperation='lighter';
  }
  space();
  tech?lattice():whale();
  C.save(); C.globalAlpha=.42; C.filter='blur('+6*scale+'px)'; C.drawImage(node,0,0,1000,600); C.restore();
  const reduced=matchMedia('(prefers-reduced-motion: reduce)');
  const control=document.querySelector('#motion');
  let paused=reduced.matches, visible=true, token, previous=0, elapsed=0;
  function frame(time){
    token=requestAnimationFrame(frame);
    if(time-previous<40)return;
    elapsed+=Math.min(time-previous,80)/1000;previous=time;
    F.clearRect(0,0,1000,600);
    for(const {path,u,v,r,style} of particles){
      const t=(elapsed*v+u)%1,p=path(t);
      stroke([path(Math.max(0,t-.015)),p],style,.45,r*.56,F);
      haze(F,...p,r*5,style,.6);haze(F,...p,r*1.42,'#f6ffff',.98);
    }
  }
  function refresh(){
    cancelAnimationFrame(token);
    document.body.classList.toggle('still',paused);
    control.setAttribute('aria-label',paused?'播放光流':'暂停光流');
    control.title=control.getAttribute('aria-label');
    if(!paused && visible && !document.hidden) token=requestAnimationFrame(frame);
  }
  control.onclick=()=>{paused=!paused;refresh()};
  reduced.onchange=e=>{paused=e.matches;refresh()};
  document.addEventListener('visibilitychange',refresh);
  new IntersectionObserver(([e])=>{visible=e.isIntersecting;refresh()}).observe(node);
  refresh();
})();
