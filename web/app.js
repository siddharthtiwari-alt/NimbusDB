'use strict';
const $ = id => document.getElementById(id);
const element = (parent,tag,text,cls='') => {
  const node = document.createElement(tag);
  node.textContent = text;
  node.className = cls;
  parent.append(node);
  return node;
};
const fmt = n => n == null ? '—' : n.toFixed(2);
let running = false, pending = false;

function plot(id, samples, series) {
  const canvas = $(id), w=canvas.clientWidth, h=canvas.clientHeight;
  const scale = window.devicePixelRatio || 1;
  canvas.width = w*scale;
  canvas.height = h*scale;
  const ctx = canvas.getContext('2d');
  ctx.scale(scale,scale);
  ctx.font = '11px Consolas, monospace';
  const max = Math.max(1,...samples.flatMap(s=>series.map(([key])=>s[key]||0)));
  const top = Math.ceil(max/4)*4;
  const x = i=>40+(w-54)*i/59, y = v=>h-24-(h-34)*v/top;
  ctx.fillStyle='#93a6bd';
  ctx.strokeStyle='#233345';
  for(let j=0;j<=4;j++){
    let v=top*j/4;
    ctx.fillText(v,1,y(v)+4);
    ctx.beginPath();ctx.moveTo(x(0),y(v));ctx.lineTo(x(59),y(v));ctx.stroke();
  }
  ctx.textAlign='center';
  for(let t of [0,15,30,45,60])ctx.fillText(t ? '-'+t+'s':'now',x(59-t*59/60),h-4);
  for(const [key,color] of series){
    ctx.lineWidth=2;
    ctx.strokeStyle=color;
    ctx.beginPath();
    let next=false;
    samples.forEach((s,i)=>{
      if(s[key]==null){next=false;return;}
      const px=x(60-samples.length+i),py=y(s[key]);
      if(next)ctx.lineTo(px,py);
      else ctx.moveTo(px,py);
      ctx.fillStyle=color;
      ctx.fillRect(px-1.5,py-1.5,3,3);
      next=true;
    });
    ctx.stroke();
    if(id==='rate' && samples.length){
      ctx.lineTo(x(59),y(0));ctx.lineTo(x(60-samples.length),y(0));ctx.closePath();
      const gradient=ctx.createLinearGradient(0,0,0,h);
      gradient.addColorStop(0,'#59e4bf4d');gradient.addColorStop(1,'#59e4bf00');
      ctx.fillStyle=gradient;ctx.fill();
    }
  }
  if(!samples.some(s=>s.ok)){
    ctx.fillStyle='#92a6bc';ctx.fillText('Waiting for writes',w/2,h/2-9);
  }
}

function render(s){
  const c=s.current, states=Object.entries(s.nodes);
  running=s.running;
  if(running){
    $('clients').value=String(c.clients);
    $('duration').value=String(c.target_s);
  }
  const up=states.filter(([,v])=>v.ROLE!=='UNREACHABLE').length;
  const fresh=s.age!==null && s.age<3;
  $('live').textContent=fresh?'Live · 1s refresh':'Waiting for probes';
  $('live').className=fresh?'good':'';
  $('health').textContent=fresh?up+' / 3 REACHABLE':'STALE';
  $('action').textContent=running?'Stop test':'Start test';
  $('action').className=running?'stop':'';
  for(let id of ['clients','duration'])$(id).disabled=running;
  $('progress').textContent=c.run?'Run #'+c.run+' · '+c.clients+' clients · '+c.ok.toLocaleString()+' writes · '+c.seconds.toFixed(1)+' / '+c.target_s+' s':'INCR · shared counter';
  const cards=$('cards');cards.replaceChildren();
  for(const [name,value,unit] of [['Throughput',fmt(c.rate),'ops/s'],['P50 · Median',fmt(c.p50),'ms'],['P95 · 95th percentile',fmt(c.p95),'ms'],['P99 · 99th percentile',fmt(c.p99),'ms'],['Errors',c.errors,'of '+(c.ok+c.errors).toLocaleString()]]){
    const card=element(cards,'div',name,'card');
    element(element(card,'b',value),'span',' '+unit);
  }
  plot('rate',s.history,[['rate','#59e4bf']]);
  plot('latency',s.history,[['p99','#ffa886'],['p95','#b49aff'],['p50','#59e4bf']]);
  $('nodes').replaceChildren();
  for(const [name,v] of states){
    const row=element($('nodes'),'tr','');
    element(row,'td',name);
    element(row,'td',v.ROLE.toLowerCase(),v.ROLE==='LEADER'?'leader':v.ROLE==='UNREACHABLE'?'bad':'');
    for(const n of [v.TERM,v.COMMIT,v.APPLIED,v.WORKERS && v.BUSY+'/'+v.WORKERS,v.CAPACITY && v.QUEUED+'/'+v.CAPACITY])element(row,'td',n??'—');
  }
  $('events').replaceChildren();
  for(const [t,msg] of s.events){
    const line=element($('events'),'div','');
    element(line,'time',t);line.append(msg);
  }
  $('runs').replaceChildren();$('empty').hidden=s.runs.length>0;
  for(const r of s.runs){
    const row=element($('runs'),'tr','');
    for(const n of ['#'+r.run,r.clients,r.seconds.toFixed(1)+'s',r.ok,r.errors,fmt(r.rate),fmt(r.p50),fmt(r.p95),fmt(r.p99)])element(row,'td',n);
    element(row,'td',(r.stopped?'Stopped · ':'')+(r.verified?'Verified':'Check failed'),r.verified?'ok':'bad');
    if(r.errors)row.title=JSON.stringify(r.reasons);
  }
}
async function refresh(){
  try{
    const response=await fetch('/state',{signal:AbortSignal.timeout(3500)});
    if(!response.ok)throw Error();
    render(await response.json());
    $('action').disabled=pending;
  }catch{
    $('live').textContent='Offline · data frozen';$('live').className='';
    $('health').textContent='STALE';$('action').disabled=true;
  }
}
$('action').onclick=async()=>{
  pending=true;$('action').disabled=true;$('message').textContent='';
  try{
    const path=running?'/stop':'/run/'+$('clients').value+'/'+$('duration').value;
    const res=await fetch(path,{method:'POST',headers:{'X-Nimbus':'lab'}});
    if(!res.ok)throw Error();
  }catch{$('message').textContent='Request failed. Check the active run and terminal.';}
  pending=false;await refresh();
};
async function poll(){await refresh();setTimeout(poll,1000);}
poll();
