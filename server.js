const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const crypto=require('crypto');const {GOOGLE_CLIENT_ID:GID='',UPSTASH_REDIS_REST_URL:RU,UPSTASH_REDIS_REST_TOKEN:RT,SURPRISE_DATE='2027-03-17T00:00:00+06:00'}=process.env;
const GIFTS=require('./public/gifts.js');
const redis=async c=>{const r=await fetch(RU,{method:'POST',headers:{Authorization:'Bearer '+RT},body:JSON.stringify(c)});const j=await r.json();if(j.error)throw Error(j.error);return j.result};
let db={},timer;
// Shudhu Gmail login kora user der data save hoy
const save=()=>{timer=timer||setTimeout(()=>{timer=0;const d=JSON.stringify(Object.fromEntries(Object.entries(db).filter(([k])=>k.startsWith('g:'))));
  if(RU)redis(['SET','adda',d]).catch(e=>console.error('save failed',e.message));else fs.writeFileSync('data.json',d)},3000)};
async function google(cred){
  if(!GID||typeof cred!=='string')return null;
  try{const j=await(await fetch('https://oauth2.googleapis.com/tokeninfo?id_token='+encodeURIComponent(cred))).json();
    return j.aud===GID&&j.sub&&j.exp*1000>Date.now()?'g:'+j.sub:null}catch{return null}
}
const online=pid=>[...users.values()].find(u=>u.sock&&db[u.sock.id]?.pid===pid)?.sock;
const unfriend=(s,pid)=>{s.rec.q=(s.rec.q||[]).filter(o=>o.from!==pid);s.rec.f=s.rec.f.filter(x=>x!==pid);for(const r of Object.values(db))if(r.pid===pid)r.f=r.f.filter(x=>x!==s.rec.pid);save()};
const PASS=12*60e3, AD=15e3;
const page=path.join(__dirname,'public','index.html');
const server=http.createServer((q,r)=>{if(q.url==='/gifts.js'){r.setHeader('Content-Type','text/javascript; charset=utf-8');return fs.createReadStream(path.join(__dirname,'public','gifts.js')).pipe(r)}if(q.url==='/config')return r.end(JSON.stringify({gid:GID,date:SURPRISE_DATE}));if(q.url==='/online')return r.end(String(wss.clients.size));r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(page).pipe(r)});
const wss=new WebSocketServer({server,maxPayload:4096});
const users=new Map(),waiting=new Set(); // id -> data
const get=id=>users.get(id)||users.set(id,{pass:0,reports:new Set(),blocked:new Set(),ban:0}).get(id);
const send=(s,o)=>s&&s.readyState===1&&s.send(JSON.stringify(o));
const fits=(a,b)=>(a.want==='any'||a.want===b.g)&&(b.want==='any'||b.want===a.g)&&!a.u.blocked.has(b.id)&&!b.u.blocked.has(a.id);
function leave(s){
  waiting.delete(s);const p=s.peer;if(!p)return;
  for(const x of [s,p]){x.loved=null;if(x.want!=='any')x.u.pass=Math.max(0,x.u.pass-(Date.now()-x.since));x.peer=null;send(x,{t:'pass',ms:x.u.pass})}
  send(p,{t:'left'});
}
function find(s,want){
  leave(s);if(s.u.ban>Date.now())return send(s,{t:'banned'});
  s.want=(s.u.pass>0&&(want==='m'||want==='f'))?want:'any';
  for(const p of waiting)if(fits(s,p)){
    waiting.delete(p);s.peer=p;p.peer=s;s.since=p.since=Date.now();
    send(s,{t:'match',g:p.g});send(p,{t:'match',g:s.g});return;
  }
  waiting.add(s);send(s,{t:'wait'});
}
wss.on('connection',s=>{
  s.alive=true;s.hits=[];s.on('pong',()=>s.alive=true);s.on('error',()=>{});
  s.on('close',()=>{leave(s);if(s.u&&s.u.sock===s)s.u.sock=null});
  s.on('message',async raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    const now=Date.now();s.hits=s.hits.filter(t=>now-t<5000);if(s.hits.push(now)>15)return;
    if(m.t==='hello'){
      if(s.u||s.busy||typeof m.id!=='string'||m.id.length<20||m.id.length>64||m.id.includes(':')||!['m','f'].includes(m.g))return;
      s.busy=true;const gid=await google(m.cred);if(gid)m.id=gid;if(s.readyState!==1)return;
      s.id=m.id;s.g=m.g;s.u=get(m.id);if(s.u.sock)s.u.sock.close();s.u.sock=s;
      s.rec=db[s.id]||(db[s.id]={pid:crypto.randomUUID(),f:[]});save();
      send(s,{t:'friends',pid:s.rec.pid,list:s.rec.f,login:!!gid});send(s,{t:'coins',n:s.rec.coins||0,min:s.rec.min||0});send(s,{t:'pass',ms:s.u.pass});(s.rec.q||[]).forEach(o=>send(s,o));delete s.rec.q;return save();
    }
    if(!s.u)return;const p=s.peer;s.active=now;
    if(m.t==='gift'){
      const gf=Object.hasOwn(GIFTS,m.g)&&GIFTS[m.g],r=Object.values(db).find(r=>r.pid===m.to);
      if(!gf||!s.rec.f.includes(m.to)||!r||!r.f.includes(s.rec.pid))return;
      if((s.rec.coins||0)<gf[1])return send(s,{t:'poor'});
      s.rec.coins-=gf[1];const o={t:'dm',from:s.rec.pid,text:gf[0],gift:m.g},q=online(m.to);
      if(q)send(q,o);else r.q=[...(r.q||[]),o].slice(-100);save();
      send(s,{...o,from:m.to,mine:true});return send(s,{t:'coins',n:s.rec.coins,min:s.rec.min||0});
    }
    if(m.t==='find')find(s,m.want);
    else if(m.t==='stop')leave(s);
    else if(m.t==='love'&&p){s.loved=p;if(p.loved!==s)return send(p,{t:'asked'});
      for(const [a,b] of [[s,p],[p,s]]){if(!a.rec.f.includes(b.rec.pid))a.rec.f.push(b.rec.pid);send(a,{t:'private',pid:b.rec.pid})}save()}
    else if(m.t==='reject'&&p&&p.loved===s){p.loved=null;send(p,{t:'rejected'})}
    else if(m.t==='dm'&&typeof m.to==='string'&&typeof m.text==='string'&&m.text.trim()){
      const r=Object.values(db).find(r=>r.pid===m.to);
      if(!s.rec.f.includes(m.to)||!r||!r.f.includes(s.rec.pid))return send(s,{t:'gone',pid:m.to});
      const o={t:'dm',from:s.rec.pid,text:m.text.slice(0,500)},q=online(m.to);
      if(q)send(q,o);else{r.q=[...(r.q||[]),o].slice(-100);save()}
      send(s,{t:'dm',from:m.to,text:o.text,mine:true})}
    else if(m.t==='unfriend'&&typeof m.pid==='string')unfriend(s,m.pid);
    else if(m.t==='msg'&&p&&typeof m.text==='string'&&m.text.trim()){
      const o={t:'msg',mid:String(m.mid).slice(0,40),text:m.text.slice(0,500)};send(p,o);send(s,{...o,mine:true});
    }else if(m.t==='react'&&p){const o={t:'react',mid:String(m.mid).slice(0,40)};send(p,o);send(s,o)}
    else if(m.t==='theme'&&['insta','funny','angry','love','weather'].includes(m.th)){
      const q=typeof m.to==='string'?(s.rec.f.includes(m.to)&&online(m.to)):p;if(q)send(q,{t:'theme',th:m.th,from:typeof m.to==='string'?s.rec.pid:null})}
    else if(m.t==='typing')send(p,{t:'typing'});
    else if(m.t==='report'&&p){
      s.u.blocked.add(p.id);unfriend(s,p.rec.pid);p.u.reports.add(s.id);
      if(p.u.reports.size>=3){p.u.ban=now+864e5;p.u.reports.clear();send(p,{t:'banned'})}
      leave(s);
    }
    else if(m.t==='adStart')s.ad=now;
    // Ashol ad network boshale ekhane tader server-side verification jog korben
    else if(m.t==='adDone'&&s.ad&&now-s.ad>=AD-2000){s.ad=0;s.u.pass+=PASS;send(s,{t:'pass',ms:s.u.pass})}
  });
});
setInterval(()=>wss.clients.forEach(s=>{if(!s.alive)return s.terminate();s.alive=false;s.ping()}),30e3);
setInterval(()=>wss.clients.forEach(s=>{
  if(!s.rec||Date.now()-s.active>3e5)return; // 5 min chup thakle time gona hoy na
  s.rec.min=(s.rec.min||0)+1;if(s.rec.min>=30){s.rec.min=0;s.rec.coins=(s.rec.coins||0)+100}send(s,{t:'coins',n:s.rec.coins||0,min:s.rec.min});save();
}),6e4);
(async()=>{if(RU)db=JSON.parse(await redis(['GET','adda'])||'{}');else try{db=JSON.parse(fs.readFileSync('data.json'))}catch{}
server.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
})();
