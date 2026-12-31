// ব্যাটেল মোডের লাইভ সার্ভার (WebSocket)। কোনো বাড়তি প্যাকেজ লাগে না: node server.js
// ঘর (ম্যাপ), সবার অবস্থান, আঘাত আর রাউন্ডের সময় এখানে থাকে; বট চালায় ঘরের একজনের ফোন (host)
const http=require('http'),crypto=require('crypto');
const PORT=process.env.PORT||8080;
const ROOM_SIZE=50,MAX_ROOMS=40,BOTS=7,JOIN=150,TICK=50,MAX_CONN=600;
// শুধু নিজের সাইট থেকে ঢুকতে দিতে চাইলে: ORIGIN=https://example.com
const ORIGIN=process.env.ORIGIN||'';
const rooms=new Map();let conns=0,ver=0;
const now=()=>Date.now()/1000;

const LIM=[[-100,100],[-5,40],[-100,100],[-7,7],[-2,2],[0,11],[0,100],[0,1e9],[0,1e9]];
function clean(s){if(!Array.isArray(s)||s.length!==10)return null;const o=[];
 for(let i=0;i<9;i++){const v=s[i];if(typeof v!=='number'||!Number.isFinite(v))return null;o.push(Math.round(Math.max(LIM[i][0],Math.min(LIM[i][1],v))*100)/100)}
 o.push(/^([0-9a-f]{8}|bot[0-9])$/.test(s[9])?s[9]:'');return o}

// ---- WebSocket ফ্রেম ----
function frame(op,data){const n=data.length,h=n<126?Buffer.from([128|op,n]):n<65536?Buffer.from([128|op,126,n>>8,n&255]):null;
 if(h)return Buffer.concat([h,data]);const b=Buffer.alloc(10);b[0]=128|op;b[1]=127;b.writeBigUInt64BE(BigInt(n),2);return Buffer.concat([b,data])}
const send=(c,obj)=>{if(!c.dead)c.sock.write(frame(1,Buffer.from(JSON.stringify(obj))))};
function close(c){if(c.dead)return;c.dead=true;conns--;c.sock.destroy();leave(c)}
function read(c,chunk){c.buf=Buffer.concat([c.buf,chunk]);if(c.buf.length>32768)return close(c);
 while(c.buf.length>=2){const b=c.buf,fin=b[0]&128,op=b[0]&15,masked=b[1]&128;let n=b[1]&127,p=2;
  if(n===126){if(b.length<4)return;n=b.readUInt16BE(2);p=4}else if(n===127)return close(c);
  if(!masked||!fin||n>8000)return close(c);if(b.length<p+4+n)return;
  const key=b.subarray(p,p+4),data=Buffer.from(b.subarray(p+4,p+4+n));for(let i=0;i<n;i++)data[i]^=key[i&3];
  c.buf=b.subarray(p+4+n);c.seen=now();
  if(op===8)return close(c);if(op===9)c.sock.write(frame(10,data));
  else if(op===1){let m;try{m=JSON.parse(data.toString())}catch{return close(c)}if(m&&typeof m==='object')message(c,m);if(c.dead)return}}}

// ---- ঘর ----
// ঘর = একটা ম্যাচ। ম্যাচ শেষ হয়ে গেলে বা অনেক দেরি হলে নতুন কাউকে সেখানে পাঠানো হয় না
const open=r=>r.p.size<ROOM_SIZE&&!r.done&&now()-r.t0<JOIN&&[...r.p.values()].some(c=>c.s&&c.s[6]>0);
function pick(want,skip){const w=rooms.get(want);if(w&&w.p.size<ROOM_SIZE)return w;   // সংযোগ কেটে ফিরলে আগের ম্যাচে
 for(let i=1;i<=MAX_ROOMS;i++){const r=rooms.get(i);if(r&&i!==skip&&open(r))return r}
 for(let i=1;i<=MAX_ROOMS;i++)if(!rooms.has(i)){const r={no:i,t0:now(),p:new Map(),host:null,b:[],br:-1,done:false};rooms.set(i,r);return r}
 return null}
function leave(c){const r=c.room;if(!r)return;r.p.delete(c.id);c.room=null;if(!r.p.size)rooms.delete(r.no)}
function elect(r){const h=r.p.get(r.host);if(h&&!h.bg)return;
 let best=null;for(const c of r.p.values())if(!c.bg&&(!best||c.join<best.join))best=c;
 r.host=best?best.id:(h?h.id:r.p.keys().next().value)}
function message(c,m){
 // প্রতি সেকেন্ডে সর্বোচ্চ ৪০টা বার্তা
 const t=now();if(t-c.win>1){c.win=t;c.count=0;c.hits=0}if(++c.count>40)return;
 const s=clean(m.s);if(!s||!/^[0-9a-f]{8}$/.test(m.id))return;
 if(!c.room){const r=pick(Number(m.r)||0,Number(m.x)||0);if(!r)return close(c);
  const old=r.p.get(m.id);if(old){if(old.key!==m.key)return close(c);close(old)}
  if(!rooms.has(r.no))rooms.set(r.no,r);
  c.id=m.id;c.key=String(m.key||'').slice(0,40);c.room=r;c.join=t;r.p.set(c.id,c)}
 if(m.id!==c.id)return;const r=c.room;
 c.g=m.g==='f'?'f':'m';c.bg=!!m.bg;
 const sig=s.join()+c.g;if(sig!==c.sig){c.sig=sig;c.s=s;c.v=++ver;c.st=t}
 elect(r);const host=r.host===c.id,round=0;
 if(host&&m.end&&t-r.t0>5)r.done=true;
 if(host&&Array.isArray(m.b)&&m.br===round){if(r.br!==round){r.br=round;r.b=[]}
  m.b.slice(0,BOTS).forEach((x,i)=>{const q=clean(x);if(!q)return;const k=q.join(),o=r.b[i];if(!o||o.k!==k)r.b[i]={k,s:q,v:++ver,st:t}})}
 // আঘাত সাথে সাথে পৌঁছে যায়: [কাকে, কত, কোন বট মেরেছে]
 for(const h of Array.isArray(m.hits)?m.hits.slice(0,24):[]){
  if(!Array.isArray(h)||typeof h[1]!=='number'||++c.hits>(host?60:15))continue;
  const to=String(h[0]),dmg=Math.max(1,Math.min(80,Math.round(h[1]))),from=host&&/^bot[0-9]$/.test(h[2])?h[2]:c.id;
  if(/^bot[0-9]$/.test(to)){const o=r.p.get(r.host);if(!host&&o)send(o,{hits:[[from,dmg,to]]})}
  else{const o=r.p.get(to);if(o&&o!==c)send(o,{hits:[[from,dmg]]})}}}

// ---- সময়মতো সবাইকে পাঠানো: শুধু যা বদলেছে ----
function tick(r){const t=now(),round=0,rt=t-r.t0,seed=Math.floor(r.t0*7)%1000000,ids=[...r.p.keys()];
 // ঘরে লোক বেশি হলে একটু কম ঘনঘন
 r.skip=(r.skip||0)+1;if(r.p.size>24&&r.skip%2)return;
 for(const c of r.p.values()){
  if(c.sock.writableLength>262144){if(c.sock.writableLength>2e6)close(c);continue}
  const host=r.host===c.id,o=[],b=[];
  for(const q of r.p.values()){if(q===c||!q.s||c.sent.get(q.id)===q.v)continue;c.sent.set(q.id,q.v);o.push({id:q.id,g:q.g,s:q.s,st:q.st})}
  if(!host&&r.br===round)r.b.forEach((q,i)=>{if(q&&c.sent.get('bot'+i)!==q.v){c.sent.set('bot'+i,q.v);b.push([i,q.s,q.st])}});
  // কিছু না বদলালে মাঝে মাঝে শুধু সময়
  const key=ids.join()+host+round;if(!o.length&&!b.length&&key===c.key2&&t-c.last<.25)continue;
  c.key2=key;c.last=t;
  send(c,{r:r.no,host,round,rt:Math.round(rt*100)/100,seed,now:t,ids:ids.filter(i=>i!==c.id),o,b})}}
setInterval(()=>{const t=now();for(const r of[...rooms.values()]){for(const c of[...r.p.values()])if(t-c.seen>12)close(c);if(r.p.size){elect(r);tick(r)}}},TICK);

const server=http.createServer((q,res)=>{res.writeHead(200,{'Content-Type':'text/plain; charset=utf-8'});let n=0;for(const r of rooms.values())n+=r.p.size;res.end('love-lobby battle: '+rooms.size+' rooms, '+n+' players\n')});
server.on('upgrade',(q,sock)=>{const key=q.headers['sec-websocket-key'];
 if(!key||conns>=MAX_CONN||ORIGIN&&q.headers.origin!==ORIGIN){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 conns++;sock.setNoDelay(true);const c={sock,buf:Buffer.alloc(0),seen:now(),win:0,count:0,hits:0,sent:new Map(),last:0,room:null};
 sock.on('data',d=>{try{read(c,d)}catch(e){console.error(e);close(c)}});sock.on('error',()=>close(c));sock.on('close',()=>close(c))});
server.listen(PORT,()=>console.log('battle server on',PORT));
