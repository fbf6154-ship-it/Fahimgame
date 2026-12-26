// সাকুরা গলি — WebSocket সার্ভার (কোনো npm প্যাকেজ লাগে না)। চালানো: node server.js
// api.php অ্যাকাউন্টের কাজ আগের মতোই করবে; এটা শুধু চলাফেরা আদান-প্রদান করে।
const http=require('http'),crypto=require('crypto');
const PORT=process.env.PORT||8080;
const MAX=+process.env.MAX||300,SHOW=32,TICK=125;
const players=new Map();
// লগইন যাচাই: সাইটের api.php কে জিজ্ঞেস করে
const API=process.env.API||'https://agent-pay.fahimfaysal.shop/api.php';
const known=new Map();
async function auth(token){token=String(token);if(known.has(token))return known.get(token);
 const r=await fetch(API,{method:'POST',body:JSON.stringify({a:'get',token}),signal:AbortSignal.timeout(8000)});
 const j=await r.json();if(r.status===403&&j.e==='auth')return null;
 if(!r.ok||!j.me)throw Error('api '+r.status);
 if(known.size>5000)known.clear();known.set(token,j.me.id);return j.me.id}
function frame(op,data){const n=data.length,h=n<126?Buffer.from([128|op,n]):n<65536?Buffer.from([128|op,126,n>>8,n&255]):null;
 if(h)return Buffer.concat([h,data]);const b=Buffer.alloc(10);b[0]=128|op;b[1]=127;b.writeBigUInt64BE(BigInt(n),2);return Buffer.concat([b,data])}
const server=http.createServer((q,r)=>{r.end('ok '+players.size)});
server.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key)return sock.destroy();
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 sock.setNoDelay(true);sock.setTimeout(30000,()=>sock.destroy());
 let buf=Buffer.alloc(0),me=null,busy=false;
 const close=code=>{sock.end(frame(8,Buffer.from([code>>8,code&255])))};
 const leave=()=>{if(me&&players.get(me.id)===me)players.delete(me.id);me=null};
 sock.on('close',leave);sock.on('error',()=>sock.destroy());
 sock.on('data',d=>{buf=Buffer.concat([buf,d]);
  while(buf.length>=6){const op=buf[0]&15;let n=buf[1]&127,at=2;
   if(!(buf[1]&128)||n===127)return sock.destroy();
   if(n===126){n=buf.readUInt16BE(2);at=4}
   if(n>2000)return sock.destroy();if(buf.length<at+4+n)return;
   const mask=buf.subarray(at,at+4),body=Buffer.from(buf.subarray(at+4,at+4+n));for(let i=0;i<n;i++)body[i]^=mask[i&3];
   buf=buf.subarray(at+4+n);
   if(op===8)return sock.end();if(op===9){sock.write(frame(10,body));continue}if(op!==1)continue;
   let m;try{m=JSON.parse(body)}catch{return sock.destroy()}
   if(!me){if(!busy){busy=true;auth(m?.token).then(id=>{if(sock.destroyed)return;if(!id)return close(4001);
     if(!players.has(id)&&players.size>=MAX)return close(4002);
     me={id,sock,g:m.g==='f'?'f':'m',sid:String(m.sid).slice(0,16),p:null};players.get(id)?.sock.destroy();players.set(id,me)})
    .catch(e=>{console.warn('auth failed:',e.message);if(!sock.destroyed)close(1013)})}continue}
   if(m&&typeof m.c==='string'){const text=m.c.replace(/[\x00-\x1f]/g,' ').trim().slice(0,60),t=Date.now();
    if(text&&t-(me.said||0)>=4800){me.said=t;const f=frame(1,Buffer.from(JSON.stringify({c:[me.id,text]})));for(const q of players.values())if(q!==me)q.sock.write(f)}continue}
   if(Array.isArray(m)&&(m.length===4||m.length===5)&&m.every(Number.isFinite))
    me.p=[m[0],Math.max(-90,Math.min(90,m[1])),Math.max(-90,Math.min(90,m[2])),Math.max(-7,Math.min(7,m[3])),Math.max(0,Math.min(3,m[4]|0))]}})});
// প্রত্যেকে শুধু নিজের কাছের SHOW জনের খবর পায়
setInterval(()=>{const all=[...players.values()].filter(p=>p.p);
 for(const me of players.values()){if(me.sock.writableLength>65536)continue; // ধীর নেটওয়ার্ক: এই দফা বাদ
  const x=me.p?me.p[1]:0,z=me.p?me.p[2]:40,list=[];
  for(const q of all)if(q!==me)list.push([(q.p[1]-x)**2+(q.p[2]-z)**2,q]);
  if(list.length>SHOW){list.sort((a,b)=>a[0]-b[0]);list.length=SHOW}
  const out=JSON.stringify({n:players.size,o:list.map(([,q])=>[q.id,q.g,q.sid,...q.p])}),t=Date.now();
  if(out===me.last&&t-me.at<1000)continue;me.last=out;me.at=t; // কিছু না বদলালে ডাটা বাঁচে
  me.sock.write(frame(1,Buffer.from(out)))}},TICK);
server.listen(PORT,()=>console.log('sakura ws on',PORT));
