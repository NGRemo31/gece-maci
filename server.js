const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws'),{Pool}=require('pg');
const url=process.env.DATABASE_URL;
if(!url){console.error('DATABASE_URL tanımlı değil');process.exit(1)}
const db=new Pool({connectionString:url,ssl:/\.render\.com/.test(url)?{rejectUnauthorized:false}:false});
db.on('error',e=>console.error(e.message));
const SCHEMA=`
CREATE TABLE IF NOT EXISTS players(id text PRIMARY KEY,key_hash text UNIQUE NOT NULL,name text NOT NULL,created timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS friendships(from_id text NOT NULL REFERENCES players(id),to_id text NOT NULL REFERENCES players(id),
 status text NOT NULL DEFAULT 'pending',created timestamptz DEFAULT now(),PRIMARY KEY(from_id,to_id));`;
const types={'.html':'text/html; charset=utf-8','.js':'text/javascript','.mp3':'audio/mpeg'};
const root=path.join(__dirname,'public');
const server=http.createServer((req,res)=>{
 const name=path.basename(req.url.split('?')[0])||'index.html',file=path.join(root,name);
 fs.readFile(file,(e,data)=>{if(e){res.writeHead(404);return res.end('Yok')}res.writeHead(200,{'Content-Type':types[path.extname(file)]||'application/octet-stream'});res.end(data)})});
const online=new Map(),rooms=new Map();
const send=(ws,m)=>ws.readyState===1&&ws.send(JSON.stringify(m));
const toPlayer=(id,m)=>(online.get(id)||[]).forEach(ws=>send(ws,m));
async function state(id){
 const {rows}=await db.query(`SELECT p.id,p.name,f.status,f.from_id=$1 AS mine FROM friendships f
  JOIN players p ON p.id=CASE WHEN f.from_id=$1 THEN f.to_id ELSE f.from_id END WHERE f.from_id=$1 OR f.to_id=$1`,[id]);
 toPlayer(id,{t:'state',id,
  friends:rows.filter(r=>r.status==='accepted').map(r=>({id:r.id,name:r.name,on:online.has(r.id)})),
  requests:rows.filter(r=>r.status==='pending'&&!r.mine).map(r=>({id:r.id,name:r.name})),
  sent:rows.filter(r=>r.status==='pending'&&r.mine).map(r=>({id:r.id,name:r.name}))})}
async function tellFriends(id){
 const {rows}=await db.query(`SELECT CASE WHEN from_id=$1 THEN to_id ELSE from_id END AS id FROM friendships WHERE (from_id=$1 OR to_id=$1) AND status='accepted'`,[id]);
 for(const r of rows)if(online.has(r.id))await state(r.id)}
const newId=()=>'GM-'+Array.from({length:8},()=>'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[crypto.randomInt(32)]).join('');
async function hello(ws,key,name){
 const hash=crypto.createHash('sha256').update(key).digest('hex');
 for(let i=0;;i++)try{
  const {rows}=await db.query(`INSERT INTO players(id,key_hash,name) VALUES($1,$2,$3)
   ON CONFLICT(key_hash) DO UPDATE SET name=$3 RETURNING id`,[newId(),hash,name]);
  await bye(ws);ws.pid=rows[0].id;
  if(!online.has(ws.pid))online.set(ws.pid,new Set());online.get(ws.pid).add(ws);
  await state(ws.pid);return tellFriends(ws.pid)
 }catch(e){if(e.code!=='23505'||i>4)throw e}}
async function bye(ws){const id=ws.pid;if(!id)return;ws.pid=null;const set=online.get(id);set&&set.delete(ws);if(set&&!set.size){online.delete(id);await tellFriends(id)}}
const fail=(ws,text)=>send(ws,{t:'info',text});
async function add(ws,id){
 const me=ws.pid;if(id===me)return fail(ws,'Kendini ekleyemezsin.');
 if(Date.now()-ws.lastAdd<2000)return fail(ws,'Biraz bekle.');ws.lastAdd=Date.now();
 if(!(await db.query('SELECT 1 FROM players WHERE id=$1',[id])).rowCount)return fail(ws,'Bu ID bulunamadı.');
 const back=await db.query(`UPDATE friendships SET status='accepted' WHERE from_id=$1 AND to_id=$2`,[id,me]);
 if(!back.rowCount)await db.query('INSERT INTO friendships(from_id,to_id) VALUES($1,$2) ON CONFLICT DO NOTHING',[me,id]);
 fail(ws,back.rowCount?'Artık arkadaşsınız.':'İstek gönderildi.');await state(me);await state(id)}
async function answer(ws,id,ok){
 await db.query(ok?`UPDATE friendships SET status='accepted' WHERE from_id=$1 AND to_id=$2`:`DELETE FROM friendships WHERE from_id=$1 AND to_id=$2 AND status='pending'`,[id,ws.pid]);
 await state(ws.pid);await state(id)}
async function invite(ws,id,code){
 const r=await db.query(`SELECT p.name FROM friendships f JOIN players p ON p.id=$1 WHERE f.status='accepted' AND ((f.from_id=$1 AND f.to_id=$2) OR (f.from_id=$2 AND f.to_id=$1))`,[ws.pid,id]);
 if(r.rowCount&&/^\d{4}$/.test(code))toPlayer(id,{t:'invite',name:r.rows[0].name,code})}
function peers(set){for(const ws of set)send(ws,{t:'peers',peers:[...set].filter(o=>o!==ws).map(o=>({presence:o.presence||{}}))})}
function leave(ws){const set=rooms.get(ws.room);if(!set)return;set.delete(ws);ws.room=null;ws.presence=null;set.size?peers(set):rooms.forEach((v,k)=>v.size||rooms.delete(k))}
function join(ws,room){leave(ws);if(!/^mac-\d{4}$/.test(room))return;const set=rooms.get(room)||new Set();if(set.size>=2)return send(ws,{t:'joined',ok:false});rooms.set(room,set.add(ws));ws.room=room;send(ws,{t:'joined',ok:true});peers(set)}
const wss=new WebSocketServer({server,maxPayload:8192});
wss.on('connection',ws=>{ws.alive=true;ws.lastAdd=0;let count=0,since=Date.now();
 ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
 ws.on('close',()=>{leave(ws);bye(ws).catch(console.error)});
 ws.on('message',async raw=>{
  if(Date.now()-since>1000){since=Date.now();count=0}if(++count>90)return;
  try{const m=JSON.parse(raw);
   if(m.t==='hello'&&/^[0-9a-f]{64}$/.test(m.key))await hello(ws,m.key,String(m.name).slice(0,14));
   else if(m.t==='join')join(ws,String(m.room));
   else if(m.t==='leave')leave(ws);
   else if(m.t==='p'&&ws.room&&m.data&&typeof m.data==='object'){ws.presence=m.data;const set=rooms.get(ws.room);for(const o of set)if(o!==ws)send(o,{t:'peers',peers:[{presence:m.data}]})}
   else if(!ws.pid)return;
   else if(m.t==='add')await add(ws,String(m.id));
   else if(m.t==='answer')await answer(ws,String(m.id),!!m.ok);
   else if(m.t==='invite')await invite(ws,String(m.id),String(m.code));
   else if(m.t==='bye')await bye(ws);
  }catch(e){console.error(e.message)}})});
setInterval(()=>wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}),30000);
db.query(SCHEMA).then(()=>server.listen(process.env.PORT||3000,()=>console.log('Hazır'))).catch(e=>{console.error(e);process.exit(1)});
