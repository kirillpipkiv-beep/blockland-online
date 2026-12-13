const http = require('http');
const fs = require('fs');
const path = require('path');
const { randomUUID } = require('crypto');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 3000);
const HOST = '0.0.0.0';
const HTML_PATH = path.join(__dirname, 'index.html');
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, {'content-type':'text/plain'}); return res.end('ok'); }
  if (req.url === '/' || req.url.startsWith('/?')) {
    res.writeHead(200, {'content-type':'text/html; charset=utf-8', 'cache-control':'no-store'});
    return fs.createReadStream(HTML_PATH).pipe(res);
  }
  res.writeHead(404, {'content-type':'text/plain; charset=utf-8'}); res.end('Not found');
});
const wss = new WebSocket.Server({ server, path: '/ws', maxPayload: 16 * 1024 });
const players = new Map();
const blocks = new Map();
const MAX_PLAYERS = 48;
const send = (ws, obj) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); };
function broadcast(obj, except=null) { const data=JSON.stringify(obj); for(const client of wss.clients) if(client!==except && client.readyState===WebSocket.OPEN) client.send(data); }
function cleanName(s) { return String(s || 'Игрок').replace(/[<>\r\n]/g,'').trim().slice(0,18) || 'Игрок'; }
function validCoord(n) { return Number.isFinite(n) && Math.abs(n) < 100000; }

wss.on('connection', (ws) => {
  if (players.size >= MAX_PLAYERS) { send(ws,{type:'error',message:'Сервер заполнен'}); return ws.close(1013,'Server full'); }
  const id = randomUUID().slice(0,8);
  const player = { id, name:'Игрок', x:0, y:4.6, z:0, yaw:0, pitch:0, lastMove:0 };
  players.set(id, player);
  ws.playerId=id;
  let joined=false, lastChat=0;
  ws.on('message', raw => {
    let m; try { m=JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.type !== 'string') return;
    if (m.type==='join') {
      if(joined)return; joined=true; player.name=cleanName(m.name);
      send(ws,{type:'welcome',id,blocks:Array.from(blocks.entries()),players:Array.from(players.values())});
      broadcast({type:'playerJoin',player},ws);
      return;
    }
    if(!joined)return;
    if(m.type==='move') {
      const now=Date.now(); if(now-player.lastMove<25)return;
      if(![m.x,m.y,m.z,m.yaw,m.pitch].every(validCoord))return;
      player.x=m.x;player.y=m.y;player.z=m.z;player.yaw=m.yaw;player.pitch=m.pitch;player.lastMove=now;
    } else if(m.type==='block') {
      if(!Number.isInteger(m.x)||!Number.isInteger(m.y)||!Number.isInteger(m.z)||Math.abs(m.x)>100000||Math.abs(m.z)>100000||m.y<0||m.y>512)return;
      if(m.value!==null&&(!Number.isInteger(m.value)||m.value<0||m.value>4))return;
      const k=`${m.x},${m.y},${m.z}`;blocks.set(k,m.value);
      broadcast({type:'block',key:k,value:m.value,by:id});
    } else if(m.type==='chat') {
      const now=Date.now(); if(now-lastChat<500)return; lastChat=now;
      const text=String(m.text||'').replace(/[\r\n\0]/g,' ').trim().slice(0,180);
      if(!text)return;
      if(text.startsWith('/')) {
        const admins=new Set(['geytupoipidofil','kirillpupas']);
        if(!admins.has(player.name.toLowerCase())) {
          send(ws,{type:'commandResult',text:'У тебя нет прав на команды.'});
          return;
        }
        const parts=text.trim().split(/\s+/);
        const command=parts[0].toLowerCase();
        if(command==='/креатив') {
          send(ws,{type:'commandResult',action:'creative',text:'Креатив включён: полёт и все ресурсы выданы.'});
          return;
        }
        if(command==='/kill') {
          const targetName=parts.slice(1).join(' ').trim();
          if(!targetName) {
            send(ws,{type:'commandResult',text:'Использование: /kill ник_игрока'});
            return;
          }
          const target=Array.from(players.values()).find(p=>p.name.toLowerCase()===targetName.toLowerCase());
          if(!target) {
            send(ws,{type:'commandResult',text:'Игрок «'+targetName+'» не найден онлайн.'});
            return;
          }
          const targetSocket=Array.from(wss.clients).find(client=>client.playerId===target.id);
          if(targetSocket)send(targetSocket,{type:'playerHit',target:target.id,byName:player.name,kill:true});
          send(ws,{type:'commandResult',text:'Игрок '+target.name+' убит.'});
          broadcast({type:'chat',name:'Сервер',text:player.name+' убил игрока '+target.name+'.'});
          return;
        }
        send(ws,{type:'commandResult',text:'Неизвестная команда. Доступно: /креатив, /kill ник'});
        return;
      }
      broadcast({type:'chat',name:player.name,text});
    }
  });
  ws.on('close',()=>{players.delete(id);if(joined)broadcast({type:'playerLeave',id});});
  ws.on('error',()=>{});
});
setInterval(()=>{if(players.size)broadcast({type:'players',players:Array.from(players.values()).map(({id,name,x,y,z,yaw,pitch})=>({id,name,x,y,z,yaw,pitch}))});},100);
server.listen(PORT,HOST,()=>console.log(`BLOCKLAND Online running on port ${PORT}`));
