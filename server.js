const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" },
  transports: ["websocket", "polling"],
  pingInterval: 10000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e5
});

app.get("/healthz", (_req, res) => res.json({ ok: true, game: "Gece Maçı" }));
app.use(express.static(path.join(__dirname, "public"), { etag: false, maxAge: 0 }));
app.get("/", (_req, res) => res.sendFile(path.join(__dirname, "public", "index.html")));

const rooms = new Map();
function cleanLook(v) {
  v = v || {};
  const n = (x, max) => Math.max(0, Math.min(max, Number(x) | 0));
  return { club:n(v.club,5), c0:n(v.c0,3), c1:n(v.c1,3), c2:n(v.c2,5),
    num:Math.max(1,Math.min(99,Number(v.num)|0)), view:n(v.view,4), pos:n(v.pos,10) };
}
io.on("connection", socket => {
  let current = null, role = null;
  socket.on("room:join", data => {
    const code = String(data?.code || "");
    const wanted = data?.role;
    if (!/^\\d{4}$/.test(code) || !["host","guest"].includes(wanted)) {
      socket.emit("room:error", {message:"Oda kodu veya rol geçersiz."}); return;
    }
    let room = rooms.get(code);
    if (wanted === "host") {
      if (room) { socket.emit("room:error",{message:"Bu oda kodu kullanımda. Yeniden deneyin."}); return; }
      room = { host:socket.id, guest:null, hostLook:cleanLook(data.look), state:null };
      rooms.set(code,room);
    } else {
      if (!room || !io.sockets.sockets.get(room.host)) {
        socket.emit("room:error",{message:"Bu kodla açık bir oda bulunamadı."}); return;
      }
      if (room.guest) { socket.emit("room:error",{message:"Oda dolu."}); return; }
      room.guest=socket.id;
      socket.join("game-"+code);
      io.to(room.host).emit("room:paired",{look:cleanLook(data.look)});
      socket.emit("room:paired",{look:room.hostLook});
      current=code; role="guest";
      return;
    }
    socket.join("game-"+code); current=code; role="host";
    socket.emit("room:waiting");
  });
  socket.on("room:input", data => {
    if (!current || role!=="guest") return;
    const room=rooms.get(current);
    if (room?.host) io.to(room.host).emit("room:input",data);
  });
  socket.on("room:state", data => {
    if (!current || role!=="host") return;
    const room=rooms.get(current);
    if (room?.guest) io.to(room.guest).emit("room:state",data);
  });
  function remove() {
    if (!current) return;
    const room=rooms.get(current), code=current;
    if (room) {
      if (role==="host") {
        if (room.guest) io.to(room.guest).emit("room:peer-left");
        rooms.delete(code);
      } else if (room.guest===socket.id) {
        room.guest=null;
        if (room.host) io.to(room.host).emit("room:peer-left");
      }
    }
    current=null; role=null;
  }
  socket.on("room:leave",remove);
  socket.on("disconnect",remove);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => console.log("Gece Maçı sunucusu " + PORT + " portunda."));
