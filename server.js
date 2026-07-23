// ============================================================
//  OZAI Sinyalleşme Sunucusu (WebRTC signaling)
//  - Her cihaz 16 haneli ID'si ile kaydolur.
//  - İki cihaz arasında çağrı daveti, SDP offer/answer ve ICE
//    adaylarını yönlendirir. Medya (ses/görüntü) doğrudan cihazlar
//    arasında akar (P2P); sunucu sadece "buluşturma" yapar.
//
//  Çalıştırma:   node server.js
//  Ortam değişk: PORT (varsayılan 8080)
//
//  Deploy: Render.com / Railway.app / Fly.io / kendi VPS'in.
//  (Ücretsiz Render Web Service + bu repo yeterli.)
// ============================================================

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

// --- Güvenlik sınırları (TUR 1) ---
const MAX_PAYLOAD = 256 * 1024;        // tek mesaj en fazla 256 KB (SDP büyük olabilir)
const MAX_ISTEMCI = 5000;              // toplam eşzamanlı bağlantı tavanı
const MESAJ_PENCERE_MS = 10000;        // 10 sn
const MAX_MESAJ_PENCEREDE = 120;       // 10 sn'de en fazla 120 mesaj / bağlantı

// id -> ws bağlantısı
const istemciler = new Map();

const server = http.createServer((req, res) => {
  // Sağlık kontrolü — iç bilgi (cihaz sayısı) sızdırmaz (TUR 10)
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("OK");
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });

function gonder(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
  }
}

// TUR 3: alan doğrulama
function gecerliId(x) { return typeof x === "string" && /^\d{16}$/.test(x); }
function metinSinirli(x, max) { return typeof x === "string" && x.length <= max; }

function hedefeGonder(hedefId, obj) {
  const ws = istemciler.get(hedefId);
  if (ws) { gonder(ws, obj); return true; }
  return false;
}

wss.on("connection", (ws) => {
  // TUR 1: bağlantı tavanı
  if (wss.clients.size > MAX_ISTEMCI) {
    try { ws.close(1013, "sunucu dolu"); } catch (e) {}
    return;
  }
  ws.ozaiId = null;
  ws._sayac = 0;
  ws._pencereBas = Date.now();

  ws.on("message", (data) => {
    // TUR 2: bağlantı başına hız sınırı (flood/DoS koruması)
    const simdi = Date.now();
    if (simdi - ws._pencereBas > MESAJ_PENCERE_MS) { ws._pencereBas = simdi; ws._sayac = 0; }
    if (++ws._sayac > MAX_MESAJ_PENCEREDE) {
      try { ws.close(1008, "hiz siniri"); } catch (e) {}
      return;
    }

    let msg;
    try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (!msg || typeof msg !== "object") return;
    const t = msg.type;

    // 1) Kayıt: cihaz kendi ID'sini bildirir
    if (t === "register") {
      const id = String(msg.id || "");
      if (!gecerliId(id)) { gonder(ws, { type: "error", reason: "gecersiz_id" }); return; }
      // Aynı ID başka yerde bağlıysa eskisini düşür
      const eski = istemciler.get(id);
      if (eski && eski !== ws) { gonder(eski, { type: "kicked" }); try { eski.close(); } catch (e) {} }
      ws.ozaiId = id;
      istemciler.set(id, ws);
      gonder(ws, { type: "registered", id });
      return;
    }

    // Kayıt olmadan diğer mesajlar geçersiz
    if (!ws.ozaiId) { gonder(ws, { type: "error", reason: "kayit_gerekli" }); return; }

    // TUR 4: hedef her zaman geçerli 16-hane ID olmalı
    const to = String(msg.to || "");
    if (!gecerliId(to)) return;
    // Kendi kendine mesaj engelle (döngü/istismar)
    if (to === ws.ozaiId) return;

    switch (t) {
      // 2) Çağrı daveti
      case "call": {
        const ulasti = hedefeGonder(to, {
          type: "incoming", from: ws.ozaiId, video: !!msg.video
        });
        if (!ulasti) gonder(ws, { type: "unavailable", to });
        break;
      }
      // 3) Kabul / Ret / Meşgul
      case "accept":
      case "reject":
      case "busy":
        hedefeGonder(to, { type: t, from: ws.ozaiId });
        break;
      // 4) WebRTC pazarlığı — SDP/ICE boyutu sınırlı (TUR 3)
      case "offer":
        if (metinSinirli(msg.sdp, 200000)) hedefeGonder(to, { type: "offer", from: ws.ozaiId, sdp: msg.sdp });
        break;
      case "answer":
        if (metinSinirli(msg.sdp, 200000)) hedefeGonder(to, { type: "answer", from: ws.ozaiId, sdp: msg.sdp });
        break;
      case "ice":
        if (metinSinirli(msg.candidate, 8000)) hedefeGonder(to, { type: "ice", from: ws.ozaiId, candidate: msg.candidate });
        break;
      // 5) Kapatma
      case "hangup":
        hedefeGonder(to, { type: "hangup", from: ws.ozaiId });
        break;
      default:
        break;
    }
  });

  ws.on("close", () => {
    if (ws.ozaiId && istemciler.get(ws.ozaiId) === ws) {
      istemciler.delete(ws.ozaiId);
    }
  });

  ws.on("error", () => {});
});

// Ölü bağlantıları temizle (30 sn ping)
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.readyState === 1) { try { ws.ping(); } catch (e) {} }
  });
}, 30000);

server.listen(PORT, () => {
  console.log("OZAI sinyal sunucusu " + PORT + " portunda dinliyor");
});
