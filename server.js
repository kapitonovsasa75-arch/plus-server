// Свой брокер для Пульса (без ограничений публичных брокеров).
// Запуск: npm i aedes ws && node server.js   (порт 8080 или переменная PORT)
// Адрес вида wss://ваш-сервер вставьте в приложении: Настройки → Устройства.
const M = require('aedes'), http = require('http'), fs = require('fs');
const { WebSocketServer, createWebSocketStream } = require('ws');
const F = process.env.DB || 'retained.json';
let R = {}; try { R = JSON.parse(fs.readFileSync(F, 'utf8')); } catch (e) {}
let aedes, t; const save = () => { clearTimeout(t); t = setTimeout(() => fs.writeFileSync(F, JSON.stringify(R)), 500); };
const onPub = (p, c) => {                  // юзернеймы, каналы и группы переживают перезапуск
  if (!c || !p.retain) return;
  if (p.payload.length) R[p.topic] = p.payload.toString('base64'); else delete R[p.topic];
  save();
};
const srv = http.createServer((q, s) => s.end('Pulse broker is running'));
(async () => {
  aedes = M.Aedes ? (M.Aedes.createBroker ? await M.Aedes.createBroker() : new M.Aedes()) : M();
  aedes.on('publish', onPub);
  new WebSocketServer({ server: srv, handleProtocols: p => (p.has('mqtt') ? 'mqtt' : false) })
    .on('connection', ws => aedes.handle(createWebSocketStream(ws)));
  srv.listen(process.env.PORT || 8080, () => {
    Object.entries(R).forEach(([topic, b]) => aedes.publish({ topic, payload: Buffer.from(b, 'base64'), retain: true, qos: 1 }, () => {}));
    console.log('ok');
  });
})();
