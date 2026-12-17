/**
 * 《환생무림》 경량 2인 실시간 멀티플레이 WebSocket 중계 서버
 * 외부 라이브러리 없이 Node.js 내장 http / crypto 모듈만 사용합니다.
 * 고정 서버 채널(테스트서버1, 테스트서버2) 단위로 동행 동기화를 분리합니다.
 */
const http = require('http');
const crypto = require('crypto');
const os = require('os');

const PORT = Number(process.env.PORT || 8787);
const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const SERVER_IDS = ['테스트서버1', '테스트서버2'];

/** @type {Map<string, { id: string, host: any, guest: any }>} */
const channels = new Map(
  SERVER_IDS.map((id) => [
    id,
    {
      id,
      host: null,
      guest: null,
    },
  ])
);

/** @type {Set<any>} */
const clients = new Set();

function getLocalIPv4List() {
  const result = [];
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] || []) {
      if (net.family === 'IPv4' && !net.internal) {
        result.push(net.address);
      }
    }
  }
  return result;
}

function getServerSummaries() {
  return SERVER_IDS.map((id) => {
    const ch = channels.get(id);
    const count = (ch.host ? 1 : 0) + (ch.guest ? 1 : 0);
    return {
      id,
      count,
      max: 2,
      hostName: ch.host ? ch.host.playerName : null,
      guestName: ch.guest ? ch.guest.playerName : null,
    };
  });
}

function encodeWsFrame(opcode, payloadBuffer) {
  const len = payloadBuffer.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuffer]);
}

function sendJson(client, data) {
  if (!client || !client.socket || client.socket.destroyed || !client.socket.writable) return;
  try {
    const payload = Buffer.from(JSON.stringify(data), 'utf8');
    client.socket.write(encodeWsFrame(0x1, payload));
  } catch {
    // 무시
  }
}

function broadcastServerList() {
  const payload = {
    type: 'server_list',
    servers: getServerSummaries(),
  };
  for (const c of clients) {
    sendJson(c, payload);
  }
}

function sendPong(client, payload) {
  if (!client || !client.socket || client.socket.destroyed || !client.socket.writable) return;
  try {
    client.socket.write(encodeWsFrame(0xA, payload || Buffer.alloc(0)));
  } catch {
    // 무시
  }
}

function detachClientFromServer(client, reasonMessage) {
  if (!client.serverId) return;
  const ch = channels.get(client.serverId);
  const prevRole = client.role;
  const serverId = client.serverId;
  client.serverId = null;
  client.role = null;
  if (!ch) return;

  if (prevRole === 'host') {
    ch.host = null;
    if (ch.guest && ch.guest !== client) {
      // 남은 동행자를 방장(1인 기준)으로 승격해 서버에서 계속 대기/유지 가능하게 함
      const promoted = ch.guest;
      ch.guest = null;
      ch.host = promoted;
      promoted.role = 'host';
      sendJson(promoted, {
        type: 'peer_disconnected',
        role: 'host',
        promotedToHost: true,
        serverId,
        reason: reasonMessage || '방장이 서버에서 나갔습니다. 방장 권한을 이어받아 대기합니다.',
      });
    }
  } else if (prevRole === 'guest') {
    if (ch.guest === client) {
      ch.guest = null;
    }
    if (ch.host && ch.host !== client) {
      sendJson(ch.host, {
        type: 'peer_disconnected',
        role: 'guest',
        promotedToHost: false,
        serverId,
        reason: reasonMessage || '동행 플레이어와의 연결이 끊어졌습니다.',
      });
    }
  }
}

function handleClientMessage(client, rawText) {
  let msg;
  try {
    msg = JSON.parse(rawText);
  } catch {
    return;
  }
  if (!msg || typeof msg.type !== 'string') return;

  if (msg.type === 'ping') {
    sendJson(client, { type: 'pong', ts: msg.ts || Date.now() });
    return;
  }

  if (msg.type === 'query_servers') {
    sendJson(client, { type: 'server_list', servers: getServerSummaries() });
    return;
  }

  if (msg.type === 'join_server') {
    const serverId = String(msg.serverId || '').trim();
    if (!SERVER_IDS.includes(serverId)) {
      sendJson(client, { type: 'error', message: '선택할 수 없는 서버입니다. (테스트서버1 또는 테스트서버2만 가능)' });
      return;
    }
    const ch = channels.get(serverId);
    if (!ch) return;

    // 이미 같은 서버에 접속 중이면 무시
    if (client.serverId === serverId && (ch.host === client || ch.guest === client)) {
      return;
    }

    // 다른 서버에 있었다면 먼저 이탈
    if (client.serverId) {
      detachClientFromServer(client, '상대방이 다른 서버로 이동했습니다.');
    }

    client.playerName = String(msg.playerName || '협객').slice(0, 24);

    if (!ch.host) {
      ch.host = client;
      client.serverId = serverId;
      client.role = 'host';
      sendJson(client, {
        type: 'server_joined',
        serverId,
        role: 'host',
        peerName: ch.guest ? ch.guest.playerName : '',
      });
      if (ch.guest) {
        sendJson(ch.guest, {
          type: 'peer_joined',
          serverId,
          peerName: client.playerName,
        });
      }
      broadcastServerList();
      return;
    }

    if (!ch.guest) {
      ch.guest = client;
      client.serverId = serverId;
      client.role = 'guest';
      sendJson(client, {
        type: 'server_joined',
        serverId,
        role: 'guest',
        peerName: ch.host.playerName || '방장 협객',
      });
      sendJson(ch.host, {
        type: 'peer_joined',
        serverId,
        peerName: client.playerName,
      });
      broadcastServerList();
      return;
    }

    sendJson(client, {
      type: 'error',
      message: `${serverId} 인원이 가득 찼습니다. (2/2명) 다른 서버를 선택해 주세요.`,
    });
    broadcastServerList();
    return;
  }

  if (msg.type === 'leave_server') {
    detachClientFromServer(client, '상대방이 서버에서 나갔습니다.');
    sendJson(client, { type: 'server_left' });
    broadcastServerList();
    return;
  }

  // 일반 게임 동기화 패킷은 반드시 같은 서버 채널의 상대방에게만 중계
  if (!client.serverId) return;
  const ch = channels.get(client.serverId);
  if (!ch) return;
  const target = client.role === 'host' ? ch.guest : ch.host;
  if (target) {
    sendJson(target, msg);
  }
}

function decodeFrames(client) {
  while (client.buffer.length >= 2) {
    const firstByte = client.buffer[0];
    const secondByte = client.buffer[1];
    const fin = (firstByte & 0x80) !== 0;
    const opcode = firstByte & 0x0f;
    const masked = (secondByte & 0x80) !== 0;
    let payloadLen = secondByte & 0x7f;
    let offset = 2;

    if (payloadLen === 126) {
      if (client.buffer.length < 4) return;
      payloadLen = client.buffer.readUInt16BE(2);
      offset = 4;
    } else if (payloadLen === 127) {
      if (client.buffer.length < 10) return;
      const bigLen = client.buffer.readBigUInt64BE(2);
      if (bigLen > BigInt(4 * 1024 * 1024)) {
        client.socket.destroy();
        return;
      }
      payloadLen = Number(bigLen);
      offset = 10;
    }

    const maskOffset = offset;
    const totalLen = offset + (masked ? 4 : 0) + payloadLen;
    if (client.buffer.length < totalLen) return;

    let payload = client.buffer.subarray(maskOffset + (masked ? 4 : 0), totalLen);
    if (masked) {
      const mask = client.buffer.subarray(maskOffset, maskOffset + 4);
      const unmasked = Buffer.allocUnsafe(payloadLen);
      for (let i = 0; i < payloadLen; i += 1) {
        unmasked[i] = payload[i] ^ mask[i % 4];
      }
      payload = unmasked;
    }

    client.buffer = client.buffer.subarray(totalLen);

    if (opcode === 0x8) {
      detachClientFromServer(client, '상대방과의 연결이 종료되었습니다.');
      broadcastServerList();
      client.socket.end();
      return;
    }
    if (opcode === 0x9) {
      sendPong(client, payload);
      continue;
    }
    if (opcode === 0xA) {
      continue;
    }
    if (opcode === 0x1 || opcode === 0x0) {
      client.fragments.push(payload);
      if (fin) {
        const full = Buffer.concat(client.fragments);
        client.fragments = [];
        handleClientMessage(client, full.toString('utf8'));
      }
    }
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
  });
  res.end(
    JSON.stringify({
      ok: true,
      service: '환생무림 2인 실시간 멀티플레이 중계 서버',
      servers: getServerSummaries(),
      clients: clients.size,
    })
  );
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash('sha1')
    .update(String(key) + WS_MAGIC)
    .digest('base64');

  socket.write(
    [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      '',
      '',
    ].join('\r\n')
  );

  socket.setNoDelay(true);
  socket.setKeepAlive(true, 15000);
  socket.setTimeout(0);

  const client = {
    socket,
    buffer: Buffer.alloc(0),
    fragments: [],
    serverId: null,
    role: null,
    playerName: '협객',
  };
  clients.add(client);

  // 접속 직후 현재 서버 인원 현황 전송
  sendJson(client, { type: 'server_list', servers: getServerSummaries() });

  socket.on('data', (chunk) => {
    client.buffer = Buffer.concat([client.buffer, chunk]);
    decodeFrames(client);
  });

  const cleanup = () => {
    clients.delete(client);
    const hadServer = Boolean(client.serverId);
    detachClientFromServer(client, '상대방과의 연결이 끊어졌습니다.');
    if (hadServer) {
      broadcastServerList();
    }
  };
  socket.on('close', cleanup);
  socket.on('error', cleanup);
});

process.on('uncaughtException', (err) => {
  console.error('[중계 서버 경고] 일시적인 예외가 감지되었으나 서버를 유지합니다:', err && err.message ? err.message : err);
});

process.on('unhandledRejection', (reason) => {
  console.error('[중계 서버 경고] 비동기 예외가 감지되었으나 서버를 유지합니다:', reason);
});

server.on('error', (err) => {
  if (err && err.code === 'EADDRINUSE') {
    console.error(`[중계 서버 오류] ${PORT}번 포트가 이미 사용 중입니다. 기존 중계 서버 창을 확인해 주세요.`);
  } else {
    console.error('[중계 서버 오류]', err && err.message ? err.message : err);
  }
});

function startRelayServer(port = PORT) {
  if (server.listening) return server;
  server.listen(port, () => {
    const ips = getLocalIPv4List();
    console.log('====================================================');
    console.log('  《환생무림》 2인 실시간 멀티플레이 중계 서버 가동');
    console.log('  지원 채널: 테스트서버1, 테스트서버2');
    console.log('====================================================');
    console.log(`  로컬 접속 주소 : ws://localhost:${port}`);
    for (const ip of ips) {
      console.log(`  내부망 주소    : ws://${ip}:${port}`);
    }
    console.log('----------------------------------------------------');
    console.log('  외부 인터넷 친구와 함께할 때는 wss:// 터널링 주소');
    console.log(`  또는 공유기 포트포워딩(${port}번 포트) 주소를 사용하세요.`);
    console.log('  종료하려면 이 창을 닫거나 Ctrl+C를 누르세요.');
    console.log('====================================================');
  });
  return server;
}

if (require.main === module) {
  startRelayServer(PORT);
}

module.exports = { startRelayServer };
