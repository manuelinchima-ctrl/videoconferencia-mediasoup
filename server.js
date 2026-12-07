const express = require('express');
const https = require('https');
const fs = require('fs');
const { Server } = require('socket.io');
const mediasoup = require('mediasoup');

const app = express();
const server = https.createServer({
  key: fs.readFileSync('./dev-key.pem'),
  cert: fs.readFileSync('./dev-cert.pem')
}, app);

const io = new Server(server, {
  cors: { origin: '*' }
});

const PORT = 3000;
const ANNOUNCED_ADDRESS = '192.168.56.101';
const MAX_PARTICIPANTS = 10;

let worker;
const rooms = new Map();

const mediaCodecs = [
  {
    kind: 'audio',
    mimeType: 'audio/opus',
    clockRate: 48000,
    channels: 2
  },
  {
    kind: 'video',
    mimeType: 'video/VP8',
    clockRate: 90000,
    parameters: {}
  }
];

async function createWorker() {
  worker = await mediasoup.createWorker({
    rtcMinPort: 40000,
    rtcMaxPort: 49999
  });

  worker.on('died', () => {
    console.error('Mediasoup worker died');
    process.exit(1);
  });

  console.log('Mediasoup worker listo');
}

async function getRoom(roomId) {
  if (rooms.has(roomId)) return rooms.get(roomId);

  const router = await worker.createRouter({ mediaCodecs });

  const room = {
    router,
    peers: new Map(),
    producers: new Map()
  };

  rooms.set(roomId, room);
  console.log('Sala creada:', roomId);

  return room;
}

async function createWebRtcTransport(router) {
  return router.createWebRtcTransport({
    listenInfos: [
      {
        protocol: 'udp',
        ip: '0.0.0.0',
        announcedAddress: ANNOUNCED_ADDRESS
      },
      {
        protocol: 'tcp',
        ip: '0.0.0.0',
        announcedAddress: ANNOUNCED_ADDRESS
      }
    ],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true
  });
}

function transportInfo(transport) {
  return {
    id: transport.id,
    iceParameters: transport.iceParameters,
    iceCandidates: transport.iceCandidates,
    dtlsParameters: transport.dtlsParameters
  };
}

function getPeer(socket) {
  return socket.data.peer;
}

function replyError(callback, error) {
  if (typeof callback === 'function') {
    callback({ error: error.message || String(error) });
  }
}

io.on('connection', (socket) => {
  console.log('Cliente conectado:', socket.id);

  socket.on('joinRoom', async ({ roomId, name }, callback) => {
    try {
      roomId = String(roomId || '').trim();
      name = String(name || 'Invitado').trim();

      if (!roomId) throw new Error('Escribe el nombre de la sala');

      const room = await getRoom(roomId);

      if (room.peers.size >= MAX_PARTICIPANTS) {
        throw new Error('La sala está llena');
      }

      const peer = {
        id: socket.id,
        name,
        roomId,
        transports: new Map(),
        producers: new Map(),
        consumers: new Map()
      };

      room.peers.set(socket.id, peer);
      socket.data.peer = peer;
      socket.join(roomId);

      const existingProducers = [];

      for (const [producerId, info] of room.producers) {
        if (info.peerId !== socket.id) {
          existingProducers.push({
            producerId,
            peerId: info.peerId,
            name: info.name,
            kind: info.kind
          });
        }
      }

      socket.to(roomId).emit('peerJoined', {
        peerId: socket.id,
        name
      });

      callback({
        peerId: socket.id,
        routerRtpCapabilities: room.router.rtpCapabilities,
        existingProducers
      });

      console.log(name, 'entró a la sala', roomId);
    } catch (error) {
      replyError(callback, error);
    }
  });

socket.on('chatMessage', ({ roomId, name, message }) => {

 socket.to(roomId).emit('chatMessage', { name, message, time: new Date().toLocaleTimeString()
 });
});

  socket.on('createTransport', async ({ direction }, callback) => {
    try {
      const peer = getPeer(socket);
      if (!peer) throw new Error('Primero debes entrar a una sala');

      const room = rooms.get(peer.roomId);
      const transport = await createWebRtcTransport(room.router);

      transport.appData = { peerId: peer.id, direction };

      peer.transports.set(transport.id, transport);

      callback(transportInfo(transport));
    } catch (error) {
      replyError(callback, error);
    }
  });

  socket.on('connectTransport', async ({ transportId, dtlsParameters }, callback) => {
    try {
      const peer = getPeer(socket);
      const transport = peer?.transports.get(transportId);

      if (!transport) throw new Error('Transporte no encontrado');

      await transport.connect({ dtlsParameters });
      callback({ ok: true });
    } catch (error) {
      replyError(callback, error);
    }
  });

  socket.on('produce', async ({ transportId, kind, rtpParameters }, callback) => {
    try {
      const peer = getPeer(socket);
      const transport = peer?.transports.get(transportId);

      if (!transport) throw new Error('Transporte no encontrado');

      const producer = await transport.produce({
        kind,
        rtpParameters
      });

      peer.producers.set(producer.id, producer);

      const room = rooms.get(peer.roomId);

      room.producers.set(producer.id, {
        peerId: peer.id,
        name: peer.name,
        kind
      });

      producer.on('transportclose', () => {
        peer.producers.delete(producer.id);
        room.producers.delete(producer.id);
      });

      socket.to(peer.roomId).emit('newProducer', {
        producerId: producer.id,
        peerId: peer.id,
        name: peer.name,
        kind
      });

      callback({ id: producer.id });

      console.log(peer.name, 'publicó', kind);
    } catch (error) {
      replyError(callback, error);
    }
  });

  socket.on('consume', async ({ transportId, producerId, rtpCapabilities }, callback) => {
    try {
      const peer = getPeer(socket);
      const room = rooms.get(peer?.roomId);
      const transport = peer?.transports.get(transportId);

      if (!room || !transport) {
        throw new Error('Transporte de recepción no encontrado');
      }

      if (!room.router.canConsume({
        producerId,
        rtpCapabilities
      })) {
        throw new Error('No se puede consumir este flujo');
      }

      const consumer = await transport.consume({
        producerId,
        rtpCapabilities,
        paused: true
      });

      peer.consumers.set(consumer.id, consumer);

      const producerInfo = room.producers.get(producerId);

      consumer.on('transportclose', () => {
        peer.consumers.delete(consumer.id);
      });

      consumer.on('producerclose', () => {
        peer.consumers.delete(consumer.id);
        socket.emit('consumerClosed', {
          consumerId: consumer.id,
          producerId
        });
      });

      callback({
        id: consumer.id,
        producerId: consumer.producerId,
        kind: consumer.kind,
        rtpParameters: consumer.rtpParameters,
        peerId: producerInfo.peerId,
        name: producerInfo.name
      });
    } catch (error) {
      replyError(callback, error);
    }
  });

  socket.on('resumeConsumer', async ({ consumerId }, callback) => {
    try {
      const peer = getPeer(socket);
      const consumer = peer?.consumers.get(consumerId);

      if (!consumer) throw new Error('Consumidor no encontrado');

      await consumer.resume();
      callback({ ok: true });
    } catch (error) {
      replyError(callback, error);
    }
  });

  socket.on('disconnect', () => {
    const peer = getPeer(socket);
    if (!peer) return;

    const room = rooms.get(peer.roomId);
    if (!room) return;

    for (const consumer of peer.consumers.values()) {
      consumer.close();
    }

    for (const producer of peer.producers.values()) {
      room.producers.delete(producer.id);
      producer.close();
    }

    for (const transport of peer.transports.values()) {
      transport.close();
    }

    room.peers.delete(peer.id);

    socket.to(peer.roomId).emit('peerLeft', {
      peerId: peer.id
    });

    console.log(peer.name, 'salió de la sala');

    if (room.peers.size === 0) {
      room.router.close();
      rooms.delete(peer.roomId);
      console.log('Sala eliminada:', peer.roomId);
    }
  });
});

async function start() {
  await createWorker();

  server.listen(PORT, '0.0.0.0', () => {
    console.log('Servidor de videoconferencia en puerto', PORT);
  });
}

start().catch(console.error);
