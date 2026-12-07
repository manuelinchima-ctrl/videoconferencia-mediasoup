import * as mediasoupClient from 'mediasoup-client';
import { io } from 'socket.io-client';

const SERVER_URL = 'https://192.168.56.101:3000';

const socket = io(SERVER_URL);

let device;
let sendTransport;
let recvTransport;
let localStream;
let peerId;

const consumers = new Map();
const remoteStreams = new Map();
const pendingProducers = [];
const consumedProducers = new Set();

const joinBtn = document.getElementById('joinBtn');
const leaveBtn = document.getElementById('leaveBtn');
const micBtn = document.getElementById('micBtn');
const cameraBtn = document.getElementById('cameraBtn');
const localVideo = document.getElementById('localVideo');
const videos = document.getElementById('videos');
const status = document.getElementById('status');

const chatInput = document.getElementById('chatInput');
const sendBtn = document.getElementById('sendBtn');
const messages = document.getElementById('messages');

function request(event, data = {}) {
  return new Promise((resolve, reject) => {
    socket.timeout(15000).emit(event, data, (error, response) => {
      if (error) return reject(error);
      if (response?.error) return reject(new Error(response.error));
      resolve(response);
    });
  });
}

function setStatus(message) {
  status.textContent = message;
}

function addChatMessage(name, message, time = '') {

 const div = document.createElement('div');

 div.className = 'chat-message';

 div.innerHTML = `<strong>${name}:</strong> ${message}`;


 messages.appendChild(div);

 messages.scrollTop = messages.scrollHeight;

}

function addRemoteVideo(id, name) {
   let video = document.getElementById(`video-${id}`);

  if (!video) {
    const box = document.createElement('div');
    box.className = 'video-box';
    box.id = `box-${id}`;

    video = document.createElement('video');
    video.id = `video-${id}`;
    video.autoplay = true;
    video.playsInline = true;

    const label = document.createElement('p');
    label.textContent = name || 'Participante';

    box.append(video, label);
    videos.appendChild(box);
  }

  return video;
}

async function createTransport(direction) {
  const data = await request('createTransport', { direction });

  const transport = direction === 'send'
    ? device.createSendTransport(data)
    : device.createRecvTransport(data);

  transport.on('connect', ({ dtlsParameters }, callback, errback) => {
    request('connectTransport', {
      transportId: transport.id,
      dtlsParameters
    }).then(callback).catch(errback);
  });

  if (direction === 'send') {
    transport.on('produce', ({ kind, rtpParameters }, callback, errback) => {
      request('produce', {
        transportId: transport.id,
        kind,
        rtpParameters
      }).then(({ id }) => callback({ id })).catch(errback);
    });
  }

  return transport;
}

async function consumeProducer(info) {
  if (consumedProducers.has(info.producerId)) return;
  if (!recvTransport) {
    pendingProducers.push(info);
    return;
  }

  consumedProducers.add(info.producerId);

  try {
    const data = await request('consume', {
      transportId: recvTransport.id,
      producerId: info.producerId,
      rtpCapabilities: device.recvRtpCapabilities
    });

    const consumer = await recvTransport.consume({
      id: data.id,
      producerId: data.producerId,
      kind: data.kind,
      rtpParameters: data.rtpParameters
    });

    consumers.set(consumer.id, {
      consumer,
      peerId: data.peerId,
      producerId: data.producerId
    });

    let stream = remoteStreams.get(data.peerId);

    if (!stream) {
      stream = new MediaStream();
      remoteStreams.set(data.peerId, stream);
    }

    stream.addTrack(consumer.track);

    const video = addRemoteVideo(data.peerId, data.name);
    video.srcObject = stream;
    video.play().catch(() => {});

    await request('resumeConsumer', {
      consumerId: consumer.id
    });

    consumer.on('trackended', () => {
      stream.removeTrack(consumer.track);
    });

    console.log('Recibiendo', data.kind, 'de', data.name);
  } catch (error) {
    consumedProducers.delete(info.producerId);
    console.error('Error consumiendo:', error);
  }
}

async function joinRoom() {
  try {
    joinBtn.disabled = true;
    setStatus('Solicitando cámara y micrófono...');

    const name = document.getElementById('name').value.trim();
    const roomId = document.getElementById('room').value.trim();

    if (!name || !roomId) {
      throw new Error('Escribe tu nombre y el nombre de la sala');
    }

    localStream = await navigator.mediaDevices.getUserMedia({
      audio: true,
      video: {
        width: { ideal: 640 },
        height: { ideal: 480 },
        frameRate: { ideal: 20, max: 30 }
      }
    });

    localVideo.srcObject = localStream;

    const joined = await request('joinRoom', {
      roomId,
      name
    });

    peerId = joined.peerId;

    device = new mediasoupClient.Device();

    await device.load({
      routerRtpCapabilities: joined.routerRtpCapabilities
    });

    sendTransport = await createTransport('send');
    recvTransport = await createTransport('recv');

    for (const info of joined.existingProducers) {
      await consumeProducer(info);
    }

    while (pendingProducers.length) {
      await consumeProducer(pendingProducers.shift());
    }

    const audioTrack = localStream.getAudioTracks()[0];
    const videoTrack = localStream.getVideoTracks()[0];

    await sendTransport.produce({ track: audioTrack });
    await sendTransport.produce({ track: videoTrack });

    joinBtn.disabled = true;
    leaveBtn.disabled = false;
    micBtn.disabled = false;
    cameraBtn.disabled = false;

    setStatus('Conectado a la sala: ' + roomId);

    console.log('Videoconferencia iniciada');
  } catch (error) {
    console.error(error);
    setStatus('Error: ' + error.message);
    joinBtn.disabled = false;
  }
}

function leaveRoom() {
  if (localStream) {
    localStream.getTracks().forEach(track => track.stop());
  }

  sendTransport?.close();
  recvTransport?.close();

  for (const item of consumers.values()) {
    item.consumer.close();
  }

  socket.disconnect();

  localVideo.srcObject = null;
  videos.innerHTML = '';

  setStatus('Has salido de la sala');
}

joinBtn.addEventListener('click', joinRoom);
leaveBtn.addEventListener('click', leaveRoom);

micBtn.addEventListener('click', () => {
  const track = localStream?.getAudioTracks()[0];
  if (!track) return;

  track.enabled = !track.enabled;
  micBtn.textContent = track.enabled ? 'Silenciar micrófono' : 'Activar micrófono';
});

cameraBtn.addEventListener('click', () => {
  const track = localStream?.getVideoTracks()[0];
  if (!track) return;

  track.enabled = !track.enabled;
  cameraBtn.textContent = track.enabled ? 'Apagar cámara' : 'Encender cámara';
});

sendBtn.addEventListener('click', () => {

 const message = chatInput.value.trim();

 if (!message) return;

 socket.emit('chatMessage', {
   roomId: document.getElementById('room').value.trim(),
   name: document.getElementById('name').value.trim(),
   message
 });

 addChatMessage('Yo', message);

 chatInput.value = '';

});

chatInput.addEventListener('keypress', event => {

 if (event.key === 'Enter') {
   sendBtn.click();
 }

});

socket.on('newProducer', info => {
  consumeProducer(info);
});

socket.on('chatMessage', data => {

 addChatMessage(
   data.name,
   data.message,
   data.time
 );

});

socket.on('consumerClosed', ({ consumerId, producerId }) => {
  const item = consumers.get(consumerId);

  if (item) {
    item.consumer.close();
    consumers.delete(consumerId);
  }

  if (producerId) {
    consumedProducers.delete(producerId);
  }
});

socket.on('peerLeft', ({ peerId: leftPeerId }) => {
  for (const [id, item] of consumers) {
    if (item.peerId === leftPeerId) {
      item.consumer.close();
      consumers.delete(id);
      consumedProducers.delete(item.producerId);
    }
  }

  remoteStreams.delete(leftPeerId);
  document.getElementById(`box-${leftPeerId}`)?.remove();

  console.log('Un participante salió');
});

socket.on('connect', () => {
  console.log('Conectado al servidor');
});

socket.on('connect_error', error => {
  console.error('Error de conexión:', error.message);
});
