const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const port = process.env.PORT || 3000;

// Serve static files from the "public" directory
app.use(express.static(path.join(__dirname, 'public')));

// Create HTTP server
const server = http.createServer(app);

// Create WebSocket server attached to the HTTP server
const wss = new WebSocket.Server({ server });

// Keep track of active connections and matchmaking queue
// Map to track active client sockets: id -> socket
const clients = new Map();
// Set of clients waiting in the matchmaking queue (contains socket IDs)
let matchQueue = [];
// Map of matches: id -> partnerId
const matches = new Map();

// Helper to generate unique IDs
let idCounter = 0;
function generateUniqueId() {
  idCounter += 1;
  return `user_${idCounter}_${Math.random().toString(36).substr(2, 9)}`;
}

// Helper to clean up a client's matchmaking state
function disconnectMatch(clientId) {
  const partnerId = matches.get(clientId);
  if (partnerId) {
    const partnerSocket = clients.get(partnerId);
    if (partnerSocket && partnerSocket.readyState === WebSocket.OPEN) {
      partnerSocket.send(JSON.stringify({ type: 'peer_disconnected' }));
    }
    matches.delete(clientId);
    matches.delete(partnerId);
    console.log(`Match broken between ${clientId} and ${partnerId}`);
  }
}

// Helper to remove client from queue
function removeFromQueue(clientId) {
  matchQueue = matchQueue.filter(id => id !== clientId);
}

// Matchmaker logic
function runMatchmaker() {
  while (matchQueue.length >= 2) {
    const peer1Id = matchQueue.shift();
    const peer2Id = matchQueue.shift();

    const socket1 = clients.get(peer1Id);
    const socket2 = clients.get(peer2Id);

    // Verify both sockets are still open and active
    if (socket1 && socket1.readyState === WebSocket.OPEN && socket2 && socket2.readyState === WebSocket.OPEN) {
      matches.set(peer1Id, peer2Id);
      matches.set(peer2Id, peer1Id);

      console.log(`Matched ${peer1Id} with ${peer2Id}`);

      // Notify peer 1 (Initiator)
      socket1.send(JSON.stringify({
        type: 'matched',
        peerId: peer2Id,
        isInitiator: true
      }));

      // Notify peer 2 (Receiver)
      socket2.send(JSON.stringify({
        type: 'matched',
        peerId: peer1Id,
        isInitiator: false
      }));
    } else {
      // Put back active peers who were not matched
      if (socket1 && socket1.readyState === WebSocket.OPEN) {
        matchQueue.unshift(peer1Id);
      }
      if (socket2 && socket2.readyState === WebSocket.OPEN) {
        matchQueue.unshift(peer2Id);
      }
    }
  }
}

// WebSocket Connection Handler
wss.on('connection', (ws) => {
  const clientId = generateUniqueId();
  clients.set(clientId, ws);
  console.log(`Client connected: ${clientId}. Total active: ${clients.size}`);

  // Send client back their own ID
  ws.send(JSON.stringify({ type: 'welcome', id: clientId }));

  ws.on('message', (messageText) => {
    let message;
    try {
      message = JSON.parse(messageText);
    } catch (e) {
      console.error(`Invalid JSON from ${clientId}:`, messageText);
      return;
    }

    switch (message.type) {
      case 'join':
        console.log(`${clientId} requested to join the queue`);
        // Clean up previous match if any
        disconnectMatch(clientId);
        removeFromQueue(clientId);

        // Put in queue
        matchQueue.push(clientId);
        ws.send(JSON.stringify({ type: 'waiting' }));
        runMatchmaker();
        break;

      case 'signal':
        // Forward WebRTC signals (Offers, Answers, ICE candidates) to the partner
        const partnerId = matches.get(clientId);
        if (partnerId) {
          const partnerSocket = clients.get(partnerId);
          if (partnerSocket && partnerSocket.readyState === WebSocket.OPEN) {
            partnerSocket.send(JSON.stringify({
              type: 'signal',
              senderId: clientId,
              data: message.data
            }));
          }
        }
        break;

      case 'chat':
        // Forward text messages to the partner
        const chatPartnerId = matches.get(clientId);
        if (chatPartnerId) {
          const chatPartnerSocket = clients.get(chatPartnerId);
          if (chatPartnerSocket && chatPartnerSocket.readyState === WebSocket.OPEN) {
            chatPartnerSocket.send(JSON.stringify({
              type: 'chat',
              text: message.text
            }));
          }
        }
        break;

      case 'next':
        console.log(`${clientId} requested Next partner`);
        disconnectMatch(clientId);
        removeFromQueue(clientId);
        
        // Re-join matchmaking queue
        matchQueue.push(clientId);
        ws.send(JSON.stringify({ type: 'waiting' }));
        runMatchmaker();
        break;

      case 'stop':
        console.log(`${clientId} requested Stop`);
        disconnectMatch(clientId);
        removeFromQueue(clientId);
        ws.send(JSON.stringify({ type: 'idle' }));
        break;

      default:
        console.warn(`Unknown message type: ${message.type}`);
    }
  });

  ws.on('close', () => {
    console.log(`Client disconnected: ${clientId}`);
    disconnectMatch(clientId);
    removeFromQueue(clientId);
    clients.delete(clientId);
  });
});

// Start Server
server.listen(port, () => {
  console.log(`Server listening on port ${port}`);
});
