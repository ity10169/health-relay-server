const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;

// Mappa userId -> WebSocket client
const sessions = new Map();

// Crea server WebSocket
const wss = new WebSocket.Server({ port: PORT });

console.log(`🚀 Relay server started on ws://localhost:${PORT}`);

wss.on('connection', (ws) => {
  console.log('📱 New connection established');

  let registeredUserId = null;

  ws.on('message', (raw) => {
    try {
      const message = JSON.parse(raw.toString());
      const type = message.type;

      switch (type) {
        case 'register':
          handleRegister(ws, message);
          registeredUserId = message.userId;
          break;

        case 'message':
          handleMessage(ws, message, registeredUserId);
          break;

        case 'ping':
          // Keepalive
          ws.send(JSON.stringify({ type: 'pong' }));
          break;

        default:
          console.warn(`⚠️  Unknown message type: ${type}`);
          ws.send(JSON.stringify({
            type: 'error',
            error: `Unknown message type: ${type}`
          }));
      }
    } catch (err) {
      console.error('❌ Error parsing message:', err.message);
      ws.send(JSON.stringify({
        type: 'error',
        error: 'Invalid JSON'
      }));
    }
  });

  ws.on('close', () => {
    if (registeredUserId) {
      console.log(`👋 User disconnected: ${registeredUserId}`);
      sessions.delete(registeredUserId);
    } else {
      console.log('👋 Unregistered connection closed');
    }
  });

  ws.on('error', (err) => {
    console.error('❌ WebSocket error:', err.message);
  });
});

/**
 * Gestisce registrazione di un userId.
 * Formato: { type: 'register', userId: 'mainUserId-123' }
 */
function handleRegister(ws, message) {
  const userId = message.userId;

  if (!userId || typeof userId !== 'string') {
    ws.send(JSON.stringify({
      type: 'error',
      error: 'Missing or invalid userId'
    }));
    return;
  }

  // Se userId già registrato, chiudi la vecchia sessione
  const oldSession = sessions.get(userId);
  if (oldSession && oldSession.readyState === WebSocket.OPEN) {
    console.log(`🔄 Replacing existing session for ${userId}`);
    oldSession.close(1000, 'Replaced by new session');
  }

  // Registra nuova sessione
  sessions.set(userId, ws);
  console.log(`✅ User registered: ${userId} (total sessions: ${sessions.size})`);

  // Conferma registrazione
  ws.send(JSON.stringify({
    type: 'registered',
    userId: userId
  }));
}

/**
 * Gestisce inoltro messaggio cifrato a un altro userId.
 * 
 * Formato: 
 * {
 *   type: 'message',
 *   payload: {
 *     to: 'destinatario-userId',
 *     from: 'mittente-userId',
 *     cipher: 'base64-encrypted-data'
 *   }
 * }
 */
function handleMessage(ws, message, fromUserId) {
  const payload = message.payload;

  if (!payload || typeof payload !== 'object') {
    ws.send(JSON.stringify({
      type: 'error',
      error: 'Missing or invalid payload'
    }));
    return;
  }

  const { to, from, cipher } = payload;

  // Validazione base
  if (!to || !from || !cipher) {
    ws.send(JSON.stringify({
      type: 'error',
      error: 'Payload must contain: to, from, cipher'
    }));
    return;
  }

  // Verifica che mittente corrisponda a userId registrato (sicurezza base)
  if (fromUserId && from !== fromUserId) {
    console.warn(`⚠️  User ${fromUserId} tried to send as ${from}`);
    ws.send(JSON.stringify({
      type: 'error',
      error: 'From field must match your registered userId'
    }));
    return;
  }

  // Cerca sessione del destinatario
  const targetSession = sessions.get(to);

  if (!targetSession || targetSession.readyState !== WebSocket.OPEN) {
    console.warn(`⚠️  Target user not connected: ${to}`);
    ws.send(JSON.stringify({
      type: 'error',
      error: `User ${to} is not online`
    }));
    return;
  }

  // Inoltra messaggio cifrato (server NON vede il contenuto)
  console.log(`📨 Forwarding message: ${from} → ${to} (cipher length: ${cipher.length})`);
  
  targetSession.send(JSON.stringify({
    type: 'message',
    payload: payload // Inoltro diretto senza modifiche
  }));

  // Opzionale: conferma invio al mittente
  ws.send(JSON.stringify({
    type: 'message_sent',
    to: to
  }));
}

// Gestione graceful shutdown
process.on('SIGINT', () => {
  console.log('\n🛑 Shutting down relay server...');
  wss.close(() => {
    console.log('✅ Server closed');
    process.exit(0);
  });
});
