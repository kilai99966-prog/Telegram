const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 5e6,
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

const users = new Map();
const socketToUser = new Map();
const messages = new Map();
const groupsAndChannels = new Map();

function getDirectRoomId(u1, u2) {
  return 'dm__' + [u1.toLowerCase(), u2.toLowerCase()].sort().join('__');
}

function nowTimeStr() {
  return new Date().toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });
}

function getAllUsersArray() {
  return Array.from(users.values()).map(u => ({
    name: u.name,
    username: u.username,
    phone: u.phone,
    bio: u.bio,
    avatar: u.avatar,
    online: u.online,
    lastSeen: u.lastSeen,
    lastSeenTs: u.lastSeenTs || 0
  }));
}

function getRoomsForUser(key) {
  const result = [];
  for (const room of groupsAndChannels.values()) {
    if (room.type === 'channel' || room.members.includes(key)) {
      result.push(room);
    }
  }
  return result;
}

io.on('connection', (socket) => {
  socket.on('auth', (userData, callback) => {
    if (!userData || !userData.username || !userData.name) {
      return callback?.({ ok: false, error: 'Заполните имя и @username' });
    }

    const cleanUsername = userData.username.replace(/^@+/, '').trim();
    const key = cleanUsername.toLowerCase();

    if (!/^[a-zA-Z0-9_]{3,24}$/.test(cleanUsername)) {
      return callback?.({ ok: false, error: 'Ник: 3–24 символа (латиница, цифры, _)' });
    }

    const existing = users.get(key);
    if (existing && existing.phone !== userData.phone && !userData.isReconnect) {
      return callback?.({ ok: false, error: 'Этот @username уже занят' });
    }

    const nowTs = Date.now();
    const profile = {
      name: userData.name.trim(),
      username: cleanUsername,
      phone: userData.phone || existing?.phone || '',
      bio: userData.bio !== undefined ? userData.bio : (existing?.bio || ''),
      avatar: userData.avatar !== undefined ? userData.avatar : (existing?.avatar || ''),
      online: true,
      lastSeen: 'в сети',
      lastSeenTs: nowTs
    };

    users.set(key, profile);
    socketToUser.set(socket.id, key);
    socket.join(`user:${key}`);

    const userHistory = {};
    for (const [roomId, msgs] of messages.entries()) {
      if (roomId.startsWith('dm__') && roomId.split('__').includes(key)) {
        userHistory[roomId] = msgs;
      }
    }

    for (const room of groupsAndChannels.values()) {
      socket.join(`room:${room.id}`);
      userHistory[room.id] = room.messages || [];
    }

    callback?.({
      ok: true,
      profile,
      users: getAllUsersArray(),
      rooms: getRoomsForUser(key),
      history: userHistory
    });

    io.emit('user_updated', profile);
  });

  socket.on('update_profile', (updates, callback) => {
    const key = socketToUser.get(socket.id);
    if (!key || !users.has(key)) return;

    const current = users.get(key);
    const updated = {
      ...current,
      name: updates.name ? updates.name.trim() : current.name,
      bio: updates.bio !== undefined ? updates.bio : current.bio,
      avatar: updates.avatar !== undefined ? updates.avatar : current.avatar,
      lastSeenTs: Date.now()
    };
    users.set(key, updated);
    io.emit('user_updated', updated);
    callback?.({ ok: true, profile: updated });
  });

  socket.on('create_room', ({ type, title, members }, callback) => {
    const key = socketToUser.get(socket.id);
    if (!key || !users.has(key)) return;

    const cleanTitle = (title || '').trim();
    if (!cleanTitle) {
      return callback?.({ ok: false, error: 'Введите название' });
    }

    const roomType = type === 'channel' ? 'channel' : 'group';
    const roomId = `${roomType}_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    const cleanMembers = Array.from(new Set([
      key,
      ...(Array.isArray(members) ? members.map(m => String(m).replace(/^@+/, '').toLowerCase()) : [])
    ])).filter(m => users.has(m));

    const roomObj = {
      id: roomId,
      type: roomType,
      title: cleanTitle,
      owner: key,
      members: cleanMembers,
      messages: []
    };

    groupsAndChannels.set(roomId, roomObj);
    messages.set(roomId, roomObj.messages);
    io.socketsJoin(`room:${roomId}`);

    io.emit('room_created', roomObj);
    callback?.({ ok: true, room: roomObj });
  });

  socket.on('send_message', ({ to, roomId: directRoomId, isGroupOrChannel, text }, callback) => {
    const fromKey = socketToUser.get(socket.id);
    if (!fromKey || !text || !text.trim()) return;

    const msg = {
      id: Date.now() + '_' + Math.random().toString(36).slice(2, 7),
      from: users.get(fromKey)?.username || fromKey,
      fromName: users.get(fromKey)?.name || fromKey,
      text: text.trim(),
      time: nowTimeStr(),
      timestamp: Date.now()
    };

    if (isGroupOrChannel && directRoomId && groupsAndChannels.has(directRoomId)) {
      const room = groupsAndChannels.get(directRoomId);
      msg.roomId = directRoomId;
      room.messages.push(msg);
      messages.set(directRoomId, room.messages);
      io.to(`room:${directRoomId}`).emit('new_message', { roomId: directRoomId, msg });
      return callback?.({ ok: true, msg });
    }

    if (!to) return;
    const toKey = to.replace(/^@+/, '').trim().toLowerCase();
    const roomId = getDirectRoomId(fromKey, toKey);
    msg.to = users.get(toKey)?.username || to;
    msg.roomId = roomId;

    if (!messages.has(roomId)) messages.set(roomId, []);
    messages.get(roomId).push(msg);

    io.to(`user:${fromKey}`).to(`user:${toKey}`).emit('new_message', { roomId, msg });
    callback?.({ ok: true, msg });
  });

  socket.on('typing', ({ to, isTyping }) => {
    const fromKey = socketToUser.get(socket.id);
    if (!fromKey || !to) return;
    const toKey = to.replace(/^@+/, '').trim().toLowerCase();
    io.to(`user:${toKey}`).emit('user_typing', {
      from: users.get(fromKey)?.username || fromKey,
      isTyping: !!isTyping
    });
  });

  socket.on('disconnect', () => {
    const key = socketToUser.get(socket.id);
    socketToUser.delete(socket.id);
    if (key && users.has(key)) {
      const stillConnected = Array.from(socketToUser.values()).includes(key);
      if (!stillConnected) {
        const u = users.get(key);
        const nowTs = Date.now();
        u.online = false;
        u.lastSeen = `был(а) в ${nowTimeStr()}`;
        u.lastSeenTs = nowTs;
        users.set(key, u);
        io.emit('user_updated', u);
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Messenger server running on port ${PORT}`);
});
