const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 5e6, // Лимит 5 МБ для передачи фото-аватарок
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));

// Хранилище пользователей и чатов в памяти сервера
// Примечание: на бесплатном тарифе Render при перезапуске контейнера память очищается
const users = new Map();       // username (lowercase) -> { name, username, phone, bio, avatar, online, lastSeen }
const socketToUser = new Map(); // socket.id -> username (lowercase)
const messages = new Map();    // roomId -> Array<{ id, from, to, text, time, read }>

function getRoomId(u1, u2) {
  return [u1.toLowerCase(), u2.toLowerCase()].sort().join('__');
}

io.on('connection', (socket) => {
  // Регистрация или вход пользователя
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
    // Если ник занят другим телефоном — отклоняем
    if (existing && existing.phone !== userData.phone && !userData.isReconnect) {
      return callback?.({ ok: false, error: 'Этот @username уже занят' });
    }

    const profile = {
      name: userData.name.trim(),
      username: cleanUsername,
      phone: userData.phone || existing?.phone || '',
      bio: userData.bio !== undefined ? userData.bio : (existing?.bio || ''),
      avatar: userData.avatar !== undefined ? userData.avatar : (existing?.avatar || ''),
      online: true,
      lastSeen: 'в сети'
    };

    users.set(key, profile);
    socketToUser.set(socket.id, key);
    socket.join(`user:${key}`);

    // Отправляем клиенту список всех зарегистрированных пользователей и его историю
    const allUsers = Array.from(users.values()).map(u => ({
      name: u.name,
      username: u.username,
      phone: u.phone,
      bio: u.bio,
      avatar: u.avatar,
      online: u.online,
      lastSeen: u.lastSeen
    }));

    const userHistory = {};
    for (const [roomId, msgs] of messages.entries()) {
      if (roomId.split('__').includes(key)) {
        userHistory[roomId] = msgs;
      }
    }

    callback?.({ ok: true, profile, users: allUsers, history: userHistory });

    // Уведомляем всех о новом пользователе / статусе онлайн
    io.emit('user_updated', profile);
  });

  // Обновление профиля (аватар, имя, о себе)
  socket.on('update_profile', (updates, callback) => {
    const key = socketToUser.get(socket.id);
    if (!key || !users.has(key)) return;

    const current = users.get(key);
    const updated = {
      ...current,
      name: updates.name ? updates.name.trim() : current.name,
      bio: updates.bio !== undefined ? updates.bio : current.bio,
      avatar: updates.avatar !== undefined ? updates.avatar : current.avatar
    };
    users.set(key, updated);
    io.emit('user_updated', updated);
    callback?.({ ok: true, profile: updated });
  });

  // Поиск пользователей по нику или имени
  socket.on('search_users', (query, callback) => {
    const q = (query || '').replace(/^@+/, '').trim().toLowerCase();
    const list = Array.from(users.values()).filter(u =>
      !q || u.username.toLowerCase().includes(q) || u.name.toLowerCase().includes(q)
    );
    callback?.(list);
  });

  // Отправка личного сообщения
  socket.on('send_message', ({ to, text }, callback) => {
    const fromKey = socketToUser.get(socket.id);
    if (!fromKey || !to || !text || !text.trim()) return;

    const toKey = to.replace(/^@+/, '').trim().toLowerCase();
    const roomId = getRoomId(fromKey, toKey);

    const now = new Date();
    const timeStr = now.toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });

    const msg = {
      id: Date.now() + '_' + Math.random().toString(36).slice(2, 7),
      from: users.get(fromKey)?.username || fromKey,
      to: users.get(toKey)?.username || to,
      text: text.trim(),
      time: timeStr,
      timestamp: Date.now()
    };

    if (!messages.has(roomId)) messages.set(roomId, []);
    messages.get(roomId).push(msg);

    // Доставляем отправителю и получателю в реальном времени
    io.to(`user:${fromKey}`).to(`user:${toKey}`).emit('new_message', { roomId, msg });
    callback?.({ ok: true, msg });
  });

  // Индикатор «печатает...»
  socket.on('typing', ({ to, isTyping }) => {
    const fromKey = socketToUser.get(socket.id);
    if (!fromKey || !to) return;
    const toKey = to.replace(/^@+/, '').trim().toLowerCase();
    io.to(`user:${toKey}`).emit('user_typing', {
      from: users.get(fromKey)?.username || fromKey,
      isTyping: !!isTyping
    });
  });

  // Отключение клиента
  socket.on('disconnect', () => {
    const key = socketToUser.get(socket.id);
    socketToUser.delete(socket.id);
    if (key && users.has(key)) {
      // Проверяем, не остались ли другие вкладки этого пользователя
      const stillConnected = Array.from(socketToUser.values()).includes(key);
      if (!stillConnected) {
        const u = users.get(key);
        const time = new Date().toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });
        u.online = false;
        u.lastSeen = `был(а) в ${time}`;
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
