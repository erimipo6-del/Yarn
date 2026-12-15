/**
 * Yarn - server
 * Express serves the app and the sign-up / login endpoints.
 * Socket.IO powers everything real-time: chatrooms, private chats, friends, presence.
 * Data is kept in memory and saved to yarn-data.json so it survives restarts.
 */

const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const DATA_FILE = process.env.YARN_DATA || path.join(__dirname, 'yarn-data.json');

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------
const AVATARS = ['😀', '😎', '🤩', '😇', '🥳', '😜', '🤓', '😏', '🦁', '🐯', '🐼', '🦊', '🐸', '🐵', '🦄', '🐙', '🍕', '🔥', '⚡', '🌟', '🎧', '🎮', '⚽', '🏀', '🎨', '🚀', '🌴', '🍉', '👑', '💎'];
const ROOM_EMOJIS = ['💬', '🔥', '🎵', '⚽', '🎮', '💼', '🎓', '📱', '🎬', '❤️', '😂', '🌍', '🍔', '🏆', '🧠', '🚗'];
const COLORS = ['#f4511e', '#e91e63', '#9c27b0', '#5e35b1', '#3949ab', '#1e88e5', '#039be5', '#00897b', '#43a047', '#7cb342', '#f9a825', '#fb8c00', '#6d4c41', '#546e7a'];
const GENDERS = ['', 'male', 'female', 'other'];

const DEFAULT_ROOMS = [
  ['lagos-gist', 'Lagos Gist', '🌍', 'Everything happening in Lagos and beyond'],
  ['naija-music', 'Naija Music', '🎵', 'Afrobeats, Amapiano and new releases'],
  ['football-arena', 'Football Arena', '⚽', 'Match talk, transfers and banter'],
  ['love-friendship', 'Love & Friendship', '❤️', 'Meet people, make friends, find love'],
  ['campus-gist', 'Campus Gist', '🎓', 'Lectures, hostels and school life'],
  ['tech-gadgets', 'Tech & Gadgets', '📱', 'Phones, apps, coding and gadgets'],
  ['gaming-zone', 'Gaming Zone', '🎮', 'Mobile, console and PC gaming'],
  ['jobs-hustle', 'Jobs & Hustle', '💼', 'Jobs, side hustles and business ideas'],
  ['movies-tv', 'Movies & TV', '🎬', 'Nollywood, Hollywood and series'],
  ['general-yarn', 'General Yarn', '💬', 'Talk about anything at all']
];

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------
let db = { users: {}, rooms: {}, dms: {}, sessions: {} };

function load() {
  try {
    const saved = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    db = Object.assign(db, saved);
  } catch (e) {
    /* first run - start fresh */
  }
  for (const [id, name, emoji, desc] of DEFAULT_ROOMS) {
    if (!db.rooms[id]) {
      db.rooms[id] = { id, name, emoji, desc, builtin: true, owner: null, createdAt: Date.now(), messages: [] };
    }
  }
}

let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    fs.writeFile(DATA_FILE + '.tmp', JSON.stringify(db), err => {
      if (!err) fs.rename(DATA_FILE + '.tmp', DATA_FILE, () => {});
    });
  }, 500);
}

function flushSync() {
  try {
    fs.writeFileSync(DATA_FILE, JSON.stringify(db));
  } catch (e) {
    /* ignore */
  }
}
process.on('SIGINT', () => { flushSync(); process.exit(0); });
process.on('SIGTERM', () => { flushSync(); process.exit(0); });

load();

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
const uid = () => crypto.randomBytes(8).toString('hex');
const clean = (s, max) => String(s == null ? '' : s).replace(/\s+/g, ' ').trim().slice(0, max);
const cleanMsg = s => String(s == null ? '' : s).replace(/\r/g, '').replace(/\n{3,}/g, '\n\n').trim().slice(0, 1000);
const dmKey = (a, b) => [a, b].sort().join('|');

const scrypt = (pw, salt) =>
  new Promise((resolve, reject) => {
    crypto.scrypt(pw, salt, 64, (err, key) => (err ? reject(err) : resolve(key.toString('hex'))));
  });

function pickFor(id, list) {
  let h = 7;
  for (const ch of id) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return list[h % list.length];
}

function newSession(username) {
  const token = crypto.randomBytes(24).toString('hex');
  db.sessions[token] = { username, created: Date.now() };
  save();
  return token;
}

// Presence: username -> Set of socket ids
const online = new Map();
const isOnline = name => online.has(name) && online.get(name).size > 0;

function relation(viewer, user) {
  if (viewer.username === user.username) return 'self';
  if (viewer.friends.includes(user.username)) return 'friend';
  if (viewer.outgoing.includes(user.username)) return 'outgoing';
  if (viewer.incoming.includes(user.username)) return 'incoming';
  return 'none';
}

function publicUser(u, viewerName) {
  if (!u) return null;
  const viewer = viewerName && db.users[viewerName];
  return {
    username: u.username,
    display: u.display,
    status: u.status,
    bio: u.bio,
    gender: u.gender,
    age: u.age,
    location: u.location,
    avatar: u.avatar,
    color: u.color,
    online: isOnline(u.username),
    lastSeen: u.lastSeen,
    joined: u.createdAt,
    relation: viewer ? relation(viewer, u) : 'none'
  };
}

function decorate(m) {
  if (m.type === 'sys') return m;
  const u = db.users[m.from];
  return { ...m, display: u ? u.display : m.from, avatar: u ? u.avatar : '👤', color: u ? u.color : '#888888' };
}

// Rooms: roomId -> Map(username -> Set(socketId))
const roomMembers = {};
const memberList = roomId => {
  const m = roomMembers[roomId];
  if (!m) return [];
  return [...m.keys()].map(n => {
    const u = db.users[n];
    return { username: n, display: u.display, avatar: u.avatar, color: u.color };
  });
};
const roomInfo = r => ({
  id: r.id,
  name: r.name,
  emoji: r.emoji,
  desc: r.desc,
  builtin: !!r.builtin,
  owner: r.owner,
  count: roomMembers[r.id] ? roomMembers[r.id].size : 0
});

// People a user has a relationship with (friends + anyone they have chatted with)
function contactsOf(name) {
  const set = new Set(db.users[name] ? db.users[name].friends : []);
  for (const key of Object.keys(db.dms)) {
    const [a, b] = key.split('|');
    if (a === name) set.add(b);
    else if (b === name) set.add(a);
  }
  return set;
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------
const app = express();
const server = http.createServer(app);
app.disable('x-powered-by');
app.use(express.json({ limit: '20kb' }));

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/health', (req, res) => res.json({ ok: true, online: online.size }));

const attempts = new Map();
function authLimiter(req, res, next) {
  const now = Date.now();
  const list = (attempts.get(req.ip) || []).filter(t => now - t < 10 * 60 * 1000);
  if (list.length >= 30) return res.status(429).json({ error: 'Too many attempts. Please try again in a few minutes.' });
  list.push(now);
  attempts.set(req.ip, list);
  next();
}

app.post('/api/register', authLimiter, async (req, res) => {
  try {
    const username = String((req.body && req.body.username) || '').trim();
    const password = String((req.body && req.body.password) || '');
    if (!/^[A-Za-z0-9_]{3,20}$/.test(username)) {
      return res.status(400).json({ error: 'Username must be 3-20 letters, numbers or underscores.' });
    }
    if (password.length < 6 || password.length > 100) {
      return res.status(400).json({ error: 'Password must be at least 6 characters.' });
    }
    const id = username.toLowerCase();
    if (db.users[id]) return res.status(409).json({ error: 'That username is already taken.' });

    const salt = crypto.randomBytes(16).toString('hex');
    db.users[id] = {
      username: id,
      display: username,
      salt,
      hash: await scrypt(password, salt),
      status: 'Just joined Yarn 🧶',
      bio: '',
      gender: '',
      age: 0,
      location: '',
      avatar: pickFor(id, AVATARS),
      color: pickFor(id + 'c', COLORS),
      friends: [],
      incoming: [],
      outgoing: [],
      createdAt: Date.now(),
      lastSeen: Date.now()
    };
    res.json({ token: newSession(id) });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: 'Something went wrong. Please try again.' });
  }
});

app.post('/api/login', authLimiter, async (req, res) => {
  try {
    const id = String((req.body && req.body.username) || '').trim().toLowerCase();
    const password = String((req.body && req.body.password) || '');
    const user = db.users[id];
    const bad = () => res.status(401).json({ error: 'Wrong username or password.' });
    if (!user) return bad();
    const attempt = Buffer.from(await scrypt(password, user.salt), 'hex');
    const actual = Buffer.from(user.hash, 'hex');
    if (attempt.length !== actual.length || !crypto.timingSafeEqual(attempt, actual)) return bad();
    res.json({ token: newSession(id) });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: 'Something went wrong. Please try again.' });
  }
});

app.post('/api/logout', (req, res) => {
  const token = req.body && req.body.token;
  if (token && db.sessions[token]) {
    delete db.sessions[token];
    save();
  }
  res.json({ ok: true });
});

// ---------------------------------------------------------------------------
// Real-time
// ---------------------------------------------------------------------------
const io = new Server(server);

io.use((socket, next) => {
  const token = socket.handshake.auth && socket.handshake.auth.token;
  const session = token && db.sessions[token];
  if (!session || !db.users[session.username]) return next(new Error('unauthorized'));
  socket.username = session.username;
  next();
});

function announcePresence(name, isNowOnline) {
  for (const other of contactsOf(name)) {
    io.to('user:' + other).emit('presence', { username: name, online: isNowOnline });
  }
}

function sysMessage(text) {
  return { id: uid(), type: 'sys', text, ts: Date.now() };
}

function joinRoom(socket, me, roomId, myRooms) {
  if (myRooms.has(roomId)) return;
  myRooms.add(roomId);
  socket.join('room:' + roomId);
  const members = roomMembers[roomId] || (roomMembers[roomId] = new Map());
  const isNew = !members.has(me);
  if (isNew) members.set(me, new Set());
  members.get(me).add(socket.id);
  if (isNew) {
    socket.to('room:' + roomId).emit('room:message', { roomId, msg: sysMessage(db.users[me].display + ' joined the room') });
    io.to('room:' + roomId).emit('room:members', { roomId, members: memberList(roomId) });
    io.emit('room:count', { id: roomId, count: members.size });
  }
}

function leaveRoom(socket, me, roomId, myRooms) {
  if (!myRooms.has(roomId)) return;
  myRooms.delete(roomId);
  socket.leave('room:' + roomId);
  const members = roomMembers[roomId];
  if (!members || !members.has(me)) return;
  const sockets = members.get(me);
  sockets.delete(socket.id);
  if (sockets.size === 0) {
    members.delete(me);
    io.to('room:' + roomId).emit('room:message', { roomId, msg: sysMessage(db.users[me].display + ' left the room') });
    io.to('room:' + roomId).emit('room:members', { roomId, members: memberList(roomId) });
    io.emit('room:count', { id: roomId, count: members.size });
  }
}

io.on('connection', socket => {
  const me = socket.username;
  const myRooms = new Set();
  socket.join('user:' + me);

  if (!online.has(me)) online.set(me, new Set());
  const firstConnection = online.get(me).size === 0;
  online.get(me).add(socket.id);
  if (firstConnection) announcePresence(me, true);

  socket.emit('hello', { me: publicUser(db.users[me], me), avatars: AVATARS, roomEmojis: ROOM_EMOJIS });

  // --- helpers --------------------------------------------------------------
  const fail = msg => {
    const e = new Error(msg);
    e.userMessage = msg;
    return e;
  };

  const on = (event, handler) => {
    socket.on(event, async (data, ack) => {
      if (typeof ack !== 'function') ack = () => {};
      try {
        const out = await handler(data && typeof data === 'object' ? data : {});
        ack({ ok: true, ...(out || {}) });
      } catch (e) {
        if (!e.userMessage) console.error(e);
        ack({ ok: false, error: e.userMessage || 'Something went wrong.' });
      }
    });
  };

  let bucket = [];
  const limited = () => {
    const now = Date.now();
    bucket = bucket.filter(t => now - t < 5000);
    if (bucket.length >= 10) return true;
    bucket.push(now);
    return false;
  };

  const userOrFail = name => {
    const u = db.users[String(name || '').toLowerCase()];
    if (!u) throw fail('User not found.');
    return u;
  };

  const touchFriends = (...names) => names.forEach(n => io.to('user:' + n).emit('friends:update'));

  // --- rooms ----------------------------------------------------------------
  on('rooms:list', () => ({
    rooms: Object.values(db.rooms).map(roomInfo).sort((a, b) => b.count - a.count || a.name.localeCompare(b.name))
  }));

  on('room:join', ({ roomId }) => {
    const room = db.rooms[roomId];
    if (!room) throw fail('Room not found.');
    joinRoom(socket, me, room.id, myRooms);
    return { room: roomInfo(room), members: memberList(room.id), messages: room.messages.slice(-100).map(decorate) };
  });

  on('room:leave', ({ roomId }) => {
    leaveRoom(socket, me, roomId, myRooms);
    return {};
  });

  on('room:create', ({ name, desc, emoji }) => {
    name = clean(name, 30);
    desc = clean(desc, 80);
    if (name.length < 3) throw fail('Room name must be at least 3 characters.');
    const owned = Object.values(db.rooms).filter(r => r.owner === me).length;
    if (owned >= 5) throw fail('You can create up to 5 rooms.');
    if (Object.values(db.rooms).some(r => r.name.toLowerCase() === name.toLowerCase())) {
      throw fail('A room with that name already exists.');
    }
    let id = name.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') || 'room';
    while (db.rooms[id]) id += '-' + crypto.randomBytes(2).toString('hex');
    const room = {
      id,
      name,
      desc: desc || 'A room created by ' + db.users[me].display,
      emoji: ROOM_EMOJIS.includes(emoji) ? emoji : '💬',
      builtin: false,
      owner: me,
      createdAt: Date.now(),
      messages: []
    };
    db.rooms[id] = room;
    save();
    io.emit('rooms:new', roomInfo(room));
    return { room: roomInfo(room) };
  });

  on('room:message', ({ roomId, text }) => {
    const room = db.rooms[roomId];
    if (!room || !myRooms.has(roomId)) throw fail('Join the room first.');
    text = cleanMsg(text);
    if (!text) throw fail('Message is empty.');
    if (limited()) throw fail('Slow down a little.');
    const msg = { id: uid(), from: me, text, ts: Date.now() };
    room.messages.push(msg);
    if (room.messages.length > 200) room.messages.shift();
    save();
    io.to('room:' + roomId).emit('room:message', { roomId, msg: decorate(msg) });
    return {};
  });

  // --- private chats --------------------------------------------------------
  on('dm:list', () => {
    const convos = [];
    for (const [key, thread] of Object.entries(db.dms)) {
      const [a, b] = key.split('|');
      if (a !== me && b !== me) continue;
      const peer = a === me ? b : a;
      const last = thread.messages[thread.messages.length - 1];
      if (!db.users[peer] || !last) continue;
      const readTs = thread.read[me] || 0;
      const unread = thread.messages.filter(m => m.from !== me && m.ts > readTs).length;
      convos.push({
        user: publicUser(db.users[peer], me),
        last: { text: last.text, ts: last.ts, from: last.from },
        unread
      });
    }
    convos.sort((x, y) => y.last.ts - x.last.ts);
    return { convos };
  });

  on('dm:open', ({ peer }) => {
    const other = userOrFail(peer);
    const thread = db.dms[dmKey(me, other.username)];
    if (thread) {
      thread.read[me] = Date.now();
      save();
    }
    return { user: publicUser(other, me), messages: thread ? thread.messages.slice(-100).map(decorate) : [] };
  });

  on('dm:read', ({ peer }) => {
    const thread = db.dms[dmKey(me, String(peer || '').toLowerCase())];
    if (thread) {
      thread.read[me] = Date.now();
      save();
    }
    return {};
  });

  on('dm:message', ({ to, text }) => {
    const other = userOrFail(to);
    if (other.username === me) throw fail("You can't message yourself.");
    text = cleanMsg(text);
    if (!text) throw fail('Message is empty.');
    if (limited()) throw fail('Slow down a little.');
    const key = dmKey(me, other.username);
    const thread = db.dms[key] || (db.dms[key] = { messages: [], read: {} });
    const msg = { id: uid(), from: me, text, ts: Date.now() };
    thread.messages.push(msg);
    if (thread.messages.length > 500) thread.messages.shift();
    thread.read[me] = msg.ts;
    save();
    io.to('user:' + other.username).emit('dm:message', { peer: me, msg: decorate(msg) });
    io.to('user:' + me).emit('dm:message', { peer: other.username, msg: decorate(msg) });
    return {};
  });

  // --- typing indicators (no ack needed) ------------------------------------
  socket.on('typing', data => {
    if (!data || typeof data !== 'object') return;
    const display = db.users[me].display;
    if (data.kind === 'room' && myRooms.has(data.id)) {
      socket.to('room:' + data.id).emit('typing', { kind: 'room', id: data.id, username: me, display });
    } else if (data.kind === 'dm' && db.users[String(data.id || '').toLowerCase()]) {
      io.to('user:' + String(data.id).toLowerCase()).emit('typing', { kind: 'dm', id: me, username: me, display });
    }
  });

  // --- friends --------------------------------------------------------------
  const pull = (arr, name) => {
    const i = arr.indexOf(name);
    if (i >= 0) arr.splice(i, 1);
  };

  on('friends:list', () => {
    const mine = db.users[me];
    const map = names => names.filter(n => db.users[n]).map(n => publicUser(db.users[n], me));
    const friends = map(mine.friends).sort((a, b) => Number(b.online) - Number(a.online) || a.display.localeCompare(b.display));
    return { friends, incoming: map(mine.incoming), outgoing: map(mine.outgoing) };
  });

  on('friend:request', ({ user }) => {
    const other = userOrFail(user);
    const mine = db.users[me];
    if (other.username === me) throw fail("You can't add yourself.");
    if (mine.friends.includes(other.username)) throw fail('You are already friends.');
    if (mine.outgoing.includes(other.username)) throw fail('Request already sent.');
    if (mine.incoming.includes(other.username)) {
      // They already asked us - accept straight away.
      pull(mine.incoming, other.username);
      pull(other.outgoing, me);
      mine.friends.push(other.username);
      other.friends.push(me);
      save();
      touchFriends(me, other.username);
      io.to('user:' + other.username).emit('notify', { text: mine.display + ' accepted your friend request' });
      return { accepted: true };
    }
    mine.outgoing.push(other.username);
    other.incoming.push(me);
    save();
    touchFriends(me, other.username);
    io.to('user:' + other.username).emit('notify', { text: mine.display + ' sent you a friend request' });
    return {};
  });

  on('friend:accept', ({ user }) => {
    const other = userOrFail(user);
    const mine = db.users[me];
    if (!mine.incoming.includes(other.username)) throw fail('No request from that user.');
    pull(mine.incoming, other.username);
    pull(other.outgoing, me);
    if (!mine.friends.includes(other.username)) mine.friends.push(other.username);
    if (!other.friends.includes(me)) other.friends.push(me);
    save();
    touchFriends(me, other.username);
    io.to('user:' + other.username).emit('notify', { text: mine.display + ' accepted your friend request' });
    return {};
  });

  on('friend:decline', ({ user }) => {
    const other = userOrFail(user);
    const mine = db.users[me];
    pull(mine.incoming, other.username);
