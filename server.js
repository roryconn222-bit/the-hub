const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const DATA_FILE = path.join(__dirname, 'data.json');
let db = { rooms: {} };
try { db = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch {}

let saveTimer;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => fs.writeFile(DATA_FILE, JSON.stringify(db, null, 2), () => {}), 200);
}
function room(name) {
  const r = (db.rooms[name] ||= { messages: [], notes: [] });
  r.mods ||= [];
  r.banned ||= [];
  r.settings ||= { chatLocked: false, slowMode: 0 };
  r.messages.forEach((message) => { message.reactions ||= {}; });
  return r;
}
const clean = (s, n) => String(s ?? '').slice(0, n);
const roomName = (s) => clean(s, 40).trim().toLowerCase().replace(/[^a-z0-9_-]/g, '-') || 'lobby';

// kicked users are blocked from rejoining a room for a while (in memory)
const KICK_MS = 10 * 60 * 1000;
const bans = new Map(); // `${room}:${cid}` -> expiry
const isBanned = (r, cid) => room(r).banned.includes(cid) || (bans.get(`${r}:${cid}`) || 0) > Date.now();

const roleOf = (r, cid) => (r.owner === cid ? 'owner' : r.mods.includes(cid) ? 'mod' : 'user');
const RANK = { owner: 3, mod: 2, user: 1 };
const publicNotes = (r) => r.notes.map(({ cid, ...n }) => n);

const pokerGames = new Map();
const suits = ['♠', '♥', '♦', '♣'];
const ranks = ['2', '3', '4', '5', '6', '7', '8', '9', '10', 'J', 'Q', 'K', 'A'];
function makeDeck() {
  const deck = suits.flatMap((suit) => ranks.map((rank, index) => ({ rank, suit, value: index + 2 })));
  for (let i = deck.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  return deck;
}
function bestHand(cards) {
  let best = [0];
  for (let a = 0; a < cards.length - 4; a++) for (let b = a + 1; b < cards.length - 3; b++)
    for (let c = b + 1; c < cards.length - 2; c++) for (let d = c + 1; d < cards.length - 1; d++)
      for (let e = d + 1; e < cards.length; e++) {
        const hand = [cards[a], cards[b], cards[c], cards[d], cards[e]];
        const vals = hand.map((card) => card.value).sort((x, y) => y - x);
        const counts = {};
        vals.forEach((v) => { counts[v] = (counts[v] || 0) + 1; });
        const groups = Object.entries(counts).sort((x, y) => y[1] - x[1] || Number(y[0]) - Number(x[0]));
        const flush = hand.every((card) => card.suit === hand[0].suit);
        const unique = [...new Set(vals)].sort((x, y) => y - x);
        let straight = 0;
        if (unique.length === 5) {
          if (unique[0] - unique[4] === 4) straight = unique[0];
          if (unique.join(',') === '14,5,4,3,2') straight = 5;
        }
        let score;
        if (flush && straight) score = [8, straight];
        else if (groups[0][1] === 4) score = [7, Number(groups[0][0]), ...vals.filter((v) => v !== Number(groups[0][0]))];
        else if (groups[0][1] === 3 && groups[1]?.[1] >= 2) score = [6, Number(groups[0][0]), Number(groups[1][0])];
        else if (flush) score = [5, ...vals];
        else if (straight) score = [4, straight];
        else if (groups[0][1] === 3) score = [3, Number(groups[0][0]), ...vals.filter((v) => v !== Number(groups[0][0]))];
        else if (groups[0][1] === 2 && groups[1]?.[1] === 2) {
          const pairs = groups.filter((g) => g[1] === 2).map((g) => Number(g[0])).sort((x, y) => y - x);
          score = [2, ...pairs, ...vals.filter((v) => !pairs.includes(v))];
        } else if (groups[0][1] === 2) score = [1, Number(groups[0][0]), ...vals.filter((v) => v !== Number(groups[0][0]))];
        else score = [0, ...vals];
        if (compareScore(score, best) > 0) best = score;
      }
  return best;
}
function compareScore(a, b) {
  for (let i = 0; i < Math.max(a.length, b.length); i++) if ((a[i] || 0) !== (b[i] || 0)) return (a[i] || 0) - (b[i] || 0);
  return 0;
}
function pokerPublic(game) {
  return {
    phase: game.phase, community: game.community, pot: game.pot, turn: game.turn,
    dealer: game.dealer, toCall: game.toCall,
    players: game.players.map((p) => ({ cid: p.cid, name: p.name, stack: p.stack, bet: p.bet, folded: p.folded, seated: true })),
  };
}
async function broadcastPoker(name) {
  const game = pokerGames.get(name);
  if (!game) return;
  const sockets = await io.in(name).fetchSockets();
  sockets.forEach((s) => {
    const player = game.players.find((p) => p.cid === s.data.cid);
    s.emit('poker:state', { ...pokerPublic(game), hole: player?.hand || [] });
  });
}

async function broadcastRoster(name) {
  const r = room(name);
  const socks = await io.in(name).fetchSockets();
  io.to(name).emit('roster', socks.map((s) => ({ id: s.id, name: s.data.name, role: roleOf(r, s.data.cid) })));
}

app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.status(200).json({ ok: true }));

io.on('connection', (socket) => {
  let current = null;
  let user = 'Guest';
  const myRole = () => (current ? roleOf(room(current), socket.data.cid) : 'user');

  socket.on('join', async ({ room: r, name, clientId }) => {
    const rn = roomName(r);
    const cid = clean(clientId, 64) || socket.id;
    if (isBanned(rn, cid)) return socket.emit('banned', 'You were kicked from this room. Try again in a few minutes.');
    current = rn;
    user = clean(name, 24).trim() || 'Guest';
    socket.data = { name: user, cid };
    const data = room(current);
    if (!data.owner) { data.owner = cid; save(); } // first person in a room becomes its owner
    socket.join(current);
    const peers = (await io.in(current).fetchSockets()).filter((s) => s.id !== socket.id);
    socket.emit('joined', {
      room: current, messages: data.messages, notes: publicNotes(data), peers: peers.length,
      me: { id: socket.id, role: roleOf(data, cid) }, settings: data.settings,
    });
    socket.to(current).emit('system', `${user} joined`);
    broadcastRoster(current);
  });

  const lastChatAt = new Map();
  socket.on('chat', (text) => {
    if (!current) return;
    const data = room(current);
    if (data.settings.chatLocked && myRole() === 'user') return socket.emit('chat:error', 'Chat is locked by the room owner.');
    const wait = (data.settings.slowMode || 0) * 1000;
    if (wait && myRole() === 'user' && Date.now() - (lastChatAt.get(socket.id) || 0) < wait) {
      return socket.emit('chat:error', `Slow mode: wait ${Math.ceil(wait / 1000)} seconds.`);
    }
    lastChatAt.set(socket.id, Date.now());
    const msg = { id: Date.now() + Math.random(), user, text: clean(text, 2000), t: Date.now(), reactions: {} };
    data.messages.push(msg);
    if (data.messages.length > 500) data.messages.shift();
    save();
    io.to(current).emit('chat', msg);
  });

  // moderation: owner + mods can delete any chat message
  socket.on('chat:reaction', ({ id, emoji }) => {
    if (!current || !/^\p{Extended_Pictographic}$|^[+\-:]$/.test(emoji || '')) return;
    const data = room(current);
    const msg = data.messages.find((m) => m.id === id);
    if (!msg) return;
    msg.reactions ||= {};
    const key = clean(emoji, 8);
    msg.reactions[key] ||= [];
    const hadReaction = msg.reactions[key].includes(socket.data.cid);
    msg.reactions[key] = hadReaction
      ? msg.reactions[key].filter((cid) => cid !== socket.data.cid)
      : [...msg.reactions[key], socket.data.cid];
    if (!msg.reactions[key].length) delete msg.reactions[key];
    save();
    io.to(current).emit('chat:reaction', { id, reactions: msg.reactions });
  });

  socket.on('chat:typing', (typing) => {
    if (current) socket.to(current).emit('chat:typing', { id: socket.id, name: user, typing: !!typing });
  });

  socket.on('chat:clear', () => {
    if (!current || myRole() !== 'owner') return;
    const data = room(current);
    data.messages = [];
    save();
    io.to(current).emit('chat:clear');
  });

  socket.on('owner:audit', () => {
    if (!current || myRole() !== 'owner') return;
    const data = room(current);
    socket.emit('owner:audit', {
      messages: data.messages,
      banned: data.banned,
      settings: data.settings,
    });
  });

  socket.on('owner:ban', async (targetId) => {
    if (!current || myRole() !== 'owner' || targetId === socket.id) return;
    const target = (await io.in(current).fetchSockets()).find((s) => s.id === targetId);
    if (!target) return;
    const data = room(current);
    if (target.data.cid === data.owner) return;
    if (!data.banned.includes(target.data.cid)) data.banned.push(target.data.cid);
    bans.set(`${current}:${target.data.cid}`, Infinity);
    save();
    target.emit('banned', 'You were permanently banned from this room.');
    io.to(current).emit('system', `${target.data.name} was banned by ${user}`);
    target.disconnect(true);
  });

  socket.on('owner:unban', (cid) => {
    if (!current || myRole() !== 'owner') return;
    const data = room(current);
    data.banned = data.banned.filter((id) => id !== cid);
    bans.delete(`${current}:${cid}`);
    save();
    socket.emit('owner:audit', { messages: data.messages, banned: data.banned, settings: data.settings });
  });

  socket.on('room:settings', (settings) => {
    if (!current || myRole() !== 'owner') return;
    const data = room(current);
    data.settings = {
      chatLocked: !!settings.chatLocked,
      slowMode: Math.max(0, Math.min(30, Number(settings.slowMode) || 0)),
    };
    save();
    io.to(current).emit('room:settings', data.settings);
  });

  socket.on('chat:delete', (id) => {
    if (!current || RANK[myRole()] < RANK.mod) return;
    const data = room(current);
    data.messages = data.messages.filter((m) => m.id !== id);
    save();
    io.to(current).emit('chat:deleted', id);
  });

  // owner can kick anyone; mods can kick regular users only
  socket.on('kick', async (targetId) => {
    if (!current || targetId === socket.id) return;
    const target = (await io.in(current).fetchSockets()).find((s) => s.id === targetId);
    if (!target) return;
    const data = room(current);
    if (RANK[myRole()] <= RANK[roleOf(data, target.data.cid)] || RANK[myRole()] < RANK.mod) return;
    bans.set(`${current}:${target.data.cid}`, Date.now() + KICK_MS);
    target.emit('kicked', `Kicked by ${user}`);
    io.to(current).emit('system', `${target.data.name} was kicked by ${user}`);
    target.disconnect(true); // disconnect handler tells peers to drop their video tile
  });

  // owner only: promote / demote moderators
  socket.on('mod', async ({ id, on }) => {
    if (!current || myRole() !== 'owner') return;
    const target = (await io.in(current).fetchSockets()).find((s) => s.id === id);
    if (!target || target.data.cid === room(current).owner) return;
    const data = room(current);
    data.mods = data.mods.filter((c) => c !== target.data.cid);
    if (on) data.mods.push(target.data.cid);
    save();
    io.to(current).emit('system', `${target.data.name} is ${on ? 'now a moderator' : 'no longer a moderator'}`);
    target.emit('role', roleOf(data, target.data.cid));
    broadcastRoster(current);
  });

  socket.on('note:add', ({ title, body }) => {
    if (!current) return;
    const note = { id: Date.now() + Math.random(), title: clean(title, 120), body: clean(body, 5000), user, cid: socket.data.cid, t: Date.now() };
    const data = room(current);
    data.notes.unshift(note);
    save();
    io.to(current).emit('notes', publicNotes(data));
  });
  // notes can be deleted by their author, or by owner/mods
  socket.on('note:delete', (id) => {
    if (!current) return;
    const data = room(current);
    const n = data.notes.find((x) => x.id === id);
    if (!n || (n.cid !== socket.data.cid && RANK[myRole()] < RANK.mod)) return;
    data.notes = data.notes.filter((x) => x.id !== id);
    save();
    io.to(current).emit('notes', publicNotes(data));
  });

  // WebRTC signaling (mesh): relay offers/answers/ICE between specific peers
  socket.on('call:join', () => {
    if (current) socket.to(current).emit('call:peer', { id: socket.id, name: user });
  });
  socket.on('signal', ({ to, data }) => io.to(to).emit('signal', { from: socket.id, name: user, data }));
  socket.on('call:leave', () => current && socket.to(current).emit('call:left', socket.id));

  socket.on('poker:join', () => {
    if (!current) return;
    const game = pokerGames.get(current) || { phase: 'lobby', players: [], community: [], deck: [], pot: 0, turn: null, dealer: 0, toCall: 0 };
    pokerGames.set(current, game);
    if (game.phase === 'lobby' && !game.players.some((p) => p.cid === socket.data.cid) && game.players.length < 8) {
      game.players.push({ cid: socket.data.cid, name: user, stack: 1000, hand: [], bet: 0, folded: false, acted: false });
    }
    broadcastPoker(current);
  });

  socket.on('poker:leave', () => {
    if (!current) return;
    const game = pokerGames.get(current);
    if (!game || game.phase !== 'lobby') return;
    game.players = game.players.filter((p) => p.cid !== socket.data.cid);
    broadcastPoker(current);
  });

  socket.on('poker:start', () => {
    if (!current) return;
    const game = pokerGames.get(current);
    if (!game || game.phase !== 'lobby' || game.players.length < 2) return;
    game.phase = 'preflop'; game.deck = makeDeck(); game.community = []; game.pot = 0;
    game.dealer = (game.dealer + 1) % game.players.length;
    game.players.forEach((p) => { p.hand = []; p.bet = 0; p.folded = false; p.acted = false; });
    game.players.forEach((p) => { p.hand.push(game.deck.pop(), game.deck.pop()); });
    game.toCall = 0; game.turn = (game.dealer + 1) % game.players.length;
    if (game.players[game.turn].folded) game.turn = game.players.findIndex((p) => !p.folded);
    broadcastPoker(current);
  });

  socket.on('poker:action', ({ action, amount }) => {
    if (!current) return;
    const game = pokerGames.get(current);
    if (!game || game.phase === 'lobby') return;
    const index = game.players.findIndex((p) => p.cid === socket.data.cid);
    if (index < 0 || game.turn !== index) return;
    const player = game.players[index];

    if (action === 'fold') player.folded = true;
    if (action === 'check' && player.bet !== game.toCall) return;
    if (action === 'call') {
      const cost = Math.min(player.stack, game.toCall - player.bet);
      player.stack -= cost; player.bet += cost; game.pot += cost;
    }
    if (action === 'raise') {
      const raiseTo = Math.max(game.toCall + 10, Math.min(player.stack + player.bet, Number(amount) || game.toCall + 10));
      const cost = Math.min(player.stack, raiseTo - player.bet);
      if (cost <= 0) return;
      player.stack -= cost; player.bet += cost; game.pot += cost;
      game.toCall = player.bet;
      game.players.forEach((p, i) => { p.acted = i === index; });
    } else {
      player.acted = true;
    }

    const active = game.players.filter((p) => !p.folded);
    if (active.length === 1) {
      active[0].stack += game.pot; game.pot = 0; game.phase = 'lobby';
      game.players.forEach((p) => { p.hand = []; p.bet = 0; p.folded = false; p.acted = false; });
      broadcastPoker(current); return;
    }

    let next = (index + 1) % game.players.length;
    while (game.players[next].folded) next = (next + 1) % game.players.length;
    game.turn = next;
    const roundComplete = active.every((p) => p.acted && p.bet === game.toCall);
    if (roundComplete) {
      game.players.forEach((p) => { p.bet = 0; p.acted = false; });
      game.toCall = 0;
      if (game.phase === 'preflop') { game.community.push(game.deck.pop(), game.deck.pop(), game.deck.pop()); game.phase = 'flop'; }
      else if (game.phase === 'flop') { game.community.push(game.deck.pop()); game.phase = 'turn'; }
      else if (game.phase === 'turn') { game.community.push(game.deck.pop()); game.phase = 'river'; }
      else {
        let winner = active[0]; let winningScore = bestHand([...winner.hand, ...game.community]);
        active.forEach((p) => { const score = bestHand([...p.hand, ...game.community]); if (compareScore(score, winningScore) > 0) { winner = p; winningScore = score; } });
        winner.stack += game.pot; game.pot = 0; game.phase = 'lobby';
        game.players.forEach((p) => { p.hand = []; p.bet = 0; p.folded = false; p.acted = false; });
      }
      broadcastPoker(current); return;
    }
    broadcastPoker(current);
  });

  socket.on('disconnect', () => {
    if (!current) return;
    socket.to(current).emit('call:left', socket.id);
    socket.to(current).emit('system', `${user} left`);
    broadcastRoster(current);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => console.log(`The Hub running on port ${PORT}`));
