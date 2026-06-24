require("dotenv").config();

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const path = require("path");
const fs = require("fs");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const cookieParser = require("cookie-parser");
const Redis = require("ioredis"); // Added Redis library
const mongoose = require("mongoose");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3001;
const JWT_SECRET = process.env.JWT_SECRET || "local_secret_key";
const DATA_FILE = path.join(__dirname, "local-data.json");

// Initialize Redis Client if REDIS_URL exists
const redis = process.env.REDIS_URL ? new Redis(process.env.REDIS_URL) : null;

if (process.env.MONGODB_URI) {
  mongoose.connect(process.env.MONGODB_URI)
    .then(() => console.log("[SYSTEM] Connected to MongoDB Atlas successfully."))
    .catch(err => console.error("[SYSTEM] MongoDB connection error:", err));
} else {
  console.log("[SYSTEM] MONGODB_URI not found. Running strictly on local JSON fallback.");
}

app.use(express.json({ limit: "10mb" }));
app.use(cookieParser());
app.use(express.static(path.join(__dirname, "public")));

function loadData() {
  try {
    if (!fs.existsSync(DATA_FILE)) {
      fs.writeFileSync(DATA_FILE, JSON.stringify({ users: [], messages: [], groups: [] }, null, 2));
    }
    return JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
  } catch {
    return { users: [], messages: [], groups: [] };
  }
}

function saveData(data) {
  fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2));
}

let db = loadData();

// Keeps tracking local WebSocket references for immediate messaging on this node instance
const onlineUsers = new Map();

function normalizeData() {
  const seenUsers = new Set();
  const uniqueUsers = [];

  db.users.forEach(user => {
    user.username = String(user.username || "").trim().toLowerCase();
    if (!user.username || seenUsers.has(user.username)) return;
    seenUsers.add(user.username);
    uniqueUsers.push(user);
  });

  db.users = uniqueUsers;
  db.groups = db.groups.map(group => ({
    ...group,
    admin: group.admin || group.creator,
    members: Array.from(new Set((group.members || []).map(member => String(member).trim().toLowerCase()).filter(member => seenUsers.has(member))))
  })).filter(group => group.members.length > 0);

  db.messages = db.messages.filter(message => seenUsers.has(message.username));
  saveData(db);
}

normalizeData();

function createToken(user) {
  return jwt.sign(
    { id: user._id, username: user.username, avatar: user.avatar, bio: user.bio || "" },
    JWT_SECRET,
    { expiresIn: "7d" }
  );
}

function auth(req, res, next) {
  let token = req.cookies.token;

  if (!token && req.headers.authorization?.startsWith("Bearer ")) {
    token = req.headers.authorization.split(" ")[1];
  }

  if (!token) return res.status(401).json({ error: "No token provided." });

  try {
    req.user = jwt.verify(token, JWT_SECRET);
    next();
  } catch {
    res.status(403).json({ error: "Invalid token." });
  }
}

function broadcast(data) {
  const message = JSON.stringify(data);
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });
}

function sendToUsers(usernames, data) {
  const message = JSON.stringify(data);
  usernames.forEach(username => {
    const sockets = onlineUsers.get(username);
    if (!sockets) return;

    sockets.forEach(client => {
      if (client.readyState === WebSocket.OPEN) {
        client.send(message);
      }
    });
  });
}

// Adjusted async function to account for Redis state checking
async function getUserPublic(user) {
  let isOnline = onlineUsers.has(user.username);
  
  if (redis) {
    // Check global Redis Set instead of local runtime map
    isOnline = await redis.sismember("online_users", user.username);
  }

  return {
    username: user.username,
    avatar: user.avatar,
    bio: user.bio || "",
    online: !!isOnline
  };
}

function normalizeMembers(members) {
  if (!Array.isArray(members)) return [];
  return members
    .map(member => String(member).trim().toLowerCase())
    .filter(Boolean);
}

function privateRoomId(userA, userB) {
  return ["dm", ...[userA, userB].sort()].join(":");
}

function getRoomAccess(roomId, username) {
  if (roomId === "lounge") {
    return { ok: true, members: db.users.map(user => user.username), title: "Lounge Chat" };
  }

  if (roomId?.startsWith("dm:")) {
    const members = roomId.split(":").slice(1);
    return {
      ok: members.length === 2 && members.includes(username),
      members,
      title: members.find(member => member !== username) || "Direct Message"
    };
  }

  const group = db.groups.find(item => item._id === roomId);
  if (!group) return { ok: false, members: [] };

  return {
    ok: group.members.includes(username),
    members: group.members,
    title: group.name,
    group
  };
}

// Asynchronous implementation to pull usernames from either Redis or local map
async function getOnlineList() {
  let usernames = [];
  if (redis) {
    usernames = await redis.smembers("online_users");
  } else {
    usernames = Array.from(onlineUsers.keys());
  }

  return usernames.map(username => {
    const user = db.users.find(u => u.username === username);
    return {
      username,
      avatar: user?.avatar || "",
      bio: user?.bio || ""
    };
  });
}

app.post("/api/auth/signup", async (req, res) => {
  try {
    const { username, password, avatar } = req.body;

    if (!username || !password) {
      return res.status(400).json({ error: "Username and password are required." });
    }

    const cleanUsername = username.trim().toLowerCase();

    if (db.users.find(u => u.username === cleanUsername)) {
      return res.status(400).json({ error: "Username already exists." });
    }

    const hashedPassword = await bcrypt.hash(password, 10);

    const user = {
      _id: "u_" + Date.now(),
      username: cleanUsername,
      password: hashedPassword,
      avatar: avatar || `https://api.dicebear.com/9.x/bottts/svg?seed=${cleanUsername}`,
      bio: "Infinity Chat user",
      createdAt: new Date().toISOString()
    };

    db.users.push(user);
    saveData(db);

    const token = createToken(user);

    res.cookie("token", token, {
      httpOnly: true,
      maxAge: 7 * 24 * 60 * 60 * 1000
    });

    res.json({
      success: true,
      token,
      user: {
        username: user.username,
        avatar: user.avatar,
        bio: user.bio
      }
    });
  } catch {
    res.status(500).json({ error: "Signup failed." });
  }
});

app.post("/api/auth/login", async (req, res) => {
  try {
    const { username, password } = req.body;
    const cleanUsername = username.trim().toLowerCase();

    const user = db.users.find(u => u.username === cleanUsername);
    if (!user) return res.status(400).json({ error: "Invalid username or password." });

    const match = await bcrypt.compare(password, user.password);
    if (!match) return res.status(400).json({ error: "Invalid username or password." });

    const token = createToken(user);

    res.cookie("token", token, {
      httpOnly: true,
      maxAge: 7 * 24 * 60 * 60 * 1000
    });

    res.json({
      success: true,
      token,
      user: {
        username: user.username,
        avatar: user.avatar,
        bio: user.bio
      }
    });
  } catch {
    res.status(500).json({ error: "Login failed." });
  }
});

app.get("/api/auth/me", auth, (req, res) => {
  const user = db.users.find(u => u.username === req.user.username);
  res.json({
    success: true,
    user: {
      username: user.username,
      avatar: user.avatar,
      bio: user.bio
    }
  });
});

app.post("/api/auth/logout", (req, res) => {
  res.clearCookie("token");
  res.json({ success: true });
});

app.get("/api/users", auth, async (req, res) => {
  const users = await Promise.all(db.users.map(getUserPublic));
  res.json({ success: true, users });
});

app.put("/api/profile", auth, (req, res) => {
  const { avatar, bio } = req.body;
  const user = db.users.find(u => u.username === req.user.username);

  if (!user) return res.status(404).json({ error: "User not found." });

  if (avatar) user.avatar = avatar;
  user.bio = bio || "";

  saveData(db);

  res.json({
    success: true,
    user: {
      username: user.username,
      avatar: user.avatar,
      bio: user.bio
    }
  });
});

app.get("/api/messages/:roomId", auth, (req, res) => {
  const roomId = req.params.roomId || "lounge";
  const access = getRoomAccess(roomId, req.user.username);

  if (!access.ok) {
    return res.status(403).json({ error: "You do not have access to this chat." });
  }

  const messages = db.messages
    .filter(m => m.roomId === roomId)
    .slice(-50);

  res.json({ success: true, messages });
});

app.post("/api/groups", auth, (req, res) => {
  const { name, members } = req.body;

  if (!name || !name.trim()) {
    return res.status(400).json({ error: "Group name is required." });
  }

  const requestedMembers = normalizeMembers(members);
  const validMembers = requestedMembers.filter(member =>
    member !== req.user.username && db.users.some(user => user.username === member)
  );

  const group = {
    _id: "g_" + Date.now(),
    name: name.trim(),
    admin: req.user.username,
    creator: req.user.username,
    members: Array.from(new Set([req.user.username, ...validMembers])),
    avatar: `https://api.dicebear.com/9.x/initials/svg?seed=${encodeURIComponent(name)}`,
    createdAt: new Date().toISOString()
  };

  db.groups.push(group);
  saveData(db);

  sendToUsers(group.members, { type: "groups_updated" });

  res.json({ success: true, group });
});

app.get("/api/groups", auth, (req, res) => {
  const groups = db.groups.filter(g => g.members.includes(req.user.username));
  res.json({ success: true, groups });
});

app.delete("/api/groups/:groupId", auth, (req, res) => {
  const group = db.groups.find(g => g._id === req.params.groupId);

  if (!group) return res.status(404).json({ error: "Group not found." });
  if ((group.admin || group.creator) !== req.user.username) {
    return res.status(403).json({ error: "Only the group admin can delete this group." });
  }

  const members = [...group.members];
  db.groups = db.groups.filter(g => g._id !== group._id);
  db.messages = db.messages.filter(message => message.roomId !== group._id);
  saveData(db);

  sendToUsers(members, { type: "group_deleted", roomId: group._id });
  res.json({ success: true });
});

app.delete("/api/groups/:groupId/members/:username", auth, (req, res) => {
  const group = db.groups.find(g => g._id === req.params.groupId);
  const member = req.params.username.trim().toLowerCase();

  if (!group) return res.status(404).json({ error: "Group not found." });
  if ((group.admin || group.creator) !== req.user.username) {
    return res.status(403).json({ error: "Only the group admin can remove members." });
  }
  if (member === req.user.username) {
    return res.status(400).json({ error: "The admin cannot remove themselves." });
  }

  group.members = group.members.filter(username => username !== member);
  saveData(db);

  sendToUsers([...group.members, member], { type: "groups_updated", roomId: group._id });
  res.json({ success: true, group });
});

wss.on("connection", async (ws, req) => {
  const params = new URLSearchParams(req.url.split("?")[1]);
  const token = params.get("token");

  let user;

  try {
    user = jwt.verify(token, JWT_SECRET);
  } catch {
    ws.close();
    return;
  }

  ws.username = user.username;

  if (!onlineUsers.has(user.username)) {
    onlineUsers.set(user.username, new Set());
  }

  onlineUsers.get(user.username).add(ws);

  // Added global tracking via Redis Set
  if (redis) {
    await redis.sadd("online_users", user.username);
  }

  broadcast({
    type: "online_list",
    users: await getOnlineList()
  });

  ws.send(JSON.stringify({
    type: "history",
    roomId: "lounge",
    messages: db.messages.filter(m => m.roomId === "lounge").slice(-50)
  }));

  ws.on("message", raw => {
    try {
      const data = JSON.parse(raw.toString());

      if (!data.message || !data.message.trim()) return;

      const currentUser = db.users.find(u => u.username === user.username);
      const roomId = data.roomId || "lounge";
      const access = getRoomAccess(roomId, user.username);

      if (!access.ok) return;

      const msg = {
        _id: "m_" + Date.now(),
        type: "chat",
        roomId,
        roomTitle: access.title,
        username: user.username,
        avatar: currentUser?.avatar || user.avatar,
        message: data.message.trim(),
        timestamp: new Date().toISOString()
      };

      db.messages.push(msg);
      saveData(db);

      sendToUsers(access.members, msg);
    } catch {
      console.log("Invalid message.");
    }
  });

  ws.on("close", async () => {
    const set = onlineUsers.get(user.username);

    if (set) {
      set.delete(ws);

      if (set.size === 0) {
        onlineUsers.delete(user.username);
        // Remove globally from Redis once all connection instances are closed
        if (redis) {
          await redis.srem("online_users", user.username);
        }
      }
    }

    broadcast({
      type: "online_list",
      users: await getOnlineList()
    });
  });
});

server.listen(PORT, () => {
  console.log(`[SYSTEM] Server listening on http://localhost:${PORT}`);
  if (process.env.MONGODB_URI) {
    console.log("[DATABASE] Cloud MongoDB Atlas pipeline active.");
  } else {
    console.log("[LOCAL DB] Loaded local-data.json fallback.");
  }
  if (redis) {
    console.log("[SYSTEM] Cloud Redis configured. Global presence metrics activated.");
  } else {
    console.log("[SYSTEM] Redis credentials not found. Using local memory maps.");
  }
});