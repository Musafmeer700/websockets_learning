import express from "express";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Server } from "socket.io";
import sqlite3 from "sqlite3";
import { open } from "sqlite";
import { availableParallelism } from "node:os";
import cluster from "node:cluster";
import { createAdapter, setupPrimary } from "@socket.io/cluster-adapter";

if (cluster.isPrimary) {
    const numCPUs = availableParallelism();
    for (let i = 0; i < numCPUs; i++) {
        cluster.fork({
            PORT: 3000 + i,
        });
    }

    setupPrimary();
} else {
    const db = await open({
        filename: "chat.db",
        driver: sqlite3.Database,
    });

    await db.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      client_offset TEXT UNIQUE,
      content TEXT
    );
  `);

    const app = express();
    const server = createServer(app);
    const io = new Server(server, {
        connectionStateRecovery: {},
        adapter: createAdapter(),
    });

    const __dirname = dirname(fileURLToPath(import.meta.url));

    app.get("/", (req, res) => {
        res.sendFile(join(__dirname, "index.html"));
    });

    // Each worker sends the full online list to its own clients. If someone
    // joins or leaves while the list is being collected, collect it again so
    // clients never end up with an outdated list.
    let refreshing = false;
    let refreshAgain = false;

    async function refreshOnlineUsers() {
        if (refreshing) {
            refreshAgain = true;
            return;
        }
        refreshing = true;
        do {
            refreshAgain = false;
            try {
                // fetchSockets() returns the sockets of every worker
                const sockets = await io.fetchSockets();
                const users = sockets.map((s) => ({
                    id: s.id,
                    nickname: s.data.nickname || "Anonymous",
                }));
                io.local.emit("online users", users);
            } catch (e) {
                console.error("Failed to refresh online users:", e);
            }
        } while (refreshAgain);
        refreshing = false;
    }

    function onlineUsersChanged() {
        io.serverSideEmit("online users changed"); // the other workers
        refreshOnlineUsers(); // this worker
    }

    io.on("online users changed", refreshOnlineUsers);

    io.on("connection", async (socket) => {
        const nickname = String(socket.handshake.auth.nickname || "Anonymous").trim().slice(0, 30) || "Anonymous";
        socket.data.nickname = nickname;

        socket.broadcast.emit("chat message", `${nickname} connected`);
        onlineUsersChanged();

        socket.on("disconnect", () => {
            if (socket.data.isTyping) {
                socket.broadcast.emit("user stopped typing", socket.id);
            }
            socket.broadcast.emit("chat message", `${nickname} disconnected`);
            onlineUsersChanged();
        });

        // The client uses `retries`, so every emit waits for an ack before the
        // next one is sent. Always ack, or typing events block chat messages.
        socket.on("typing", (callback) => {
            if (!socket.data.isTyping) {
                socket.data.isTyping = true;
                socket.broadcast.emit("user typing", socket.id, nickname);
            }
            if (typeof callback === "function") callback();
        });

        socket.on("stop typing", (callback) => {
            if (socket.data.isTyping) {
                socket.data.isTyping = false;
                socket.broadcast.emit("user stopped typing", socket.id);
            }
            if (typeof callback === "function") callback();
        });

        socket.on("chat message", async (msg, clientOffset, callback) => {
            const content = `${socket.data.nickname}: ${String(msg)}`;
            let result;
            try {
                result = await db.run(
                    "INSERT INTO messages (content, client_offset) VALUES (?, ?)",
                    content,
                    clientOffset,
                );
            } catch (e) {
                if (e.errno === 19 /* SQLITE_CONSTRAINT */) {
                    callback?.();
                } else {
                    console.error("Failed to save chat message:", e);
                }
                return;
            }
            socket.broadcast.emit("chat message", content, result.lastID);
            callback?.();
        });

        if (!socket.recovered) {
            try {
                await db.each(
                    "SELECT id, content FROM messages WHERE id > ?",
                    [socket.handshake.auth.serverOffset || 0],
                    (_err, row) => {
                        socket.emit("chat message", row.content, row.id);
                    },
                );
            } catch (e) {
                // something went wrong
            }
        }
    });

    const port = process.env.PORT;

    server.listen(port, () => {
        console.log(`server running at http://localhost:${port}`);
    });
}
