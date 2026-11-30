const http = require('http');
const https = require('https');
const WebSocket = require('ws');

const rooms = new Map();
const memberNames = new Map();

function broadcastToRoom(room, payload, except) {
    for (const client of rooms.get(room)) {
        if (client !== except && client.readyState === WebSocket.OPEN) {
            client.send(payload);
        }
    }
}

function encodeB2Path(name) {
    return String(name || '')
        .split('/')
        .map(part => encodeURIComponent(part))
        .join('/');
}

function b2Authorize() {
    return new Promise((resolve, reject) => {
        const keyId = process.env.B2_KEY_ID;
        const appKey = process.env.B2_APP_KEY;
        if (!keyId || !appKey) {
            return reject(new Error('Missing B2_KEY_ID or B2_APP_KEY'));
        }

        const auth = Buffer.from(`${keyId}:${appKey}`).toString('base64');
        const req = https.request('https://api.backblazeb2.com/b2api/v2/b2_authorize_account', {
            method: 'POST',
            headers: {
                Authorization: `Basic ${auth}`,
                'Content-Type': 'application/json',
                'Content-Length': 2
            }
        }, res => {
            let body = '';
            res.on('data', chunk => body += chunk);
            res.on('end', () => {
                if (res.statusCode !== 200) return reject(new Error(body));
                try {
                    resolve(JSON.parse(body));
                } catch (e) {
                    reject(e);
                }
            });
        });
        req.on('error', reject);
        req.write('{}');
        req.end();
    });
}

function downloadB2Text(auth, fileName) {
    return new Promise((resolve, reject) => {
        const bucket = process.env.B2_BUCKET_NAME;
        if (!bucket) return reject(new Error('Missing B2_BUCKET_NAME'));

        const url = `${auth.downloadUrl}/file/${encodeURIComponent(bucket)}/${encodeB2Path(fileName)}`;
        https.get(url, { headers: { Authorization: auth.authorizationToken } }, res => {
            let body = '';
            res.on('data', chunk => body += chunk);
            res.on('end', () => {
                if (res.statusCode !== 200) return reject(new Error(body));
                resolve(body);
            });
        }).on('error', reject);
    });
}

async function handleUpdate(req, res) {
    try {
        const auth = await b2Authorize();
        const updateJsonName = process.env.B2_UPDATE_JSON || 'update.json';
        const apkName = process.env.B2_APK_NAME || 'SanCilWatchTogether-1.9.apk';
        const bucket = process.env.B2_BUCKET_NAME;

        const raw = await downloadB2Text(auth, updateJsonName);
        const manifest = JSON.parse(raw);

        const apkPath = encodeB2Path(apkName);
        manifest.apkUrl = `${auth.downloadUrl}/file/${encodeURIComponent(bucket)}/${apkPath}?Authorization=${encodeURIComponent(auth.authorizationToken)}`;

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(manifest));
    } catch (err) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: err.message }));
    }
}

const server = http.createServer((req, res) => {
    const url = new URL(req.url, `http://${req.headers.host}`);

    if (url.pathname === '/update') {
        handleUpdate(req, res);
        return;
    }

    if (url.pathname === '/health') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end('ok');
        return;
    }

    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
    let currentRoom = null;

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);

            if (data.type === 'JOIN') {
                currentRoom = data.room;
                memberNames.set(ws, data.name || 'Guest');
                if (!rooms.has(currentRoom)) rooms.set(currentRoom, new Set());
                rooms.get(currentRoom).add(ws);

                broadcastToRoom(currentRoom, JSON.stringify({ type: 'JOIN', name: memberNames.get(ws) }), ws);
                const members = [...rooms.get(currentRoom)].map((c) => memberNames.get(c)).filter(Boolean);
                ws.send(JSON.stringify({ type: 'ROOM_MEMBERS', members }));
                console.log(`Client joined room: ${currentRoom}`);
                return;
            }

            if (currentRoom && rooms.has(currentRoom)) {
                broadcastToRoom(currentRoom, message.toString(), ws);
            }
        } catch (e) {
            console.error('Invalid JSON received:', e);
        }
    });

    ws.on('close', () => {
        if (currentRoom && rooms.has(currentRoom)) {
            rooms.get(currentRoom).delete(ws);
            const leftName = memberNames.get(ws);
            memberNames.delete(ws);
            if (leftName) {
                broadcastToRoom(currentRoom, JSON.stringify({ type: 'LEAVE', name: leftName }), ws);
            }
            if (rooms.get(currentRoom).size === 0) rooms.delete(currentRoom);
        }
    });
});

setInterval(() => {
    wss.clients.forEach((client) => {
        if (client.readyState === WebSocket.OPEN) client.ping();
    });
}, 30000);

const port = process.env.PORT || 8080;
server.listen(port, () => {
    console.log(`HTTP + WebSocket Watch Together Server Running on port ${port}...`);
});
