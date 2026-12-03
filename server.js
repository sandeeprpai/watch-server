const http = require('http');
const https = require('https');
const crypto = require('crypto');
const WebSocket = require('ws');

// ---------------------------------------------------------------------------
// Tigris / S3 storage for room video transfers
// ---------------------------------------------------------------------------
// Environment variables (Render dashboard or shell):
//   TIGRIS_BUCKET              bucket name (BUCKET_NAME / S3_BUCKET also accepted)
//   TIGRIS_ACCESS_KEY_ID       access key (AWS_ACCESS_KEY_ID also accepted)
//   TIGRIS_SECRET_ACCESS_KEY   secret key (AWS_SECRET_ACCESS_KEY also accepted)
//   TIGRIS_ENDPOINT            optional, defaults to https://t3.storage.dev
//   TIGRIS_REGION              optional, defaults to auto
//
// The Android app never sees the credentials. It asks this server for short
// lived presigned URLs, uploads/downloads 5 parts in parallel, and the server
// deletes the object once the room has verified its local copies.
let s3Sdk = null;
let getSignedUrl = null;
try {
    s3Sdk = require('@aws-sdk/client-s3');
    getSignedUrl = require('@aws-sdk/s3-request-presigner').getSignedUrl;
} catch (err) {
    console.warn('AWS SDK not installed; cloud video transfer is disabled:', err.message);
}

const STORAGE_BUCKET = process.env.TIGRIS_BUCKET || process.env.BUCKET_NAME || process.env.S3_BUCKET || '';
const STORAGE_ENDPOINT = process.env.TIGRIS_ENDPOINT || process.env.AWS_ENDPOINT_URL_S3 || 'https://t3.storage.dev';
const STORAGE_REGION = process.env.TIGRIS_REGION || process.env.AWS_REGION || 'auto';
const STORAGE_ACCESS_KEY_ID = process.env.TIGRIS_ACCESS_KEY_ID || process.env.AWS_ACCESS_KEY_ID || '';
const STORAGE_SECRET_ACCESS_KEY = process.env.TIGRIS_SECRET_ACCESS_KEY || process.env.AWS_SECRET_ACCESS_KEY || '';

const MIB = 1024 * 1024;
const MIN_PART_SIZE = 5 * MIB;
const TARGET_PART_SIZE = 8 * MIB;
const MAX_PARTS = 10000;
const MAX_TRANSFER_BYTES = 40 * 1024 * MIB;
const PRESIGN_EXPIRES_SECONDS = 6 * 60 * 60;
const INCOMPLETE_TTL_MS = 6 * 60 * 60 * 1000;
const READY_TTL_MS = 24 * 60 * 60 * 1000;

let s3 = null;
if (s3Sdk && STORAGE_BUCKET && STORAGE_ACCESS_KEY_ID && STORAGE_SECRET_ACCESS_KEY) {
    s3 = new s3Sdk.S3Client({
        region: STORAGE_REGION,
        endpoint: STORAGE_ENDPOINT,
        forcePathStyle: false,
        credentials: {
            accessKeyId: STORAGE_ACCESS_KEY_ID,
            secretAccessKey: STORAGE_SECRET_ACCESS_KEY
        },
        requestChecksumCalculation: 'WHEN_REQUIRED',
        responseChecksumValidation: 'WHEN_REQUIRED'
    });
    console.log(`Cloud transfer storage ready: ${STORAGE_ENDPOINT} / ${STORAGE_BUCKET}`);
} else {
    console.warn('Cloud transfer storage is not configured. Set TIGRIS_BUCKET, ' +
        'TIGRIS_ACCESS_KEY_ID and TIGRIS_SECRET_ACCESS_KEY.');
}

/** transferId -> { key, room, name, size, mime, uploadId, uploadToken,
 *                  deleteToken, partSize, partCount, partHashes, createdAt,
 *                  ready, completedAt, etag } */
const transfers = new Map();

function randomId(bytes) {
    return crypto.randomBytes(bytes).toString('hex');
}

function sanitizeName(name) {
    let value = String(name || 'video').replace(/\\/g, '/');
    value = value.substring(value.lastIndexOf('/') + 1);
    value = value.replace(/[\u0000-\u001f<>:"|?*]+/g, '_').trim();
    if (!value || value === '.' || value === '..') value = 'video.mp4';
    if (value.length > 120) {
        const dot = value.lastIndexOf('.');
        const ext = dot > 0 ? value.substring(dot) : '';
        value = value.substring(0, Math.max(1, 120 - ext.length)) + ext;
    }
    return value;
}

function sanitizeRoom(room) {
    return String(room || 'room').replace(/[^A-Za-z0-9_.-]/g, '_').substring(0, 100) || 'room';
}

function sanitizeMime(mime) {
    const value = String(mime || '').trim().toLowerCase();
    return /^[a-z0-9.+-]+\/[a-z0-9.+-]+$/.test(value) ? value : 'application/octet-stream';
}

function computePartSize(size) {
    if (size <= MIN_PART_SIZE) return Math.max(1, size);
    let partSize = TARGET_PART_SIZE;
    if (Math.ceil(size / partSize) > MAX_PARTS) {
        partSize = Math.ceil(size / MAX_PARTS);
    }
    return partSize;
}

function partCountFor(size, partSize) {
    return Math.max(1, Math.ceil(size / partSize));
}

function readJsonBody(req, maxBytes) {
    const limit = maxBytes || 4 * MIB;
    return new Promise((resolve, reject) => {
        const chunks = [];
        let total = 0;
        let finished = false;
        req.on('data', chunk => {
            if (finished) return;
            total += chunk.length;
            if (total > limit) {
                finished = true;
                const err = new Error('Request body too large');
                err.statusCode = 413;
                reject(err);
                return;
            }
            chunks.push(chunk);
        });
        req.on('end', () => {
            if (finished) return;
            finished = true;
            if (chunks.length === 0) {
                resolve({});
                return;
            }
            try {
                resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
            } catch (e) {
                const err = new Error('Invalid JSON body');
                err.statusCode = 400;
                reject(err);
            }
        });
        req.on('error', err => {
            if (finished) return;
            finished = true;
            reject(err);
        });
    });
}

function sendJson(res, status, payload) {
    if (res.headersSent || res.writableEnded) return;
    const body = JSON.stringify(payload);
    res.writeHead(status, {
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': Buffer.byteLength(body),
        'Cache-Control': 'no-store'
    });
    res.end(body);
}

function requireS3() {
    if (!s3) {
        const err = new Error('Cloud storage is not configured on the server');
        err.statusCode = 503;
        throw err;
    }
    return s3;
}

function requireTransfer(body, tokenField) {
    const transferId = String(body.transferId || '');
    const record = transfers.get(transferId);
    if (!record) {
        const err = new Error('Transfer not found or expired');
        err.statusCode = 404;
        throw err;
    }
    if (tokenField && String(body[tokenField] || '') !== record[tokenField]) {
        const err = new Error('Invalid transfer token');
        err.statusCode = 403;
        throw err;
    }
    return { transferId, record };
}

async function createTransfer(req, res, body) {
    const client = requireS3();
    const room = String(body.room || '').trim();
    const size = Number(body.size);
    if (!room || !Number.isFinite(size) || size <= 0 || size > MAX_TRANSFER_BYTES) {
        const err = new Error('A room and a valid file size are required');
        err.statusCode = 400;
        throw err;
    }

    const mime = sanitizeMime(body.mime);
    const name = sanitizeName(body.name);
    const transferId = randomId(12);
    const uploadToken = randomId(24);
    const deleteToken = randomId(24);
    const key = `rooms/${sanitizeRoom(room)}/${transferId}/${name}`;
    const partSize = computePartSize(size);
    const partCount = partCountFor(size, partSize);

    let upload;
    try {
        upload = await client.send(new s3Sdk.CreateMultipartUploadCommand({
            Bucket: STORAGE_BUCKET,
            Key: key,
            ContentType: mime,
            Metadata: {
                room: encodeURIComponent(room),
                originalname: encodeURIComponent(name)
            }
        }));
    } catch (err) {
        err.statusCode = 502;
        throw err;
    }

    const partUrls = [];
    try {
        for (let i = 0; i < partCount; i++) {
            const url = await getSignedUrl(client, new s3Sdk.UploadPartCommand({
                Bucket: STORAGE_BUCKET,
                Key: key,
                UploadId: upload.UploadId,
                PartNumber: i + 1
            }), { expiresIn: PRESIGN_EXPIRES_SECONDS });
            partUrls.push({ partNumber: i + 1, url });
        }
    } catch (err) {
        try {
            await client.send(new s3Sdk.AbortMultipartUploadCommand({
                Bucket: STORAGE_BUCKET,
                Key: key,
                UploadId: upload.UploadId
            }));
        } catch (ignored) {
        }
        err.statusCode = 502;
        throw err;
    }

    transfers.set(transferId, {
        key,
        room,
        name,
        size,
        mime,
        uploadId: upload.UploadId,
        uploadToken,
        deleteToken,
        partSize,
        partCount,
        partHashes: [],
        createdAt: Date.now(),
        ready: false
    });

    sendJson(res, 200, {
        transferId,
        uploadToken,
        deleteToken,
        name,
        size,
        mime,
        partSize,
        partCount,
        partUrls
    });
}

async function completeTransfer(req, res, body) {
    const { transferId, record } = requireTransfer(body, 'uploadToken');
    if (record.ready) {
        sendJson(res, 200, {
            transferId,
            name: record.name,
            size: record.size,
            mime: record.mime,
            partSize: record.partSize,
            partHashes: record.partHashes
        });
        return;
    }

    const client = requireS3();
    const parts = Array.isArray(body.parts) ? body.parts : [];
    if (parts.length !== record.partCount) {
        const err = new Error(`Expected ${record.partCount} uploaded parts`);
        err.statusCode = 400;
        throw err;
    }

    const multipartParts = parts.map(part => {
        const partNumber = Number(part.partNumber);
        const etag = String(part.etag || '');
        if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > record.partCount || !etag) {
            const err = new Error('Invalid uploaded part list');
            err.statusCode = 400;
            throw err;
        }
        return { ETag: etag, PartNumber: partNumber };
    }).sort((a, b) => a.PartNumber - b.PartNumber);

    let completed;
    try {
        completed = await client.send(new s3Sdk.CompleteMultipartUploadCommand({
            Bucket: STORAGE_BUCKET,
            Key: record.key,
            UploadId: record.uploadId,
            MultipartUpload: { Parts: multipartParts }
        }));
    } catch (err) {
        err.statusCode = 502;
        throw err;
    }

    // Confirm the object really has the size the clients expect.
    try {
        const head = await client.send(new s3Sdk.HeadObjectCommand({
            Bucket: STORAGE_BUCKET,
            Key: record.key
        }));
        if (Number(head.ContentLength) !== Number(record.size)) {
            await client.send(new s3Sdk.DeleteObjectCommand({
                Bucket: STORAGE_BUCKET,
                Key: record.key
            }));
            transfers.delete(transferId);
            const err = new Error('Uploaded file size did not match the source file');
            err.statusCode = 502;
            throw err;
        }
        record.etag = head.ETag || completed.ETag || '';
    } catch (err) {
        if (err.statusCode) throw err;
        err.statusCode = 502;
        throw err;
    }

    const hashes = Array.isArray(body.partHashes)
        ? body.partHashes.map(value => String(value || '').toLowerCase())
        : [];
    if (hashes.length !== record.partCount
        || hashes.some(value => !/^[a-f0-9]{64}$/.test(value))) {
        // Never keep a cloud copy that peers cannot verify.
        try {
            await client.send(new s3Sdk.DeleteObjectCommand({
                Bucket: STORAGE_BUCKET,
                Key: record.key
            }));
        } catch (ignored) {
        }
        transfers.delete(transferId);
        const err = new Error('Missing or invalid part hashes');
        err.statusCode = 400;
        throw err;
    }
    record.partHashes = hashes;

    record.ready = true;
    record.completedAt = Date.now();

    sendJson(res, 200, {
        transferId,
        name: record.name,
        size: record.size,
        mime: record.mime,
        partSize: record.partSize,
        partHashes: record.partHashes
    });
}

async function downloadTransfer(req, res, body) {
    const { transferId, record } = requireTransfer(body, null);
    if (!record.ready) {
        const err = new Error('Transfer is still uploading');
        err.statusCode = 409;
        throw err;
    }

    const client = requireS3();
    const url = await getSignedUrl(client, new s3Sdk.GetObjectCommand({
        Bucket: STORAGE_BUCKET,
        Key: record.key
    }), { expiresIn: PRESIGN_EXPIRES_SECONDS });

    sendJson(res, 200, {
        transferId,
        url,
        name: record.name,
        size: record.size,
        mime: record.mime,
        partSize: record.partSize,
        partCount: record.partCount,
        partHashes: record.partHashes,
        expiresIn: PRESIGN_EXPIRES_SECONDS
    });
}

async function deleteTransfer(req, res, body) {
    const { transferId, record } = requireTransfer(body, 'deleteToken');
    const client = requireS3();
    try {
        await client.send(new s3Sdk.DeleteObjectCommand({
            Bucket: STORAGE_BUCKET,
            Key: record.key
        }));
    } catch (err) {
        err.statusCode = 502;
        throw err;
    }
    transfers.delete(transferId);
    sendJson(res, 200, { ok: true, transferId });
}

async function abortTransfer(req, res, body) {
    const { transferId, record } = requireTransfer(body, 'uploadToken');
    const client = requireS3();
    if (record.ready) {
        // Completion may have succeeded even if the client never saw the response,
        // so aborting has to remove the assembled object instead of the upload.
        try {
            await client.send(new s3Sdk.DeleteObjectCommand({
                Bucket: STORAGE_BUCKET,
                Key: record.key
            }));
        } catch (ignored) {
        }
    } else {
        try {
            await client.send(new s3Sdk.AbortMultipartUploadCommand({
                Bucket: STORAGE_BUCKET,
                Key: record.key,
                UploadId: record.uploadId
            }));
        } catch (ignored) {
        }
    }
    transfers.delete(transferId);
    sendJson(res, 200, { ok: true, transferId });
}

async function handleTransferRoute(req, res, pathname) {
    if (req.method === 'OPTIONS') {
        res.writeHead(204, {
            'Access-Control-Allow-Origin': '*',
            'Access-Control-Allow-Methods': 'POST, OPTIONS',
            'Access-Control-Allow-Headers': 'Content-Type'
        });
        res.end();
        return;
    }
    if (req.method !== 'POST') {
        sendJson(res, 405, { error: 'Use POST for transfer requests' });
        return;
    }

    try {
        const body = await readJsonBody(req);
        if (pathname === '/transfer/create') {
            await createTransfer(req, res, body);
        } else if (pathname === '/transfer/complete') {
            await completeTransfer(req, res, body);
        } else if (pathname === '/transfer/download') {
            await downloadTransfer(req, res, body);
        } else if (pathname === '/transfer/delete') {
            await deleteTransfer(req, res, body);
        } else if (pathname === '/transfer/abort') {
            await abortTransfer(req, res, body);
        } else {
            sendJson(res, 404, { error: 'Unknown transfer endpoint' });
        }
    } catch (err) {
        const status = err.statusCode || 500;
        if (status >= 500) console.error(`Transfer error (${pathname}):`, err);
        sendJson(res, status, { error: err.message || 'Transfer failed' });
    }
}

async function cleanupTransfers() {
    if (!s3) return;
    const now = Date.now();
    for (const [transferId, record] of transfers) {
        const age = now - record.createdAt;
        if (!record.ready && age > INCOMPLETE_TTL_MS) {
            try {
                await s3.send(new s3Sdk.AbortMultipartUploadCommand({
                    Bucket: STORAGE_BUCKET,
                    Key: record.key,
                    UploadId: record.uploadId
                }));
            } catch (ignored) {
            }
            transfers.delete(transferId);
        } else if (record.ready && age > READY_TTL_MS) {
            try {
                await s3.send(new s3Sdk.DeleteObjectCommand({
                    Bucket: STORAGE_BUCKET,
                    Key: record.key
                }));
            } catch (ignored) {
            }
            transfers.delete(transferId);
        }
    }
}

// ---------------------------------------------------------------------------
// Existing B2 self-update flow
// ---------------------------------------------------------------------------

const rooms = new Map();
const memberNames = new Map();

function broadcastToRoom(room, payload, except) {
    const members = rooms.get(room);
    if (!members) return;
    for (const client of members) {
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

    if (url.pathname.startsWith('/transfer/')) {
        handleTransferRoute(req, res, url.pathname);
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

setInterval(() => {
    cleanupTransfers().catch(err => console.error('Transfer cleanup failed:', err));
}, 30 * 60 * 1000);

const port = process.env.PORT || 8080;
server.listen(port, () => {
    console.log(`HTTP + WebSocket Watch Together Server Running on port ${port}...`);
});
