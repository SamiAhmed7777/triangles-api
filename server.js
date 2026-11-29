const express = require('express');
const cors = require('cors');
const axios = require('axios');

const app = express();
const PORT = process.env.PORT || 3051;

const RPC_URL = 'http://127.0.0.1:19112';
const RPC_USER = 'trianglesrpc';
const RPC_PASS = '2KVK2FvLZBW9Hxv4a2Uj3dMRDAXdh4ei6S5tdZ3z2Mme';

// RPC client settings (item 55). The node serves at most 8 concurrent RPC
// connections and answers a 9th with a 503 ("too many concurrent RPC
// connections (max 8) ... retry"). The API keeps its own calls at 4 at most,
// so it waits its turn instead of being refused and leaves 4 connections to
// the other clients of this host; it retries once when the node is busy with
// theirs; and no call is waited on forever. The poll keeps its 5 second rhythm.
const RPC_TIMEOUT_MS = parseInt(process.env.TRI_RPC_TIMEOUT_MS, 10) || 15000;
const RPC_MAX_INFLIGHT = parseInt(process.env.TRI_RPC_MAX_INFLIGHT, 10) || 4;
const RPC_RETRY_WAIT_MS = parseInt(process.env.TRI_RPC_RETRY_WAIT_MS, 10) || 250;
const POLL_MS = parseInt(process.env.TRI_POLL_MS, 10) || 5000;

// Cache for expensive RPC calls
const cache = {};
const CACHE_TTL = 15000; // 15 seconds
const inflight = {}; // dedup concurrent requests

function getCached(key) {
  const entry = cache[key];
  if (entry && (Date.now() - entry.timestamp) < CACHE_TTL) return entry.data;
  return null;
}

function setCache(key, data) {
  cache[key] = { data, timestamp: Date.now() };
}

// Dedup wrapper: concurrent identical requests share one RPC call
async function cachedRpc(key, fn) {
  const cached = getCached(key);
  if (cached) return cached;
  
  if (inflight[key]) return inflight[key];
  
  inflight[key] = fn().then(data => {
    setCache(key, data);
    delete inflight[key];
    return data;
  }).catch(err => {
    delete inflight[key];
    throw err;
  });
  
  return inflight[key];
}

app.use(cors());
app.use(express.json());

// RPC helper. One slot of RPC_MAX_INFLIGHT is held for the whole call (a
// retry included); callers past the ceiling wait in arrival order. The count
// rises by one in acquireSlot() when a slot is free; releaseSlot() either
// hands the slot to the oldest waiter (the count stays) or lowers it by one.
let rpcInflight = 0;
const rpcWaiting = [];             // resolvers, oldest first

function acquireSlot() {
  if (rpcInflight < RPC_MAX_INFLIGHT) {
    rpcInflight += 1;
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    rpcWaiting.push(resolve);       // releaseSlot() hands this caller its slot
  });
}

function releaseSlot() {
  const next = rpcWaiting.shift();
  if (next) next();                // the slot passes to the next caller
  else rpcInflight -= 1;
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// Only the node's own answer "too many concurrent RPC connections" is retried.
// Any other failure (a timeout, a 5xx without that message, a transport error)
// is logged and thrown as before this change.
const isRefusal = (message) => /too many concurrent RPC connections/.test(String(message));

async function rpc(method, params = []) {
  await acquireSlot();
  try {
    for (let attempt = 0; ; attempt += 1) {
      let refusal = null;
      try {
        const response = await axios.post(RPC_URL, {
          jsonrpc: '1.0',
          id: 'triangles-api',
          method,
          params
        }, {
          auth: { username: RPC_USER, password: RPC_PASS },
          timeout: RPC_TIMEOUT_MS
        });
        return response.data.result;
      } catch (error) {
        const message = error.response?.data?.error?.message || error.message;
        if (!isRefusal(error.response?.data?.error?.message)) {
          console.error(`RPC error (${method}):`, error.response?.data || error.message);
          throw new Error(message);
        }
        refusal = message;
        if (attempt > 0) {
          console.error(`RPC error (${method}): refused twice by the node - ${refusal}`);
          throw new Error(refusal);
        }
      }
      console.warn(`RPC refused by the node (${method}): ${refusal} - retrying once`);
      await sleep(RPC_RETRY_WAIT_MS);
    }
  } finally {
    releaseSlot();
  }
}

// --- Block address enrichment -------------------------------------------------
// Attach the distinct addresses appearing in a block's transaction outputs.
// Triangles has a transparent ledger (addressindex/txindex enabled), so these
// are public. Privacy in Triangles is network-level (Tor) + encrypted SMSG
// messaging, not shielded transactions, so surfacing per-block addresses is fine.
// Returns how many transaction lookups failed (0 = the list is complete).
async function attachAddresses(block) {
  if (!block || !Array.isArray(block.tx)) return 0;
  const addrSet = new Set();
  let failed = 0;
  for (const entry of block.tx.slice(0, 50)) {
    // getblock(verbose) gives full tx objects here; fall back to a lookup if
    // we only got a txid string.
    let tx = entry;
    if (typeof entry === 'string') {
      try { tx = await rpc('getrawtransaction', [entry, 1]); }
      catch (e) { failed += 1; continue; }
    }
    for (const vout of ((tx && tx.vout) || [])) {
      const addrs = vout.scriptPubKey && vout.scriptPubKey.addresses;
      if (Array.isArray(addrs)) addrs.forEach((a) => addrSet.add(a));
    }
  }
  block.addresses = Array.from(addrSet);
  return failed;
}

// getblock + address enrichment, cached by hash (blocks are immutable).
// Concurrent requests for one block share a single enrichment (through the
// inflight map declared next to the cache above). A block whose transaction
// lookups failed is answered as it is but not cached, so the next request
// asks again.
async function getEnrichedBlock(hash) {
  const key = 'eblock:' + hash;
  const cached = getCached(key);
  if (cached) return cached;
  if (inflight[key]) return inflight[key];
  const work = (async () => {
    const block = await rpc('getblock', [hash, true]);
    const failed = await attachAddresses(block);
    if (failed === 0) {
      setCache(key, block);
    } else {
      console.warn(`Block ${String(hash).slice(0, 16)}... answered with ${failed} transaction lookup(s) failed - not cached`);
    }
    return block;
  })();
  inflight[key] = work.finally(() => { delete inflight[key]; });
  return inflight[key];
}

// REST endpoint: /rest/chaininfo (with cache for expensive gettxoutsetinfo)
app.get('/rest/chaininfo', async (req, res) => {
  try {
    const now = Date.now();
    
    // Check if cached supply is still valid
    let supply;
    if (cache.supply && cache.supply.data && (now - cache.supply.timestamp) < CACHE_TTL) {
      supply = cache.supply.data;
    } else {
      supply = await rpc('gettxoutsetinfo');
      if (!cache.supply) cache.supply = {};
      cache.supply.data = supply;
      cache.supply.timestamp = now;
    }
    
    const [info, difficulty, bestblockhash] = await Promise.all([
      rpc('getinfo'),
      rpc('getdifficulty'),
      rpc('getbestblockhash')
    ]);
    
    res.json({
      chain: info.testnet ? 'test' : 'main',
      blocks: info.blocks,
      bestblockhash,
      difficulty: typeof difficulty === 'object' ? difficulty : { 'proof-of-work': difficulty, 'proof-of-stake': difficulty },
      moneysupply: info.moneysupply || supply.total_amount || 0
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/block/:hash
app.get('/rest/block/:hash', async (req, res) => {
  try {
    const block = await getEnrichedBlock(req.params.hash);
    res.json(block);
  } catch (error) {
    res.status(404).json({ error: 'Block not found' });
  }
});

// REST endpoint: /rest/blockbyheight/:height
app.get('/rest/blockbyheight/:height', async (req, res) => {
  try {
    const hash = await rpc('getblockhash', [parseInt(req.params.height)]);
    const block = await getEnrichedBlock(hash);
    res.json(block);
  } catch (error) {
    res.status(404).json({ error: 'Block not found' });
  }
});

// REST endpoint: /rest/blockhashbyheight/:height
app.get('/rest/blockhashbyheight/:height', async (req, res) => {
  try {
    const hash = await rpc('getblockhash', [parseInt(req.params.height)]);
    res.json({ blockhash: hash });
  } catch (error) {
    res.status(404).json({ error: 'Block not found' });
  }
});

// REST endpoint: /rest/blockheader/:hash
app.get('/rest/blockheader/:hash', async (req, res) => {
  try {
    const header = await rpc('getblockheader', [req.params.hash]);
    res.json(header);
  } catch (error) {
    res.status(404).json({ error: 'Block header not found' });
  }
});

// REST endpoint: /rest/tx/:txid
app.get('/rest/tx/:txid', async (req, res) => {
  try {
    const tx = await rpc('getrawtransaction', [req.params.txid, 1]);
    res.json(tx);
  } catch (error) {
    res.status(404).json({ error: 'Transaction not found' });
  }
});

// REST endpoint: /rest/mempool
app.get('/rest/mempool', async (req, res) => {
  try {
    const mempool = await rpc('getrawmempool');
    res.json(mempool);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/staking
app.get('/rest/staking', async (req, res) => {
  try {
    const staking = await rpc('getstakinginfo');
    res.json(staking);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/mining
app.get('/rest/mining', async (req, res) => {
  try {
    const mining = await rpc('getmininginfo');
    res.json(mining);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/network
app.get('/rest/network', async (req, res) => {
  try {
    const info = await rpc('getnetworkinfo');
    res.json(info);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/peers
app.get('/rest/peers', async (req, res) => {
  try {
    const peers = await rpc('getpeerinfo');
    res.json(peers);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/difficulty
app.get('/rest/difficulty', async (req, res) => {
  try {
    const difficulty = await rpc('getdifficulty');
    res.json(typeof difficulty === 'object' ? difficulty : { 'proof-of-work': difficulty });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/supply (with cache)
app.get('/rest/supply', async (req, res) => {
  try {
    const now = Date.now();
    
    let supply;
    if (cache.supply.data && (now - cache.supply.timestamp) < CACHE_TTL) {
      supply = cache.supply.data;
    } else {
      supply = await rpc('gettxoutsetinfo');
      cache.supply.data = supply;
      cache.supply.timestamp = now;
    }
    
    res.json({
      total: supply.total_amount || 0,
      height: supply.height || 0
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/subsidy
app.get('/rest/subsidy', async (req, res) => {
  try {
    const mining = await rpc('getmininginfo');
    res.json(mining.blockvalue || 0);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/estimatefee
app.get('/rest/estimatefee', async (req, res) => {
  try {
    const fee = await rpc('estimatefee', [6]); // 6 blocks
    res.json(fee);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Address endpoints (requires addressindex=1)
app.get('/rest/address/:addr/balance', async (req, res) => {
  try {
    const balance = await rpc('getaddressbalance', [{ addresses: [req.params.addr] }]);
    res.json(balance);
  } catch (error) {
    res.status(500).json({ error: 'Address index not enabled' });
  }
});

app.get('/rest/address/:addr/utxos', async (req, res) => {
  try {
    const utxos = await rpc('getaddressutxos', [{ addresses: [req.params.addr] }]);
    res.json(utxos);
  } catch (error) {
    res.status(500).json({ error: 'Address index not enabled' });
  }
});

app.get('/rest/address/:addr/txids', async (req, res) => {
  try {
    const start = req.query.start ? parseInt(req.query.start) : undefined;
    const end = req.query.end ? parseInt(req.query.end) : undefined;
    const params = { addresses: [req.params.addr] };
    if (start !== undefined) params.start = start;
    if (end !== undefined) params.end = end;
    
    const txids = await rpc('getaddresstxids', [params]);
    res.json(txids);
  } catch (error) {
    res.status(500).json({ error: 'Address index not enabled' });
  }
});

// REST endpoint: /rest/validate/:addr
app.get('/rest/validate/:addr', async (req, res) => {
  try {
    const validation = await rpc('validateaddress', [req.params.addr]);
    res.json(validation);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/richlist
const fs = require('fs');
const path = require('path');

app.get('/rest/richlist', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 100;
    const richlistPath = path.join(__dirname, 'data', 'richlist.json');
    
    if (!fs.existsSync(richlistPath)) {
      return res.json({ 
        status: 'scanning',
        message: 'Rich list scanner is still processing blockchain data',
        addresses: []
      });
    }
    
    const richlist = JSON.parse(fs.readFileSync(richlistPath, 'utf8'));
    res.json({
      status: 'ready',
      total: richlist.length,
      addresses: richlist.slice(0, limit)
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// REST endpoint: /rest/richlist/status
app.get('/rest/richlist/status', async (req, res) => {
  try {
    const statePath = path.join(__dirname, 'data', 'scanner-state.json');
    
    if (!fs.existsSync(statePath)) {
      return res.json({ 
        status: 'not_started',
        message: 'Rich list scanner has not been started yet'
      });
    }
    
    const state = JSON.parse(fs.readFileSync(statePath, 'utf8'));
    const progress = state.chainHeight > 0 ? (state.lastProcessedBlock / state.chainHeight * 100).toFixed(2) : 0;
    
    res.json({
      status: state.lastProcessedBlock >= state.chainHeight ? 'synced' : 'scanning',
      lastProcessedBlock: state.lastProcessedBlock,
      chainHeight: state.chainHeight,
      progress: parseFloat(progress),
      totalAddresses: state.totalAddresses,
      lastUpdate: state.lastUpdate
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

const server = app.listen(PORT, () => {
  console.log(`Triangles REST API running on http://localhost:${PORT}`);
  console.log(`Proxying to Triangles RPC at ${RPC_URL}`);
  console.log(`RPC client: at most ${RPC_MAX_INFLIGHT} calls in flight, ${RPC_TIMEOUT_MS} ms timeout, one retry when the node refuses; polling every ${POLL_MS} ms`);
});

// WebSocket support for real-time updates
const { Server } = require('socket.io');
const io = new Server(server, {
  cors: { origin: '*' }
});

let lastBlockHash = null;
let connectedClients = 0;

io.on('connection', (socket) => {
  connectedClients++;
  console.log(`WebSocket client connected (${connectedClients} total)`);
  
  socket.on('disconnect', () => {
    connectedClients--;
    console.log(`WebSocket client disconnected (${connectedClients} total)`);
  });
});

// Poll for new blocks and network stats every POLL_MS (5 seconds, as before).
// A tick is skipped while the previous poll is still waiting for the node.
let lastNetworkInfo = null;
let pollRunning = false;

async function checkForNewBlocks() {
  if (pollRunning) return;
  pollRunning = true;
  try {
    const info = await rpc('getinfo');
    const currentHash = await rpc('getbestblockhash');
    
    if (lastBlockHash && currentHash !== lastBlockHash) {
      const block = await rpc('getblock', [currentHash, true]);
      console.log(`New block detected: ${block.height} (${currentHash.slice(0, 16)}...)`);
      
      // Get block type
      const isPoS = block.flags && block.flags.includes('proof-of-stake');
      
      io.emit('newBlock', {
        height: block.height,
        hash: currentHash,
        time: block.time,
        tx: block.tx.length,
        size: block.size,
        type: isPoS ? 'PoS' : 'PoW',
        difficulty: block.difficulty
      });
    }
    
    lastBlockHash = currentHash;
    
    // Network stats updates (only if changed significantly)
    const currentPeers = info.connections;
    if (!lastNetworkInfo || Math.abs(currentPeers - lastNetworkInfo.peers) > 0) {
      io.emit('networkUpdate', {
        peers: currentPeers,
        blockHeight: info.blocks,
        difficulty: info.difficulty
      });
      lastNetworkInfo = { peers: currentPeers };
    }
  } catch (error) {
    console.error('Block polling error:', error.message);
  } finally {
    pollRunning = false;
  }
}

setInterval(checkForNewBlocks, POLL_MS);
checkForNewBlocks(); // Initial check
