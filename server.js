require("dotenv").config();
const express = require("express");
const cors = require("cors");
const Database = require("better-sqlite3");
const cron = require("node-cron");
const { parseStringPromise } = require("xml2js");
const path = require("path");
const fs = require("fs");

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3200;
const EDGAR_USER_AGENT = process.env.EDGAR_USER_AGENT || "lulzasaur admin@lulzasaur.com";
const RAPIDAPI_SECRET = process.env.RAPIDAPI_SECRET || "";
const API_KEYS_RAW = process.env.API_KEYS || "";
const ADMIN_KEY = process.env.ADMIN_KEY || "";

// --- SQLite Setup ---
const DB_PATH = process.env.DB_PATH || path.join(__dirname, "data", "edgar.db");
fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });

const db = new Database(DB_PATH);
db.pragma("journal_mode = WAL");

db.exec(`
  CREATE TABLE IF NOT EXISTS insider_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    accession_id TEXT UNIQUE NOT NULL,
    filing_date TEXT NOT NULL,
    ticker TEXT,
    company_name TEXT,
    company_cik TEXT,
    insider_name TEXT,
    insider_role TEXT,
    trade_type TEXT,
    shares REAL,
    price REAL,
    total_value REAL,
    shares_after REAL,
    form_url TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE INDEX IF NOT EXISTS idx_trades_ticker ON insider_trades(ticker);
  CREATE INDEX IF NOT EXISTS idx_trades_date ON insider_trades(filing_date DESC);
  CREATE INDEX IF NOT EXISTS idx_trades_insider ON insider_trades(insider_name);
  CREATE INDEX IF NOT EXISTS idx_trades_accession ON insider_trades(accession_id);
  CREATE INDEX IF NOT EXISTS idx_trades_created ON insider_trades(created_at DESC);

  CREATE TABLE IF NOT EXISTS polling_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_poll_time TEXT,
    filings_today INTEGER DEFAULT 0,
    total_filings INTEGER DEFAULT 0
  );
  INSERT OR IGNORE INTO polling_state (id, last_poll_time, filings_today, total_filings)
    VALUES (1, NULL, 0, 0);
`);

// --- Prepared Statements ---
const stmts = {
  insertTrade: db.prepare(`
    INSERT OR IGNORE INTO insider_trades
      (accession_id, filing_date, ticker, company_name, company_cik,
       insider_name, insider_role, trade_type, shares, price, total_value,
       shares_after, form_url)
    VALUES (@accession_id, @filing_date, @ticker, @company_name, @company_cik,
            @insider_name, @insider_role, @trade_type, @shares, @price, @total_value,
            @shares_after, @form_url)
  `),
  hasAccession: db.prepare("SELECT 1 FROM insider_trades WHERE accession_id LIKE ? || '%'"),
  recentTrades: db.prepare(`
    SELECT * FROM insider_trades
    WHERE created_at >= datetime('now', '-1 day')
    ORDER BY created_at DESC
    LIMIT ? OFFSET ?
  `),
  tradesByTicker: db.prepare(`
    SELECT * FROM insider_trades
    WHERE UPPER(ticker) = UPPER(?)
    ORDER BY filing_date DESC
    LIMIT ? OFFSET ?
  `),
  tradesByInsider: db.prepare(`
    SELECT * FROM insider_trades
    WHERE insider_name LIKE ?
    ORDER BY filing_date DESC
    LIMIT ? OFFSET ?
  `),
  updatePollState: db.prepare(`
    UPDATE polling_state SET last_poll_time = datetime('now'),
      filings_today = filings_today + ?, total_filings = total_filings + ?
    WHERE id = 1
  `),
  getPollState: db.prepare("SELECT * FROM polling_state WHERE id = 1"),
  countAll: db.prepare("SELECT COUNT(*) as count FROM insider_trades"),
  topTickers: db.prepare(`
    SELECT ticker, COUNT(*) as count, SUM(total_value) as total_value
    FROM insider_trades WHERE ticker IS NOT NULL
    GROUP BY ticker ORDER BY count DESC LIMIT 20
  `),
  topInsiders: db.prepare(`
    SELECT insider_name, COUNT(*) as count, SUM(total_value) as total_value
    FROM insider_trades WHERE insider_name IS NOT NULL
    GROUP BY insider_name ORDER BY count DESC LIMIT 20
  `),
  recentCount: db.prepare(`
    SELECT COUNT(*) as count FROM insider_trades
    WHERE created_at >= datetime('now', '-1 day')
  `),
};

// --- Helpers ---
function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function fetchWithUA(url) {
  const res = await fetch(url, {
    headers: { "User-Agent": EDGAR_USER_AGENT, Accept: "*/*" },
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res.text();
}

async function fetchJSON(url) {
  const res = await fetch(url, {
    headers: { "User-Agent": EDGAR_USER_AGENT, Accept: "application/json" },
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res.json();
}

function cleanText(val) {
  if (!val) return null;
  if (Array.isArray(val)) val = val[0];
  if (typeof val === "object" && val._) val = val._;
  return typeof val === "string" ? val.trim() : String(val).trim();
}

function parseNum(val) {
  if (!val) return null;
  if (Array.isArray(val)) val = val[0];
  if (typeof val === "object" && val._) val = val._;
  const n = parseFloat(val);
  return isNaN(n) ? null : n;
}

function stripLeadingZeros(s) {
  return s ? s.replace(/^0+/, "") || "0" : s;
}

// --- Form 4 XML Parser ---
async function parseForm4Xml(xmlText, accessionId, formUrl) {
  const trades = [];
  try {
    const doc = await parseStringPromise(xmlText, { explicitArray: false, ignoreAttrs: false });
    const form4 = doc.ownershipDocument;
    if (!form4) return trades;

    const issuer = form4.issuer || {};
    const ticker = cleanText(issuer.issuerTradingSymbol);
    const companyName = cleanText(issuer.issuerName);
    const companyCik = cleanText(issuer.issuerCik);

    const owner = form4.reportingOwner;
    const owners = Array.isArray(owner) ? owner : owner ? [owner] : [];
    const filingDate = cleanText(form4.periodOfReport) || new Date().toISOString().slice(0, 10);

    for (const o of owners) {
      const ownerId = o.reportingOwnerId || {};
      const ownerRel = o.reportingOwnerRelationship || {};
      const insiderName = cleanText(ownerId.rptOwnerName);

      let role = "Other";
      if (ownerRel.isDirector === "1" || ownerRel.isDirector === "true") role = "Director";
      if (ownerRel.isOfficer === "1" || ownerRel.isOfficer === "true") {
        role = cleanText(ownerRel.officerTitle) || "Officer";
      }
      if (ownerRel.isTenPercentOwner === "1" || ownerRel.isTenPercentOwner === "true") {
        role = role === "Other" ? "10% Owner" : role + ", 10% Owner";
      }

      // Non-derivative transactions
      const txnTable = form4.nonDerivativeTable;
      if (txnTable) {
        const txns = txnTable.nonDerivativeTransaction;
        const txnList = Array.isArray(txns) ? txns : txns ? [txns] : [];

        for (const txn of txnList) {
          const coding = txn.transactionCoding || {};
          const amounts = txn.transactionAmounts || {};
          const postAmounts = txn.postTransactionAmounts || {};

          const txCode = cleanText(coding.transactionCode);
          const tradeType = txCode || "Unknown";
          const shares = parseNum(amounts.transactionShares?.value);
          const price = parseNum(amounts.transactionPricePerShare?.value);
          const totalValue = shares && price ? Math.round(shares * price * 100) / 100 : null;
          const sharesAfter = parseNum(postAmounts.sharesOwnedFollowingTransaction?.value);

          trades.push({
            accession_id: `${accessionId}-${trades.length}`,
            filing_date: filingDate,
            ticker, company_name: companyName, company_cik: companyCik,
            insider_name: insiderName, insider_role: role,
            trade_type: tradeType, shares, price, total_value: totalValue,
            shares_after: sharesAfter, form_url: formUrl,
          });
        }
      }

      // Derivative transactions
      const derivTable = form4.derivativeTable;
      if (derivTable) {
        const dtxns = derivTable.derivativeTransaction;
        const dtxnList = Array.isArray(dtxns) ? dtxns : dtxns ? [dtxns] : [];

        for (const txn of dtxnList) {
          const coding = txn.transactionCoding || {};
          const amounts = txn.transactionAmounts || {};

          const txCode = cleanText(coding.transactionCode);
          const shares = parseNum(amounts.transactionShares?.value);
          const price = parseNum(amounts.transactionPricePerShare?.value);
          const totalValue = shares && price ? Math.round(shares * price * 100) / 100 : null;

          trades.push({
            accession_id: `${accessionId}-d${trades.length}`,
            filing_date: filingDate,
            ticker, company_name: companyName, company_cik: companyCik,
            insider_name: insiderName, insider_role: role,
            trade_type: txCode || "Unknown", shares, price, total_value: totalValue,
            shares_after: null, form_url: formUrl,
          });
        }
      }
    }
  } catch (err) {
    console.error(`Error parsing Form 4 XML for ${accessionId}:`, err.message);
  }
  return trades;
}

// --- EDGAR EFTS Poller (primary — JSON API) ---
async function pollEdgarEFTS() {
  console.log(`[${new Date().toISOString()}] Polling EDGAR EFTS for Form 4 filings...`);
  let newCount = 0;

  const url = "https://efts.sec.gov/LATEST/search-index?forms=4&from=0&size=40";
  const data = await fetchJSON(url);
  const hits = data.hits?.hits || [];

  if (hits.length === 0) {
    console.log("EFTS returned 0 results");
    return { new_trades: 0, entries_checked: 0 };
  }

  console.log(`EFTS returned ${hits.length} results`);

  for (const hit of hits) {
    const source = hit._source || {};
    const adsh = source.adsh; // accession number e.g. "0002114927-26-000005"
    if (!adsh || typeof adsh !== "string") continue;

    // Skip if we already have trades for this accession
    if (stmts.hasAccession.get(adsh)) continue;

    // Get CIK — first CIK is the filer (insider), we need the issuer CIK for the URL
    // But the filing is stored under the first CIK's directory
    const ciks = source.ciks || [];
    if (ciks.length === 0) continue;
    const cik = stripLeadingZeros(ciks[0]);
    const accessionNoDash = adsh.replace(/-/g, "");

    // The XML filename is in the _id field: "adsh:filename.xml"
    const idParts = (hit._id || "").split(":");
    const xmlFilename = idParts.length > 1 ? idParts[1] : "ownership.xml";

    try {
      const xmlUrl = `https://www.sec.gov/Archives/edgar/data/${cik}/${accessionNoDash}/${xmlFilename}`;
      const xmlText = await fetchWithUA(xmlUrl);
      await sleep(150);

      const formUrl = `https://www.sec.gov/Archives/edgar/data/${cik}/${accessionNoDash}`;
      const trades = await parseForm4Xml(xmlText, adsh, formUrl);

      if (trades.length > 0) {
        const insertMany = db.transaction((list) => {
          for (const t of list) stmts.insertTrade.run(t);
        });
        insertMany(trades);
        newCount += trades.length;
      }
    } catch (err) {
      console.error(`Error fetching XML for ${adsh}:`, err.message);
      await sleep(150);
    }
  }

  stmts.updatePollState.run(newCount, newCount);
  console.log(`[${new Date().toISOString()}] EFTS poll complete. ${newCount} new trades stored.`);
  return { new_trades: newCount, entries_checked: hits.length };
}

// --- EDGAR ATOM Feed Poller (fallback) ---
const EDGAR_ATOM_URL = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=4&dateb=&owner=include&count=40&output=atom";

async function pollEdgarAtom() {
  console.log(`[${new Date().toISOString()}] Polling EDGAR ATOM feed for Form 4 filings...`);
  let newCount = 0;

  const atomXml = await fetchWithUA(EDGAR_ATOM_URL);
  const atomDoc = await parseStringPromise(atomXml, { explicitArray: false, ignoreAttrs: false });

  const feed = atomDoc.feed;
  if (!feed?.entry) {
    console.log("No entries in EDGAR ATOM feed");
    return { new_trades: 0, entries_checked: 0 };
  }

  const entries = Array.isArray(feed.entry) ? feed.entry : [feed.entry];
  console.log(`ATOM feed has ${entries.length} entries`);

  for (const entry of entries) {
    // Filter to only Form 4 filings
    const category = entry.category;
    const formType = category?.$ ? category.$.term : (typeof category === "string" ? category : null);
    if (formType !== "4") continue;

    // Extract href
    const link = entry.link;
    const href = link?.$ ? link.$.href : (typeof link === "string" ? link : null);
    if (!href) continue;

    // Extract accession from URL
    const accMatch = href.match(/(\d{10}-\d{2}-\d{6})/);
    if (!accMatch) continue;
    const accession = accMatch[1];

    if (stmts.hasAccession.get(accession)) continue;

    // Extract CIK from URL: /Archives/edgar/data/{CIK}/...
    const cikMatch = href.match(/\/data\/(\d+)\//);
    if (!cikMatch) continue;
    const cik = cikMatch[1];
    const accessionNoDash = accession.replace(/-/g, "");

    try {
      // Fetch the filing directory to find the XML file
      const dirUrl = `https://www.sec.gov/Archives/edgar/data/${cik}/${accessionNoDash}/`;
      const dirHtml = await fetchWithUA(dirUrl);
      await sleep(150);

      // Find the .xml file (usually ownership.xml or similar)
      const xmlMatch = dirHtml.match(/href="[^"]*\/([^"]+\.xml)"/i);
      const xmlFilename = xmlMatch ? xmlMatch[1] : "ownership.xml";

      const xmlUrl = `https://www.sec.gov/Archives/edgar/data/${cik}/${accessionNoDash}/${xmlFilename}`;
      const xmlText = await fetchWithUA(xmlUrl);
      await sleep(150);

      const formUrl = `https://www.sec.gov/Archives/edgar/data/${cik}/${accessionNoDash}`;
      const trades = await parseForm4Xml(xmlText, accession, formUrl);

      if (trades.length > 0) {
        const insertMany = db.transaction((list) => {
          for (const t of list) stmts.insertTrade.run(t);
        });
        insertMany(trades);
        newCount += trades.length;
      }
    } catch (err) {
      console.error(`Error processing ATOM filing ${accession}:`, err.message);
      await sleep(150);
    }
  }

  stmts.updatePollState.run(newCount, newCount);
  console.log(`[${new Date().toISOString()}] ATOM poll complete. ${newCount} new trades stored.`);
  return { new_trades: newCount, entries_checked: entries.length };
}

// Smart poller — EFTS primary, ATOM fallback
async function smartPoll() {
  try {
    return await pollEdgarEFTS();
  } catch (err) {
    console.log("EFTS failed, falling back to ATOM:", err.message);
    try {
      return await pollEdgarAtom();
    } catch (err2) {
      console.error("Both pollers failed:", err2.message);
      return { error: err2.message, new_trades: 0 };
    }
  }
}

// --- Auth Middleware ---
function authMiddleware(req, res, next) {
  if (RAPIDAPI_SECRET && req.headers["x-rapidapi-proxy-secret"] === RAPIDAPI_SECRET) return next();
  const apiKey = req.headers["x-api-key"];
  if (apiKey && API_KEYS_RAW.split(",").map((k) => k.trim()).includes(apiKey)) return next();
  if (!RAPIDAPI_SECRET && !API_KEYS_RAW) return next();
  res.status(401).json({ error: "Unauthorized" });
}

function adminAuth(req, res, next) {
  const key = req.headers["x-admin-key"] || req.headers["x-api-key"];
  if (ADMIN_KEY && key === ADMIN_KEY) return next();
  if (!ADMIN_KEY && !RAPIDAPI_SECRET && !API_KEYS_RAW) return next();
  res.status(403).json({ error: "Admin access required" });
}

// --- Routes ---

app.get("/health", (req, res) => {
  const state = stmts.getPollState.get();
  const count = stmts.countAll.get();
  res.json({
    status: "ok",
    service: "sec-edgar-insider-alerts",
    version: "1.0.0",
    trades_stored: count.count,
    last_poll: state.last_poll_time,
    uptime: process.uptime(),
  });
});

app.get("/trades/recent", authMiddleware, (req, res) => {
  const limit = Math.min(parseInt(req.query.limit) || 50, 200);
  const offset = parseInt(req.query.offset) || 0;
  const trades = stmts.recentTrades.all(limit, offset);
  res.json({ count: trades.length, limit, offset, trades });
});

app.get("/trades/ticker/:symbol", authMiddleware, (req, res) => {
  const symbol = req.params.symbol.toUpperCase();
  const limit = Math.min(parseInt(req.query.limit) || 50, 200);
  const offset = parseInt(req.query.offset) || 0;
  const trades = stmts.tradesByTicker.all(symbol, limit, offset);
  res.json({ ticker: symbol, count: trades.length, limit, offset, trades });
});

app.get("/trades/insider/:name", authMiddleware, (req, res) => {
  const name = `%${req.params.name}%`;
  const limit = Math.min(parseInt(req.query.limit) || 50, 200);
  const offset = parseInt(req.query.offset) || 0;
  const trades = stmts.tradesByInsider.all(name, limit, offset);
  res.json({ insider: req.params.name, count: trades.length, limit, offset, trades });
});

app.get("/trades/search", authMiddleware, (req, res) => {
  const { role, type, min_value, max_value, ticker, from_date, to_date } = req.query;
  const limit = Math.min(parseInt(req.query.limit) || 50, 200);
  const offset = parseInt(req.query.offset) || 0;

  const where = ["1=1"];
  const params = [];

  if (role) { where.push("insider_role LIKE ?"); params.push(`%${role}%`); }
  if (type) { where.push("trade_type = ?"); params.push(type.toUpperCase()); }
  if (min_value) { where.push("total_value >= ?"); params.push(parseFloat(min_value)); }
  if (max_value) { where.push("total_value <= ?"); params.push(parseFloat(max_value)); }
  if (ticker) { where.push("UPPER(ticker) = ?"); params.push(ticker.toUpperCase()); }
  if (from_date) { where.push("filing_date >= ?"); params.push(from_date); }
  if (to_date) { where.push("filing_date <= ?"); params.push(to_date); }

  params.push(limit, offset);
  const sql = `SELECT * FROM insider_trades WHERE ${where.join(" AND ")} ORDER BY filing_date DESC LIMIT ? OFFSET ?`;
  const trades = db.prepare(sql).all(...params);

  res.json({ filters: { role, type, min_value, max_value, ticker, from_date, to_date }, count: trades.length, limit, offset, trades });
});

app.get("/stats", authMiddleware, (req, res) => {
  const total = stmts.countAll.get();
  const recent = stmts.recentCount.get();
  const topTickers = stmts.topTickers.all();
  const topInsiders = stmts.topInsiders.all();
  const pollState = stmts.getPollState.get();

  res.json({
    total_trades: total.count,
    trades_last_24h: recent.count,
    last_poll: pollState.last_poll_time,
    filings_today: pollState.filings_today,
    top_tickers: topTickers,
    top_insiders: topInsiders,
  });
});

app.post("/admin/poll", adminAuth, async (req, res) => {
  try {
    const result = await smartPoll();
    res.json({ success: true, ...result });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// --- Cron ---
cron.schedule("*/5 9-17 * * 1-5", () => smartPoll(), { timezone: "America/New_York" });
cron.schedule("0,30 0-8,18-23 * * 1-5", () => smartPoll(), { timezone: "America/New_York" });
cron.schedule("0 */2 * * 0,6", () => smartPoll(), { timezone: "America/New_York" });

// --- Start ---
app.listen(PORT, () => {
  console.log(`SEC EDGAR Insider Alerts API running on port ${PORT}`);
  smartPoll().then((r) => console.log("Initial poll result:", r));
});
