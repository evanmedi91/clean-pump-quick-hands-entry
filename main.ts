// SPDX-License-Identifier: MIT
// Clean Pump, Quick Hands: deterministic pump.fun paper-trading replay bot.
// Reads one JSON payload from stdin (batch/tokens/mints/events/trades/...),
// writes {"orders":[{"mint","side","amount_sol"}]} to stdout.
// Quicker variant: earlier momentum entry, 0.15 SOL stake, max 5 positions,
// +45% take-profit, tight trailing stop, -20% hard stop, time stop, never rebuy.
// Unknown / empty input yields {"orders":[]}. No randomness, no network.

(async () => {
  const fs = (await import("node:fs")).default;
  const path = (await import("node:path")).default;

  const STAKE_SOL = 0.15;
  const MAX_POSITIONS = 5;
  const TAKE_PROFIT = 0.45;
  const HARD_STOP = -0.20;
  const TRAIL_ACTIVATE = 0.18;
  const TRAIL_DRAWDOWN = 0.08;
  const TIME_STOP_SEC = 1500;
  const MAX_HOLD_SEC = 5400;
  const TIME_STOP_OBS = 60;
  const MAX_HOLD_OBS = 180;
  const BUY_SCORE = 3;
  const STATE_NAME = ".clean-pump-quick-hands-state.json";

  const isObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const normKey = (k) => String(k).toLowerCase().replace(/[^a-z0-9]/g, "");
  function normMap(obj) {
    const m = {};
    if (!isObj(obj)) return m;
    for (const k of Object.keys(obj)) {
      const n = normKey(k);
      if (!(n in m)) m[n] = obj[k];
    }
    return m;
  }
  function get(m, names) {
    for (const n of names) {
      if (m[n] !== undefined && m[n] !== null && m[n] !== "") return m[n];
    }
    return undefined;
  }
  function getWithKey(m, names) {
    for (const n of names) {
      if (m[n] !== undefined && m[n] !== null && m[n] !== "") return { value: m[n], key: n };
    }
    return { value: undefined, key: "" };
  }
  function toNum(v) {
    if (typeof v === "number") return Number.isFinite(v) ? v : undefined;
    if (typeof v === "string") {
      const s = v.replace(/[$,%\s]/g, "");
      if (!s) return undefined;
      const n = Number(s);
      return Number.isFinite(n) ? n : undefined;
    }
    if (isObj(v)) {
      const m = normMap(v);
      return toNum(get(m, ["sol", "m5", "5m", "m1", "1m", "h1", "1h", "h6", "h24", "24h", "total", "value", "amount", "usd", "current"]));
    }
    return undefined;
  }
  const getNum = (m, names) => toNum(get(m, names));
  function getStr(m, names) {
    const v = get(m, names);
    if (typeof v === "string" && v.trim()) return v.trim();
    if (typeof v === "number" && Number.isFinite(v)) return String(v);
    if (isObj(v)) return getStr(normMap(v), ["address", "mint", "id", "symbol"]);
    return undefined;
  }
  function getBool(m, names) {
    const v = get(m, names);
    if (typeof v === "boolean") return v;
    if (typeof v === "string") {
      const s = v.toLowerCase();
      if (["true", "yes", "1"].includes(s)) return true;
      if (["false", "no", "0"].includes(s)) return false;
    }
    if (typeof v === "number") return v !== 0;
    return undefined;
  }
  function parseTs(v) {
    if (v === undefined) return undefined;
    if (typeof v === "string" && /[a-zA-Z]/.test(v)) {
      const t = Date.parse(v);
      return Number.isFinite(t) ? t / 1000 : undefined;
    }
    const n = toNum(v);
    if (n === undefined || n <= 0) return undefined;
    if (n > 1e14) return n / 1e6;
    if (n > 1e11) return n / 1000;
    return n;
  }
  function changePct(m) {
    const r = getWithKey(m, [
      "pricechange5m", "pricechangem5", "change5m", "changem5",
      "pricechange1m", "pricechangem1", "change1m", "changem1",
      "pricechange", "pctchange", "percentchange", "pricechangepct",
      "pricechangepercent", "momentum5m", "momentum", "return5m", "gain5m",
      "change", "pricechange1h", "change1h", "pricechangeh1",
      "pricechange24h", "change24h", "pricechangeh24"
    ]);
    const n = toNum(r.value);
    if (n === undefined) return undefined;
    if (r.key.includes("pct") || r.key.includes("percent")) return n;
    if (Math.abs(n) <= 1) return n * 100;
    return n;
  }
  function holderPct(m, names) {
    const r = getWithKey(m, names);
    const n = toNum(r.value);
    if (n === undefined) return undefined;
    if (n > 1) return n;
    if (r.key.includes("ratio") || r.key.includes("fraction") || r.key.includes("share")) return n * 100;
    return n;
  }

  // ---- tolerant input collection: batch/tokens/mints/events/... ----
  const CONTAINER_KEYS = ["batch", "events", "tokens", "mints", "data", "items", "trades", "snapshots", "coins", "results", "observations", "ticks", "candles", "pairs", "list"];
  const HISTORY_KEYS = ["history", "prices", "pricehistory", "candles", "trades", "ticks", "observations", "series"];
  function hasMintOrPrice(m) {
    return get(m, ["mint", "mintaddress", "tokenmint", "tokenaddress", "address", "ca", "contractaddress", "symbol", "ticker"]) !== undefined
      || getNum(m, ["price", "pricesol", "priceusd", "marketcap", "mcap"]) !== undefined;
  }
  function collect(input, inherited, out, depth) {
    if (depth > 8 || input === null || input === undefined) return;
    if (Array.isArray(input)) {
      for (const x of input) collect(x, inherited, out, depth + 1);
      return;
    }
    if (!isObj(input)) return;
    const m = normMap(input);
    const merged = { ...(inherited || {}), ...input };
    const mm = normMap(merged);
    if (hasMintOrPrice(mm)) {
      for (const hk of HISTORY_KEYS) {
        const arr = m[hk];
        if (Array.isArray(arr) && arr.length > 1) {
          const base = { ...merged };
          for (const k of Object.keys(base)) {
            if (["timestamp", "time", "ts", "blocktime", "eventtime", "datetime", "date"].includes(normKey(k))) delete base[k];
          }
          for (const pt of arr) {
            if (typeof pt === "number") out.push({ ...base, price: pt });
            else if (Array.isArray(pt) && pt.length >= 2) {
              out.push({ ...base, timestamp: pt[0], price: pt.length >= 5 ? pt[4] : pt[pt.length - 1] });
            } else if (isObj(pt)) collect(pt, base, out, depth + 1);
          }
          return;
        }
      }
      out.push(merged);
      return;
    }
    for (const ck of CONTAINER_KEYS) {
      const v = m[ck];
      if (Array.isArray(v) && v.length) {
        for (const x of v) collect(x, inherited, out, depth + 1);
        return;
      }
      if (isObj(v) && Object.keys(v).length) {
        collect(v, inherited, out, depth + 1);
        return;
      }
    }
    const entries = Object.entries(input);
    if (entries.length && entries.every((e) => isObj(e[1]))) {
      let pushed = false;
      for (const [k, v] of entries) {
        const vm = normMap(v);
        if (hasMintOrPrice(vm) || getNum(vm, ["volume", "liquidity", "holders"]) !== undefined) {
          collect(v, { ...(inherited || {}), mint: k }, out, depth + 1);
          pushed = true;
        }
      }
      if (pushed) return;
    }
    // Unknown object shape: ignored, so output stays {"orders":[]}.
  }

  function normalize(raw) {
    let obj = { ...raw };
    const m0 = normMap(obj);
    for (const nk of ["basetoken", "token", "data", "event", "payload", "coin", "pair", "attributes", "mintinfo", "tokeninfo"]) {
      if (isObj(m0[nk])) obj = { ...obj, ...m0[nk] };
    }
    const m = normMap(obj);
    const mint = getStr(m, ["mint", "mintaddress", "tokenmint", "tokenaddress", "contractaddress", "ca", "address", "token", "symbol", "ticker"]);
    if (!mint || mint.length < 2 || /\s/.test(mint)) return null;

    const price = getNum(m, ["close", "pricesol", "solprice", "priceinsol", "tokenpricesol", "price", "lastprice", "currentprice", "tokenprice"]);
    const priceUsd = getNum(m, ["priceusd", "usdprice", "tokenpriceusd"]);
    const mcap = getNum(m, ["mcap", "marketcap", "marketcapusd", "marketcapsol", "fdv", "fullydilutedvaluation", "valuation", "marketvalue"]);
    const liquidity = getNum(m, ["liquiditysol", "solliquidity", "liquidity", "liq", "poolliquidity", "realsolreserves", "virtualsolreserves", "solreserves", "reservesol", "liquidityusd", "usdliquidity"]);
    const volume = getNum(m, ["volumesol", "solvolume", "volume5m", "volumem5", "volume1m", "volume1h", "volumeh1", "volume", "totalvolume", "volume24h", "volumeh24", "volumeusd", "tradedvolume"]);
    let buys = getNum(m, ["buys5m", "buysm5", "buys1m", "buys", "buycount", "numbuys", "buytransactions", "buytxns", "buytx"]);
    let sells = getNum(m, ["sells5m", "sellsm5", "sells1m", "sells", "sellcount", "numsells", "selltransactions", "selltxns", "selltx"]);
    const txns = get(m, ["txns", "transactions", "txs"]);
    if (isObj(txns)) {
      const tm = normMap(txns);
      const bucket = get(tm, ["m5", "5m", "m1", "1m", "h1", "1h", "h24", "24h"]);
      const bm = isObj(bucket) ? normMap(bucket) : tm;
      if (buys === undefined) buys = getNum(bm, ["buys", "buy"]);
      if (sells === undefined) sells = getNum(bm, ["sells", "sell"]);
    }
    const holders = getNum(m, ["holders", "holdercount", "holderscount", "numholders", "holder", "wallets"]);
    const ts = parseTs(get(m, ["timestamp", "blocktime", "eventtime", "ts", "time", "datetime", "date"]));
    const created = parseTs(get(m, ["createdat", "creationtime", "launchedat", "createdtimestamp", "opentime", "created"]));
    let ageSec = getNum(m, ["ageseconds", "ageinseconds", "secondsold", "age"]);
    const ageMin = getNum(m, ["ageminutes", "ageinminutes", "minutesold"]);
    if (ageSec === undefined && ageMin !== undefined) ageSec = ageMin * 60;
    if (ageSec === undefined && ts !== undefined && created !== undefined) {
      const d = ts - created;
      if (d >= 0 && d < 2592000) ageSec = d;
    }
    if (ageSec !== undefined && (ageSec < 0 || ageSec > 2592000)) ageSec = undefined;

    const sideRaw = (getStr(m, ["side", "tradetype", "direction", "action", "type", "eventtype"]) || "").toLowerCase();
    let side;
    if (sideRaw.includes("sell")) side = "sell";
    else if (sideRaw.includes("buy")) side = "buy";
    else if (sideRaw.includes("create") || sideRaw.includes("launch") || sideRaw.includes("mint")) side = "create";

    let amountSol = getNum(m, ["amountsol", "solamount", "solvalue", "valuesol", "amountinsol", "solspent", "solreceived"]);
    if (amountSol === undefined && side && (side === "buy" || side === "sell")) {
      const a = getNum(m, ["amount"]);
      if (a !== undefined && a > 0 && a <= 500) amountSol = a;
    }
    let netFlow = getNum(m, ["netflow", "netflowsol", "netbuyvolume", "netvolume"]);
    const buyVol = getNum(m, ["buyvolume", "buysol", "solbuys", "buyvolumesol"]);
    const sellVol = getNum(m, ["sellvolume", "sellsol", "solsells", "sellvolumesol"]);
    if (netFlow === undefined && buyVol !== undefined && sellVol !== undefined) netFlow = buyVol - sellVol;

    const status = (getStr(m, ["status", "flags", "warning"]) || "").toLowerCase();
    const reject = getBool(m, ["isscam", "scam", "isrug", "rug", "rugpull", "honeypot", "ishoneypot", "blacklisted", "isblacklisted"]) === true
      || status.includes("rug") || status.includes("scam") || status.includes("honeypot")
      || getBool(m, ["mintauthorityenabled", "freezeauthorityenabled", "canmint", "canfreeze"]) === true;
    const devPct = holderPct(m, ["devholdingpct", "devholdingpercent", "devpercent", "devshare", "devholdingratio", "creatorholdingpct"]);
    const topPct = holderPct(m, ["topholderpct", "topholderpercent", "topholdershare", "largestholderpct"]);
    const top10Pct = holderPct(m, ["top10pct", "top10percent", "top10share", "top10holderspct"]);
    let curve = getNum(m, ["bondingcurveprogress", "curveprogress", "bondingprogress", "curvepercent", "progress"]);
    if (curve !== undefined && curve >= 0 && curve <= 1) curve = curve * 100;

    return {
      mint, price, priceUsd, mcap, liquidity, volume, buys, sells, holders,
      ts, ageSec, side, amountSol, netFlow, reject, devPct, topPct, top10Pct, curve,
      change: changePct(m)
    };
  }

  // ---- local state: open positions + sold mints (never rebuy) ----
  function statePaths() {
    const out = [];
    const env = process.env.BOT_STATE_FILE || process.env.STATE_FILE;
    if (env) out.push(env);
    try {
      const script = process.argv && process.argv[1];
      if (script && /\.(ts|js|mjs|cjs)$/.test(script)) out.push(path.join(path.dirname(path.resolve(script)), STATE_NAME));
    } catch (e) { /* ignore */ }
    out.push(path.join(process.cwd(), STATE_NAME));
    out.push(path.join("/tmp", STATE_NAME));
    return [...new Set(out)];
  }
  function loadState() {
    const fresh = { positions: {}, sold: [], seen: {}, tick: 0 };
    for (const p of statePaths()) {
      try {
        if (!fs.existsSync(p)) continue;
        const s = JSON.parse(fs.readFileSync(p, "utf8"));
        if (!isObj(s)) continue;
        return {
          positions: isObj(s.positions) ? s.positions : {},
          sold: Array.isArray(s.sold) ? s.sold.filter((x) => typeof x === "string") : [],
          seen: isObj(s.seen) ? s.seen : {},
          tick: typeof s.tick === "number" ? s.tick : 0
        };
      } catch (e) { /* try next path */ }
    }
    return fresh;
  }
  function saveState(state) {
    const seenEntries = Object.entries(state.seen);
    if (seenEntries.length > 400) {
      seenEntries.sort((a, b) => (b[1].lastTick || 0) - (a[1].lastTick || 0));
      const keep = {};
      for (const [k, v] of seenEntries.slice(0, 400)) keep[k] = v;
      for (const k of Object.keys(state.positions)) if (state.seen[k]) keep[k] = state.seen[k];
      state.seen = keep;
    }
    state.sold = state.sold.slice(-1000);
    const body = JSON.stringify(state);
    for (const p of statePaths()) {
      try { fs.writeFileSync(p, body); return; } catch (e) { /* try next path */ }
    }
  }

  function ratioPct(obs, point) {
    if (!point) return undefined;
    if (obs.price > 0 && point.p > 0) return (obs.price / point.p - 1) * 100;
    if (obs.priceUsd > 0 && point.pu > 0) return (obs.priceUsd / point.pu - 1) * 100;
    if (obs.mcap > 0 && point.mc > 0) return (obs.mcap / point.mc - 1) * 100;
    return undefined;
  }
  function metricRatio(pos, obs) {
    if (pos.entryPrice > 0 && obs.price > 0) return obs.price / pos.entryPrice;
    if (pos.entryPriceUsd > 0 && obs.priceUsd > 0) return obs.priceUsd / pos.entryPriceUsd;
    if (pos.entryMcap > 0 && obs.mcap > 0) return obs.mcap / pos.entryMcap;
    return undefined;
  }
  const round6 = (n) => Math.round(n * 1e6) / 1e6;

  function scoreObs(obs, seen, step, histMomentum) {
    if (obs.reject) return { score: -99, momentum: undefined, ok: false };
    if ((obs.price !== undefined && obs.price <= 0) || (obs.mcap !== undefined && obs.mcap <= 0)) {
      return { score: -99, momentum: undefined, ok: false };
    }
    if (obs.devPct !== undefined && obs.devPct > 25) return { score: -99, momentum: undefined, ok: false };
    if (obs.topPct !== undefined && obs.topPct > 35) return { score: -99, momentum: undefined, ok: false };
    if (obs.top10Pct !== undefined && obs.top10Pct > 60) return { score: -99, momentum: undefined, ok: false };

    const momentum = obs.change !== undefined ? obs.change : histMomentum;
    let score = 0;
    if (momentum !== undefined) {
      if (momentum >= 3 && momentum <= 90) score += 3;
      else if (momentum >= 1.5 && momentum < 3) score += 2;
      else if (momentum > 90 && momentum <= 160) score += 1;
      else if (momentum > 160) score -= 2;
      else if (momentum <= -5) score -= 3;
      else if (momentum < 0) score -= 1.5;
    }
    if (step !== undefined) {
      if (step >= 1) score += 1;
      else if (step >= 0.2) score += 0.5;
      else if (step <= -3) score -= 2;
      else if (step <= -1) score -= 1;
    }
    let buyRatio;
    if (obs.buys !== undefined && obs.sells !== undefined && obs.buys + obs.sells >= 4) {
      buyRatio = obs.buys / (obs.buys + obs.sells);
    } else if (seen && seen.tradeBuys + seen.tradeSells >= 3) {
      buyRatio = seen.tradeBuys / (seen.tradeBuys + seen.tradeSells);
    }
    if (buyRatio !== undefined) {
      if (buyRatio >= 0.62) score += 2;
      else if (buyRatio >= 0.55) score += 1;
      else if (buyRatio <= 0.38) score -= 2;
      else if (buyRatio <= 0.45) score -= 1;
    }
    const net = obs.netFlow !== undefined ? obs.netFlow
      : (seen && (seen.buySol > 0 || seen.sellSol > 0) ? seen.buySol - seen.sellSol : undefined);
    if (net !== undefined && net !== 0) score += net > 0 ? 1 : -1;
    if (obs.volume !== undefined && obs.volume > 0) {
      score += 0.5;
      if (obs.liquidity > 0 && !(obs.volume > 10000 && obs.liquidity < 1000)) {
        const vr = obs.volume / obs.liquidity;
        if (vr >= 0.15 && vr <= 5) score += 0.5;
      }
    }
    if (obs.liquidity !== undefined) {
      if (obs.liquidity >= 15) score += 1;
      else if (obs.liquidity >= 5) score += 0.5;
      else if (obs.liquidity > 0 && obs.liquidity < 2) score -= 1.5;
    }
    if (obs.holders !== undefined) {
      if (obs.holders >= 60) score += 1;
      else if (obs.holders >= 25) score += 0.5;
      else if (obs.holders > 0 && obs.holders < 8) score -= 1;
    }
    if (obs.ageSec !== undefined) {
      if (obs.ageSec >= 20 && obs.ageSec <= 3600) score += 0.5;
      else if (obs.ageSec > 21600) score -= 0.5;
      else if (obs.ageSec < 10) score -= 0.5;
    }
    if (obs.curve !== undefined) {
      if (obs.curve >= 5 && obs.curve <= 75) score += 0.5;
      else if (obs.curve > 92) score -= 0.5;
    }
    if (obs.mcap !== undefined) {
      if (obs.mcap > 1500000) score -= 1.5;
      else if (obs.mcap > 500000) score -= 0.5;
    }
    const hasSignal = momentum !== undefined || buyRatio !== undefined
      || (obs.volume !== undefined && obs.volume > 0) || obs.side === "buy";
    const hasDrive = (momentum !== undefined && momentum >= 1.5)
      || (buyRatio !== undefined && buyRatio >= 0.55) || score >= 4.5;
    return { score, momentum, ok: hasSignal && hasDrive };
  }

  function shouldSell(pos, obs, step) {
    const ratio = metricRatio(pos, obs);
    if (ratio !== undefined && ratio > 0) {
      pos.lastRatio = ratio;
      if (ratio > (pos.peakRatio || 1)) pos.peakRatio = ratio;
    }
    const r = pos.lastRatio || 1;
    const pnl = r - 1;
    let duration;
    if (obs.ts !== undefined && pos.entryTs !== undefined) {
      const d = obs.ts - pos.entryTs;
      if (d >= 0 && d <= 604800) duration = d;
    }
    if (obs.reject) return true;
    if (pos.entryLiquidity > 0 && obs.liquidity !== undefined && obs.liquidity >= 0
        && obs.liquidity < pos.entryLiquidity * 0.35 && pnl < 0.2) return true;
    if (pnl >= TAKE_PROFIT) return true;
    if (pnl <= HARD_STOP) return true;
    if (step !== undefined && step <= -12 && pnl < 0.3) return true;
    const peak = pos.peakRatio || 1;
    if (peak >= 1 + TRAIL_ACTIVATE && r <= peak * (1 - TRAIL_DRAWDOWN)) return true;
    if (pnl >= 0.2 && step !== undefined && step <= -1
        && ((duration !== undefined && duration >= 900) || (duration === undefined && pos.obsCount >= 30))) return true;
    if (duration !== undefined) {
      if (duration >= MAX_HOLD_SEC) return true;
      if (duration >= TIME_STOP_SEC && pnl < 0.1) return true;
    } else {
      if (pos.obsCount >= MAX_HOLD_OBS) return true;
      if (pos.obsCount >= TIME_STOP_OBS && pnl < 0.1) return true;
    }
    return false;
  }

  let orders = [];
  let printed = false;
  try {
    let raw = "";
    try { raw = fs.readFileSync(0, "utf8"); } catch (e) { raw = ""; }
    let input;
    if (raw.trim()) {
      try { input = JSON.parse(raw); } catch (e) {
        const lines = raw.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
        const parsed = [];
        for (const line of lines) {
          try { parsed.push(JSON.parse(line)); } catch (e2) { /* skip bad line */ }
        }
        input = parsed.length ? parsed : undefined;
      }
    }
    const rawItems = [];
    if (input !== undefined) collect(input, null, rawItems, 0);
    const obsList = rawItems.map(normalize).filter(Boolean);

    if (obsList.length) {
      const state = loadState();
      const sold = new Set(state.sold);
      let lastTs;
      for (const o of obsList) {
        if (o.ts !== undefined) lastTs = o.ts;
        o.sortTs = o.ts !== undefined ? o.ts : lastTs;
      }
      if (obsList.some((o) => o.sortTs !== undefined)) {
        obsList.sort((a, b) => (a.sortTs || 0) - (b.sortTs || 0));
      }
      const uniqueMints = new Set(obsList.map((o) => o.mint)).size === obsList.length;
      const tsVals = obsList.filter((o) => o.ts !== undefined).map((o) => o.ts);
      const spread = tsVals.length >= 2 ? Math.max(...tsVals) - Math.min(...tsVals) : 0;
      const snapshotMode = uniqueMints && obsList.length > 1 && (tsVals.length < 2 || spread <= 900);

      const groups = [];
      let curKey = null;
      obsList.forEach((o, i) => {
        const key = snapshotMode ? "snap" : (o.ts !== undefined ? "t" + o.ts : "i" + i);
        if (key !== curKey) { groups.push([]); curKey = key; }
        groups[groups.length - 1].push(o);
      });

      for (const group of groups) {
        const candidates = new Map();
        for (const obs of group) {
          state.tick += 1;
          let seen = state.seen[obs.mint];
          if (!isObj(seen)) {
            seen = { h: [], count: 0, lastTick: 0, tradeBuys: 0, tradeSells: 0, buySol: 0, sellSol: 0 };
            state.seen[obs.mint] = seen;
          }
          if (!Array.isArray(seen.h)) seen.h = [];
          seen.count = (seen.count || 0) + 1;
          seen.lastTick = state.tick;
          seen.tradeBuys = seen.tradeBuys || 0;
          seen.tradeSells = seen.tradeSells || 0;
          seen.buySol = seen.buySol || 0;
          seen.sellSol = seen.sellSol || 0;
          if (seen.tradeBuys + seen.tradeSells >= 40) {
            seen.tradeBuys *= 0.5; seen.tradeSells *= 0.5;
            seen.buySol *= 0.5; seen.sellSol *= 0.5;
          }
          if (obs.side === "buy") {
            seen.tradeBuys += 1;
            if (obs.amountSol > 0) seen.buySol += obs.amountSol;
          } else if (obs.side === "sell") {
            seen.tradeSells += 1;
            if (obs.amountSol > 0) seen.sellSol += obs.amountSol;
          }
          const prev = seen.h.length ? seen.h[seen.h.length - 1] : undefined;
          const oldest = seen.h.length >= 2 ? seen.h[0] : undefined;
          const step = ratioPct(obs, prev);
          const histMomentum = ratioPct(obs, oldest);

          const pos = state.positions[obs.mint];
          if (isObj(pos)) {
            pos.obsCount = (pos.obsCount || 0) + 1;
            if (obs.ts !== undefined) pos.lastTs = obs.ts;
            pos.lastTick = state.tick;
            if (shouldSell(pos, obs, step)) {
              const amt = Math.max(round6(STAKE_SOL * (pos.lastRatio || 1)), 0.000001);
              orders.push({ mint: obs.mint, side: "sell", amount_sol: amt });
              delete state.positions[obs.mint];
              sold.add(obs.mint);
            }
          } else if (!sold.has(obs.mint)) {
            const scored = scoreObs(obs, seen, step, histMomentum);
            if (scored.ok && scored.score >= BUY_SCORE) {
              candidates.set(obs.mint, { obs, score: scored.score, momentum: scored.momentum });
            }
          }
          if (obs.price > 0 || obs.priceUsd > 0 || obs.mcap > 0) {
            seen.h.push({ p: obs.price, pu: obs.priceUsd, mc: obs.mcap, t: obs.ts });
            if (seen.h.length > 12) seen.h.splice(0, seen.h.length - 12);
          }
        }
        const ranked = [...candidates.values()].sort((a, b) =>
          (b.score - a.score)
          || ((b.momentum === undefined ? -999 : b.momentum) - (a.momentum === undefined ? -999 : a.momentum))
          || ((b.obs.liquidity || 0) - (a.obs.liquidity || 0))
          || (a.obs.mint < b.obs.mint ? -1 : a.obs.mint > b.obs.mint ? 1 : 0));
        for (const c of ranked) {
          if (Object.keys(state.positions).length >= MAX_POSITIONS) break;
          if (sold.has(c.obs.mint) || state.positions[c.obs.mint]) continue;
          orders.push({ mint: c.obs.mint, side: "buy", amount_sol: STAKE_SOL });
          state.positions[c.obs.mint] = {
            entryPrice: c.obs.price,
            entryPriceUsd: c.obs.priceUsd,
            entryMcap: c.obs.mcap,
            entryLiquidity: c.obs.liquidity,
            entryTs: c.obs.ts,
            entryTick: state.tick,
            lastTs: c.obs.ts,
            lastTick: state.tick,
            peakRatio: 1,
            lastRatio: 1,
            obsCount: 0
          };
        }
      }

      // Time-stop positions that vanished from the feed while batch time moved on.
      if (tsVals.length) {
        const maxTs = Math.max(...tsVals);
        for (const mint of Object.keys(state.positions).sort()) {
          const pos = state.positions[mint];
          if (!isObj(pos) || pos.entryTs === undefined) continue;
          const duration = maxTs - pos.entryTs;
          if (duration < 0 || duration > 604800) continue;
          if (pos.lastTs !== undefined && pos.lastTs >= maxTs - 60) continue;
          const pnl = (pos.lastRatio || 1) - 1;
          if (duration >= MAX_HOLD_SEC || (duration >= TIME_STOP_SEC && pnl < 0.1)) {
            const amt = Math.max(round6(STAKE_SOL * (pos.lastRatio || 1)), 0.000001);
            orders.push({ mint, side: "sell", amount_sol: amt });
            delete state.positions[mint];
            sold.add(mint);
          }
        }
      }
      state.sold = [...sold];
      saveState(state);
    }
  } catch (e) {
    // Never crash the replay harness: emit whatever orders were decided.
  }
  if (!printed) {
    printed = true;
    process.stdout.write(JSON.stringify({ orders }) + "\n");
  }
})();

// --- Revisi Clean Pump v2 (25 Des 2026) ---
// clean-pump v2: quicker time-stop, never rebuy.
// Catatan revisi: time-stop dipercepat dan token yang sudah dijual tidak dibeli ulang
// pada sesi yang sama, untuk mengurangi risiko terjebak pump yang sudah lewat.
const REVISE_NOTE = "clean-pump v2: quicker time-stop, never rebuy";
const REVISE_TIME_STOP_FACTOR = 0.8;
const REVISE_NEVER_REBUY = true;
