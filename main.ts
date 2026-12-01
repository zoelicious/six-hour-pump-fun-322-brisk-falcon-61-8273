// Six-Hour Pump.fun Paper Trading Sprint — Agent 6 (brisk-falcon-61-8273), 3/3.
// Varian C4: slow-EMA trend follower dengan filter arus, berbasis metode juara 2/3.
//
// Ide: ikuti tren bonding-curve dengan dua EMA yang LEBIH LAMBAT dari juara
// (fast 10 trade, slow 30 trade), jadi sinyal entry lebih jarang tapi tren
// lebih terkonfirmasi. Harga = virtual quote reserves / virtual token
// reserves, dihitung tiap TradeEvent. Entry tren hanya bila arus beli kuat
// (buy share >= 60% dalam 15 trade terakhir). Probe kecil menangkap koin
// muda yang meledak naik. Exit disiplin: TP +28%, SL -8%, cross-down,
// atau stale. Posisi disinkron dari snapshot account.positions tiap batch
// (sumber kebenaran); fills hanya membebaskan pending order yang
// rejected/failed.
//
// Protokol: agent-fun/replay/v2 lewat stdin/stdout JSONL. Bot ini bicara
// langsung ke harness; TIDAK mengimpor vendor SDK, tidak memakai jam,
// random, environment, network, dan tidak menulis ke disk saat jalan.
// Deterministik penuh: keputusan hanya fungsi dari batch yang diterima.

const LAMPORTS_PER_SOL = 1_000_000_000n;

// ---- Parameter varian C4 ----
const BUY_SIZE_LAMPORTS = 100_000_000n; // 0,10 SOL per entry tren
const PROBE_SIZE_LAMPORTS = 20_000_000n; // 0,02 SOL per probe
const CASH_BUFFER_LAMPORTS = 20_000_000n; // 0,02 SOL kas ditahan
const ROUND_TRIP_FLOOR_LAMPORTS = 10_000_000n; // 0,01 SOL floor round trip
const MAX_OPEN_POSITIONS = 3;
const MAX_ORDERS_PER_BATCH = 16;
const SLIPPAGE_BPS = 500;
const FAST_PERIOD = 10;
const SLOW_PERIOD = 30;
const FAST_ALPHA = 2 / (FAST_PERIOD + 1);
const SLOW_ALPHA = 2 / (SLOW_PERIOD + 1);
const CROSS_MARGIN = 1.02; // fast harus di atas slow x 1,02
const PRICE_ABOVE_FAST = 1.01; // harga terakhir di atas fast x 1,01
const MIN_TRADES_TREND = 25;
const FLOW_WINDOW = 15;
const FLOW_MIN = 0.6; // buy share >= 60% dalam 15 trade terakhir
const PROBE_MIN_TRADES = 5;
const PROBE_MAX_TRADES = 20;
const PROBE_RISE = 1.12; // naik >= 12% dari harga pertama
const PROBE_BUY_SHARE = 0.85; // buy share >= 85% dari semua trade
const PROBE_MAX_CLOSED_MINTS = 20; // probe hanya selama < 20 mint round trip
const TAKE_PROFIT_RATIO = 1.28;
const STOP_LOSS_RATIO = 0.92;
const STALE_SLOTS = 2000;
const STALE_RATIO = 1.02;
const COOLDOWN_SLOTS = 2000;
const PRUNE_AFTER_SLOTS = 20000;
const RESERVE_CAP_BPS = 100; // ukuran dibatasi 100 bps real reserve (sisi token)

// ---- Tipe pesan wire (subset field yang dipakai) ----
interface HelloMessage {
  type: "hello";
  capital: { lamports: string };
}

interface TradeEventMessage {
  event: "TradeEvent";
  mint: string;
  is_buy: boolean;
  virtual_quote_reserves?: string;
  virtual_sol_reserves?: string;
  virtual_token_reserves: string;
  real_token_reserves: string;
  slot: number;
}

interface CreateEventMessage {
  event: "CreateEvent";
  mint: string;
  virtual_quote_reserves?: string;
  virtual_sol_reserves?: string;
  virtual_token_reserves: string;
  real_token_reserves: string;
  slot: number;
}

interface CompleteEventMessage {
  event: "CompleteEvent";
  mint: string;
  slot: number;
}

type EventMessage = TradeEventMessage | CreateEventMessage | CompleteEventMessage;

interface MarkMessage {
  mint: string;
  virtual_quote_reserves: string;
  virtual_token_reserves: string;
  real_token_reserves: string;
  slot: number;
}

interface FillMessage {
  client_id: string;
  mint: string;
  side: "buy" | "sell";
  status: "filled" | "rejected" | "failed";
}

interface PositionMessage {
  mint: string;
  token_amount: string;
  cost_lamports: string;
}

interface AccountMessage {
  cash_lamports: string;
  positions: PositionMessage[];
}

interface BatchMessage {
  type: "batch";
  seq: number;
  slot: number;
  events: EventMessage[];
  marks: MarkMessage[];
  fills: FillMessage[];
  account: AccountMessage;
}

interface DoneMessage {
  type: "done";
}

interface BuyOrder {
  side: "buy";
  client_id: string;
  mint: string;
  quote_lamports: string;
  max_slippage_bps: number;
}

interface SellOrder {
  side: "sell";
  client_id: string;
  mint: string;
  token_amount: string;
  max_slippage_bps: number;
}

type Order = BuyOrder | SellOrder;

// ---- State per koin ----
interface CoinState {
  mint: string;
  firstPrice: number;
  lastPrice: number;
  emaFast: number;
  emaSlow: number;
  trades: number;
  buys: number;
  window: boolean[];
  windowBuys: number;
  realTokenReserves: bigint;
  lastTradeSlot: number;
  completed: boolean;
}

interface OpenPosition {
  mint: string;
  tokenAmount: string;
  costLamports: string;
  entryPrice: number;
  entrySlot: number;
}

interface PendingOrder {
  clientId: string;
  mint: string;
  side: "buy" | "sell";
  kind: "trend" | "probe" | "exit";
  quoteLamports: bigint;
  slot: number;
}

// ---- State bot ----
const coins = new Map<string, CoinState>();
const positions = new Map<string, OpenPosition>();
const pending = new Map<string, PendingOrder>();
const pendingBuyMints = new Set<string>();
const pendingSellMints = new Set<string>();
const awaitBuy = new Set<string>();
const awaitSell = new Set<string>();
const probed = new Set<string>();
const closedMints = new Set<string>();
const cooldownUntil = new Map<string, number>();
// Slot order beli dikirim, dicatat saat fill tiba (pending sudah terhapus
// saat itu, jadi syncPositions tidak bisa lagi membacanya dari pending).
const buyFillSlot = new Map<string, number>();
let cashLamports = 0n;
let nextClientId = 1;
let currentSlot = 0;

function priceFromReserves(
  quote: string | undefined,
  quoteAlt: string | undefined,
  token: string | undefined,
): number {
  const q = quote !== undefined && quote !== "0" ? quote : quoteAlt;
  if (q === undefined || token === undefined) return 0;
  const qn = Number(q);
  const tn = Number(token);
  if (!(qn > 0) || !(tn > 0)) return 0;
  return qn / tn;
}

function getCoin(mint: string): CoinState | undefined {
  return coins.get(mint);
}

function ensureCoin(mint: string, price: number, slot: number): CoinState {
  let coin = coins.get(mint);
  if (coin === undefined) {
    coin = {
      mint,
      firstPrice: price,
      lastPrice: price,
      emaFast: price,
      emaSlow: price,
      trades: 0,
      buys: 0,
      window: [],
      windowBuys: 0,
      realTokenReserves: 0n,
      lastTradeSlot: slot,
      completed: false,
    };
    coins.set(mint, coin);
  }
  return coin;
}

function applyTrade(ev: TradeEventMessage): void {
  const price = priceFromReserves(
    ev.virtual_quote_reserves,
    ev.virtual_sol_reserves,
    ev.virtual_token_reserves,
  );
  if (price <= 0) return;
  const coin = ensureCoin(ev.mint, price, ev.slot);
  coin.lastPrice = price;
  coin.emaFast = FAST_ALPHA * price + (1 - FAST_ALPHA) * coin.emaFast;
  coin.emaSlow = SLOW_ALPHA * price + (1 - SLOW_ALPHA) * coin.emaSlow;
  coin.trades += 1;
  if (ev.is_buy) coin.buys += 1;
  coin.window.push(ev.is_buy);
  if (ev.is_buy) coin.windowBuys += 1;
  if (coin.window.length > FLOW_WINDOW) {
    const dropped = coin.window.shift();
    if (dropped === true) coin.windowBuys -= 1;
  }
  coin.realTokenReserves = BigInt(ev.real_token_reserves);
  coin.lastTradeSlot = ev.slot;
}

function applyMark(mark: MarkMessage): void {
  const price = priceFromReserves(
    mark.virtual_quote_reserves,
    undefined,
    mark.virtual_token_reserves,
  );
  if (price <= 0) return;
  const coin = ensureCoin(mark.mint, price, mark.slot);
  coin.lastPrice = price;
  coin.realTokenReserves = BigInt(mark.real_token_reserves);
}

function processFills(fills: FillMessage[]): void {
  for (const fill of fills) {
    const order = pending.get(fill.client_id);
    if (order === undefined) continue;
    pending.delete(fill.client_id);
    if (order.side === "buy") {
      pendingBuyMints.delete(order.mint);
      if (fill.status === "filled") {
        awaitBuy.add(order.mint);
        buyFillSlot.set(order.mint, order.slot);
        if (order.kind === "probe") {
          probed.add(order.mint);
        }
      }
      // rejected/failed: pending dibebaskan, boleh coba lagi batch berikut.
    } else {
      pendingSellMints.delete(order.mint);
      if (fill.status === "filled") {
        awaitSell.add(order.mint);
      }
    }
  }
}

function pendingBuySlot(mint: string): number | undefined {
  for (const order of pending.values()) {
    if (order.side === "buy" && order.mint === mint) return order.slot;
  }
  return undefined;
}

function syncPositions(account: AccountMessage, slot: number): void {
  const seen = new Set<string>();
  for (const pos of account.positions) {
    seen.add(pos.mint);
    if (!positions.has(pos.mint)) {
      const tokens = Number(pos.token_amount);
      const cost = Number(pos.cost_lamports);
      const entryPrice = tokens > 0 && cost > 0 ? cost / tokens : 0;
      positions.set(pos.mint, {
        mint: pos.mint,
        tokenAmount: pos.token_amount,
        costLamports: pos.cost_lamports,
        entryPrice,
        entrySlot:
          buyFillSlot.get(pos.mint) ?? pendingBuySlot(pos.mint) ?? slot,
      });
      buyFillSlot.delete(pos.mint);
      awaitBuy.delete(pos.mint);
    }
  }
  for (const mint of [...positions.keys()]) {
    if (!seen.has(mint)) {
      positions.delete(mint);
      awaitSell.delete(mint);
      cooldownUntil.set(mint, slot + COOLDOWN_SLOTS);
      closedMints.add(mint);
    }
  }
}

function buySizeFor(
  coin: CoinState,
  desired: bigint,
  reservedBuyLamports: bigint,
): bigint | undefined {
  const available = cashLamports - CASH_BUFFER_LAMPORTS - reservedBuyLamports;
  if (available < ROUND_TRIP_FLOOR_LAMPORTS) return undefined;
  let size = desired;
  if (size > available) size = available;
  if (coin.realTokenReserves > 0n && coin.lastPrice > 0) {
    const capQuote = Math.floor(
      Number(coin.realTokenReserves) * (RESERVE_CAP_BPS / 10000) * coin.lastPrice,
    );
    if (capQuote > 0 && BigInt(capQuote) < size) size = BigInt(capQuote);
  }
  if (size < ROUND_TRIP_FLOOR_LAMPORTS) return undefined;
  return size;
}

function handleBatch(batch: BatchMessage): void {
  currentSlot = batch.slot;
  processFills(batch.fills);
  syncPositions(batch.account, batch.slot);
  cashLamports = BigInt(batch.account.cash_lamports);

  for (const ev of batch.events) {
    if (ev.event === "TradeEvent") {
      applyTrade(ev);
    } else if (ev.event === "CreateEvent") {
      const price = priceFromReserves(
        ev.virtual_quote_reserves,
        ev.virtual_sol_reserves,
        ev.virtual_token_reserves,
      );
      if (price > 0) {
        const coin = ensureCoin(ev.mint, price, ev.slot);
        coin.realTokenReserves = BigInt(ev.real_token_reserves);
      }
    } else if (ev.event === "CompleteEvent") {
      const coin = getCoin(ev.mint);
      if (coin !== undefined) coin.completed = true;
    }
  }
  for (const mark of batch.marks) {
    applyMark(mark);
  }

  const orders: Order[] = [];
  let reservedBuyLamports = 0n;
  for (const order of pending.values()) {
    if (order.side === "buy") reservedBuyLamports += order.quoteLamports;
  }

  const newClientId = (prefix: string): string => {
    const id = `${prefix}${nextClientId}`;
    nextClientId += 1;
    return id;
  };

  // ---- EXIT dulu: jual seluruh posisi yang memenuhi syarat ----
  for (const pos of [...positions.values()]) {
    if (orders.length >= MAX_ORDERS_PER_BATCH) break;
    if (pendingSellMints.has(pos.mint) || awaitSell.has(pos.mint)) continue;
    const coin = getCoin(pos.mint);
    if (coin === undefined || coin.lastPrice <= 0 || pos.entryPrice <= 0) continue;
    const ratio = coin.lastPrice / pos.entryPrice;
    const crossDown = coin.emaFast < coin.emaSlow;
    const stale = currentSlot - pos.entrySlot > STALE_SLOTS && ratio < STALE_RATIO;
    const shouldExit =
      coin.completed ||
      ratio >= TAKE_PROFIT_RATIO ||
      ratio <= STOP_LOSS_RATIO ||
      crossDown ||
      stale;
    if (!shouldExit) continue;
    const tokenAmount = BigInt(pos.tokenAmount);
    if (tokenAmount <= 0n) continue;
    const clientId = newClientId("s");
    orders.push({
      side: "sell",
      client_id: clientId,
      mint: pos.mint,
      token_amount: pos.tokenAmount,
      max_slippage_bps: SLIPPAGE_BPS,
    });
    pending.set(clientId, {
      clientId,
      mint: pos.mint,
      side: "sell",
      kind: "exit",
      quoteLamports: 0n,
      slot: batch.slot,
    });
    pendingSellMints.add(pos.mint);
  }

  // ---- ENTRY: tren C4 atau probe, selama slot posisi masih ada ----
  let openCount =
    positions.size + awaitBuy.size + pendingBuyMints.size;
  for (const coin of [...coins.values()]) {
    if (orders.length >= MAX_ORDERS_PER_BATCH) break;
    if (openCount >= MAX_OPEN_POSITIONS) break;
    if (coin.completed) continue;
    if (coin.lastPrice <= 0) continue;
    if (positions.has(coin.mint)) continue;
    if (awaitBuy.has(coin.mint)) continue;
    if (pendingBuyMints.has(coin.mint)) continue;
    const coolUntil = cooldownUntil.get(coin.mint);
    if (coolUntil !== undefined && currentSlot < coolUntil) continue;

    let desired: bigint | undefined;
    if (
      coin.trades >= MIN_TRADES_TREND &&
      coin.window.length >= FLOW_WINDOW &&
      coin.emaFast > coin.emaSlow * CROSS_MARGIN &&
      coin.lastPrice > coin.emaFast * PRICE_ABOVE_FAST &&
      coin.windowBuys / coin.window.length >= FLOW_MIN
    ) {
      desired = BUY_SIZE_LAMPORTS;
    } else if (
      coin.trades >= PROBE_MIN_TRADES &&
      coin.trades <= PROBE_MAX_TRADES &&
      !probed.has(coin.mint) &&
      coin.lastPrice >= coin.firstPrice * PROBE_RISE &&
      coin.trades > 0 &&
      coin.buys / coin.trades >= PROBE_BUY_SHARE &&
      closedMints.size < PROBE_MAX_CLOSED_MINTS
    ) {
      desired = PROBE_SIZE_LAMPORTS;
    }
    if (desired === undefined) continue;
    const size = buySizeFor(coin, desired, reservedBuyLamports);
    if (size === undefined) continue;
    const clientId = newClientId("b");
    orders.push({
      side: "buy",
      client_id: clientId,
      mint: coin.mint,
      quote_lamports: size.toString(),
      max_slippage_bps: SLIPPAGE_BPS,
    });
    pending.set(clientId, {
      clientId,
      mint: coin.mint,
      side: "buy",
      kind: desired === PROBE_SIZE_LAMPORTS ? "probe" : "trend",
      quoteLamports: size,
      slot: batch.slot,
    });
    pendingBuyMints.add(coin.mint);
    reservedBuyLamports += size;
    openCount += 1;
  }

  // ---- Prune koin lama tanpa posisi agar memori tetap terbatas ----
  for (const coin of [...coins.values()]) {
    if (positions.has(coin.mint)) continue;
    if (pendingBuyMints.has(coin.mint) || pendingSellMints.has(coin.mint)) continue;
    if (currentSlot - coin.lastTradeSlot > PRUNE_AFTER_SLOTS) {
      coins.delete(coin.mint);
    }
  }

  process.stdout.write(
    JSON.stringify({ type: "reply", seq: batch.seq, orders }) + "\n",
  );
}

function handleLine(line: string): void {
  let msg: HelloMessage | BatchMessage | DoneMessage;
  try {
    msg = JSON.parse(line) as HelloMessage | BatchMessage | DoneMessage;
  } catch {
    return;
  }
  if (msg.type === "hello") {
    cashLamports = BigInt(msg.capital.lamports);
    return;
  }
  if (msg.type === "batch") {
    handleBatch(msg);
    return;
  }
  if (msg.type === "done") {
    process.exit(0);
  }
}

let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let idx = buffer.indexOf("\n");
  while (idx >= 0) {
    const line = buffer.slice(0, idx).trim();
    buffer = buffer.slice(idx + 1);
    if (line.length > 0) handleLine(line);
    idx = buffer.indexOf("\n");
  }
});
