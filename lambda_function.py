import boto3
import datetime
import os
import uuid
import time
import pytz
import requests
from typing import Dict, List, Optional, Tuple
from decimal import Decimal


# ─── Configuration ──────────────────────────────────────────────────────────────
TAKE_PROFIT_PCT                  = Decimal('0.75')  # Sell when price rises this % above avg buy price
STOP_LOSS_PCT                    = Decimal('-0.4')  # Sell when price falls this % below avg buy price
SMA_SHORT_WINDOW                 = 2                # Bars for short-term SMA
SMA_LONG_WINDOW                  = 3                # Bars for long-term SMA
MAX_POSITION_ADDS                = 2                # Max times we can add to an existing position
ADD_TO_WINNER_THRESHOLD_PCT      = Decimal('0.3')   # Min gain % required before adding to position
TRADE_COOLDOWN_MINUTES           = 60               # Min minutes between trades on the same symbol
INTRADAY_BAR_RESOLUTION          = 'MINUTE_15'      # IG resolution: MINUTE, MINUTE_5, MINUTE_15, HOUR
INTRADAY_BAR_LIMIT               = 20               # Max bars to fetch per stock
MARKET_OPEN_BUFFER_MINS          = 15               # Buy / take-profit: skip this many minutes after open
MARKET_OPEN_CUT_LOSS_BUFFER_MINS = 120              # Stop-loss: wait this many minutes after open before cutting
MARKET_CLOSE_BUFFER_MINS         = 15               # Skip trading this many minutes before close
VOLUME_MULTIPLIER                = 1.2              # Volume must exceed avg by this factor to signal
MIN_ORDER_UNITS                  = Decimal('1')     # Minimum units (shares/contracts) per order
ALLOCATION_PCT                   = Decimal('0.10')  # % of cash to allocate per new position
SAST_TIMEZONE                    = pytz.timezone('Africa/Johannesburg')
# ───────────────────────────────────────────────────────────────────────────────


# ─── JSE Top 40 — IG EPIC codes ──────────────────────────────────────────────────
# Format: KA.D.{JSE_CODE}.DAILY.IP  (IG South Africa CFD epics)
# Verify/update these via IG API Companion: https://labs.ig.com/sample-apps/api-companion/index.html
# or call GET /markets?searchTerm={symbol} to look up correct epics for your account type.
JSE_TOP40_EPICS: Dict[str, str] = {
    'AGL':  'KA.D.AGL.DAILY.IP',   # Anglo American
    'BIL':  'KA.D.BIL.DAILY.IP',   # BHP Group
    'NPN':  'KA.D.NPN.DAILY.IP',   # Naspers
    'PRX':  'KA.D.PRX.DAILY.IP',   # Prosus
    'CFR':  'KA.D.CFR.DAILY.IP',   # Compagnie Financière Richemont
    'FSR':  'KA.D.FSR.DAILY.IP',   # FirstRand
    'SBK':  'KA.D.SBK.DAILY.IP',   # Standard Bank
    'ABG':  'KA.D.ABG.DAILY.IP',   # Absa Group
    'MTN':  'KA.D.MTN.DAILY.IP',   # MTN Group
    'SOL':  'KA.D.SOL.DAILY.IP',   # Sasol
    'SHP':  'KA.D.SHP.DAILY.IP',   # Shoprite Holdings
    'NED':  'KA.D.NED.DAILY.IP',   # Nedbank Group
    'VOD':  'KA.D.VOD.DAILY.IP',   # Vodacom Group
    'DSY':  'KA.D.DSY.DAILY.IP',   # Discovery
    'OMU':  'KA.D.OMU.DAILY.IP',   # Old Mutual
    'SLM':  'KA.D.SLM.DAILY.IP',   # Sanlam
    'CPI':  'KA.D.CPI.DAILY.IP',   # Capitec Bank
    'REM':  'KA.D.REM.DAILY.IP',   # Remgro
    'GRT':  'KA.D.GRT.DAILY.IP',   # Growthpoint Properties
    'INL':  'KA.D.INL.DAILY.IP',   # Investec
    'AMS':  'KA.D.AMS.DAILY.IP',   # Anglo American Platinum
    'IMP':  'KA.D.IMP.DAILY.IP',   # Impala Platinum
    'ANG':  'KA.D.ANG.DAILY.IP',   # AngloGold Ashanti
    'GFI':  'KA.D.GFI.DAILY.IP',   # Gold Fields
    'HAR':  'KA.D.HAR.DAILY.IP',   # Harmony Gold
    'TKG':  'KA.D.TKG.DAILY.IP',   # Telkom SA
    'SNH':  'KA.D.SNH.DAILY.IP',   # Steinhoff International
    'MRP':  'KA.D.MRP.DAILY.IP',   # Mr Price Group
    'TFG':  'KA.D.TFG.DAILY.IP',   # The Foschini Group
    'WHL':  'KA.D.WHL.DAILY.IP',   # Woolworths Holdings
    'PIK':  'KA.D.PIK.DAILY.IP',   # Pick n Pay
    'SPP':  'KA.D.SPP.DAILY.IP',   # SPAR Group
    'MCG':  'KA.D.MCG.DAILY.IP',   # MultiChoice Group
    'RNI':  'KA.D.RNI.DAILY.IP',   # Reinet Investments
    'BVT':  'KA.D.BVT.DAILY.IP',   # Bidvest Group
    'TBS':  'KA.D.TBS.DAILY.IP',   # Tiger Brands
    'AVI':  'KA.D.AVI.DAILY.IP',   # AVI
    'NHM':  'KA.D.NHM.DAILY.IP',   # Northam Platinum
    'EXX':  'KA.D.EXX.DAILY.IP',   # Exxaro Resources
    'SSW':  'KA.D.SSW.DAILY.IP',   # Sibanye Stillwater
}


def get_jse_stocks() -> List[Tuple[str, str]]:
    """Returns list of (symbol, epic) tuples for JSE Top 40."""
    return list(JSE_TOP40_EPICS.items())


# ─── IG API Client ────────────────────────────────────────────────────────────────

class IGClient:
    """
    Thin wrapper around the IG REST API.
    Handles authentication (CST + X-SECURITY-TOKEN) and session refresh.
    """

    def __init__(self, api_key: str, username: str, password: str, demo: bool = False):
        self.api_key         = api_key
        self.username        = username
        self.password        = password
        self.base_url        = (
            'https://demo-api.ig.com/gateway/deal'
            if demo else
            'https://api.ig.com/gateway/deal'
        )
        self.cst             = None
        self.security_token  = None
        self.account_id      = None
        self.session_expires = None

    def _base_headers(self) -> Dict:
        return {
            'Content-Type': 'application/json; charset=UTF-8',
            'Accept':       'application/json; charset=UTF-8',
            'X-IG-API-KEY': self.api_key,
        }

    def _auth_headers(self, version: str = '1') -> Dict:
        return {
            **self._base_headers(),
            'CST':              self.cst,
            'X-SECURITY-TOKEN': self.security_token,
            'Version':          version,
        }

    def login(self):
        """Create a new IG session and store auth tokens."""
        resp = requests.post(
            f'{self.base_url}/session',
            json={'identifier': self.username, 'password': self.password},
            headers={**self._base_headers(), 'Version': '2'},
        )
        resp.raise_for_status()
        data                 = resp.json()
        self.cst             = resp.headers['CST']
        self.security_token  = resp.headers['X-SECURITY-TOKEN']
        self.account_id      = data.get('currentAccountId')
        self.session_expires = datetime.datetime.now() + datetime.timedelta(hours=6)
        log('---', f'IG session created — account: {self.account_id}')

    def ensure_session(self):
        """Re-login if session is missing or about to expire."""
        if not self.cst or not self.session_expires or datetime.datetime.now() >= self.session_expires:
            self.login()

    def get(self, path: str, version: str = '1', params: Dict = None) -> Dict:
        self.ensure_session()
        resp = requests.get(
            f'{self.base_url}{path}',
            headers=self._auth_headers(version),
            params=params,
        )
        resp.raise_for_status()
        return resp.json()

    def post(self, path: str, body: Dict, version: str = '1') -> Dict:
        self.ensure_session()
        resp = requests.post(
            f'{self.base_url}{path}',
            json=body,
            headers=self._auth_headers(version),
        )
        resp.raise_for_status()
        return resp.json()

    def delete(self, path: str, body: Dict, version: str = '1') -> Dict:
        """IG uses DELETE with a body for closing positions."""
        self.ensure_session()
        resp = requests.post(
            f'{self.base_url}{path}',
            json=body,
            headers={**self._auth_headers(version), '_method': 'DELETE'},
        )
        resp.raise_for_status()
        return resp.json()

    # ── Account ───────────────────────────────────────────────────────────────

    def get_account_info(self) -> Dict:
        data = self.get('/accounts', version='1')
        for acc in data.get('accounts', []):
            if acc['accountId'] == self.account_id:
                return acc
        return {}

    def get_cash_balance(self) -> Decimal:
        info    = self.get_account_info()
        balance = info.get('balance', {})
        return Decimal(str(balance.get('available', '0')))

    # ── Live price ────────────────────────────────────────────────────────────

    def get_live_price(self, epic: str) -> Optional[Decimal]:
        """
        Fetch the current mid price for an epic from the IG market snapshot.
        Used for real-time P&L evaluation on held positions so we aren't
        comparing against a potentially stale 15-min bar close.
        Returns None on error so the caller can fall back to bar data.
        """
        try:
            data     = self.get(f'/markets/{epic}', version='3')
            snapshot = data.get('snapshot', {})
            bid      = snapshot.get('bid')
            offer    = snapshot.get('offer')
            if bid is not None and offer is not None:
                return Decimal(str((bid + offer) / 2))
            if bid is not None:
                return Decimal(str(bid))
        except Exception:
            pass
        return None

    # ── Prices / bars ─────────────────────────────────────────────────────────

    def get_prices(self, epic: str, resolution: str, num_points: int) -> List[Dict]:
        """
        Fetch historical price bars for an epic.
        Returns list of dicts with keys: c, o, h, l, v, t
        Uses mid prices: (bid + ask) / 2
        """
        try:
            data   = self.get(
                f'/prices/{epic}',
                version='3',
                params={'resolution': resolution, 'max': num_points + 1, 'pageSize': 0},
            )
            prices = data.get('prices', [])
            if not prices:
                return []
            prices = prices[:-1]  # Drop last (potentially incomplete) bar
            bars   = []
            for p in prices:
                def mid(key):
                    bid = p.get(key, {}).get('bid') or 0
                    ask = p.get(key, {}).get('ask') or 0
                    if bid and ask:
                        return Decimal(str((bid + ask) / 2))
                    return Decimal(str(bid or ask or 0))
                bars.append({
                    'o': mid('openPrice'),
                    'h': mid('highPrice'),
                    'l': mid('lowPrice'),
                    'c': mid('closePrice'),
                    'v': Decimal(str(p.get('lastTradedVolume') or 0)),
                    't': p.get('snapshotTime', ''),
                })
            return bars
        except Exception:
            return []

    # ── Positions ─────────────────────────────────────────────────────────────

    def list_positions(self) -> List[Dict]:
        """
        Returns open positions as list of dicts:
          { epic, symbol, deal_id, size, avg_price, direction }
        """
        data   = self.get('/positions/otc', version='2')
        result = []
        for p in data.get('positions', []):
            pos    = p.get('position', {})
            market = p.get('market', {})
            result.append({
                'epic':      market.get('epic', ''),
                'symbol':    market.get('instrumentName', ''),
                'deal_id':   pos.get('dealId', ''),
                'size':      Decimal(str(pos.get('size', 0))),
                'avg_price': Decimal(str(pos.get('openLevel', 0))),
                'direction': pos.get('direction', ''),  # BUY or SELL
            })
        return result

    # ── Orders ────────────────────────────────────────────────────────────────

    def open_position(self, epic: str, direction: str, size: Decimal,
                      currency: str = 'ZAR') -> Optional[Dict]:
        """Open a new CFD position."""
        body = {
            'epic':           epic,
            'expiry':         '-',
            'direction':      direction,
            'size':           str(size),
            'orderType':      'MARKET',
            'timeInForce':    'EXECUTE_AND_ELIMINATE',
            'guaranteedStop': False,
            'forceOpen':      True,
            'currencyCode':   currency,
        }
        return self.post('/positions/otc', body, version='2')

    def close_position(self, deal_id: str, direction: str, size: Decimal) -> Optional[Dict]:
        """Close an existing CFD position by deal ID."""
        close_dir = 'SELL' if direction == 'BUY' else 'BUY'
        body = {
            'dealId':      deal_id,
            'direction':   close_dir,
            'size':        str(size),
            'orderType':   'MARKET',
            'timeInForce': 'EXECUTE_AND_ELIMINATE',
        }
        return self.delete('/positions/otc', body, version='1')


# ─── Helpers ──────────────────────────────────────────────────────────────────────

def log(symbol: str, msg: str):
    prefix = f'[{symbol}]' if symbol else '[---]'
    print(f'{prefix} {msg}')


def now_sast() -> datetime.datetime:
    return datetime.datetime.now(SAST_TIMEZONE)


def minutes_since_open() -> float:
    """Minutes elapsed since JSE market open (09:00 SAST)."""
    now   = now_sast()
    today = now.date()
    open_ = SAST_TIMEZONE.localize(datetime.datetime(today.year, today.month, today.day, 9, 0))
    return (now - open_).total_seconds() / 60


def is_within_safe_trading_window() -> bool:
    """JSE trading hours: 09:00–17:00 SAST with configurable open/close buffers."""
    now    = now_sast()
    today  = now.date()
    open_  = SAST_TIMEZONE.localize(datetime.datetime(today.year, today.month, today.day, 9, 0))
    close_ = SAST_TIMEZONE.localize(datetime.datetime(today.year, today.month, today.day, 17, 0))
    safe_start = open_  + datetime.timedelta(minutes=MARKET_OPEN_BUFFER_MINS)
    safe_end   = close_ - datetime.timedelta(minutes=MARKET_CLOSE_BUFFER_MINS)
    in_window  = safe_start <= now <= safe_end
    if not in_window:
        log('---', f'Outside JSE trading window. Now: {now.strftime("%H:%M")} SAST | Window: {safe_start.strftime("%H:%M")}–{safe_end.strftime("%H:%M")} SAST')
    return in_window


def is_on_cooldown(symbol: str, last_trade_records: Dict) -> bool:
    record = last_trade_records.get(symbol)
    if not record:
        return False
    try:
        elapsed = (datetime.datetime.now() - datetime.datetime.fromisoformat(record['timestamp'])).total_seconds() / 60
        if elapsed < TRADE_COOLDOWN_MINUTES:
            log(symbol, f'Cooldown active — {elapsed:.0f}/{TRADE_COOLDOWN_MINUTES} min elapsed since last {record.get("trade_type", "?")}')
            return True
    except Exception:
        pass
    return False


def format_pl(pct: Decimal, cost_basis: Decimal, current_price: Decimal, units: Decimal) -> str:
    """Format a human-readable P&L string for log output."""
    unrealized_rand = (current_price - cost_basis) * units
    direction       = '▲' if pct >= 0 else '▼'
    sign            = '+' if unrealized_rand >= 0 else ''
    return (
        f'P&L: {direction}{abs(pct):.2f}% | '
        f'avg cost R{cost_basis:.2f} → live R{current_price:.2f} | '
        f'unrealized {sign}R{unrealized_rand:.2f} on {units} units'
    )


# ─── Data fetching ────────────────────────────────────────────────────────────────

def fetch_all_stocks(
    ig: IGClient,
    held_epics: set,
) -> List[Tuple[str, str, Decimal, List[Dict]]]:
    """
    Fetch bars for all JSE Top 40 stocks.
    Returns list of (symbol, epic, avg_vol, bars) sorted by avg volume descending.
    Held positions are always included (avg_vol=0) so stop-loss/take-profit can fire.
    """
    results = []
    stocks  = get_jse_stocks()
    log('---', f'Fetching {INTRADAY_BAR_RESOLUTION} bars for {len(stocks)} JSE stocks...')

    for symbol, epic in stocks:
        bars = []
        for attempt in range(3):
            try:
                bars = ig.get_prices(epic, INTRADAY_BAR_RESOLUTION, INTRADAY_BAR_LIMIT)
                break
            except Exception as e:
                if attempt < 2:
                    wait = 2 ** attempt
                    log(symbol, f'Rate limited or error — retrying in {wait}s: {e}')
                    time.sleep(wait)
                else:
                    log(symbol, f'Fetch failed: {e}')

        if len(bars) < SMA_LONG_WINDOW:
            if epic in held_epics:
                log(symbol, f'Sparse data ({len(bars)} bars) but position held — including for sell evaluation only')
                results.append((symbol, epic, Decimal('0'), bars))
            else:
                log(symbol, f'Skipped — only {len(bars)} bars (need {SMA_LONG_WINDOW})')
            continue

        avg_vol = Decimal(str(sum(float(b['v']) for b in bars) / len(bars)))
        results.append((symbol, epic, avg_vol, bars))
        time.sleep(0.3)  # Respect IG rate limits (300ms between calls)

    results.sort(key=lambda x: x[2], reverse=True)
    log('---', f'Fetch complete. {len(results)} stocks included. Top 5 by avg volume:')
    for sym, _, vol, _ in results[:5]:
        if vol > 0:
            log(sym, f'Avg volume: {vol:,.0f}')
    return results


# ─── Signal logic ──────────────────────────────────────────────────────────────────

def _mean(values: List[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def compute_signals(bars: List[Dict]) -> Dict:
    """
    Compute trading signals from a list of bar dicts (keys: c, o, h, l, v, t).
    Pure Python — no pandas required.
    """
    if not bars:
        return {
            'latest_price':  Decimal('0'),
            'avg_volume':    Decimal('0'),
            'latest_volume': Decimal('0'),
            'short_sma':     0.0,
            'long_sma':      0.0,
            'volume_ok':     False,
            'sma_bullish':   False,
            'bullish':       False,
            'sparse':        True,
        }

    latest_price = bars[-1]['c']

    if len(bars) < SMA_LONG_WINDOW:
        return {
            'latest_price':  latest_price,
            'avg_volume':    Decimal('0'),
            'latest_volume': Decimal('0'),
            'short_sma':     0.0,
            'long_sma':      0.0,
            'volume_ok':     False,
            'sma_bullish':   False,
            'bullish':       False,
            'sparse':        True,
        }

    closes        = [float(b['c']) for b in bars]
    volumes       = [float(b['v']) for b in bars]
    avg_volume    = _mean(volumes)
    latest_volume = volumes[-1]
    short_sma     = _mean(closes[-SMA_SHORT_WINDOW:])
    long_sma      = _mean(closes[-SMA_LONG_WINDOW:])
    volume_ok     = latest_volume > avg_volume * float(VOLUME_MULTIPLIER)
    sma_bullish   = short_sma > long_sma

    return {
        'latest_price':  latest_price,
        'avg_volume':    Decimal(str(avg_volume)),
        'latest_volume': Decimal(str(latest_volume)),
        'short_sma':     short_sma,
        'long_sma':      long_sma,
        'volume_ok':     volume_ok,
        'sma_bullish':   sma_bullish,
        'bullish':       volume_ok and sma_bullish,
        'sparse':        False,
    }


def make_decision(
    symbol: str,
    signals: Dict,
    cash_balance: Decimal,
    units_owned: Decimal,
    avg_buy_price: Decimal,
    add_count: int,
    live_price: Optional[Decimal] = None,
) -> Tuple[str, Decimal, str]:
    """
    Returns (decision, quantity, reason).
    - BUY:  quantity is number of whole units (shares/contracts)
    - SELL: quantity is number of units to close
    - HOLD: quantity is 0

    For held positions, live_price (fetched from IG's market snapshot endpoint)
    is used for P&L evaluation so take-profit and stop-loss react to the actual
    current mid price rather than the potentially stale last 15-min bar close.
    Falls back to last bar close if live_price is unavailable.

    Take-profit fires immediately on price alone — no volume required.
    Stop-loss requires volume confirmation AND waits MARKET_OPEN_CUT_LOSS_BUFFER_MINS
    after open to avoid panic-selling on opening-bell noise.
    Buy logic is skipped entirely when bars are sparse.
    """
    bar_price = signals['latest_price']

    # ── SELL path ─────────────────────────────────────────────────────────────
    if units_owned > 0:
        if avg_buy_price <= 0:
            return 'HOLD', Decimal('0'), \
                f'Holding {units_owned} units but avg_buy_price unavailable — cannot evaluate take-profit/stop-loss'

        # Use live mid price for P&L; fall back to bar close if unavailable.
        # This prevents stale 15-min bar closes from masking a triggered take-profit.
        price        = live_price if live_price is not None else bar_price
        price_source = 'live mid' if live_price is not None else 'bar-close (live unavailable)'

        pct    = ((price - avg_buy_price) / avg_buy_price) * 100
        pl_str = format_pl(pct, avg_buy_price, price, units_owned)

        # Take-profit: fires on price alone — no volume or bar-count requirement
        if pct >= TAKE_PROFIT_PCT:
            return 'SELL', units_owned, (
                f'Take profit at +{pct:.2f}% using {price_source} price | {pl_str}'
            )

        # Stop-loss: requires volume confirmation AND sufficient time since open
        if pct <= STOP_LOSS_PCT:
            mins_open = minutes_since_open()
            if mins_open < MARKET_OPEN_CUT_LOSS_BUFFER_MINS:
                return 'HOLD', Decimal('0'), (
                    f'Stop-loss threshold met ({pct:.2f}%) but only {mins_open:.0f}/{MARKET_OPEN_CUT_LOSS_BUFFER_MINS} min '
                    f'since open — waiting for opening noise to settle | {pl_str}'
                )
            if signals.get('sparse'):
                return 'HOLD', Decimal('0'), (
                    f'Stop-loss threshold met ({pct:.2f}%) but sparse bar data — '
                    f'waiting for volume confirmation | {pl_str}'
                )
            if not signals['volume_ok']:
                vol_str = (
                    f"{float(signals['latest_volume']):.0f} "
                    f"({float(signals['latest_volume']) / float(signals['avg_volume']):.2f}x avg)"
                )
                return 'HOLD', Decimal('0'), (
                    f'Stop-loss threshold met ({pct:.2f}%) but volume too low ({vol_str}) — '
                    f'waiting for volume confirmation | {pl_str}'
                )
            return 'SELL', units_owned, (
                f'Stop loss at {pct:.2f}% with volume confirmation using {price_source} price | {pl_str}'
            )

        # Neither exit threshold met — explicitly hold before evaluating add-to-winner,
        # so a bearish SMA doesn't produce a misleading "No signal" log on a held position.
        if not signals['bullish']:
            reasons = []
            if not signals.get('sparse'):
                if not signals['volume_ok']:
                    reasons.append(
                        f"volume {float(signals['latest_volume']):.0f} "
                        f"({float(signals['latest_volume']) / float(signals['avg_volume']):.2f}x avg)"
                    )
                if not signals['sma_bullish']:
                    reasons.append(f"SMA{SMA_SHORT_WINDOW} {signals['short_sma']:.2f} vs SMA{SMA_LONG_WINDOW} {signals['long_sma']:.2f}")
            condition_str = f" — conditions not met to add: {', '.join(reasons)}" if reasons else ''
            return 'HOLD', Decimal('0'), (
                f'Holding {units_owned} units at {pct:.2f}%{condition_str} | {pl_str}'
            )

    # ── BUY / ADD — only reachable when units_owned == 0 or both signals are bullish ──
    # For buy decisions we always use the bar price (live price is for exit evaluation only)
    price = bar_price

    if signals.get('sparse'):
        return 'HOLD', Decimal('0'), 'Sparse bar data — sell thresholds not met, skipping buy evaluation'

    vol_str = (
        f"vol {float(signals['latest_volume']):.0f} "
        f"({float(signals['latest_volume']) / float(signals['avg_volume']):.2f}x avg)"
    )
    sma_str = f"SMA{SMA_SHORT_WINDOW} {signals['short_sma']:.2f} vs SMA{SMA_LONG_WINDOW} {signals['long_sma']:.2f}"

    if not signals['bullish']:
        reasons = []
        if not signals['volume_ok']:
            reasons.append(f'volume too low ({vol_str})')
        if not signals['sma_bullish']:
            reasons.append(f'SMA not bullish ({sma_str})')
        return 'HOLD', Decimal('0'), f"No signal — {', '.join(reasons)}"

    # Signals are bullish — check whether to open or add
    if units_owned == 0:
        units, reason = _size_order(cash_balance, price)
        if units:
            return 'BUY', units, f'New position. {vol_str}, {sma_str}. {reason}'
        return 'HOLD', Decimal('0'), reason

    # Add to winner
    pct    = ((price - avg_buy_price) / avg_buy_price) * 100
    pl_str = format_pl(pct, avg_buy_price, price, units_owned)

    if add_count >= MAX_POSITION_ADDS:
        return 'HOLD', Decimal('0'), f'Max adds reached ({add_count}/{MAX_POSITION_ADDS}) — holding | {pl_str}'
    if pct < ADD_TO_WINNER_THRESHOLD_PCT:
        return 'HOLD', Decimal('0'), f'Position up only {pct:.2f}% — need +{ADD_TO_WINNER_THRESHOLD_PCT}% to add | {pl_str}'

    units, reason = _size_order(cash_balance, price)
    if units:
        return 'BUY', units, f'Adding to winner (add #{add_count+1}, up {pct:.2f}%). {vol_str}. {reason} | {pl_str}'
    return 'HOLD', Decimal('0'), reason


def _size_order(cash_balance: Decimal, price: Decimal) -> Tuple[Optional[Decimal], str]:
    """
    Calculate whole-unit order size based on ALLOCATION_PCT of available cash.
    IG requires integer unit sizes for most instruments.
    """
    if price <= 0:
        return None, 'Price is zero — cannot size order'
    notional = (cash_balance * ALLOCATION_PCT).quantize(Decimal('0.01'))
    units    = (notional / price).to_integral_value()
    if units < MIN_ORDER_UNITS:
        return None, f'Insufficient cash (R{cash_balance:.2f}) — only {units} units at R{price:.2f}/unit'
    total_cost = units * price
    return units, f'Order: {units} units @ ~R{price:.2f} = R{total_cost:.2f}'


# ─── Trade execution ───────────────────────────────────────────────────────────────

def execute_trade(
    ig: IGClient,
    symbol: str,
    epic: str,
    units: Decimal,
    decision: str,
    deal_id: str = None,
    open_direction: str = 'BUY',
) -> Optional[Dict]:
    """
    Execute a BUY (open) or SELL (close) order via IG API.
    Returns a result dict or None on failure.
    """
    try:
        if decision == 'BUY':
            result = ig.open_position(epic, 'BUY', units, currency='ZAR')
            log(symbol, f'BUY order submitted — {units} units of {epic}')
        else:
            if not deal_id:
                log(symbol, 'SELL failed — no deal_id provided for position close')
                return None
            result = ig.close_position(deal_id, open_direction, units)
            log(symbol, f'SELL (close) order submitted — {units} units of {epic}')

        return {
            'deal_reference': result.get('dealReference', ''),
            'status':         result.get('status', 'UNKNOWN'),
        }
    except Exception as e:
        log(symbol, f'Order error: {e}')
        return None


# ─── DynamoDB helpers ──────────────────────────────────────────────────────────────

def db_get(table, key: str, field: str = None):
    resp = table.get_item(Key={'id': key})
    item = resp.get('Item')
    if item is None:
        return None
    return item.get(field) if field else item


def db_put(table, item: Dict):
    table.put_item(Item=item)


# ─── Lambda entry point ────────────────────────────────────────────────────────────

def lambda_handler(event, context):

    # ── Setup ─────────────────────────────────────────────────────────────────
    dynamodb        = boto3.resource('dynamodb')
    trades_table    = dynamodb.Table(os.environ.get('DYNAMODB_TRADES_TABLE',    'JSETradesTable'))
    portfolio_table = dynamodb.Table(os.environ.get('DYNAMODB_PORTFOLIO_TABLE', 'JSEPortfolioTable'))

    ig = IGClient(
        api_key  = os.environ['IG_API_KEY'],
        username = os.environ['IG_USERNAME'],
        password = os.environ['IG_PASSWORD'],
        demo     = os.environ.get('IG_DEMO', 'true').lower() == 'true',
    )
    ig.login()

    # ── Market window guard ───────────────────────────────────────────────────
    if not is_within_safe_trading_window():
        return {'statusCode': 200, 'body': 'Outside JSE safe trading window'}

    # ── Account checks ────────────────────────────────────────────────────────
    cash_balance = ig.get_cash_balance()
    log('---', f'IG account cash available: R{cash_balance:.2f}')

    if cash_balance <= 0:
        msg = 'Zero or negative cash balance — no trades will be executed'
        log('---', msg)
        return {'statusCode': 200, 'body': msg}

    # ── Sync open positions from IG ───────────────────────────────────────────
    now_iso      = datetime.datetime.now().isoformat()
    ig_positions = ig.list_positions()
    positions: Dict[str, Dict] = {}  # keyed by epic

    for p in ig_positions:
        positions[p['epic']] = {
            'symbol':    p['symbol'],
            'deal_id':   p['deal_id'],
            'units':     p['size'],
            'avg_price': p['avg_price'],
            'direction': p['direction'],
        }

    held_epics = set(positions.keys())
    log('---', f"Open positions: {[p['symbol'] for p in ig_positions] or 'none'}")

    # ── Portfolio P&L snapshot for all held positions ─────────────────────────
    if positions:
        log('---', '── Portfolio snapshot ──────────────────────────────────')
        for epic, pos in positions.items():
            symbol = pos['symbol']
            live   = ig.get_live_price(epic)
            if live and pos['avg_price'] > 0:
                pct    = ((live - pos['avg_price']) / pos['avg_price']) * 100
                pl_str = format_pl(pct, pos['avg_price'], live, pos['units'])
                log(symbol, pl_str)
            else:
                log(symbol, f"Holding {pos['units']} units @ avg R{pos['avg_price']:.2f} — live price unavailable")
        log('---', '────────────────────────────────────────────────────────')

    db_put(portfolio_table, {'id': 'cash_balance', 'amount': cash_balance, 'last_updated': now_iso})
    for epic, pos in positions.items():
        db_put(portfolio_table, {
            'id':           f'holding_{epic}',
            'epic':         epic,
            'symbol':       pos['symbol'],
            'quantity':     pos['units'],
            'avg_price':    pos['avg_price'],
            'direction':    pos['direction'],
            'last_updated': now_iso,
        })

    # ── Fetch market data ─────────────────────────────────────────────────────
    ranked_stocks = fetch_all_stocks(ig, held_epics)
    log('---', f'Processing {len(ranked_stocks)} stocks')

    # ── Load per-symbol state from DynamoDB ───────────────────────────────────
    add_counts:         Dict[str, int]  = {}
    last_trade_records: Dict[str, Dict] = {}

    for symbol, epic, _, _ in ranked_stocks:
        item = db_get(portfolio_table, f'add_count_{epic}')
        if item:
            add_counts[epic] = int(item.get('count', 0))
        item = db_get(portfolio_table, f'last_trade_{epic}')
        if item:
            last_trade_records[symbol] = {
                'timestamp':  item.get('timestamp', ''),
                'trade_type': item.get('trade_type', ''),
            }

    # ── Trading loop ──────────────────────────────────────────────────────────
    trade_results = []

    for symbol, epic, _, bars in ranked_stocks:

        if is_on_cooldown(symbol, last_trade_records):
            continue

        pos           = positions.get(epic, {})
        units_owned   = pos.get('units',     Decimal('0'))
        avg_buy_price = pos.get('avg_price', Decimal('0'))
        deal_id       = pos.get('deal_id',   None)
        open_dir      = pos.get('direction', 'BUY')
        add_count     = add_counts.get(epic, 0)

        # Fetch live mid price for held positions so exit thresholds use
        # current market price rather than a stale 15-min bar close.
        live_price = ig.get_live_price(epic) if units_owned > 0 else None
        if units_owned > 0:
            source = f'R{live_price:.2f} (live mid)' if live_price else 'unavailable — will use bar close'
            log(symbol, f'Live price: {source}')

        signals  = compute_signals(bars)
        decision, quantity, reason = make_decision(
            symbol, signals, cash_balance, units_owned, avg_buy_price, add_count,
            live_price=live_price,
        )
        log(symbol, f'{decision} — {reason}')

        if decision == 'HOLD':
            continue

        order_result = execute_trade(ig, symbol, epic, quantity, decision, deal_id, open_dir)

        if not order_result:
            log(symbol, 'Order failed — skipping state update')
            continue

        # For sells, prefer live price in the trade record for accuracy
        record_price = live_price if (decision == 'SELL' and live_price is not None) else signals['latest_price']
        total_value  = quantity * record_price
        current_ts   = datetime.datetime.now().isoformat()

        db_put(trades_table, {
            'trade_id':        str(uuid.uuid4()),
            'timestamp':       current_ts,
            'stock_symbol':    symbol,
            'epic':            epic,
            'trade_type':      decision,
            'quantity':        quantity,
            'price_per_unit':  record_price,
            'total_value':     total_value,
            'volume':          signals['latest_volume'],
            'avg_volume':      signals['avg_volume'],
            'decision_reason': reason,
            'deal_reference':  order_result['deal_reference'],
            'order_status':    order_result['status'],
            'currency':        'ZAR',
        })

        last_trade_records[symbol] = {'timestamp': current_ts, 'trade_type': decision}
        db_put(portfolio_table, {
            'id':          f'last_trade_{epic}',
            'epic':        epic,
            'symbol':      symbol,
            'timestamp':   current_ts,
            'trade_type':  decision,
        })

        if decision == 'BUY':
            cash_balance    -= total_value
            new_count        = add_count + 1
            add_counts[epic] = new_count
            db_put(portfolio_table, {'id': f'add_count_{epic}', 'epic': epic,
                                     'count': new_count, 'last_updated': current_ts})
            trade_results.append(f'BUY {quantity} {symbol} @ R{record_price:.2f}')
        else:
            add_counts[epic] = 0
            db_put(portfolio_table, {'id': f'add_count_{epic}', 'epic': epic,
                                     'count': 0, 'last_updated': current_ts})
            trade_results.append(f'SELL {quantity} {symbol} @ R{record_price:.2f}')

        time.sleep(0.5)

    # ── Final portfolio sync ──────────────────────────────────────────────────
    final_cash      = ig.get_cash_balance()
    final_positions = ig.list_positions()
    final_ts        = datetime.datetime.now().isoformat()

    db_put(portfolio_table, {'id': 'cash_balance', 'amount': final_cash, 'last_updated': final_ts})
    for p in final_positions:
        live  = ig.get_live_price(p['epic'])
        entry = {
            'id':           f'holding_{p["epic"]}',
            'epic':         p['epic'],
            'symbol':       p['symbol'],
            'quantity':     p['units'],
            'avg_price':    p['avg_price'],
            'direction':    p['direction'],
            'last_updated': final_ts,
        }
        if live:
            entry['current_price']   = live
            entry['market_value']    = live * p['units']
            entry['unrealized_pl']   = (live - p['avg_price']) * p['units']
            entry['unrealized_plpc'] = (
                ((live - p['avg_price']) / p['avg_price']) * 100
                if p['avg_price'] > 0 else Decimal('0')
            )
        db_put(portfolio_table, entry)

    summary = f"Stocks analyzed: {len(ranked_stocks)} | Trades: {', '.join(trade_results) or 'None'}"
    log('---', summary)
    return {'statusCode': 200, 'body': summary}