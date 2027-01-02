
# PKBrokers

[![MADE-IN-INDIA][MADE-IN-INDIA-badge]][MADE-IN-INDIA] [![GitHub release (latest by date)][GitHub release (latest by date)-badge]][GitHub release (latest by date)] [![Downloads][Downloads-badge]][Downloads] ![latest download][Latest-Downloads-badge] [![Docker Pulls][Docker Pulls-badge]][Docker Status]

| Platforms | [![Windows][Windows-badge]][Windows] | [![Linux(x64)][Linux-badge_x64]][Linux_x64] [![Linux(arm64)][Linux-badge_arm64]][Linux_arm64] | [![Mac OS(x64)][Mac OS-badge_x64]][Mac OS_x64] [![Mac OS(arm64)][Mac OS-badge_arm64]][Mac OS_arm64] | [![Docker Status][Docker Status-badge]][Docker Status] |
| :-------------: | :-----------------: | :-----------------: | :-----------------: | :-----------------: |
| Package / Docs | [![Documentation][Documentation-badge]][Documentation] [![OpenSSF Best Practices][OpenSSF-Badge]][OpenSSF-pkbrokers] | [![PyPI][pypi-badge]][pypi] | [![is wheel][wheel-badge]][pypi] | ![github license][github-license] |
| Tests/Code-Quality | [![CodeFactor][Codefactor-badge]][Codefactor] | [![Coverage Status][Coverage-Status-badge]][Coverage-Status] | [![codecov][codecov-badge]][codecov] | [![After Market][After Market-badge]][After Market] |

---

## Table of Contents

- [What is PKBrokers?](#what-is-pkbrokers)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Architecture Overview](#architecture-overview)
- [Core Modules](#core-modules)
  - [In-Memory Candle Store](#1-in-memory-candle-store)
  - [Data Manager](#2-data-manager)
  - [Kite Instruments](#3-kite-instruments)
  - [Tick Watcher](#4-tick-watcher)
  - [Local Candle Database](#5-local-candle-database)
  - [Telegram Bots](#6-telegram-bots)
  - [Authentication](#7-authentication)
  - [GitHub Actions Workflows](#8-github-actions-workflows)
  - [PKL Generator Script](#9-pkl-generator-script)
- [API Reference](#api-reference)
- [Environment Variables](#environment-variables)
- [Contributing](#contributing)
- [Related Projects](#related-projects)

---

## What is PKBrokers?

**PKBrokers** is a high-performance Python library for connecting to stock brokers (primarily Zerodha's Kite Connect) to fetch real-time market data, instruments, and ticks. Key features include:

- 🚀 **High-Performance Candle Store** - O(1) access to OHLCV candles across 10 timeframes
- 📊 **Real-Time Tick Processing** - WebSocket-based tick aggregation
- 💾 **Multi-Source Data Management** - SQLite, Turso, pickle files, and Kite API
- 🤖 **Telegram Bot Integration** - Distribute tick data via Telegram
- 🔐 **Automated Authentication** - TOTP-based Kite login
- 📦 **24/7 Data Availability** - GitHub-based data persistence

This library is part of the [PKScreener](https://github.com/pkjmesra/PKScreener) ecosystem.

### Role in the PKScreener ecosystem

PKBrokers is independently installable, but it is also one part of the data stack used by PKScreener:

```text
PKScreener scanners
       |
       +-- PKDevTools.PKDataProvider -- optional live candles from PKBrokers
       |                                  or local/remote cached candles
       +-- PKNSETools ------------------ NSE data and instrument helpers
       |
       +-- PKBrokers ------------------- Kite auth, instruments, ticks,
                                          candle aggregation and storage
```

PKBrokers directly uses **PKDevTools** for shared logging, environment/secrets, date utilities, caching, multiprocessing, and GitHub operations. It uses **PKNSETools** for NSE stock-data helpers when working with instruments. PKScreener consumes the broker's real-time provider through PKDevTools and also depends on PKBrokers for the standalone `pkkite` application. Kite account credentials are only needed for the corresponding broker operations; the repository's scheduled GitHub workflows additionally require repository secrets.

---

## Installation

### From PyPI

```bash
pip install pkbrokers
```

### From Source

```bash
git clone https://github.com/pkjmesra/pkbrokers.git
cd pkbrokers
pip install -r requirements.txt
pip install -e .
```

### Requirements

- Python 3.12 is the development and release-workflow target
- Zerodha Kite Connect account (for real-time data)
- See `requirements.txt` for dependencies

---

## Quick Start

### High-Performance Data Provider

```python
from pkbrokers.kite import get_candle_store, HighPerformanceDataProvider

# Get singleton candle store
store = get_candle_store()

# Or use high-level data provider
provider = HighPerformanceDataProvider()

# Get 5-minute candles for any stock
df = provider.get_stock_data("RELIANCE", interval="5m", count=50)

# Get current day's OHLCV
ohlcv = provider.get_current_ohlcv("TCS")
print(f"Open: {ohlcv['open']}, High: {ohlcv['high']}, Low: {ohlcv['low']}, Close: {ohlcv['close']}")
```

### Data Manager (Multi-Source)

```python
from pkbrokers.kite.datamanager import InstrumentDataManager

# Initialize manager
manager = InstrumentDataManager()

# Execute data synchronization
success = manager.execute()

if success:
    # Access stock data
    reliance = manager.pickle_data["RELIANCE"]
    df = pd.DataFrame(
        data=reliance['data'],
        columns=reliance['columns'],
        index=reliance['index']
    )
    print(f"Shape: {df.shape}")
```

### Kite Authentication

```python
from pkbrokers.kite.examples.externals import kite_auth

# Authenticate and get access token
# Requires KUSER, KPWD, KTOTP environment variables
kite_auth()

# Token is now available as KTOKEN
from PKDevTools.classes.Environment import PKEnvironment
token = PKEnvironment().KTOKEN
```

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            PKBrokers Architecture                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────┐         │
│  │                     Application Layer                          │         │
│  │            PKScreener | Custom Applications                    │         │
│  └─────────────────────────────┬──────────────────────────────────┘         │
│                                │                                            │
│  ┌─────────────────────────────▼──────────────────────────────────┐         │
│  │                      Data Provider API                         │         │
│  │   HighPerformanceDataProvider | InstrumentDataManager          │         │
│  └─────────────────────────────┬──────────────────────────────────┘         │
│                                │                                            │
│       ┌────────────────────────┼────────────────────────┐                   │
│       │                        │                        │                   │
│  ┌────▼────┐           ┌───────▼───────┐        ┌───────▼───────┐           │
│  │InMemory │           │  Local SQLite │        │ Remote Data   │           │
│  │Candle   │           │  Database     │        │ (GitHub/Turso)│           │
│  │Store    │           │               │        │               │           │
│  └────┬────┘           └───────────────┘        └───────────────┘           │
│       │                                                                     │
│  ┌────▼──────────────────────────────────────────────────────────-┐         │
│  │                    Tick Processing Layer                       │         │
│  │   KiteTokenWatcher | CandleAggregator | TickProcessor          │         │
│  └────────────────────────────┬───────────────────────────────────┘         │
│                               │                                             │
│  ┌────────────────────────────▼───────────────────────────────────┐         │
│  │                     WebSocket Layer                            │         │
│  │          ZerodhaWebSocketClient | KiteTicker                   │         │
│  └────────────────────────────┬───────────────────────────────────┘         │
│                               │                                             │
│  ┌────────────────────────────▼───────────────────────────────────┐         │
│  │                  Kite Connect API / Authentication             │         │
│  │            Authenticator | KiteInstruments                     │         │
│  └────────────────────────────────────────────────────────────────┘         │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────┐         │
│  │                      Bot Layer (Telegram)                      │         │
│  │         PKTickBot | Orchestrator | Consumer                    │         │
│  └────────────────────────────────────────────────────────────────┘         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```
See more details on [Architecture](https://github.com/pkjmesra/PKBrokers/blob/main/docs/ARCHITECTURE.md)
---

## Core Modules

### 1. In-Memory Candle Store

High-performance, in-memory OHLCV storage with O(1) access to all timeframes.

```python
from pkbrokers.kite.inMemoryCandleStore import InMemoryCandleStore, get_candle_store

# Get singleton instance
store = get_candle_store()

# Process incoming tick
store.process_tick({
    'instrument_token': 256265,
    'last_price': 21500.50,
    'volume': 1000000,
    'timestamp': datetime.now()
})

# Get completed candles
candles = store.get_candles(
    instrument_token=256265,
    interval='5m',
    count=50
)

# Get current forming candle
current = store.get_current_candle(
    instrument_token=256265,
    interval='5m'
)

# Export to ticks.json
store.save_ticks_json("/path/to/ticks.json")

# Get statistics
stats = store.get_stats()
print(f"Instruments: {stats['instrument_count']}")
print(f"Ticks processed: {stats['ticks_processed']}")
```

#### Supported Timeframes

| Interval | Description | Max Candles Stored |
|----------|-------------|-------------------|
| `1m` | 1 minute | 375 (full day) |
| `2m` | 2 minutes | 188 |
| `3m` | 3 minutes | 125 |
| `4m` | 4 minutes | 94 |
| `5m` | 5 minutes | 75 |
| `10m` | 10 minutes | 38 |
| `15m` | 15 minutes | 25 |
| `30m` | 30 minutes | 13 |
| `60m` | 60 minutes | 7 |
| `day` | Daily | 1 |

#### Features

- **O(1) Access**: Instant lookup via hash-based indexing
- **No Rate Limits**: Unlike Yahoo Finance
- **Auto-Persistence**: Saves to disk every 5 minutes
- **Memory Efficient**: ~100MB for 2000 instruments
- **Thread-Safe**: Lock-protected operations

---

### 2. Data Manager

Comprehensive data synchronization from multiple sources.

```python
from pkbrokers.kite.datamanager import InstrumentDataManager

manager = InstrumentDataManager()

# Set specific stocks (optional)
manager.list_stock_codes = ["RELIANCE", "TCS", "INFY"]

# Execute synchronization
# Priority: SQLite → InMemoryCandleStore → Kite API → Pickle files
success = manager.execute()

# Access data
if success:
    for symbol, data in manager.pickle_data.items():
        df = pd.DataFrame(
            data=data['data'],
            columns=data['columns'],
            index=data['index']
        )
        print(f"{symbol}: {len(df)} rows")
```

#### Data Source Priority

1. **During Market Hours**:
   - Local SQLite database
   - InMemoryCandleStore (real-time ticks)
   - Kite API (authenticated)
   - GitHub ticks.json

2. **After Market Hours**:
   - Local pickle files
   - Remote GitHub pickle files

---

### 3. Kite Instruments

Manage instrument data from Kite Connect API.

```python
from pkbrokers.kite.instruments import KiteInstruments, Instrument

# Initialize with credentials
kite = KiteInstruments(
    api_key="your_api_key",
    access_token="your_access_token"
)

# Sync instruments from Kite API
kite.sync_instruments(force_fetch=True)

# Get instrument count
count = kite.get_instrument_count()
print(f"Total instruments: {count}")

# Get NSE stocks only
equities = kite.get_equities(only_nse_stocks=True)

# Get instrument tokens for subscription
tokens = kite.get_instrument_tokens(equities)

# Fetch instrument by token
instrument = kite.get_instrument(256265)  # NIFTY 50
print(f"Symbol: {instrument.tradingsymbol}")
```

#### Instrument Model

```python
@dataclass
class Instrument:
    instrument_token: int      # Unique identifier
    exchange_token: str        # Exchange-specific token
    tradingsymbol: str         # Trading symbol (e.g., 'RELIANCE')
    name: Optional[str]        # Full name
    last_price: Optional[float]
    expiry: Optional[str]      # For derivatives
    strike: Optional[float]    # For options
    tick_size: float
    lot_size: int
    instrument_type: str       # EQ, FUT, OPT, INDEX
    segment: str               # NSE, BSE
    exchange: str
    last_updated: str
    nse_stock: bool
```

---

### 4. Tick Watcher

WebSocket-based real-time tick processing.

```python
from pkbrokers.kite.kiteTokenWatcher import KiteTokenWatcher

# Initialize watcher
watcher = KiteTokenWatcher()

# Start watching (blocking)
try:
    watcher.watch(test_mode=False)
except KeyboardInterrupt:
    watcher.stop()
```

#### Command-Line Usage

```bash
# Start tick watcher
pkkite --ticks

# Test mode (3 minutes)
pkkite --ticks --test

# Authenticate first
pkkite --auth

# Fetch historical data
pkkite --history=day

# Maintain the tick watcher and data processes
pkkite --orchestrate

# Show supported modes and options
pkkite --help
```

`pkkite --ticks` and `pkkite --orchestrate` are long-running process modes suitable for a terminal, container, or service manager. This repository provides the process entry point; it does not install a platform-specific system service.

---

### 5. Local Candle Database

SQLite-based candle storage for persistence.

```python
from pkbrokers.kite.localCandleDatabase import LocalCandleDatabase

# Initialize database
db = LocalCandleDatabase()

# Save daily candle
db.save_daily_candle(
    symbol="RELIANCE",
    date=date.today(),
    open_price=2500.0,
    high_price=2550.0,
    low_price=2480.0,
    close_price=2530.0,
    volume=1000000
)

# Load candles
candles = db.load_daily_candles("RELIANCE", days=30)

# Save intraday candles
db.save_intraday_candle(
    symbol="RELIANCE",
    timestamp=datetime.now(),
    interval="5m",
    open_price=2500.0,
    high_price=2510.0,
    low_price=2495.0,
    close_price=2505.0,
    volume=50000
)
```

---

### 6. Telegram Bots

#### PKTickBot

Telegram bot for distributing tick data.

```python
from pkbrokers.bot.tickbot import PKTickBot

bot = PKTickBot(
    bot_token="your_bot_token",
    ticks_file_path="/path/to/ticks.json",
    chat_id="-1001234567890"
)

# Start bot (blocking)
bot.run()
```

**Available Commands**:
| Command | Description |
|---------|-------------|
| `/ticks` | Get zipped ticks.json file |
| `/db` | Get local SQLite database |
| `/status` | Check bot and data status |
| `/top` | Get top 20 ticking symbols |
| `/token` | Get current KTOKEN |
| `/refresh_token` | Generate new KTOKEN |
| `/restart` | Refresh token and restart watcher |
| `/test_ticks` | Start 3-minute tick test |
| `/help` | Show help message |

#### Orchestrator

Multi-process orchestrator for bot and data management.

```python
from pkbrokers.bot.orchestrator import Orchestrator

orchestrator = Orchestrator()

# Check if market is open
if orchestrator.should_run_kite_process():
    orchestrator.start_kite_process()
```

---

### 7. Authentication

Automated Kite Connect authentication using TOTP.

```python
from pkbrokers.kite.authenticator import KiteAuthenticator

auth = KiteAuthenticator(
    user_id="your_user_id",
    password="your_password",
    totp_secret="your_totp_secret",
    api_key="your_api_key"
)

# Get access token
access_token = auth.authenticate()

# Token is automatically saved to environment
```

**Environment Variables Required**:
- `KUSER`: Kite user ID
- `KPWD`: Kite password
- `KTOTP`: TOTP secret key
- `KAPI`: Kite API key

---

### 8. GitHub Actions Workflows

PKBrokers includes automated GitHub Actions workflows for OHLCV data collection.

#### History Data Workflow

The `w1-workflow-history-data-child.yml` workflow fetches historical data from Kite API and saves to PKScreener.

**Triggering with `--history=day`**:
```bash
# Via pkkite CLI
pkkite --history=day --pastoffset=0
```

**What happens**:
1. Fetches all NSE instrument tokens (~2000 stocks)
2. Calls Kite Historical API for each instrument (rate-limited: 3 req/sec)
3. Saves to local SQLite database (`instrument_history.db`)
4. Exports to pkl files (`stock_data_DDMMYYYY.pkl`)
5. Commits to [PKScreener actions-data-download branch](https://github.com/pkjmesra/PKScreener/tree/actions-data-download/actions-data-download)

**Data Flow**:
```
Kite API → SQLite DB → PKL Export → Git Commit → PKScreener Branch
```

**PKL Files Saved to PKScreener**:
- `actions-data-download/stock_data_DDMMYYYY.pkl` - Daily candles
- `actions-data-download/daily_candles.pkl` - Latest daily data
- `results/Data/` - Secondary storage location

**Programmatic Trigger**:
```python
from pkbrokers.bot.dataSharingManager import DataSharingManager

manager = DataSharingManager()
manager.trigger_history_download_workflow(past_offset=5)  # Fetch last 5 days
```

See [ARCHITECTURE.md](docs/ARCHITECTURE.md#github-actions-workflows) for detailed workflow documentation.

**Publishing to PKScreener's `actions-data-download` branch**

- Commits happen only on NSE trading days from 09:15 IST until 10 minutes after close (15:40 IST). `DataSharingManager.commit_pkl_files()` and the `w0`/`w-sync` workflows (via `scripts/branch_sync.py window`) skip otherwise.
- Syncs never overwrite the branch's data: `branch_sync.py merge-ticks` unions `ticks.json` by instrument (newer `last_updated` wins) and `merge-pkl` appends and de-duplicates rows. If an existing branch file cannot be read or merged, it is left untouched.

---

### 9. PKL Generator Script

Unified script for generating pkl files from **ticks.json** OR **SQLite database** with historical data merge.

```bash
# From ticks.json (default - used by Ticks Runner)
python pkbrokers/scripts/generate_pkl_from_ticks.py --data-dir results/Data --verbose

# From SQLite database (used by History Data Child workflow)
python pkbrokers/scripts/generate_pkl_from_ticks.py --from-db --data-dir results/Data --verbose
```

```python
# Programmatic usage
from pkbrokers.scripts.generate_pkl_from_ticks import (
    download_historical_pkl,
    download_ticks_json,
    load_from_sqlite,
    find_sqlite_database,
    convert_ticks_to_candles,
    merge_candles,
    save_pkl_files
)

# From ticks.json
historical = download_historical_pkl()  # ~37MB from GitHub
ticks = download_ticks_json()           # Today's ticks
candles = convert_ticks_to_candles(ticks)
merged = merge_candles(historical, candles)
save_pkl_files(merged, "results/Data")

# From SQLite database
db_path = find_sqlite_database()
db_candles = load_from_sqlite(db_path)
merged = merge_candles(historical, db_candles)
save_pkl_files(merged, "results/Data")
```

**What it does**:
1. Loads new data from ticks.json OR SQLite database
2. Downloads historical pkl (~37MB) from [PKScreener actions-data-download](https://github.com/pkjmesra/PKScreener/tree/actions-data-download/actions-data-download)
3. Converts data to candle format
4. Merges today's data with historical (~2000 stocks × 2+ years)
5. Saves both intraday and daily pkl files (~37MB+)

**Output Files**:
| File | Description |
|------|-------------|
| `stock_data_DDMMYYYY.pkl` | Daily candles merged with historical |
| `daily_candles.pkl` | Same as above (generic name) |
| `intraday_stock_data_DDMMYYYY.pkl` | Today's intraday data only |
| `intraday_1m_candles.pkl` | Same as above (generic name) |

---

## API Reference

### Main Exports

```python
from pkbrokers.kite import (
    # Candle Store
    InMemoryCandleStore,
    get_candle_store,
    
    # Data Providers
    HighPerformanceDataProvider,
    InstrumentDataManager,
    
    # Instruments
    KiteInstruments,
    Instrument,
    
    # Tick Processing
    KiteTokenWatcher,
    CandleAggregator,
    
    # Database
    LocalCandleDatabase,
    
    # Authentication
    KiteAuthenticator,
)

from pkbrokers.bot import (
    PKTickBot,
    Orchestrator,
)
```

### Module Structure

```
pkbrokers/
├── __init__.py
├── bot/
│   ├── __init__.py
│   ├── consumer.py          # Data consumer
│   ├── orchestrator.py      # Multi-process orchestrator
│   └── tickbot.py           # Telegram tick bot
├── kite/
│   ├── __init__.py
│   ├── authenticator.py     # Kite authentication
│   ├── candleAggregator.py  # Tick → Candle aggregation
│   ├── datamanager.py       # Multi-source data manager
│   ├── databasewriter.py    # Database writer
│   ├── inMemoryCandleStore.py  # In-memory candle store
│   ├── instrumentHistory.py # Historical data
│   ├── instruments.py       # Instrument management
│   ├── kiteTokenWatcher.py  # WebSocket tick watcher
│   ├── localCandleDatabase.py  # SQLite candle storage
│   ├── tickProcessor.py     # Tick processing
│   ├── ticks.py             # Tick utilities
│   ├── trader.py            # Trading operations
│   ├── zerodhaWebSocketClient.py  # WebSocket client
│   └── examples/
│       ├── externals.py     # External helpers
│       └── pkkite.py        # CLI entry point
└── scripts/
    └── publish_candle_data.py  # Data publishing
```

---

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `KUSER` | Yes* | Kite user ID |
| `KPWD` | Yes* | Kite password |
| `KTOTP` | Yes* | TOTP secret for 2FA |
| `KAPI` | Yes* | Kite API key |
| `KTOKEN` | Auto | Access token (auto-generated) |
| `TOKEN` | Yes** | Telegram bot token |
| `CHAT_ID` | Yes** | Default Telegram chat ID |
| `TURSO_DB_URL` | No | Turso database URL |
| `TURSO_DB_AUTH_TOKEN` | No | Turso auth token |

*Required for Kite Connect features  
**Required for Telegram bot features

---

## Contributing

### Development Setup

```bash
git clone https://github.com/pkjmesra/pkbrokers.git
cd pkbrokers
python3.12 -m venv .venv
source .venv/bin/activate              # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
python -m pip install -e .
```

### Running Tests

```bash
pytest test/
pytest --cov=pkbrokers test/
```

### Code Style

```bash
ruff check pkbrokers/
ruff format pkbrokers/
```

---

## Related Projects

- [PKScreener](https://github.com/pkjmesra/PKScreener) - Stock screening application
- [PKDevTools](https://github.com/pkjmesra/PKDevTools) - Common development tools
- [PKNSETools](https://github.com/pkjmesra/PKNSETools) - NSE market data tools

---

## License

MIT License - see [LICENSE](LICENSE) file.

---

[![Star History Chart](https://api.star-history.com/svg?repos=pkjmesra/pkbrokers&type=Date)](https://star-history.com/#pkjmesra/pkbrokers&Date)

[MADE-IN-INDIA-badge]: https://img.shields.io/badge/MADE%20WITH%20%E2%9D%A4%20IN-INDIA-orange
[MADE-IN-INDIA]: https://en.wikipedia.org/wiki/India
[Windows-badge]: https://img.shields.io/badge/Windows-0078D6?logo=windows&logoColor=white
[Windows]: https://github.com/pkjmesra/pkbrokers/releases/download/0.1.20270101.81/pkkite.exe
[Linux-badge_x64]: https://img.shields.io/badge/Linux(x64)-FCC624?logo=linux&logoColor=black
[Linux_x64]: https://github.com/pkjmesra/pkbrokers/releases/download/0.1.20270101.81/pkkite_x64.bin
[Linux-badge_arm64]: https://img.shields.io/badge/Linux(arm64)-FCC624?logo=linux&logoColor=black
[Linux_arm64]: https://github.com/pkjmesra/pkbrokers/releases/download/0.1.20270101.81/pkkite_arm64.bin
[Mac OS-badge_x64]: https://img.shields.io/badge/mac%20os(x64)-D3D3D3?logo=apple&logoColor=000000
[Mac OS_x64]: https://github.com/pkjmesra/pkbrokers/releases/download/0.1.20270101.81/pkkite_x64.run
[Mac OS-badge_arm64]: https://img.shields.io/badge/mac%20os(arm64)-D3D3D3?logo=apple&logoColor=000000
[Mac OS_arm64]: https://github.com/pkjmesra/pkbrokers/releases/download/0.1.20270101.81/pkkite_arm64.run
[GitHub release (latest by date)-badge]: https://img.shields.io/github/v/release/pkjmesra/pkbrokers
[GitHub release (latest by date)]: https://github.com/pkjmesra/pkbrokers/releases/latest
[pypi-badge]: https://img.shields.io/pypi/v/pkbrokers.svg?style=flat-square
[pypi]: https://pypi.python.org/pypi/pkbrokers
[wheel-badge]: https://img.shields.io/pypi/wheel/pkbrokers.svg?style=flat-square
[github-license]: https://img.shields.io/github/license/pkjmesra/pkbrokers
[Downloads-badge]: https://static.pepy.tech/personalized-badge/pkbrokers?period=total&units=international_system&left_color=black&right_color=brightgreen&left_text=Total%20Downloads
[Downloads]: https://pepy.tech/project/pkbrokers
[Latest-Downloads-badge]: https://img.shields.io/github/downloads-pre/pkjmesra/pkbrokers/latest/total?logo=github
[Coverage-Status-badge]: https://coveralls.io/repos/github/pkjmesra/pkbrokers/badge.svg?kill_cache=1
[Coverage-Status]: https://coveralls.io/github/pkjmesra/pkbrokers?branch=main
[codecov-badge]: https://codecov.io/gh/pkjmesra/pkbrokers/branch/main/graph/badge.svg
[codecov]: https://codecov.io/gh/pkjmesra/pkbrokers
[Documentation-badge]: https://readthedocs.org/projects/pkbrokers/badge/?version=latest
[Documentation]: https://pkbrokers.readthedocs.io/en/latest/?badge=latest
[Docker Status-badge]: https://img.shields.io/docker/automated/pkjmesra/pkbrokers.svg
[Docker Status]: https://hub.docker.com/repository/docker/pkjmesra/pkbrokers
[Docker Pulls-badge]: https://img.shields.io/docker/pulls/pkjmesra/pkbrokers.svg
[Codefactor-badge]: https://www.codefactor.io/repository/github/pkjmesra/pkbrokers/badge
[Codefactor]: https://www.codefactor.io/repository/github/pkjmesra/pkbrokers
[After Market-badge]: https://github.com/pkjmesra/pkbrokers/actions/workflows/w9-workflow-download-data.yml/badge.svg
[After Market]: https://github.com/pkjmesra/pkbrokers/actions/workflows/w9-workflow-download-data.yml
[OpenSSF-Badge]: https://www.bestpractices.dev/projects/10011/badge
[OpenSSF-pkbrokers]: https://www.bestpractices.dev/projects/10011


## Mandatory index subscriptions

`ZerodhaWebSocketClient` always subscribes to instrument tokens `256265` (NIFTY 50) and `265` (BSE SENSEX),
regardless of which tokens the caller passes. They are added by `build_token_batches()` and placed in the
first batch so the 500-instruments-per-connection limit can never push them out.

## Tick pipeline latency notes

- `KiteTokenWatcher._process_ticks` only updates health + the in-memory candle store; JSON/DB persistence runs on a separate `tick-sink` thread so disk/DB back-pressure cannot delay candle (and therefore pkl) freshness.
- The websocket client enqueues ticks with a non-blocking fast path and only falls back to a thread-pool wait when the queue is full.
- `DataSharingManager.export_daily_candles_to_pkl` caches the parsed historical pkl for up to an hour, so each refresh no longer re-downloads ~35MB.
- If *every* instrument is stale, the pkl refresh cannot help: check that websocket ticks are arriving (token valid, no 400/429 rejections).

## Committing pkl files without overwriting branch data

`DataSharingManager.commit_pkl_files` no longer replaces files on `actions-data-download` blindly. For each file it
downloads the version already on the branch, merges it with the local pkl (`merge_pkl_dicts`) and commits the result:

- symbols are unioned; intraday rows are de-duplicated by timestamp, daily rows by calendar date (local/latest wins);
- if the branch file cannot be read or merged (HTTP error other than 404, corrupt pickle), that file is skipped rather than overwritten;
- a 404 (file not on the branch yet) commits the local file as-is.

Consumers downloading the branch therefore see the whole session (from the first tick) instead of only the latest window.
Intraday files keep at most `MAX_INTRADAY_ROWS` (390) rows per symbol, daily files `MAX_DAILY_ROWS` (251).

## Retention: one intraday file per trading day

`w0-workflow-ticks-update.yml` removes only superseded plaintext `stock_data_<DDMMYYYY>.pkl` files. Intraday files
(`intraday_stock_data_<DDMMYYYY>.pkl` / `.pkl.enc`) are **never** deleted, so any earlier day's intraday analysis can be
replayed as long as the encrypted file is on the branch.

If a published `.pkl.enc` can no longer be opened with the key of record (for example after keys were lost), the commit step
skips it rather than overwrite data it cannot read. To repair such a day once, run the producer with
`PK_REPLACE_UNDECRYPTABLE=1`: the unreadable file is replaced by the local data. Leave it unset otherwise.

`download_historical_pkl` (generate_pkl_from_ticks) first tries the legacy plaintext files and then falls back to the
encrypted daily artifacts, since plaintext `.pkl` files are no longer published.

## Encrypted database backup and disaster recovery

`w5-workflow-db-backup.yml` backs up **every Turso table** (schema, indexes, rows) once a day into a
single AES-256-GCM encrypted SQLite file on the public `actions-data-download` branch:
`actions-data-download/pkscreener_data.db.enc` + `pkscreener_data.manifest.json` (row counts, digest,
no secrets). The workflow is the **only writer** (`concurrency: db-backup`); it commits only when the
data changed and verifies the backup (decrypt, digest, row counts) on every run.

Secrets (PKBrokers and PKScreener repos): `PK_BACKUP_KEY` (random 256-bit base64url key; also keep an
offline copy - without it the backup cannot be opened, and it contains the `datakeys` table),
`TDU`, `TAT`, `CI_PAT`.

Free-tier safety: reads are paged and bounded. The backup **aborts** if a table exceeds
`--max-rows-per-table` (default 100,000) or the total exceeds 300,000 rows, so a refilled bulk table
(`DB_TYPE=turso` for tick/history jobs) can neither exhaust Turso reads nor bloat git.

```bash
# restore into a SQLite file usable as the primary DB
git clone --depth 1 --branch actions-data-download https://github.com/pkjmesra/PKScreener.git /tmp/pk
PK_BACKUP_KEY=... python -m pkbrokers.scripts.db_backup --mode restore \
    --dir /tmp/pk/actions-data-download --out "$PK_SQLITE_PATH"
# then run services with PK_DB_PROVIDER=sqlite PK_SQLITE_PATH=...
python -m pkbrokers.scripts.db_backup --mode verify --dir /tmp/pk/actions-data-download
```

Safety guard: `get_or_create_daily_keys` refuses to create data keys when `DBManager` has silently
fallen back to its throw-away `local_cache.db` (keys minted there would make published `.pkl.enc`
files undecryptable). Caution: `PK_DB_PROVIDER=sqlite` with `SqliteGitHubSync` uploads the database
**unencrypted** to the public branch; do not enable that push path for user data until it is encrypted.

### GitHub as the primary database (write queue)

Set the repo variable `PK_DB_PROVIDER=sqlite` (PKBrokers and PKScreener) to make the encrypted SQLite file on
`actions-data-download` the primary database. Cutover order: (1) run `w5-workflow-db-backup.yml` once and
confirm its verify step passes; (2) set `PK_DB_PROVIDER=sqlite`; (3) `w5` then skips itself and
`w6-workflow-db-writer.yml` (every 10 min, single writer, `PK_SQLITE_WRITER=1`) takes over; (4) keep Turso
untouched for a week; rollback = delete the variable.

All other jobs are read/queue-only: each committed write is applied to the job's local copy and uploaded
as an encrypted `queue/*.enc` file; the writer applies the queue in order, idempotently, publishes a new
generation and deletes the applied files. Other jobs see a change after the next writer run (eventual
consistency, up to ~10 minutes). Requires a released PKDevTools that contains `SqliteWriteQueue`.

**UPI payment ledger (`pkbrokers/scripts/payment_ledger.py`).** The Telegram bot appends a `paymentclaims` row each time a user presents a UTR that the payment emails confirm. The writer settles them after draining the queue and before publishing: the earliest open claim for a UTR is credited once (`PKUserSusbscriptions.updateSubscription`) and recorded in `paymentledger` (one row per UTR, primary key). Every later claim is `misuse` (another account) or `duplicate` (the same account). Notices are sent once each (payer, the first account and the owner for a misuse); a failed credit or notice stays open and is retried on the next run. If settlement fails the writer exits with an error and does not report success. Tests run offline against in-memory SQLite (`test/test_payment_ledger.py`).

### Missing `data_manifest.json`

If the manifest is not on the `actions-data-download` branch (404), the bot no longer gives up: it probes up to 10 days back for the newest `stock_data_base_DDMMYYYY.pkl.enc` (daily, plus the matching delta) or `intraday_stock_data_DDMMYYYY.pkl.enc` (intraday), takes the file's own date as the key date and decrypts with the stored key. It logs one line saying so. If no dated file exists either, it logs a single warning and exports only today's candles. Decryption still fails safely if the stored key does not match the file.

### GitHub SQLite is the primary database (`PK_DB_PROVIDER=sqlite`)
* With `PK_DB_PROVIDER=sqlite` **no code in PKBrokers opens a Turso connection**: the tick/instrument/history writers
  (`databasewriter`, `threadSafeDatabase`, `datamanager`, `instruments`, `instrumentHistory`, `pkkite`) are forced to
  the local SQLite file whatever `DB_TYPE` says (`pkbrokers/kite/dbprovider.py`), the direct Turso key read in
  `DataSharingManager` returns nothing without any network call, and `LocalCandleDatabase.sync_from_turso` is skipped.
  Keys are read from the restored SQLite file.
* Workflows get the setting from the repo variable, else the secret, else `sqlite`
  (`${{ vars.PK_DB_PROVIDER || secrets.PK_DB_PROVIDER || 'sqlite' }}`). A repository *variable* is not an environment
  variable: a step sees it only through that expression.
* `w0-workflow-ticks-update.yml` (PKTickBot): runs are serialized by `concurrency` (`cancel-in-progress: false`), and a
  final `Publish database to GitHub` step (`if: always()`, retried 3 times via `scripts/db_writer.py`) must succeed before
  the **self-trigger** runs. If publishing fails the job fails and the 24x7 chain stops on purpose rather than start the
  next run on unpublished data. A queued run waits; GitHub keeps only one pending run per group.
* `w5-workflow-db-backup.yml` (Turso to GitHub backup) skips itself once the variable is `sqlite`; `w6-workflow-db-writer.yml`
  is then the single scheduled writer.

### Encrypted-only publishing, and what never gets deleted

- The `actions-data-download` branch carries market data **only** as `stock_data_base_/stock_data_delta_<DDMMYYYY>.pkl.enc`,
  `intraday_stock_data_<DDMMYYYY>.pkl.enc` and `instrument_history_<period>_<DDMMYYYY>.db.zip.enc` (plus json manifests and
  `ticks.json`). The orchestrator publishes them through `DataSharingManager.commit_pkl_files()` (fail-closed without a key);
  `w1` publishes the history files. `w0` no longer copies any plaintext `.pkl` to the branch.
- `pkl` generation (`generate_pkl_from_ticks.py`) reads the encrypted artifacts first. The legacy plaintext lookup is a
  bounded fallback (last `PLAINTEXT_FALLBACK_DAYS = 5` days), not a scan of the whole offset.
- **Intraday files are never deleted**: one file per trading day is kept for every intraday period. Only the daily
  `instrument_history_day_*` files are pruned. `scripts/publish_candle_data.py` no longer prunes dated candle snapshots.
- Every script a workflow calls must exist (`test/test_workflow_encrypted_publish.py` checks this for all workflows).
  `branch_sync.py` lives in the repo-root `scripts/` folder (not `pkbrokers/scripts/`).

### Data-key changes refresh the users' OTP PDFs

A new trading day creates a new daily data key, and the plan PDFs (`<userid>.pdf` on PKScreener's `SubData` branch) carry the
keys. After `db_writer.py` has **published** a database in which a key was written/changed within the last 25 minutes it
dispatches PKScreener's `18. Sub Data` workflow with `subtype=refreshkeys` (`pkbrokers/bot/keyChangeNotifier.py`, needs
`CI_PAT` with `actions:write` on PKScreener). PKScreener then rebuilds every still-valid PDF with the **same OTP**.
The dispatch is best-effort and idempotent; the hourly Sub Data run performs the same refresh as a backstop.
