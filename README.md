# QUANTUM ENDS-IN/OUT BOT

R_10 · EXPIRYRANGE / EXPIRYMISS · 2-minute · ±1.0 barriers

## Signal layers

| # | Layer | Votes IN | Votes OUT |
|---|-------|----------|-----------|
| 0 | EMA(7/14) crossover + candle | Bearish cross + black candle | Bullish cross + white candle |
| 1 | ATR regime | ATR ratio < 0.80 (LOW vol) | ATR ratio > 1.30 (HIGH vol) |
| 2 | Bollinger Band width | BB_width < 0.015 (tight) | BB_width > 0.030 (wide) |
| 3 | RSI(14) | RSI 35–65 (mid-range) | RSI < 30 or > 70 (extreme) |
| 4 | EMA midpoint distance | dist < 1.0× ATR | dist > 2.0× ATR |
| 5 | Candle body ratio | body < 0.45 (indecision) | body > 0.60 (momentum) |
| 6 | Tick streak | |streak| ≤ 3 (oscillating) | |streak| ≥ 6 (trending) |

Minimum 3 agreeing votes required to trade.

## Deploy to Railway

### 1. Push to GitHub
```bash
git init
git add .
git commit -m "quantum ends bot"
git remote add origin https://github.com/YOUR_USERNAME/quantum-ends-bot.git
git push -u origin main
```

### 2. Create Railway project
1. Go to https://railway.app → New Project → Deploy from GitHub repo
2. Select your repository
3. Railway auto-detects `Procfile` and `requirements.txt`

### 3. Add environment variables
In Railway → your service → Variables tab, add:

```
DERIV_API_TOKEN   your_real_token_here
DERIV_APP_ID      1089
SYMBOL            R_10
DURATION          2
BARRIER           1.0
INITIAL_STAKE     0.35
TARGET_PROFIT     5.0
STOP_LOSS         15.0
```

All other variables have safe defaults — see `.env.example` for the full list.

### 4. Deploy
Railway deploys automatically on every push.
The service type is `worker` (no HTTP port needed).

## Run locally
```bash
pip install -r requirements.txt
export DERIV_API_TOKEN=your_token
python bot.py
```

## Console commands (local only)
```
u  — force-unlock a stuck trade
s  — print current stats
q  — quit cleanly
```

## Martingale stake ladder at default settings (1.5×, 5 levels)

| Loss # | Stake | Total exposed |
|--------|-------|---------------|
| 0      | $0.35 | $0.35 |
| 1      | $0.53 | $0.88 |
| 2      | $0.79 | $1.67 |
| 3      | $1.19 | $2.86 |
| 4      | $1.78 | $4.64 |
| Reset  | $0.35 | — |

Stop-loss of $15 is never reached by the martingale ladder alone.
