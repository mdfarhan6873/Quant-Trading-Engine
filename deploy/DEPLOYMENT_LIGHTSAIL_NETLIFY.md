# Deployment Guide — AWS Lightsail VPS (Backend) + Netlify (Frontend)

Your system splits cleanly like a production trading architecture:
- **Backend (`api.py` + Docker Redis + SQLite + Groww + Upstox + AI Brain):** Runs 24/7 headlessly on **AWS Lightsail (Ubuntu)** inside single-worker `uvicorn` (`TZ=Asia/Kolkata`, independent of whether any browser tab or dashboard is open). Outside `08:30–15:45 IST` (plus weekends/holidays), pollers throttle down and LLM calls cap at **1/hour**.
- **Frontend (`frontend/` Next.js 16):** Hosted on **Netlify (HTTPS)** talking to your Lightsail HTTPS/WSS domain.
- **Dashboard PAPER ↔ LIVE Toggle:** Stored in persistent SQLite (`/app/data/trading_records.db` mounted to `./data_db`) — overrides `.env` defaults and survives container rebuilds/reboots.

---

## Step 1 — AWS Lightsail Firewall, DNS & Groww Static IP

1. In **AWS Lightsail → `Quant-Trading-Engine` → Networking**:
   - Attach your Static IP (e.g. `13.126.54.233`).
   - Firewall rules (IPv4): ensure **`22` (SSH)**, **`80` (HTTP)**, and **`443` (HTTPS)** are OPEN.
   - **Never** expose `6379` (Redis) or `8000` (raw HTTP backend) publicly.
2. **DuckDNS / DNS Record:**
   - Point your domain `quant-trading-engine.duckdns.org` `current ip` to your Lightsail Static IP (`13.126.54.233`).
   - Keep `ipv6` blank on DuckDNS unless IPv6 ports `80`/`443` are also opened in Lightsail Networking.
3. **Groww SEBI Static IP Whitelist:**
   - Register your Lightsail Static IP (`13.126.54.233`) in your **Groww Trade API Portal** (required for LIVE F&O orders).

---

## Step 2 — Ubuntu VPS Setup, Swap Safety & Docker

SSH into your Lightsail Ubuntu instance (`ssh -i your-key.pem ubuntu@13.126.54.233`) and run:

```bash
# 1. System update
sudo apt-get update && sudo apt-get upgrade -y

# 2. Check RAM; if total RAM is < 2Gi (e.g. 512MB / 1GB plan), create a 2GB persistent swapfile
free -h
sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

# 3. Install Docker, Docker Compose plugin & Git
sudo apt-get install -y docker.io docker-compose-plugin git curl
sudo usermod -aG docker $USER && newgrp docker
```

Clone repository and create persistent host folders **before** launching Docker:
```bash
git clone <YOUR_REPO_URL> Trading_Algorithm_Software
cd Trading_Algorithm_Software
mkdir -p data_db logs
cp .env.example .env
nano .env
```

---

## Step 3 — Production `.env` on VPS (Backend Engine)

Generate a strong shared API secret first:
```bash
openssl rand -hex 32
```

Set these values in `~/Trading_Algorithm_Software/.env` (Redis `REDIS_HOST=redis` and `DB_PATH=/app/data/trading_records.db` are already wired by `docker-compose.prod.yml`):
```dotenv
# LLM Providers (configure at least 1 primary + fallback)
TOKENROUTER_API_KEY=<your-tokenrouter-key-1>
TOKENROUTER_API_KEY_2=<optional-second-key>
TOKENROUTER_BASE_URL=https://api.tokenrouter.com/v1
TOKENROUTER_MODEL=deepseek/deepseek-v4.1-flash-1017-free
FREEMODEL_API_KEY=<optional-freemodel-backup-key>
FREEMODEL_BASE_URL=https://freemodel.in/v1
FREEMODEL_MODEL=deepseek-v4.1-flash-1017
GROQ_API_KEY=<optional-groq-key>
GEMINI_API_KEY=<optional-gemini-key>
OPENROUTER_API_KEY=<optional-openrouter-key>
CEREBRAS_API_KEY=<optional-cerebras-key>
LLM_MIN_CONFIDENCE=90

# Upstox 1-Year Read-Only Analytics Token (data feed only, never trades)
UPSTOX_ANALYTICS_TOKEN=<your-upstox-analytics-token>

# Groww Trade API v1 (resets daily 06:00 AM IST; required for LIVE mode)
GROWW_API_KEY=<your-groww-api-key>
GROWW_API_SECRET=<your-groww-api-secret>
GROWW_BASE_URL=https://api.groww.in

# Risk Guardrails (INR)
MAX_CAPITAL=50000
MAX_DAILY_LOSS=5000
MAX_CONSECUTIVE_LOSSES=3

# Networking, CORS & Auth
CORS_ALLOW_ORIGINS=https://your-netlify-site.netlify.app
PUBLIC_APP_URL=https://your-netlify-site.netlify.app
API_AUTH_TOKEN=<paste-openssl-rand-hex-32-output>
API_DOMAIN=quant-trading-engine.duckdns.org
```

Launch **24/7 Docker Stack (Redis + Backend + Caddy HTTPS/WSS)**:
```bash
docker compose -f docker-compose.prod.yml up -d --build
```
*(If sharing a VPS where ports `80`/`443` are already used by another reverse proxy, run `docker compose -f docker-compose.prod.yml up -d --build redis backend` instead and proxy to `127.0.0.1:8000`.)*

Verify containers & HTTPS health:
```bash
docker compose -f docker-compose.prod.yml ps
docker compose -f docker-compose.prod.yml logs -n 50 backend
curl https://quant-trading-engine.duckdns.org/healthz
curl -H "X-API-Key: <API_AUTH_TOKEN>" https://quant-trading-engine.duckdns.org/api/system/health
```

---

## Step 4 — Deploy Frontend Dashboard on Netlify

1. Connect the GitHub repository in Netlify (`netlify.toml` sets `base = "frontend"`, `command = "npm run build"`, `publish = ".next"`, `NODE_VERSION = "22"`).
2. In **Netlify → Site configuration → Environment variables**, set:
   ```dotenv
   NEXT_PUBLIC_API_URL=https://quant-trading-engine.duckdns.org
   NEXT_PUBLIC_API_TOKEN=<exact-same-API_AUTH_TOKEN>
   ```
   *(Optional `NEXT_PUBLIC_WS_URL` is auto-derived as `wss://quant-trading-engine.duckdns.org/ws`.)*
3. Click **Trigger deploy**. Once live, copy your final Netlify URL (`https://...netlify.app`) into `CORS_ALLOW_ORIGINS` & `PUBLIC_APP_URL` in VPS `.env` and restart only the backend:
   ```bash
   docker compose -f docker-compose.prod.yml up -d --force-recreate backend
   ```

---

## Daily Live Operations
- **06:00 AM IST Groww Reset:** When using `GROWW_API_KEY` + `GROWW_API_SECRET` (with `GROWW_ACCESS_TOKEN` left blank), simply click **Approve** in the Groww Trade API Portal after 06:00 AM IST — `GrowwRouter` automatically exchanges your Key + Secret SHA-256 checksum at `POST /v1/token/api/access` within 60s (no SSH or `.env` edit needed unless you generate new keys).
- **Switch PAPER ↔ LIVE:** Toggle directly from the dashboard header (no `.env` edits needed; persisted in `./data_db/trading_records.db`).
- **Auto Sleep / Wakeup:** Outside `08:30–15:45 IST` (plus weekends/NSE holidays), pollers slow automatically and LLM calls cap at **1/hour**, then resume normally at `08:30:00 IST`.
