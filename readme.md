# 📊 Reddit Post Tracker

A Python pipeline that tracks any subreddit, stores posts in SQLite, analyzes them with LLMs (Grok, GPT-4.1-mini, Claude), and displays a Power BI-style Streamlit dashboard.

Built for **any subreddit** and works with any subreddit.

---

## 📁 Project Structure

```
reddit_tracker/
├── reddit_tracker.py     # Main tracker + Streamlit dashboard
├── llm_analysis.py       # LLM analysis (run separately after backfill)
├── .env                  # All credentials and config (never commit this)
├── requirements.txt      # Python dependencies
├── reddit_tracker.db     # SQLite database (auto-created)
└── README.md
```

---

## ⚙️ Setup

### 1. Clone / create project folder

```bash
mkdir reddit_tracker && cd reddit_tracker
python -m venv venv
venv/Scripts/activate
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure `.env`

Copy the template and fill in your credentials:

```bash
# ── Reddit ────────────────────────────────────────────
REDDIT_CLIENT_ID=your_client_id_under_app_name
REDDIT_CLIENT_SECRET=your_secret
REDDIT_USER_AGENT=RedditTracker/1.0

# ── Subreddit ─────────────────────────────────────────
SUBREDDIT=learnpython
POLL_LIMIT=100

# ── Cron schedule ─────────────────────────────────────
# */15 * * * *  → every 15 minutes
# 0 * * * *     → every hour
# 0 9 * * *     → daily at 9am
CRON_SCHEDULE=*/15 * * * *

# ── Database ──────────────────────────────────────────
DB_PATH=reddit_tracker.db

# ── Backfill ──────────────────────────────────────────
BACKFILL_DAYS=365

# ── LLM (set true when ready) ─────────────────────────
ENABLE_LLM=false
OPENROUTER_API_KEY=your_openrouter_key
OPENROUTER_MODELS=x-ai/grok-3-mini,openai/gpt-4.1-mini,x-ai/grok-3-mini
LLM_BATCH_SIZE=20
LLM_SLEEP_SEC=0.8
```

### 4. Get Reddit credentials

1. Go to **reddit.com/prefs/apps**
2. Use an existing **script** type app, or create one:
   - Type: `script`
   - Redirect URI: `http://localhost:8080` (required but never used)
3. Copy:
   - **Client ID** → string directly under the app name
   - **Secret** → labeled `secret`

---

## 🚀 Usage

### Step 1 — Backfill 1 year of posts

Uses **Arctic Shift** (no Reddit API cap — gets all posts, not just 1000):

```bash
python reddit_tracker.py --backfill
```

Progress is shown in terminal. Expect 5–20 min for a full year depending on sub size.

### Step 2 — Start live cron polling

```bash
python reddit_tracker.py --cron
```

Polls on the schedule set in `CRON_SCHEDULE`. Runs forever until Ctrl+C.

### Step 3 — Open dashboard

In a separate terminal:

```bash
streamlit run reddit_tracker.py -- --dashboard
```

### Other commands

```bash
python reddit_tracker.py --once            # single poll right now
python reddit_tracker.py --sub python      # override subreddit
```

---

## 🤖 LLM Analysis (optional — run after backfill)

Processes all posts with `llm_done=0` and extracts **caption + topics** per post.
Model rotates across your `OPENROUTER_MODELS` list to spread cost.

```bash
# Check how many posts are pending analysis
python llm_analysis.py --status

# Process all pending posts
python llm_analysis.py

# Only image posts first (recommended for this sub)
python llm_analysis.py --type image

# Test on 100 posts first
python llm_analysis.py --limit 100

# Re-run any that errored
python llm_analysis.py --retry-failed
```


---

## 📈 Dashboard Features

| Chart | Description |
|---|---|
| 🌳 **Treemap** | Authors as tiles — size = post count |
| 🏅 **Top N Authors** | Ranked bar chart (adjustable) |
| 🔔 **Bell Curve** | Posts-per-author distribution vs normal curve |
| 📅 **Weekly Area** | Post volume over time by type |
| 🗓️ **Heatmap** | Activity by hour × day of week |
| 📈 **Score histogram** | How scores are distributed |
| 📆 **Monthly bar** | Month-by-month volume |
| 🥇 **Top 10 by score** | Highest scored posts |
| 📋 **Posts table** | Filterable full post list with links |

### Bell Curve interpretation

| Skewness | Meaning |
|---|---|
| < 0.5 | ✅ Even distribution — authors post similarly |
| 0.5 – 1.5 | 📊 Moderate skew — some power users |
| > 1.5 | ⚠️ Heavy skew — a few accounts dominate |

---

## 🗄️ Database Schema

### `posts` table

| Column | Type | Description |
|---|---|---|
| `id` | TEXT | Reddit post ID (primary key) |
| `subreddit` | TEXT | Subreddit name |
| `author` | TEXT | Reddit username |
| `title` | TEXT | Post title |
| `post_type` | TEXT | `image`, `text`, `link`, `gallery` |
| `url` | TEXT | Post URL |
| `score` | INTEGER | Upvotes |
| `upvote_ratio` | REAL | Upvote ratio (0–1) |
| `num_comments` | INTEGER | Comment count |
| `created_utc` | REAL | Unix timestamp |
| `flair` | TEXT | Post flair |
| `is_nsfw` | INTEGER | 1 if NSFW |
| `caption` | TEXT | LLM-generated description |
| `topics` | TEXT | LLM-generated tags |
| `llm_model` | TEXT | Model used for analysis |
| `llm_done` | INTEGER | `0`=pending, `1`=done, `-1`=failed |

### `poll_log` table

Tracks every poll run — timestamp, new post count, and source (`arctic_shift` or `praw`).

---

## 🔧 Tech Stack

| Tool | Purpose |
|---|---|
| `praw` | Reddit API (live polling) |
| `requests` | Arctic Shift API (backfill) |
| `sqlite3` | Local database |
| `streamlit` | Dashboard UI |
| `plotly` | Charts (treemap, heatmap, bell curve) |
| `scipy` | Normal distribution fitting |
| `croniter` | Cron schedule parsing |
| `python-dotenv` | `.env` config loading |
| OpenRouter | LLM gateway (Grok, GPT, Claude) |

---

## 🛠️ Troubleshooting


**Arctic Shift timeout during backfill**
→ It auto-retries. If persistent, reduce chunk size or run again — `INSERT OR IGNORE` means no duplicates

**OpenRouter 429 rate limit**
→ Increase `LLM_SLEEP_SEC=1.5` in `.env`

**`llm_done=-1` failures**
→ Run `python llm_analysis.py --retry-failed`

**Dashboard shows no data**
→ Run `--backfill` or `--once` first
