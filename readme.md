# Ultimate Scraper Bot

Merged bot: single-page HTML deobfuscation (from bot 1) + BFS crawler + deep endpoint finder + archive v2 (from bot 2) + stats/admin/broadcast.

## Railway deploy

1. Push all 5 files to GitHub.
2. Railway → New Project → Deploy from GitHub.
3. Variables:
   - `BOT_TOKEN` — fresh token from @BotFather (**REQUIRED**)
   - `ADMIN_ID` — your Telegram user ID (optional)
   - `DB_PATH` — `/data/bot.db` if you attach a volume (optional)
4. (Optional) Volume at `/data` for persistent SQLite.
5. Deploy — logs show `🤖 Ultimate Scraper Bot starting...`

## Local

```bash
export BOT_TOKEN="fresh_token"
export ADMIN_ID="123456789"
python main.py
