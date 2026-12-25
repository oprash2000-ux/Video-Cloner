# Telegram Video Cloner (Render Free Tier)

Single-worker, Finish-First Telegram video cloner with a clean single-message Bot Dashboard.

## Environment Variables (Set on Render)
- `BOT_TOKEN` - From @BotFather
- `API_ID` - From https://my.telegram.org
- `API_HASH` - From https://my.telegram.org
- `SESSION_STRING` - Generated locally using `gen_session.py`
- `MONGO_URI` - MongoDB Atlas connection string
- `ADMIN_ID` - Your numeric Telegram user ID
- `PORT` - Optional (Render sets this automatically, default 10000)

## Quick Deploy Steps
1. Run `python gen_session.py` locally to get your `SESSION_STRING`.
2. Push these files to a private GitHub repo.
3. On Render, create a new **Web Service** (Free Tier) connected to the repo.
   - Build Command: `pip install -r requirements.txt`
   - Start Command: `python main.py`
4. Add all Environment Variables above in Render.
5. Add an **UptimeRobot** HTTP monitor to `https://<your-render-url>/health` every 5 minutes.
6. Open your Bot chat on Telegram and send `/start`.
