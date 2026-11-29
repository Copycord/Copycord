---
sidebar_position: 1
title: Dashboard Overview
---

# Web Dashboard Overview

Copycord's web dashboard is a modern, feature-rich interface for managing all aspects of your server cloning setup. Access it at **http://localhost:8080** (or your configured port).

## Dashboard home

The **Configuration** page is the main dashboard page. It holds these cards:

- **Bots**: start and stop the bots and see whether they are running
- **Global Configuration**: tokens and settings that apply to every mapping
- **Cloning Configuration**: your guild mappings, where you add, edit, pause and delete them
- **Notifications**, **Sync Settings** and **Proxy**: settings cards for each of those areas

The top of the page also has links to GitHub, the Discord server and the donation page.

## Navigation

The dashboard sidebar has these pages:

| Page | Purpose |
|------|---------|
| **Configuration** | Bot status, global config, guild mappings, start/stop |
| **Channels** | View and customize cloned channel names, orphan detection, backfill |
| **Guilds** | Browse all servers your self-bot is in, export messages |
| **Forwarding** | Set up message forwarding to Telegram, Pushover, etc. |
| **Scraper** | Member scraper tool for exporting user data |
| **System** | Version info, database backups |
| **Logs** | Event logs  |

## Authentication

If you set a `PASSWORD` environment variable (or configured it in `.env`), you'll need to log in before accessing the dashboard. The session persists via a secure cookie.

To change or remove the password:
- **Docker**: Edit the `PASSWORD` environment variable in `docker-compose.yml`
- **Manual**: Edit `PASSWORD` in `code/.env`

## Starting and stopping bots

The dashboard provides a **Start** button for both the server and client bots. Both must be running for cloning to work. Status chips show green "running" or red "stopped" with live uptime tracking.

Valid tokens are required to start.

### Add Bot to Server

Once your bot token is validated, an **Add Bot to Server** button appears next to the Start button. Click it to open Discord's bot authorization page with the correct permissions pre-configured — no need to manually build an invite URL.

## Global configuration

The Global Configuration card lets you set core settings:

- **SERVER_TOKEN** / **CLIENT_TOKEN** — Your Discord bot and account tokens
- **COMMAND_USERS** — User IDs allowed to run slash commands
- **LOG_LEVEL** — `INFO` or `DEBUG`
- **AUTO_START** — Automatically start bots when Copycord launches (requires valid tokens)
- **MAX_LOG_SIZE_MB** — Maximum log file size before old entries are pruned (default: 10 MB, set to 0 to disable)

## Log viewer

Click **View server logs** or **View client logs** on the Bots card to open the log viewer. Features:

- Real-time log streaming
- Search/filter logs
- **Clear logs** button to wipe the selected log file (with confirmation)

## Real-time updates

The dashboard uses WebSocket connections for real-time updates. You'll see live status changes, log streaming, and operation progress without needing to refresh the page.
