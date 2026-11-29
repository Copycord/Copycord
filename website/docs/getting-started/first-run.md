---
sidebar_position: 5
title: First Run
---

# First Run

Now that Copycord is installed, let's configure it and create your first server clone.

## 1. Open the dashboard

Open your browser and go to:

```
http://localhost:8080
```

If you set a password during installation, you'll see a login screen. Enter the password you configured.

## 2. Enter your tokens

On the main dashboard page, you'll find fields to enter your tokens:

1. **Server Token** — Paste the **bot token** from the Discord Developer Portal
2. **Client Token** — Paste the **user token** you extracted from your browser

Click **Save** to store the tokens.

## 3. Set command users

In the dashboard settings, add your Discord user ID to **Command Users**. This authorizes you to use Copycord's slash commands in your clone server.

:::tip How to find your Discord user ID
1. Open Discord Settings → Advanced → Enable **Developer Mode**
2. Right-click your username anywhere in Discord
3. Click **Copy User ID**
:::

## 4. Add your bot to the clone server

Once your tokens are saved and validated, an **Add Bot to Server** button appears on the dashboard. Click it to invite your bot to your clone server with the right permissions — no need to manually build an invite URL.

## 5. Start the bots

Click the **Start** button to launch both the server bot and client bot. The status chips will show green "running" when both are connected.

## 6. Create a guild mapping

A **guild mapping** links a source server to your clone server:

1. Open the **Configuration** page and, in the **Cloning Configuration** card, click the **+** tile (**Add new mapping**). Mappings are not created on the Guilds page.
2. Optional: enter a **Mapping Name**.
3. In **Host Guild**, enter the ID of the server you want to clone (your user account must be a member of it).
4. In **Clone Guild**, enter the ID of your clone server (the empty server where your bot is).
5. Click **Save Mapping**.

## 7. Watch the magic

Once the mapping is created and both bots are running, Copycord will:

1. **Scan** the source server structure
2. **Create** matching channels, categories, and roles in the clone
3. **Start forwarding** new messages in real time

You'll see activity in the dashboard logs and messages appearing in your clone server.

## What's next?

Now that your first clone is running, explore these features:

- **[Backfill history](/docs/dashboard/backfill)** — Import old messages from before you set up Copycord
- **[Configure filters](/docs/dashboard/filters)** — Choose which channels to include or exclude
- **[Customize cloning options](/docs/configuration/cloning-options)** — Fine-tune what gets synced
- **[Set up forwarding](/docs/dashboard/forwarding)** — Send messages to Telegram or other services
- **[Learn slash commands](/docs/commands/overview)** — Manage your clone from within Discord

:::tip Multiple servers
You can create as many guild mappings as you need. Each mapping needs its own clone server, so Copycord can clone several source servers simultaneously, each into its own clone server.
:::
