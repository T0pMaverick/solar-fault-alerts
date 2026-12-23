# Solar fault alerts

Checks a solar system every 60 seconds. When something goes wrong, it sends one clear message to your phone: what happened, in plain words, and what to do about it.

Built for GoodWe inverters, using the owner's own account on the SEMS monitoring portal.

## The problem

An inverter reports faults as codes such as `E-G2-9-17-ET`. One power cut can set off several codes at once, and the codes mean nothing to a homeowner. By the time somebody opens the portal, a day of generation may be lost.

## What it does

| Step | What happens |
|---|---|
| Poll | Reads active alarms every 60 seconds (adjustable while running) |
| Translate | Turns each code into a name, a plain explanation and simple steps |
| Group | Combines codes that describe the same event into one alert |
| Alert | Sends a push message, with email and SMS as options |
| Remind | Repeats while the fault lasts, then says when it clears |
| Keep | Stores faults and settings in PostgreSQL, so a restart loses nothing |

A web dashboard shows current faults, history and generation.

## Run it

```
pip install -r requirements.txt
cp .env.example .env        # add your own details
uvicorn app.main:app --port 8000
```

You need Python 3.11 or newer, a PostgreSQL database and a SEMS account.

Alerts use [ntfy.sh](https://ntfy.sh). Anyone who knows a topic name can read it, so choose one that is hard to guess.

**Before you put it online:** the dashboard and settings have no login. Keep the app on a private network, or add a login first.

## Tests

```
pip install pytest
python -m pytest
```

The tests cover the grouping and alert rules. They need no account, database or network.

## About this copy

This is a cleaned copy of a private project, shared for reading. Setup details, credentials and history from the original are not included. Not affiliated with GoodWe.
