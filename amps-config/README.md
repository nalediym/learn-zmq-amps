# AMPS Configuration

This directory contains the AMPS server configuration used by the Lima VM.

## File: `amps-config.xml`

Defines StreamWars topics:

| Topic | Key | Purpose |
|-------|-----|---------|
| `videos` | `/video_id` | YouTube video stats |
| `channels` | `/channel_id` | YouTube channel stats |
| `artists` | `/artist_id` | Aggregated artist stats |
| `milestones` | `/event_id` | Milestone events |

## Ports

| Port | Use |
|------|-----|
| 9007 | AMPS client connections (JSON over TCP) |
| 8085 | Admin web UI |

## Usage

This config is automatically copied into the Lima VM when you run:

```bash
just amps-start
```

To modify the config:
1. Edit `amps-config.xml`
2. Restart AMPS: `just amps-stop && just amps-start`

Or delete and recreate: `just amps-delete && just amps-start`
