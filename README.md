# Bandwidth Manager

A Docker-based background download generator with a password-protected web UI. It consumes a configurable share of a home Internet connection for a chosen duration, then stops automatically.

> Important: This application generates traffic from the host where it runs. It does not configure router QoS or guarantee an exact reduction in throughput for every device. Actual impact depends on the router, DSL line, other traffic, and download-source performance. Use it responsibly and monitor your connection.

## Features
- HTTP Basic Authentication for the dashboard
- Target load from 0 to 16 Mbit/s
- Start, stop, and timed runs (minutes)
- Live status, measured download rate, transferred data, and remaining time
- Rotating downloads from configurable public test-file sources
- Docker Compose deployment

## Quick start
1. Clone this repository.
2. Copy the environment template: `cp .env.example .env`
3. Edit `.env` and set a strong admin password.
4. Start the service: `docker compose up -d --build`
5. Open `http://YOUR_SERVER:8090` and sign in.

## Configuration
| Variable | Default | Description |
|---|---|---|
| `ADMIN_USER` | `admin` | Dashboard username |
| `ADMIN_PASSWORD` | unset | Required dashboard password |
| `PORT` | `8090` | Published web port |
| `MAX_MBIT` | `16` | Maximum requested rate |
| `WORKERS` | `4` | Concurrent download workers |
| `SOURCE_URLS` | built-in list | Comma-separated public download URLs |

The service refuses to start without `ADMIN_PASSWORD`. Do not expose the dashboard directly to the Internet; use a trusted LAN or a reverse proxy with TLS.

The application repeatedly downloads chunks from configured public test-file endpoints, rotates sources when requests fail, and rate-shapes aggregate consumption. The target is a requested load, not a guarantee: source servers and the DSL line may deliver less. Downloaded content is discarded, not stored.

## License
MIT
