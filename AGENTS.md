# Repository Guidelines

## Project Structure & Module Organization
- `nba_producer.py` simulates live NBA games and pushes JSON payloads to Kafka.
- `nba_consumer.py` runs a Flask SSE dashboard (serves `templates/index.html` if present, otherwise falls back to `index.html`) and exposes `/stream` and `/api/games`.
- `docker-compose.yml` defines the Kafka broker, UI, and ZooKeeper services used by the simulator.
- `start.sh` offers an interactive launcher for common workflows; `requirements.txt` lists Kafka, Flask, and frontend dependencies.
- `QUICKSTART.md` focuses on operational walkthroughs, while `README.md` provides the architecture overview.

## Build, Test, and Development Commands
```bash
docker-compose up -d        # boot Kafka/ZooKeeper/UI locally
pip install -r requirements.txt
python nba_producer.py      # start the simulator
python nba_consumer.py      # start the Flask/SSE dashboard
./start.sh                  # menu-driven wrapper for the above
docker-compose logs broker  # inspect Kafka if producers fail
docker-compose down         # tear everything down
```

## Coding Style & Naming Conventions
- Follow PEP 8: 4-space indentation, 100-char soft limit, and snake_case for functions, variables, and Kafka topic aliases.
- Use descriptive constants for broker hosts, topics, and timing knobs; place them near `main()` for quick adjustment.
- Prefer f-strings for log lines such as `f"[{game_id}] {home} {home_score}..."`.
- Keep module responsibilities narrow: producer handles simulation only; consumer handles threading, SSE streaming, and templating.

## Testing & Verification
- No automated tests ship with this repo; validate changes by running the producer and consumer simultaneously and confirming updates at `http://localhost:5000` (or `5001` if overriding `app.run`).
- When changing Kafka settings, run `docker exec broker kafka-topics.sh --list --bootstrap-server localhost:9092` to ensure topics exist before testing.
- For UI tweaks, watch the browser console and the consumer stdout to confirm SSE events stream without serialization errors.
- Document any manual test steps you perform in PR descriptions so reviewers can repeat them quickly.

## Commit & Pull Request Guidelines
- The repository snapshot lacks prior Git metadata; adopt Conventional Commits (e.g., `feat: add custom pace slider`) to keep history searchable when this code is re-initialized.
- Scope each pull request to one feature or fix, include a short summary, screenshots or terminal captures for UI/log changes, and reference related issues.
- Describe configuration changes (ports, topic names, Docker env vars) explicitly so deployers can mirror your environment.
- Ensure CI or manual verification steps are listed before requesting review, and mention any follow-up tasks that remain open.
