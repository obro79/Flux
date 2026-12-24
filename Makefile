.PHONY: run infra down test lint clean smoke smoke-kafka prod-up prod-down prod-logs prod-smoke

run:
	docker compose up -d
	uv run run.py

infra:
	docker compose up -d

down:
	docker compose down

test:
	uv run pytest

lint:
	uv run ruff check .

clean:
	docker compose down -v

test-ws:
	websocat ws://localhost:8000/indicators/BTC-USD

test-api:
	curl "http://localhost:8000/candles/BTC-USD/1m?exchange=coinbase&limit=3"

smoke:
	uv run python -m scripts.local_integration_smoke

smoke-kafka:
	uv run python -m scripts.kafka_smoke --exchange coinbase --product-id BTC-USD --count 3 --age-seconds 70

prod-up:
	docker compose -f docker-compose.prod.yaml --env-file .env.production up -d --build

prod-down:
	docker compose -f docker-compose.prod.yaml --env-file .env.production down

prod-logs:
	docker compose -f docker-compose.prod.yaml --env-file .env.production logs -f --tail=100

prod-smoke:
	@set -eu; \
	domain=$$(docker compose -f docker-compose.prod.yaml --env-file .env.production exec -T caddy printenv API_DOMAIN); \
	test -n "$$domain"; \
	for path in health ready markets; do \
		status=$$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "https://$$domain/$$path"); \
		printf '/%s HTTP %s\n' "$$path" "$$status"; \
		test "$$status" = 200 || exit 1; \
	done

.PHONY: demo benchmark capture verify-routing

# Offline checks for the supplied recordings. No project environment or downloads.
PYTHON ?= python3
verify-routing:
	@$(PYTHON) -B -S -m scripts.verify_policy_study web --repeat
	@$(PYTHON) -B -S -m scripts.policy_timing docs/results/policy-repeat-collection.json \
		--plan docs/results/policy-repeat-plan.json --recorded-sources --brief
	@node scripts/verify_execution.mjs web/router-example.json
	@node scripts/verify_execution.mjs web/router-decision-example.json
	@node --test --test-reporter=spec tests/browser/decision-figure.test.js \
		tests/browser/policy-recordings.test.js tests/browser/router-execution-oracle.test.js \
		tests/browser/router-quote-parity.test.js tests/browser/router-endurance.test.js

demo:
	uv run --no-project --python 3.12 --with pydantic==2.12.5 python -m scripts.replay_report

benchmark:
	uv run python -m scripts.benchmark --events 1000000 --runs 3

capture:
	uv run python -m scripts.capture --seconds 60 --output trades.csv
	uv run python -m scripts.replay_report trades.csv -o captured.html

.PHONY: research

# Which exchange moves first? On made-up quotes, with the truth beside each estimate. See research/README.md
research:
	uv run --group research python -m research.study
