.PHONY: setup lint format test up down logs ps

setup:
	uv sync --extra dev

lint:
	uv run ruff check .
	uv run black --check .

format:
	uv run black .
	uv run ruff check --fix .

test:
	uv run pytest -v

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps
