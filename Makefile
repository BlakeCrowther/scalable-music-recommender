# Command surface for STANDARDS.md section 3. Every target runs through uv.
.PHONY: bootstrap dev format lint typecheck test verify

bootstrap:
	uv sync --locked

# Spark and the notebooks run in the JupyterLab container that launch.sh starts (needs Docker).
dev:
	./launch.sh

format:
	uv run ruff check --fix .
	uv run ruff format .

lint:
	uv run ruff check .
	uv run ruff format --check .
	tools/check-doc-frontmatter .

typecheck:
	uv run pyright

test:
	uv run pytest

verify: lint typecheck test
