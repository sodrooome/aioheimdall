.DEFAULT_GOAL := help
.PHONY: help test format build publish-test publish

# Show the available commands
help:
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Run the tests
test:
	uv run --no-project python -m unittest discover -s tests -v

# Format the code with ruff
format:
	uvx ruff format --line-length 120 aioheimdall tests

# Build the sdist and wheel into a fresh dist/
build:
	rm -rf dist
	uv build
	uvx twine check --strict dist/*

# Both publish commands read the API token from UV_PUBLISH_TOKEN
# TestPyPI and PyPI use separate accounts and different tokens of mine
publish-test: test build
	uv publish --publish-url https://test.pypi.org/legacy/

# Test, build and upload to PyPI
publish: test build
	uv publish
