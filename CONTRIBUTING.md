# Contributing

Thank you for considering a contribution.

## Development setup

1. Fork and clone this repository.
2. Create and activate a virtual environment.
3. Install dependencies from requirements.txt.
4. Start local infrastructure with Docker Compose.

## Pull request checklist

- Keep changes focused and small.
- Add or update tests for behavior changes.
- Run `pytest tests/ -v` before submitting.
- Update README when user-facing behavior changes.

## Branch naming

Use short descriptive branch names, for example:

- `feat/batch-insert-optimization`
- `fix/consumer-timezone-parsing`
- `docs/readme-quickstart`

## Commit messages

Use conventional style where possible:

- `feat: add ...`
- `fix: resolve ...`
- `docs: update ...`
- `test: add ...`

## Reporting issues

When filing bugs, include:

- Steps to reproduce
- Expected vs actual behavior
- Logs/screenshots
- OS, Python version, Docker version
