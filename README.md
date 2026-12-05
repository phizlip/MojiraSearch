# MojiraSearch

Semantic search and duplicate detection for [Mojira](https://bugs.mojang.com) bug reports. Uses data from [mojira.dev](https://mojira.dev) and [Jira](https://bugs.mojang.com).

## Setup

Requires Python 3.10+ and Docker.

```sh
cp .env.example .env
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
docker compose up -d
```

Configure settings in `.env`, then start the indexer:

```sh
python -m indexer.worker
```

Start the web server in a separate terminal:

```sh
source venv/bin/activate
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

> [!WARNING]
> Building the initial index can take a long time. Indexing speed depends on the number of issues, the fetch rate limits and concurrency in `.env`, and how quickly your device runs the embedding model.

## Credits

- Issue data via [mojira.dev](https://github.com/misode/mojira.dev) by [Misode](https://github.com/misode)
- Icons and favicon by [Primer Octicons](https://primer.style/octicons/)
- Development assistance from Codex

## License

[MIT](LICENSE)
