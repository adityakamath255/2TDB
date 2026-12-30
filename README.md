# 2TDB

2TDB is a bitemporal key-value store served over HTTP. It records when each value was true (valid time) and when the store learned it (transaction time), so it can answer both "what was true on 1 March?" and "what did we believe on 5 March?". Nothing it records is lost. A correction is a new event that edits a key's timeline, and what an earlier event reads never changes. It runs on Postgres, keeps each tenant's history apart with row-level security, and can search facts by meaning with pgvector. The repository also holds a customer-support agent on Claude Haiku 5.5 whose only memory is a 2TDB store, and an evaluation comparing it with plain retrieval-augmented generation and with putting every message in the prompt.

The earlier Rust library, an embedded store on SQLite, is on the [`rust`](https://github.com/adityakamath255/2TDB/tree/rust) branch. Its predecessor in Python is [TTDB](https://github.com/adityakamath255/TTDB).

## Demo

The demo page at https://adityakamath255.github.io/2TDB/ charts each of one customer's facts over valid time and recording events, and queries the live API at the point you pick. If the browser can't get an answer from the API, the page shows a saved one and says so. The agent recorded the facts from the evaluation's 26 messages as 24 events, including corrections, back-dated moves and scheduled changes. The customer and its contact details are invented.

The API runs at https://2tdb.duckdns.org. To call it yourself, open https://2tdb.duckdns.org/docs, choose Authorize and paste the key below, or use curl. The key is public on purpose. It reads only the demo tenant and can't commit.

```sh
KEY=2tdb_6a596f0e533c047d5e5828f6de4c398934073dd02a8c2f84ee7851a603b21f10
curl -H "Authorization: Bearer $KEY" https://2tdb.duckdns.org/state
curl -H "Authorization: Bearer $KEY" "https://2tdb.duckdns.org/history?key=email"
curl -H "Authorization: Bearer $KEY" "https://2tdb.duckdns.org/value?key=city&valid_at=2026-03-01T00:00:00Z"
```

Valid times follow the messages' dates; commit times are when the seed ran, on 30 December 2026.

## Usage

Start Postgres and the API, then create a tenant and a key:

```sh
docker compose up -d --wait
docker compose exec db psql -U postgres -d pg2tdb -c "INSERT INTO tenants (name) VALUES ('acme')"
KEY=$(docker compose exec db psql -U postgres -d pg2tdb -Atc "SELECT create_api_key(1, true)")
```

`create_api_key(tenant, writable)` returns the key once; the database keeps only its SHA-256 hash. A key made with `writable` false can read but not commit.

Record that a customer lived in Mumbai from January and moved to Pune in October:

```sh
curl -X POST localhost:8000/events -H "Authorization: Bearer $KEY" -H 'content-type: application/json' -d '{
  "source": "msg-1",
  "edits": [
    {"op": "set", "key": "city", "from": "2026-01-01T00:00:00Z", "value": "Mumbai"},
    {"op": "set", "key": "city", "from": "2026-10-01T00:00:00Z", "value": "Pune"}
  ]}'
```

The customer then says they moved in September, not October. Move the start, naming the event the correction was based on:

```sh
curl -X POST localhost:8000/events -H "Authorization: Bearer $KEY" -H 'content-type: application/json' -d '{
  "source": "msg-2",
  "based_on": 1,
  "edits": [{"op": "move", "key": "city", "from": "2026-10-01T00:00:00Z", "to": "2026-09-01T00:00:00Z"}]}'
# {"event":2,"timelines":{"city":[{"from":"2026-01-01T00:00:00Z","value":"Mumbai","event":1,...},{"from":"2026-09-01T00:00:00Z","value":"Pune","event":2,...}]}}
```

Read it back now, and at a valid time in June:

```sh
curl "localhost:8000/value?key=city" -H "Authorization: Bearer $KEY"
# {"snapshot":{"event":2,"valid_at":"2026-11-26T08:03:32.432645Z"},"key":"city","value":"Pune"}
curl "localhost:8000/value?key=city&valid_at=2026-06-01T00:00:00Z" -H "Authorization: Bearer $KEY"
# {"snapshot":{"event":2,"valid_at":"2026-06-01T00:00:00Z"},"key":"city","value":"Mumbai"}
```

Every read of a snapshot returns its coordinates, and passing those coordinates back repeats the read exactly. The interactive API documentation is at `localhost:8000/docs`.

## Model

A store is a log of events. Each event has a number (1, 2, 3, ... per tenant, without gaps), the time it was committed, and a source naming where it came from, and applies one or more edits. A key's timeline is a series of runs: each gives the key a value, or no value, from its start until the key's next run starts. Values are booleans, 64-bit integers, finite floats or strings.

An edit changes one key's runs and names the starts it touches:

- `Set(key, start, value)` starts a run, splitting the run in force at `start` or replacing the one that starts there. A `None` value ends the key from `start`.
- `Move(key, start, to)` moves a run's start, though not onto or past another run's start.
- `Remove(key, start)` removes a run, so the run before it lasts until the next one starts.

A commit's edits apply in order, all or nothing, as one event; then each run equal to the run before it merges into it. An edit that names a start with no run, or changes the key's value at no valid time, is refused, and so is a commit whose edits cancel out. A commit may name the event its writer read as `based_on`, and is refused if one of its keys has been edited since.

So a change ("moved to Pune in October") sets a later start and leaves the past alone, a corrected value ("the plan was pro, not free") sets the same start again, and a corrected date ("we moved in September, not October") moves the start. Superseded runs stay in the history.

A snapshot fixes both axes: which events count (all of them, the first N, or those committed by a wall-clock time) and the valid time to read at. A key's value at a snapshot comes from the run, as those events left the timeline, that starts latest at or before the read time.

## Why corrections are edits

A simpler model only ever adds facts: each says "from this date, the key has this value", and a read takes the one with the latest start, or the latest recorded if two share a start. 2TDB worked this way until December 2026. A fact couldn't be withdrawn in that model, only covered by another, and covering one takes a copy that can go stale:

1. A customer is on the free plan from 10 January and will move to enterprise on 1 October.
2. The move slips to 15 October. To cover the enterprise fact at 1 October, the store records "free" there again, and enterprise at 15 October.
3. The customer then says the first plan was a trial, not free. Recording "trial" at 10 January corrects January to September, but 1 to 14 October still reads "free", from the copy.

Now step 2 moves the start of the enterprise run and copies nothing, so the correction in step 3 reaches every day up to 15 October. The evaluation's "stacked" cases test this.

The cost is one kind of update: a correction marks the old run as withdrawn, where the simpler model only inserted rows. Allowing only inserts protected less than it seemed to: a role that can insert a fact under an old event's number can change what that event reads. The database instead ties every write to the event its own transaction appends, as described under Storage.

## API

Reads take a snapshot as query parameters: `event` or `known_at` for the transaction axis (default: the latest event), and `valid_at` for the valid axis (default: the moment the snapshot stands for, which is the chosen event's commit time, the `known_at` time, or now for the latest event). Event 0 is the empty store before the first event, and reads at now by default. Timestamps must carry a UTC offset, and unknown parameters are rejected.

| Endpoint | Returns |
|---|---|
| `POST /events` | applies `{"source", "based_on", "edits": [...]}` as one event, and returns its number with each edited key's runs right after it; `based_on` is optional |
| `GET /events/{id}` | an event's number, commit time and source |
| `GET /value?key=` | a key's value at a snapshot |
| `GET /blame?key=` | the run that decides that value, with its event and source |
| `GET /timeline?key=` | a key's runs as of a snapshot's event, at every valid time |
| `GET /history?key=` | every run of a key ever recorded, with the event that withdrew it, if one has |
| `GET /state` | every key's value at a snapshot |
| `GET /search?q=&limit=` | the values at a snapshot closest in meaning to `q`, if search is on |
| `GET /changepoints` | every valid time at which some key changes |
| `GET /diff` | how two snapshots differ, given as `from_event`, `to_valid_at`, and so on |
| `GET /keys` | every key that ever had a run |

Edits are `{"op": "set", "key", "from", "value"}` (a `null` value ends the key), `{"op": "move", "key", "from", "to"}` and `{"op": "remove", "key", "from"}`. A run's `from` is its start. A refused edit, edits that change nothing together, and a key edited after `based_on` get 409 with the reason, and commit nothing.

A commit may carry an `Idempotency-Key` header of up to 255 characters, such as a UUID, so that a client can retry it after a timeout. Repeating the request with the same key returns the first attempt's response and commits nothing. Using the key for a different request is rejected with 422. Valid times compare as instants, so `+05:30` and `Z` for the same moment make the same request. Keys belong to a tenant and are stored with their events, so they never expire.

The API calls a Python library, imported as `py2tdb` because a module name can't start with a digit. Its `Store` and read-only `Reader` offer the same operations.

## Storage

Each run is a row naming the event that added it and, once a later event replaces, moves, removes or merges it, the event that withdrew it. A snapshot reads the runs added by its last event and not withdrawn by then. Rows are never deleted, and the only change to one is filling in the event that withdrew it. An exclusion constraint keeps at most one run of a key at each start at any event. The service logs in as a role that may only read, append the tenant's next event, and add or withdraw runs for the event its own transaction appended, all within the tenant set for the transaction. So a missing filter can't leak another tenant's rows, and once an event is committed, nothing the service does changes what it reads. Commits for one tenant take turns under an advisory lock, which keeps event numbers in commit order and commit times non-decreasing. A retry that arrives while its first attempt is still committing waits for the lock and then finds that attempt's event. Values sit in typed columns with CHECK constraints, so the database can't hold a value that contradicts its type.

The database owner can erase data that must not be kept. `erase_key(tenant, key)` deletes a key's runs and records the erasure as an event, and `erase_tenant(tenant)` deletes a tenant with its history and API keys. Erasing a key also empties the stored hashes of the requests that changed it, since a hash could confirm a guess at an erased value; retrying such a request then fails as a reused idempotency key.

With search on, the default, each run's text (`key: value`) is embedded with all-MiniLM-L6-v2 when it is committed, into a table beside the log. Search ranks only the runs that decide each key at the snapshot, so it can search what was known at any point.

`PY2TDB_SEARCH=off` in `.env` builds the image without the model, and `/search` then answers 503. The image is 217 MB instead of 715 MB, and the running app uses about 50 MB of memory instead of 200 MB. Commits through the API then store no embeddings. To turn search on later, remove the setting, run `docker compose up -d --build`, and embed the facts committed in the meantime. The command logs in as the database owner, whose password is `POSTGRES_PASSWORD`:

```sh
docker compose exec app /app/.venv/bin/python -m py2tdb.embedding postgresql://postgres:postgres@db/pg2tdb
```

Until it has run, `/search` answers 503 with a message naming the command. Rerunning it embeds only what is still missing.

## Agent and evaluation

`py2tdb.agent` is a support agent built with LangChain's `create_agent` on Claude Haiku 5.5. It handles each message without chat history and reaches the store only through the HTTP API, with the customer's API key. Its tools read every fact on a date (`facts`), a key's runs (`timeline`), every run a key ever had, including withdrawn ones (`history`) and facts by meaning (`search`). `edit` commits set, move and remove edits as one event with the message ID as the source, and gets back the edited keys' timelines or the reason for a refusal. The tools take and show valid times as dates, which they send as midnight UTC. Facts are restricted to a fixed list of typed attributes plus free-text notes. The agent's libraries are an optional extra, `2tdb[agent]`: `uv run` installs them in this repository, and the server image leaves them out.

The evaluation feeds 26 messages from one customer, January to October 2026, to the agent and to two baselines that store the raw messages. The RAG baseline answers from the five messages closest by meaning, and the all-messages baseline from all of them. The messages include changes, back-dated and scheduled facts, and eight corrections. All three then answer 24 questions: about current facts, facts at an earlier date, and what the records said before a correction. Answers are compared exactly after normalising case, spacing and punctuation.

| System | current | past | corrected | All | Median s per question | $ per question | $ to ingest |
|---|---|---|---|---|---|---|---|
| 2TDB agent | 24/24 | 24/24 | 24/24 | 72/72 | 2.2 | 0.00056 | 0.0223 |
| RAG baseline | 24/24 | 12/24 | 21/24 | 57/72 | 1.1 | 0.00008 | 0.0000 |
| All-messages baseline | 24/24 | 24/24 | 24/24 | 72/72 | 1.2 | 0.00018 | 0.0000 |

Counts are over three repeats on 30 Dec 2026. Ingesting means reading the 26 messages, once per repeat. The agent runs the model on each one, while the baselines run it only to answer. The RAG baseline's 15 misses are five questions it answered "unknown" in all three repeats. For each of them, five-message retrieval leaves out a message the answer needs, and for three it leaves out the first message.

The all-messages baseline is as accurate as the agent here, faster and cheaper. All 26 messages fit in a short prompt. That prompt grows with every message, while the agent reads only the facts it asks the store for; the evaluation has no history long enough to show whether that makes a difference.

The evaluation also checks the agent's corrections directly, in 24 cases. Each records a customer's history through the API, has the agent handle new messages, then reads the store at the dates that matter. Most cases are one message: a change, a wrong value, a wrong date, a schedule that slipped, something that never happened or that stopped, a temporary discount, a correction of an earlier correction, the same on a timeline of 24 runs, two at once, and vague wording ("it happened the week after"). The last is one customer's 15 messages, whose corrections build on each other. Over three repeats on 30 Dec 2026, all 279 reads were right. A run on 6 Dec 2026 missed one of the 279, on "Small fix: we have 11 seats in total, not 12": the agent set 11 from the message's date instead of correcting the run that held 12. The agent's 38 messages cost $0.0374 per repeat.

Run both with:

```sh
docker compose up -d --wait db
ANTHROPIC_API_KEY=... uv run python -m evaluation.run
```

## Deployment

The demo runs on Google Cloud's free-tier e2-micro VM (2 shared vCPUs, 1 GB of memory, a 30 GB standard disk) in us-central1, with Debian 13, Docker from Docker's own repository and a 2 GB swap file. It runs the same `compose.yaml` with the `public` profile, which adds Caddy to serve HTTPS and renew the certificate. A `.env` file next to `compose.yaml` sets:

```sh
COMPOSE_PROFILES=public
DOMAIN=2tdb.duckdns.org
POSTGRES_PASSWORD=...
PY2TDB_APP_PASSWORD=...
PY2TDB_CORS_ORIGIN=https://adityakamath255.github.io
```

`PY2TDB_CORS_ORIGIN` lets the demo page, which GitHub Pages serves from `docs/` on `main`, call the API from a browser. The page quotes each fact's source message from `docs/messages.json`, a copy of the scenario's messages that a test keeps equal to them. The chart, the history table and the saved answers come from `docs/saved.json`, which `evaluation.export` writes.

Then `docker compose up -d --build` starts it, and `git pull` with the same command updates it. The firewall opens ports 80 and 443; Postgres listens only on the VM itself. Building the image on the VM took over 10 minutes, and 22 minutes when the dependencies had changed; it peaked at 642 MB of memory. While running, the three containers leave about 290 MB free, with 150 MB in swap.

The demo tenant is seeded from a laptop through the public API with a writable key for that tenant, so the Anthropic key never reaches the VM:

```sh
PY2TDB_API_KEY=... ANTHROPIC_API_KEY=... \
    uv run python -m evaluation.seed https://2tdb.duckdns.org
```

After seeding, save the page's copy of the data. The public read-only key is enough, and `--check` compares the file with the API instead of writing it:

```sh
PY2TDB_API_KEY=... uv run python -m evaluation.export https://2tdb.duckdns.org
```

## Tests

```sh
docker compose up -d --wait db
uv run pytest
```

The tests drop and recreate a database named `pg2tdb_test` on that server, and run the agent against a scripted model, so they need no API key.

CI runs the same tests on pushes to `main` and on pull requests, after `uv run ruff format --check .`, `uv run ruff check .` and `uv run pyright`.

## Limitations

- Search ranks every key's current fact without an index, so its cost grows with the number of keys in a tenant, like `state` (about 20 ms at 1,000 keys).
- A read walks past every withdrawn run that starts between the run it wants and the read time. At 1,000 keys of 200 runs, `state` took 19 ms with none withdrawn, 20 ms with every other run withdrawn, and 43 ms with each key's latest 100 withdrawn. Replacing a run's value doesn't add to this, only removing, moving or merging runs.
- One tenant's commits run one at a time, so a stuck writer holds up that tenant until it times out.
- The evaluation is one scripted customer and 24 questions. The correction cases were also used to choose the correction model and write the agent's prompt, so they test the situations it was designed for rather than unseen ones. Its history is short enough to put in the prompt whole, which answers every question too, so it doesn't show that the store makes answers more accurate than that.
- The agent sometimes records a correction as a change from the day the customer sent it. In the demo it did this for two of the eight: the current values are right, but the mistyped email address still reads for one day and the wrong phone number for 13. No evaluation question checks this, and the email case happened in all three repeats.
- The evaluation asks about the transaction axis only relative to a correction ("before the customer corrected it"), never as of a date. The agent's tools see each fact's source message but not when it arrived, and commit times are when the evaluation ran.
- The agent's facts come from a fixed attribute list; anything else goes into free-text notes.
- The agent doesn't send `based_on`, so two messages from one customer handled at the same time could each edit from a read the other has outdated. The evaluation and the seed handle one message at a time.
- The demo is one small VM with no backups and no rate limit, so anyone with the public key can read the demo tenant as often as they like.
