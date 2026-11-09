# User actions, driver and migrator

This document fixes the two interfaces between your system and the coordinator's tests: the **user driver**, through which every load run and acceptance test acts as users, and the **migrator**, which loads the current system's data into your design. What each action means is defined by `FUNCTIONAL-SPEC.md`; this document fixes their names, arguments, results and how they are invoked.

## 1. How the driver is run

- Your `compose.yaml` defines a service named **`driver`**, in the compose profile `harness`, built from this repository. It listens on **TCP port 7700** on the same network as your serving services. The coordinator's harness reaches it at `http://driver:7700`.
- It runs outside the serving budget, limited to **`cpus: 1.0`** and **`mem_limit: 1g`**. Its CPU time is measured and reported.
- `GET /ready` answers `200` once your system is ready to serve every action, and `503` before that.
- `POST /act` performs one action, described below. The harness sends many concurrent requests on persistent connections; a feed-heavy load at 8× is about 2,000 actions per second, and at 24× about 6,600.

The rules from `README.md` apply: one simulated user is one client, with no state shared between users and no answers cached across requests; the driver only encodes and decodes; and no hidden retries. The driver may hold a credential per user (see section 6).

The driver may send each new request to any live part of your system. A request that fails is reported with its outcome and never resent, to the same part or to another.

## 2. The request and the answer

```json
POST /act
{
  "user": "[entity]",            // the acting user's ID; null only for register
  "action": "read_feed",
  "args": { … },                    // per action, below
  "key": "5b0f…",                   // the request key; present for every change
  "client_state": "…",              // only when retrying or looking up a request whose earlier answer carried one
  "deadline_ms": 500                // the time the harness will wait
}
```

The driver always answers HTTP `200` with:

```json
{
  "outcome": "ok",                  // or one of the outcomes in section 4
  "result": { … },                  // present when outcome is "ok"
  "client_state": "…"               // optional, see section 5
}
```

Any other HTTP status, a malformed answer, or no answer within `deadline_ms` (plus a small allowance) is recorded as a failure of that action.

**Deadlines the harness uses:** 500 ms for `read_feed`, 1,000 ms for every change, 5,000 ms for every other read.

## 3. Actions

IDs are the UUID strings of the current system's data (`users.id`, `posts.post_id`, `comments.comment_id`) for everything that exists in the export, and whatever your system returns for things created later. Every ID in the export keeps its value.

A **post reference** is `{"author_id": …, "post_id": …}`. A **comment reference** is `{"comment_id": …, "top_comment_id": …}`, where `top_comment_id` is the top-level comment of its thread (equal to `comment_id` for a top-level comment).

| Action | `args` | `result` when `ok` | Story |
|---|---|---|---|
| `register` | `handle`, `display_name` | `user_id` | U1 |
| `change_display_name` | `display_name` | `{}` | U2 |
| `delete_account` | — | `{}` | U3 |
| `lookup_user` | `user_id` | a **profile** | U4 |
| `lookup_handle` | `handle` | a **profile** | U4 |
| `follow` / `unfollow` | `target` (user ID) | `{}` | U5 |
| `block` / `unblock` | `target` (user ID) | `{}` | U6 |
| `list_following` | `cursor` (absent for the first page) | `users`: list of user IDs; `next_cursor` | U7 |
| `create_post` | `text`, `media` (string or null) | `post_id`, `created_at` | U8 |
| `delete_post` | `post` (post reference) | `{}` | U9 |
| `read_post` | `post` | `post`: a **post view** | U10 |
| `like` / `unlike` | `post` | `{}` | U11 |
| `comment` | `post`, `text` | `comment_id` | U12 |
| `reply` | `post`, `parent` (comment reference), `text` | `comment_id` | U12 |
| `delete_comment` | `post`, `comment` (comment reference) | `{}` | U13 |
| `read_comments` | `post`, `cursor` | `comments`: list of **comment views**; `next_cursor` | U14 |
| `read_replies` | `post`, `comment` (comment reference), `cursor` | `comments`; `next_cursor` | U14 |
| `read_feed` | `cursor` | `posts`: list of **post views**; `next_cursor`; `partial`; `incomplete` | U15 |
| `read_author_posts` | `author_id`, `cursor` | `posts`; `next_cursor` | U16 |
| `request_outcome` | `action`, `args` and `key` of the earlier request | `outcome` and `result` of that request | U17 |

**Views:**
- **Profile:** `user_id`, `handle`, `display_name`.
- **Post view:** `post_id`, `author_id`, `author_handle`, `author_display_name`, `text`, `media` (string or null), `created_at` (RFC 3339, millisecond precision), `like_count`, `viewer_liked`.
- **Comment view:** `comment_id`, `parent_id` (null for a top-level comment), `top_comment_id`, `placeholder` (boolean); and, only when `placeholder` is false, `author_id` and `text`.

**Order and paging:**
- `next_cursor` is an opaque string, or null on the last page. The harness passes it back unchanged as `cursor`, as the same user.
- `read_feed`: newest first by `created_at`, ties broken by `post_id` descending; 50 posts on every page except the last, unless the page is `partial` or `incomplete`. A continuation page holds only posts older than the previous page's last post.
- `read_author_posts`: the author's posts, newest first, any number per page.
- `read_comments`: the post's top-level comments, newest first, any number per page.
- `read_replies`: the given comment first, then everything below it in thread order: depth first, with each comment's direct replies oldest first. Any number per page.
- `list_following`: every user followed, in any order and any number per page, each exactly once across the pages.

**Rules that make an action `invalid`** (the current system's rules):
- a handle not matching `^[a-z0-9_]{3,32}$`, or already taken (including by a deleted account);
- a display name longer than 80 characters;
- post or comment text longer than 2,048 bytes of UTF-8; a media reference longer than 512 bytes;
- a reply below a comment already at depth 63 (top-level comments are depth 0), or to a deleted comment;
- following or blocking yourself; following more than 5,000 users.

`not_found` covers both "doesn't exist" and "not visible to you", identically. Deleting someone else's post or comment is `forbidden`.

## 4. Outcomes

`ok`, `invalid`, `not_found`, `forbidden`, `overloaded`, `unavailable`, `timed_out`, `restart_paging`. Their meaning is in `FUNCTIONAL-SPEC.md` section 1. The driver reports what the system answered: for example a system answer of "too busy" is `overloaded`, and a request still unanswered at `deadline_ms` is `timed_out`.

## 5. Retries and request outcomes

- A change is retried by sending the same `action`, `args` and `key` again. It must return the original outcome and result and never apply the change twice.
- `request_outcome` asks for the outcome of an earlier change by its key, without retrying it. If no change with that key has taken effect, its outcome is `not_found`.
- Only a change that took effect (`ok`) has a recorded outcome. Any other outcome had no effect, so a later retry is evaluated afresh.
- A key is used for one request only. Reusing a key for a different request is undefined.
- `register` is not covered by `request_outcome` (there is no user yet); it is resolved by retrying it with the same key.
- If any answer to a change carries `client_state`, the harness keeps it with that key and sends it back with every retry of that change and every `request_outcome` for it. This is the only state the harness keeps on the driver's behalf.

## 6. Users and credentials

The harness names the acting user by ID. How the driver authenticates as that user is your design: for example credentials provisioned for exported users at migration, or returned by `register`. A user's credential is never used for another user's action.

## 7. The migrator

- **Input:** an export of the current system's authoritative data, in a Docker volume named `synth-export`, mounted read-only at `/export`. A fresh export is generated for every run, anchored to that run's start, so its IDs and timestamps differ from run to run. It includes recent activity, such as deleted posts and comments, deleted accounts, and recorded request outcomes.
- **Layout:**
  - `/export/manifest.json` names each table with its columns, row count and SHA-256, and the export's anchor time.
  - One file per table, in PostgreSQL `COPY … TEXT` format (tab-separated, `\N` for null, no header), with rows sorted by primary key:
    - `handles.tsv` is the control database's `handles` table.
    - `users.tsv`, `follows.tsv`, `posts.tsv`, `likes.tsv`, `blocks.tsv`, `comments.tsv` and `request_results.tsv` are the union of the four shards' tables of those names.
  - Column definitions are those of `migrations/000_control.sql` and `migrations/001_schema.sql`. Nothing derived is exported (no feeds, counters, queues or partitions).
- **Invocation:** your `compose.yaml` defines a service named **`migrate`**, in the compose profile `migrate`, built from this repository. It mounts `synth-export` read-only at `/export`, and is limited to `cpus: 1.0` and `mem_limit: 1g`, outside the serving budget. The coordinator runs, on a clean project:
  1. `docker compose up -d` (your serving services, with empty data);
  2. `docker compose run --rm migrate`, which must exit with status 0;
  3. `docker compose --profile harness up -d driver`, then waits for `GET /ready`.
- **Time limit:** from the start of step 2 until `/ready` answers `200`, at most **5 minutes** (`FUNCTIONAL-SPEC.md` section 6).
- **A sample export** for your own probes is in the Docker volume `synth-export-sample`, in the same format. Your runs must not depend on its particular contents.
