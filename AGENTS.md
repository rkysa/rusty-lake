# Developing rusty-lake

## Roles: lead and workers

These roles apply only when herdr is available (`herdr status server` reports `running`). Otherwise (CI, outside contributors, machines without herdr), skip this section and follow the rest of the file.

Your checkout decides your role, and this rule overrides any memory that suggests otherwise. The **primary checkout** is `$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")`, which resolves the same from the primary checkout and from any worktree. The agent in the primary checkout (where `git rev-parse --git-dir` equals `git rev-parse --git-common-dir`) is the **lead**. An agent in a linked worktree is a **worker**.

- **Lead.** The user (the human who reviews and merges PRs) talks to the lead. The lead does not change repository files itself; it may read, investigate, answer questions and inspect local services. It always uses the herdr TUI CLI (`herdr ...`), even inside herdr desktop; desktop (`hc`, `herdr-app`) has no worktree command, so don't use it for this workflow. For each change it follows the [lead procedure](#lead-procedure):
  1. Creates a herdr worktree in herdr's default location. Never pass `--path` or use other worktree tools. Links the primary checkout's git-ignored local config into it when present: `dopbase.json` (which Dopbase environment holds the PostgreSQL and embedding settings), or `.env` on a machine without Dopbase, and `.pi` (project pi config and subagent profiles). Unsets the branch's upstream so a bare `git push` cannot target `main`.
  2. Exports `CARGO_TARGET_DIR` as the shared target (see [Builds and verification](#builds-and-verification)) in the worker's pane, then starts a worker agent there and gives it a task file stating its role, branch, task and delivery.
  3. Relays the user's PR feedback to that worker and schedules Cargo builds and turns on local services. Before reporting a PR link to the user, it reviews the diff itself and lists the worker's judgment calls.
  4. When the user says the PR is merged, stops the worker, removes the worktree, deletes the local branch and fast-forwards `main`.

  The lead keeps the primary checkout on a clean `main` tracking `origin/main`. If it has uncommitted changes or has diverged, stop and report rather than discarding work.
- **Worker.** One task, one branch, one PR. Never create worktrees, start or control agents, switch branches, merge, or touch shared local services without the lead's go-ahead. Push only your branch with an explicit destination (`git push origin HEAD:refs/heads/<branch>`), open the PR against `origin` `main`, and report the PR link and verification to the lead. Address review on the same branch and PR. Leave review and merge to the user; never push to `main`, force-push or enable auto-merge.
- **Other projects** have their own lead agents. If this repository needs a change elsewhere, the lead asks that project's lead; never edit another project's code from here.

### Lead procedure

Start a task. Read `WT` (`.result.worktree.path`), `PANE` (`.result.root_pane.pane_id`) and `WS` (`.result.workspace.workspace_id`) from the JSON that `worktree create` prints. Write the task file under the system temp directory, e.g. `${TMPDIR:-/tmp}/lead/<name>-task.md`; it states the worker role, branch, task and delivery (push with an explicit destination, open the PR, reply with the link and judgment calls).

```sh
PRIMARY="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
git -C "$PRIMARY" fetch origin
herdr worktree create --cwd "$PRIMARY" --branch <branch> --base origin/main --label <label> --no-focus
SETTINGS=dopbase.json; [ -e "$PRIMARY/$SETTINGS" ] || SETTINGS=.env
for f in "$SETTINGS" .pi; do [ -e "$PRIMARY/$f" ] && ln -s "$PRIMARY/$f" "$WT/$f"; done
git -C "$WT" branch --unset-upstream
herdr pane run "$PANE" "export CARGO_TARGET_DIR=$(printf %q "$PRIMARY/target")"
herdr agent start <name> --kind pi --pane "$PANE" --timeout 90000
herdr agent prompt <name> "Read <task file> and carry it out. It defines your role (worker) and the task."
```

`agent prompt --wait` can report `agent_prompt_stalled` while pi starts up; check `herdr agent get <name>` before resending anything.

Follow up. Run the wait as a background task so the user can keep talking to the lead.

```sh
herdr agent wait <name> --timeout 3600000
herdr agent read <name> --source recent-unwrapped --lines 60
gh pr list --head <branch>
herdr agent prompt <name> "<review feedback>"
```

After the user says the PR is merged, exit pi and clean up:

```sh
herdr agent send-keys <name> ctrl+c
herdr agent send-keys <name> ctrl+c
herdr agent send-keys <name> ctrl+d
herdr worktree remove --workspace "$WS"
git -C "$PRIMARY" fetch origin --prune
git -C "$PRIMARY" branch -D <branch>
git -C "$PRIMARY" merge --ff-only origin/main
```

## Development environment

- Worktrees only get tracked files. Workers use the primary checkout's `dopbase.json` (or `.env`) and `.pi` through the symlinks the lead creates; never commit them. The local write journal (`.erica-state`) is not shared: a worker that runs a `server` without a PostgreSQL control database passes a fresh `--state-dir` and a fresh `--catalog-root` under the system temp directory (never a catalog that Dopbase, `.env` or `LANCE_CATALOG_ROOT` points at), keeps that pair together across restarts and deletes both afterwards. Start such a server, and any test that runs one with `--state-dir`, as `env -u ERICA_CONTROL_DATABASE <command>`, without `dopbase run` and with no `.env` in the working directory or its ancestors: a control database from the shell, Dopbase or `.env` overrides the local journal.
- PostgreSQL, embedding and provider settings come from [Dopbase](https://github.com/dophq/dopbase). `dopbase.json` names only the server, project and environment. Set up each machine once, in the primary checkout: `dopbase connect <server URL>`, `dopbase login`, then `dopbase init <project>/<environment>`. Without Dopbase, put the same variables in a private `.env` and run the commands below without the `dopbase run` prefix. Never print the values.
- Prefix any command that needs these settings with `dopbase run --`, including the Python tests that read them: `dopbase run -- <command>`. Stored values replace exported ones unless you pass `--preserve-env <KEY>`.
- A shared `server` always needs `dopbase run` (or `.env`). Without either, `ERICA_CONTROL_DATABASE` is unset and the server silently uses the local journal instead of the PostgreSQL control database.
- Give each process only the settings it [needs](docs/CONFIGURATION.md#process-settings). Start the `scheduler` without `dopbase run`, from a shell with no exported secrets. Start an `executor` with `dopbase run --only <KEY,...> --` only when it needs stored settings: for `embed`, `OPENAI_API_KEY`, `EMBEDDING_*` and the cache connection (`PG_*`, plus `ERICA_CONTROL_DATABASE` when `EMBEDDING_CACHE_DATABASE` is not stored); for an `s3://` warehouse, [`S3_*`](docs/CONFIGURATION.md#storage-and-postgresql). `--only` stops on a key that is not stored. If `S3_*` is not in Dopbase, set it on the `server` and `executor` commands or in their own shells, never in a shell shared with the `scheduler`.
- Live local services (the `scheduler`, `executor` and `server` binaries, or `compose.yaml`) are shared. Only one worker runs them at a time, when the lead gives it the turn, or on separate ports the lead assigns through the CLI bind and port flags (`--bind-port`, `--bind-grpc-port`, `--flight-bind`, `--scheduler-port`); the default ports may already be taken on a shared machine.
- Ask before modifying files outside the primary checkout, herdr's worktree folder for this repository and the system temp directory.

## Builds and verification

- Use test-driven development for features and for bug fixes that can be covered by a unit test. Write a focused test, confirm it fails for the expected reason, make the smallest change that passes, then rerun the relevant tests. For small changes, a direct edit with a focused check is fine.
- Subagents and workflows are optional. Use them when they make the work simpler or provide a useful independent check; otherwise work directly.
- All worktrees share the target `<primary checkout>/target` and the Cargo download cache. Cargo builds a per-worktree target unless `CARGO_TARGET_DIR` is set, so workers check that it points to the shared target before building. Never create a per-worktree target or build tree.
- The Python tests under `crates/*/tests/` run binaries from `target/debug/` in the current directory. In a worktree, link it with `ln -s "$CARGO_TARGET_DIR" target` and build right before running them. The shared binaries come from the last build, so a worker holds the shared target exclusively, by turn from the lead, from that build through the end of its Python test run; other workers don't build in that window.
- The lead sizes concurrent Cargo builds from the machine's actual cores, memory and free disk (at most 2 at once by default). Before reporting done, every worker removes build output and dependencies it created that are no longer needed. Keep the Cargo download cache (`$CARGO_HOME`, default `~/.cargo`).
