# Piloto privado de lectura — Implementation Plan

> For agentic workers: execute in this session with the project task lifecycle and test-first validation. The user approved this design and implementation on 2026-12-01; no new design approval is needed.

**Goal:** expose two private management-command reads for sales and saved inventory audit differences without operational mutations or additional credentials.

**Architecture:** one `erp_read` command delegates to a small private service. Reuse the existing participant admission, fresh actor, exact branch resolution, report permissions, canonical sales readers and persisted inventory audit report. Read data inside a PostgreSQL READ ONLY transaction; write only the existing technical audit outside it. No new gateway keys, API endpoints, model, migration, schedule, inference or business operation.

**Tech stack:** installed Django/DRF, Decimal, PostgreSQL 16 and unittest/Django tests. ERP validation contract currently remains 2026-11-27.1; global starter 2026-12-01.1 was consulted, not installed over this existing project.

## Files and consumers

- Create `orquestacion/services/cli_reads.py`: bounded private reader, admission and authorization fingerprint, service reuse, JSON DTO, read transaction and technical audit.
- Create `orquestacion/management/commands/erp_read.py`: parse the two explicit subcommands, required actor, dates/month, branch, page and page-size; return JSON and safe errors with nonzero exit.
- Create `orquestacion/tests_cli_reads.py`: command-level and database regression tests, fresh permissions and no business writes.
- Create `docs/runbooks/erp-read-pilot.md` and `docs/data-reuse/2026-12-01-erp-read-pilot.md`: invocation, limitations, sources, ID domains and evidence.
- Existing consumers unchanged: gateway and chat business READ catalog; report view and production report; canonical sales reader and existing tests. No change to current web response contracts.

## Steps

- [x] Establish exclusive worktree and synthetic PostgreSQL16, record ownership and run migrate/migrate --check/check before implementation.
- [x] Write command tests first. `call_command('erp_read','sales','--actor',username,'--from','2026-11-30','--to','2026-11-30','--json',stdout=buffer)` must initially fail because the command is absent. Add real source fixtures and assertions for Decimal amounts, branches, absent data, incomplete inventory, physical/documentary states, pagination and unknown arguments.
- [x] Implement service and command using `SalesArguments`, `fresh_asset_user`, `can_use_read_agent`, business `_resolve_branch`/`access_fingerprint`, existing report access, `get_sales_range`, `get_sales_range_grouped`, `read_audit_report`. Recheck admission, permissions and fingerprint before returning; no audit row counts as a data permission.
- [x] Add focused regressions for revocation during read, cross-branch denial, ambiguous codes, disabled/inactive participant, empty branch scope, stale copy, incomplete month, zero balance with unresolved tracing, technical-audit retention, stable pages and refusal of mutation attempted by a reader.
- [x] Run `manage.py test orquestacion.tests_cli_reads --keepdb --noinput` to green, then affected existing modules: business reads, product reads, sales dirty reads/operational context, inventory audit report and traceability views. Keep full-suite CI mandatory.
- [ ] Run check, migration consistency, canonical-sales static guard, complete diff review and selected OCR delegated review on immutable SHA. Commit only task files; create draft PR with current SHA, gates and exact limitations. No security scan or paid model.
- [ ] Wait required remote `test` on current SHA. Integrate/deploy only under applicable authorization and official lifecycle; validate CLI where consumed. Otherwise deliver PR with exact pending approval and handoff, not as deployed.
- [ ] Stop own local database, retain recoverable verified backup before removal, and use official terminal cleanup helper when the task record is terminal. Preserve unrelated Docker resources; report actual disk delta and resource state.

## Output requirements

Sales retains source, coverage and operational context, with Decimal strings and no invented ticket count. If summary and branch selection differ, mark the comparison unavailable rather than certify equality. Empty source stays unavailable.

Inventory uses ERP branch IDs only through existing canonical links; keep the report's production scope, null quantities, stale/partial/as_of metadata. List cases with stored status and physical/documentary evidence, rather than equating zero arithmetic to resolved case. Page order is stable and reports truncation; the existing month reader may still load the whole month, explicitly documented.

Only the current configured participant may use this pilot, with existing report permission and branch scope. Explicit actor is audit identity for the existing administrative CLI; this is not an authentication endpoint. No subprocess generated from data, raw SQL input, model names, arbitrary file paths, fallback superuser or scheduler is exposed.
