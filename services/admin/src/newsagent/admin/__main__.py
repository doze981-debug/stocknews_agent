"""Admin CLI: `python -m newsagent.admin <command>`.

Exit codes: 0 ok, 1 error, 2 usage. Logs and errors go to stderr; `create-key` prints the
key (and nothing else) on stdout.
"""

import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable

from newsagent.admin.import_yaml import _publish as publish_events
from newsagent.admin.import_yaml import import_yaml
from newsagent.common import auth
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.engine import create_engine
from newsagent.common.registry import channels_changed_event
from newsagent.common.settings import get_settings, utcnow
from newsagent.contracts.topics import load_sources_seed
from sqlalchemy.ext.asyncio import AsyncEngine

ADMIN_EMAIL = "admin@local"
MIN_KEY_LEN = 24
DEFAULT_SEED = "config/sources_seed.yaml"

Handler = Callable[[AsyncEngine, argparse.Namespace], Awaitable[int]]


def _err(msg: str) -> int:
    print(f"error: {msg}", file=sys.stderr)
    return 1


async def cmd_create_user(engine: AsyncEngine, args: argparse.Namespace) -> int:
    async with engine.begin() as conn:
        existing = await tr.get_user_by_email(conn, args.email)
        if existing is None:
            await tr.create_user(conn, args.email, args.role)
            print(f"created user {args.email} ({args.role})", file=sys.stderr)
        else:
            print(f"user {args.email} already exists ({existing.role})", file=sys.stderr)
    return 0


async def cmd_create_key(engine: AsyncEngine, args: argparse.Namespace) -> int:
    async with engine.begin() as conn:
        user = await tr.get_user_by_email(conn, args.email)
        if user is None:
            return _err(f"no such user: {args.email}")
        key = auth.generate_key()
        await tr.add_api_key(conn, user.id, auth.key_prefix(key), auth.hash_key(key))
    print(key)
    return 0


async def cmd_add_channel(engine: AsyncEngine, args: argparse.Namespace) -> int:
    async with engine.begin() as conn:
        user = await tr.get_user_by_email(conn, args.email)
        if user is None:
            return _err(f"no such user: {args.email}")
        await tr.add_channel(conn, user.id, args.kind, args.address, verified=True)
    # After the commit: the services' registries refresh at once, so the verified channel
    # resolves without waiting for the periodic reload (best effort).
    await publish_events(get_settings(), [channels_changed_event(user.id, utcnow())])
    print(f"channel {args.kind}:{args.address} set for {args.email}", file=sys.stderr)
    return 0


async def cmd_bootstrap(engine: AsyncEngine, args: argparse.Namespace) -> int:
    key = get_settings().admin_api_key
    if not key:
        print("ADMIN_API_KEY not set: nothing to do", file=sys.stderr)
        return 0
    if not key.startswith(auth.KEY_PREFIX) or len(key) < MIN_KEY_LEN:
        return _err(f"ADMIN_API_KEY must start with 'nsa_' and be at least {MIN_KEY_LEN} chars")
    async with engine.begin() as conn:
        if await tr.count_users(conn) > 0:
            print("users already exist: nothing to do", file=sys.stderr)
            return 0
        user = await tr.create_user(conn, ADMIN_EMAIL, "admin")
        await tr.add_api_key(conn, user.id, auth.key_prefix(key), auth.hash_key(key))
    print(f"bootstrapped admin user {ADMIN_EMAIL}", file=sys.stderr)
    return 0


async def cmd_seed_sources(engine: AsyncEngine, args: argparse.Namespace) -> int:
    try:
        specs = load_sources_seed(args.file)
    except (OSError, ValueError) as exc:  # includes pydantic and YAML errors
        return _err(f"cannot load {args.file}: {exc}")
    async with engine.begin() as conn:
        for spec in specs:
            await tr.upsert_source(conn, spec, created_by="seed")
    print(f"seeded {len(specs)} sources from {args.file}", file=sys.stderr)
    return 0


async def cmd_import_yaml(engine: AsyncEngine, args: argparse.Namespace) -> int:
    return await import_yaml(engine, get_settings(), args.path, args.owner, args.tenant)


# Subcommand -> coroutine.
COMMANDS: dict[str, Handler] = {
    "create-user": cmd_create_user,
    "create-key": cmd_create_key,
    "add-channel": cmd_add_channel,
    "bootstrap": cmd_bootstrap,
    "seed-sources": cmd_seed_sources,
    "import-yaml": cmd_import_yaml,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m newsagent.admin")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("create-user", help="create a user (idempotent)")
    p.add_argument("--email", required=True)
    p.add_argument("--role", choices=["user", "admin"], default="user")
    p = sub.add_parser("create-key", help="issue an API key (printed once on stdout)")
    p.add_argument("--email", required=True)
    p = sub.add_parser("add-channel", help="add a delivery channel (idempotent)")
    p.add_argument("--email", required=True)
    p.add_argument("--kind", required=True, choices=["telegram", "email"])
    p.add_argument("--address", required=True)
    sub.add_parser("bootstrap", help="create the admin user from ADMIN_API_KEY if no user exists")
    p = sub.add_parser("seed-sources", help="import the verified source catalog (idempotent)")
    p.add_argument("--file", default=DEFAULT_SEED, help=f"seed file (default {DEFAULT_SEED})")
    p = sub.add_parser("import-yaml", help="import a phase-1 topics.yaml (idempotent)")
    p.add_argument("path")
    p.add_argument("--owner", required=True, help="email of the user who will own the topics")
    p.add_argument("--tenant", default=None, help="import only this tenant's topics")
    return parser


async def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)  # argparse exits with 2 on usage errors
    engine = create_engine(get_settings().database_url)
    try:
        return await COMMANDS[args.command](engine, args)
    except Exception as exc:  # noqa: BLE001 - CLI boundary: report, exit 1
        return _err(f"{type(exc).__name__}: {exc}")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
