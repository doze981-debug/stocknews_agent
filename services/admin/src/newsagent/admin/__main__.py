"""Admin CLI: `python -m newsagent.admin <command>`.

Exit codes: 0 ok, 1 error, 2 usage. Logs and errors go to stderr; `create-key` prints the
key (and nothing else) on stdout.
"""

import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable

from newsagent.common import auth
from newsagent.common.db import topics_repo as tr
from newsagent.common.db.engine import create_engine
from newsagent.common.settings import get_settings
from sqlalchemy.ext.asyncio import AsyncEngine

ADMIN_EMAIL = "admin@local"
MIN_KEY_LEN = 24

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


# Subcommand -> coroutine. seed-sources and import-yaml are registered here by later tasks.
COMMANDS: dict[str, Handler] = {
    "create-user": cmd_create_user,
    "create-key": cmd_create_key,
    "add-channel": cmd_add_channel,
    "bootstrap": cmd_bootstrap,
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
