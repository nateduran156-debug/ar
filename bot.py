#!/usr/bin/env python3
"""
Rockstar group tag management bot.

Assigns and removes a single group role (the "tag") through the Roblox Open
Cloud Group Membership API. All configuration is read from the environment.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator

import aiohttp
import discord
from discord import app_commands
from aiohttp import web
from dotenv import load_dotenv

load_dotenv()

CLOUD = "https://apis.roblox.com/cloud/v2"
PUBLIC = "https://users.roblox.com/v1"

SEPARATOR = "\u2500" * 42
PAGE_SIZE = 100
WRITE_CONCURRENCY = 3
WRITE_DELAY = 0.35

REQUIRED = ("DISCORD_TOKEN", "ROBLOX_API_KEY", "GROUP_ID", "TAG_ROLE_ID")


class RobloxError(Exception):
    def __init__(self, status: int, payload: Any) -> None:
        self.status = status
        self.payload = payload
        super().__init__(f"Roblox API returned {status}: {payload}")


@dataclass(frozen=True)
class Config:
    token: str
    api_key: str
    group_id: int
    tag_role_id: int
    fallback_role_id: int | None
    owner_id: int
    guild_id: int | None
    embed_title: str
    data_dir: Path
    port: int | None


def load_config() -> Config:
    problems: list[str] = []

    for name in REQUIRED:
        if not os.environ.get(name, "").strip():
            problems.append(f"{name} is required")

    def as_int(name: str, default: int | None = None) -> int | None:
        raw = os.environ.get(name, "").strip()
        if not raw:
            return default
        try:
            return int(raw)
        except ValueError:
            problems.append(f"{name} must be an integer, got {raw!r}")
            return default

    def as_ids(name: str) -> list[int]:
        raw = os.environ.get(name, "").replace(",", " ")
        out: list[int] = []
        for part in raw.split():
            try:
                out.append(int(part))
            except ValueError:
                problems.append(f"{name} contains a non-numeric value: {part!r}")
        return out

    group_id = as_int("GROUP_ID")
    tag_role_id = as_int("TAG_ROLE_ID")
    fallback_role_id = as_int("FALLBACK_ROLE_ID")
    owner_id = as_int("OWNER_ID", 0) or 0
    guild_id = as_int("GUILD_ID")
    port = as_int("PORT")

    if problems:
        raise SystemExit(
            "Invalid configuration:\n  " + "\n  ".join(dict.fromkeys(problems))
        )

    data_dir = Path(os.environ.get("DATA_DIR", "./data")).expanduser()
    data_dir.mkdir(parents=True, exist_ok=True)

    return Config(
        token=os.environ["DISCORD_TOKEN"].strip(),
        api_key=os.environ["ROBLOX_API_KEY"].strip(),
        group_id=group_id,  # type: ignore[arg-type]
        tag_role_id=tag_role_id,  # type: ignore[arg-type]
        fallback_role_id=fallback_role_id,
        owner_id=owner_id,
        guild_id=guild_id,
        embed_title=os.environ.get("EMBED_TITLE", "Tag Changed").strip()
        or "Tag Changed",
        data_dir=data_dir,
        port=port,
    )


class JsonStore:
    """JSON-backed set store, seeded from environment variables."""

    def __init__(self, path: Path, seed: list[int]) -> None:
        self.path = path
        self._ids: set[int] = set()
        self.load()
        self._ids.update(seed)
        self.save()

    def load(self) -> None:
        if self.path.exists():
            try:
                self._ids = {int(v) for v in json.loads(self.path.read_text())}
            except (ValueError, TypeError):
                self._ids = set()

    def save(self) -> None:
        self.path.write_text(json.dumps(sorted(self._ids), indent=2))

    def __contains__(self, user_id: int) -> bool:
        return user_id in self._ids

    def add(self, user_id: int) -> None:
        self._ids.add(user_id)
        self.save()

    def discard(self, user_id: int) -> bool:
        if user_id in self._ids:
            self._ids.discard(user_id)
            self.save()
            return True
        return False

    def all(self) -> list[int]:
        return sorted(self._ids)


class Roblox:
    def __init__(self, session: aiohttp.ClientSession, config: Config) -> None:
        self.session = session
        self.config = config
        self._writes = asyncio.Semaphore(WRITE_CONCURRENCY)

    async def _request(
        self,
        method: str,
        url: str,
        *,
        body: dict | None = None,
        params: dict | None = None,
        api_key: bool = True,
        attempts: int = 4,
    ) -> Any:
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["x-api-key"] = self.config.api_key

        for attempt in range(attempts):
            async with self.session.request(
                method, url, headers=headers, json=body, params=params
            ) as response:
                if response.status == 429:
                    await asyncio.sleep(
                        float(response.headers.get("Retry-After", 2 ** attempt))
                    )
                    continue
                if response.status == 204:
                    return None
                payload = await response.json(content_type=None)
                if response.status >= 400:
                    raise RobloxError(response.status, payload)
                return payload
        raise RobloxError(429, "rate limited")

    async def resolve_user(self, query: str) -> dict:
        query = query.strip().lstrip("@")
        if query.isdigit():
            data = await self._request("GET", f"{PUBLIC}/users/{query}", api_key=False)
            return {"id": data["id"], "name": data["name"]}

        data = await self._request(
            "POST",
            f"{PUBLIC}/usernames/users",
            body={"usernames": [query], "excludeBannedUsers": False},
            api_key=False,
        )
        if not data.get("data"):
            raise RobloxError(404, f"No Roblox user named {query}")
        user = data["data"][0]
        return {"id": user["id"], "name": user["name"]}

    async def membership(self, user_id: int) -> dict | None:
        data = await self._request(
            "GET",
            f"{CLOUD}/groups/{self.config.group_id}/memberships",
            params={"maxPageSize": 1, "filter": f'user == "users/{user_id}"'},
        )
        memberships = data.get("groupMemberships", [])
        return memberships[0] if memberships else None

    async def set_role(self, user_id: int, role_id: int) -> None:
        membership = await self.membership(user_id)
        if membership is None:
            raise RobloxError(404, "User is not in the group")

        async with self._writes:
            try:
                await self._request(
                    "PATCH",
                    f"{CLOUD}/groups/{self.config.group_id}/memberships/{membership['id']}",
                    body={
                        "roles": [
                            f"groups/{self.config.group_id}/roles/{role_id}"
                        ]
                    },
                )
            finally:
                await asyncio.sleep(WRITE_DELAY)

    async def iter_members(self) -> AsyncIterator[dict]:
        token = None
        while True:
            params = {"maxPageSize": PAGE_SIZE}
            if token:
                params["pageToken"] = token
            data = await self._request(
                "GET",
                f"{CLOUD}/groups/{self.config.group_id}/memberships",
                params=params,
            )
            for member in data.get("groupMemberships", []):
                yield member
            token = data.get("nextPageToken")
            if not token:
                break

    async def role_name(self, role_id: int) -> str:
        data = await self._request(
            "GET", f"{CLOUD}/groups/{self.config.group_id}/roles"
        )
        for role in data.get("groupRoles", []):
            if int(role["id"]) == role_id:
                return role["displayName"]
        raise RuntimeError("TAG_ROLE_ID does not match a role in the group")


def role_ids(member: dict) -> set[int]:
    return {int(r["path"].rsplit("/", 1)[-1]) for r in member.get("roles", [])}


def user_id_of(member: dict) -> int:
    return int(member["user"].rsplit("/", 1)[-1])


def failure(message: str) -> discord.Embed:
    embed = discord.Embed(color=None)
    embed.title = "Failed"
    embed.description = message
    return embed


class RockstarBot(discord.Client):
    def __init__(self, config: Config) -> None:
        super().__init__(intents=discord.Intents.default())
        self.config = config
        self.tree = app_commands.CommandTree(self)
        self.session: aiohttp.ClientSession | None = None
        self.roblox: Roblox | None = None
        self.tag_name = ""
        self.whitelist = JsonStore(config.data_dir / "whitelist.json", [])
        self.blacklist = JsonStore(config.data_dir / "blacklist.json", [])
        if config.owner_id:
            self.whitelist.add(config.owner_id)
        for uid in _env_ids("WHITELIST_IDS"):
            self.whitelist.add(uid)
        for uid in _env_ids("BLACKLIST_IDS"):
            self.blacklist.add(uid)

    async def setup_hook(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        self.roblox = Roblox(self.session, self.config)
        self.tag_name = await self.roblox.role_name(self.config.tag_role_id)

        self.tree.interaction_check = self.whitelist_check

        if self.config.guild_id:
            guild = discord.Object(id=self.config.guild_id)
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

        if self.config.port:
            await self._start_health_server(self.config.port)

        print(f"Ready. Tag role resolved to '{self.tag_name}'.")

    async def _start_health_server(self, port: int) -> None:
        app = web.Application()
        app.router.add_get("/", lambda _: web.Response(text="ok"))
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", port).start()

    async def close(self) -> None:
        if self.session:
            await self.session.close()
        await super().close()

    async def whitelist_check(self, interaction: discord.Interaction) -> bool:
        if (
            interaction.user.id == self.config.owner_id
            or interaction.user.id in self.whitelist
        ):
            return True
        raise app_commands.CheckFailure("You are not whitelisted for this bot.")

    @property
    def api(self) -> Roblox:
        assert self.roblox is not None
        return self.roblox

    def build_embed(self, user: dict, tag_name: str) -> discord.Embed:
        embed = discord.Embed(color=None)
        embed.title = self.config.embed_title
        embed.description = f"Group {self.config.group_id}\n{SEPARATOR}"
        embed.add_field(name="User", value=f"{user['name']} ({user['id']})", inline=False)
        embed.add_field(name="New Tag", value=tag_name, inline=False)
        return embed


def _env_ids(name: str) -> list[int]:
    raw = os.environ.get(name, "").replace(",", " ")
    out: list[int] = []
    for part in raw.split():
        try:
            out.append(int(part))
        except ValueError:
            print(f"Ignoring non-numeric value in {name}: {part!r}", file=sys.stderr)
    return out


def main() -> None:
    config = load_config()
    RockstarBot(config).run(config.token)


if __name__ == "__main__":
    main()
