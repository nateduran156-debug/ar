#!/usr/bin/env python3
"""
Rockstar group tag bot.

Assigns and removes a single Roblox group role (the "tag") through the Open
Cloud Group Membership API. All configuration comes from the environment.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator

import aiohttp
import discord
from aiohttp import web
from discord import app_commands
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("rockstar")

CLOUD = "https://apis.roblox.com/cloud/v2"
PUBLIC = "https://users.roblox.com/v1"

SEPARATOR = "\u2500" * 42
PAGE_SIZE = 100
WRITE_CONCURRENCY = 3
WRITE_DELAY = 0.35
PROGRESS_EVERY = 25
MAX_LIST = 40

REQUIRED = ("DISCORD_TOKEN", "ROBLOX_API_KEY", "GROUP_ID", "TAG_ROLE_ID")


class RobloxError(Exception):
    def __init__(self, status: int, payload: Any) -> None:
        self.status = status
        self.payload = payload
        super().__init__(f"Roblox API returned {status}: {payload}")


def describe(exc: RobloxError) -> str:
    if exc.status == 404:
        return "No such Roblox user, or that user is not in the group."
    if exc.status in (401, 403):
        return (
            "The API key was rejected. It needs `group:read` and `group:write`, "
            "scoped to this group."
        )
    if exc.status == 409:
        return str(exc.payload)
    if exc.status == 429:
        return "Roblox rate limited the request. Try again in a minute."
    return f"Roblox returned {exc.status}: {exc.payload}"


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
    whitelist_seed: list[int]
    blacklist_seed: list[int]


def _parse_ids(name: str, problems: list[str]) -> list[int]:
    raw = os.environ.get(name, "").replace(",", " ")
    out: list[int] = []
    for part in raw.split():
        try:
            out.append(int(part))
        except ValueError:
            problems.append(f"{name} contains a non-numeric value: {part!r}")
    return out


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

    group_id = as_int("GROUP_ID")
    tag_role_id = as_int("TAG_ROLE_ID")
    fallback_role_id = as_int("FALLBACK_ROLE_ID")
    owner_id = as_int("OWNER_ID", 0) or 0
    guild_id = as_int("GUILD_ID")
    port = as_int("PORT")
    whitelist_seed = _parse_ids("WHITELIST_IDS", problems)
    blacklist_seed = _parse_ids("BLACKLIST_IDS", problems)

    if problems:
        raise SystemExit("Invalid configuration:\n  " + "\n  ".join(dict.fromkeys(problems)))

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
        embed_title=os.environ.get("EMBED_TITLE", "Tag Changed").strip() or "Tag Changed",
        data_dir=data_dir,
        port=port,
        whitelist_seed=whitelist_seed,
        blacklist_seed=blacklist_seed,
    )


class JsonStore:
    """JSON-backed set, seeded from the environment on every boot."""

    def __init__(self, path: Path, seed: list[int]) -> None:
        self.path = path
        self._ids: set[int] = set()
        self.load()
        self._ids.update(seed)
        self.save()

    def load(self) -> None:
        if not self.path.exists():
            return
        try:
            self._ids = {int(v) for v in json.loads(self.path.read_text())}
        except (ValueError, TypeError, OSError):
            log.warning("could not read %s, starting empty", self.path)
            self._ids = set()

    def save(self) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(sorted(self._ids), indent=2))
        os.replace(tmp, self.path)

    def __contains__(self, user_id: int) -> bool:
        return user_id in self._ids

    def add(self, user_id: int) -> None:
        if user_id not in self._ids:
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

    def __len__(self) -> int:
        return len(self._ids)


class Roblox:
    def __init__(self, session: aiohttp.ClientSession, config: Config,
                 default_role_id: int | None) -> None:
        self.session = session
        self.config = config
        self.default_role_id = default_role_id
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

        last: RobloxError | None = None
        for attempt in range(attempts):
            try:
                async with self.session.request(
                    method, url, headers=headers, json=body, params=params
                ) as response:
                    if response.status == 429:
                        delay = response.headers.get("Retry-After")
                        await asyncio.sleep(float(delay) if delay else 2 ** attempt)
                        last = RobloxError(429, "rate limited")
                        continue
                    if response.status == 204:
                        return None
                    try:
                        payload = await response.json(content_type=None)
                    except (aiohttp.ContentTypeError, ValueError):
                        payload = (await response.text())[:300]
                    if response.status >= 400:
                        raise RobloxError(response.status, payload)
                    return payload
            except aiohttp.ClientError as exc:
                last = RobloxError(503, str(exc))
                if attempt == attempts - 1:
                    raise last from exc
                await asyncio.sleep(2 ** attempt)

        raise last or RobloxError(429, "rate limited")

    async def ping(self) -> None:
        await self._request(
            "GET",
            f"{CLOUD}/groups/{self.config.group_id}/memberships",
            params={"maxPageSize": 1},
        )

    async def resolve_user(self, query: str) -> dict:
        query = query.strip().lstrip("@")
        if query.isdigit():
            data = await self._request("GET", f"{PUBLIC}/users/{query}", api_key=False)
            return {"id": int(data["id"]), "name": data["name"]}

        data = await self._request(
            "POST",
            f"{PUBLIC}/usernames/users",
            body={"usernames": [query], "excludeBannedUsers": False},
            api_key=False,
        )
        if not data.get("data"):
            raise RobloxError(404, f"No Roblox user named {query}")
        user = data["data"][0]
        return {"id": int(user["id"]), "name": user["name"]}

    async def membership(self, user_id: int) -> dict | None:
        data = await self._request(
            "GET",
            f"{CLOUD}/groups/{self.config.group_id}/memberships",
            params={"maxPageSize": 1, "filter": f'user == "users/{user_id}"'},
        )
        memberships = data.get("groupMemberships", [])
        return memberships[0] if memberships else None

    async def set_roles(
        self,
        user_id: int,
        *,
        add: int | None = None,
        remove: int | None = None,
    ) -> bool:
        """Apply a change while keeping every other role. Returns True if written."""
        membership = await self.membership(user_id)
        if membership is None:
            raise RobloxError(404, "User is not in the group")

        current = role_ids(membership)
        desired = set(current)
        if add:
            desired.add(add)
        if remove:
            desired.discard(remove)

        if not desired:
            fallback = self.config.fallback_role_id or self.default_role_id
            if fallback is None:
                raise RobloxError(
                    409,
                    "That would leave the member with no role and no fallback is set.",
                )
            desired.add(fallback)

        if desired == current:
            return False

        body = {"roles": [f"groups/{self.config.group_id}/roles/{r}" for r in sorted(desired)]}
        async with self._writes:
            try:
                await self._request(
                    "PATCH",
                    f"{CLOUD}/groups/{self.config.group_id}/memberships/{membership['id']}",
                    body=body,
                )
            finally:
                await asyncio.sleep(WRITE_DELAY)
        return True

    async def iter_members(self) -> AsyncIterator[dict]:
        token = None
        while True:
            params = {"maxPageSize": PAGE_SIZE}
            if token:
                params["pageToken"] = token
            data = await self._request(
                "GET", f"{CLOUD}/groups/{self.config.group_id}/memberships", params=params
            )
            for member in data.get("groupMemberships", []):
                yield member
            token = data.get("nextPageToken")
            if not token:
                break

    async def iter_roles(self) -> AsyncIterator[dict]:
        token = None
        while True:
            params = {"maxPageSize": PAGE_SIZE}
            if token:
                params["pageToken"] = token
            data = await self._request(
                "GET", f"{CLOUD}/groups/{self.config.group_id}/roles", params=params
            )
            for role in data.get("groupRoles", []):
                yield role
            token = data.get("nextPageToken")
            if not token:
                break

    async def role_name(self, role_id: int) -> str:
        async for role in self.iter_roles():
            if int(role["id"]) == role_id:
                return role["displayName"]
        raise RuntimeError(f"role {role_id} is not in group {self.config.group_id}")

    async def lowest_role_id(self) -> int | None:
        lowest: tuple[int, int] | None = None
        async for role in self.iter_roles():
            rid = int(role["id"])
            if rid == self.config.tag_role_id:
                continue
            rank = int(role.get("rank", 0))
            if lowest is None or rank < lowest[0]:
                lowest = (rank, rid)
        return lowest[1] if lowest else None


def role_ids(member: dict) -> set[int]:
    out: set[int] = set()
    for role in member.get("roles", []):
        path = role.get("path", "") if isinstance(role, dict) else str(role)
        try:
            out.add(int(path.rsplit("/", 1)[-1]))
        except (ValueError, AttributeError):
            continue
    return out


def user_id_of(member: dict) -> int:
    return int(str(member["user"]).rsplit("/", 1)[-1])


def failure(message: str) -> discord.Embed:
    embed = discord.Embed(color=None)
    embed.title = "Failed"
    embed.description = message
    return embed


class RockstarBot(discord.Client):
    def __init__(self, config: Config, tag_name: str, default_role_id: int | None) -> None:
        super().__init__(intents=discord.Intents.none())
        self.config = config
        self.tag_name = tag_name
        self.tree = app_commands.CommandTree(self)
        self.tree.interaction_check = self.whitelist_check
        self.tree.on_error = self.on_tree_error
        self.session: aiohttp.ClientSession | None = None
        self.roblox: Roblox | None = None
        self._runner: web.AppRunner | None = None
        self._bulk_lock = asyncio.Lock()

        self.whitelist = JsonStore(config.data_dir / "whitelist.json", config.whitelist_seed)
        self.blacklist = JsonStore(config.data_dir / "blacklist.json", config.blacklist_seed)
        if config.owner_id:
            self.whitelist.add(config.owner_id)

        self._register_commands(default_role_id)

    # ---------------------------------------------------------------- lifecycle

    async def setup_hook(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        self.roblox = Roblox(self.session, self.config, self.default_role_id)

        if self.config.guild_id:
            guild = discord.Object(id=self.config.guild_id)
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

        if self.config.port:
            await self._start_health_server(self.config.port)

        log.info("ready; tag role is '%s'", self.tag_name)

    async def _start_health_server(self, port: int) -> None:
        async def health(_: web.Request) -> web.Response:
            return web.Response(text="ok")

        app = web.Application()
        app.router.add_get("/", health)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        await web.TCPSite(self._runner, "0.0.0.0", port).start()

    async def close(self) -> None:
        if self._runner:
            await self._runner.cleanup()
        if self.session:
            await self.session.close()
        await super().close()

    @property
    def api(self) -> Roblox:
        assert self.roblox is not None
        return self.roblox

    @property
    def default_role_id(self) -> int | None:
        return self.config.fallback_role_id or getattr(self, "_lowest_role", None)

    # ------------------------------------------------------------------- guards

    async def whitelist_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id == self.config.owner_id:
            return True
        if interaction.user.id in self.whitelist:
            return True
        raise app_commands.CheckFailure("You are not whitelisted for this bot.")

    async def on_tree_error(self, interaction: discord.Interaction, error: Exception) -> None:
        if isinstance(error, app_commands.CheckFailure):
            message = str(error) or "You are not whitelisted for this bot."
        elif isinstance(error, RobloxError):
            message = describe(error)
        elif isinstance(error, aiohttp.ClientError):
            message = "Could not reach the Roblox API."
        else:
            log.exception("command failed", exc_info=error)
            message = "Something went wrong. Check the logs."

        embed = failure(message)
        try:
            if interaction.response.is_done():
                await interaction.followup.send(embed=embed, ephemeral=True)
            else:
                await interaction.response.send_message(embed=embed, ephemeral=True)
        except discord.HTTPException:
            pass

    # ------------------------------------------------------------------ embeds

    def build_embed(self, user: dict, tag_name: str) -> discord.Embed:
        embed = discord.Embed(color=None)
        embed.title = self.config.embed_title
        embed.description = f"Group {self.config.group_id}\n{SEPARATOR}"
        embed.add_field(name="User", value=f"{user['name']} ({user['id']})", inline=False)
        embed.add_field(name="New Tag", value=tag_name, inline=False)
        return embed

    def _bulk_embed(self, add: bool, changed: int, skipped: int, failed: int,
                    done: bool) -> discord.Embed:
        embed = discord.Embed(color=None)
        embed.title = "Bulk Tagging" if add else "Bulk Untagging"
        embed.description = (
            f"Group {self.config.group_id}\n{SEPARATOR}\n"
            + ("Finished." if done else "Running…")
        )
        embed.add_field(name="Changed", value=str(changed))
        embed.add_field(name="Skipped", value=str(skipped))
        embed.add_field(name="Failed", value=str(failed))
        return embed

    # ---------------------------------------------------------------- commands

    def _register_commands(self, default_role_id: int | None) -> None:
        self._lowest_role = default_role_id
        tree = self.tree

        @tree.command(name="tag", description="Assign the tag to a Roblox user")
        @app_commands.describe(user="Roblox username or user ID")
        async def tag(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True)
            target = await self.api.resolve_user(user)
            if target["id"] in self.blacklist:
                raise app_commands.CheckFailure(f"{target['name']} is blacklisted.")
            changed = await self.api.set_roles(target["id"], add=self.config.tag_role_id)
            embed = self.build_embed(target, self.tag_name)
            if not changed:
                embed.add_field(name="Note", value="Already tagged.", inline=False)
            await interaction.followup.send(embed=embed)

        @tree.command(name="untag", description="Remove the tag from a Roblox user")
        @app_commands.describe(user="Roblox username or user ID")
        async def untag(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True)
            target = await self.api.resolve_user(user)
            changed = await self.api.set_roles(target["id"], remove=self.config.tag_role_id)
            embed = self.build_embed(target, "none")
            if not changed:
                embed.add_field(name="Note", value="Did not have the tag.", inline=False)
            await interaction.followup.send(embed=embed)

        @tree.command(name="whois", description="Look up a Roblox user and their current roles")
        @app_commands.describe(user="Roblox username or user ID")
        async def whois(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True, ephemeral=True)
            target = await self.api.resolve_user(user)
            membership = await self.api.membership(target["id"])
            embed = discord.Embed(color=None)
            embed.title = target["name"]
            embed.description = f"ID {target['id']}"
            embed.add_field(
                name="In group", value="yes" if membership else "no", inline=False
            )
            if membership:
                held = role_ids(membership)
                embed.add_field(
                    name="Has tag",
                    value="yes" if self.config.tag_role_id in held else "no",
                    inline=False,
                )
                embed.add_field(name="Role count", value=str(len(held)), inline=False)
            embed.add_field(
                name="Blacklisted",
                value="yes" if target["id"] in self.blacklist else "no",
                inline=False,
            )
            await interaction.followup.send(embed=embed, ephemeral=True)

        @tree.command(name="status", description="Show the bot's configuration")
        async def status(interaction: discord.Interaction) -> None:
            await interaction.response.defer(thinking=True, ephemeral=True)
            embed = discord.Embed(color=None)
            embed.title = "Status"
            embed.add_field(name="Group", value=str(self.config.group_id), inline=False)
            embed.add_field(
                name="Tag role", value=f"{self.tag_name} ({self.config.tag_role_id})",
                inline=False,
            )
            embed.add_field(
                name="Fallback role",
                value=str(self.config.fallback_role_id or self._lowest_role or "none"),
                inline=False,
            )
            embed.add_field(name="Whitelist", value=str(len(self.whitelist)), inline=False)
            embed.add_field(name="Blacklist", value=str(len(self.blacklist)), inline=False)
            embed.add_field(name="Bulk running", value=str(self._bulk_lock.locked()))
            await interaction.followup.send(embed=embed, ephemeral=True)

        async def sweep(interaction: discord.Interaction, *, add: bool) -> None:
            if self._bulk_lock.locked():
                await interaction.response.send_message(
                    "A bulk run is already in progress.", ephemeral=True
                )
                return

            async with self._bulk_lock:
                await interaction.response.defer(thinking=True)
                changed = skipped = failed = 0
                embed = self._bulk_embed(add, 0, 0, 0, False)
                await interaction.edit_original_response(embed=embed)

                async for member in self.api.iter_members():
                    uid = user_id_of(member)
                    if (self.config.tag_role_id in role_ids(member)) == add:
                        skipped += 1
                        continue
                    if add and uid in self.blacklist:
                        skipped += 1
                        continue
                    try:
                        if add:
                            await self.api.set_roles(uid, add=self.config.tag_role_id)
                        else:
                            await self.api.set_roles(uid, remove=self.config.tag_role_id)
                        changed += 1
                    except (RobloxError, aiohttp.ClientError):
                        failed += 1

                    if (changed + failed) % PROGRESS_EVERY == 0 and (changed + failed):
                        try:
                            await interaction.edit_original_response(
                                embed=self._bulk_embed(add, changed, skipped, failed, False)
                            )
                        except discord.HTTPException:
                            pass

                try:
                    await interaction.edit_original_response(
                        embed=self._bulk_embed(add, changed, skipped, failed, True)
                    )
                except discord.HTTPException:
                    pass

        @tree.command(name="tag-all", description="Tag every group member")
        async def tag_all(interaction: discord.Interaction) -> None:
            await sweep(interaction, add=True)

        @tree.command(name="untag-all", description="Remove the tag from every member")
        async def untag_all(interaction: discord.Interaction) -> None:
            await sweep(interaction, add=False)

        @tree.command(name="unblacklist", description="Remove a Roblox user from the blacklist")
        @app_commands.describe(user="Roblox username or user ID")
        async def unblacklist(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True, ephemeral=True)
            target = await self.api.resolve_user(user)
            removed = self.blacklist.discard(target["id"])
            await interaction.followup.send(
                f"{target['name']} ({target['id']}) "
                + ("removed from the blacklist." if removed else "was not blacklisted."),
                ephemeral=True,
            )

        wl = app_commands.Group(name="whitelist", description="Manage Discord whitelist")

        @wl.command(name="add", description="Allow a Discord user to run commands")
        async def wl_add(interaction: discord.Interaction, member: discord.User) -> None:
            self.whitelist.add(member.id)
            await interaction.response.send_message(
                f"{member.mention} whitelisted.", ephemeral=True
            )

        @wl.command(name="remove", description="Revoke a Discord user's access")
        async def wl_remove(interaction: discord.Interaction, member: discord.User) -> None:
            if member.id == self.config.owner_id:
                await interaction.response.send_message(
                    "The owner is always allowed.", ephemeral=True
                )
                return
            removed = self.whitelist.discard(member.id)
            await interaction.response.send_message(
                f"{member.mention} "
                + ("removed." if removed else "was not whitelisted."),
                ephemeral=True,
            )

        @wl.command(name="list", description="Show whitelisted Discord IDs")
        async def wl_list(interaction: discord.Interaction) -> None:
            ids = self.whitelist.all()
            shown = ", ".join(f"`{i}`" for i in ids[:MAX_LIST]) or "empty"
            more = f"\n…and {len(ids) - MAX_LIST} more" if len(ids) > MAX_LIST else ""
            await interaction.response.send_message(shown + more, ephemeral=True)

        bl = app_commands.Group(name="blacklist", description="Manage Roblox blacklist")

        @bl.command(name="add", description="Block a Roblox user from being tagged")
        @app_commands.describe(user="Roblox username or user ID")
        async def bl_add(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True, ephemeral=True)
            target = await self.api.resolve_user(user)
            self.blacklist.add(target["id"])
            await interaction.followup.send(
                f"{target['name']} ({target['id']}) blacklisted.", ephemeral=True
            )

        @bl.command(name="remove", description="Unblock a Roblox user")
        @app_commands.describe(user="Roblox username or user ID")
        async def bl_remove(interaction: discord.Interaction, user: str) -> None:
            await interaction.response.defer(thinking=True, ephemeral=True)
            target = await self.api.resolve_user(user)
            removed = self.blacklist.discard(target["id"])
            await interaction.followup.send(
                f"{target['name']} ({target['id']}) "
                + ("removed." if removed else "was not blacklisted."),
                ephemeral=True,
            )

        @bl.command(name="list", description="Show blacklisted Roblox IDs")
        async def bl_list(interaction: discord.Interaction) -> None:
            ids = self.blacklist.all()
            shown = ", ".join(f"`{i}`" for i in ids[:MAX_LIST]) or "empty"
            more = f"\n…and {len(ids) - MAX_LIST} more" if len(ids) > MAX_LIST else ""
            await interaction.response.send_message(shown + more, ephemeral=True)

        tree.add_command(wl)
        tree.add_command(bl)


async def preflight(config: Config) -> tuple[str, int | None]:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        probe = Roblox(session, config, None)
        name = await probe.role_name(config.tag_role_id)
        await probe.ping()
        return name, await probe.lowest_role_id()


def main() -> None:
    config = load_config()

    try:
        tag_name, lowest = asyncio.run(preflight(config))
    except RuntimeError as exc:
        raise SystemExit(str(exc)) from exc
    except RobloxError as exc:
        raise SystemExit(f"Roblox preflight failed: {describe(exc)}") from exc
    except aiohttp.ClientError as exc:
        raise SystemExit(f"Could not reach the Roblox API: {exc}") from exc

    fallback = config.fallback_role_id or lowest
    print(f"Tag role: {tag_name} ({config.tag_role_id})")
    print(f"Fallback role: {fallback if fallback else 'none — untagging may fail'}")

    if "--check" in sys.argv:
        print("Config and API access look good.")
        return

    bot = RockstarBot(config, tag_name, lowest)
    try:
        bot.run(config.token)
    except discord.LoginFailure:
        raise SystemExit("Discord rejected DISCORD_TOKEN.") from None


if __name__ == "__main__":
    main()
