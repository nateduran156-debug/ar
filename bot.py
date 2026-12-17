#!/usr/bin/env python3
"""
Rockstar group role bot.

Assigns and removes Roblox group roles through the Open Cloud
assignRole/unassignRole endpoints, which leave a member's other roles intact.
Slash commands, role picker, Components V2 cards.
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

PAGE_SIZE = 100
WRITE_CONCURRENCY = 3
WRITE_DELAY = 0.35
PROGRESS_EVERY = 25
MAX_LIST = 40
PICKER_PAGE = 25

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
    card_title: str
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
        card_title=os.environ.get("CARD_TITLE", "Rank Changed").strip() or "Rank Changed",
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

    async def _write(self, membership_id: str, action: str, role_id: int) -> None:
        async with self._writes:
            try:
                await self._request(
                    "POST",
                    f"{CLOUD}/groups/{self.config.group_id}/memberships/"
                    f"{membership_id}{action}",
                    body={"role": f"groups/{self.config.group_id}/roles/{role_id}"},
                )
            finally:
                await asyncio.sleep(WRITE_DELAY)

    async def add_role(self, user_id: int, role_id: int) -> bool:
        """assignRole — leaves every other role alone. True if written."""
        membership = await self.membership(user_id)
        if membership is None:
            raise RobloxError(404, "User is not in the group")
        if role_id in role_ids(membership):
            return False
        await self._write(membership["id"], ":assignRole", role_id)
        return True

    async def remove_role(self, user_id: int, role_id: int) -> bool:
        """unassignRole, parking the member on the fallback if it is their last."""
        membership = await self.membership(user_id)
        if membership is None:
            raise RobloxError(404, "User is not in the group")

        held = role_ids(membership)
        if role_id not in held:
            return False

        if len(held) == 1:
            fallback = self.config.fallback_role_id or self.default_role_id
            if fallback is None or fallback == role_id:
                raise RobloxError(
                    409, "That is their only role and no fallback is configured."
                )
            await self._write(membership["id"], ":assignRole", fallback)

        await self._write(membership["id"], ":unassignRole", role_id)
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


class RoleMenu(discord.ui.Select):
    def __init__(self, picker: "RolePicker", options: list[discord.SelectOption]) -> None:
        super().__init__(placeholder="Pick a role", options=options)
        self.picker = picker

    async def callback(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer()
        await self.picker.bot.apply_and_report(
            interaction, self.picker.target, int(self.values[0])
        )


class PageButton(discord.ui.Button):
    def __init__(self, picker: "RolePicker", delta: int, label: str, disabled: bool) -> None:
        super().__init__(label=label, style=discord.ButtonStyle.secondary, disabled=disabled)
        self.picker = picker
        self.delta = delta

    async def callback(self, interaction: discord.Interaction) -> None:
        await interaction.response.edit_message(
            view=RolePicker(
                self.picker.bot, self.picker.target,
                self.picker.roles, self.picker.page + self.delta,
            )
        )


class RolePicker(discord.ui.LayoutView):
    def __init__(self, bot: "RockstarBot", target: dict, roles: list[dict], page: int) -> None:
        super().__init__(timeout=180)
        self.bot = bot
        self.target = target
        self.roles = roles
        self.page = page

        pages = max(1, -(-len(roles) // PICKER_PAGE))
        chunk = roles[page * PICKER_PAGE:(page + 1) * PICKER_PAGE]

        header = (
            f"### Pick a role\n-# {target['name']} ({target['id']}) · "
            f"page {page + 1}/{pages}"
        )
        row = discord.ui.ActionRow(
            RoleMenu(self, [
                discord.SelectOption(
                    label=role["displayName"][:100],
                    value=str(role["id"]),
                    description=f"rank {role['rank']}"[:100],
                    default=role["id"] == bot.config.tag_role_id,
                )
                for role in chunk
            ])
        )

        children: list[discord.ui.Item] = [
            discord.ui.TextDisplay(header),
            discord.ui.Separator(visible=True),
            row,
        ]
        if pages > 1:
            children.append(
                discord.ui.ActionRow(
                    PageButton(self, -1, "Prev", page == 0),
                    PageButton(self, 1, "Next", page >= pages - 1),
                )
            )

        self.add_item(discord.ui.Container(*children))


class RockstarBot(discord.Client):
    def __init__(self, config: Config, roles: list[dict], lowest: int | None) -> None:
        super().__init__(intents=discord.Intents.none())
        self.config = config
        self.roles = roles
        self.role_names = {role["id"]: role["displayName"] for role in roles}
        self.lowest_role = lowest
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

        self._register_commands()

    # ---------------------------------------------------------------- lifecycle

    async def setup_hook(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        self.roblox = Roblox(self.session, self.config, self.lowest_role)

        if self.config.guild_id:
            guild = discord.Object(id=self.config.guild_id)
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()

        if self.config.port:
            await self._start_health_server(self.config.port)

        log.info("ready with %d roles cached", len(self.roles))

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
    def tag_name(self) -> str:
        return self.role_names.get(self.config.tag_role_id, str(self.config.tag_role_id))

    # ------------------------------------------------------------------- cards

    def card(self, title: str, blocks: list[str]) -> discord.ui.LayoutView:
        view = discord.ui.LayoutView(timeout=None)
        children: list[discord.ui.Item] = [
            discord.ui.TextDisplay(f"## {title}\n-# Group {self.config.group_id}"),
            discord.ui.Separator(visible=True),
        ]
        for index, block in enumerate(blocks):
            if index:
                children.append(
                    discord.ui.Separator(
                        spacing=discord.SeparatorSpacing.small, visible=False
                    )
                )
            children.append(discord.ui.TextDisplay(block))
        view.add_item(discord.ui.Container(*children))
        return view

    def change_card(self, user: dict, role_name: str) -> discord.ui.LayoutView:
        return self.card(self.config.card_title, [
            f"**User**\n{user['name']} ({user['id']})",
            f"**New Tag**\n{role_name}",
        ])

    def failure_card(self, message: str) -> discord.ui.LayoutView:
        return self.card("Failed", [message])

    # ------------------------------------------------------------------ guards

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

        view = self.failure_card(message)
        try:
            if interaction.response.is_done():
                await interaction.followup.send(view=view, ephemeral=True)
            else:
                await interaction.response.send_message(view=view, ephemeral=True)
        except discord.HTTPException:
            pass

    # ------------------------------------------------------------------ shared

    async def apply_and_report(
        self, interaction: discord.Interaction, target: dict, role_id: int
