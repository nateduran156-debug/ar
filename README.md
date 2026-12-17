# Rockstar Tag Bot

Discord bot that assigns and removes a Roblox group role (the "tag") through the
Open Cloud Group Membership API.

## Deploy on Railway

1. Push this repo to GitHub.
2. In Railway, create a project and deploy from the repo.
3. Add a volume and mount it at `/data`.
4. Add the variables listed below.
5. Deploy. No public domain is needed; the process runs as a worker.

If Railway assigns a `PORT`, the bot serves a bare health endpoint on it, so the
service also passes as a web service.

## Variables

| Name | Required | Notes |
| --- | --- | --- |
| `DISCORD_TOKEN` | yes | Bot token from the Discord developer portal |
| `ROBLOX_API_KEY` | yes | Open Cloud key with `group:read` and `group:write`, scoped to the group |
| `GROUP_ID` | yes | Target group ID |
| `TAG_ROLE_ID` | yes | Role ID the tag maps to |
| `FALLBACK_ROLE_ID` | no | Role assigned on removal; defaults to the member's lowest remaining role |
| `OWNER_ID` | no | Discord user ID that bypasses the whitelist |
| `WHITELIST_IDS` | no | Comma or space separated Discord IDs |
| `BLACKLIST_IDS` | no | Comma or space separated Roblox IDs |
| `GUILD_ID` | no | Set to sync commands to one guild instantly |
| `EMBED_TITLE` | no | Defaults to `Tag Changed` |
| `DATA_DIR` | no | Defaults to `./data`; set to `/data` when a volume is mounted |

## Notes

- `WHITELIST_IDS` and `BLACKLIST_IDS` are merged into the JSON stores on every
  boot. Runtime changes from `/unblacklist` are written to disk, so mount the
  volume or they reset on redeploy.
- Roblox requires every group member to hold at least one role, so a removed
  member is moved to the fallback role rather than left with none.
- Bulk commands skip members already in the target state and can be re-run.
