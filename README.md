# WLED Segment Mixer (Home Assistant App)

Independently cycle WLED presets per segment across one or more local WLED controllers without overwriting other segments or losing dimmed brightness levels.

## Features
- **Live WLED Preset Sync**: Reads `/json/info`, `/json/state`, `/json/eff`, `/json/pal`, and `/presets.json` directly from each controller.
- **Per-Segment Timelines**: Each segment gets its own cycle toggle, lock toggle, shuffle/sequential mode, min/max dwell seconds, fade transition, and preset pool (auto-filtered by season/group: `All`, `Xmas`, `Halloween`, `Fall`, `Other`).
- **Atomic Segment Patching**: Updates only `fx`, `sx`, `ix`, `pal`, full `col` array, `c1–c3`, `mi`, `rev`, `o1–o3`, `si`, `m12`, `cct` for one segment ID — never segment bounds, `sel`, `mainseg`, or other segments.
- **Brightness Lock (`Keep bri`)**: Enabled by default so dimmed segments stay dimmed when presets cycle.
- **Home Assistant Sidebar UI**: Runs via Ingress (`WLED Mixer`, port `8101`).
- **Automation Hook (`hassio.app_stdin`)**: Trigger directly from any Home Assistant automation or script.

## Installation in Home Assistant
1. In Home Assistant, go to **Settings → Apps → App Store → ⋮ → Repositories**.
2. Add `https://github.com/phanja/ha-wled-segment-mixer`.
3. Install **WLED Segment Mixer**, enable **Show in sidebar**, and click **Start**.
4. Open **WLED Mixer** in the sidebar and add each WLED controller by name and LAN IP.

## Local Repository Alternative (no GitHub needed)
Copy the `wled_segment_mixer` folder into `/addons/wled_segment_mixer` on your Home Assistant host, refresh the App Store, and install it from **Local Apps**.

## Automation Commands (`hassio.app_stdin`)
```yaml
action: hassio.app_stdin
data:
  addon: "<repo_slug>_wled_segment_mixer"
  input: '{"action": "start", "season": "All"}'
```
Supported actions:
- `{"action": "start", "season": "All"}` — start cycling (optional `season`: `All`, `Xmas`, `Halloween`, `Fall`, `Other`)
- `{"action": "pause"}` — stop cycling, leave lights as-is
- `{"action": "stop", "turn_off": true}` — stop cycling and turn off controllers
- `{"action": "shuffle"}` — step all unlocked cycling segments immediately
- `{"action": "sync"}` — re-fetch presets/state from all controllers
- `{"action": "apply", "device_id": "my_strip", "segment_id": 0, "preset": "Preset1"}` — apply one preset's look to one segment
