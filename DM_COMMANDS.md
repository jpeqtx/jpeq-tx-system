# JPEQ DM Query Commands

JPEQ answers queries sent by **direct message (DM)** on Meshtastic.
Send one of the commands below as a DM to the JPEQ node, and JPEQ replies by DM.
It works over LoRa and via MQTT gateways.

## Rules

- Commands are **case-insensitive** (`#eq5` works).
- The whole message must be exactly the command — commands inside a sentence are ignored.
- One request per sender per minute.
- You always get a reply, even when nothing matches your query.
- Replies are low priority: emergency traffic such as EEW always goes first.

## Commands

### `#EQ[n] [I<scale>] [M<mag>] [place]` — Recent earthquakes (history)

- `n`: how many, 1–10 (default 5). Written directly after `#EQ`, e.g. `#EQ5`.
- `I`: minimum seismic intensity, in JPEQ's English notation:
  `I1`, `I2`, `I3`, `I4`, `I5-` (5 Lower), `I5+` (5 Upper), `I6-` (6 Lower), `I6+` (6 Upper), `I7`.
  Default is `I3`.
- `M`: minimum magnitude, decimals allowed, e.g. `M6.5`.
- `place`: the rest of the message is matched against the English epicenter name
  (substring match, case-insensitive). `Miyagi` matches both onshore Miyagi and
  offshore "Off Miyagi"; `Off Miyagi` matches offshore only, including forms such
  as "Off East of Miyagi".

Examples:

```
#EQ            → the latest 5 earthquakes, intensity 3 or higher
#EQ10 I4       → the latest 10 earthquakes, intensity 4 or higher
#eq5 m4 OFF SANRIKU → M4 or larger earthquakes off Sanriku, latest 5
```

Reply (one DM per earthquake):

```
[[EQ HISTORY]] 2026/12/05 23:14 Off Miyagi | M:5.8 | I:4
```

### `#TSU[n] [place]` — Tsunami warning history

Recent tsunami warnings and advisories, including liftings, newest first.
`n` defaults to 5. `place` filters by coastal region name.

```
#TSU3 Miyagi
```

### `#WX [L<level>] [place]` — Weather warnings (current)

Warnings and advisories **currently in effect**.

- `L`: minimum warning level, e.g. `L2`. Omit it to get everything.
- `place`: matched against the English area name. Area names end with the
  prefecture, so `Tokyo` matches all Tokyo areas including the Izu and Ogasawara
  islands, `Tokyo Region` matches the mainland part only, and `Ogasawara`
  matches the Ogasawara Islands only.

```
#WX L2 Tokyo
```

Reply:

```
[[WEATHER WARNING]] 2026/12/06 06:40
Tokyo Region, TOKYO|L:3 Heavy Rain Warning since 05:12|L:2 Flood Advisory since 04:48
```

### `#TY` — Typhoons (current)

Typhoons currently active. Typhoons that have dissipated are not returned.

### `#FLD [place]` — River flood information (current)

Rivers currently at warning level or higher. `place` filters by river or area name.

```
#FLD Tama
```

### `#VOL [place]` — Volcanoes (current)

Current volcanic alert levels. `place` filters by volcano name.

```
#VOL Sakurajima
```

## When nothing matches

You still receive one DM saying so, echoing your conditions, for example:

```
[[EQ HISTORY]] No earthquakes matched: I>=4, M>=5, Off Sanriku
[[WEATHER WARNING]] No active warnings: Tokyo, Level >= 2
```
