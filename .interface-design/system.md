# Design System — HCMC Live Traffic Platform

## Direction
- **Personality:** Saigon Daylight Cartography (Precision & Approachability)
- **Theme:** Light Mode Default (harmonizes with OpenFreeMap Liberty daylight street basemap)
- **Depth Strategy:** Frosted Spatial Glass (`backdrop-filter: blur(20px) saturate(180%)`) + Layered Subtle Shadows for floating map controls; Crisp Raised Bento Cards (`--shadow-card`) on `#F7F8FA` alabaster canvas for Analytics Dashboard.

## Tokens
- **Canvas:** `--canvas-daylight: #F7F8FA`
- **Raised Card:** `--surface-card: #FFFFFF`
- **Frosted Overlay:** `--glass-frosted: rgba(255, 255, 255, 0.90)`
- **Ink Hierarchy:** `#0F172A` (primary) → `#475569` (secondary) → `#64748B` (muted)
- **Single Brand Accent:** `--transit-teal: #0D9488` (Saigon public transit / Metro Line 1 identity)
- **Semantic Traffic Scale (strictly reserved for congestion):**
  - Free-flow (`>=80%`): `#10B981`
  - Moderate (`60–80%`): `#F59E0B`
  - Congested (`40–60%`): `#F97316`
  - Severe (`<40%`): `#EF4444`

## Typography
- **Display & UI:** `Plus Jakarta Sans` (full Vietnamese diacritics, tight heading tracking)
- **Data & Telemetry:** `JetBrains Mono` with `font-variant-numeric: tabular-nums`
