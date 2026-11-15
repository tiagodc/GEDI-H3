# L4A lowestmode coordinates can differ from L2A
> L4A lat/lon/elev_lowestmode mostly equal L2A's, but regional algorithm settings make some shots differ; don't QA them as equal
updated: 2026-11-14T15:35:47-05:00

## Fact
L4A stores its own `lat_lowestmode`, `lon_lowestmode` and `elev_lowestmode`. Most shots match the L2A values exactly. Some
regional subsets of L4A used different algorithm settings to choose which L2A setting group (`a1`..`a10`) feeds the AGBD
model, and those shots carry the coordinates of that setting group. So L4A can differ slightly from L2A's default
(selected-algorithm) lowestmode. Source: the data owner (2026-11).

## How to apply
- When validating a database that holds both, don't expect `*_l4a == *_l2a` everywhere. Report the agreement fraction, and
  check that the differing shots match one of L2A's `geolocation/{lat,lon,elev}_lowestmode_aN` columns.
- The L4A values matter for internal UMD work and hardly at all for end users. Keep both sets of columns; don't drop
  the L4A ones as duplicates.
