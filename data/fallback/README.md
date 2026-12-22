# Saved OpenSky response (fallback)

One real response from the OpenSky Network REST API, saved so the pipeline can be demonstrated without
internet access, or when the API changes.

| Item | Value |
| --- | --- |
| File | `opensky-states-sample.json` |
| Requested URL | `https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33` |
| Snapshot time inside the response | 1797917744 (2026-12-22T05:35:44Z) |
| Records (`states` length) | 3 |
| On the ground | 0 |
| Origin countries in the sample | Turkey, Ukraine, Russian Federation |
| Altitudes (m) | 11277.6, 10668.0, 9745.98 |
| Velocities (m/s) | 248.57, 225.75, 230.41 |

The file is the response body, unmodified apart from pretty printing with two space indentation so it is
readable in review. The values are untouched. The snapshot time above is the `time` field of the response
itself, not a property of the file.

With the filter rules in `tests/filter_rules.py`, this sample gives **3 records kept and 0 dropped**, because
no aircraft in the box was on the ground in that snapshot. That is the real case the course test asks about,
and it is why the filter test also uses `data/test-fixtures/mixed-snapshot.json`, which is hand built and
labelled as such.

To save a fresh response, run `scripts/capture-fallback.sh`.

Data: The OpenSky Network, https://opensky-network.org . Research and non commercial use.
