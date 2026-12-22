# Test 2, filter test

Course checklist item: "Filter test: a known sample with matching and non-matching records is routed
correctly."

What it proves: records that should be kept leave `RouteOnAttribute` on `keep`, and records that should be
dropped leave on `unmatched`, for a sample whose answer is known in advance.

## The sample

Two samples, because one of them cannot cover both cases on its own:

| Sample | Records | Kept | Dropped | Why |
| --- | --- | --- | --- | --- |
| `data/fallback/opensky-states-20261222T054807Z.json`, a real capture | 3 | 3 | 0 | nothing in the box was on the ground at 05:35:44Z |
| `data/test-fixtures/mixed-snapshot.json`, hand built and labelled as such | 4 | 2 | 2 | one aircraft on the ground, one with a null altitude |

The real capture is the honest answer to "what does the live box look like", and it is also the case where no
aircraft is on the ground, which is exactly the situation a filter test usually gets wrong by reporting a
failure that is not one. The hand built fixture supplies the two drop reasons that the real capture does not
contain.

## Steps, with the fallback path

1. Copy both files into the `GetFile` input folder. Stop `InvokeHTTP`, start `GetFile`.
2. Clear the Kafka topic or use a fresh one, so the consumer counts are unambiguous.
3. Let `GetFile` run once. It keeps the source file, so stop it after the first pass to avoid a second copy.
4. Read the queue counts on the two outgoing connections of `RouteOnAttribute`: `keep` and `unmatched`.
5. Open the `DROPPED` LogAttribute entries and check the attributes of the dropped records: `on_ground`
   `true` for one, and an empty `altitude_m` for the other.
6. Run the same rules in Python as a cross-check:
   `cd tests && python3 -m unittest discover -s . -v`. The counts must match the canvas.

## Expected results

| Run | `keep` | `unmatched` |
| --- | --- | --- |
| real capture only | 3 | 0 |
| mixed fixture only | 2 | 2 |
| both files in the folder, one pass | 5 | 2 |

## What was run on the build machine

`tests/filter_rules.py` and `tests/test_filter_rules.py` implement the same rules and are runnable without
NiFi. The full output is in `evidence/2026-12-22-filter-test/unittest.txt`: 14 tests, all passing, covering
the real capture, the mixed fixture, an all-on-the-ground snapshot, the string `"false"` that NiFi holds,
a blank country, a null velocity and a response with `states` null. The canvas counts are still produced on
the team's machine, because NiFi did not run here.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/filter-test-real.png` | `keep` 3, `unmatched` 0 for the real capture |
| `evidence/filter-test-mixed.png` | `keep` 2, `unmatched` 2 for the mixed fixture |
| `evidence/filter-test-dropped.png` | the `DROPPED` log entries with the attribute that caused each drop |
| `evidence/filter-test-expression.png` | the `RouteOnAttribute` properties with the full expression visible |
