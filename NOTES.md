# Lab 2: Logical Clocks

**Students:** Kudaybergen Nazerke and Yerbol Saida

**Group:** IT-2404

**Mode:** Pair

## How to run my image

Use the full commit SHA of the submitted version:

docker pull ghcr.io/notnzerkeesh/cdc-lab2:<commit-sha>

To run the local test suite:

./test.sh

## One design decision and why

The system uses a separate FIFO queue and background
worker for each peer. This allows nodes to respond
immediately and retry failed requests during network
partitions. Unique message IDs prevent duplicate
delivery. Vector clocks detect concurrent versions,
while a separate dependency counter ensures causal
message delivery.

## One bug I had, how I found it, and the fix

The initial Part 1 tests failed with HTTP 404 because
the POST /say endpoint was not implemented.
After implementing message delivery and Lamport clocks,
all three Part 1 tests passed.

Fix:
https://github.com/notnzerkeesh/cdc-lab2/commit/1add7d7

## Test results

All 14 local tests passed in 15.87 seconds,
including the optional Chandy-Lamport snapshot.

AI assistance was used for implementation guidance,
explanations and troubleshooting.

## Team Contributions

### Yerbol Saida

- Set up the local development environment using WSL and Docker.
- Verified Part 4 (Replicated Store) and Part 5 (Chaos Testing).
- Ran baseline testing: all 14 original tests passed in 45.98 seconds.
- Added a new snapshot immutability test in
  tests/test_part6_snapshot_extra.py.
- Verified that a completed snapshot remains unchanged
  after subsequent money transfers.
- Ran regression testing: all 15 tests passed in 48.35 seconds.
- Verified the existing GitHub Actions test and publish jobs.
