# Consumer Groups — Why They Exist (80/20)

## Table of Contents
- [Consumer Groups — Why They Exist (80/20)](#consumer-groups--why-they-exist-(8020))
  - [Diagram — Same group vs different groups](#diagram--same-group-vs-different-groups)


- **Parallelism without duplication**: one partition -> one consumer *within the same group*.
- **Load balancing**: auto rebalancing when instances join/leave.
- **Offsets per group**: stored in `__consumer_offsets`.
- **Basis for replays**: new group = fresh offsets; reset offsets safely.
- **Horizontal scaling**: capped by number of partitions.

## Diagram — Same group vs different groups
```
Topic: orders  (3 partitions: P0, P1, P2)

Case 1 – Same Group ("groupA"):
  C1 -> P0,P1
  C2 -> P2
Result: partitions split, no duplicates.

Case 2 – Different Groups ("groupA" and "groupB"):
  Group A: C1A -> P0,P1,P2
  Group B: C1B -> P0,P1,P2
Result: both groups read ALL partitions independently.
```
