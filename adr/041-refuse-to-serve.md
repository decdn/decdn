# ADR 041: Refuse-to-Serve Economics

**Status:** Accepted

## Context

On a cache miss, a node buys the bytes from another node and sells them to the
client. The node must decide the most that it pays for those bytes.

The protocol does not require a node to serve. A refusal is not an offense. A
node that pays more than it charges loses money on each such sale, and the
seller sets that price. Thus the node needs a limit that no other party can
move.

A route to buy from does not always exist. A blob can have no reachable holder.
Each holder can also ask more than the node pays. Both are ordinary outcomes,
not errors.

## Decision

### The buy ceiling

**A node never pays more than it charges, unless its operator sets a higher
limit.**

The buy ceiling is the most that a node pays another node per MB on a cache
miss. The operator can set it with `cache.max_rate_per_mb`. When the operator
does not set it, the ceiling is the node's own sell rate, `payment.rate_per_mb`.

- An explicit value wins, higher or lower than the sell rate.
- The value is literal. With a ceiling of `0`, the node buys only from a node
  that quotes it zero.
- The ceiling is the same for every blob, every source and every requester. The
  popularity of a blob does not change it. A miss for a peer in
  `payment.free_peers` uses the same ceiling.
- The ceiling is node-local configuration. It is not a wire value and not a
  governance parameter. A change needs a restart.

The ceiling is only a limit. Each node sets its own sell rate, and selection
prefers a cheaper source
([ADR 001 § Node Selection Algorithm](001-network.md#node-selection-algorithm)).
Thus a node buys below its ceiling when it finds a lower price. A zero quote
([ADR 005 § Quote rules](005-protocol.md#quote-rules)) is at or below every
ceiling.

### Enforcement

The node applies the ceiling two times:

1. **At discovery.** Each candidate signs its rate in its discovery answer. The
   node drops a candidate that quotes above the ceiling, before it ranks the
   candidates. For a short time, it does not ask that candidate for the blob
   again.
2. **At each paid stream.** The lane of a source has a rate ceiling: the lower
   of the buy ceiling and the source's discovery quote
   ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)).
   The node refuses a stream that quotes above it, and pays nothing on that
   stream.

A quote above the ceiling does not change the reputation of the source. The
ceiling is a choice of the buyer, not a fault of the seller.

### No route is a valid outcome

When no source is at or below the ceiling, the node answers the client
`NotFound`. It gives the same answer when it finds no holder. Thus the answer
does not show the price limit of the node. The node shows the difference only in
a local metric and in its log.

The node gives no route hint. A node could use a hint to send clients to an
expensive node of a partner. The client continues with its own discovery
([ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)).

A refused client is not certain to reach a holder. A client asks a sample of the
participating nodes in each discovery round, and it does no DHT lookup. It finds
a blob when a node in a sample holds it or can buy it. When no such node serves
the blob, the client asks the origins of the namespace
([ADR 012 § Origin fallback](012-client.md#origin-fallback)).

### Scope: purchases from other nodes only

The ceiling applies when a node buys bytes from another node. It does not apply
when a node reads its own origin backend, because the node buys nothing there.
The decision to serve foreign namespaces at all is a separate setting,
`cache.relay_foreign_namespaces`.

## Consequences

### Positive

- The node knows its maximum price before it asks a source, and no other party
  can raise it.
- The rule has one input from the operator. It needs no state, no forecast and no
  chain read.
- A flat market works. When all nodes charge the same rate, each node can buy a
  blob that it does not hold.
- The refusal is the same `NotFound` as any other miss.

### Negative

- A node that buys at its own sell rate loses the service fee
  ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) on the first sale of the
  bytes. It recovers the fee when it sells the same bytes again from its cache.
- A node does not buy a blob whose holders all charge more than it does, also
  when many clients want that blob. The operator can raise the sell rate or set
  a higher ceiling.

## Acceptance Criteria

1. With no `cache.max_rate_per_mb`, the ceiling is `payment.rate_per_mb`.
2. An explicit `cache.max_rate_per_mb` is the ceiling, higher or lower than the
   sell rate. A value of `0` permits only zero quotes.
3. The node buys at a quote equal to the ceiling. It refuses a quote above the
   ceiling, for a popular blob also.
4. A source above the ceiling does not prevent a purchase from a cheaper source.
5. The node refuses a paid stream that quotes above the ceiling, before it pays
   on that stream.
6. When every source quotes above the ceiling, or discovery finds no holder, the
   client gets `NotFound` and no route hint.
7. A read of the node's own origin backend does not use the ceiling.
