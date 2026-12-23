package wire

// Property types (T§10). Properties are Key-Value-Pairs (T§8.3): even types
// carry a vi64 value.

// PropImmutableProperties is a Track or Object Property whose value is
// itself a list of properties that relays must never add, change or remove;
// its serialization must not change (T§10.7). Processors look for a
// property in both the mutable list and this container. Odd type: its value
// is length-prefixed bytes.
const PropImmutableProperties uint64 = 0x0B

// Object Property types.
const (
	// PropPriorGroupIDGap is the number of Groups before this object's Group
	// that do not and will never exist (T§10.8). Only the original publisher
	// may add it; relays forward it unchanged.
	PropPriorGroupIDGap uint64 = 0x3C
	// PropPriorObjectIDGap is the number of Objects before this one in its
	// Group that do not and will never exist (T§10.9). Same relay rules.
	PropPriorObjectIDGap uint64 = 0x3E
)

// Track Property types (T§10).
const (
	// PropMaxCacheDuration is how many milliseconds an Object may be served
	// from a cache, counted from when it started arriving. The same limit
	// applies to cached Does Not Exist and Gone states (T§10.3).
	PropMaxCacheDuration uint64 = 0x04
)

// Delivery timeout types: Track Properties, and Object Properties on the
// first object of a subgroup, which override the Track value for that
// subgroup (T§10.1, T§10.2). Values are milliseconds; 0 means none. The same
// types are SUBSCRIBE parameters for the subscriber's values (T§9.19.3,
// T§9.19.4).
const (
	PropObjectDeliveryTimeout   uint64 = 0x02
	PropSubgroupDeliveryTimeout uint64 = 0x06
)

// Track Property types used to interpret data streams (T§10.4, T§10.5).
const (
	// PropDefaultPublisherPriority is the Publisher Priority (0–255) that
	// subgroups and datagrams without a Priority field inherit. Absent, it
	// is 128.
	PropDefaultPublisherPriority uint64 = 0x0E
	// PropDefaultPublisherGroupOrder is the default group order: 0x1
	// Ascending (the default) or 0x2 Descending.
	PropDefaultPublisherGroupOrder uint64 = 0x22
)
