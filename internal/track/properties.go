package track

import (
	"fmt"
	"math"

	"github.com/Boughtmanatee5/moqt-relay/internal/wire"
)

// propertyScope is where a list of properties came from: an object or a
// track. Some properties are only allowed in one of them (T§8.4).
type propertyScope uint8

const (
	scopeObject propertyScope = iota
	scopeTrack
)

func (s propertyScope) String() string {
	if s == scopeTrack {
		return "track"
	}
	return "object"
}

// parsedProperties holds the properties the cache understands. Every other
// property is opaque: cached and forwarded unchanged.
type parsedProperties struct {
	priorGroupGap    *uint64 // Object only (T§10.8)
	priorObjectGap   *uint64 // Object only (T§10.9)
	maxCacheDuration *uint64 // Track only, in milliseconds (T§10.3)
	defaultPriority  *uint64 // Track only, DEFAULT_PUBLISHER_PRIORITY (T§10.4)
	objectTimeout    *uint64 // Track or Object, in milliseconds (T§10.2)
	subgroupTimeout  *uint64 // Track or Object, in milliseconds (T§10.1)
	// immutable is the raw Immutable Properties value, compared byte for
	// byte when a duplicate object arrives (its serialization must not
	// change, T§10.7).
	immutable    []byte
	hasImmutable bool
}

// parseProperties reads the supported properties from an encoded property
// list, looking in both the mutable list and the Immutable Properties
// container, as T§10.7 requires. Any of these is ErrMalformedTrack (T§12.1):
//   - a list or container that can't be decoded;
//   - a supported property more than once, counting both lists;
//   - a supported property outside its scope, such as a Track-only property
//     on an object;
//   - Immutable Properties more than once, or nested inside itself;
//   - a DEFAULT_PUBLISHER_PRIORITY above 255.
func parseProperties(encoded []byte, scope propertyScope) (parsedProperties, error) {
	var parsed parsedProperties
	if len(encoded) == 0 {
		return parsed, nil
	}
	pairs, err := decodeProperties(encoded)
	if err != nil {
		return parsed, fmt.Errorf("%w: %v properties: %v", ErrMalformedTrack, scope, err)
	}
	for _, pair := range pairs {
		if pair.Type != wire.PropImmutableProperties {
			if err := parsed.record(pair, scope); err != nil {
				return parsedProperties{}, err
			}
			continue
		}
		if parsed.hasImmutable {
			return parsedProperties{}, fmt.Errorf("%w: Immutable Properties appears twice", ErrMalformedTrack)
		}
		parsed.immutable, parsed.hasImmutable = pair.Bytes, true
		innerPairs, err := decodeProperties(pair.Bytes)
		if err != nil {
			return parsedProperties{}, fmt.Errorf("%w: Immutable Properties: %v", ErrMalformedTrack, err)
		}
		for _, innerPair := range innerPairs {
			if innerPair.Type == wire.PropImmutableProperties {
				return parsedProperties{}, fmt.Errorf("%w: Immutable Properties nested inside itself", ErrMalformedTrack)
			}
			if err := parsed.record(innerPair, scope); err != nil {
				return parsedProperties{}, err
			}
		}
	}
	return parsed, nil
}

// record stores one supported property, rejecting repeats and properties
// outside their scope. Unsupported properties are ignored.
func (p *parsedProperties) record(pair wire.KeyValue, scope propertyScope) error {
	var target **uint64
	var allowed propertyScope
	anyScope := false
	switch pair.Type {
	case wire.PropPriorGroupIDGap:
		target, allowed = &p.priorGroupGap, scopeObject
	case wire.PropPriorObjectIDGap:
		target, allowed = &p.priorObjectGap, scopeObject
	case wire.PropMaxCacheDuration:
		target, allowed = &p.maxCacheDuration, scopeTrack
	case wire.PropObjectDeliveryTimeout:
		target, anyScope = &p.objectTimeout, true
	case wire.PropSubgroupDeliveryTimeout:
		target, anyScope = &p.subgroupTimeout, true
	case wire.PropDefaultPublisherPriority:
		target, allowed = &p.defaultPriority, scopeTrack
		if pair.Value > math.MaxUint8 {
			return fmt.Errorf("%w: DEFAULT_PUBLISHER_PRIORITY %d is above 255", ErrMalformedTrack, pair.Value)
		}
	default:
		return nil // opaque to the cache
	}
	if !anyScope && scope != allowed {
		return fmt.Errorf("%w: property %#x is only allowed on a %v, found on a %v", ErrMalformedTrack, pair.Type, allowed, scope)
	}
	if *target != nil {
		return fmt.Errorf("%w: property %#x appears twice", ErrMalformedTrack, pair.Type)
	}
	value := pair.Value
	*target = &value
	return nil
}

// decodeProperties decodes a whole buffer of Key-Value-Pairs.
func decodeProperties(encoded []byte) (wire.KeyValues, error) {
	decoder := wire.NewDecoder(encoded)
	pairs := decoder.KeyValuesRest()
	if err := decoder.Finish(); err != nil {
		return nil, err
	}
	return pairs, nil
}
