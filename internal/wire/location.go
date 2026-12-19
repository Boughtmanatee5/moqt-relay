package wire

import (
	"cmp"
	"fmt"
)

// Location identifies an object within a track: {Group, Object} (T§8.2).
// There is no "none" value: {0,0} is a real location. Messages where a
// Location may be absent (e.g. LARGEST_OBJECT before anything is published)
// should use (Location, bool) or *Location.
type Location struct {
	Group  uint64
	Object uint64
}

// Compare orders by Group, then Object (T§8.2): -1, 0 or +1.
// It works directly with slices.SortFunc and slices.BinarySearchFunc.
func (a Location) Compare(b Location) int {
	if c := cmp.Compare(a.Group, b.Group); c != 0 {
		return c
	}
	return cmp.Compare(a.Object, b.Object)
}

// Less reports whether a comes before b (T§8.2).
func (a Location) Less(b Location) bool { return a.Compare(b) < 0 }

func (l Location) String() string { return fmt.Sprintf("{%d,%d}", l.Group, l.Object) }

// AppendLocation appends l as Group (vi64), Object (vi64).
func AppendLocation(b []byte, l Location) []byte {
	return AppendVarint(AppendVarint(b, l.Group), l.Object)
}
