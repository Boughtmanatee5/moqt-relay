package track

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDeliveryTimeoutsCombine(t *testing.T) {
	tests := []struct {
		name        string
		left, right DeliveryTimeouts
		want        DeliveryTimeouts
	}{
		{"both zero", DeliveryTimeouts{}, DeliveryTimeouts{}, DeliveryTimeouts{}},
		{"one side zero", DeliveryTimeouts{Object: time.Second}, DeliveryTimeouts{Subgroup: 2 * time.Second},
			DeliveryTimeouts{Object: time.Second, Subgroup: 2 * time.Second}},
		{"smaller wins", DeliveryTimeouts{Object: time.Second, Subgroup: 5 * time.Second}, DeliveryTimeouts{Object: 3 * time.Second, Subgroup: 4 * time.Second},
			DeliveryTimeouts{Object: time.Second, Subgroup: 4 * time.Second}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.left.Combine(tc.right))
			assert.Equal(t, tc.want, tc.right.Combine(tc.left), "symmetric")
		})
	}
}

func TestDeliveryTimeoutsForDatagram(t *testing.T) {
	assert.Zero(t, DeliveryTimeouts{}.ForDatagram())
	assert.Equal(t, time.Second, DeliveryTimeouts{Subgroup: time.Second}.ForDatagram())
	assert.Equal(t, time.Second, DeliveryTimeouts{Object: 3 * time.Second, Subgroup: time.Second}.ForDatagram())
}
