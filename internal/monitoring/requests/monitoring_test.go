package requests

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestToggleActiveJSON(t *testing.T) {
	for _, tc := range []struct {
		name   string
		body   string
		valid  bool
		active *bool
	}{
		{name: "false", body: `{"active":false}`, valid: true, active: new(bool)},
		{name: "null", body: `{"active":null}`, valid: true},
		{name: "duplicate", body: `{"active":false,"active":true}`},
		{name: "wrong case", body: `{"Active":false}`},
		{name: "extra field", body: `{"active":false,"other":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request ToggleActive
			err := json.Unmarshal([]byte(tc.body), &request)
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.active, request.Active)
		})
	}
}
