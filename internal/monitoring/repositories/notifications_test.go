package repositories

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestNotificationCursorRoundTrip proves the opaque cursor carries both the
// event time and ID so equal-time pages resume exactly at the boundary.
func TestNotificationCursorRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	id := bson.NewObjectID()

	decoded, err := decodeNotificationCursor(encodeNotificationCursor(at, id))

	require.NoError(t, err)
	require.Equal(t, at, decoded.At)
	require.Equal(t, id.Hex(), decoded.ID)
}

func TestNotificationCursorRejectsInvalidValues(t *testing.T) {
	zeroTime := encodeNotificationCursor(time.Time{}, bson.NewObjectID())
	badID := base64.RawURLEncoding.EncodeToString([]byte(`{"at":"2026-12-03T12:05:00Z","i":"short"}`))
	for name, value := range map[string]string{
		"bad base64": "not-base64",
		"empty":      "",
		"zero time":  zeroTime,
		"bad id":     badID,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeNotificationCursor(value)
			require.ErrorIs(t, err, monitoring.ErrInvalidInput)
		})
	}
}

// TestListNotificationsValidatesLimit proves the store rejects an out-of-range
// limit before any storage access.
func TestListNotificationsValidatesLimit(t *testing.T) {
	store := &Store{}
	owner := bson.NewObjectID()
	for _, limit := range []int{0, -1, 101} {
		_, err := store.ListNotifications(t.Context(), owner, models.NotificationFilter{Limit: limit})
		require.ErrorIs(t, err, monitoring.ErrInvalidInput)
	}
}
