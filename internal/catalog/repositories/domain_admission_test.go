package repositories

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDomainAdmissionRejectsInvalidClaims(t *testing.T) {
	claims := &DomainAdmission{}
	now := time.Now()
	for _, domain := range []string{"", "EXAMPLE.COM", "example.com:443", "example..com", "https://example.com"} {
		_, err := claims.Claim(context.Background(), domain, "token", now, now.Add(time.Second), now.Add(11*time.Second))
		require.ErrorIs(t, err, ErrInvalidAdmission)
	}
	_, err := claims.Claim(context.Background(), "example.com", "token", now, now.Add(time.Second), now.Add(9*time.Second))
	require.ErrorIs(t, err, ErrInvalidAdmission)
	_, err = claims.Claim(context.Background(), "example.com", "token", now, now.Add(5*time.Second), now.Add(10*time.Second))
	require.ErrorIs(t, err, ErrInvalidAdmission)
	_, err = claims.Claim(context.Background(), "example.com", "token", now, now, now.Add(11*time.Second))
	require.ErrorIs(t, err, ErrInvalidAdmission)
}
