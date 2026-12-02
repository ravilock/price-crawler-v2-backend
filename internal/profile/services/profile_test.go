package services

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type storeStub struct {
	find   func(context.Context, string) (profile.Profile, error)
	insert func(context.Context, profile.Profile) error
}

func (s storeStub) FindBySubject(ctx context.Context, subject string) (profile.Profile, error) {
	return s.find(ctx, subject)
}

func (s storeStub) Insert(ctx context.Context, record profile.Profile) error {
	return s.insert(ctx, record)
}

func TestLoadOrCreate(t *testing.T) {
	t.Run("returns a saved profile", func(t *testing.T) {
		store := NewMockStore(t)
		saved := profile.Profile{Subject: "subject", Name: "saved"}
		store.EXPECT().FindBySubject(mock.Anything, "subject").Return(saved, nil).Once()
		got, err := New(store).LoadOrCreate(t.Context(), "subject", "new", "email")
		require.NoError(t, err)
		require.Equal(t, saved, got)
	})
	t.Run("creates a missing profile", func(t *testing.T) {
		var saved profile.Profile
		service := New(storeStub{
			find:   func(context.Context, string) (profile.Profile, error) { return profile.Profile{}, profile.ErrNotFound },
			insert: func(_ context.Context, record profile.Profile) error { saved = record; return nil },
		})
		got, err := service.LoadOrCreate(t.Context(), "subject", "name", "email")
		require.NoError(t, err)
		require.Equal(t, saved, got)
		require.Equal(t, "subject", got.Subject)
		require.False(t, got.ID.IsZero())
		require.Equal(t, got.CreatedAt, got.UpdatedAt)
	})
	t.Run("reads the winner after a duplicate", func(t *testing.T) {
		calls := 0
		winner := profile.Profile{Subject: "subject", Name: "winner"}
		service := New(storeStub{
			find: func(context.Context, string) (profile.Profile, error) {
				calls++
				if calls == 1 {
					return profile.Profile{}, profile.ErrNotFound
				}
				return winner, nil
			},
			insert: func(context.Context, profile.Profile) error { return fmt.Errorf("wrapped: %w", profile.ErrDuplicate) },
		})
		got, err := service.LoadOrCreate(t.Context(), "subject", "name", "email")
		require.NoError(t, err)
		require.Equal(t, winner, got)
	})
	t.Run("returns storage errors", func(t *testing.T) {
		outage := errors.New("storage unavailable")
		service := New(storeStub{find: func(context.Context, string) (profile.Profile, error) { return profile.Profile{}, outage }})
		_, err := service.LoadOrCreate(t.Context(), "subject", "name", "email")
		require.ErrorIs(t, err, outage)
	})
}
