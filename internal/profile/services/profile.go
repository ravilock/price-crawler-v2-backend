package services

import (
	"context"
	"errors"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type Store interface {
	FindBySubject(context.Context, string) (profile.Profile, error)
	Insert(context.Context, profile.Profile) error
}

type Service struct{ store Store }

func New(store Store) *Service { return &Service{store: store} }

func (s *Service) LoadOrCreate(ctx context.Context, subject, name, email string) (profile.Profile, error) {
	stored, err := s.store.FindBySubject(ctx, subject)
	if !errors.Is(err, profile.ErrNotFound) {
		return stored, err
	}
	now := time.Now().UTC()
	created := profile.Profile{ID: bson.NewObjectID(), Subject: subject, Name: name, Email: email, CreatedAt: now, UpdatedAt: now}
	if err := s.store.Insert(ctx, created); err != nil {
		if errors.Is(err, profile.ErrDuplicate) {
			return s.store.FindBySubject(ctx, subject)
		}
		return profile.Profile{}, err
	}
	return created, nil
}
