package repositories

import (
	"context"
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Store struct {
	profiles *mongo.Collection
}

func NewStore(database *mongo.Database) *Store {
	return &Store{profiles: database.Collection("user_profiles")}
}

func (s *Store) FindBySubject(ctx context.Context, subject string) (profile.Profile, error) {
	var stored profile.Profile
	err := s.profiles.FindOne(ctx, bson.M{"keycloak_subject": subject}).Decode(&stored)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return profile.Profile{}, profile.ErrNotFound
	}
	return stored, err
}

func (s *Store) Insert(ctx context.Context, record profile.Profile) error {
	_, err := s.profiles.InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		return profile.ErrDuplicate
	}
	return err
}
