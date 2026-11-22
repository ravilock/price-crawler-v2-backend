package profile

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Profile struct {
	ID        bson.ObjectID `bson:"_id"`
	Subject   string        `bson:"keycloak_subject"`
	Name      string        `bson:"name"`
	Email     string        `bson:"email"`
	CreatedAt time.Time     `bson:"created_at"`
	UpdatedAt time.Time     `bson:"updated_at"`
}

type Store struct {
	profiles *mongo.Collection
}

func NewStore(database *mongo.Database) *Store {
	return &Store{profiles: database.Collection("user_profiles")}
}

func (s *Store) LoadOrCreate(ctx context.Context, subject, name, email string) (Profile, error) {
	filter := bson.M{"keycloak_subject": subject}
	var stored Profile
	err := s.profiles.FindOne(ctx, filter).Decode(&stored)
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return stored, err
	}

	now := time.Now().UTC()
	created := Profile{
		ID: bson.NewObjectID(), Subject: subject, Name: name, Email: email,
		CreatedAt: now, UpdatedAt: now,
	}
	_, err = s.profiles.InsertOne(ctx, created)
	if mongo.IsDuplicateKeyError(err) {
		// Another first request may have inserted this subject.
		if readErr := s.profiles.FindOne(ctx, filter).Decode(&stored); readErr != nil {
			return Profile{}, readErr
		}
		return stored, nil
	}
	if err != nil {
		return Profile{}, err
	}
	return created, nil
}
