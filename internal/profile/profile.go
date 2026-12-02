package profile

import (
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Profile struct {
	ID        bson.ObjectID `bson:"_id"`
	Subject   string        `bson:"keycloak_subject"`
	Name      string        `bson:"name"`
	Email     string        `bson:"email"`
	CreatedAt time.Time     `bson:"created_at"`
	UpdatedAt time.Time     `bson:"updated_at"`
}

var ErrNotFound = errors.New("profile not found")
var ErrDuplicate = errors.New("profile already exists")
