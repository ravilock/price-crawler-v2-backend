package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Record struct {
	ID        bson.ObjectID `bson:"_id"`
	OwnerID   bson.ObjectID `bson:"owner_id"`
	ProductID bson.ObjectID `bson:"product_id"`
	Active    bool          `bson:"active"`
	CreatedAt time.Time     `bson:"created_at"`
	UpdatedAt time.Time     `bson:"updated_at"`
}

type Product struct {
	ID        bson.ObjectID
	Title     string
	Variant   string
	Packaging string
}
