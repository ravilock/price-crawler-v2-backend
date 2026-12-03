package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type Record struct {
	ID                       bson.ObjectID   `bson:"_id"`
	OwnerID                  bson.ObjectID   `bson:"owner_id"`
	ProductID                bson.ObjectID   `bson:"product_id"`
	Active                   bool            `bson:"active"`
	PeriodStartedAt          *time.Time      `bson:"period_started_at,omitempty"`
	LifecycleVersion         int64           `bson:"lifecycle_version"`
	Deleting                 bool            `bson:"deleting,omitempty"`
	CommittedNotificationIDs []bson.ObjectID `bson:"committed_notification_ids,omitempty"`
	CreatedAt                time.Time       `bson:"created_at"`
	UpdatedAt                time.Time       `bson:"updated_at"`
}

type Product struct {
	ID        bson.ObjectID
	Title     string
	Variant   string
	Packaging string
}
