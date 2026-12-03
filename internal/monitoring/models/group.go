package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Group is one private interest group that one entrepreneur owns.
type Group struct {
	ID            bson.ObjectID  `bson:"_id"`
	OwnerID       bson.ObjectID  `bson:"owner_id"`
	Name          string         `bson:"name"`
	DeletedAt     *time.Time     `bson:"deleted_at,omitempty"`
	PendingAudits []PendingAudit `bson:"pending_audits,omitempty"`
	CreatedAt     time.Time      `bson:"created_at"`
	UpdatedAt     time.Time      `bson:"updated_at"`
}

// GroupItem is one reference from a group to a catalog product.
type GroupItem struct {
	ID            bson.ObjectID  `bson:"_id"`
	GroupID       bson.ObjectID  `bson:"group_id"`
	OwnerID       bson.ObjectID  `bson:"owner_id"`
	ProductID     bson.ObjectID  `bson:"product_id"`
	DeletedAt     *time.Time     `bson:"deleted_at,omitempty"`
	PendingAudits []PendingAudit `bson:"pending_audits,omitempty"`
	CreatedAt     time.Time      `bson:"created_at"`
}

// GroupItemView is one group item joined with its catalog product details.
type GroupItemView struct {
	ProductID bson.ObjectID `bson:"product_id"`
	Title     string        `bson:"title"`
	Variant   string        `bson:"variant"`
	Packaging string        `bson:"packaging"`
	AddedAt   time.Time     `bson:"added_at"`
}

// GroupView is one group with its live item count and optional item list.
type GroupView struct {
	Group     Group
	ItemCount int
	Items     []GroupItemView
}
