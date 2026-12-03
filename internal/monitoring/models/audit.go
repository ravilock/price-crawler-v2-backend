package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	AuditActionRuleCreate      = "rule_create"
	AuditActionRuleDelete      = "rule_delete"
	AuditActionGroupCreate     = "group_create"
	AuditActionGroupRename     = "group_rename"
	AuditActionGroupDelete     = "group_delete"
	AuditActionGroupItemAdd    = "group_item_add"
	AuditActionGroupItemRemove = "group_item_remove"

	AuditEntityAlertRule         = "alert_rule"
	AuditEntityInterestGroup     = "interest_group"
	AuditEntityInterestGroupItem = "interest_group_item"
)

// AuditRecord is one durable monitoring audit entry. The unique event_key
// makes a repeated flush idempotent.
type AuditRecord struct {
	ID         bson.ObjectID `bson:"_id"`
	EventKey   string        `bson:"event_key"`
	ActorID    bson.ObjectID `bson:"actor_id"`
	Action     string        `bson:"action"`
	EntityID   bson.ObjectID `bson:"entity_id"`
	EntityType string        `bson:"entity_type"`
	Time       time.Time     `bson:"time"`
	Before     *bson.M       `bson:"before,omitempty"`
	After      bson.M        `bson:"after,omitempty"`
}
