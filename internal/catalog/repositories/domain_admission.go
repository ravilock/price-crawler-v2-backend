package repositories

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var ErrInvalidAdmission = errors.New("invalid admission")
var domainPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?$`)

type DomainAdmission struct{ states *mongo.Collection }

func NewDomainAdmission(db *mongo.Database) *DomainAdmission {
	return &DomainAdmission{states: db.Collection("domain_request_state")}
}

func (r *DomainAdmission) Claim(ctx context.Context, domain, token string, now, leaseUntil, nextStart time.Time) (bool, error) {
	if !domainPattern.MatchString(domain) || strings.Contains(domain, "..") || token == "" || !leaseUntil.After(now) || nextStart.Before(leaseUntil.Add(10*time.Second)) {
		return false, ErrInvalidAdmission
	}
	_, err := r.states.InsertOne(ctx, bson.M{"_id": domain, "next_start_at": now, "updated_at": now})
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return false, err
	}
	filter := bson.M{"_id": domain, "block_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}, "next_start_at": bson.M{"$lte": now}, "$or": bson.A{bson.M{"admission_request_id": bson.M{"$exists": false}}, bson.M{"lease_expires_at": bson.M{"$lte": now}}}}
	update := bson.M{"$set": bson.M{"admission_request_id": token, "lease_expires_at": leaseUntil, "last_start_at": now, "next_start_at": nextStart, "updated_at": now}}
	result, err := r.states.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

func (r *DomainAdmission) Finish(ctx context.Context, domain, token string, now time.Time, blockID, reason string, retryAt time.Time) (bool, error) {
	if domain == "" || token == "" || (blockID == "") != (reason == "") {
		return false, ErrInvalidAdmission
	}
	filter := bson.M{"_id": domain, "admission_request_id": token, "block_id": bson.M{"$exists": false}, "block_reason": bson.M{"$exists": false}}
	fields := bson.M{"updated_at": now}
	if blockID != "" {
		fields["block_id"], fields["block_reason"] = blockID, reason
		if !retryAt.IsZero() {
			fields["retry_at"] = retryAt
		}
	}
	update := bson.M{"$set": fields, "$unset": bson.M{"admission_request_id": "", "lease_expires_at": ""}}
	result, err := r.states.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

func (r *DomainAdmission) Clear(ctx context.Context, domain, blockID string, now time.Time) (bool, error) {
	if domain == "" || blockID == "" {
		return false, ErrInvalidAdmission
	}
	filter := bson.M{"_id": domain, "block_id": blockID, "$or": bson.A{bson.M{"retry_at": bson.M{"$exists": false}}, bson.M{"retry_at": bson.M{"$lte": now}}}}
	update := bson.M{"$set": bson.M{"updated_at": now}, "$unset": bson.M{"block_id": "", "block_reason": "", "retry_at": ""}}
	result, err := r.states.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

func (r *DomainAdmission) State(ctx context.Context, domain string) (models.SourceRequestState, error) {
	var state models.SourceRequestState
	err := r.states.FindOne(ctx, bson.M{"_id": domain}).Decode(&state)
	return state, err
}
