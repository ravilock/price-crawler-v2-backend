package repositories

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var jobIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var offerIDPattern = regexp.MustCompile(`^[0-9a-f]{24}$`)
var jobTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// Jobs stores durable collection cycles and their request keys.
type Jobs struct {
	jobs *mongo.Collection
	keys *mongo.Collection
}

func NewJobs(db *mongo.Database) *Jobs {
	return &Jobs{jobs: db.Collection("catalog_jobs"), keys: db.Collection("catalog_request_keys")}
}

// Enqueue saves one cycle and maps the request key to it. An open cycle for
// the same operation and target is reused, so a manual key becomes an alias.
func (r *Jobs) Enqueue(ctx context.Context, intent models.JobIntent, requestKey string) (models.CollectionJob, bool, error) {
	if err := validateJobIntent(intent); err != nil {
		return models.CollectionJob{}, false, err
	}
	if !jobIDPattern.MatchString(requestKey) {
		return models.CollectionJob{}, false, catalog.ErrInvalidInput
	}
	if saved, err := r.JobByRequestKey(ctx, requestKey); err == nil {
		return saved, false, nil
	} else if !errors.Is(err, models.ErrRecordMissing) {
		return models.CollectionJob{}, false, err
	}
	_, err := r.jobs.InsertOne(ctx, jobDocument(intent))
	if err != nil {
		if !mongo.IsDuplicateKeyError(err) {
			return models.CollectionJob{}, false, err
		}
		saved, lookupErr := r.duplicateCycle(ctx, intent)
		if lookupErr != nil {
			return models.CollectionJob{}, false, lookupErr
		}
		if saved.Operation != intent.Operation || saved.Target != intent.Target {
			return models.CollectionJob{}, false, models.ErrJobConflict
		}
		if mapErr := r.mapRequestKey(ctx, requestKey, saved); mapErr != nil {
			return models.CollectionJob{}, false, mapErr
		}
		return saved, false, nil
	}
	job := jobFromIntent(intent)
	if err := r.mapRequestKey(ctx, requestKey, job); err != nil {
		return models.CollectionJob{}, false, err
	}
	return job, true, nil
}

func (r *Jobs) Job(ctx context.Context, id string) (models.CollectionJob, error) {
	if !jobIDPattern.MatchString(id) {
		return models.CollectionJob{}, catalog.ErrInvalidInput
	}
	var job models.CollectionJob
	err := r.jobs.FindOne(ctx, bson.M{"_id": id}).Decode(&job)
	return job, readError(err)
}

func (r *Jobs) JobByRequestKey(ctx context.Context, requestKey string) (models.CollectionJob, error) {
	if !jobIDPattern.MatchString(requestKey) {
		return models.CollectionJob{}, catalog.ErrInvalidInput
	}
	var key models.CollectionRequestKey
	if err := r.keys.FindOne(ctx, bson.M{"_id": requestKey}).Decode(&key); err != nil {
		return models.CollectionJob{}, readError(err)
	}
	return r.Job(ctx, key.JobID)
}

// Claim gives one worker the cycle lease. An expired lease can be claimed
// again, and the attempt count records each claim.
func (r *Jobs) Claim(ctx context.Context, id, token string, now, leaseUntil time.Time) (models.CollectionJob, bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || !leaseUntil.After(now) {
		return models.CollectionJob{}, false, catalog.ErrInvalidInput
	}
	filter := bson.M{
		"_id":    id,
		"open":   true,
		"due_at": bson.M{"$lte": now},
		"$or":    bson.A{bson.M{"claim_token": bson.M{"$exists": false}}, bson.M{"lease_expires_at": bson.M{"$lte": now}}},
	}
	update := bson.M{
		"$set": bson.M{"claim_token": token, "lease_expires_at": leaseUntil},
		"$inc": bson.M{"attempt_count": int32(1)},
	}
	var job models.CollectionJob
	err := r.jobs.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&job)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.CollectionJob{}, false, nil
	}
	return job, err == nil, err
}

// SaveRetry stores a later due time. Only the current claim token can write.
func (r *Jobs) SaveRetry(ctx context.Context, id, token string, now, retryAt time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || !retryAt.After(now) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": token}
	update := bson.M{
		"$set":   bson.M{"due_at": retryAt, "retry_at": retryAt, "dispatch_state": models.JobDispatchPending},
		"$unset": bson.M{"claim_token": "", "lease_expires_at": "", "dispatch_token": "", "dispatch_lease_expires_at": ""},
	}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// Complete closes the cycle with a final outcome. Only the current claim
// token can write a final state.
func (r *Jobs) Complete(ctx context.Context, id, token, outcome string, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || strings.TrimSpace(outcome) == "" || len(outcome) > 64 {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": token}
	update := bson.M{
		"$set":   bson.M{"open": false, "outcome": outcome},
		"$unset": bson.M{"claim_token": "", "lease_expires_at": ""},
	}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// SaveDiscoveryCounts records the accepted, duplicate, and denied URL counts
// for the current claim before the cycle closes.
func (r *Jobs) SaveDiscoveryCounts(ctx context.Context, id, token string, counts models.DiscoveryCounts) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || counts.New < 0 || counts.Duplicate < 0 || counts.Denied < 0 {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": token, "operation": models.JobOperationDiscovery}
	update := bson.M{"$set": bson.M{"discovery_counts": bson.M{
		"new": counts.New, "duplicate": counts.Duplicate, "denied": counts.Denied,
	}}}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// ClaimDispatch reserves the delivery of a due, unsent cycle.
func (r *Jobs) ClaimDispatch(ctx context.Context, id, token string, now, leaseUntil time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || !leaseUntil.After(now) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{
		"_id":    id,
		"open":   true,
		"due_at": bson.M{"$lte": now},
		"$or": bson.A{
			bson.M{"dispatch_state": models.JobDispatchPending},
			bson.M{"dispatch_state": models.JobDispatchSending, "dispatch_lease_expires_at": bson.M{"$lte": now}},
		},
	}
	update := bson.M{"$set": bson.M{"dispatch_state": models.JobDispatchSending, "dispatch_token": token, "dispatch_lease_expires_at": leaseUntil}}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// MarkDispatched applies a publisher confirmation to the same dispatch claim.
func (r *Jobs) MarkDispatched(ctx context.Context, id, token string, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "dispatch_state": models.JobDispatchSending, "dispatch_token": token}
	update := bson.M{"$set": bson.M{"dispatch_state": models.JobDispatchSent}, "$unset": bson.M{"dispatch_token": "", "dispatch_lease_expires_at": ""}}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

func (r *Jobs) duplicateCycle(ctx context.Context, intent models.JobIntent) (models.CollectionJob, error) {
	if saved, err := r.Job(ctx, intent.ID); err == nil {
		return saved, nil
	} else if !errors.Is(err, models.ErrRecordMissing) {
		return models.CollectionJob{}, err
	}
	var job models.CollectionJob
	err := r.jobs.FindOne(ctx, bson.M{"operation": intent.Operation, "target": intent.Target, "open": true}).Decode(&job)
	return job, readError(err)
}

func (r *Jobs) mapRequestKey(ctx context.Context, requestKey string, job models.CollectionJob) error {
	_, err := r.keys.InsertOne(ctx, bson.M{"_id": requestKey, "operation": job.Operation, "target": job.Target, "job_id": job.ID})
	if err == nil {
		return nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return err
	}
	var saved models.CollectionRequestKey
	if readErr := r.keys.FindOne(ctx, bson.M{"_id": requestKey}).Decode(&saved); readErr != nil {
		return readErr
	}
	if saved.JobID != job.ID || saved.Operation != job.Operation || saved.Target != job.Target {
		return models.ErrRequestKeyConflict
	}
	return nil
}

func jobDocument(intent models.JobIntent) bson.M {
	document := bson.M{
		"_id":            intent.ID,
		"operation":      intent.Operation,
		"target":         intent.Target,
		"open":           true,
		"due_at":         intent.DueAt.UTC(),
		"origins":        intent.Origins,
		"dispatch_state": models.JobDispatchPending,
		"attempt_count":  int32(0),
	}
	if intent.ApprovalID != "" {
		document["approval_id"] = intent.ApprovalID
	}
	if intent.DiscoveryMode != "" {
		document["discovery_mode"] = intent.DiscoveryMode
	}
	return document
}

func jobFromIntent(intent models.JobIntent) models.CollectionJob {
	return models.CollectionJob{
		ID:            intent.ID,
		Operation:     intent.Operation,
		Target:        intent.Target,
		Open:          true,
		DueAt:         intent.DueAt.UTC(),
		Origins:       intent.Origins,
		DispatchState: models.JobDispatchPending,
		ApprovalID:    intent.ApprovalID,
		DiscoveryMode: intent.DiscoveryMode,
	}
}

func validateJobIntent(intent models.JobIntent) error {
	if !jobIDPattern.MatchString(intent.ID) || intent.DueAt.IsZero() || len(intent.Origins) == 0 {
		return catalog.ErrInvalidInput
	}
	for _, origin := range intent.Origins {
		if strings.TrimSpace(origin) == "" {
			return catalog.ErrInvalidInput
		}
	}
	switch intent.Operation {
	case models.JobOperationDiscovery:
		if strings.TrimSpace(intent.Target) == "" || strings.TrimSpace(intent.ApprovalID) == "" {
			return catalog.ErrInvalidInput
		}
		if intent.DiscoveryMode != models.DiscoveryModeCategory && intent.DiscoveryMode != models.DiscoveryModeStoreWide {
			return catalog.ErrInvalidInput
		}
	case models.JobOperationOfferCollection:
		if !offerIDPattern.MatchString(intent.Target) || intent.DiscoveryMode != "" {
			return catalog.ErrInvalidInput
		}
	default:
		return catalog.ErrInvalidInput
	}
	return nil
}
