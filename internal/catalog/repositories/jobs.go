package repositories

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/requests"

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
	now := time.Now().UTC()
	_, err := r.jobs.InsertOne(ctx, jobDocument(intent, now))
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
	job := jobFromIntent(intent, now)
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
		"$set": bson.M{"claim_token": token, "lease_expires_at": leaseUntil, "started_at": now.UTC()},
		"$inc": bson.M{"attempt_count": int32(1)},
	}
	var job models.CollectionJob
	err := r.jobs.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&job)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.CollectionJob{}, false, nil
	}
	return job, err == nil, err
}

// RecordRequest counts one store request for the current claim. It returns the
// new request count, which bounds the FR-006 retry budget.
func (r *Jobs) RecordRequest(ctx context.Context, id, token string, now time.Time) (int32, bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) {
		return 0, false, catalog.ErrInvalidInput
	}
	var saved struct {
		RequestCount int32 `bson:"request_count"`
	}
	err := r.jobs.FindOneAndUpdate(ctx,
		bson.M{"_id": id, "open": true, "claim_token": token},
		bson.M{"$inc": bson.M{"request_count": int32(1)}},
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return saved.RequestCount, true, nil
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

// SaveRedirect stores an approved redirect target and defers the next request.
func (r *Jobs) SaveRedirect(ctx context.Context, id, token, redirect string, now, retryAt time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || strings.TrimSpace(redirect) == "" || !retryAt.After(now) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": token}
	update := bson.M{
		"$set":   bson.M{"due_at": retryAt, "retry_at": retryAt, "redirect_url": redirect, "dispatch_state": models.JobDispatchPending},
		"$unset": bson.M{"claim_token": "", "lease_expires_at": "", "dispatch_token": "", "dispatch_lease_expires_at": ""},
	}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// CompleteWith closes the cycle with a final outcome, a safe reason, and the
// original collection time. Only the current claim token can write it.
func (r *Jobs) CompleteWith(ctx context.Context, id, token, outcome, reason string, collectedAt, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) || strings.TrimSpace(outcome) == "" || len(outcome) > 64 || len(reason) > 64 {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": token}
	fields := bson.M{"open": false, "outcome": outcome}
	if reason != "" {
		fields["reason"] = reason
	}
	if !collectedAt.IsZero() {
		fields["collected_at"] = collectedAt.UTC()
	}
	update := bson.M{"$set": fields, "$unset": bson.M{"claim_token": "", "lease_expires_at": ""}}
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

// OpenForTarget reports the open cycle for one operation and target. A scan
// uses it to avoid a second intent for work that is already saved.
func (r *Jobs) OpenForTarget(ctx context.Context, operation, target string) (models.CollectionJob, bool, error) {
	var job models.CollectionJob
	err := r.jobs.FindOne(ctx, bson.M{"operation": operation, "target": target, "open": true}).Decode(&job)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.CollectionJob{}, false, nil
	}
	if err != nil {
		return models.CollectionJob{}, false, err
	}
	return job, true, nil
}

// RecoverableDispatches returns open, due cycles that need delivery. It covers
// an unsent intent, a due retry, and an expired dispatch lease.
func (r *Jobs) RecoverableDispatches(ctx context.Context, now time.Time, limit int) ([]models.CollectionJob, error) {
	if limit < 1 {
		return nil, catalog.ErrInvalidInput
	}
	filter := bson.M{
		"open":   true,
		"due_at": bson.M{"$lte": now},
		"$or": bson.A{
			bson.M{"dispatch_state": models.JobDispatchPending},
			bson.M{"dispatch_state": models.JobDispatchSending, "dispatch_lease_expires_at": bson.M{"$lte": now}},
		},
	}
	cursor, err := r.jobs.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "due_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var jobs []models.CollectionJob
	err = cursor.All(ctx, &jobs)
	return jobs, err
}

// ExpiredClaims returns cycles whose processing lease expired before the owner
// finished. Recovery redelivers them and finalizes any saved facts.
func (r *Jobs) ExpiredClaims(ctx context.Context, now time.Time, limit int) ([]models.CollectionJob, error) {
	if limit < 1 {
		return nil, catalog.ErrInvalidInput
	}
	filter := bson.M{
		"open":             true,
		"claim_token":      bson.M{"$exists": true},
		"lease_expires_at": bson.M{"$lte": now},
		"dispatch_state":   models.JobDispatchSent,
	}
	cursor, err := r.jobs.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "lease_expires_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var jobs []models.CollectionJob
	err = cursor.All(ctx, &jobs)
	return jobs, err
}

// ResetExpiredClaim clears a stale processing claim and makes the cycle
// eligible for a new delivery. A live claim is never cleared.
func (r *Jobs) ResetExpiredClaim(ctx context.Context, id string, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "claim_token": bson.M{"$exists": true}, "lease_expires_at": bson.M{"$lte": now}}
	update := bson.M{
		"$set":   bson.M{"dispatch_state": models.JobDispatchPending},
		"$unset": bson.M{"claim_token": "", "lease_expires_at": ""},
	}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// ReleaseDispatch returns one failed delivery to the pending state so recovery
// can send it again. A late publisher confirmation cannot replace the result.
func (r *Jobs) ReleaseDispatch(ctx context.Context, id, token string, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) || !jobTokenPattern.MatchString(token) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "dispatch_state": models.JobDispatchSending, "dispatch_token": token}
	update := bson.M{"$set": bson.M{"dispatch_state": models.JobDispatchPending}, "$unset": bson.M{"dispatch_token": "", "dispatch_lease_expires_at": ""}}
	result, err := r.jobs.UpdateOne(ctx, filter, update)
	return err == nil && result.MatchedCount == 1, err
}

// RequeueUnclaimed returns one undelivered or failed cycle to the pending
// state when no live worker holds it.
func (r *Jobs) RequeueUnclaimed(ctx context.Context, id string, now time.Time) (bool, error) {
	if !jobIDPattern.MatchString(id) {
		return false, catalog.ErrInvalidInput
	}
	filter := bson.M{"_id": id, "open": true, "$or": bson.A{
		bson.M{"claim_token": bson.M{"$exists": false}},
		bson.M{"lease_expires_at": bson.M{"$lte": now}},
	}}
	update := bson.M{"$set": bson.M{"dispatch_state": models.JobDispatchPending}, "$unset": bson.M{"claim_token": "", "lease_expires_at": "", "dispatch_token": "", "dispatch_lease_expires_at": ""}}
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

func jobDocument(intent models.JobIntent, now time.Time) bson.M {
	document := bson.M{
		"_id":            intent.ID,
		"operation":      intent.Operation,
		"target":         intent.Target,
		"open":           true,
		"due_at":         intent.DueAt.UTC(),
		"origins":        intent.Origins,
		"dispatch_state": models.JobDispatchPending,
		"attempt_count":  int32(0),
		"listed_at":      now.UTC(),
	}
	if intent.ApprovalID != "" {
		document["approval_id"] = intent.ApprovalID
	}
	if intent.DiscoveryMode != "" {
		document["discovery_mode"] = intent.DiscoveryMode
	}
	return document
}

func jobFromIntent(intent models.JobIntent, now time.Time) models.CollectionJob {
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
		ListedAt:      now.UTC(),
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

// ListJobs returns one page of the operator job list in descending order time
// order. Domain and status use the same predicates as the dashboard.
func (r *Jobs) ListJobs(ctx context.Context, query catalog.JobListQuery, asOf time.Time) ([]models.CollectionJob, *string, error) {
	if query.Limit < 1 || query.Limit > 100 {
		return nil, nil, catalog.ErrInvalidInput
	}
	if asOf.IsZero() {
		asOf = time.Now().UTC()
	}
	filters := requests.CanonicalFilters(map[string]string{
		"domain": query.Domain, "status": query.Status, "operation": query.Operation,
	})
	route := "operator_jobs"
	var last requests.CursorPosition
	if query.Cursor != "" {
		position, err := requests.DecodeCursor(query.Cursor, requests.CursorScope{Route: route, Filters: filters})
		if err != nil {
			return nil, nil, err
		}
		last = position
		if !position.AsOf.IsZero() {
			asOf = position.AsOf
		}
	}
	match := jobOperationMatch(query.Operation)
	if match == nil {
		return nil, nil, catalog.ErrInvalidInput
	}
	if query.Status != "" && !validJobStatus(query.Status) {
		return nil, nil, catalog.ErrInvalidInput
	}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: match}},
		{{Key: "$addFields", Value: bson.M{"job_status": jobStatusExpression(asOf)}}},
	}
	if query.Status != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.M{"job_status": query.Status}}})
	}
	if query.Domain != "" {
		domain := strings.ToLower(strings.TrimSpace(query.Domain))
		pipeline = append(pipeline,
			bson.D{{Key: "$lookup", Value: bson.M{
				"from": "catalog_offers",
				"let":  bson.M{"target": "$target"},
				"pipeline": bson.A{
					bson.M{"$match": bson.M{"$expr": bson.M{"$eq": bson.A{bson.M{"$toString": "$_id"}, "$$target"}}}},
					bson.M{"$project": bson.M{"source_id": 1}},
				},
				"as": "job_offer",
			}}},
			bson.D{{Key: "$addFields", Value: bson.M{"job_source": bson.M{"$cond": bson.A{
				bson.M{"$eq": bson.A{"$operation", models.JobOperationDiscovery}},
				"$target", bson.M{"$first": "$job_offer.source_id"},
			}}}}},
			bson.D{{Key: "$lookup", Value: bson.M{"from": "catalog_sources", "localField": "job_source", "foreignField": "_id", "as": "job_source_doc"}}},
			bson.D{{Key: "$match", Value: bson.M{"job_source_doc.host": domain}}},
		)
	} else {
		pipeline = append(pipeline, bson.D{{Key: "$addFields", Value: bson.M{"job_source": ""}}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: bson.D{{Key: "listed_at", Value: -1}, {Key: "_id", Value: -1}}}})
	if query.Cursor != "" {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "listed_at", Value: bson.M{"$lt": last.Time}}},
			bson.D{{Key: "listed_at", Value: last.Time}, {Key: "_id", Value: bson.M{"$lt": last.ID}}},
		}}}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$limit", Value: int64(query.Limit + 1)}},
		bson.D{{Key: "$unset", Value: bson.A{"job_status", "job_offer", "job_source", "job_source_doc"}}},
	)
	rows, err := r.jobs.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close(ctx) }()
	var jobs []models.CollectionJob
	if err := rows.All(ctx, &jobs); err != nil {
		return nil, nil, err
	}
	var next *string
	if len(jobs) > query.Limit {
		jobs = jobs[:query.Limit]
		lastJob := jobs[len(jobs)-1]
		next = requests.EncodeCursor(requests.CursorScope{Route: route, Filters: filters, AsOf: asOf},
			requests.CursorPosition{Time: lastJob.ListedAt.UTC(), ID: lastJob.ID})
	}
	return jobs, next, nil
}

// jobOperationMatch maps one operator operation name to the internal job
// predicate. The empty name selects every operation.
func jobOperationMatch(operation string) bson.M {
	switch operation {
	case "":
		return bson.M{}
	case "category_discovery":
		return bson.M{"operation": models.JobOperationDiscovery, "discovery_mode": models.DiscoveryModeCategory}
	case "store_wide_discovery":
		return bson.M{"operation": models.JobOperationDiscovery, "discovery_mode": models.DiscoveryModeStoreWide}
	case "product_retrieval":
		return bson.M{"operation": models.JobOperationOfferCollection}
	default:
		return nil
	}
}

func validJobStatus(status string) bool {
	switch status {
	case models.JobStatusPending, models.JobStatusProcessing, models.JobStatusRetryWait, models.JobStatusCompleted, models.JobStatusFailed:
		return true
	default:
		return false
	}
}

// jobStatusExpression is the operator job status rule as an aggregation
// expression. It matches collectionJobView.
func jobStatusExpression(asOf time.Time) bson.D {
	terminal := bson.A{models.JobOutcomePublished, models.JobOutcomeHeld, models.JobOutcomeIdentityReview, models.JobOutcomeCompleted}
	return bson.D{{Key: "$cond", Value: bson.A{
		"$open",
		bson.D{{Key: "$cond", Value: bson.A{
			bson.D{{Key: "$and", Value: bson.A{
				bson.D{{Key: "$ne", Value: bson.A{"$retry_at", nil}}},
				bson.D{{Key: "$gt", Value: bson.A{"$retry_at", asOf}}},
			}}},
			models.JobStatusRetryWait,
			bson.D{{Key: "$cond", Value: bson.A{
				bson.D{{Key: "$gt", Value: bson.A{"$attempt_count", 0}}},
				models.JobStatusProcessing,
				models.JobStatusPending,
			}}},
		}}},
		bson.D{{Key: "$cond", Value: bson.A{
			bson.D{{Key: "$in", Value: bson.A{"$outcome", terminal}}},
			models.JobStatusCompleted,
			models.JobStatusFailed,
		}}},
	}}}
}
