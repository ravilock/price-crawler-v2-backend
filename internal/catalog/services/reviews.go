package services

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/assemblers"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// reviewStore is the durable review store the review service owns.
type reviewStore interface {
	GetReview(context.Context, string) (models.ReviewRecord, error)
	GetReviewWithContext(context.Context, string) (models.ReviewWithContext, error)
	ObservationForReview(context.Context, string, bson.ObjectID) (models.ReviewObservation, error)
	CreateReview(context.Context, models.ReviewRecord) (models.ReviewRecord, bool, error)
	FinalizeReview(context.Context, string, bson.M) (bool, error)
	SaveReviewAudit(context.Context, models.ReviewAuditRecord) error
	ListReviews(context.Context, string, string, string, string, int) ([]models.ReviewWithContext, *string, error)
	LatestPublishedAt(context.Context, bson.ObjectID) (time.Time, bool, error)
	Observation(context.Context, string, bson.ObjectID) (models.PublicationObservation, error)
	PriorPrices(context.Context, bson.ObjectID, time.Time) ([]int64, error)
	PublishObservation(context.Context, models.PublicationDecision) error
}

// reviewProducts is the link and product state the review service owns.
type reviewProducts interface {
	FindProduct(context.Context, bson.ObjectID) (models.ProductRecord, error)
	FindOfferByID(context.Context, bson.ObjectID) (models.OfferRecord, error)
	InsertOfferLink(context.Context, bson.ObjectID, models.LinkRecord) (bool, error)
	FindOfferLink(context.Context, bson.ObjectID) (*models.LinkRecord, error)
}

// publicationWindow is the public price lifetime. A review approval of an
// older, expired result records the approval without a current publication.
const publicationWindow = 24 * time.Hour

// ReviewService backs the private review routes and creates reviews during
// collection.
type ReviewService struct {
	reviews           reviewStore
	products          reviewProducts
	publicationEvents PublicationEventRecorder
	now               func() time.Time
}

func (s *ReviewService) SetPublicationEventRecorder(recorder PublicationEventRecorder) {
	s.publicationEvents = recorder
}

func NewReviewService(reviews reviewStore, products reviewProducts) *ReviewService {
	return &ReviewService{reviews: reviews, products: products, now: func() time.Time { return time.Now().UTC() }}
}

// ListReviews returns one page of private reviews.
func (s *ReviewService) ListReviews(ctx context.Context, kind, status, domain, cursor string, limit int) (catalog.ReviewPage, error) {
	if kind != "" && kind != models.ReviewKindIdentity && kind != models.ReviewKindAnomaly {
		return catalog.ReviewPage{}, catalog.ErrInvalidInput
	}
	if status != "" && status != models.ReviewStatusPending && status != models.ReviewStatusApproved && status != models.ReviewStatusRejected {
		return catalog.ReviewPage{}, catalog.ErrInvalidInput
	}
	records, next, err := s.reviews.ListReviews(ctx, kind, status, domain, cursor, limit)
	if err != nil {
		return catalog.ReviewPage{}, err
	}
	page := catalog.ReviewPage{Items: []catalog.Review{}}
	for _, record := range records {
		page.Items = append(page.Items, reviewWithContext(record))
	}
	page.NextCursor = next
	return page, nil
}

func reviewWithContext(record models.ReviewWithContext) catalog.Review {
	view := assemblers.Review(record.ReviewRecord)
	view.OfferURL = record.OfferURL
	view.StoreName = record.StoreName
	view.ObservedTitle = record.ObservedTitle
	return view
}

// GetReview reads one private review. It adds the bounded observation preview
// when the saved observation exists. A missing observation keeps the review
// accessible without a preview. A storage error returns the normal error.
func (s *ReviewService) GetReview(ctx context.Context, id string) (catalog.Review, error) {
	if !observationID.MatchString(id) {
		return catalog.Review{}, catalog.ErrInvalidInput
	}
	record, err := s.reviews.GetReviewWithContext(ctx, id)
	if err != nil {
		if errors.Is(err, models.ErrRecordMissing) {
			return catalog.Review{}, catalog.ErrNotFound
		}
		return catalog.Review{}, err
	}
	view := reviewWithContext(record)
	observation, err := s.reviews.ObservationForReview(ctx, record.ObservationID, record.OfferID)
	if err != nil {
		if !errors.Is(err, models.ErrRecordMissing) {
			return catalog.Review{}, err
		}
		return view, nil
	}
	view.ObservationPreview = assemblers.ObservationPreview(observation)
	return view, nil
}

// EnsureReview saves one pending review for a saved observation. A redelivery
// of the same observation and kind creates no second review.
func (s *ReviewService) EnsureReview(ctx context.Context, offerID bson.ObjectID, observationKey, kind, reason string, collectedAt time.Time, productID *bson.ObjectID) error {
	if offerID.IsZero() || !observationID.MatchString(observationKey) {
		return catalog.ErrInvalidInput
	}
	if kind != models.ReviewKindIdentity && kind != models.ReviewKindAnomaly {
		return catalog.ErrInvalidInput
	}
	if strings.TrimSpace(reason) == "" {
		reason = "review_required"
	}
	id, err := newUUID()
	if err != nil {
		return err
	}
	record := models.ReviewRecord{
		ID: id, Kind: kind, OfferID: offerID, ObservationID: observationKey,
		ProductID: productID, Status: models.ReviewStatusPending, Reason: reason,
		CreatedAt: s.now(),
	}
	if !collectedAt.IsZero() {
		record.CollectedAt = collectedAt.UTC()
	}
	record.Pending = &models.PendingReview{Reason: record.Reason, ProductID: record.ProductID, CollectedAt: record.CollectedAt}
	_, _, err = s.reviews.CreateReview(ctx, record)
	return err
}

// approvalPlan is the read-only result of one identity or anomaly approval.
type approvalPlan struct {
	effect            string
	productID         *bson.ObjectID
	observed          *models.ObservedIdentity
	evidenceMethod    string
	evidenceReference string
}

// DecideReview applies one manual identity or anomaly decision. The service
// records the final decision before it changes public data, so a competing
// decision cannot apply side effects after the review closes.
func (s *ReviewService) DecideReview(ctx context.Context, actor bson.ObjectID, rawID string, input catalog.ReviewDecisionInput) (catalog.Review, error) {
	if actor.IsZero() || !observationID.MatchString(rawID) || strings.TrimSpace(input.Reason) == "" {
		return catalog.Review{}, catalog.ErrInvalidInput
	}
	if input.Decision != catalog.ReviewDecisionApprove && input.Decision != catalog.ReviewDecisionReject {
		return catalog.Review{}, catalog.ErrInvalidInput
	}
	saved, err := s.reviews.GetReview(ctx, rawID)
	if err != nil {
		if errors.Is(err, models.ErrRecordMissing) {
			return catalog.Review{}, catalog.ErrNotFound
		}
		return catalog.Review{}, err
	}
	if saved.Status != models.ReviewStatusPending {
		if !reviewDecisionMatches(saved, input) {
			return catalog.Review{}, catalog.ErrReviewConflict
		}
		if err := s.repair(ctx, saved, actor); err != nil {
			return catalog.Review{}, err
		}
		return assemblers.Review(saved), nil
	}
	now := s.now()
	prepared := saved
	prepared.Actor = actor.Hex()
	prepared.DecidedAt = now.UTC()
	prepared.Reason = strings.TrimSpace(input.Reason)
	if input.Decision == catalog.ReviewDecisionReject {
		prepared.Status = models.ReviewStatusRejected
		prepared.PublicationEffect = models.PublicationEffectNone
	} else {
		plan, err := s.planApproval(ctx, prepared, input, now)
		if err != nil {
			return catalog.Review{}, err
		}
		prepared.Status = models.ReviewStatusApproved
		prepared.PublicationEffect = plan.effect
		prepared.ProductID = plan.productID
		prepared.Observed = plan.observed
		prepared.EvidenceMethod = plan.evidenceMethod
		prepared.EvidenceReference = plan.evidenceReference
	}
	// The atomic gate records the one final decision. Only the winner applies
	// public-data side effects.
	matched, err := s.reviews.FinalizeReview(ctx, rawID, reviewFinalFields(prepared))
	if err != nil {
		return catalog.Review{}, err
	}
	if !matched {
		current, readErr := s.reviews.GetReview(ctx, rawID)
		if readErr != nil {
			return catalog.Review{}, readErr
		}
		if !reviewDecisionMatches(current, input) {
			return catalog.Review{}, catalog.ErrReviewConflict
		}
		if err := s.repair(ctx, current, actor); err != nil {
			return catalog.Review{}, err
		}
		return assemblers.Review(current), nil
	}
	if prepared.Status == models.ReviewStatusApproved {
		if err := s.applyApproval(ctx, prepared, actor, now); err != nil {
			return catalog.Review{}, err
		}
	}
	if err := s.audit(ctx, saved, prepared); err != nil {
		return catalog.Review{}, err
	}
	return assemblers.Review(prepared), nil
}

// planApproval validates identity evidence and computes the public effect
// without writing. T026 applies the anomaly rule after identity review.
func (s *ReviewService) planApproval(ctx context.Context, record models.ReviewRecord, input catalog.ReviewDecisionInput, now time.Time) (approvalPlan, error) {
	plan := approvalPlan{}
	if record.Kind == models.ReviewKindIdentity {
		productID, observed, err := s.validateIdentity(ctx, record, input)
		if err != nil {
			return approvalPlan{}, err
		}
		plan.productID = &productID
		plan.observed = &observed
		plan.evidenceMethod = input.EvidenceMethod
		plan.evidenceReference = strings.TrimSpace(input.EvidenceReference)
	}
	effect, err := s.publicationEffect(ctx, record.OfferID, record.CollectedAt, now)
	if err != nil {
		return approvalPlan{}, err
	}
	if record.Kind == models.ReviewKindIdentity && effect != models.PublicationEffectNone {
		held, err := s.shouldHoldAnomaly(ctx, record)
		if err != nil {
			return approvalPlan{}, err
		}
		if held {
			effect = models.PublicationEffectNone
		}
	}
	plan.effect = effect
	return plan, nil
}

// validateIdentity checks the evidence and the current link without writing.
func (s *ReviewService) validateIdentity(ctx context.Context, record models.ReviewRecord, input catalog.ReviewDecisionInput) (bson.ObjectID, models.ObservedIdentity, error) {
	productID, err := bson.ObjectIDFromHex(strings.TrimSpace(input.ProductID))
	if err != nil {
		return bson.ObjectID{}, models.ObservedIdentity{}, catalog.ErrInvalidInput
	}
	product, err := s.products.FindProduct(ctx, productID)
	if err != nil {
		return bson.ObjectID{}, models.ObservedIdentity{}, err
	}
	observed, err := matchIdentity(product, input)
	if err != nil {
		return bson.ObjectID{}, models.ObservedIdentity{}, err
	}
	offer, err := s.products.FindOfferByID(ctx, record.OfferID)
	if err != nil {
		return bson.ObjectID{}, models.ObservedIdentity{}, err
	}
	if offer.Link != nil && offer.Link.ProductID != productID {
		return bson.ObjectID{}, models.ObservedIdentity{}, catalog.ErrLinkConflict
	}
	return productID, observed, nil
}

// repair applies the saved decision's side effects again. It runs after a
// repeated decision so a stopped write is completed without a second decision.
// The audit keeps the saved decision's actor and time and a pending before
// state, so a repaired audit still shows the original change.
func (s *ReviewService) repair(ctx context.Context, saved models.ReviewRecord, actor bson.ObjectID) error {
	if saved.Status == models.ReviewStatusApproved {
		if err := s.applyApproval(ctx, saved, actor, s.now()); err != nil {
			return err
		}
	}
	return s.audit(ctx, pendingReview(saved), saved)
}

// applyApproval writes the public effect of one approved review. Every write is
// idempotent, so a repeated call repairs a missing link, publication, review,
// or audit record.
func (s *ReviewService) applyApproval(ctx context.Context, record models.ReviewRecord, actor bson.ObjectID, now time.Time) error {
	if record.Kind == models.ReviewKindIdentity {
		if err := s.ensureLink(ctx, record, actor, now); err != nil {
			return err
		}
		if record.PublicationEffect == models.PublicationEffectNone {
			// The observation may still be an anomaly that needs its own review.
			held, err := s.shouldHoldAnomaly(ctx, record)
			if err != nil {
				return err
			}
			if !held {
				return nil
			}
			if err := s.reviews.PublishObservation(ctx, heldDecision(record, now)); err != nil {
				return err
			}
			return s.EnsureReview(ctx, record.OfferID, record.ObservationID, models.ReviewKindAnomaly, "price_drop", record.CollectedAt, record.ProductID)
		}
	}
	if record.PublicationEffect == models.PublicationEffectNone {
		return nil
	}
	decision := models.PublicationDecision{
		ID: record.ObservationID, OfferID: record.OfferID, CollectedAt: record.CollectedAt,
		DecidedAt: record.DecidedAt.UTC(), Decision: models.PublicationDecisionPublished, Reason: "approved",
	}
	if err := s.reviews.PublishObservation(ctx, decision); err != nil {
		return err
	}
	if record.PublicationEffect == models.PublicationEffectCurrent && s.publicationEvents != nil {
		return s.publicationEvents.RecordPublication(ctx, decision)
	}
	return nil
}

// ensureLink stores the current approved link for the offer when it is absent.
func (s *ReviewService) ensureLink(ctx context.Context, record models.ReviewRecord, actor bson.ObjectID, now time.Time) error {
	if record.ProductID == nil {
		return catalog.ErrInvalidInput
	}
	offer, err := s.products.FindOfferByID(ctx, record.OfferID)
	if err != nil {
		return err
	}
	if offer.Link != nil {
		if offer.Link.ProductID == *record.ProductID {
			return nil
		}
		return catalog.ErrLinkConflict
	}
	observed := models.ObservedIdentity{}
	if record.Observed != nil {
		observed = *record.Observed
	}
	link := models.LinkRecord{
		ProductID: *record.ProductID, EvidenceMethod: record.EvidenceMethod,
		EvidenceReference: record.EvidenceReference, ActorID: actor, VerifiedAt: now.UTC(),
		GTIN: observed.GTIN, Brand: observed.Brand, Model: observed.Model,
		Variant: observed.Variant, Packaging: observed.Packaging, UnitCount: observed.UnitCount,
	}
	linkCtx := catalog.WithAuditActor(ctx, actor.Hex())
	inserted, err := s.products.InsertOfferLink(linkCtx, record.OfferID, link)
	if err != nil {
		return err
	}
	if !inserted {
		return s.checkSavedLink(ctx, record.OfferID, *record.ProductID)
	}
	return nil
}

func (s *ReviewService) checkSavedLink(ctx context.Context, offerID, productID bson.ObjectID) error {
	saved, err := s.products.FindOfferLink(ctx, offerID)
	if err != nil {
		return err
	}
	if saved == nil || saved.ProductID != productID {
		return catalog.ErrLinkConflict
	}
	return nil
}

// shouldHoldAnomaly applies the FR-010 threshold to an identity approval.
func (s *ReviewService) shouldHoldAnomaly(ctx context.Context, record models.ReviewRecord) (bool, error) {
	observation, err := s.reviews.Observation(ctx, record.ObservationID, record.OfferID)
	if errors.Is(err, models.ErrRecordMissing) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if observation.PriceCents == nil {
		return false, nil
	}
	before := observation.CollectedAt
	if before.IsZero() {
		before = record.CollectedAt
	}
	prices, err := s.reviews.PriorPrices(ctx, record.OfferID, before)
	if err != nil {
		return false, err
	}
	return holdPrice(*observation.PriceCents, prices), nil
}

// publicationEffect reports whether an approval becomes current, stays in
// history, or is excluded because it is expired.
func (s *ReviewService) publicationEffect(ctx context.Context, offer bson.ObjectID, collectedAt, now time.Time) (string, error) {
	if collectedAt.IsZero() {
		collectedAt = now
	}
	if now.Sub(collectedAt) > publicationWindow {
		return models.PublicationEffectNone, nil
	}
	latest, found, err := s.reviews.LatestPublishedAt(ctx, offer)
	if err != nil {
		return "", err
	}
	if !found || collectedAt.After(latest) {
		return models.PublicationEffectCurrent, nil
	}
	return models.PublicationEffectHistoryOnly, nil
}

// audit records the decision with the saved actor and decision time. It uses
// the decision facts, not the caller facts, so a repair records the original
// change.
func (s *ReviewService) audit(ctx context.Context, before, after models.ReviewRecord) error {
	return s.reviews.SaveReviewAudit(ctx, models.ReviewAuditRecord{
		ID: after.ID, Actor: after.Actor, Action: "decide",
		Entity: models.ReviewEntity{Type: "catalog_review", ID: after.ID},
		Time:   after.DecidedAt.UTC(), Before: &before, After: after,
	})
}

// pendingReview rebuilds the pending review that a final decision changed. It
// restores the saved snapshot, so the before reason, product candidate, and
// collection time are exact, then clears the fields the decision added. It is
// used only when a repair must rebuild a missing audit record. A review saved
// before this field existed falls back to the decision values.
func pendingReview(record models.ReviewRecord) models.ReviewRecord {
	before := record
	if record.Pending != nil {
		before.Reason = record.Pending.Reason
		before.ProductID = record.Pending.ProductID
		before.CollectedAt = record.Pending.CollectedAt
	}
	before.Status = models.ReviewStatusPending
	before.Actor = ""
	before.DecidedAt = time.Time{}
	before.PublicationEffect = ""
	before.EvidenceMethod = ""
	before.EvidenceReference = ""
	before.Observed = nil
	return before
}

func heldDecision(record models.ReviewRecord, now time.Time) models.PublicationDecision {
	return models.PublicationDecision{
		ID: record.ObservationID, OfferID: record.OfferID, CollectedAt: record.CollectedAt,
		DecidedAt: now.UTC(), Decision: models.PublicationDecisionHeld, Reason: "price_drop",
	}
}

func reviewFinalFields(record models.ReviewRecord) bson.M {
	fields := bson.M{
		"status": record.Status, "actor": record.Actor, "decided_at": record.DecidedAt,
		"reason": record.Reason, "publication_effect": record.PublicationEffect,
	}
	if record.ProductID != nil {
		fields["product_id"] = *record.ProductID
	}
	if record.EvidenceMethod != "" {
		fields["evidence_method"] = record.EvidenceMethod
	}
	if record.EvidenceReference != "" {
		fields["evidence_reference"] = record.EvidenceReference
	}
	if record.Observed != nil {
		fields["observed"] = record.Observed
	}
	return fields
}

// reviewDecisionMatches reports whether a saved final review already reflects
// the requested decision, so a repeated request is idempotent.
func reviewDecisionMatches(saved models.ReviewRecord, input catalog.ReviewDecisionInput) bool {
	if input.Decision == catalog.ReviewDecisionApprove && saved.Status == models.ReviewStatusApproved {
		return true
	}
	return input.Decision == catalog.ReviewDecisionReject && saved.Status == models.ReviewStatusRejected
}
