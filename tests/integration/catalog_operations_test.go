//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestCatalogDashboardAgreement checks that the dashboard counts agree with the
// filtered offer list, the failed job list, and the pending review list.
func TestCatalogDashboardAgreement(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "ops-dashboard-test"
	product := bson.NewObjectID()
	freshOffer := bson.NewObjectID()
	expiredOffer := bson.NewObjectID()
	old := now.Add(-48 * time.Hour)
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "catalog_reviews", "catalog_jobs"} {
			_, _ = db.Collection(name).DeleteMany(context.Background(), bson.M{"$or": bson.A{bson.M{"offer_id": freshOffer}, bson.M{"offer_id": expiredOffer}, bson.M{"target": freshOffer.Hex()}}})
		}
		_, _ = db.Collection("catalog_offers").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{freshOffer, expiredOffer}}})
		_, _ = db.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": product})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	insert := func(name string, doc bson.M) {
		t.Helper()
		_, err := db.Collection(name).InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	insert("catalog_sources", bson.M{"_id": source, "scope": "test", "host": "ops.test", "store_name": "Ops", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://ops.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	insert("product_identities", bson.M{"_id": product, "title_normalized": "ops product", "display_title": "Ops product", "variant": bson.M{"description": "one"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "search": bson.M{"title": "ops product"}, "created_at": now, "updated_at": now})
	for _, offer := range []bson.ObjectID{freshOffer, expiredOffer} {
		insert("catalog_offers", bson.M{"_id": offer, "source_id": source, "normalized_url": "https://ops.test/" + offer.Hex(), "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": product, "evidence_method": "brand_model", "evidence_reference": "test", "actor_id": bson.NewObjectID(), "verified_at": now, "brand": "ops", "model": "one"}})
	}
	insert("price_observations", bson.M{"_id": "60000000-0000-4000-8000-000000000001", "offer_id": freshOffer, "collected_at": now, "adapter_version": "test", "identity_evidence": bson.M{"title": "Ops product", "title_search": "ops product"}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(1000), "payment_condition": "pix"})
	insert("price_observations", bson.M{"_id": "60000000-0000-4000-8000-000000000002", "offer_id": expiredOffer, "collected_at": old, "adapter_version": "test", "identity_evidence": bson.M{"title": "Ops product", "title_search": "ops product"}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(2000), "payment_condition": "pix"})
	insert("offer_publications", bson.M{"_id": "60000000-0000-4000-8000-000000000001", "offer_id": freshOffer, "collected_at": now, "decided_at": now, "decision": models.PublicationDecisionPublished, "reason": "accepted"})
	insert("offer_publications", bson.M{"_id": "60000000-0000-4000-8000-000000000002", "offer_id": expiredOffer, "collected_at": old, "decided_at": now, "decision": models.PublicationDecisionPublished, "reason": "accepted"})
	insert("catalog_jobs", bson.M{"_id": "70000000-0000-4000-8000-000000000001", "operation": models.JobOperationOfferCollection, "target": freshOffer.Hex(), "open": false, "due_at": now, "origins": bson.A{"manual"}, "dispatch_state": models.JobDispatchSent, "attempt_count": int32(1), "outcome": models.JobOutcomeFailed, "listed_at": now})
	insert("catalog_reviews", bson.M{"_id": "80000000-0000-4000-8000-000000000001", "kind": models.ReviewKindAnomaly, "offer_id": freshOffer, "observation_id": "60000000-0000-4000-8000-000000000001", "status": models.ReviewStatusPending, "reason": "price_drop", "created_at": now})

	store := repositories.NewPublicStore(db)
	counts, err := store.DashboardCounts(ctx, "ops.test", now)
	require.NoError(t, err)
	require.EqualValues(t, 1, counts.FreshOffers)
	require.EqualValues(t, 1, counts.ExpiredOffers)
	require.EqualValues(t, 1, counts.FailedCollections)
	require.EqualValues(t, 1, counts.PendingReviews)

	current, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "ops.test", Freshness: "current", Limit: 25})
	require.NoError(t, err)
	require.Len(t, current.Items, 1)
	require.Equal(t, freshOffer.Hex(), current.Items[0].ID)
	expired, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "ops.test", Freshness: "expired", Limit: 25})
	require.NoError(t, err)
	require.Len(t, expired.Items, 1)
	require.Equal(t, expiredOffer.Hex(), expired.Items[0].ID)

	jobs := repositories.NewJobs(db)
	page, _, err := jobs.ListJobs(ctx, catalog.JobListQuery{Domain: "ops.test", Operation: "product_retrieval", Status: "failed", Limit: 25}, now)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, "70000000-0000-4000-8000-000000000001", page[0].ID)
}

func TestCatalogChangeAuditRecovery(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	productID := bson.NewObjectID()
	offerID := bson.NewObjectID()
	source := "audit-recovery-test"
	t.Cleanup(func() {
		_, _ = db.Collection("catalog_change_audit").DeleteMany(context.Background(), bson.M{"entity_id": bson.M{"$in": bson.A{productID.Hex(), offerID.Hex()}}})
		_, _ = db.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
		_, _ = db.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": productID})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	_, err := db.Collection("catalog_sources").InsertOne(ctx, bson.M{"_id": source, "scope": "test", "host": "audit.test", "store_name": "Audit", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://audit.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	store := repositories.NewPublicStore(db)
	require.NoError(t, store.InsertProduct(ctx, catalog.ProductRecord{ID: productID, Title: "audit product", DisplayTitle: "Audit product", Variant: catalog.Variant{Description: "one"}, Packaging: catalog.Packaging{Description: "one", UnitCount: 1}}))
	require.NoError(t, store.InsertOffer(ctx, catalog.OfferRecord{ID: offerID, SourceID: source, URL: "https://audit.test/1"}, now))

	// The product audit is durable on insert, because the application role
	// cannot update a product identity.
	productCount, err := db.Collection("catalog_change_audit").CountDocuments(ctx, bson.M{"entity_id": productID.Hex(), "entity_type": models.AuditEntityProduct})
	require.NoError(t, err)
	require.EqualValues(t, 1, productCount)

	var offer struct {
		Pending *models.CatalogChangeAudit `bson:"pending_audit"`
	}
	require.NoError(t, db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID}).Decode(&offer))
	require.NotNil(t, offer.Pending)

	recovered, err := repositories.NewChangeAudit(db).RecoverPending(ctx, 100)
	require.NoError(t, err)
	require.GreaterOrEqual(t, recovered, 1)
	offerCount, err := db.Collection("catalog_change_audit").CountDocuments(ctx, bson.M{"entity_id": offerID.Hex(), "entity_type": models.AuditEntityOffer})
	require.NoError(t, err)
	require.EqualValues(t, 1, offerCount)
	var cleared struct {
		Pending *models.CatalogChangeAudit `bson:"pending_audit"`
	}
	require.NoError(t, db.Collection("catalog_offers").FindOne(ctx, bson.M{"_id": offerID}).Decode(&cleared))
	require.Nil(t, cleared.Pending)
}

func TestJobListOrderAndFilters(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	offer := bson.NewObjectID()
	ids := []string{"71000000-0000-4000-8000-000000000001", "71000000-0000-4000-8000-000000000002", "71000000-0000-4000-8000-000000000003"}
	t.Cleanup(func() {
		_, _ = db.Collection("catalog_jobs").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": ids}})
	})
	for i, listed := range []time.Time{now.Add(-2 * time.Hour), now.Add(-1 * time.Hour), now} {
		document := bson.M{"_id": ids[i], "operation": models.JobOperationOfferCollection, "target": offer.Hex(), "open": i == 1, "due_at": now, "origins": bson.A{"manual"}, "dispatch_state": models.JobDispatchSent, "attempt_count": int32(1), "listed_at": listed}
		if i != 1 {
			document["outcome"] = models.JobOutcomeFailed
		}
		_, err := db.Collection("catalog_jobs").InsertOne(ctx, document)
		require.NoError(t, err)
	}
	jobs := repositories.NewJobs(db)

	// The newest order time is first. Read one page and keep only this test's
	// jobs, because the shared stack holds other jobs.
	page, _, err := jobs.ListJobs(ctx, catalog.JobListQuery{Limit: 100}, now)
	require.NoError(t, err)
	ourIDs := map[string]bool{ids[0]: true, ids[1]: true, ids[2]: true}
	seen := make([]string, 0, 3)
	for _, job := range page {
		if ourIDs[job.ID] {
			seen = append(seen, job.ID)
		}
	}
	require.Equal(t, []string{ids[2], ids[1], ids[0]}, seen)

	// Pagination is stable: no job repeats across pages and this test's jobs
	// stay in order.
	cursor, ordered := "", make([]string, 0, 3)
	seenAll := map[string]bool{}
	for i := 0; i < 50; i++ {
		// Pass a later evaluation time than the first page to prove that a
		// cursor still decodes and keeps the first page's time.
		reply, next, err := jobs.ListJobs(ctx, catalog.JobListQuery{Limit: 2, Cursor: cursor}, now.Add(time.Duration(i)*time.Second))
		require.NoError(t, err)
		for _, job := range reply {
			require.False(t, seenAll[job.ID], "a job repeated across pages")
			seenAll[job.ID] = true
			if ourIDs[job.ID] {
				ordered = append(ordered, job.ID)
			}
		}
		if next == nil {
			break
		}
		cursor = *next
	}
	require.Equal(t, []string{ids[2], ids[1], ids[0]}, ordered)

	// The failed status filter keeps the closed failures and excludes the open
	// job. The operation filter keeps only offer collection jobs.
	failed, _, err := jobs.ListJobs(ctx, catalog.JobListQuery{Limit: 100, Status: models.JobStatusFailed}, now)
	require.NoError(t, err)
	failedIDs := map[string]bool{}
	for _, job := range failed {
		failedIDs[job.ID] = true
	}
	require.True(t, failedIDs[ids[0]] && failedIDs[ids[2]])
	require.False(t, failedIDs[ids[1]])

	operations, _, err := jobs.ListJobs(ctx, catalog.JobListQuery{Limit: 100, Operation: "product_retrieval"}, now)
	require.NoError(t, err)
	for _, job := range operations {
		require.Equal(t, models.JobOperationOfferCollection, job.Operation)
	}
}

func TestOfferSearchMatchesObservationTitleAndURL(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "ops-search-test"
	offer := bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = db.Collection("price_observations").DeleteMany(context.Background(), bson.M{"offer_id": offer})
		_, _ = db.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offer})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	insert := func(name string, doc bson.M) {
		t.Helper()
		_, err := db.Collection(name).InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	insert("catalog_sources", bson.M{"_id": source, "scope": "test", "host": "search.test", "store_name": "Search", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://search.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	insert("catalog_offers", bson.M{"_id": offer, "source_id": source, "normalized_url": "https://search.test/filamento-pla", "active": true, "created_at": now, "updated_at": now})
	insert("price_observations", bson.M{"_id": "60000000-0000-4000-8000-000000000010", "offer_id": offer, "collected_at": now, "adapter_version": "test", "identity_evidence": bson.M{"title": "Filamento PLA 1 kg", "title_search": "filamento pla 1 kg"}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": int64(1000), "payment_condition": "pix"})

	store := repositories.NewPublicStore(db)
	byTitle, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "search.test", Q: "filamento", Limit: 25})
	require.NoError(t, err)
	require.Len(t, byTitle.Items, 1)
	byURL, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "search.test", Q: "filamento-pla", Limit: 25})
	require.NoError(t, err)
	require.Len(t, byURL.Items, 1)
	byMiss, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "search.test", Q: "absent", Limit: 25})
	require.NoError(t, err)
	require.Empty(t, byMiss.Items)
}

// TestOfferCursorPagination proves that a cursor from one page is accepted on a
// later request, even though the server computes a new evaluation time.
func TestOfferCursorPagination(t *testing.T) {
	db := catalogAdmin(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	source := "ops-cursor-test"
	ids := []bson.ObjectID{bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()}
	t.Cleanup(func() {
		_, _ = db.Collection("catalog_offers").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": ids}})
		_, _ = db.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": source})
	})
	_, err := db.Collection("catalog_sources").InsertOne(ctx, bson.M{"_id": source, "scope": "test", "host": "cursor.test", "store_name": "Cursor", "category": "test", "allowed_paths": bson.A{"/"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{"https://cursor.test/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	for _, id := range ids {
		_, err := db.Collection("catalog_offers").InsertOne(ctx, bson.M{"_id": id, "source_id": source, "normalized_url": "https://cursor.test/" + id.Hex(), "active": true, "created_at": now, "updated_at": now})
		require.NoError(t, err)
	}
	store := repositories.NewPublicStore(db)
	first, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "cursor.test", Limit: 2})
	require.NoError(t, err)
	require.Len(t, first.Items, 2)
	require.NotNil(t, first.NextCursor)

	second, err := store.ListOffers(ctx, catalog.OperatorOfferQuery{Domain: "cursor.test", Limit: 2, Cursor: *first.NextCursor})
	require.NoError(t, err)
	require.Len(t, second.Items, 1)
	require.NotEqual(t, first.Items[0].ID, second.Items[0].ID)
}
