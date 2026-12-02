//go:build integration

package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/repositories"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func catalogTestDatabases(t *testing.T) (*mongo.Database, *mongo.Database) {
	t.Helper()
	require.True(t, strings.HasPrefix(os.Getenv("COMPOSE_PROJECT_NAME"), "price-crawler-integration-"))
	uri, err := url.Parse(os.Getenv("INTEGRATION_TEST_MONGO_URI"))
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", uri.Hostname())
	app, err := mongo.Connect(options.Client().ApplyURI(uri.String()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Disconnect(context.Background()) })
	password, err := os.ReadFile(filepath.Join(os.Getenv("INTEGRATION_TEST_STACK_DIR"), ".secrets", "mongo-root-password"))
	require.NoError(t, err)
	admin, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + uri.Host).SetAuth(options.Credential{AuthSource: "admin", Username: "local_admin", Password: strings.TrimSpace(string(password))}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.Background()) })
	return app.Database("price_crawler"), admin.Database("price_crawler")
}

func TestSourceGatePersistence(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	var err error
	sourceID := "gate-integration-test"
	t.Cleanup(func() {
		_, _ = admin.Collection("collection_attempts").DeleteMany(context.Background(), bson.M{"source_id": sourceID})
		_, _ = admin.Collection("source_request_state").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{sourceID, sourceID + "-late", sourceID + "-missing", sourceID + "-expired"}}})
	})
	gate := &sourceGate{repository: repositories.NewSource(app)}
	now := time.Now().UTC().Truncate(time.Millisecond)
	interval := 10 * time.Second
	require.NoError(t, gate.begin(t.Context(), sourceID, "first", interval, time.Second, now))
	err = gate.begin(t.Context(), sourceID, "second", interval, time.Second, now.Add(time.Second))
	var denied *sourceAdmissionError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_busy", denied.Code)
	require.NoError(t, gate.finish(t.Context(), sourceID, "first", now, interval, false, time.Time{}))
	err = gate.begin(t.Context(), sourceID, "second", interval, time.Second, now.Add(9*time.Second))
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_cooldown", denied.Code)
	secondID := "80000000-0000-4000-8000-000000000002"
	require.NoError(t, gate.begin(t.Context(), sourceID, secondID, interval, time.Second, now.Add(interval)))
	longRetry := now.Add(2 * time.Hour)
	_, err = admin.Collection("collection_attempts").InsertOne(t.Context(), bson.M{"_id": secondID, "offer_id": bson.NewObjectID(), "source_id": sourceID, "actor_id": bson.NewObjectID(), "started_at": now, "status": "failed", "error_code": "source_paused", "reason": "source_blocked", "retry_at": longRetry})
	require.NoError(t, err)
	_, err = admin.Collection("source_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$unset": bson.M{"lease_expires_at": ""}})
	require.NoError(t, err)
	restarted := &sourceGate{repository: repositories.NewSource(app)}
	err = restarted.begin(t.Context(), sourceID, "third", interval, time.Second, now.Add(30*time.Second))
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_paused", denied.Code)
	require.Equal(t, longRetry, denied.RetryAt)
	var state sourceRequestState
	require.NoError(t, app.Collection("source_request_state").FindOne(t.Context(), bson.M{"_id": sourceID}).Decode(&state))
	require.Equal(t, "unresolved_admission", state.BlockReason)
	early, err := admin.Collection("source_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceID, "block_id": secondID, "retry_at": bson.M{"$lte": now.Add(40 * time.Second)}}, bson.M{"$unset": bson.M{"block_id": "", "block_reason": "", "retry_at": "", "admission_request_id": ""}})
	require.NoError(t, err)
	require.Zero(t, early.MatchedCount)
	_, err = admin.Collection("source_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceID, "block_id": secondID, "retry_at": bson.M{"$lte": longRetry}}, bson.M{"$unset": bson.M{"block_id": "", "block_reason": "", "retry_at": "", "admission_request_id": ""}})
	require.NoError(t, err)
	start := longRetry.Add(time.Second)
	require.NoError(t, restarted.begin(t.Context(), sourceID, "fourth", interval, time.Second, start))
	require.NoError(t, restarted.finish(t.Context(), sourceID, "fourth", start, interval, true, start.Add(time.Minute)))
	err = restarted.begin(t.Context(), sourceID, "fifth", interval, time.Second, start.Add(2*time.Minute))
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_paused", denied.Code)
	lateSource := sourceID + "-late"
	require.NoError(t, gate.begin(t.Context(), lateSource, "late", interval, time.Second, now))
	require.NoError(t, gate.finish(t.Context(), lateSource, "late", now.Add(5*time.Second), interval, false, time.Time{}))
	err = gate.begin(t.Context(), lateSource, "too-early", interval, time.Second, now.Add(14*time.Second))
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_cooldown", denied.Code)
	require.NoError(t, gate.begin(t.Context(), lateSource, "next", interval, time.Second, now.Add(15*time.Second)))
	require.NoError(t, gate.cancel(t.Context(), lateSource, "next", now.Add(15*time.Second)))
	missingSource := sourceID + "-missing"
	require.NoError(t, gate.begin(t.Context(), missingSource, "missing", interval, time.Second, now))
	err = restarted.begin(t.Context(), missingSource, "retry", interval, time.Second, now.Add(time.Second))
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "source_busy", denied.Code)
	require.Equal(t, now.Add(11*time.Second), denied.RetryAt)
	expiredSource := sourceID + "-expired"
	require.NoError(t, gate.begin(t.Context(), expiredSource, "old", interval, time.Second, now))
	require.NoError(t, restarted.begin(t.Context(), expiredSource, "new", interval, time.Second, now.Add(12*time.Second)))
	require.Error(t, gate.finish(t.Context(), expiredSource, "old", now, interval, false, time.Time{}))
	require.NoError(t, restarted.finish(t.Context(), expiredSource, "new", now.Add(12*time.Second), interval, false, time.Time{}))
}

func TestSourceClientStopsRedirect(t *testing.T) {
	var redirected atomic.Int32
	var connections atomic.Int32
	destination := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	destination.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	destination.Start()
	t.Cleanup(destination.Close)
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL+"/private", http.StatusFound)
	}))
	t.Cleanup(store.Close)
	parsed, err := url.Parse(store.URL)
	require.NoError(t, err)
	source := sourceDocument{Scope: "test", Active: true, Host: parsed.Hostname(), AllowedPaths: []string{"/products"}, SampleURLs: []string{store.URL + "/products/1"}}
	client, address, err := newSourceClient(source, store.URL+"/products/1")
	require.NoError(t, err)
	response, err := client.Get(address)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusFound, response.StatusCode)
	require.Zero(t, redirected.Load())
	require.Zero(t, connections.Load())
}

func TestPublicationDecisions(t *testing.T) {
	app, db := catalogTestDatabases(t)
	offerID := bson.NewObjectID()
	t.Cleanup(func() {
		_, _ = db.Collection("offer_publications").DeleteMany(context.Background(), bson.M{"offer_id": offerID})
		_, _ = db.Collection("price_observations").DeleteMany(context.Background(), bson.M{"offer_id": offerID})
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	insert := func(id string, when time.Time, amount int64) {
		t.Helper()
		_, err := db.Collection("price_observations").InsertOne(t.Context(), bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "adapter_version": "test", "identity_evidence": bson.M{}, "stock_evidence": bson.M{}, "availability": "available", "price_cents": amount, "payment_condition": "pix"})
		require.NoError(t, err)
	}
	for i := range 5 {
		id := fmt.Sprintf("10000000-0000-4000-8000-%012d", i)
		when := now.Add(-time.Duration(5-i) * time.Hour)
		insert(id, when, 100)
		_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "decided_at": when, "decision": "published", "reason": "accepted"})
		require.NoError(t, err)
	}
	for i := range 6 {
		id := fmt.Sprintf("20000000-0000-4000-8000-%012d", i)
		when := now.Add(time.Duration(5+i) * time.Hour)
		insert(id, when, 1)
		_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "decided_at": when, "decision": "published", "reason": "accepted"})
		require.NoError(t, err)
	}
	for i := range 4 {
		id := fmt.Sprintf("30000000-0000-4000-8000-%012d", i)
		when := now.Add(-time.Duration(i+1) * time.Minute)
		insert(id, when, 1)
		_, err := db.Collection("offer_publications").InsertOne(t.Context(), bson.M{"_id": id, "offer_id": offerID, "collected_at": when, "decided_at": when, "decision": "held", "reason": "price_drop"})
		require.NoError(t, err)
	}
	heldID := "10000000-0000-4000-8000-000000000010"
	insert(heldID, now, 80)
	held, err := savePublication(t.Context(), app, heldID, offerID, now)
	require.NoError(t, err)
	require.Equal(t, "held", held.Decision)
	again, err := savePublication(t.Context(), app, heldID, offerID, now.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, held, again)
	_, err = savePublication(t.Context(), app, heldID, bson.NewObjectID(), now)
	require.ErrorIs(t, err, ErrInvalidInput)
	acceptedID := "10000000-0000-4000-8000-000000000011"
	insert(acceptedID, now.Add(time.Minute), 81)
	writeErr := errors.New("decision write failed")
	called := false
	_, err = savePublicationWithInsert(t.Context(), app, acceptedID, offerID, now.Add(time.Minute), func(context.Context, *mongo.Collection, publicationDecision) error {
		called = true
		return writeErr
	})
	require.True(t, called)
	require.ErrorIs(t, err, writeErr)
	count, err := db.Collection("offer_publications").CountDocuments(t.Context(), bson.M{"_id": acceptedID})
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = db.Collection("offer_publications").CountDocuments(t.Context(), bson.M{"offer_id": offerID, "decision": "published"})
	require.NoError(t, err)
	require.EqualValues(t, 11, count)
	var prior publicationDecision
	require.NoError(t, db.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": "10000000-0000-4000-8000-000000000000", "offer_id": offerID}).Decode(&prior))
	require.Equal(t, "published", prior.Decision)
	accepted, err := savePublication(t.Context(), app, acceptedID, offerID, now.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, "published", accepted.Decision)
	lostID := "10000000-0000-4000-8000-000000000012"
	insert(lostID, now.Add(2*time.Minute), 100)
	writes := 0
	lost, err := savePublicationWithInsert(t.Context(), app, lostID, offerID, now.Add(2*time.Minute), func(ctx context.Context, collection *mongo.Collection, decision publicationDecision) error {
		writes++
		if _, err := collection.InsertOne(ctx, decision); err != nil {
			return err
		}
		return errors.New("response lost")
	})
	require.NoError(t, err)
	require.Equal(t, "published", lost.Decision)
	require.Equal(t, 1, writes)
	count, err = db.Collection("offer_publications").CountDocuments(t.Context(), bson.M{"_id": lostID})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestControlledCollection(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	var mismatch atomic.Bool
	var redirect atomic.Bool
	var approvedRedirect atomic.Bool
	var block atomic.Bool
	var connections atomic.Int32
	var deniedConnections atomic.Int32
	var missingAttempt atomic.Bool
	offerID := bson.NewObjectID()
	destination := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `<article data-gtin="00012345600012" data-stock="available" data-currency="BRL" data-price="13.00" data-payment="pix"></article>`)
	}))
	destination.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			deniedConnections.Add(1)
		}
	}
	destination.Start()
	t.Cleanup(destination.Close)
	store := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count, err := admin.Collection("collection_attempts").CountDocuments(r.Context(), bson.M{"offer_id": offerID, "status": "processing"})
		if err != nil || count == 0 {
			missingAttempt.Store(true)
		}
		if block.Load() {
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if redirect.Load() {
			w.Header().Set("Retry-After", "60")
			location := destination.URL + "/private"
			if approvedRedirect.Load() {
				location = destination.URL + "/products/2"
			}
			http.Redirect(w, r, location, http.StatusFound)
			return
		}
		gtin := "00012345600012"
		if mismatch.Load() {
			gtin = "4006381333931"
		}
		_, _ = fmt.Fprintf(w, `<article data-gtin="%s" data-stock="available" data-currency="BRL" data-price="12.34" data-payment="pix"></article>`, gtin)
	}))
	store.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	store.Start()
	t.Cleanup(store.Close)
	parsed, err := url.Parse(store.URL)
	require.NoError(t, err)
	sourceID, productID, actorID := "controlled-collection-test", bson.NewObjectID(), bson.NewObjectID()
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "collection_attempts"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": offerID})
		}
		_, _ = admin.Collection("collection_evidence").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": bson.A{"10000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000029"}}})
		_, _ = admin.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
		_, _ = admin.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": productID})
		_, _ = admin.Collection("source_request_state").DeleteOne(context.Background(), bson.M{"_id": sourceID})
		_, _ = admin.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": sourceID})
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err = admin.Collection("catalog_sources").InsertOne(t.Context(), bson.M{"_id": sourceID, "scope": "test", "host": parsed.Hostname(), "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/products"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{store.URL + "/products/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(30), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	_, err = admin.Collection("product_identities").InsertOne(t.Context(), bson.M{"_id": productID, "title_normalized": "controlled", "gtin": "00012345600012", "variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "created_at": now, "updated_at": now})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": sourceID, "normalized_url": store.URL + "/products/1", "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": productID, "evidence_method": "gtin", "evidence_reference": "test", "actor_id": actorID, "verified_at": now, "gtin": "00012345600012"}})
	require.NoError(t, err)
	service := NewCollectionService(repositories.NewCollection(app), repositories.NewSource(app), repositories.NewPublication(app, nil), nil)
	service.now = func() time.Time { return now }
	first, err := service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000021", actorID)
	require.NoError(t, err)
	require.Equal(t, "published", first.Status)
	require.False(t, missingAttempt.Load())
	var observation struct {
		Stock struct {
			Signals []string `bson:"signals"`
		} `bson:"stock_evidence"`
	}
	require.NoError(t, admin.Collection("price_observations").FindOne(t.Context(), bson.M{"_id": first.RequestID}).Decode(&observation))
	require.Equal(t, []string{"available"}, observation.Stock.Signals)
	var evidence struct {
		Captured time.Time `bson:"captured_at"`
		Expires  time.Time `bson:"expires_at"`
		Excerpt  string    `bson:"excerpt"`
	}
	require.NoError(t, admin.Collection("collection_evidence").FindOne(t.Context(), bson.M{"_id": first.RequestID}).Decode(&evidence))
	require.Equal(t, evidence.Captured.Add(30*24*time.Hour), evidence.Expires)
	require.Empty(t, evidence.Excerpt)
	beforeConnections := connections.Load()
	service.now = func() time.Time { return now.Add(20 * time.Second) }
	replayed, err := service.Collect(t.Context(), offerID.Hex(), first.RequestID, actorID)
	require.NoError(t, err)
	require.Equal(t, "published", replayed.Status)
	require.Equal(t, beforeConnections, connections.Load())
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000023", actorID)
	var cooldown *CollectionError
	require.ErrorAs(t, err, &cooldown)
	require.Equal(t, "source_cooldown", cooldown.Code)
	require.Equal(t, beforeConnections, connections.Load())
	count, err := admin.Collection("collection_attempts").CountDocuments(t.Context(), bson.M{"_id": "10000000-0000-4000-8000-000000000023"})
	require.NoError(t, err)
	require.Zero(t, count)
	mismatch.Store(true)
	service.now = func() time.Time { return now.Add(40 * time.Second) }
	failed, err := service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000022", actorID)
	var failure *CollectionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, "source_data_invalid", failure.Code)
	require.Equal(t, "identity_mismatch", failed.Reason)
	var prior publicationDecision
	require.NoError(t, admin.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": first.RequestID, "offer_id": offerID}).Decode(&prior))
	require.Equal(t, "published", prior.Decision)
	var failureRecord struct {
		Code   string `bson:"error_code"`
		Reason string `bson:"reason"`
	}
	require.NoError(t, admin.Collection("collection_attempts").FindOne(t.Context(), bson.M{"_id": failed.RequestID}).Decode(&failureRecord))
	require.Equal(t, "source_data_invalid", failureRecord.Code)
	require.Equal(t, "identity_mismatch", failureRecord.Reason)
	stale := collectionAttempt{ID: failed.RequestID, OfferID: offerID, SourceID: sourceID, Status: "processing"}
	recovered, err := service.savedResult(t.Context(), offerID, stale, false)
	require.NoError(t, err)
	require.Equal(t, "failed", recovered.Status)
	require.Equal(t, "identity_mismatch", recovered.Reason)
	count, err = admin.Collection("offer_publications").CountDocuments(t.Context(), bson.M{"offer_id": offerID, "decision": "published"})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = admin.Collection("price_observations").CountDocuments(t.Context(), bson.M{"offer_id": offerID})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	var attemptedConnections atomic.Int32
	service.client = func(source sourceDocument, raw string) (*http.Client, string, error) {
		resolve := func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
		}
		connect := func(context.Context, string, string) (net.Conn, error) {
			attemptedConnections.Add(1)
			return nil, errors.New("unexpected connection")
		}
		transport := &http.Transport{DialContext: sourceDialer(source.Host, parsed.Port(), true, resolve, connect)}
		return &http.Client{Transport: transport, Timeout: time.Second}, raw, nil
	}
	service.now = func() time.Time { return now.Add(80 * time.Second) }
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000028", actorID)
	var unreachable *CollectionError
	require.ErrorAs(t, err, &unreachable)
	require.Equal(t, "source_unreachable", unreachable.Code)
	require.Zero(t, attemptedConnections.Load())
	count, err = admin.Collection("collection_evidence").CountDocuments(t.Context(), bson.M{"_id": "10000000-0000-4000-8000-000000000028"})
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = admin.Collection("price_observations").CountDocuments(t.Context(), bson.M{"offer_id": offerID})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	service.client = newSourceClient
	redirect.Store(true)
	service.now = func() time.Time { return now.Add(120 * time.Second) }
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000024", actorID)
	var denied *CollectionError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "url_not_approved", denied.Code)
	require.Zero(t, deniedConnections.Load())
	var afterRedirect sourceRequestState
	require.NoError(t, admin.Collection("source_request_state").FindOne(t.Context(), bson.M{"_id": sourceID}).Decode(&afterRedirect))
	require.Equal(t, now.Add(150*time.Second), afterRedirect.NextStartAt)
	require.Empty(t, afterRedirect.AdmissionID)
	count, err = admin.Collection("collection_evidence").CountDocuments(t.Context(), bson.M{"_id": "10000000-0000-4000-8000-000000000024"})
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = admin.Collection("price_observations").CountDocuments(t.Context(), bson.M{"offer_id": offerID})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	_, err = admin.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$set": bson.M{"redirect_hosts": bson.A{parsed.Hostname()}, "sample_urls": bson.A{store.URL + "/products/1", destination.URL + "/products/2"}}})
	require.NoError(t, err)
	approvedRedirect.Store(true)
	service.now = func() time.Time { return now.Add(160 * time.Second) }
	redirectResult, err := service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000027", actorID)
	var redirectCooldown *CollectionError
	require.ErrorAs(t, err, &redirectCooldown)
	require.Equal(t, "source_cooldown", redirectCooldown.Code)
	require.Equal(t, "redirect_wait", redirectResult.Reason)
	require.Equal(t, now.Add(220*time.Second), *redirectCooldown.RetryAt)
	require.Zero(t, deniedConnections.Load())
	service.now = func() time.Time { return now.Add(180 * time.Second) }
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000030", actorID)
	require.ErrorAs(t, err, &redirectCooldown)
	require.Equal(t, "source_cooldown", redirectCooldown.Code)
	require.Zero(t, deniedConnections.Load())
	service.now = func() time.Time { return now.Add(210 * time.Second) }
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000032", actorID)
	require.ErrorAs(t, err, &redirectCooldown)
	require.Equal(t, now.Add(220*time.Second), *redirectCooldown.RetryAt)
	require.Zero(t, deniedConnections.Load())
	service.now = func() time.Time { return now.Add(230 * time.Second) }
	_, err = admin.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$set": bson.M{"redirect_hosts": bson.A{}}})
	require.NoError(t, err)
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000031", actorID)
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "url_not_approved", denied.Code)
	require.Zero(t, deniedConnections.Load())
	_, err = admin.Collection("catalog_sources").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$set": bson.M{"redirect_hosts": bson.A{parsed.Hostname()}}})
	require.NoError(t, err)
	followed, err := service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000029", actorID)
	require.NoError(t, err)
	require.Equal(t, "published", followed.Status)
	require.EqualValues(t, 1, deniedConnections.Load())
	redirect.Store(false)
	block.Store(true)
	service.now = func() time.Time { return now.Add(280 * time.Second) }
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000025", actorID)
	var paused *CollectionError
	require.ErrorAs(t, err, &paused)
	require.Equal(t, "source_paused", paused.Code)
	require.Equal(t, now.Add(310*time.Second), *paused.RetryAt)
	beforeConnections = connections.Load()
	service.now = func() time.Time { return now.Add(340 * time.Second) }
	replayed, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000025", actorID)
	require.NoError(t, err)
	require.Equal(t, "failed", replayed.Status)
	require.Equal(t, now.Add(310*time.Second), *replayed.RetryAt)
	require.Equal(t, beforeConnections, connections.Load())
	_, err = service.Collect(t.Context(), offerID.Hex(), "10000000-0000-4000-8000-000000000026", actorID)
	require.ErrorAs(t, err, &paused)
	require.Equal(t, "source_paused", paused.Code)
	require.Equal(t, beforeConnections, connections.Load())
	count, err = admin.Collection("collection_attempts").CountDocuments(t.Context(), bson.M{"_id": "10000000-0000-4000-8000-000000000026"})
	require.NoError(t, err)
	require.Zero(t, count)
}

type testRoundTripper func(*http.Request) (*http.Response, error)

func (fn testRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestSavedOutcomeSurvivesWriteErrors(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	var mismatch atomic.Bool
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		gtin := "00012345600012"
		if mismatch.Load() {
			gtin = "4006381333931"
		}
		_, _ = fmt.Fprintf(w, `<article data-gtin="%s" data-stock="available" data-currency="BRL" data-price="12.34" data-payment="pix"></article>`, gtin)
	}))
	t.Cleanup(store.Close)
	parsed, err := url.Parse(store.URL)
	require.NoError(t, err)
	sourceID, productID, offerID, actorID := "outcome-write-test", bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()
	ids := bson.A{"50000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000003"}
	t.Cleanup(func() {
		for _, name := range []string{"offer_publications", "price_observations", "collection_attempts"} {
			_, _ = admin.Collection(name).DeleteMany(context.Background(), bson.M{"offer_id": offerID})
		}
		_, _ = admin.Collection("collection_evidence").DeleteMany(context.Background(), bson.M{"_id": bson.M{"$in": ids}})
		_, _ = admin.Collection("catalog_offers").DeleteOne(context.Background(), bson.M{"_id": offerID})
		_, _ = admin.Collection("product_identities").DeleteOne(context.Background(), bson.M{"_id": productID})
		_, _ = admin.Collection("source_request_state").DeleteOne(context.Background(), bson.M{"_id": sourceID})
		_, _ = admin.Collection("catalog_sources").DeleteOne(context.Background(), bson.M{"_id": sourceID})
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err = admin.Collection("catalog_sources").InsertOne(t.Context(), bson.M{"_id": sourceID, "scope": "test", "host": parsed.Hostname(), "store_name": "Controlled", "category": "test", "allowed_paths": bson.A{"/products"}, "allowed_query_parameters": bson.A{}, "sample_urls": bson.A{store.URL + "/products/1"}, "data_use": "test", "retention_days": int32(30), "block_policy": "stop", "active": true, "minimum_interval_seconds": int32(10), "active_offer_limit": int32(100), "redirect_hosts": bson.A{}, "adapter_version": "test", "approval_id": "test"})
	require.NoError(t, err)
	_, err = admin.Collection("product_identities").InsertOne(t.Context(), bson.M{"_id": productID, "title_normalized": "write errors", "gtin": "00012345600012", "variant": bson.M{"description": "blue"}, "packaging": bson.M{"description": "one", "unit_count": int32(1)}, "created_at": now, "updated_at": now})
	require.NoError(t, err)
	_, err = admin.Collection("catalog_offers").InsertOne(t.Context(), bson.M{"_id": offerID, "source_id": sourceID, "normalized_url": store.URL + "/products/1", "active": true, "created_at": now, "updated_at": now, "link": bson.M{"product_id": productID, "evidence_method": "gtin", "evidence_reference": "test", "actor_id": actorID, "verified_at": now, "gtin": "00012345600012"}})
	require.NoError(t, err)
	service := NewCollectionService(repositories.NewCollection(app), repositories.NewSource(app), repositories.NewPublication(app, nil), nil)
	service.now = func() time.Time { return now }
	first, err := service.Collect(t.Context(), offerID.Hex(), ids[0].(string), actorID)
	require.NoError(t, err)
	require.Equal(t, "published", first.Status)
	mismatch.Store(true)
	service.now = func() time.Time { return now.Add(20 * time.Second) }
	service.client = func(source sourceDocument, raw string) (*http.Client, string, error) {
		client, address, err := newSourceClient(source, raw)
		if err != nil {
			return nil, "", err
		}
		base := client.Transport
		client.Transport = testRoundTripper(func(req *http.Request) (*http.Response, error) {
			response, err := base.RoundTrip(req)
			service.repository = repositories.NewCollection(app.Client().Database("admin"))
			return response, err
		})
		return client, address, nil
	}
	failed, err := service.Collect(t.Context(), offerID.Hex(), ids[1].(string), actorID)
	service.repository = repositories.NewCollection(app)
	var issue *CollectionError
	require.ErrorAs(t, err, &issue)
	require.Equal(t, "temporarily_unavailable", issue.Code)
	require.Equal(t, "processing", failed.Status)
	var prior publicationDecision
	require.NoError(t, admin.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": first.RequestID}).Decode(&prior))
	require.Equal(t, "published", prior.Decision)
	mismatch.Store(false)
	service.now = func() time.Time { return now.Add(40 * time.Second) }
	service.client = func(source sourceDocument, raw string) (*http.Client, string, error) {
		client, address, err := newSourceClient(source, raw)
		if err != nil {
			return nil, "", err
		}
		base := client.Transport
		client.Transport = testRoundTripper(func(req *http.Request) (*http.Response, error) {
			response, err := base.RoundTrip(req)
			service.gate.repository = repositories.NewSourceCollection(app.Collection("catalog_sources"))
			return response, err
		})
		return client, address, nil
	}
	published, err := service.Collect(t.Context(), offerID.Hex(), ids[2].(string), actorID)
	service.gate.repository = repositories.NewSource(app)
	require.NoError(t, err)
	require.Equal(t, "published", published.Status)
	require.NoError(t, admin.Collection("offer_publications").FindOne(t.Context(), bson.M{"_id": published.RequestID}).Err())
	var pending sourceRequestState
	require.NoError(t, admin.Collection("source_request_state").FindOne(t.Context(), bson.M{"_id": sourceID}).Decode(&pending))
	require.Equal(t, ids[2], pending.AdmissionID)
	_, err = admin.Collection("source_request_state").UpdateOne(t.Context(), bson.M{"_id": sourceID}, bson.M{"$unset": bson.M{"admission_request_id": ""}, "$set": bson.M{"next_start_at": now.Add(50 * time.Second)}})
	require.NoError(t, err)
	mismatch.Store(true)
	service.now = func() time.Time { return now.Add(60 * time.Second) }
	failed, err = service.Collect(t.Context(), offerID.Hex(), "50000000-0000-4000-8000-000000000004", actorID)
	service.gate.repository = repositories.NewSource(app)
	require.ErrorAs(t, err, &issue)
	require.Equal(t, "source_data_invalid", issue.Code)
	require.Equal(t, "failed", failed.Status)
}

func TestDomainAdmissionClaims(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	claims := repositories.NewDomainAdmission(app)
	domain := "admission-claims.example"
	t.Cleanup(func() {
		_, _ = admin.Collection("domain_request_state").DeleteOne(context.Background(), bson.M{"_id": domain})
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	claimed, err := claims.Claim(t.Context(), domain, "one", now, now.Add(5*time.Second), now.Add(15*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = claims.Claim(t.Context(), domain, "two", now.Add(4*time.Second), now.Add(9*time.Second), now.Add(19*time.Second))
	require.NoError(t, err)
	require.False(t, claimed)
	claimed, err = claims.Claim(t.Context(), domain, "two", now.Add(15*time.Second), now.Add(20*time.Second), now.Add(30*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	finished, err := claims.Finish(t.Context(), domain, "one", now.Add(16*time.Second), "", "", time.Time{})
	require.NoError(t, err)
	require.False(t, finished)
	finished, err = claims.Finish(t.Context(), domain, "two", now.Add(16*time.Second), "block-two", "source_blocked", now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, finished)
	claimed, err = claims.Claim(t.Context(), domain, "three", now.Add(time.Minute), now.Add(65*time.Second), now.Add(75*time.Second))
	require.NoError(t, err)
	require.False(t, claimed)
	cleared, err := claims.Clear(t.Context(), domain, "block-two", now.Add(30*time.Second))
	require.NoError(t, err)
	require.False(t, cleared)
	cleared, err = claims.Clear(t.Context(), domain, "wrong-block", now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, cleared)
	cleared, err = claims.Clear(t.Context(), domain, "block-two", now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, cleared)
	claimed, err = claims.Claim(t.Context(), domain, "three", now.Add(time.Minute), now.Add(65*time.Second), now.Add(75*time.Second))
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = admin.Collection("domain_request_state").UpdateOne(t.Context(), bson.M{"_id": domain}, bson.M{"$set": bson.M{"block_id": "admin-block", "block_reason": "source_blocked"}})
	require.NoError(t, err)
	finished, err = claims.Finish(t.Context(), domain, "three", now.Add(61*time.Second), "", "", time.Time{})
	require.NoError(t, err)
	require.False(t, finished)
	var state sourceRequestState
	require.NoError(t, admin.Collection("domain_request_state").FindOne(t.Context(), bson.M{"_id": domain}).Decode(&state))
	require.Equal(t, "source_blocked", state.BlockReason)
}

func TestDomainAdmissionConcurrentClaims(t *testing.T) {
	app, admin := catalogTestDatabases(t)
	domain := "concurrent-admission.example"
	t.Cleanup(func() {
		_, _ = admin.Collection("domain_request_state").DeleteOne(context.Background(), bson.M{"_id": domain})
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	type result struct {
		claimed bool
		err     error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for _, token := range []string{"one", "two"} {
		go func() {
			<-start
			claimed, err := repositories.NewDomainAdmission(app).Claim(t.Context(), domain, token, now, now.Add(5*time.Second), now.Add(15*time.Second))
			results <- result{claimed, err}
		}()
	}
	close(start)
	count := 0
	for range 2 {
		result := <-results
		require.NoError(t, result.err)
		if result.claimed {
			count++
		}
	}
	require.Equal(t, 1, count)
}
