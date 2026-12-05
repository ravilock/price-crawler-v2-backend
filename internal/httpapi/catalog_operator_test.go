package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type operatorProductStub struct{ err error }

type collectionStub struct {
	result catalog.CollectionResult
	err    error
}

func (s collectionStub) Collect(context.Context, string, string, bson.ObjectID) (catalog.CollectionResult, error) {
	return s.result, s.err
}

func (s collectionStub) CollectionStatus(context.Context, string, string) (catalog.CollectionResult, error) {
	return s.result, s.err
}

func TestCollectionRoute(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		if token == "expired" {
			return identity.Claims{}, errors.New("expired credential")
		}
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	result := catalog.CollectionResult{RequestID: "10000000-0000-4000-8000-000000000001", OfferID: "0123456789abcdef01234567", Status: "failed", Reason: "identity_mismatch"}
	RegisterOperatorCollections(server, collectionStub{result: result, err: &catalog.CollectionError{Code: "source_data_invalid"}}, verify, profiles, logger)
	path := "/api/v1/operations/catalog/offers/0123456789abcdef01234567/collections"
	request := httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer manager")
	request.Header.Set("Idempotency-Key", result.RequestID)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadGateway, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"reason":"identity_mismatch"`)
	request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
	request.Header.Set("Authorization", "Bearer manager")
	request.Header.Set("Idempotency-Key", result.RequestID)
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"body":"Use an empty body"`)
	require.NotContains(t, recorder.Body.String(), `"Idempotency-Key"`)
	request = httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer entrepreneur")
	request.Header.Set("Idempotency-Key", result.RequestID)
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusForbidden, recorder.Code)
	request = httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer expired")
	request.Header.Set("Idempotency-Key", result.RequestID)
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusUnauthorized, recorder.Code)
	require.Equal(t, "Bearer", recorder.Header().Get("WWW-Authenticate"))
}

func TestCollectionRedirectGuidance(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	result := catalog.CollectionResult{RequestID: "10000000-0000-4000-8000-000000000001", OfferID: "0123456789abcdef01234567", Status: "failed", Reason: "redirect_wait"}
	RegisterOperatorCollections(server, collectionStub{result: result, err: &catalog.CollectionError{Code: "source_cooldown"}}, verify, profiles, logger)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/0123456789abcdef01234567/collections", nil)
	req.Header.Set("Authorization", "Bearer manager")
	req.Header.Set("Idempotency-Key", result.RequestID)
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	require.Contains(t, rec.Body.String(), "Wait before a new request")
}

func TestCollectionUncertainWriteOmitsTerminalStatus(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	result := catalog.CollectionResult{RequestID: "10000000-0000-4000-8000-000000000001", OfferID: "0123456789abcdef01234567", Status: "processing"}
	RegisterOperatorCollections(server, collectionStub{result: result, err: &catalog.CollectionError{Code: "temporarily_unavailable"}}, verify, profiles, logger)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers/0123456789abcdef01234567/collections", nil)
	req.Header.Set("Authorization", "Bearer manager")
	req.Header.Set("Idempotency-Key", result.RequestID)
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NotContains(t, rec.Body.String(), `"status":"failed"`)
}

func (s operatorProductStub) ListSources(context.Context, string, int) (catalog.SourcePage, error) {
	return catalog.SourcePage{Items: []catalog.OperatorSource{}}, s.err
}
func (s operatorProductStub) RegisterOffer(context.Context, string, string) (catalog.OperatorOffer, error) {
	return catalog.OperatorOffer{ID: "0123456789abcdef01234567"}, s.err
}

func TestOfferRegistrationReturnsLocation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers", strings.NewReader(`{"sourceId":"test","url":"https://example.com/product"}`))
	req.Header.Set("Authorization", "Bearer manager")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, "/api/v1/operations/catalog/offers/0123456789abcdef01234567", rec.Header().Get("Location"))
}
func (s operatorProductStub) GetOffer(context.Context, string) (catalog.OperatorOffer, error) {
	return catalog.OperatorOffer{}, s.err
}
func (s operatorProductStub) ListOffers(context.Context, catalog.OperatorOfferQuery) (catalog.OfferPage, error) {
	return catalog.OfferPage{Items: []catalog.OperatorOffer{}}, s.err
}

func (s operatorProductStub) ApproveLink(context.Context, string, bson.ObjectID, catalog.LinkInput) error {
	return s.err
}

func (s operatorProductStub) CreateProduct(context.Context, string, catalog.ProductInput) (catalog.OperatorProduct, bool, error) {
	return catalog.OperatorProduct{}, true, s.err
}
func (s operatorProductStub) ListOperatorProducts(context.Context, catalog.OperatorProductQuery) (catalog.OperatorProductPage, error) {
	return catalog.OperatorProductPage{Items: []catalog.OperatorProduct{}}, s.err
}

func (s operatorProductStub) Dashboard(context.Context, string, string) (catalog.OperatorDashboard, error) {
	return catalog.OperatorDashboard{}, s.err
}

func TestOperatorProductsAuthorization(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := New(nil, logger)
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		if token == "expired" {
			return identity.Claims{}, errors.New("expired credential")
		}
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) { return profile.Profile{}, nil })
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	for _, tc := range []struct {
		token  string
		status int
	}{{"manager", 200}, {"admin", 200}, {"entrepreneur", 403}, {"expired", 401}, {"", 401}} {
		t.Run(tc.token, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/operations/catalog/products", nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			if tc.status == 401 {
				require.Equal(t, "Bearer", rec.Header().Get("WWW-Authenticate"))
			}
		})
	}
	request := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(`{"title":42}`))
	request.Header.Set("Authorization", "Bearer manager")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, 400, recorder.Code)
	request = httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(`{"brand":null}`))
	request.Header.Set("Authorization", "Bearer manager")
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, 400, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"brand"`)
}

func TestProductCreateAcceptsValidBody(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	body := `{"title":"Cristal K9 para Gravação","brand":"Creality","model":"Cristal K9","gtin":"6977905743803","variant":{"description":"Cubo"},"packaging":{"description":"Kit","unitCount":4}}`
	req := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer manager")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
}

func TestProductCreateFieldErrors(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	for _, tc := range []struct {
		name  string
		body  string
		field string
	}{
		{"title type", `{"title":42}`, "title"},
		{"brand null", `{"brand":null}`, "brand"},
		{"variant type", `{"variant":{"description":42}}`, "variant.description"},
		{"malformed", `{`, "body"},
		{"unknown field", `{"colour":"red"}`, "body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/products/0123456789abcdef01234567", strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer manager")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), `"fieldErrors"`)
			require.Contains(t, rec.Body.String(), `"`+tc.field+`"`)
		})
	}
}

func TestLinkErrorDoesNotExposeStorageDetails(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{catalog.ErrIdentityMismatch, 400, "identity_mismatch"},
		{catalog.ErrLinkConflict, 409, "link_conflict"},
		{errors.New("private storage details"), 503, "temporarily_unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			server := New(nil, logger)
			RegisterOperatorProducts(server, operatorProductStub{err: tc.err}, verify, profiles, logger)
			request := httptest.NewRequest(http.MethodPut, "/api/v1/operations/catalog/offers/0123456789abcdef01234567/link", strings.NewReader(`{}`))
			request.Header.Set("Authorization", "Bearer manager")
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, request)
			require.Equal(t, tc.status, recorder.Code)
			require.Contains(t, recorder.Body.String(), tc.code)
			require.NotContains(t, recorder.Body.String(), "private storage details")
		})
	}
}

func TestOfferRegistrationErrors(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"manager"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{&catalog.DuplicateOfferError{ID: "0123456789abcdef01234567"}, 409, "duplicate_offer"},
		{catalog.ErrOfferLimit, 409, "offer_limit_reached"},
		{catalog.ErrURLNotApproved, 400, "url_not_approved"},
		{&catalog.OfferValidationError{Fields: map[string]string{"url": "required"}}, 400, "invalid_input"},
		{errors.New("private storage details"), 503, "temporarily_unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			server := New(nil, logger)
			RegisterOperatorProducts(server, operatorProductStub{err: tc.err}, verify, profiles, logger)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/operations/catalog/offers", strings.NewReader(`{"sourceId":"test","url":"https://example.com/product"}`))
			req.Header.Set("Authorization", "Bearer manager")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code)
			require.Contains(t, rec.Body.String(), tc.code)
			require.NotContains(t, rec.Body.String(), "private storage details")
			if tc.code == "duplicate_offer" {
				require.Contains(t, rec.Body.String(), "0123456789abcdef01234567")
			}
			if tc.code == "invalid_input" {
				require.Contains(t, rec.Body.String(), `"url"`)
			}
		})
	}
}

func TestOfferRoutesRequireAuthorization(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{"entrepreneur"}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/operations/catalog/sources"},
		{http.MethodGet, "/api/v1/operations/catalog/offers"},
		{http.MethodGet, "/api/v1/operations/catalog/offers/0123456789abcdef01234567"},
		{http.MethodPost, "/api/v1/operations/catalog/offers"},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusUnauthorized, rec.Code)
			req = httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Authorization", "Bearer user")
			rec = httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusForbidden, rec.Code)
		})
	}
}

type jobStub struct{ err error }

func (s jobStub) RequestOfferJob(context.Context, string, string) (catalog.CollectionJobView, bool, error) {
	return catalog.CollectionJobView{}, false, s.err
}
func (s jobStub) JobStatus(context.Context, string) (catalog.CollectionJobView, error) {
	return catalog.CollectionJobView{}, s.err
}
func (s jobStub) ListJobs(context.Context, catalog.JobListQuery) (catalog.JobPage, error) {
	return catalog.JobPage{Items: []catalog.CollectionJobView{}}, s.err
}
func (s jobStub) ReactivateOffer(context.Context, string, string) error { return s.err }

type reviewStub struct{ err error }

func (s reviewStub) ListReviews(context.Context, string, string, string, string, int) (catalog.ReviewPage, error) {
	return catalog.ReviewPage{Items: []catalog.Review{}}, s.err
}
func (s reviewStub) GetReview(context.Context, string) (catalog.Review, error) {
	return catalog.Review{}, s.err
}
func (s reviewStub) DecideReview(context.Context, bson.ObjectID, string, catalog.ReviewDecisionInput) (catalog.Review, error) {
	return catalog.Review{}, s.err
}

type reviewPreviewStub struct {
	review catalog.Review
	err    error
}

func (s reviewPreviewStub) ListReviews(context.Context, string, string, string, string, int) (catalog.ReviewPage, error) {
	return catalog.ReviewPage{Items: []catalog.Review{}}, s.err
}
func (s reviewPreviewStub) GetReview(context.Context, string) (catalog.Review, error) {
	return s.review, s.err
}
func (s reviewPreviewStub) DecideReview(context.Context, bson.ObjectID, string, catalog.ReviewDecisionInput) (catalog.Review, error) {
	return catalog.Review{}, s.err
}

func TestReviewDetailObservationPreview(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	collected := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	review := catalog.Review{
		ID: "00000000-0000-4000-8000-000000000001", Kind: catalog.ReviewKindIdentity,
		OfferID: "0123456789abcdef01234567", Status: catalog.ReviewStatusPending, Reason: "review",
		ObservationPreview: &catalog.ObservationPreview{
			Identity:     &catalog.ObservationIdentity{Title: "Filamento", Brand: "Marca", Model: "PLA-1KG"},
			CollectedAt:  &collected,
			Availability: "available",
			Price:        &catalog.Price{AmountCents: 7990, Currency: "BRL", PaymentCondition: "pix"},
		},
	}
	server := New(nil, logger)
	RegisterOperatorReviews(server, reviewPreviewStub{review: review}, verify, profiles, logger)
	path := "/api/v1/operations/catalog/reviews/" + review.ID

	for _, tc := range []struct {
		name   string
		token  string
		status int
	}{
		{"anonymous", "", http.StatusUnauthorized},
		{"consumer", "end_user", http.StatusForbidden},
		{"entrepreneur", "entrepreneur", http.StatusForbidden},
		{"manager", "manager", http.StatusOK},
		{"admin", "admin", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
		})
	}

	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer manager")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"observationPreview"`)
	require.Contains(t, rec.Body.String(), `"brand":"Marca"`)
	require.Contains(t, rec.Body.String(), `"amountCents":7990`)
	require.NotContains(t, rec.Body.String(), "evidence")
}

func TestOperatorReadRoutesAndRoles(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	RegisterOperatorJobs(server, jobStub{}, verify, profiles, logger)
	RegisterOperatorReviews(server, reviewStub{}, verify, profiles, logger)
	paths := []string{
		"/api/v1/operations/catalog/dashboard",
		"/api/v1/operations/catalog/sources",
		"/api/v1/operations/catalog/offers",
		"/api/v1/operations/catalog/products",
		"/api/v1/operations/catalog/jobs",
		"/api/v1/operations/catalog/reviews",
	}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer manager")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, "%s", rec.Body.String())
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

			req = httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer entrepreneur")
			rec = httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusForbidden, rec.Code)
		})
	}
}

func TestOperatorReadInvalidFilters(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	verify := func(_ context.Context, token string) (identity.Claims, error) {
		return identity.Claims{Subject: "subject", Name: "name", Email: "email", Roles: []string{token}}, nil
	}
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: bson.NewObjectID()}, nil
	})
	server := New(nil, logger)
	RegisterOperatorProducts(server, operatorProductStub{}, verify, profiles, logger)
	RegisterOperatorJobs(server, jobStub{}, verify, profiles, logger)
	for _, path := range []string{
		"/api/v1/operations/catalog/dashboard?status=other",
		"/api/v1/operations/catalog/offers?status=other",
		"/api/v1/operations/catalog/offers?freshness=other",
		"/api/v1/operations/catalog/jobs?status=other",
		"/api/v1/operations/catalog/jobs?operation=other",
		"/api/v1/operations/catalog/products?limit=0",
		"/api/v1/operations/catalog/products?q=a&q=b",
	} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer manager")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			require.Equal(t, http.StatusBadRequest, rec.Code, "%s", rec.Body.String())
		})
	}
}
