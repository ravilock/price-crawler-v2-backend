package handlers_test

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

	"github.com/ravilock/price-crawler-v2-backend/internal/httpapi"
	"github.com/ravilock/price-crawler-v2-backend/internal/identity"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/handlers"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/services"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestListRules(t *testing.T) {
	f := newRuleFixture()
	service := ruleServiceStub{list: func(_ context.Context, owner, monitoringID bson.ObjectID) ([]models.Rule, error) {
		require.Equal(t, f.owner, owner)
		require.Equal(t, f.monitoringID, monitoringID)
		return []models.Rule{f.rule}, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")

	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
	require.JSONEq(t, "["+f.ruleJSON()+"]", response.Body.String())
}

func TestCreateRule(t *testing.T) {
	f := newRuleFixture()
	t.Run("creates a target price rule", func(t *testing.T) {
		service := ruleServiceStub{create: func(_ context.Context, owner, monitoringID bson.ObjectID, input services.RuleInput) (models.Rule, error) {
			require.Equal(t, f.owner, owner)
			require.Equal(t, f.monitoringID, monitoringID)
			require.Equal(t, models.RuleTypeTargetPrice, input.Type)
			require.NotNil(t, input.TargetPriceCents)
			require.Equal(t, int64(19990), *input.TargetPriceCents)
			return f.rule, nil
		}}

		response := f.request(service, "entrepreneur", http.MethodPost, f.listPath(), `{"type":"target_price","targetPriceCents":19990}`)

		require.Equal(t, http.StatusCreated, response.Code)
		require.Equal(t, f.detailPath(), response.Header().Get("Location"))
		require.JSONEq(t, f.ruleJSON(), response.Body.String())
	})

	t.Run("creates an any drop rule without a target", func(t *testing.T) {
		service := ruleServiceStub{create: func(_ context.Context, _, _ bson.ObjectID, input services.RuleInput) (models.Rule, error) {
			require.Equal(t, models.RuleTypeAnyDrop, input.Type)
			require.Nil(t, input.TargetPriceCents)
			return f.rule, nil
		}}

		response := f.request(service, "entrepreneur", http.MethodPost, f.listPath(), `{"type":"any_drop"}`)

		require.Equal(t, http.StatusCreated, response.Code)
	})
}

func TestCreateRuleRejectsInvalidBody(t *testing.T) {
	f := newRuleFixture()
	for name, body := range map[string]string{
		"malformed JSON":              "{",
		"missing type":                `{"targetPriceCents":19990}`,
		"unknown type":                `{"type":"other"}`,
		"missing target":              `{"type":"target_price"}`,
		"zero target":                 `{"type":"target_price","targetPriceCents":0}`,
		"negative target":             `{"type":"target_price","targetPriceCents":-1}`,
		"target on any drop":          `{"type":"any_drop","targetPriceCents":19990}`,
		"null target on any drop":     `{"type":"any_drop","targetPriceCents":null}`,
		"null target on target price": `{"type":"target_price","targetPriceCents":null}`,
		"forged owner":                `{"type":"any_drop","ownerId":"other"}`,
		"repeated field":              `{"type":"any_drop","type":"target_price"}`,
		"wrong case":                  `{"Type":"any_drop"}`,
		"trailing JSON":               `{"type":"any_drop"} {}`,
		"null payload":                `null`,
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(ruleServiceStub{}, "entrepreneur", http.MethodPost, f.listPath(), body)
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

func TestRuleMissingOrForeign(t *testing.T) {
	f := newRuleFixture()
	service := ruleServiceStub{
		list: func(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error) {
			return nil, monitoring.ErrNotFound
		},
		get: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.Rule, error) {
			return models.Rule{}, monitoring.ErrNotFound
		},
		delete: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error {
			return monitoring.ErrNotFound
		},
	}
	for _, attempt := range []struct{ method, path, body string }{
		{http.MethodGet, f.listPath(), ""},
		{http.MethodGet, f.detailPath(), ""},
		{http.MethodDelete, f.detailPath(), ""},
	} {
		t.Run(attempt.method+" "+attempt.path, func(t *testing.T) {
			response := f.request(service, "entrepreneur", attempt.method, attempt.path, attempt.body)
			require.Equal(t, http.StatusNotFound, response.Code)
			require.JSONEq(t, `{"code":"http_404","message":"Not Found"}`, response.Body.String())
		})
	}
}

func TestRuleWriteErrorsDoNotLeakSecrets(t *testing.T) {
	f := newRuleFixture()
	for name, service := range map[string]ruleServiceStub{
		"list": {list: func(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error) {
			return nil, errors.New("private database detail")
		}},
		"create": {create: func(context.Context, bson.ObjectID, bson.ObjectID, services.RuleInput) (models.Rule, error) {
			return models.Rule{}, errors.New("private database detail")
		}},
		"delete": {delete: func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error {
			return errors.New("private database detail")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			method, path, body := http.MethodGet, f.listPath(), ""
			switch name {
			case "create":
				method, body = http.MethodPost, `{"type":"any_drop"}`
			case "delete":
				method, path = http.MethodDelete, f.detailPath()
			}
			response := f.request(service, "entrepreneur", method, path, body)
			require.Equal(t, http.StatusInternalServerError, response.Code)
			require.NotContains(t, response.Body.String(), "private database detail")
		})
	}
	service := ruleServiceStub{list: func(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error) {
		return nil, monitoring.ErrUnavailable
	}}
	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.NotContains(t, response.Body.String(), "storage")
}

func TestRuleRoutesRequireEntrepreneur(t *testing.T) {
	f := newRuleFixture()
	for _, role := range []string{"end_user", "manager", "admin"} {
		t.Run(role, func(t *testing.T) {
			response := f.request(ruleServiceStub{}, role, http.MethodGet, f.listPath(), "")
			require.Equal(t, http.StatusForbidden, response.Code)
		})
	}
}

type ruleFixture struct {
	rule         models.Rule
	owner        bson.ObjectID
	monitoringID bson.ObjectID
}

func newRuleFixture() ruleFixture {
	at := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	target := int64(19990)
	rule := models.Rule{
		ID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(), OwnerID: bson.NewObjectID(),
		ProductID: bson.NewObjectID(), Type: models.RuleTypeTargetPrice, TargetPriceCents: &target,
		Armed: true, MonitoringActive: true, PeriodStartedAt: at, CreatedAt: at, UpdatedAt: at,
	}
	return ruleFixture{rule: rule, owner: rule.OwnerID, monitoringID: rule.MonitoringID}
}

func (f ruleFixture) listPath() string {
	return "/api/v1/monitorings/" + f.monitoringID.Hex() + "/rules"
}

func (f ruleFixture) detailPath() string {
	return f.listPath() + "/" + f.rule.ID.Hex()
}

func (f ruleFixture) ruleJSON() string {
	return `{"id":"` + f.rule.ID.Hex() + `","monitoringId":"` + f.rule.MonitoringID.Hex() +
		`","productId":"` + f.rule.ProductID.Hex() + `","type":"target_price","targetPriceCents":19990,` +
		`"armed":true,"referencePriceCents":null,"referenceAt":null,"lastNotifiedAt":null,` +
		`"periodStartedAt":"2026-12-03T12:00:00Z","createdAt":"2026-12-03T12:00:00Z","updatedAt":"2026-12-03T12:00:00Z"}`
}

func (f ruleFixture) request(service ruleServiceStub, role, method, path, body string) *httptest.ResponseRecorder {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httpapi.New(nil, logger)
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: f.owner}, nil
	})
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "verified-subject", Name: "Owner", Email: "owner@example.test", Roles: []string{role}}, nil
	}
	httpapi.RegisterRuleEndpoints(server, verify, profiles, handlers.NewRuleHandler(service, logger), logger)
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Content-Type", "application/json")

	response := httptest.NewRecorder()
	server.ServeHTTP(response, req)
	return response
}

type ruleServiceStub struct {
	list   func(context.Context, bson.ObjectID, bson.ObjectID) ([]models.Rule, error)
	create func(context.Context, bson.ObjectID, bson.ObjectID, services.RuleInput) (models.Rule, error)
	get    func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) (models.Rule, error)
	delete func(context.Context, bson.ObjectID, bson.ObjectID, bson.ObjectID) error
}

func (s ruleServiceStub) List(ctx context.Context, owner, monitoringID bson.ObjectID) ([]models.Rule, error) {
	if s.list == nil {
		return nil, nil
	}
	return s.list(ctx, owner, monitoringID)
}

func (s ruleServiceStub) Create(ctx context.Context, owner, monitoringID bson.ObjectID, input services.RuleInput) (models.Rule, error) {
	if s.create == nil {
		return models.Rule{}, monitoring.ErrInvalidInput
	}
	return s.create(ctx, owner, monitoringID, input)
}

func (s ruleServiceStub) Get(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID) (models.Rule, error) {
	if s.get == nil {
		return models.Rule{}, monitoring.ErrNotFound
	}
	return s.get(ctx, owner, monitoringID, ruleID)
}

func (s ruleServiceStub) Delete(ctx context.Context, owner, monitoringID, ruleID bson.ObjectID) error {
	if s.delete == nil {
		return monitoring.ErrNotFound
	}
	return s.delete(ctx, owner, monitoringID, ruleID)
}
