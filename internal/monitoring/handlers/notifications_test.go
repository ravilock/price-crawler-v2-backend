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
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestListNotifications(t *testing.T) {
	f := newNotificationFixture()
	service := notificationServiceStub{list: func(_ context.Context, owner bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
		require.Equal(t, f.owner, owner)
		require.True(t, filter.UnreadOnly)
		require.Equal(t, "page-token", filter.Cursor)
		require.Equal(t, 5, filter.Limit)
		next := "next-token"
		return models.NotificationPage{Items: []models.Notification{f.notification}, NextCursor: &next}, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath()+"?unreadOnly=true&cursor=page-token&limit=5", "")

	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
	require.JSONEq(t, `{"items":[`+f.notificationJSON()+`],"nextCursor":"next-token"}`, response.Body.String())
}

func TestListNotificationsRejectsInvalidQuery(t *testing.T) {
	f := newNotificationFixture()
	for name, query := range map[string]string{
		"bad unread value": "?unreadOnly=yes",
		"repeated unread":  "?unreadOnly=true&unreadOnly=false",
		"zero limit":       "?limit=0",
		"large limit":      "?limit=101",
		"repeated limit":   "?limit=1&limit=2",
		"empty limit":      "?limit=",
		"empty cursor":     "?cursor=",
		"repeated cursor":  "?cursor=a&cursor=b",
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(notificationServiceStub{}, "entrepreneur", http.MethodGet, f.listPath()+query, "")
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

func TestReadNotification(t *testing.T) {
	f := newNotificationFixture()
	service := notificationServiceStub{
		get: func(_ context.Context, owner, id bson.ObjectID) (models.Notification, error) {
			require.Equal(t, f.owner, owner)
			require.Equal(t, f.notification.ID, id)
			return f.notification, nil
		},
		markRead: func(_ context.Context, owner, id bson.ObjectID) (models.Notification, error) {
			require.Equal(t, f.owner, owner)
			require.Equal(t, f.notification.ID, id)
			return f.notification, nil
		},
	}

	detail := f.request(service, "entrepreneur", http.MethodGet, f.detailPath(), "")
	require.Equal(t, http.StatusOK, detail.Code)
	require.JSONEq(t, f.notificationJSON(), detail.Body.String())

	marked := f.request(service, "entrepreneur", http.MethodPatch, f.readPath(), "")
	require.Equal(t, http.StatusOK, marked.Code)
	require.JSONEq(t, f.notificationJSON(), marked.Body.String())
}

func TestNotificationMissingOrForeign(t *testing.T) {
	f := newNotificationFixture()
	service := notificationServiceStub{
		get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return models.Notification{}, monitoring.ErrNotFound
		},
		markRead: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return models.Notification{}, monitoring.ErrNotFound
		},
	}
	for _, attempt := range []struct{ method, path string }{
		{http.MethodGet, f.detailPath()},
		{http.MethodPatch, f.readPath()},
	} {
		t.Run(attempt.method, func(t *testing.T) {
			response := f.request(service, "entrepreneur", attempt.method, attempt.path, "")
			require.Equal(t, http.StatusNotFound, response.Code)
			require.JSONEq(t, `{"code":"http_404","message":"Not Found"}`, response.Body.String())
		})
	}
}

func TestMarkManyRead(t *testing.T) {
	f := newNotificationFixture()
	t.Run("all true", func(t *testing.T) {
		service := notificationServiceStub{markMany: func(_ context.Context, owner bson.ObjectID, all bool, ids []bson.ObjectID) (int64, error) {
			require.Equal(t, f.owner, owner)
			require.True(t, all)
			require.Empty(t, ids)
			return 3, nil
		}}
		response := f.request(service, "entrepreneur", http.MethodPost, f.markManyPath(), `{"all":true}`)
		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, `{"markedCount":3}`, response.Body.String())
	})

	t.Run("mixed ids pass through", func(t *testing.T) {
		first, second := bson.NewObjectID(), bson.NewObjectID()
		service := notificationServiceStub{markMany: func(_ context.Context, owner bson.ObjectID, all bool, ids []bson.ObjectID) (int64, error) {
			require.Equal(t, f.owner, owner)
			require.False(t, all)
			require.Equal(t, []bson.ObjectID{first, second}, ids)
			return 1, nil
		}}
		response := f.request(service, "entrepreneur", http.MethodPost, f.markManyPath(),
			`{"notificationIds":["`+first.Hex()+`","`+second.Hex()+`"]}`)
		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(t, `{"markedCount":1}`, response.Body.String())
	})
}

func TestMarkManyReadRejectsInvalidBody(t *testing.T) {
	f := newNotificationFixture()
	valid := bson.NewObjectID().Hex()
	for name, body := range map[string]string{
		"empty object":  `{}`,
		"both fields":   `{"all":true,"notificationIds":["` + valid + `"]}`,
		"all false":     `{"all":false}`,
		"null ids":      `{"notificationIds":null}`,
		"empty ids":     `{"notificationIds":[]}`,
		"malformed id":  `{"notificationIds":["not-an-object-id"]}`,
		"unknown field": `{"every":true}`,
		"repeated all":  `{"all":true,"all":true}`,
		"trailing JSON": `{"all":true} {}`,
		"wrong type":    `{"notificationIds":"x"}`,
		"null payload":  `null`,
	} {
		t.Run(name, func(t *testing.T) {
			response := f.request(notificationServiceStub{}, "entrepreneur", http.MethodPost, f.markManyPath(), body)
			require.Equal(t, http.StatusBadRequest, response.Code)
		})
	}
}

func TestNotificationWriteErrorsDoNotLeakSecrets(t *testing.T) {
	f := newNotificationFixture()
	for name, service := range map[string]notificationServiceStub{
		"list": {list: func(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error) {
			return models.NotificationPage{}, errors.New("private database detail")
		}},
		"get": {get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return models.Notification{}, errors.New("private database detail")
		}},
		"mark many": {markMany: func(context.Context, bson.ObjectID, bool, []bson.ObjectID) (int64, error) {
			return 0, errors.New("private database detail")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			method, path, body := http.MethodGet, f.listPath(), ""
			switch name {
			case "get":
				path = f.detailPath()
			case "mark many":
				method, path, body = http.MethodPost, f.markManyPath(), `{"all":true}`
			}
			response := f.request(service, "entrepreneur", method, path, body)
			require.Equal(t, http.StatusInternalServerError, response.Code)
			require.NotContains(t, response.Body.String(), "private database detail")
		})
	}
	service := notificationServiceStub{list: func(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error) {
		return models.NotificationPage{}, monitoring.ErrUnavailable
	}}
	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.NotContains(t, response.Body.String(), "storage")

	for name, service := range map[string]notificationServiceStub{
		"mark one": {markRead: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return models.Notification{}, monitoring.ErrUnavailable
		}},
		"mark many": {markMany: func(context.Context, bson.ObjectID, bool, []bson.ObjectID) (int64, error) {
			return 0, monitoring.ErrUnavailable
		}},
	} {
		t.Run(name, func(t *testing.T) {
			method, path, body := http.MethodPatch, f.readPath(), ""
			if name == "mark many" {
				method, path, body = http.MethodPost, f.markManyPath(), `{"all":true}`
			}
			response := f.request(service, "entrepreneur", method, path, body)
			require.Equal(t, http.StatusServiceUnavailable, response.Code)
			require.NotContains(t, response.Body.String(), "storage")
			require.NotContains(t, response.Body.String(), "private database detail")
		})
	}
}

// TestNotificationListOmitsEmptyCursor proves the response omits nextCursor on
// the last page, so a client can use field presence to detect the end.
func TestNotificationListOmitsEmptyCursor(t *testing.T) {
	f := newNotificationFixture()
	service := notificationServiceStub{list: func(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error) {
		return models.NotificationPage{Items: []models.Notification{f.notification}}, nil
	}}

	response := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")

	require.Equal(t, http.StatusOK, response.Code)
	require.NotContains(t, response.Body.String(), "nextCursor")
	require.JSONEq(t, `{"items":[`+f.notificationJSON()+`]}`, response.Body.String())
}

// TestNotificationResponsesIncludeLabels proves the list and detail responses
// carry the available product title and store name.
func TestNotificationResponsesIncludeLabels(t *testing.T) {
	f := newNotificationFixture()
	labelled := f.notification
	labelled.ProductTitle = "Filamento PLA 1 kg"
	labelled.StoreName = "Loja exemplo"
	service := notificationServiceStub{
		list: func(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error) {
			return models.NotificationPage{Items: []models.Notification{labelled}}, nil
		},
		get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return labelled, nil
		},
	}
	expected := f.notificationJSONWithLabels("Filamento PLA 1 kg", "Loja exemplo")

	list := f.request(service, "entrepreneur", http.MethodGet, f.listPath(), "")
	require.Equal(t, http.StatusOK, list.Code)
	require.JSONEq(t, `{"items":[`+expected+`]}`, list.Body.String())

	detail := f.request(service, "entrepreneur", http.MethodGet, f.detailPath(), "")
	require.Equal(t, http.StatusOK, detail.Code)
	require.JSONEq(t, expected, detail.Body.String())
}

// TestNotificationResponsesOmitBlankLabels proves an absent or blank label is
// left out of the JSON, so an older notification keeps its existing shape.
func TestNotificationResponsesOmitBlankLabels(t *testing.T) {
	f := newNotificationFixture()
	blank := f.notification
	blank.ProductTitle = "   "
	service := notificationServiceStub{
		get: func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error) {
			return blank, nil
		},
	}

	detail := f.request(service, "entrepreneur", http.MethodGet, f.detailPath(), "")

	require.Equal(t, http.StatusOK, detail.Code)
	require.JSONEq(t, f.notificationJSON(), detail.Body.String())
	require.NotContains(t, detail.Body.String(), "productTitle")
}

func TestNotificationRoutesRequireEntrepreneur(t *testing.T) {
	f := newNotificationFixture()
	for _, role := range []string{"end_user", "manager", "admin"} {
		t.Run(role, func(t *testing.T) {
			response := f.request(notificationServiceStub{}, role, http.MethodGet, f.listPath(), "")
			require.Equal(t, http.StatusForbidden, response.Code)
		})
	}
}

type notificationFixture struct {
	notification models.Notification
	owner        bson.ObjectID
}

func newNotificationFixture() notificationFixture {
	at := time.Date(2026, 12, 3, 12, 5, 0, 0, time.UTC)
	target := int64(19990)
	tied := []bson.ObjectID{bson.NewObjectID(), bson.NewObjectID()}
	notification := models.Notification{
		ID: bson.NewObjectID(), RuleID: bson.NewObjectID(), MonitoringID: bson.NewObjectID(),
		OwnerID: bson.NewObjectID(), ProductID: bson.NewObjectID(), RuleType: models.RuleTypeTargetPrice,
		EventKey: "event-key", ObservationID: "obs-1", Status: models.NotificationStatusVisible,
		CauseOfferID: tied[0], TiedOfferIDs: tied, BestPriceCents: 18990, TargetPriceCents: &target,
		OccurredAt: at, CreatedAt: at,
	}
	return notificationFixture{notification: notification, owner: notification.OwnerID}
}

func (f notificationFixture) listPath() string {
	return "/api/v1/notifications"
}

func (f notificationFixture) detailPath() string {
	return f.listPath() + "/" + f.notification.ID.Hex()
}

func (f notificationFixture) readPath() string {
	return f.detailPath() + "/read"
}

func (f notificationFixture) markManyPath() string {
	return f.listPath() + "/read"
}

func (f notificationFixture) notificationJSON() string {
	n := f.notification
	return `{"id":"` + n.ID.Hex() + `","ruleId":"` + n.RuleID.Hex() + `","monitoringId":"` + n.MonitoringID.Hex() +
		`","productId":"` + n.ProductID.Hex() + `","ruleType":"target_price","observationId":"obs-1",` +
		`"causeOfferId":"` + n.CauseOfferID.Hex() + `","tiedOfferIds":["` + n.TiedOfferIDs[0].Hex() + `","` + n.TiedOfferIDs[1].Hex() + `"],` +
		`"bestPriceCents":18990,"targetPriceCents":19990,"previousPriceCents":null,` +
		`"occurredAt":"2026-12-03T12:05:00Z","readAt":null,"createdAt":"2026-12-03T12:05:00Z"}`
}

func (f notificationFixture) notificationJSONWithLabels(title, store string) string {
	base := strings.TrimSuffix(f.notificationJSON(), "}")
	return base + `,"productTitle":"` + title + `","storeName":"` + store + `"}`
}

func (f notificationFixture) request(service notificationServiceStub, role, method, path, body string) *httptest.ResponseRecorder {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httpapi.New(nil, logger)
	profiles := profileStoreFunc(func(context.Context, string, string, string) (profile.Profile, error) {
		return profile.Profile{ID: f.owner}, nil
	})
	verify := func(context.Context, string) (identity.Claims, error) {
		return identity.Claims{Subject: "verified-subject", Name: "Owner", Email: "owner@example.test", Roles: []string{role}}, nil
	}
	httpapi.RegisterNotificationEndpoints(server, verify, profiles, handlers.NewNotificationHandler(service, logger), logger)
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Content-Type", "application/json")

	response := httptest.NewRecorder()
	server.ServeHTTP(response, req)
	return response
}

type notificationServiceStub struct {
	list     func(context.Context, bson.ObjectID, models.NotificationFilter) (models.NotificationPage, error)
	get      func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error)
	markRead func(context.Context, bson.ObjectID, bson.ObjectID) (models.Notification, error)
	markMany func(context.Context, bson.ObjectID, bool, []bson.ObjectID) (int64, error)
}

func (s notificationServiceStub) List(ctx context.Context, owner bson.ObjectID, filter models.NotificationFilter) (models.NotificationPage, error) {
	if s.list == nil {
		return models.NotificationPage{Items: []models.Notification{}}, nil
	}
	return s.list(ctx, owner, filter)
}

func (s notificationServiceStub) Get(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	if s.get == nil {
		return models.Notification{}, monitoring.ErrNotFound
	}
	return s.get(ctx, owner, id)
}

func (s notificationServiceStub) MarkRead(ctx context.Context, owner, id bson.ObjectID) (models.Notification, error) {
	if s.markRead == nil {
		return models.Notification{}, monitoring.ErrNotFound
	}
	return s.markRead(ctx, owner, id)
}

func (s notificationServiceStub) MarkManyRead(ctx context.Context, owner bson.ObjectID, all bool, ids []bson.ObjectID) (int64, error) {
	if s.markMany == nil {
		return 0, monitoring.ErrInvalidInput
	}
	return s.markMany(ctx, owner, all, ids)
}
