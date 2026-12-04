package assemblers

import (
	"strings"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/responses"
)

func AssembleNotificationResponse(notification models.Notification) responses.Notification {
	tied := make([]string, 0, len(notification.TiedOfferIDs))
	for _, id := range notification.TiedOfferIDs {
		tied = append(tied, id.Hex())
	}
	var observation *string
	if notification.ObservationID != "" {
		value := notification.ObservationID
		observation = &value
	}
	return responses.Notification{
		ID: notification.ID.Hex(), RuleID: notification.RuleID.Hex(),
		MonitoringID: notification.MonitoringID.Hex(), ProductID: notification.ProductID.Hex(),
		RuleType: string(notification.RuleType), ObservationID: observation,
		CauseOfferID: notification.CauseOfferID.Hex(), TiedOfferIDs: tied,
		BestPriceCents: notification.BestPriceCents, TargetPriceCents: notification.TargetPriceCents,
		PreviousPriceCents: notification.PreviousPriceCents, OccurredAt: notification.OccurredAt.UTC(),
		ReadAt: utcPointer(notification.ReadAt), CreatedAt: notification.CreatedAt.UTC(),
		ProductTitle: optionalLabel(notification.ProductTitle), StoreName: optionalLabel(notification.StoreName),
	}
}

// optionalLabel returns a pointer for a present label and nil for an absent or
// blank one, so the response omits a missing label.
func optionalLabel(value string) *string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return &value
}

func AssembleNotificationsResponse(notifications []models.Notification) []responses.Notification {
	response := make([]responses.Notification, 0, len(notifications))
	for _, notification := range notifications {
		response = append(response, AssembleNotificationResponse(notification))
	}
	return response
}

func AssembleNotificationListResponse(page models.NotificationPage) responses.NotificationList {
	return responses.NotificationList{
		Items:      AssembleNotificationsResponse(page.Items),
		NextCursor: page.NextCursor,
	}
}
