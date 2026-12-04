package responses

import "time"

// Notification is one alert notification response.
type Notification struct {
	ID                 string     `json:"id"`
	RuleID             string     `json:"ruleId"`
	MonitoringID       string     `json:"monitoringId"`
	ProductID          string     `json:"productId"`
	RuleType           string     `json:"ruleType"`
	ObservationID      *string    `json:"observationId"`
	CauseOfferID       string     `json:"causeOfferId"`
	TiedOfferIDs       []string   `json:"tiedOfferIds"`
	BestPriceCents     int64      `json:"bestPriceCents"`
	TargetPriceCents   *int64     `json:"targetPriceCents"`
	PreviousPriceCents *int64     `json:"previousPriceCents"`
	OccurredAt         time.Time  `json:"occurredAt"`
	ReadAt             *time.Time `json:"readAt"`
	CreatedAt          time.Time  `json:"createdAt"`
	ProductTitle       *string    `json:"productTitle,omitempty"`
	StoreName          *string    `json:"storeName,omitempty"`
}

// NotificationList is one page of notifications. NextCursor is absent on the
// last page.
type NotificationList struct {
	Items      []Notification `json:"items"`
	NextCursor *string        `json:"nextCursor,omitempty"`
}

// MarkedCount reports how many notifications a batch read changed.
type MarkedCount struct {
	MarkedCount int64 `json:"markedCount"`
}
