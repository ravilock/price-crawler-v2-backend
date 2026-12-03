package responses

import "time"

// Rule is one alert rule response.
type Rule struct {
	ID                  string     `json:"id"`
	MonitoringID        string     `json:"monitoringId"`
	ProductID           string     `json:"productId"`
	Type                string     `json:"type"`
	TargetPriceCents    *int64     `json:"targetPriceCents"`
	Armed               bool       `json:"armed"`
	ReferencePriceCents *int64     `json:"referencePriceCents"`
	ReferenceAt         *time.Time `json:"referenceAt"`
	LastNotifiedAt      *time.Time `json:"lastNotifiedAt"`
	PeriodStartedAt     time.Time  `json:"periodStartedAt"`
	CreatedAt           time.Time  `json:"createdAt"`
	UpdatedAt           time.Time  `json:"updatedAt"`
}
