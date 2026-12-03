package assemblers

import (
	"time"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/responses"
)

func AssembleRuleResponse(rule models.Rule) responses.Rule {
	return responses.Rule{
		ID: rule.ID.Hex(), MonitoringID: rule.MonitoringID.Hex(), ProductID: rule.ProductID.Hex(),
		Type: string(rule.Type), TargetPriceCents: rule.TargetPriceCents, Armed: rule.Armed,
		ReferencePriceCents: rule.ReferencePriceCents, ReferenceAt: utcPointer(rule.ReferenceAt),
		LastNotifiedAt: utcPointer(rule.LastNotifiedAt), PeriodStartedAt: rule.PeriodStartedAt.UTC(),
		CreatedAt: rule.CreatedAt.UTC(), UpdatedAt: rule.UpdatedAt.UTC(),
	}
}

func AssembleRulesResponse(rules []models.Rule) []responses.Rule {
	response := make([]responses.Rule, 0, len(rules))
	for _, rule := range rules {
		response = append(response, AssembleRuleResponse(rule))
	}
	return response
}

func utcPointer(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	utc := value.UTC()
	return &utc
}
