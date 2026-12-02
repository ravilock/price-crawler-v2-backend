package assemblers

import (
	"github.com/ravilock/price-crawler-v2-backend/internal/profile"
	"github.com/ravilock/price-crawler-v2-backend/internal/profile/responses"
)

func Profile(stored profile.Profile, roles []string) responses.Profile {
	return responses.Profile{ID: stored.ID.Hex(), Name: stored.Name, Email: stored.Email, Roles: roles}
}
