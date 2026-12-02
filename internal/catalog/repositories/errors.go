package repositories

import (
	"errors"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog/models"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func readError(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.ErrRecordMissing
	}
	return err
}
