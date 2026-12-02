package services

import (
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/monitoring/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCreateUsesTheVerifiedOwner(t *testing.T) {
	owner, product := bson.NewObjectID(), bson.NewObjectID()
	store := NewMockrepository(t)
	store.EXPECT().CheckProduct(mock.Anything, product).Return(nil).Once()
	store.EXPECT().Insert(mock.Anything, mock.MatchedBy(func(record models.Record) bool {
		return record.OwnerID == owner && record.ProductID == product && record.Active && !record.ID.IsZero() && !record.CreatedAt.IsZero() && record.CreatedAt.Equal(record.UpdatedAt)
	})).Return(nil).Once()
	result, err := New(store).Create(t.Context(), owner, product)
	require.NoError(t, err)
	require.Equal(t, owner, result.OwnerID)
	require.Equal(t, product, result.ProductID)
}
