package services

import (
	"context"
	"fmt"
	"testing"

	"github.com/ravilock/price-crawler-v2-backend/internal/catalog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type productRepositoryStub struct {
	OperatorRepository
	insert func(context.Context, catalog.ProductRecord) error
	find   func(context.Context, bson.ObjectID) (catalog.ProductRecord, error)
}

func (s productRepositoryStub) InsertProduct(ctx context.Context, record catalog.ProductRecord) error {
	return s.insert(ctx, record)
}

func (s productRepositoryStub) FindProduct(ctx context.Context, id bson.ObjectID) (catalog.ProductRecord, error) {
	return s.find(ctx, id)
}

func TestCreateProductDuplicate(t *testing.T) {
	id := bson.NewObjectID()
	input := catalog.ProductInput{Title: "Example", Variant: catalog.Variant{Description: "blue"}, Packaging: catalog.Packaging{Description: "box", UnitCount: 1}}
	saved, fields := prepareProduct(input)
	require.Empty(t, fields)
	saved.ID = id
	repo := productRepositoryStub{
		insert: func(context.Context, catalog.ProductRecord) error {
			return fmt.Errorf("wrapped: %w", catalog.ErrDuplicateProduct)
		},
		find: func(_ context.Context, got bson.ObjectID) (catalog.ProductRecord, error) {
			require.Equal(t, id, got)
			return saved, nil
		},
	}
	service := NewOperator(repo)
	product, created, err := service.CreateProduct(t.Context(), id.Hex(), input)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, id.Hex(), product.ID)
	input.Packaging.UnitCount = 2
	_, _, err = service.CreateProduct(t.Context(), id.Hex(), input)
	require.ErrorIs(t, err, catalog.ErrProductConflict)
}
